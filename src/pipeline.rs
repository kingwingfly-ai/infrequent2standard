use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use anyhow::Result;
use aws_sdk_s3::Client;
use futures::stream::StreamExt;
use tokio::sync::Semaphore;

use crate::s3::{
    CancelSignal, ConvertOptions, ConvertOutcome, LogFn, ObjectSummary, StorageClassKind,
    compute_part_ranges, convert_object_to_standard, list_objects_stream,
};

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub prefix: Option<String>,
    pub single_key: Option<String>,
    pub dry_run: bool,
    pub concurrency: usize,
    pub multipart_concurrency: usize,
    pub convert: ConvertOptions,
    pub verbose: bool,
}

#[derive(Debug, Clone)]
pub struct FailedObject {
    pub key: String,
    pub size: u64,
    pub error: String,
}

#[derive(Debug, Clone, Default)]
pub struct RunSummary {
    pub dry_run: bool,
    pub cancelled: bool,
    pub scanned_objects: u64,
    pub scanned_bytes: u64,
    pub already_standard_objects: u64,
    pub already_standard_bytes: u64,
    pub other_class_objects: u64,
    pub other_class_bytes: u64,
    pub ia_single_objects: u64,
    pub ia_single_bytes: u64,
    pub ia_multipart_objects: u64,
    pub ia_multipart_bytes: u64,
    pub multipart_parts_total: u64,
    pub estimated_write_class_a_ops: u64,
    pub failed: Vec<FailedObject>,
    pub elapsed_secs: f64,
}

impl RunSummary {
    pub fn converted_or_planned_objects(&self) -> u64 {
        self.ia_single_objects + self.ia_multipart_objects
    }

    pub fn converted_or_planned_bytes(&self) -> u64 {
        self.ia_single_bytes + self.ia_multipart_bytes
    }
}

#[derive(Debug, Clone, Default)]
pub struct VerifySummary {
    pub cancelled: bool,
    pub total_objects: u64,
    pub standard_objects: u64,
    pub remaining_ia_objects: u64,
    pub remaining_ia_bytes: u64,
    pub other_class_objects: u64,
    pub sample_remaining_ia_keys: Vec<String>,
    pub elapsed_secs: f64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ProgressSnapshot {
    pub scanned: u64,
    pub in_flight: u64,
    pub in_flight_bytes: u64,
    pub converted: u64,
    pub converted_bytes: u64,
    pub skipped_standard: u64,
    pub failed: u64,
}

pub trait ProgressReporter: Send + Sync {
    fn log(&self, msg: &str);
    fn update(&self, snapshot: ProgressSnapshot);
}

pub struct NoopProgress;

impl ProgressReporter for NoopProgress {
    fn log(&self, _msg: &str) {}
    fn update(&self, _snapshot: ProgressSnapshot) {}
}

pub fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    const TIB: f64 = GIB * 1024.0;

    let b = bytes as f64;
    if b >= TIB {
        format!("{:.2} TiB", b / TIB)
    } else if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.2} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

pub async fn run_migration(
    client: &Client,
    bucket: &str,
    options: &RunOptions,
    cancel: Arc<CancelSignal>,
    progress: Arc<dyn ProgressReporter>,
) -> Result<RunSummary> {
    let started = Instant::now();

    let scanned_objects = Arc::new(AtomicU64::new(0));
    let scanned_bytes = Arc::new(AtomicU64::new(0));
    let in_flight_objects = Arc::new(AtomicU64::new(0));
    let in_flight_bytes = Arc::new(AtomicU64::new(0));
    let already_standard_objects = Arc::new(AtomicU64::new(0));
    let already_standard_bytes = Arc::new(AtomicU64::new(0));
    let other_class_objects = Arc::new(AtomicU64::new(0));
    let other_class_bytes = Arc::new(AtomicU64::new(0));
    let converted_count = Arc::new(AtomicU64::new(0));
    let converted_bytes = Arc::new(AtomicU64::new(0));
    let failed_count = Arc::new(AtomicU64::new(0));

    let log_fn: LogFn = {
        let progress = Arc::clone(&progress);
        Arc::new(move |msg: &str| progress.log(msg))
    };

    let objects_stream = list_objects_stream(
        client.clone(),
        bucket.to_string(),
        options.prefix.clone(),
        options.single_key.clone(),
        options.convert.max_retries,
        Arc::clone(&cancel),
        Arc::clone(&log_fn),
    );

    if options.dry_run {
        let mut summary = RunSummary {
            dry_run: true,
            ..Default::default()
        };

        let mut pinned = Box::pin(objects_stream);
        while let Some(item) = pinned.next().await {
            let obj = item?;
            summary.scanned_objects += 1;
            summary.scanned_bytes += obj.size;

            match &obj.storage_class {
                StorageClassKind::Standard => {
                    summary.already_standard_objects += 1;
                    summary.already_standard_bytes += obj.size;
                }
                StorageClassKind::Other(class) => {
                    summary.other_class_objects += 1;
                    summary.other_class_bytes += obj.size;
                    progress.log(&format!(
                        "[warn] skipping '{}' with unexpected storage class '{class}'",
                        obj.key
                    ));
                }
                StorageClassKind::StandardIa => {
                    if obj.size <= options.convert.multipart_threshold {
                        summary.ia_single_objects += 1;
                        summary.ia_single_bytes += obj.size;
                        summary.estimated_write_class_a_ops += 1;
                        if options.verbose {
                            progress.log(&format!(
                                "[dry-run] single copy: '{}' ({})",
                                obj.key,
                                format_bytes(obj.size)
                            ));
                        }
                    } else {
                        let parts = compute_part_ranges(obj.size, options.convert.part_size)?
                            .len() as u64;
                        summary.ia_multipart_objects += 1;
                        summary.ia_multipart_bytes += obj.size;
                        summary.multipart_parts_total += parts;
                        // CreateMultipartUpload + N * UploadPartCopy + CompleteMultipartUpload
                        summary.estimated_write_class_a_ops += parts + 2;
                        progress.log(&format!(
                            "[dry-run] multipart copy: '{}' ({}, {} parts)",
                            obj.key,
                            format_bytes(obj.size),
                            parts
                        ));
                    }
                }
            }

            if summary.scanned_objects == 1 || summary.scanned_objects.is_multiple_of(100) {
                progress.update(ProgressSnapshot {
                    scanned: summary.scanned_objects,
                    in_flight: 0,
                    in_flight_bytes: 0,
                    converted: summary.converted_or_planned_objects(),
                    converted_bytes: summary.converted_or_planned_bytes(),
                    skipped_standard: summary.already_standard_objects,
                    failed: 0,
                });
            }
        }

        summary.cancelled = cancel.is_cancelled();
        summary.elapsed_secs = started.elapsed().as_secs_f64();
        progress.update(ProgressSnapshot {
            scanned: summary.scanned_objects,
            in_flight: 0,
            in_flight_bytes: 0,
            converted: summary.converted_or_planned_objects(),
            converted_bytes: summary.converted_or_planned_bytes(),
            skipped_standard: summary.already_standard_objects,
            failed: 0,
        });
        return Ok(summary);
    }

    let emit_progress = {
        let scanned_objects = Arc::clone(&scanned_objects);
        let in_flight_objects = Arc::clone(&in_flight_objects);
        let in_flight_bytes = Arc::clone(&in_flight_bytes);
        let converted_count = Arc::clone(&converted_count);
        let converted_bytes = Arc::clone(&converted_bytes);
        let already_standard_objects = Arc::clone(&already_standard_objects);
        let failed_count = Arc::clone(&failed_count);
        let progress = Arc::clone(&progress);
        Arc::new(move || {
            progress.update(ProgressSnapshot {
                scanned: scanned_objects.load(Ordering::Relaxed),
                in_flight: in_flight_objects.load(Ordering::Relaxed),
                in_flight_bytes: in_flight_bytes.load(Ordering::Relaxed),
                converted: converted_count.load(Ordering::Relaxed),
                converted_bytes: converted_bytes.load(Ordering::Relaxed),
                skipped_standard: already_standard_objects.load(Ordering::Relaxed),
                failed: failed_count.load(Ordering::Relaxed),
            });
        })
    };

    let multipart_sem = Arc::new(Semaphore::new(options.multipart_concurrency.max(1)));
    let concurrency = options.concurrency.max(1);

    enum WorkItem {
        ListError(anyhow::Error),
        Convert(ObjectSummary),
    }

    let filtered_stream = objects_stream.filter_map({
        let scanned_objects = Arc::clone(&scanned_objects);
        let scanned_bytes = Arc::clone(&scanned_bytes);
        let already_standard_objects = Arc::clone(&already_standard_objects);
        let already_standard_bytes = Arc::clone(&already_standard_bytes);
        let other_class_objects = Arc::clone(&other_class_objects);
        let other_class_bytes = Arc::clone(&other_class_bytes);
        let progress = Arc::clone(&progress);
        let emit_progress = Arc::clone(&emit_progress);

        move |item| {
            let scanned_objects = Arc::clone(&scanned_objects);
            let scanned_bytes = Arc::clone(&scanned_bytes);
            let already_standard_objects = Arc::clone(&already_standard_objects);
            let already_standard_bytes = Arc::clone(&already_standard_bytes);
            let other_class_objects = Arc::clone(&other_class_objects);
            let other_class_bytes = Arc::clone(&other_class_bytes);
            let progress = Arc::clone(&progress);
            let emit_progress = Arc::clone(&emit_progress);

            async move {
                let obj = match item {
                    Ok(obj) => obj,
                    Err(err) => return Some(WorkItem::ListError(err)),
                };

                let s_count = scanned_objects.fetch_add(1, Ordering::Relaxed) + 1;
                scanned_bytes.fetch_add(obj.size, Ordering::Relaxed);

                match &obj.storage_class {
                    StorageClassKind::Standard => {
                        already_standard_objects.fetch_add(1, Ordering::Relaxed);
                        already_standard_bytes.fetch_add(obj.size, Ordering::Relaxed);
                        if s_count == 1 || s_count.is_multiple_of(100) {
                            emit_progress();
                        }
                        None
                    }
                    StorageClassKind::Other(class) => {
                        other_class_objects.fetch_add(1, Ordering::Relaxed);
                        other_class_bytes.fetch_add(obj.size, Ordering::Relaxed);
                        progress.log(&format!(
                            "[warn] skipping '{}' with unexpected storage class '{class}'",
                            obj.key
                        ));
                        emit_progress();
                        None
                    }
                    StorageClassKind::StandardIa => {
                        emit_progress();
                        Some(WorkItem::Convert(obj))
                    }
                }
            }
        }
    });

    enum WorkerResult {
        ListError(anyhow::Error),
        Cancelled,
        Done {
            object: ObjectSummary,
            result: Result<ConvertOutcome>,
        },
    }

    let mut worker_stream = Box::pin(
        filtered_stream
            .map(|work| {
                let client = client.clone();
                let bucket = bucket.to_string();
                let convert_opts = options.convert.clone();
                let verbose = options.verbose;
                let cancel = Arc::clone(&cancel);
                let multipart_sem = Arc::clone(&multipart_sem);
                let progress = Arc::clone(&progress);
                let log_fn = Arc::clone(&log_fn);
                let in_flight_objects = Arc::clone(&in_flight_objects);
                let in_flight_bytes = Arc::clone(&in_flight_bytes);
                let emit_progress = Arc::clone(&emit_progress);

                async move {
                    let obj = match work {
                        WorkItem::ListError(err) => return WorkerResult::ListError(err),
                        WorkItem::Convert(obj) => obj,
                    };

                    if cancel.is_cancelled() {
                        return WorkerResult::Cancelled;
                    }

                    in_flight_objects.fetch_add(1, Ordering::Relaxed);
                    in_flight_bytes.fetch_add(obj.size, Ordering::Relaxed);
                    emit_progress();

                    let is_multipart = obj.size > convert_opts.multipart_threshold;
                    let _mp_permit = if is_multipart {
                        let permit_opt = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => None,
                            res = multipart_sem.acquire_owned() => Some(res.expect("multipart semaphore closed unexpectedly")),
                        };
                        let Some(permit) = permit_opt else {
                            in_flight_objects.fetch_sub(1, Ordering::Relaxed);
                            in_flight_bytes.fetch_sub(obj.size, Ordering::Relaxed);
                            emit_progress();
                            return WorkerResult::Cancelled;
                        };
                        if !cancel.is_cancelled() {
                            let planned_parts =
                                compute_part_ranges(obj.size, convert_opts.part_size)
                                    .map(|p| p.len())
                                    .unwrap_or(0);
                            progress.log(&format!(
                                "[multipart] starting '{}' ({}, ~{} parts)",
                                obj.key,
                                format_bytes(obj.size),
                                planned_parts
                            ));
                        }
                        Some(permit)
                    } else {
                        None
                    };

                    let result = convert_object_to_standard(
                        &client,
                        &bucket,
                        &obj,
                        &convert_opts,
                        &cancel,
                        &log_fn,
                    )
                    .await;

                    in_flight_objects.fetch_sub(1, Ordering::Relaxed);
                    in_flight_bytes.fetch_sub(obj.size, Ordering::Relaxed);

                    if cancel.is_cancelled() && result.is_err() {
                        emit_progress();
                        return WorkerResult::Cancelled;
                    }

                    if let Ok(outcome) = &result {
                        match outcome {
                            ConvertOutcome::MultipartCopy { parts } => {
                                progress.log(&format!(
                                    "[multipart] converted '{}' ({}, {} parts)",
                                    obj.key,
                                    format_bytes(obj.size),
                                    parts
                                ));
                            }
                            ConvertOutcome::SingleCopy if verbose => {
                                progress.log(&format!(
                                    "[converted] '{}' ({})",
                                    obj.key,
                                    format_bytes(obj.size)
                                ));
                            }
                            ConvertOutcome::AlreadyStandard if verbose => {
                                progress.log(&format!(
                                    "[skipped] '{}' already STANDARD",
                                    obj.key
                                ));
                            }
                            _ => {}
                        }
                    } else if let Err(err) = &result {
                        progress.log(&format!("[error] '{}': {err:#}", obj.key));
                    }

                    WorkerResult::Done {
                        object: obj,
                        result,
                    }
                }
            })
            .buffer_unordered(concurrency),
    );

    let mut summary = RunSummary {
        dry_run: false,
        ..Default::default()
    };

    let mut list_error: Option<anyhow::Error> = None;

    while let Some(res) = worker_stream.next().await {
        match res {
            WorkerResult::ListError(err) => {
                if list_error.is_none() {
                    list_error = Some(err);
                }
                // Signal cancellation and keep draining already-started in-flight futures so
                // any active multipart upload can cleanly call AbortMultipartUpload.
                cancel.cancel();
            }
            WorkerResult::Cancelled => {}
            WorkerResult::Done { object, result } => {
                match result {
                    Ok(ConvertOutcome::SingleCopy) => {
                        summary.ia_single_objects += 1;
                        summary.ia_single_bytes += object.size;
                        summary.estimated_write_class_a_ops += 1;
                        converted_count.fetch_add(1, Ordering::Relaxed);
                        converted_bytes.fetch_add(object.size, Ordering::Relaxed);
                    }
                    Ok(ConvertOutcome::MultipartCopy { parts }) => {
                        let parts_u64 = parts as u64;
                        summary.ia_multipart_objects += 1;
                        summary.ia_multipart_bytes += object.size;
                        summary.multipart_parts_total += parts_u64;
                        summary.estimated_write_class_a_ops += parts_u64 + 2;
                        converted_count.fetch_add(1, Ordering::Relaxed);
                        converted_bytes.fetch_add(object.size, Ordering::Relaxed);
                    }
                    Ok(ConvertOutcome::AlreadyStandard) => {
                        already_standard_objects.fetch_add(1, Ordering::Relaxed);
                        already_standard_bytes.fetch_add(object.size, Ordering::Relaxed);
                    }
                    Err(err) => {
                        failed_count.fetch_add(1, Ordering::Relaxed);
                        summary.failed.push(FailedObject {
                            key: object.key,
                            size: object.size,
                            error: format!("{err:#}"),
                        });
                    }
                }

                emit_progress();
            }
        }
    }

    if let Some(err) = list_error {
        return Err(err);
    }

    summary.scanned_objects = scanned_objects.load(Ordering::Relaxed);
    summary.scanned_bytes = scanned_bytes.load(Ordering::Relaxed);
    summary.already_standard_objects = already_standard_objects.load(Ordering::Relaxed);
    summary.already_standard_bytes = already_standard_bytes.load(Ordering::Relaxed);
    summary.other_class_objects = other_class_objects.load(Ordering::Relaxed);
    summary.other_class_bytes = other_class_bytes.load(Ordering::Relaxed);
    summary.cancelled = cancel.is_cancelled();
    summary.elapsed_secs = started.elapsed().as_secs_f64();

    emit_progress();

    Ok(summary)
}

pub async fn verify_all_standard(
    client: &Client,
    bucket: &str,
    prefix: Option<String>,
    single_key: Option<String>,
    max_retries: usize,
    cancel: Arc<CancelSignal>,
    log: LogFn,
) -> Result<VerifySummary> {
    let started = Instant::now();
    let mut summary = VerifySummary::default();

    let stream = list_objects_stream(
        client.clone(),
        bucket.to_string(),
        prefix,
        single_key,
        max_retries,
        Arc::clone(&cancel),
        log,
    );

    let mut pinned = Box::pin(stream);
    while let Some(item) = pinned.next().await {
        let obj = item?;
        summary.total_objects += 1;
        match obj.storage_class {
            StorageClassKind::Standard => {
                summary.standard_objects += 1;
            }
            StorageClassKind::StandardIa => {
                summary.remaining_ia_objects += 1;
                summary.remaining_ia_bytes += obj.size;
                if summary.sample_remaining_ia_keys.len() < 20 {
                    summary.sample_remaining_ia_keys.push(obj.key);
                }
            }
            StorageClassKind::Other(_) => {
                summary.other_class_objects += 1;
            }
        }
    }

    summary.cancelled = cancel.is_cancelled();
    summary.elapsed_secs = started.elapsed().as_secs_f64();
    Ok(summary)
}
