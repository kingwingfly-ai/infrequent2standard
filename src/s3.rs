use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_sdk_s3::types::{
    CompletedMultipartUpload, CompletedPart, MetadataDirective, ObjectStorageClass, StorageClass,
};
use backon::{ExponentialBuilder, Retryable};
use futures::stream::{self, Stream, StreamExt, TryStreamExt};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::sync::Notify;

/// Minimum multipart part size allowed by S3 / Cloudflare R2 (5 MiB).
pub const MIN_PART_SIZE: u64 = 5 * 1024 * 1024;

/// Maximum single CopyObject / single UploadPartCopy part size in S3 / Cloudflare R2 (5 GiB).
pub const MAX_SINGLE_COPY_SIZE: u64 = 5 * 1024 * 1024 * 1024;

/// Maximum number of parts allowed in a single multipart upload in S3 / Cloudflare R2.
pub const MAX_MULTIPART_PARTS: u64 = 10_000;

/// RFC 3986 unreserved characters (`A-Z a-z 0-9 - _ . ~`), keeping everything else percent-encoded.
const RFC3986_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// RFC 3986 unreserved characters plus `/` so object path separators stay literal in `x-amz-copy-source`.
const RFC3986_KEY_PATH: &AsciiSet = &RFC3986_SEGMENT.remove(b'/');

/// Race-free cooperative cancellation signal that wakes in-flight `tokio::select!` callers immediately.
#[derive(Debug, Default)]
pub struct CancelSignal {
    cancelled: AtomicBool,
    notify: Notify,
}

impl CancelSignal {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let notified = self.notify.notified();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

/// Callback for operational status logs (retries, multipart part progress, etc.).
pub type LogFn = Arc<dyn Fn(&str) + Send + Sync>;

pub fn noop_log() -> LogFn {
    Arc::new(|_| {})
}

/// Percent-encode `bucket/key` for the S3 `x-amz-copy-source` header.
///
/// Preserves `/` path separators in `key` while encoding spaces, `#`, `?`, `+`, `%`,
/// non-ASCII UTF-8 bytes, etc.
pub fn encode_copy_source(bucket: &str, key: &str) -> String {
    let encoded_bucket = utf8_percent_encode(bucket, RFC3986_SEGMENT);
    let encoded_key = utf8_percent_encode(key, RFC3986_KEY_PATH);
    format!("{encoded_bucket}/{encoded_key}")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageClassKind {
    StandardIa,
    Standard,
    Other(String),
}

impl StorageClassKind {
    pub fn from_object_storage_class(sc: Option<&ObjectStorageClass>) -> Self {
        match sc {
            Some(ObjectStorageClass::StandardIa) => Self::StandardIa,
            Some(ObjectStorageClass::Standard) | None => Self::Standard,
            Some(other) => {
                let s = other.as_str();
                if s.eq_ignore_ascii_case("STANDARD_IA") {
                    Self::StandardIa
                } else if s.eq_ignore_ascii_case("STANDARD") {
                    Self::Standard
                } else {
                    Self::Other(s.to_string())
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectSummary {
    pub key: String,
    pub size: u64,
    pub storage_class: StorageClassKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartRange {
    /// 1-based S3 multipart part number (`1..=10_000`).
    pub part_number: i32,
    /// Inclusive starting byte offset.
    pub start: u64,
    /// Inclusive ending byte offset (`start <= end_inclusive`).
    pub end_inclusive: u64,
}

impl PartRange {
    pub fn len(&self) -> u64 {
        self.end_inclusive - self.start + 1
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    pub fn range_header(&self) -> String {
        format!("bytes={}-{}", self.start, self.end_inclusive)
    }
}

/// Split an object of `total_size` bytes into S3/R2-compliant multipart copy byte ranges.
///
/// Guarantees:
/// - All non-last parts have the exact same size (`effective_part_size`, required by Cloudflare R2).
/// - `MIN_PART_SIZE <= effective_part_size <= MAX_SINGLE_COPY_SIZE`.
/// - Total part count is at most `MAX_MULTIPART_PARTS` (10,000), auto-scaling part size up if needed.
/// - Exact contiguous coverage of `[0, total_size - 1]`.
pub fn compute_part_ranges(total_size: u64, preferred_part_size: u64) -> Result<Vec<PartRange>> {
    if total_size == 0 {
        bail!("cannot compute multipart ranges for a 0-byte object");
    }
    if !(MIN_PART_SIZE..=MAX_SINGLE_COPY_SIZE).contains(&preferred_part_size) {
        bail!(
            "part size {} bytes is outside valid S3/R2 bounds ({}..={})",
            preferred_part_size,
            MIN_PART_SIZE,
            MAX_SINGLE_COPY_SIZE
        );
    }

    let min_for_limit = total_size.div_ceil(MAX_MULTIPART_PARTS);
    let effective_part_size = preferred_part_size.max(min_for_limit).max(MIN_PART_SIZE);

    if effective_part_size > MAX_SINGLE_COPY_SIZE {
        bail!(
            "object size {} bytes exceeds maximum multipart limit ({} parts * {} bytes)",
            total_size,
            MAX_MULTIPART_PARTS,
            MAX_SINGLE_COPY_SIZE
        );
    }

    let num_parts = total_size.div_ceil(effective_part_size);
    let mut parts = Vec::with_capacity(num_parts as usize);
    let mut offset = 0u64;
    let mut part_number = 1i32;

    while offset < total_size {
        let end_inclusive = (offset + effective_part_size)
            .min(total_size)
            .saturating_sub(1);
        parts.push(PartRange {
            part_number,
            start: offset,
            end_inclusive,
        });
        offset = end_inclusive + 1;
        part_number += 1;
    }

    Ok(parts)
}

#[derive(Debug, Clone)]
pub struct ConvertOptions {
    pub multipart_threshold: u64,
    pub part_size: u64,
    pub part_concurrency: usize,
    pub max_retries: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConvertOutcome {
    SingleCopy,
    MultipartCopy { parts: usize },
    AlreadyStandard,
}

pub fn retry_policy(max_retries: usize) -> ExponentialBuilder {
    ExponentialBuilder::default()
        .with_min_delay(Duration::from_millis(250))
        .with_max_delay(Duration::from_secs(15))
        .with_max_times(max_retries)
        .with_jitter()
}

pub fn is_retryable_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
}

pub fn is_retryable_error_code(code: &str) -> bool {
    matches!(
        code,
        "SlowDown"
            | "RequestTimeout"
            | "InternalError"
            | "ServiceUnavailable"
            | "Throttling"
            | "ThrottlingException"
            | "TooManyRequests"
            | "OperationAborted"
            | "RequestLimitExceeded"
    )
}

/// Decide whether an AWS SDK S3 error is transient and worth retrying with `backon`.
pub fn is_retryable_sdk_error<E>(err: &SdkError<E, HttpResponse>) -> bool
where
    E: ProvideErrorMetadata,
{
    match err {
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) => true,
        SdkError::ResponseError(resp_err) => is_retryable_status(resp_err.raw().status().as_u16()),
        SdkError::ServiceError(svc_err) => {
            if is_retryable_status(svc_err.raw().status().as_u16()) {
                return true;
            }
            if let Some(code) = svc_err.err().code()
                && is_retryable_error_code(code)
            {
                return true;
            }
            false
        }
        _ => false,
    }
}

/// Run an S3 API call with `backon` retries, retry logging, and immediate Ctrl-C cancellation.
async fn retry_cancellable<T, E, F, Fut>(
    op_label: &str,
    max_retries: usize,
    cancel: &CancelSignal,
    log: &LogFn,
    mut make_fut: F,
) -> Result<T>
where
    E: ProvideErrorMetadata + std::error::Error + fmt::Debug + Send + Sync + 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, SdkError<E, HttpResponse>>>,
{
    if cancel.is_cancelled() {
        bail!("cancelled ({op_label})");
    }

    let label = op_label.to_string();
    let log_cb = Arc::clone(log);

    let retry_fut = (|| make_fut())
        .retry(retry_policy(max_retries))
        .when(|err| !cancel.is_cancelled() && is_retryable_sdk_error(err))
        .notify(move |err, dur| {
            log_cb(&format!(
                "[retry] {label} failed, retrying in {:.2}s: {}",
                dur.as_secs_f64(),
                DisplayErrorContext(err)
            ));
        });

    tokio::select! {
        biased;
        _ = cancel.cancelled() => bail!("cancelled ({op_label})"),
        res = retry_fut => res.map_err(|err| anyhow!("{op_label}: {}", DisplayErrorContext(&err))),
    }
}

/// Stream objects from `ListObjectsV2` page-by-page without loading the entire bucket into memory.
pub fn list_objects_stream(
    client: Client,
    bucket: String,
    prefix: Option<String>,
    single_key: Option<String>,
    max_retries: usize,
    cancel: Arc<CancelSignal>,
    log: LogFn,
) -> impl Stream<Item = Result<ObjectSummary>> {
    struct ListState {
        client: Client,
        bucket: String,
        effective_prefix: Option<String>,
        single_key: Option<String>,
        max_retries: usize,
        cancel: Arc<CancelSignal>,
        log: LogFn,
        continuation_token: Option<String>,
        done: bool,
    }

    let effective_prefix = single_key.clone().or(prefix);

    let initial_state = ListState {
        client,
        bucket,
        effective_prefix,
        single_key,
        max_retries,
        cancel,
        log,
        continuation_token: None,
        done: false,
    };

    let page_stream = stream::try_unfold(initial_state, |mut state| async move {
        if state.done || state.cancel.is_cancelled() {
            return Ok(None);
        }

        let client = state.client.clone();
        let bucket = state.bucket.clone();
        let prefix = state.effective_prefix.clone();
        let token = state.continuation_token.clone();

        let page_res = retry_cancellable(
            "ListObjectsV2",
            state.max_retries,
            &state.cancel,
            &state.log,
            || {
                let client = client.clone();
                let bucket = bucket.clone();
                let prefix = prefix.clone();
                let token = token.clone();
                async move {
                    let mut req = client.list_objects_v2().bucket(bucket);
                    if let Some(p) = prefix {
                        req = req.prefix(p);
                    }
                    if let Some(t) = token {
                        req = req.continuation_token(t);
                    }
                    req.send().await
                }
            },
        )
        .await;

        let page = match page_res {
            Ok(page) => page,
            Err(_) if state.cancel.is_cancelled() => return Ok(None),
            Err(err) => return Err(err),
        };

        let mut items = Vec::with_capacity(page.contents().len());
        let mut found_exact_key = false;

        for obj in page.contents() {
            let Some(key) = obj.key() else {
                continue;
            };
            if let Some(target_key) = &state.single_key {
                if key != target_key {
                    continue;
                }
                found_exact_key = true;
            }
            let size = u64::try_from(obj.size().unwrap_or(0)).unwrap_or(0);
            let storage_class = StorageClassKind::from_object_storage_class(obj.storage_class());
            items.push(ObjectSummary {
                key: key.to_string(),
                size,
                storage_class,
            });
            if found_exact_key {
                break;
            }
        }

        if found_exact_key || !page.is_truncated().unwrap_or(false) {
            state.done = true;
            state.continuation_token = None;
        } else {
            state.continuation_token = page.next_continuation_token().map(str::to_string);
            if state.continuation_token.is_none() {
                state.done = true;
            }
        }

        Ok(Some((items, state)))
    });

    page_stream.flat_map(|page_res| match page_res {
        Ok(items) => stream::iter(items.into_iter().map(Ok)).left_stream(),
        Err(err) => stream::once(async move { Err(err) }).right_stream(),
    })
}

/// Convert a single `STANDARD_IA` object in place to `STANDARD` without downloading or uploading data.
///
/// The exact same key path is preserved:
/// - Objects `<= options.multipart_threshold` use a single atomic `CopyObject` with
///   `MetadataDirective::Copy`.
/// - Objects `> options.multipart_threshold` use `HeadObject` -> `CreateMultipartUpload`
///   (preserving all HTTP & custom metadata) -> parallel `UploadPartCopy` -> `CompleteMultipartUpload`,
///   and automatically call `AbortMultipartUpload` on any failure so the original object remains untouched.
pub async fn convert_object_to_standard(
    client: &Client,
    bucket: &str,
    object: &ObjectSummary,
    options: &ConvertOptions,
    cancel: &Arc<CancelSignal>,
    log: &LogFn,
) -> Result<ConvertOutcome> {
    if cancel.is_cancelled() {
        bail!("cancelled before converting '{}'", object.key);
    }

    if object.size <= options.multipart_threshold {
        copy_object_single(client, bucket, &object.key, options.max_retries, cancel, log).await?;
        Ok(ConvertOutcome::SingleCopy)
    } else {
        copy_object_multipart(client, bucket, object, options, cancel, log).await
    }
}

async fn copy_object_single(
    client: &Client,
    bucket: &str,
    key: &str,
    max_retries: usize,
    cancel: &CancelSignal,
    log: &LogFn,
) -> Result<()> {
    let copy_source = encode_copy_source(bucket, key);
    let op_label = format!("CopyObject '{key}'");

    retry_cancellable(&op_label, max_retries, cancel, log, || {
        let copy_source = copy_source.clone();
        async move {
            client
                .copy_object()
                .bucket(bucket)
                .key(key)
                .copy_source(copy_source)
                .storage_class(StorageClass::Standard)
                .metadata_directive(MetadataDirective::Copy)
                .send()
                .await
        }
    })
    .await?;

    Ok(())
}

async fn copy_object_multipart(
    client: &Client,
    bucket: &str,
    object: &ObjectSummary,
    options: &ConvertOptions,
    cancel: &Arc<CancelSignal>,
    log: &LogFn,
) -> Result<ConvertOutcome> {
    let key = &object.key;

    // 1. Fetch authoritative metadata and exact size via HeadObject.
    let head = retry_cancellable(
        &format!("HeadObject '{key}'"),
        options.max_retries,
        cancel,
        log,
        || async { client.head_object().bucket(bucket).key(key).send().await },
    )
    .await?;

    if head.storage_class() == Some(&StorageClass::Standard) {
        return Ok(ConvertOutcome::AlreadyStandard);
    }

    let total_size = match head.content_length() {
        Some(len) if len >= 0 => len as u64,
        _ => object.size,
    };

    if total_size <= options.multipart_threshold {
        copy_object_single(client, bucket, key, options.max_retries, cancel, log).await?;
        return Ok(ConvertOutcome::SingleCopy);
    }

    let parts = compute_part_ranges(total_size, options.part_size)
        .with_context(|| format!("failed to plan multipart copy for key '{key}'"))?;
    let total_parts = parts.len();

    let content_type = head.content_type().map(str::to_string);
    let content_disposition = head.content_disposition().map(str::to_string);
    let content_encoding = head.content_encoding().map(str::to_string);
    let content_language = head.content_language().map(str::to_string);
    let cache_control = head.cache_control().map(str::to_string);
    let custom_metadata = head.metadata().cloned();
    let expires = parse_head_expires(&head);

    // 2. Initiate multipart upload at the EXACT same key with StorageClass::Standard + all metadata.
    //    The existing object remains live and unmodified until CompleteMultipartUpload succeeds.
    let create_out = retry_cancellable(
        &format!("CreateMultipartUpload '{key}'"),
        options.max_retries,
        cancel,
        log,
        || {
            let content_type = content_type.clone();
            let content_disposition = content_disposition.clone();
            let content_encoding = content_encoding.clone();
            let content_language = content_language.clone();
            let cache_control = cache_control.clone();
            let custom_metadata = custom_metadata.clone();
            async move {
                let mut req = client
                    .create_multipart_upload()
                    .bucket(bucket)
                    .key(key)
                    .storage_class(StorageClass::Standard);

                if let Some(v) = content_type {
                    req = req.content_type(v);
                }
                if let Some(v) = content_disposition {
                    req = req.content_disposition(v);
                }
                if let Some(v) = content_encoding {
                    req = req.content_encoding(v);
                }
                if let Some(v) = content_language {
                    req = req.content_language(v);
                }
                if let Some(v) = cache_control {
                    req = req.cache_control(v);
                }
                if let Some(v) = expires {
                    req = req.expires(v);
                }
                if let Some(map) = custom_metadata
                    && !map.is_empty()
                {
                    req = req.set_metadata(Some(map));
                }

                req.send().await
            }
        },
    )
    .await?;

    let upload_id = create_out
        .upload_id()
        .ok_or_else(|| anyhow!("CreateMultipartUpload returned no upload_id for key '{key}'"))?
        .to_string();

    // 3. Copy all byte ranges server-side via parallel UploadPartCopy calls, then CompleteMultipartUpload.
    let copy_result = execute_multipart_parts_and_complete(
        client,
        bucket,
        key,
        &upload_id,
        parts,
        options.part_concurrency,
        options.max_retries,
        cancel,
        log,
    )
    .await;

    match copy_result {
        Ok(()) => Ok(ConvertOutcome::MultipartCopy { parts: total_parts }),
        Err(err) => {
            // Always clean up the incomplete multipart upload (with a short bounded timeout even
            // after Ctrl-C) so no orphan storage is billed and the original object remains intact.
            if let Err(abort_err) = abort_multipart_upload(client, bucket, key, &upload_id).await {
                return Err(err.context(format!(
                    "also failed to abort multipart upload '{upload_id}' for '{key}': {abort_err:#}"
                )));
            }
            Err(err)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_multipart_parts_and_complete(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: Vec<PartRange>,
    part_concurrency: usize,
    max_retries: usize,
    cancel: &Arc<CancelSignal>,
    log: &LogFn,
) -> Result<()> {
    let copy_source = Arc::new(encode_copy_source(bucket, key));
    let concurrency = part_concurrency.max(1);
    let total_parts = parts.len();
    let done_parts = Arc::new(AtomicUsize::new(0));
    let log_every = (total_parts / 10).clamp(1, 10);

    let mut completed_parts: Vec<CompletedPart> = stream::iter(parts)
        .map(|part| {
            let copy_source = Arc::clone(&copy_source);
            let cancel = Arc::clone(cancel);
            let log = Arc::clone(log);
            let done_parts = Arc::clone(&done_parts);
            async move {
                let range_header = part.range_header();
                let op_label =
                    format!("UploadPartCopy '{key}' part {}/{total_parts} ({range_header})", part.part_number);

                let resp = retry_cancellable(&op_label, max_retries, &cancel, &log, || {
                    let copy_source = Arc::clone(&copy_source);
                    let range_header = range_header.clone();
                    async move {
                        client
                            .upload_part_copy()
                            .bucket(bucket)
                            .key(key)
                            .upload_id(upload_id)
                            .part_number(part.part_number)
                            .copy_source(copy_source.as_str())
                            .copy_source_range(range_header)
                            .send()
                            .await
                    }
                })
                .await?;

                let etag = resp
                    .copy_part_result()
                    .and_then(|r| r.e_tag())
                    .ok_or_else(|| {
                        anyhow!(
                            "UploadPartCopy returned no ETag for key '{key}' part {}",
                            part.part_number
                        )
                    })?
                    .to_string();

                let finished = done_parts.fetch_add(1, Ordering::Relaxed) + 1;
                if total_parts >= 4 && finished < total_parts && finished.is_multiple_of(log_every)
                {
                    log(&format!(
                        "[multipart] '{key}': {finished}/{total_parts} parts copied"
                    ));
                }

                Ok::<CompletedPart, anyhow::Error>(
                    CompletedPart::builder()
                        .part_number(part.part_number)
                        .e_tag(etag)
                        .build(),
                )
            }
        })
        .buffer_unordered(concurrency)
        .try_collect()
        .await?;

    if cancel.is_cancelled() {
        bail!("cancelled before CompleteMultipartUpload for '{key}'");
    }

    // S3 / R2 require completed parts in strictly ascending part_number order.
    completed_parts.sort_by_key(|p| p.part_number().unwrap_or(0));

    let multipart_upload = CompletedMultipartUpload::builder()
        .set_parts(Some(completed_parts))
        .build();

    retry_cancellable(
        &format!("CompleteMultipartUpload '{key}'"),
        max_retries,
        cancel,
        log,
        || {
            let multipart_upload = multipart_upload.clone();
            async move {
                client
                    .complete_multipart_upload()
                    .bucket(bucket)
                    .key(key)
                    .upload_id(upload_id)
                    .multipart_upload(multipart_upload)
                    .send()
                    .await
            }
        },
    )
    .await?;

    Ok(())
}

async fn abort_multipart_upload(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<()> {
    let abort_fut = (|| async {
        client
            .abort_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .send()
            .await
    })
    .retry(retry_policy(2))
    .when(is_retryable_sdk_error);

    tokio::time::timeout(Duration::from_secs(15), abort_fut)
        .await
        .map_err(|_| anyhow!("AbortMultipartUpload timed out after 15s for '{key}' ({upload_id})"))?
        .map_err(|err| {
            anyhow!(
                "AbortMultipartUpload failed for '{key}' ({upload_id}): {}",
                DisplayErrorContext(&err)
            )
        })?;

    Ok(())
}

fn parse_head_expires(
    head: &aws_sdk_s3::operation::head_object::HeadObjectOutput,
) -> Option<DateTime> {
    if let Some(raw) = head.expires_string() {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if let Ok(dt) = DateTime::from_str(trimmed, DateTimeFormat::HttpDate) {
                return Some(dt);
            }
            if let Ok(dt) = DateTime::from_str(trimmed, DateTimeFormat::DateTime) {
                return Some(dt);
            }
        }
    }
    #[allow(deprecated)]
    head.expires().copied()
}
