use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};

use infrequent2standard::config::{R2Config, build_s3_client};
use infrequent2standard::pipeline::{
    ProgressReporter, ProgressSnapshot, RunOptions, format_bytes, run_migration,
    verify_all_standard,
};
use infrequent2standard::s3::{
    CancelSignal, ConvertOptions, LogFn, MAX_SINGLE_COPY_SIZE, MIN_PART_SIZE,
};

const MIB: u64 = 1024 * 1024;

#[derive(Debug, Parser)]
#[command(
    name = "infrequent2standard",
    version,
    about = "Convert Cloudflare R2 objects in-place from STANDARD_IA (Infrequent Access) to STANDARD without download/upload round-trips"
)]
struct Cli {
    /// Path to .env file (defaults to .env in current working directory if present)
    #[arg(long)]
    env_file: Option<PathBuf>,

    /// Scan and print what would be converted without modifying any objects
    #[arg(long)]
    dry_run: bool,

    /// Only scan/convert objects whose key starts with this prefix
    #[arg(long, conflicts_with = "key")]
    prefix: Option<String>,

    /// Only scan/convert a single exact object key (useful for testing)
    #[arg(long, conflicts_with = "prefix")]
    key: Option<String>,

    /// Maximum concurrent object conversions
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(usize))]
    concurrency: usize,

    /// Maximum concurrent >threshold multipart object conversions
    #[arg(long, default_value_t = 4)]
    multipart_concurrency: usize,

    /// Maximum concurrent UploadPartCopy calls per multipart object
    #[arg(long, default_value_t = 8)]
    part_concurrency: usize,

    /// Objects strictly larger than this size (MiB) use multipart UploadPartCopy (5..=5120)
    #[arg(long, default_value_t = 100)]
    multipart_threshold_mib: u64,

    /// Part size (MiB) for multipart UploadPartCopy (5..=5120; auto-scaled up if >10,000 parts)
    #[arg(long, default_value_t = 64)]
    part_size_mib: u64,

    /// Per-request HTTP read timeout in seconds
    #[arg(long, default_value_t = 120)]
    timeout_secs: u64,

    /// Maximum retry attempts per S3 API request on transient errors
    #[arg(long, default_value_t = 5)]
    max_retries: usize,

    /// Skip the post-conversion ListObjectsV2 verification scan
    #[arg(long)]
    no_verify: bool,

    /// Write any failed object keys (one per line) to this file
    #[arg(long)]
    failed_log: Option<PathBuf>,

    /// Print every converted object key
    #[arg(short, long)]
    verbose: bool,
}

struct TerminalProgress {
    pb: ProgressBar,
    dry_run: bool,
}

impl TerminalProgress {
    fn new(dry_run: bool) -> Self {
        let pb = ProgressBar::with_draw_target(None, ProgressDrawTarget::stderr_with_hz(4));
        pb.set_style(
            ProgressStyle::with_template("{spinner:.cyan} [{elapsed_precise}] {msg}")
                .expect("valid indicatif template"),
        );
        pb.enable_steady_tick(Duration::from_millis(150));
        pb.set_message("Listing objects...");
        Self { pb, dry_run }
    }

    fn finish_clear(&self) {
        self.pb.finish_and_clear();
    }
}

impl ProgressReporter for TerminalProgress {
    fn log(&self, msg: &str) {
        self.pb.println(msg);
    }

    fn update(&self, s: ProgressSnapshot) {
        if self.dry_run {
            self.pb.set_message(format!(
                "scanned: {} | IA: {} ({}) | std: {}",
                s.scanned,
                s.converted,
                format_bytes(s.converted_bytes),
                s.skipped_standard
            ));
        } else {
            self.pb.set_message(format!(
                "scanned: {} | active: {} ({}) | done: {} ({}) | std: {} | err: {}",
                s.scanned,
                s.in_flight,
                format_bytes(s.in_flight_bytes),
                s.converted,
                format_bytes(s.converted_bytes),
                s.skipped_standard,
                s.failed
            ));
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<ExitCode> {
    let cli = Cli::parse();

    validate_cli(&cli)?;

    let cfg = R2Config::load(cli.env_file.as_deref())?;
    let client = build_s3_client(&cfg, Duration::from_secs(cli.timeout_secs));

    let multipart_threshold = cli.multipart_threshold_mib * MIB;
    let part_size = cli.part_size_mib * MIB;

    eprintln!(
        "Bucket: {} | Endpoint: {} | Mode: {}",
        cfg.bucket,
        cfg.endpoint,
        if cli.dry_run { "DRY RUN" } else { "CONVERT" }
    );
    if let Some(prefix) = &cli.prefix {
        eprintln!("Scope: prefix='{prefix}'");
    } else if let Some(key) = &cli.key {
        eprintln!("Scope: key='{key}'");
    } else {
        eprintln!("Scope: entire bucket");
    }
    eprintln!(
        "Settings: concurrency={}, multipart_concurrency={}, part_concurrency={}, threshold={}, part_size={}, timeout={}s, max_retries={}",
        cli.concurrency,
        cli.multipart_concurrency,
        cli.part_concurrency,
        format_bytes(multipart_threshold),
        format_bytes(part_size),
        cli.timeout_secs,
        cli.max_retries
    );

    let progress = Arc::new(TerminalProgress::new(cli.dry_run));
    let cancel = CancelSignal::new();
    {
        let cancel = Arc::clone(&cancel);
        let progress = Arc::clone(&progress);
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                progress.log(
                    "Received Ctrl-C: cancelling in-flight requests and aborting active multipart uploads (press Ctrl-C again to force exit)...",
                );
                cancel.cancel();
                if tokio::signal::ctrl_c().await.is_ok() {
                    eprintln!("\nForce exiting.");
                    std::process::exit(130);
                }
            }
        });
    }

    let options = RunOptions {
        prefix: cli.prefix.clone(),
        single_key: cli.key.clone(),
        dry_run: cli.dry_run,
        concurrency: cli.concurrency,
        multipart_concurrency: cli.multipart_concurrency,
        convert: ConvertOptions {
            multipart_threshold,
            part_size,
            part_concurrency: cli.part_concurrency,
            max_retries: cli.max_retries,
        },
        verbose: cli.verbose,
    };

    let summary = run_migration(
        &client,
        &cfg.bucket,
        &options,
        Arc::clone(&cancel),
        Arc::clone(&progress) as Arc<dyn ProgressReporter>,
    )
    .await?;

    progress.finish_clear();

    if let Some(target_key) = &cli.key
        && summary.scanned_objects == 0
        && !summary.cancelled
    {
        bail!(
            "key '{}' was not found in bucket '{}'",
            target_key,
            cfg.bucket
        );
    }

    print_run_summary(&summary);

    if !summary.failed.is_empty()
        && let Some(path) = &cli.failed_log
    {
        write_failed_log(path, &summary.failed)?;
        eprintln!(
            "Wrote {} failed key(s) to {}",
            summary.failed.len(),
            path.display()
        );
    }

    if summary.cancelled {
        eprintln!(
            "Interrupted by Ctrl-C. Re-run the command to resume safely (STANDARD objects are skipped)."
        );
        return Ok(ExitCode::from(130));
    }

    if !summary.failed.is_empty() {
        eprintln!(
            "{} object(s) failed after retries. Re-run the command to retry only the remaining STANDARD_IA objects.",
            summary.failed.len()
        );
        return Ok(ExitCode::FAILURE);
    }

    if !cli.dry_run && !cli.no_verify {
        eprintln!("\nVerifying storage classes across scope...");
        let stderr_log: LogFn = Arc::new(|msg: &str| eprintln!("{msg}"));
        let verify = verify_all_standard(
            &client,
            &cfg.bucket,
            cli.prefix.clone(),
            cli.key.clone(),
            cli.max_retries,
            Arc::clone(&cancel),
            stderr_log,
        )
        .await?;

        eprintln!(
            "Verification complete in {:.2}s: total={}, STANDARD={}, remaining STANDARD_IA={} ({}), other={}",
            verify.elapsed_secs,
            verify.total_objects,
            verify.standard_objects,
            verify.remaining_ia_objects,
            format_bytes(verify.remaining_ia_bytes),
            verify.other_class_objects,
        );

        if verify.cancelled {
            eprintln!("Verification interrupted by Ctrl-C.");
            return Ok(ExitCode::from(130));
        }

        if verify.remaining_ia_objects > 0 {
            eprintln!("WARNING: some STANDARD_IA objects still remain:");
            for key in &verify.sample_remaining_ia_keys {
                eprintln!("  - {key}");
            }
            return Ok(ExitCode::FAILURE);
        }
        if verify.other_class_objects > 0 {
            eprintln!(
                "NOTE: {} object(s) have a non-STANDARD/non-STANDARD_IA storage class.",
                verify.other_class_objects
            );
        }
    }

    Ok(ExitCode::SUCCESS)
}

fn validate_cli(cli: &Cli) -> Result<()> {
    if cli.concurrency == 0 {
        bail!("--concurrency must be >= 1");
    }
    if cli.multipart_concurrency == 0 {
        bail!("--multipart-concurrency must be >= 1");
    }
    if cli.part_concurrency == 0 {
        bail!("--part-concurrency must be >= 1");
    }
    if cli.timeout_secs == 0 {
        bail!("--timeout-secs must be >= 1");
    }
    let threshold = cli.multipart_threshold_mib.saturating_mul(MIB);
    if !(MIN_PART_SIZE..=MAX_SINGLE_COPY_SIZE).contains(&threshold) {
        bail!("--multipart-threshold-mib must be between 5 and 5120 MiB");
    }
    let part_size = cli.part_size_mib.saturating_mul(MIB);
    if !(MIN_PART_SIZE..=MAX_SINGLE_COPY_SIZE).contains(&part_size) {
        bail!("--part-size-mib must be between 5 and 5120 MiB");
    }
    Ok(())
}

fn print_run_summary(summary: &infrequent2standard::pipeline::RunSummary) {
    let label = if summary.dry_run {
        "DRY RUN SUMMARY"
    } else {
        "CONVERSION SUMMARY"
    };
    let action_label = if summary.dry_run {
        "Planned"
    } else {
        "Converted"
    };

    eprintln!("\n=== {label} ===");
    eprintln!(
        "Scanned:             {} objects ({})",
        summary.scanned_objects,
        format_bytes(summary.scanned_bytes)
    );
    eprintln!(
        "Already STANDARD:    {} objects ({})",
        summary.already_standard_objects,
        format_bytes(summary.already_standard_bytes)
    );
    if summary.other_class_objects > 0 {
        eprintln!(
            "Other storage class: {} objects ({})",
            summary.other_class_objects,
            format_bytes(summary.other_class_bytes)
        );
    }
    eprintln!(
        "{action_label} (single):    {} objects ({})",
        summary.ia_single_objects,
        format_bytes(summary.ia_single_bytes)
    );
    eprintln!(
        "{action_label} (multipart): {} objects ({}, {} total parts)",
        summary.ia_multipart_objects,
        format_bytes(summary.ia_multipart_bytes),
        summary.multipart_parts_total
    );
    eprintln!(
        "{action_label} total:       {} objects ({})",
        summary.converted_or_planned_objects(),
        format_bytes(summary.converted_or_planned_bytes())
    );
    eprintln!(
        "Write Class A ops:   ~{}",
        summary.estimated_write_class_a_ops
    );
    if !summary.dry_run {
        eprintln!("Failed:              {}", summary.failed.len());
    }
    eprintln!("Elapsed:             {:.2}s", summary.elapsed_secs);

    if !summary.failed.is_empty() {
        eprintln!("\nFailed objects (up to 20 shown):");
        for f in summary.failed.iter().take(20) {
            eprintln!("  - {} ({}): {}", f.key, format_bytes(f.size), f.error);
        }
    }
}

fn write_failed_log(
    path: &PathBuf,
    failed: &[infrequent2standard::pipeline::FailedObject],
) -> Result<()> {
    let file = File::create(path)
        .with_context(|| format!("failed to create failed log '{}'", path.display()))?;
    let mut writer = BufWriter::new(file);
    for f in failed {
        writeln!(writer, "{}", f.key)?;
    }
    writer.flush()?;
    Ok(())
}
