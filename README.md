# infrequent2standard

Rust CLI to migrate Cloudflare R2 objects **in place** from Infrequent Access (`STANDARD_IA`) to `STANDARD` storage class without any download/upload round-trip.

## Guarantees & Behavior

- **Exact same object path (key)**: Keys are never renamed, normalized, or deleted.
  - Objects `<= 100 MiB` (configurable up to `5 GiB`) use server-side `CopyObject` onto the same key with `StorageClass = STANDARD` and `MetadataDirective = COPY` (atomic in-place replacement preserving all HTTP & custom metadata).
  - Objects `> 100 MiB` (such as multi-GB videos) use `HeadObject` -> `CreateMultipartUpload` (`StorageClass = STANDARD` + all original HTTP headers & `x-amz-meta-*` metadata) -> parallel server-side `UploadPartCopy` (default `64 MiB` chunks) -> `CompleteMultipartUpload`. Using chunked `UploadPartCopy` above 100 MiB prevents multi-GB single `CopyObject` calls from hitting Cloudflare R2 edge timeouts (`close_notify`). The original object stays untouched until `CompleteMultipartUpload` succeeds; on any error or `Ctrl-C`, `AbortMultipartUpload` is called automatically so no orphaned parts remain.
- **No download/upload round-trip**: All data movement is server-side inside Cloudflare R2.
- **Idempotent & resumable**: Objects already in `STANDARD` are skipped, so re-running safely picks up only remaining `STANDARD_IA` objects.
- **Automatic retries**: Transient errors (`408`, `429`, `5xx`, `SlowDown`, timeouts, connection errors) are retried with exponential backoff + jitter (`backon`).
- **Automatic verification**: After converting, runs a `ListObjectsV2` verification scan (disable with `--no-verify`) to confirm `0` `STANDARD_IA` objects remain.

## Configuration

Copy `.env.example` to `.env` and fill in your Cloudflare R2 values:

```env
R2_ENDPOINT=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
R2_BUCKET=your-bucket-name
R2_KEY_ID=your-r2-access-key-id
R2_SECRET_KEY=your-r2-secret-access-key
```

Before running on production:
1. Ensure the bucket's **Default Storage Class** in the Cloudflare dashboard is set to **Standard**.
2. Disable or update any **Object Lifecycle Rules** that transition objects to Infrequent Access.

## Usage

### 1. Dry-run first (recommended)

Scans the bucket without modifying anything and prints counts, total size, >4 GiB multipart objects, and estimated write Class A operations:

```bash
cargo run --release -- --dry-run
```

### 2. Test on a single file (e.g., one image or one >5 GiB video)

```bash
cargo run --release -- --key "path/to/large-video.mp4" --verbose
```

### 3. Convert a prefix or the entire bucket

```bash
# Single prefix
cargo run --release -- --prefix "videos/"

# Entire bucket (records any failed keys if retries are exhausted)
cargo run --release -- --failed-log failed-keys.txt
```

### Key Options

| Flag | Default | Description |
| --- | --- | --- |
| `--dry-run` | `false` | Scan and report without making any write API calls |
| `--env-file <PATH>` | `.env` | Load environment variables from a specific file |
| `--prefix <PREFIX>` | none | Restrict scan/conversion to keys starting with `<PREFIX>` |
| `--key <KEY>` | none | Restrict scan/conversion to a single exact key |
| `--concurrency <N>` | `32` | Max concurrent object conversions |
| `--multipart-concurrency <N>` | `4` | Max concurrent >threshold multipart objects |
| `--part-concurrency <N>` | `8` | Max concurrent `UploadPartCopy` requests per multipart object |
| `--multipart-threshold-mib <MIB>` | `100` | Objects strictly larger than this use multipart `UploadPartCopy` (`5..=5120`) |
| `--part-size-mib <MIB>` | `64` | Part size for `UploadPartCopy` (`5..=5120`, auto-scaled if >10,000 parts) |
| `--timeout-secs <SECS>` | `120` | Per-request HTTP read timeout in seconds |
| `--max-retries <N>` | `5` | Max retries per S3 API call on transient errors |
| `--no-verify` | `false` | Skip the post-conversion `ListObjectsV2` verification pass |
| `--failed-log <PATH>` | none | Write failed keys (one per line) to a file |
| `-v, --verbose` | `false` | Print every converted object key |
