use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct R2Config {
    pub endpoint: String,
    pub bucket: String,
    pub key_id: String,
    pub secret_key: String,
}

impl R2Config {
    /// Load R2 credentials and bucket settings from an optional `.env` file
    /// (falling back to `.env` in the current directory if present) and process env vars.
    pub fn load(env_file: Option<&Path>) -> Result<Self> {
        match env_file {
            Some(path) => {
                dotenvy::from_path(path)
                    .with_context(|| format!("failed to load env file '{}'", path.display()))?;
            }
            None => {
                if let Err(err) = dotenvy::dotenv()
                    && !err.not_found()
                {
                    return Err(err).context("failed to parse .env file");
                }
            }
        }

        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup<F>(mut lookup: F) -> Result<Self>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let endpoint_raw = required_var(&mut lookup, "R2_ENDPOINT")?;
        let bucket = required_var(&mut lookup, "R2_BUCKET")?;
        let key_id = required_var(&mut lookup, "R2_KEY_ID")?;
        let secret_key = required_var(&mut lookup, "R2_SECRET_KEY")?;

        let endpoint = endpoint_raw.trim_end_matches('/').to_string();
        if !(endpoint.starts_with("https://") || endpoint.starts_with("http://")) {
            bail!(
                "R2_ENDPOINT must start with https:// or http:// (got '{}')",
                endpoint
            );
        }
        if bucket.contains('/') {
            bail!(
                "R2_BUCKET must be a bucket name without '/' (got '{}')",
                bucket
            );
        }

        Ok(Self {
            endpoint,
            bucket,
            key_id,
            secret_key,
        })
    }
}

fn required_var<F>(lookup: &mut F, name: &str) -> Result<String>
where
    F: FnMut(&str) -> Option<String>,
{
    let val = lookup(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());

    match val {
        Some(v) => Ok(v),
        None => bail!(
            "missing required environment variable {name} (check your .env file or environment)"
        ),
    }
}

/// Build an `aws_sdk_s3::Client` tuned specifically for Cloudflare R2:
/// - `region = "auto"`
/// - path-style addressing (`force_path_style(true)`)
/// - `WhenRequired` request/response checksum behavior (avoids R2 501 checksum errors)
/// - SDK retries disabled so `backon` manages retries cleanly without retry amplification
/// - bounded connect/read/attempt timeouts so stalled connections fail fast and retry
pub fn build_s3_client(cfg: &R2Config, request_timeout: Duration) -> Client {
    let credentials = Credentials::new(
        cfg.key_id.clone(),
        cfg.secret_key.clone(),
        None,
        None,
        "r2-env",
    );

    let attempt_timeout = request_timeout.saturating_add(Duration::from_secs(30));

    let timeout_config = TimeoutConfig::builder()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(request_timeout)
        .operation_attempt_timeout(attempt_timeout)
        .build();

    let s3_config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("auto"))
        .credentials_provider(credentials)
        .endpoint_url(cfg.endpoint.clone())
        .force_path_style(true)
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
        .retry_config(RetryConfig::disabled())
        .timeout_config(timeout_config)
        .build();

    Client::from_conf(s3_config)
}
