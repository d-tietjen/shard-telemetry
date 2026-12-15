use std::env;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::ValueEnum;
use serde::Serialize;
use shard_telemetry::{
    EmbeddedEvictionPolicy, EmbeddedMemoryProfile, EmbeddedTelemetryConfig,
    EmbeddedTelemetryRuntime, NativeClientConfig, S3ObjectStoreConfig, ShardTelemetryClient,
};

use crate::{Result, input::MIB};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Arm {
    Embedded,
    Declared,
    Native,
    LoggerOtlp,
}

impl Arm {
    pub fn remote(self) -> bool {
        matches!(self, Self::Native | Self::LoggerOtlp)
    }
}

#[derive(Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    Reader,
    Writer,
}

#[derive(Serialize)]
pub struct Config {
    pub tenant: String,
    pub shards: u32,
    pub partitions: u32,
    pub ram: u64,
    pub profile: Profile,
    pub timeout_seconds: u64,
    pub linger_micros: u64,
    pub max_request_bytes: usize,
    pub region: Option<String>,
    pub s3: bool,
    pub cpu_set: String,
    pub revision: String,
    pub run: String,
    pub cores: u32,
}

pub fn number(name: &str, default: u64) -> Result<u64> {
    match env::var(name) {
        Ok(s) => Ok(s.parse()?),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(e.into()),
    }
}

fn required(name: &str) -> Result<String> {
    env::var(name)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| format!("set {name}").into())
}

impl Config {
    pub fn from_env(profile: Profile, cores: u32) -> Result<Self> {
        let s3 = env::var("ST_S3_BUCKET").is_ok_and(|v| !v.is_empty());
        let cfg = Self {
            tenant: required("ST_TENANT")?,
            shards: required("ST_SHARDS")?.parse()?,
            partitions: number("ST_TENANT_PARTITIONS", 256)?.try_into()?,
            ram: required("ST_MAX_RAM_BYTES")?.parse()?,
            profile,
            timeout_seconds: number("ST_FLUSH_TIMEOUT_SECONDS", 600)?,
            linger_micros: number("ST_APPEND_LINGER_MICROS", 250)?,
            max_request_bytes: number("ST_LOAD_MAX_REQUEST_BYTES", 16 << 20)?.try_into()?,
            region: s3.then(|| required("ST_S3_REGION")).transpose()?,
            s3,
            cpu_set: required("ST_CPU_SET")?,
            revision: required("ST_REVISION")?,
            run: required("ST_RUN_ID")?,
            cores,
        };
        if cfg.shards == 0
            || cfg.partitions == 0
            || cfg.ram == 0
            || cores == 0
            || !(1..=16 * MIB).contains(&cfg.max_request_bytes)
            || !(1..=86400).contains(&cfg.timeout_seconds)
            || cfg.revision.len() != 40
            || !cfg.revision.bytes().all(|x| x.is_ascii_hexdigit())
        {
            return Err("invalid topology, revision, timeout or positive byte limits".into());
        }
        if s3 {
            let prefix = required("ST_S3_PREFIX")?;
            if prefix
                .split('/')
                .any(|part| matches!(part, "" | "." | ".."))
            {
                return Err("use a dedicated non-empty S3 prefix".into());
            }
        }
        Ok(cfg)
    }

    pub fn open(&self) -> Result<Arc<EmbeddedTelemetryRuntime>> {
        self.open_with_budget(self.ram)
    }

    pub fn open_with_budget(&self, engine_bytes: u64) -> Result<Arc<EmbeddedTelemetryRuntime>> {
        if engine_bytes == 0 || engine_bytes > self.ram {
            return Err("invalid engine allowance".into());
        }
        let path = PathBuf::from(required("ST_ENGINE_DATA_DIR")?).join("data");
        let eviction = if self.s3 {
            EmbeddedEvictionPolicy::OffloadToS3(S3ObjectStoreConfig {
                bucket: required("ST_S3_BUCKET")?,
                region: self.region.clone(),
                prefix: required("ST_S3_PREFIX")?,
                endpoint: None,
                allow_http: false,
                virtual_hosted_style: false,
            })
        } else {
            EmbeddedEvictionPolicy::Delete
        };
        let mut store =
            EmbeddedTelemetryConfig::bounded(&path, Duration::from_secs(86400), eviction).store;
        // Corpus timestamps may be historical. Preserve all original rows.
        store.retention = None;
        store.shard_count = self.shards;
        store.tenant_partitions = self.partitions;
        store.append_linger = Duration::from_micros(self.linger_micros);
        let profile = match self.profile {
            Profile::Reader => EmbeddedMemoryProfile::Reader,
            Profile::Writer => EmbeddedMemoryProfile::Writer,
        };
        let config = EmbeddedTelemetryConfig::new(store)
            .with_memory_profile(profile, engine_bytes)
            .with_shutdown_flush_timeout(Duration::from_secs(self.timeout_seconds));
        let _ = config.memory_plan()?;
        // Only claim a fresh directory after admission. Never delete caller data.
        std::fs::create_dir(&path)?;
        let db = EmbeddedTelemetryRuntime::open(config)?;
        if db.is_read_only() {
            return Err("writer needs an empty dedicated prefix".into());
        }
        Ok(Arc::new(db))
    }
}

pub fn token() -> Result<String> {
    required("ST_TOKEN")
}

pub fn endpoint(name: &str, default: u16) -> Result<SocketAddr> {
    let port = number(name, u64::from(default))?.try_into()?;
    Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
}

pub fn client() -> Result<ShardTelemetryClient> {
    let config =
        NativeClientConfig::new(endpoint("ST_NATIVE_PORT", 32101)?).with_auth_token(token()?);
    Ok(ShardTelemetryClient::new(config)?)
}

pub fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?)
}
