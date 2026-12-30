use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::mapping::TimestampPrecision;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub logging: Logging,
    pub redis: Redis,
    pub iotdb: Iotdb,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Logging {
    pub level: String,
    pub json: bool,
}

impl Default for Logging {
    fn default() -> Self {
        Self {
            level: "info".into(),
            json: false,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Redis {
    pub servers: Vec<String>,
    pub cluster: bool,
    pub key_prefix: String,
    pub consumer_group: String,
    pub consumer_name: String,
    pub block_ms: u64,
    pub batch_size: usize,
    pub claim_interval_ms: u64,
    pub claim_min_idle_ms: u64,
    pub reconnect_initial_ms: u64,
    pub reconnect_max_ms: u64,
}

impl Default for Redis {
    fn default() -> Self {
        Self {
            servers: vec!["redis://127.0.0.1/".into()],
            cluster: false,
            key_prefix: String::new(),
            consumer_group: "integration_iotdb".into(),
            consumer_name: "main".into(),
            block_ms: 5_000,
            batch_size: 200,
            claim_interval_ms: 60_000,
            claim_min_idle_ms: 60_000,
            reconnect_initial_ms: 1_000,
            reconnect_max_ms: 30_000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Iotdb {
    pub endpoints: Vec<String>,
    pub username: String,
    pub password: String,
    pub database: String,
    pub table_prefix: String,
    pub auto_create: bool,
    pub max_rows_per_tablet: usize,
    pub max_connections: usize,
    pub timestamp_precision: TimestampPrecision,
    pub connect_timeout_ms: u64,
    pub query_timeout_ms: u64,
    pub enable_rpc_compression: bool,
    pub retry_initial_ms: u64,
    pub retry_max_ms: u64,
}

impl Default for Iotdb {
    fn default() -> Self {
        Self {
            endpoints: vec!["127.0.0.1:6667".into()],
            username: "root".into(),
            password: "root".into(),
            database: "chirpstack".into(),
            table_prefix: "chirpstack".into(),
            auto_create: true,
            max_rows_per_tablet: 1_000,
            max_connections: 2,
            timestamp_precision: TimestampPrecision::Auto,
            connect_timeout_ms: 10_000,
            query_timeout_ms: 60_000,
            enable_rpc_compression: false,
            retry_initial_ms: 500,
            retry_max_ms: 30_000,
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("read configuration file {}", path.display()))?;
        let cfg: Config = toml::from_str(&raw)
            .with_context(|| format!("parse configuration file {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.logging.level.trim().is_empty() {
            bail!("logging.level must not be empty");
        }

        if self.redis.servers.is_empty() {
            bail!("redis.servers must contain at least one URL");
        }
        for server in &self.redis.servers {
            if server.trim().is_empty() {
                bail!("redis.servers must not contain empty URLs");
            }
        }
        if self.redis.consumer_group.trim().is_empty() {
            bail!("redis.consumer_group must not be empty");
        }
        if self.redis.consumer_name.trim().is_empty() {
            bail!("redis.consumer_name must not be empty");
        }
        if self.redis.batch_size == 0 {
            bail!("redis.batch_size must be greater than 0");
        }
        if self.redis.block_ms == 0 {
            bail!("redis.block_ms must be greater than 0");
        }
        if self.redis.claim_interval_ms == 0 {
            bail!("redis.claim_interval_ms must be greater than 0");
        }
        if self.redis.claim_min_idle_ms == 0 {
            bail!("redis.claim_min_idle_ms must be greater than 0");
        }
        if self.redis.reconnect_initial_ms == 0
            || self.redis.reconnect_max_ms < self.redis.reconnect_initial_ms
        {
            bail!(
                "redis.reconnect_max_ms must be greater than or equal to redis.reconnect_initial_ms"
            );
        }

        if self.iotdb.endpoints.is_empty() {
            bail!("iotdb.endpoints must contain at least one node URL");
        }
        for endpoint in &self.iotdb.endpoints {
            if endpoint.trim().is_empty() {
                bail!("iotdb.endpoints must not contain empty node URLs");
            }
        }
        if !is_identifier(&self.iotdb.database) {
            bail!(
                "iotdb.database must match [A-Za-z_][A-Za-z0-9_]*: {}",
                self.iotdb.database
            );
        }
        if !is_identifier(&self.iotdb.table_prefix) {
            bail!(
                "iotdb.table_prefix must match [A-Za-z_][A-Za-z0-9_]*: {}",
                self.iotdb.table_prefix
            );
        }
        if self.iotdb.max_rows_per_tablet == 0 {
            bail!("iotdb.max_rows_per_tablet must be greater than 0");
        }
        if self.iotdb.max_connections == 0 {
            bail!("iotdb.max_connections must be greater than 0");
        }
        if self.iotdb.connect_timeout_ms == 0 {
            bail!("iotdb.connect_timeout_ms must be greater than 0");
        }
        if self.iotdb.query_timeout_ms == 0 {
            bail!("iotdb.query_timeout_ms must be greater than 0");
        }
        if self.iotdb.retry_initial_ms == 0 || self.iotdb.retry_max_ms < self.iotdb.retry_initial_ms
        {
            bail!("iotdb.retry_max_ms must be greater than or equal to iotdb.retry_initial_ms");
        }

        Ok(())
    }
}

/// Database and table identifiers are interpolated into DDL statements, so
/// only accept plain SQL identifiers.
pub fn is_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"
[logging]
level = "debug"

[redis]
servers = ["redis://127.0.0.1:6379/0"]
consumer_group = "my_iotdb_group"
consumer_name = "connector-a"
batch_size = 50
block_ms = 1000

[iotdb]
endpoints = ["127.0.0.1:6667", "127.0.0.1:6668"]
username = "root"
password = "secret"
database = "chirpstack"
table_prefix = "cs"
max_rows_per_tablet = 250
timestamp_precision = "us"
"#;

    #[test]
    fn parses_sample_configuration() {
        let cfg: Config = toml::from_str(SAMPLE).unwrap();
        cfg.validate().unwrap();

        assert_eq!(cfg.logging.level, "debug");
        assert_eq!(cfg.redis.servers, vec!["redis://127.0.0.1:6379/0"]);
        assert_eq!(cfg.redis.consumer_group, "my_iotdb_group");
        assert_eq!(cfg.redis.consumer_name, "connector-a");
        assert_eq!(cfg.redis.batch_size, 50);
        assert_eq!(cfg.redis.block_ms, 1_000);
        assert_eq!(
            cfg.iotdb.endpoints,
            vec!["127.0.0.1:6667", "127.0.0.1:6668"]
        );
        assert_eq!(cfg.iotdb.password, "secret");
        assert_eq!(cfg.iotdb.database, "chirpstack");
        assert_eq!(cfg.iotdb.table_prefix, "cs");
        assert_eq!(cfg.iotdb.max_rows_per_tablet, 250);
        assert_eq!(cfg.iotdb.timestamp_precision, TimestampPrecision::Us);
    }

    #[test]
    fn defaults_are_valid() {
        let cfg = Config::default();
        cfg.validate().unwrap();
        assert_eq!(cfg.redis.consumer_group, "integration_iotdb");
        assert_eq!(cfg.iotdb.timestamp_precision, TimestampPrecision::Auto);
        assert_eq!(cfg.iotdb.database, "chirpstack");
    }

    #[test]
    fn rejects_unknown_fields() {
        let err = toml::from_str::<Config>("[iotdb]\nnot_a_field = 1\n").unwrap_err();
        assert!(err.to_string().contains("not_a_field"));
    }

    #[test]
    fn rejects_sql_unsafe_identifiers() {
        for bad in ["", "1abc", "a-b", "a b", "a;drop", "root.sg"] {
            let mut cfg = Config::default();
            cfg.iotdb.database = bad.into();
            assert!(cfg.validate().is_err(), "{bad:?} should be rejected");
        }
        for good in ["chirpstack", "_cs", "cs_1", "A1"] {
            assert!(is_identifier(good), "{good:?} should be accepted");
        }
    }

    #[test]
    fn rejects_empty_servers() {
        let mut cfg = Config::default();
        cfg.redis.servers.clear();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn loads_from_file() {
        let path = std::env::temp_dir().join(format!(
            "chirpstack-iotdb-connector-config-{}.toml",
            std::process::id()
        ));
        std::fs::write(&path, SAMPLE).unwrap();
        let cfg = Config::load(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(cfg.iotdb.table_prefix, "cs");
    }

    #[test]
    fn sample_configuration_file_is_valid() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("configuration")
            .join("chirpstack-iotdb-integration.toml");
        let cfg = Config::load(&path).unwrap();
        assert_eq!(cfg.iotdb.table_prefix, "chirpstack");
        assert_eq!(cfg.redis.consumer_group, "integration_iotdb");
    }
}
