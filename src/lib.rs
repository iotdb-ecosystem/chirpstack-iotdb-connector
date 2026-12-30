pub mod config;
pub mod consumer;
pub mod iotdb;
pub mod mapping;
pub mod schema;

use std::str::FromStr;

use anyhow::{Result, anyhow};

use crate::config::Logging;

/// Initializes the tracing subscriber from the `[logging]` configuration.
pub fn init_logging(cfg: &Logging) -> Result<()> {
    let level = tracing::Level::from_str(&cfg.level)
        .map_err(|_| anyhow!("invalid logging.level {:?}", cfg.level))?;
    let builder = tracing_subscriber::fmt().with_max_level(level);
    if cfg.json {
        builder.json().init();
    } else {
        builder.init();
    }
    Ok(())
}
