use std::path::PathBuf;

use anyhow::Result;
use chirpstack_iotdb_connector::{config::Config, consumer, init_logging};
use clap::Parser;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "chirpstack-iotdb-connector",
    version,
    about = "Writes ChirpStack integration events to Apache IoTDB"
)]
struct Cli {
    /// Path to the configuration file
    #[arg(short, long, value_name = "FILE")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = Config::load(&cli.config)?;
    init_logging(&config.logging)?;
    info!(
        version = env!("CARGO_PKG_VERSION"),
        "Starting chirpstack-iotdb-connector"
    );
    consumer::run(config).await
}
