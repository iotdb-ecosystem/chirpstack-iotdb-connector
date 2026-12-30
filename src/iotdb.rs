use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use iotdb_client::{Session, SessionConfig, SessionPoolConfig, TableSessionPool, Tablet, Value};
use tracing::{debug, info};

use crate::config::{self, Iotdb as IotdbConfig};
use crate::mapping::{MappedRow, TimestampPrecision};
use crate::schema::{self, TableId};

/// Blocking writer around the Apache IoTDB Rust native client.
///
/// The client is synchronous, so callers in an async context should invoke
/// [`IotdbWriter::write_rows`] from `tokio::task::spawn_blocking`.
pub struct IotdbWriter {
    pool: TableSessionPool,
    table_prefix: String,
    max_rows_per_tablet: usize,
}

impl IotdbWriter {
    /// Connects to IoTDB, optionally creates the database/tables and resolves
    /// the server timestamp precision.
    pub fn connect(cfg: &IotdbConfig) -> Result<(Self, TimestampPrecision)> {
        if !config::is_identifier(&cfg.database) {
            bail!(
                "iotdb.database must match [A-Za-z_][A-Za-z0-9_]*: {}",
                cfg.database
            );
        }
        if !config::is_identifier(&cfg.table_prefix) {
            bail!(
                "iotdb.table_prefix must match [A-Za-z_][A-Za-z0-9_]*: {}",
                cfg.table_prefix
            );
        }

        let mut session = Session::new(build_session_config(cfg, None)?);
        session
            .open()
            .map_err(|e| anyhow!("connect to IoTDB: {e}"))?;

        let precision = match initialize_session(cfg, &mut session) {
            Ok(precision) => precision,
            Err(err) => {
                let _ = session.close();
                return Err(err);
            }
        };
        let _ = session.close();

        let pool_config = SessionPoolConfig {
            session: build_session_config(cfg, Some(&cfg.database))?,
            max_size: cfg.max_connections,
            min_size: 0,
            ..Default::default()
        };
        let pool = TableSessionPool::new(pool_config).context("create IoTDB session pool")?;

        info!(
            database = %cfg.database,
            table_prefix = %cfg.table_prefix,
            precision = precision.as_str(),
            "IoTDB connection initialized"
        );

        Ok((
            Self {
                pool,
                table_prefix: cfg.table_prefix.clone(),
                max_rows_per_tablet: cfg.max_rows_per_tablet,
            },
            precision,
        ))
    }

    /// Writes mapped rows in batches. Rows are grouped by table and split into
    /// Tablets of at most `max_rows_per_tablet` rows.
    pub fn write_rows(&self, rows: &[MappedRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }

        let mut grouped: BTreeMap<TableId, Vec<&MappedRow>> = BTreeMap::new();
        for row in rows {
            grouped.entry(row.table).or_default().push(row);
        }

        for (table, table_rows) in grouped {
            let mut session = self
                .pool
                .acquire()
                .map_err(|e| anyhow!("acquire IoTDB session: {e}"))?;
            for chunk in table_rows.chunks(self.max_rows_per_tablet) {
                let tablet = build_tablet(&self.table_prefix, table, chunk)?;
                session.insert_tablet(&tablet).map_err(|e| {
                    anyhow!(
                        "write {} rows to {}: {e}",
                        chunk.len(),
                        schema::table_name(&self.table_prefix, table)
                    )
                })?;
            }
        }

        debug!(rows = rows.len(), "IoTDB rows written");
        Ok(())
    }
}

fn initialize_session(cfg: &IotdbConfig, session: &mut Session) -> Result<TimestampPrecision> {
    if cfg.auto_create {
        session
            .execute_non_query(&schema::create_database_sql(&cfg.database))
            .with_context(|| format!("create IoTDB database {}", cfg.database))?;
    }
    session
        .execute_non_query(&format!("USE {}", cfg.database))
        .with_context(|| format!("select IoTDB database {}", cfg.database))?;

    if cfg.auto_create {
        for table in TableId::ALL {
            let ddl = schema::create_table_sql(&cfg.table_prefix, table);
            session.execute_non_query(&ddl).with_context(|| {
                format!(
                    "create IoTDB table {}",
                    schema::table_name(&cfg.table_prefix, table)
                )
            })?;
        }
    }

    let detected = match detect_timestamp_precision(session) {
        Ok(precision) => Some(precision),
        Err(err) => {
            debug!(error = %format!("{err:#}"), "could not detect IoTDB timestamp precision");
            None
        }
    };

    match cfg.timestamp_precision {
        TimestampPrecision::Auto => detected.ok_or_else(|| {
            anyhow!(
                "unable to determine IoTDB timestamp precision; set iotdb.timestamp_precision to ms, us or ns"
            )
        }),
        configured => {
            if let Some(detected) = detected
                && detected != configured
            {
                bail!(
                    "iotdb.timestamp_precision={} does not match the IoTDB server precision {}",
                    configured.as_str(),
                    detected.as_str()
                );
            }
            Ok(configured)
        }
    }
}

fn build_session_config(cfg: &IotdbConfig, database: Option<&str>) -> Result<SessionConfig> {
    let query_timeout_ms = i64::try_from(cfg.query_timeout_ms)
        .context("iotdb.query_timeout_ms is too large for the IoTDB client")?;
    let config = SessionConfig {
        username: cfg.username.clone(),
        password: cfg.password.clone(),
        sql_dialect: "table".into(),
        database: database.map(str::to_string),
        connect_timeout: Duration::from_millis(cfg.connect_timeout_ms),
        query_timeout_ms,
        enable_rpc_compression: cfg.enable_rpc_compression,
        ..Default::default()
    };
    config
        .with_node_urls(&cfg.endpoints)
        .map_err(|e| anyhow!("invalid iotdb.endpoints: {e}"))
}

fn detect_timestamp_precision(session: &mut Session) -> Result<TimestampPrecision> {
    match query_show_variables(session) {
        Ok(Some(precision)) => return Ok(precision),
        Ok(None) => {}
        Err(err) => {
            debug!(error = %format!("{err:#}"), "SHOW VARIABLES did not report timestamp precision")
        }
    }

    let mut dataset = session
        .execute_query("SELECT now() FROM information_schema.databases LIMIT 1")
        .context("query IoTDB now()")?;
    let row = dataset
        .next_row()
        .context("read IoTDB now() result")?
        .ok_or_else(|| anyhow!("IoTDB now() returned no rows"))?;
    drop(dataset);

    let value = row
        .values
        .first()
        .ok_or_else(|| anyhow!("IoTDB now() returned no value"))?;
    let ticks = value_as_i64(value)
        .ok_or_else(|| anyhow!("IoTDB now() returned an unsupported value: {value:?}"))?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("read system clock")?
        .as_millis() as i64;

    precision_from_epoch_ticks(ticks, now_ms)
}

fn query_show_variables(session: &mut Session) -> Result<Option<TimestampPrecision>> {
    let mut dataset = session
        .execute_query("SHOW VARIABLES")
        .context("query SHOW VARIABLES")?;
    let columns = dataset.columns().to_vec();
    let Some(variable_index) = columns
        .iter()
        .position(|column| column.eq_ignore_ascii_case("variable"))
    else {
        return Ok(None);
    };
    let Some(value_index) = columns
        .iter()
        .position(|column| column.eq_ignore_ascii_case("value"))
    else {
        return Ok(None);
    };

    let mut precision = None;
    while let Some(row) = dataset.next_row().context("read SHOW VARIABLES result")? {
        let Some(variable) = row.values.get(variable_index).and_then(value_as_string) else {
            continue;
        };
        if normalize_variable_name(&variable) != "timestampprecision" {
            continue;
        }
        if let Some(value) = row.values.get(value_index).and_then(value_as_string) {
            precision = parse_precision(&value);
        }
        break;
    }

    Ok(precision)
}

fn normalize_variable_name(value: &str) -> String {
    value
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '_')
        .flat_map(char::to_lowercase)
        .collect()
}

fn parse_precision(value: &str) -> Option<TimestampPrecision> {
    match value.trim().to_ascii_lowercase().as_str() {
        "ms" | "millisecond" | "milliseconds" => Some(TimestampPrecision::Ms),
        "us" | "microsecond" | "microseconds" => Some(TimestampPrecision::Us),
        "ns" | "nanosecond" | "nanoseconds" => Some(TimestampPrecision::Ns),
        _ => None,
    }
}

fn value_as_string(value: &Value) -> Option<String> {
    match value {
        Value::String(value) | Value::Text(value) => Some(value.clone()),
        Value::Boolean(value) => Some(value.to_string()),
        Value::Int32(value) => Some(value.to_string()),
        Value::Int64(value) | Value::Timestamp(value) => Some(value.to_string()),
        Value::Float(value) => Some(value.to_string()),
        Value::Double(value) => Some(value.to_string()),
        _ => None,
    }
}

fn value_as_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Int64(value) | Value::Timestamp(value) => Some(*value),
        Value::Int32(value) => Some(i64::from(*value)),
        Value::String(value) | Value::Text(value) => value.trim().parse().ok(),
        _ => None,
    }
}

fn precision_from_epoch_ticks(ticks: i64, now_ms: i64) -> Result<TimestampPrecision> {
    if ticks <= 0 || now_ms <= 0 {
        bail!("cannot determine IoTDB timestamp precision from ticks={ticks}, now_ms={now_ms}");
    }
    let ratio = ticks as f64 / now_ms as f64;
    if (0.1..=10.0).contains(&ratio) {
        Ok(TimestampPrecision::Ms)
    } else if (100.0..=10_000.0).contains(&ratio) {
        Ok(TimestampPrecision::Us)
    } else if (100_000.0..=10_000_000.0).contains(&ratio) {
        Ok(TimestampPrecision::Ns)
    } else {
        bail!(
            "cannot determine IoTDB timestamp precision from ticks={ticks} (expected epoch ms/us/ns); set iotdb.timestamp_precision explicitly"
        )
    }
}

fn build_tablet(prefix: &str, table: TableId, rows: &[&MappedRow]) -> Result<Tablet> {
    let schema = schema::schema(prefix, table);
    let column_count = schema.columns.len();
    let names = schema
        .columns
        .iter()
        .map(|column| column.name.to_string())
        .collect::<Vec<_>>();
    let types = schema
        .columns
        .iter()
        .map(|column| column.data_type)
        .collect::<Vec<_>>();
    let categories = schema
        .columns
        .iter()
        .map(|column| column.category)
        .collect::<Vec<_>>();

    let mut tablet = Tablet::new_table(schema.name.clone(), names, types, categories)
        .map_err(|e| anyhow!("create IoTDB tablet for {}: {e}", schema.name))?;

    for row in rows {
        if row.table != table {
            bail!(
                "row table {:?} does not match tablet table {table:?}",
                row.table
            );
        }
        if row.values.len() != column_count {
            bail!(
                "row for table {} has {} values, schema has {column_count}",
                schema.name,
                row.values.len()
            );
        }
        let cells = row
            .values
            .iter()
            .map(|value| {
                if value.is_null() {
                    None
                } else {
                    Some(value.clone())
                }
            })
            .collect::<Vec<_>>();
        tablet
            .add_row(row.timestamp, cells)
            .map_err(|e| anyhow!("add row to IoTDB tablet {}: {e}", schema.name))?;
    }

    Ok(tablet)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iotdb_client::{ColumnCategory, TSDataType};

    #[test]
    fn classifies_epoch_timestamps() {
        let now_ms = 1_700_000_000_000i64;
        assert_eq!(
            precision_from_epoch_ticks(now_ms, now_ms).unwrap(),
            TimestampPrecision::Ms
        );
        assert_eq!(
            precision_from_epoch_ticks(now_ms * 1_000, now_ms).unwrap(),
            TimestampPrecision::Us
        );
        assert_eq!(
            precision_from_epoch_ticks(now_ms * 1_000_000, now_ms).unwrap(),
            TimestampPrecision::Ns
        );
        assert!(precision_from_epoch_ticks(1, now_ms).is_err());
        assert!(precision_from_epoch_ticks(-1, now_ms).is_err());
    }

    #[test]
    fn parses_precision_names() {
        assert_eq!(parse_precision("ms"), Some(TimestampPrecision::Ms));
        assert_eq!(parse_precision("US"), Some(TimestampPrecision::Us));
        assert_eq!(
            parse_precision(" nanosecond "),
            Some(TimestampPrecision::Ns)
        );
        assert_eq!(parse_precision("seconds"), None);
    }

    #[test]
    fn normalizes_variable_names() {
        assert_eq!(
            normalize_variable_name("timestamp_precision"),
            "timestampprecision"
        );
        assert_eq!(
            normalize_variable_name("Timestamp Precision"),
            "timestampprecision"
        );
        assert_eq!(normalize_variable_name("other"), "other");
    }

    fn sample_row(table: TableId) -> MappedRow {
        let schema = schema::schema("chirpstack", table);
        let values = schema
            .columns
            .iter()
            .map(|column| sample_value(column.data_type, column.category))
            .collect();
        MappedRow {
            table,
            timestamp: 1_700_000_000_000,
            values,
        }
    }

    fn sample_value(data_type: TSDataType, category: ColumnCategory) -> Value {
        match data_type {
            TSDataType::Boolean => Value::Boolean(true),
            TSDataType::Int32 => Value::Int32(1),
            TSDataType::Int64 => Value::Int64(1),
            TSDataType::Float => Value::Float(1.0),
            TSDataType::Double => Value::Double(1.0),
            TSDataType::String => {
                if category == ColumnCategory::Tag {
                    Value::String("tag".into())
                } else {
                    Value::String("field".into())
                }
            }
            other => panic!("unexpected test data type {other:?}"),
        }
    }

    #[test]
    fn builds_tablets_matching_schema() {
        for table in TableId::ALL {
            let row = sample_row(table);
            let tablet = build_tablet("chirpstack", table, &[&row]).unwrap();
            let schema = schema::schema("chirpstack", table);
            assert_eq!(tablet.table_name(), schema.name);
            assert_eq!(tablet.row_count(), 1);
            assert_eq!(
                tablet.measurements(),
                schema
                    .columns
                    .iter()
                    .map(|column| column.name.to_string())
                    .collect::<Vec<_>>()
                    .as_slice()
            );
            assert_eq!(
                tablet.types(),
                schema
                    .columns
                    .iter()
                    .map(|column| column.data_type)
                    .collect::<Vec<_>>()
                    .as_slice()
            );
            assert_eq!(
                tablet.column_categories(),
                Some(
                    schema
                        .columns
                        .iter()
                        .map(|column| column.category)
                        .collect::<Vec<_>>()
                        .as_slice()
                )
            );
        }
    }

    #[test]
    fn rejects_rows_that_do_not_match_the_schema() {
        let mut row = sample_row(TableId::Ack);
        row.values.pop();
        let err = build_tablet("chirpstack", TableId::Ack, &[&row]).unwrap_err();
        assert!(err.to_string().contains("schema has"));
    }

    #[test]
    fn rejects_rows_for_another_table() {
        let row = sample_row(TableId::Ack);
        let err = build_tablet("chirpstack", TableId::Uplink, &[&row]).unwrap_err();
        assert!(err.to_string().contains("does not match"));
    }
}
