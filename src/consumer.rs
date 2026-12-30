use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use redis::Value as RedisValue;
use redis::streams::{StreamAutoClaimReply, StreamId, StreamReadReply};
use tracing::{debug, error, info, warn};

use crate::config::{Config, Redis as RedisConfig};
use crate::iotdb::IotdbWriter;
use crate::mapping::{self, DecodedEvent, MappedRow, TimestampPrecision};

enum RedisConn {
    Single(redis::aio::MultiplexedConnection),
    Cluster(redis::cluster_async::ClusterConnection),
}

/// Runs the connector forever, reconnecting to Redis when the connection fails.
pub async fn run(config: Config) -> Result<()> {
    let iotdb_config = config.iotdb.clone();
    let (writer, precision) =
        tokio::task::spawn_blocking(move || IotdbWriter::connect(&iotdb_config))
            .await
            .context("IoTDB initialization task failed")??;
    let writer = Arc::new(writer);

    run_forever(config, writer, precision).await
}

async fn run_forever(
    config: Config,
    writer: Arc<IotdbWriter>,
    precision: TimestampPrecision,
) -> Result<()> {
    let initial = Duration::from_millis(config.redis.reconnect_initial_ms);
    let maximum = Duration::from_millis(config.redis.reconnect_max_ms);
    let mut backoff = initial;

    loop {
        match connect(&config.redis).await {
            Ok(mut conn) => {
                backoff = initial;
                if let Err(err) = run_connection(&mut conn, &config, &writer, precision).await {
                    error!(error = %format!("{err:#}"), "Redis consumer stopped; reconnecting");
                }
                tokio::time::sleep(initial).await;
            }
            Err(err) => {
                error!(error = %format!("{err:#}"), "connect to Redis failed; retrying");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(maximum);
            }
        }
    }
}

async fn run_connection(
    conn: &mut RedisConn,
    config: &Config,
    writer: &Arc<IotdbWriter>,
    precision: TimestampPrecision,
) -> Result<()> {
    let stream_key = format!("{}device:stream:event", config.redis.key_prefix);
    create_group(conn, &stream_key, &config.redis.consumer_group).await?;
    info!(
        stream = %stream_key,
        consumer_group = %config.redis.consumer_group,
        consumer = %config.redis.consumer_name,
        "Consuming ChirpStack integration events"
    );

    // Drain entries that are still pending for this consumer before reading new
    // entries. This recovers events if the process was stopped between reading
    // and acknowledging them.
    loop {
        let entries = xreadgroup(conn, &stream_key, &config.redis, "0", None).await?;
        if entries.is_empty() {
            break;
        }
        process_entries(conn, &stream_key, config, writer, precision, entries).await?;
    }

    let mut last_claim = Instant::now();
    loop {
        if last_claim.elapsed() >= Duration::from_millis(config.redis.claim_interval_ms) {
            claim_entries(conn, &stream_key, config, writer, precision).await?;
            last_claim = Instant::now();
        }

        let entries = xreadgroup(
            conn,
            &stream_key,
            &config.redis,
            ">",
            Some(config.redis.block_ms),
        )
        .await?;
        if !entries.is_empty() {
            process_entries(conn, &stream_key, config, writer, precision, entries).await?;
        }
    }
}

async fn connect(cfg: &RedisConfig) -> Result<RedisConn> {
    // Blocking XREADGROUP calls must be allowed to run for the configured
    // block duration. Redis' async client defaults to a 500 ms response
    // timeout, which would abort every blocking read.
    let response_timeout = Duration::from_millis(cfg.block_ms.saturating_add(30_000));
    if cfg.cluster {
        let client = redis::cluster::ClusterClientBuilder::new(cfg.servers.clone())
            .connection_timeout(Duration::from_secs(10))
            .response_timeout(response_timeout)
            .overall_response_timeout(None)
            .build()
            .context("build Redis cluster client")?;
        let connection = client
            .get_async_connection()
            .await
            .context("connect to Redis cluster")?;
        Ok(RedisConn::Cluster(connection))
    } else {
        let server = cfg
            .servers
            .first()
            .context("redis.servers must contain at least one URL")?;
        let client = redis::Client::open(server.as_str())
            .with_context(|| format!("open Redis URL {server}"))?;
        let connection_config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(10)))
            .set_response_timeout(Some(response_timeout));
        let connection = client
            .get_multiplexed_async_connection_with_config(&connection_config)
            .await
            .with_context(|| format!("connect to Redis {server}"))?;
        Ok(RedisConn::Single(connection))
    }
}

async fn execute<T: redis::FromRedisValue>(
    conn: &mut RedisConn,
    cmd: &redis::Cmd,
) -> redis::RedisResult<T> {
    match conn {
        RedisConn::Single(connection) => cmd.query_async(connection).await,
        RedisConn::Cluster(connection) => cmd.query_async(connection).await,
    }
}

async fn create_group(conn: &mut RedisConn, stream_key: &str, group: &str) -> Result<()> {
    let mut cmd = redis::cmd("XGROUP");
    cmd.arg("CREATE")
        .arg(stream_key)
        .arg(group)
        .arg("0")
        .arg("MKSTREAM");

    match execute::<String>(conn, &cmd).await {
        Ok(_) => Ok(()),
        Err(err) if err.to_string().contains("BUSYGROUP") => Ok(()),
        Err(err) => Err(err).with_context(|| format!("create Redis consumer group {group}")),
    }
}

async fn xreadgroup(
    conn: &mut RedisConn,
    stream_key: &str,
    cfg: &RedisConfig,
    id: &str,
    block_ms: Option<u64>,
) -> Result<Vec<StreamId>> {
    let mut cmd = redis::cmd("XREADGROUP");
    cmd.arg("GROUP")
        .arg(&cfg.consumer_group)
        .arg(&cfg.consumer_name)
        .arg("COUNT")
        .arg(cfg.batch_size);
    if let Some(block_ms) = block_ms {
        cmd.arg("BLOCK").arg(block_ms);
    }
    cmd.arg("STREAMS").arg(stream_key).arg(id);

    let reply: Option<StreamReadReply> = execute(conn, &cmd).await.context("XREADGROUP")?;
    Ok(reply
        .map(|reply| {
            reply
                .keys
                .into_iter()
                .flat_map(|key| key.ids)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default())
}

async fn claim_entries(
    conn: &mut RedisConn,
    stream_key: &str,
    config: &Config,
    writer: &Arc<IotdbWriter>,
    precision: TimestampPrecision,
) -> Result<()> {
    let mut start = "0-0".to_string();
    loop {
        let mut cmd = redis::cmd("XAUTOCLAIM");
        cmd.arg(stream_key)
            .arg(&config.redis.consumer_group)
            .arg(&config.redis.consumer_name)
            .arg(config.redis.claim_min_idle_ms)
            .arg(&start)
            .arg("COUNT")
            .arg(config.redis.batch_size);

        let reply: StreamAutoClaimReply = execute(conn, &cmd).await.context("XAUTOCLAIM")?;
        let next = reply.next_stream_id.clone();
        if !reply.claimed.is_empty() {
            info!(
                count = reply.claimed.len(),
                "Reclaimed pending Redis stream entries"
            );
            process_entries(conn, stream_key, config, writer, precision, reply.claimed).await?;
        }

        if next == "0-0" || next == start {
            break;
        }
        start = next;
    }
    Ok(())
}

async fn process_entries(
    conn: &mut RedisConn,
    stream_key: &str,
    config: &Config,
    writer: &Arc<IotdbWriter>,
    precision: TimestampPrecision,
    entries: Vec<StreamId>,
) -> Result<()> {
    let (ack_ids, rows) = collect_batch(entries, precision);
    if !rows.is_empty() {
        debug!(rows = rows.len(), "Writing batch to IoTDB");
        write_with_retry(writer, rows, &config.iotdb).await;
    }
    if !ack_ids.is_empty() {
        ack(conn, stream_key, &config.redis.consumer_group, &ack_ids).await?;
    }
    Ok(())
}

/// Converts stream entries into rows. Entries are always returned for
/// acknowledgement: malformed or unsupported events are logged and dropped,
/// while valid events are acknowledged only after their rows have been written.
fn collect_batch(
    entries: Vec<StreamId>,
    precision: TimestampPrecision,
) -> (Vec<String>, Vec<MappedRow>) {
    let mut ack_ids = Vec::with_capacity(entries.len());
    let mut rows = Vec::new();

    for entry in entries {
        let id = entry.id.clone();
        if entry.map.is_empty() {
            warn!(stream_id = %id, "Dropping stream entry without fields");
            ack_ids.push(id);
            continue;
        }

        for (field, value) in &entry.map {
            let Some(payload) = stream_payload(value) else {
                warn!(stream_id = %id, event = %field, "Dropping non-binary stream field");
                continue;
            };
            let result = DecodedEvent::decode(field, payload)
                .and_then(|event| mapping::map_event(&event, precision));
            match result {
                Ok(mut event_rows) => rows.append(&mut event_rows),
                Err(err) => error!(
                    stream_id = %id,
                    event = %field,
                    error = %format!("{err:#}"),
                    "Dropping invalid ChirpStack event"
                ),
            }
        }

        ack_ids.push(id);
    }

    (ack_ids, rows)
}

fn stream_payload(value: &RedisValue) -> Option<&[u8]> {
    match value {
        RedisValue::BulkString(payload) => Some(payload),
        RedisValue::SimpleString(payload) => Some(payload.as_bytes()),
        _ => None,
    }
}

async fn write_with_retry(
    writer: &Arc<IotdbWriter>,
    rows: Vec<MappedRow>,
    cfg: &crate::config::Iotdb,
) {
    let rows = Arc::new(rows);
    let mut backoff = Duration::from_millis(cfg.retry_initial_ms);

    loop {
        let writer = Arc::clone(writer);
        let batch = Arc::clone(&rows);
        let result = tokio::task::spawn_blocking(move || writer.write_rows(batch.as_slice())).await;
        match result {
            Ok(Ok(())) => return,
            Ok(Err(err)) => warn!(
                error = %format!("{err:#}"),
                rows = rows.len(),
                "IoTDB write failed; retrying"
            ),
            Err(err) => error!(
                error = %err,
                rows = rows.len(),
                "IoTDB write task failed; retrying"
            ),
        }

        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_millis(cfg.retry_max_ms));
    }
}

async fn ack(conn: &mut RedisConn, stream_key: &str, group: &str, ids: &[String]) -> Result<()> {
    let mut cmd = redis::cmd("XACK");
    cmd.arg(stream_key).arg(group).arg(ids);
    let acked: i64 = execute(conn, &cmd).await.context("XACK")?;
    debug!(acked, "Acknowledged Redis stream entries");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use chirpstack_api::integration;
    use chirpstack_api::prost::Message;

    fn device_info() -> integration::DeviceInfo {
        integration::DeviceInfo {
            tenant_id: "t".into(),
            tenant_name: "tenant".into(),
            application_id: "a".into(),
            application_name: "application".into(),
            device_profile_id: "p".into(),
            device_profile_name: "profile".into(),
            device_name: "device".into(),
            dev_eui: "0102030405060708".into(),
            tags: HashMap::new(),
            ..Default::default()
        }
    }

    fn ack_event() -> integration::AckEvent {
        integration::AckEvent {
            deduplication_id: "d".into(),
            time: Some(chirpstack_api::pbjson_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            device_info: Some(device_info()),
            queue_item_id: "q".into(),
            acknowledged: true,
            f_cnt_down: 1,
        }
    }

    fn stream_entry(id: &str, field: &str, payload: Vec<u8>) -> StreamId {
        StreamId {
            id: id.into(),
            map: HashMap::from([(field.to_string(), RedisValue::BulkString(payload))]),
            ..Default::default()
        }
    }

    #[test]
    fn collects_rows_and_acknowledgements_from_stream_entries() {
        let payload = ack_event().encode_to_vec();
        let entries = vec![
            stream_entry("1-0", "ack", payload),
            stream_entry("2-0", "unknown", vec![1, 2, 3]),
            stream_entry("3-0", "ack", vec![0xff]),
            StreamId {
                id: "4-0".into(),
                ..Default::default()
            },
        ];

        let (ack_ids, rows) = collect_batch(entries, TimestampPrecision::Ms);
        assert_eq!(ack_ids, vec!["1-0", "2-0", "3-0", "4-0"]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].table, crate::schema::TableId::Ack);
        assert_eq!(
            rows[0].values.len(),
            crate::schema::columns(crate::schema::TableId::Ack).len()
        );
    }

    #[test]
    fn collects_uplink_and_payload_rows() {
        let event = integration::UplinkEvent {
            deduplication_id: "d".into(),
            time: Some(chirpstack_api::pbjson_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            device_info: Some(device_info()),
            object: Some(chirpstack_api::pbjson_types::Struct {
                fields: HashMap::from([(
                    "temperature".to_string(),
                    chirpstack_api::pbjson_types::Value::from(21.5),
                )]),
            }),
            ..Default::default()
        };
        let entries = vec![stream_entry("1-0", "up", event.encode_to_vec())];
        let (ack_ids, rows) = collect_batch(entries, TimestampPrecision::Ms);
        assert_eq!(ack_ids, vec!["1-0"]);
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .any(|row| row.table == crate::schema::TableId::Uplink)
        );
        assert!(
            rows.iter()
                .any(|row| row.table == crate::schema::TableId::FrmPayload)
        );
    }

    #[test]
    fn non_binary_field_values_are_dropped_but_acknowledged() {
        let entries = vec![StreamId {
            id: "1-0".into(),
            map: HashMap::from([("up".to_string(), RedisValue::Int(1))]),
            ..Default::default()
        }];
        let (ack_ids, rows) = collect_batch(entries, TimestampPrecision::Ms);
        assert_eq!(ack_ids, vec!["1-0"]);
        assert!(rows.is_empty());
    }

    #[test]
    fn stream_payload_accepts_binary_and_simple_strings() {
        assert_eq!(
            stream_payload(&RedisValue::BulkString(vec![1, 2])),
            Some(&[1, 2][..])
        );
        assert_eq!(
            stream_payload(&RedisValue::SimpleString("x".into())),
            Some(&b"x"[..])
        );
        assert_eq!(stream_payload(&RedisValue::Int(1)), None);
    }
}
