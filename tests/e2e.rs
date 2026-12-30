//! End-to-end test against a real Redis server and IoTDB instance.
//!
//! The test is skipped unless both environment variables are set:
//!
//! * `CHIRPSTACK_IOTDB_TEST_ENDPOINTS` — comma-separated IoTDB node URLs, for
//!   example `127.0.0.1:6667`
//! * `CHIRPSTACK_IOTDB_TEST_REDIS` — Redis URL, for example
//!   `redis://127.0.0.1:6379/`
//!
//! Optional variables: `CHIRPSTACK_IOTDB_TEST_USERNAME` (default `root`) and
//! `CHIRPSTACK_IOTDB_TEST_PASSWORD` (default `root`).

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chirpstack_api::gw;
use chirpstack_api::pbjson_types;
use chirpstack_api::prost::Message;
use chirpstack_api::{common, integration};
use chirpstack_iotdb_connector::config::Config;
use chirpstack_iotdb_connector::consumer;
use chirpstack_iotdb_connector::mapping::TimestampPrecision;
use iotdb_client::{Session, SessionConfig, Value};

fn env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn device_info() -> integration::DeviceInfo {
    integration::DeviceInfo {
        tenant_id: "tenant-e2e".into(),
        tenant_name: "Tenant E2E".into(),
        application_id: "app-e2e".into(),
        application_name: "Application E2E".into(),
        device_profile_id: "profile-e2e".into(),
        device_profile_name: "Profile E2E".into(),
        device_name: "Device E2E".into(),
        dev_eui: "0102030405060708".into(),
        tags: HashMap::from([("site".to_string(), "e2e".to_string())]),
        ..Default::default()
    }
}

async fn query_rows(
    endpoints: Vec<String>,
    database: String,
    username: String,
    password: String,
    sql: String,
) -> Result<(Vec<String>, Vec<Vec<Value>>), String> {
    tokio::task::spawn_blocking(move || {
        let config = SessionConfig {
            username,
            password,
            sql_dialect: "table".into(),
            database: Some(database),
            connect_timeout: Duration::from_secs(5),
            query_timeout_ms: 15_000,
            ..Default::default()
        };
        let config = config
            .with_node_urls(&endpoints)
            .map_err(|error| error.to_string())?;
        let mut session = Session::new(config);
        session.open().map_err(|error| error.to_string())?;

        let result = (|| {
            let mut dataset = session
                .execute_query(&sql)
                .map_err(|error| error.to_string())?;
            let columns = dataset.columns().to_vec();
            let mut rows = Vec::new();
            while let Some(row) = dataset.next_row().map_err(|error| error.to_string())? {
                rows.push(row.values);
            }
            Ok((columns, rows))
        })();

        let _ = session.close();
        result
    })
    .await
    .map_err(|error| error.to_string())?
}

async fn drop_database(
    endpoints: Vec<String>,
    username: String,
    password: String,
    database: String,
) {
    tokio::task::spawn_blocking(move || {
        let config = SessionConfig {
            username,
            password,
            sql_dialect: "table".into(),
            connect_timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let config = config.with_node_urls(&endpoints).ok()?;
        let mut session = Session::new(config);
        session.open().ok()?;
        let _ = session.execute_non_query(&format!("DROP DATABASE {database}"));
        let _ = session.close();
        Some(())
    })
    .await
    .ok();
}

fn cell<'a>(columns: &[String], row: &'a [Value], name: &str) -> Option<&'a Value> {
    columns
        .iter()
        .position(|column| column.eq_ignore_ascii_case(name))
        .and_then(|index| row.get(index))
}

fn cell_string(columns: &[String], row: &[Value], name: &str) -> Option<String> {
    cell(columns, row, name).and_then(|value| match value {
        Value::String(value) | Value::Text(value) => Some(value.clone()),
        Value::Boolean(value) => Some(value.to_string()),
        Value::Int32(value) => Some(value.to_string()),
        Value::Int64(value) | Value::Timestamp(value) => Some(value.to_string()),
        Value::Float(value) => Some(value.to_string()),
        Value::Double(value) => Some(value.to_string()),
        _ => None,
    })
}

async fn table_rows(
    endpoints: &[String],
    database: &str,
    username: &str,
    password: &str,
    table: &str,
) -> Result<(Vec<String>, Vec<Vec<Value>>), String> {
    query_rows(
        endpoints.to_vec(),
        database.to_string(),
        username.to_string(),
        password.to_string(),
        format!("SELECT * FROM {table}"),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_chirpstack_events_to_iotdb() {
    let Some(endpoints) = env("CHIRPSTACK_IOTDB_TEST_ENDPOINTS") else {
        eprintln!("skipping: CHIRPSTACK_IOTDB_TEST_ENDPOINTS is not set");
        return;
    };
    let Some(redis_url) = env("CHIRPSTACK_IOTDB_TEST_REDIS") else {
        eprintln!("skipping: CHIRPSTACK_IOTDB_TEST_REDIS is not set");
        return;
    };
    let endpoints: Vec<String> = endpoints
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect();
    let username = env("CHIRPSTACK_IOTDB_TEST_USERNAME").unwrap_or_else(|| "root".into());
    let password = env("CHIRPSTACK_IOTDB_TEST_PASSWORD").unwrap_or_else(|| "root".into());

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let suffix = format!("{nanos}");
    let database = format!("chirpstack_it_{suffix}");
    let prefix = format!("cs_it_{suffix}");
    let stream_key = format!("it_{suffix}_device:stream:event");
    let group = format!("integration_iotdb_it_{suffix}");

    let mut config = Config::default();
    config.logging.level = "warn".into();
    config.redis.servers = vec![redis_url.clone()];
    config.redis.key_prefix = format!("it_{suffix}_");
    config.redis.consumer_group = group.clone();
    config.redis.consumer_name = "e2e".into();
    config.redis.block_ms = 1_000;
    config.redis.batch_size = 50;
    config.redis.claim_interval_ms = 1_000;
    config.redis.claim_min_idle_ms = 1_000;
    config.iotdb.endpoints = endpoints.clone();
    config.iotdb.username = username.clone();
    config.iotdb.password = password.clone();
    config.iotdb.database = database.clone();
    config.iotdb.table_prefix = prefix.clone();
    config.iotdb.timestamp_precision = TimestampPrecision::Auto;

    let redis_client = redis::Client::open(redis_url.as_str()).unwrap();
    let mut redis_conn = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();

    let consumer = tokio::spawn(consumer::run(config));

    let time = pbjson_types::Timestamp {
        seconds: 1_700_000_000,
        nanos: 500_000_000,
    };
    let device = device_info();

    let events: Vec<(&str, Vec<u8>)> = vec![
        (
            "up",
            integration::UplinkEvent {
                deduplication_id: "e2e-up".into(),
                time: Some(time),
                device_info: Some(device.clone()),
                dev_addr: "01020304".into(),
                adr: true,
                dr: 5,
                f_cnt: 7,
                f_port: 1,
                confirmed: false,
                data: b"hello".to_vec(),
                object: Some(pbjson_types::Struct {
                    fields: HashMap::from([
                        ("temperature".to_string(), pbjson_types::Value::from(21.5)),
                        (
                            "gps".to_string(),
                            pbjson_types::Value::from(HashMap::from([(
                                "latitude".to_string(),
                                pbjson_types::Value::from(52.1),
                            )])),
                        ),
                    ]),
                }),
                rx_info: vec![gw::UplinkRxInfo {
                    gateway_id: "gw-2".into(),
                    uplink_id: 12,
                    rssi: -80,
                    snr: 6.5,
                    ..Default::default()
                }],
                tx_info: Some(gw::UplinkTxInfo {
                    frequency: 868_100_000,
                    modulation: Some(gw::Modulation {
                        parameters: Some(gw::modulation::Parameters::Lora(
                            gw::LoraModulationInfo::default(),
                        )),
                    }),
                }),
                relay_rx_info: None,
                join_server_context: None,
                region_config_id: "eu868".into(),
            }
            .encode_to_vec(),
        ),
        (
            "status",
            integration::StatusEvent {
                deduplication_id: "e2e-status".into(),
                time: Some(time),
                device_info: Some(device.clone()),
                margin: 7,
                external_power_source: true,
                battery_level_unavailable: false,
                battery_level: 3.5,
            }
            .encode_to_vec(),
        ),
        (
            "join",
            integration::JoinEvent {
                deduplication_id: "e2e-join".into(),
                time: Some(time),
                device_info: Some(device.clone()),
                dev_addr: "01020304".into(),
                relay_rx_info: None,
                join_server_context: None,
                region_config_id: "eu868".into(),
            }
            .encode_to_vec(),
        ),
        (
            "ack",
            integration::AckEvent {
                deduplication_id: "e2e-ack".into(),
                time: Some(time),
                device_info: Some(device.clone()),
                queue_item_id: "queue-item".into(),
                acknowledged: true,
                f_cnt_down: 1,
            }
            .encode_to_vec(),
        ),
        (
            "txack",
            integration::TxAckEvent {
                downlink_id: 3,
                time: Some(time),
                device_info: Some(device.clone()),
                queue_item_id: "queue-item".into(),
                f_cnt_down: 4,
                gateway_id: "gw-2".into(),
                tx_info: None,
            }
            .encode_to_vec(),
        ),
        (
            "log",
            integration::LogEvent {
                time: Some(time),
                device_info: Some(device.clone()),
                level: integration::LogLevel::Warning as i32,
                code: integration::LogCode::Otaa as i32,
                description: "e2e log".into(),
                context: HashMap::from([("k".to_string(), "v".to_string())]),
            }
            .encode_to_vec(),
        ),
        (
            "location",
            integration::LocationEvent {
                deduplication_id: "e2e-location".into(),
                time: Some(time),
                device_info: Some(device),
                location: Some(common::Location {
                    latitude: 52.0,
                    longitude: 4.0,
                    altitude: 10.0,
                    source: common::LocationSource::Gps as i32,
                    accuracy: 5.0,
                }),
            }
            .encode_to_vec(),
        ),
    ];

    for (field, payload) in events {
        let _: String = redis::cmd("XADD")
            .arg(&stream_key)
            .arg("*")
            .arg(field)
            .arg(payload)
            .query_async(&mut redis_conn)
            .await
            .unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let uplink_table = format!("{prefix}_uplink");
    loop {
        match table_rows(&endpoints, &database, &username, &password, &uplink_table).await {
            Ok((columns, rows)) if !rows.is_empty() => {
                assert_eq!(
                    cell_string(&columns, &rows[0], "data_b64").as_deref(),
                    Some("aGVsbG8=")
                );
                assert_eq!(
                    cell_string(&columns, &rows[0], "gateway_id").as_deref(),
                    Some("gw-2")
                );
                assert_eq!(
                    cell_string(&columns, &rows[0], "rssi").as_deref(),
                    Some("-80")
                );
                let event_time_ms = 1_700_000_000_500i64;
                let stored_time: i64 = cell_string(&columns, &rows[0], "time")
                    .expect("time column")
                    .parse()
                    .expect("numeric time column");
                assert!(
                    stored_time == event_time_ms
                        || stored_time == event_time_ms * 1_000
                        || stored_time == event_time_ms * 1_000_000,
                    "unexpected stored timestamp {stored_time}"
                );
                let object_json = cell_string(&columns, &rows[0], "object_json").unwrap();
                let object: serde_json::Value = serde_json::from_str(&object_json).unwrap();
                assert_eq!(object["temperature"], 21.5);
                assert_eq!(object["gps"]["latitude"], 52.1);
                break;
            }
            result if tokio::time::Instant::now() < deadline => {
                eprintln!("waiting for uplink row: {result:?}");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            result => {
                consumer.abort();
                panic!("timed out waiting for IoTDB rows: {result:?}");
            }
        }
    }

    let frmpayload_table = format!("{prefix}_frmpayload");
    let (columns, rows) = loop {
        match table_rows(
            &endpoints,
            &database,
            &username,
            &password,
            &frmpayload_table,
        )
        .await
        {
            Ok((columns, rows)) if rows.len() == 2 => break (columns, rows),
            result if tokio::time::Instant::now() < deadline => {
                eprintln!("waiting for frmpayload rows: {result:?}");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            result => {
                consumer.abort();
                panic!("timed out waiting for IoTDB payload rows: {result:?}");
            }
        }
    };
    assert_eq!(rows.len(), 2);
    let keys: Vec<String> = rows
        .iter()
        .filter_map(|row| cell_string(&columns, row, "payload_key"))
        .collect();
    assert!(keys.contains(&"temperature".to_string()));
    assert!(keys.contains(&"gps_latitude".to_string()));

    let expectations = [
        ("status", "battery_level", "3.5"),
        ("join", "region_config_id", "eu868"),
        ("ack", "queue_item_id", "queue-item"),
        ("txack", "gateway_id", "gw-2"),
        ("log", "description", "e2e log"),
        ("location", "source", "GPS"),
    ];
    for (table, column, expected) in expectations {
        let (columns, rows) = table_rows(
            &endpoints,
            &database,
            &username,
            &password,
            &format!("{prefix}_{table}"),
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 1, "{table} row count");
        assert_eq!(
            cell_string(&columns, &rows[0], column).as_deref(),
            Some(expected),
            "{table}.{column}"
        );
    }

    consumer.abort();
    let _: i64 = redis::cmd("DEL")
        .arg(&stream_key)
        .query_async(&mut redis_conn)
        .await
        .unwrap_or_default();
    drop_database(endpoints, username, password, database).await;
}
