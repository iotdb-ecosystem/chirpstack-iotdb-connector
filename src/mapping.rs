use std::collections::HashMap;

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use chirpstack_api::prost::Message;
use chirpstack_api::{common, gw, integration, pbjson_types};
use iotdb_client::Value;
use serde::Deserialize;

use crate::schema::TableId;

/// Timestamp precision of the IoTDB server. `Auto` is only valid in the
/// configuration and must be resolved before events are mapped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TimestampPrecision {
    #[default]
    Auto,
    Ms,
    Us,
    Ns,
}

impl TimestampPrecision {
    pub fn is_auto(self) -> bool {
        matches!(self, Self::Auto)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Ms => "ms",
            Self::Us => "us",
            Self::Ns => "ns",
        }
    }

    /// Converts an epoch-millisecond timestamp (as carried by ChirpStack) into
    /// the server timestamp precision.
    pub fn scale_ms(self, timestamp_ms: i64) -> Result<i64> {
        match self {
            Self::Auto => bail!("IoTDB timestamp precision was not resolved"),
            Self::Ms => Ok(timestamp_ms),
            Self::Us => timestamp_ms
                .checked_mul(1_000)
                .ok_or_else(|| anyhow!("timestamp {timestamp_ms} overflows microseconds")),
            Self::Ns => timestamp_ms
                .checked_mul(1_000_000)
                .ok_or_else(|| anyhow!("timestamp {timestamp_ms} overflows nanoseconds")),
        }
    }
}

/// One row ready to be added to a Table-model [`iotdb_client::Tablet`].
#[derive(Debug, Clone)]
pub struct MappedRow {
    pub table: TableId,
    pub timestamp: i64,
    pub values: Vec<Value>,
}

/// Decoded ChirpStack integration event.
#[derive(Debug)]
pub enum DecodedEvent {
    Uplink(integration::UplinkEvent),
    Join(integration::JoinEvent),
    Ack(integration::AckEvent),
    TxAck(integration::TxAckEvent),
    Log(integration::LogEvent),
    Status(integration::StatusEvent),
    Location(integration::LocationEvent),
}

impl DecodedEvent {
    /// Decodes an event from the Redis Stream field name and payload used by
    /// ChirpStack's built-in Redis integration.
    pub fn decode(field: &str, payload: &[u8]) -> Result<Self> {
        Ok(match field {
            "up" => Self::Uplink(
                integration::UplinkEvent::decode(payload).context("decode uplink event")?,
            ),
            "join" => {
                Self::Join(integration::JoinEvent::decode(payload).context("decode join event")?)
            }
            "ack" => Self::Ack(integration::AckEvent::decode(payload).context("decode ack event")?),
            "txack" => {
                Self::TxAck(integration::TxAckEvent::decode(payload).context("decode txack event")?)
            }
            "log" => Self::Log(integration::LogEvent::decode(payload).context("decode log event")?),
            "status" => Self::Status(
                integration::StatusEvent::decode(payload).context("decode status event")?,
            ),
            "location" => Self::Location(
                integration::LocationEvent::decode(payload).context("decode location event")?,
            ),
            other => bail!("unknown stream event field {other:?}"),
        })
    }

    pub fn field_name(&self) -> &'static str {
        match self {
            Self::Uplink(_) => "up",
            Self::Join(_) => "join",
            Self::Ack(_) => "ack",
            Self::TxAck(_) => "txack",
            Self::Log(_) => "log",
            Self::Status(_) => "status",
            Self::Location(_) => "location",
        }
    }
}

/// Maps a decoded event to the rows written to IoTDB.
pub fn map_event(event: &DecodedEvent, precision: TimestampPrecision) -> Result<Vec<MappedRow>> {
    match event {
        DecodedEvent::Uplink(event) => map_uplink(event, precision),
        DecodedEvent::Join(event) => map_join(event, precision),
        DecodedEvent::Ack(event) => map_ack(event, precision),
        DecodedEvent::TxAck(event) => map_txack(event, precision),
        DecodedEvent::Log(event) => map_log(event, precision),
        DecodedEvent::Status(event) => map_status(event, precision),
        DecodedEvent::Location(event) => map_location(event, precision),
    }
}

fn device_info<'a>(
    info: Option<&'a integration::DeviceInfo>,
    event: &str,
) -> Result<&'a integration::DeviceInfo> {
    info.ok_or_else(|| anyhow!("{event} event has no device_info"))
}

fn event_time(
    time: Option<&pbjson_types::Timestamp>,
    precision: TimestampPrecision,
) -> Result<i64> {
    let time = time.ok_or_else(|| anyhow!("event has no timestamp"))?;
    let seconds_ms = time
        .seconds
        .checked_mul(1_000)
        .ok_or_else(|| anyhow!("event timestamp seconds out of range"))?;
    let millis = seconds_ms
        .checked_add(i64::from(time.nanos).div_euclid(1_000_000))
        .ok_or_else(|| anyhow!("event timestamp out of range"))?;
    precision.scale_ms(millis)
}

fn identity_values(di: &integration::DeviceInfo) -> Vec<Value> {
    vec![
        Value::String(di.tenant_id.clone()),
        Value::String(di.application_id.clone()),
        Value::String(di.device_profile_id.clone()),
        Value::String(di.dev_eui.clone()),
    ]
}

fn base_values(di: &integration::DeviceInfo) -> Result<Vec<Value>> {
    Ok(vec![
        Value::String(di.tenant_name.clone()),
        Value::String(di.application_name.clone()),
        Value::String(di.device_profile_name.clone()),
        Value::String(di.device_name.clone()),
        Value::String(device_class_name(di.device_class_enabled)),
        Value::String(json_string(&di.tags)?),
    ])
}

fn json_string<T: serde::Serialize + ?Sized>(value: &T) -> Result<String> {
    serde_json::to_string(value).context("serialize JSON field")
}

fn optional_json<T: serde::Serialize>(value: &Option<T>) -> Result<Value> {
    match value {
        Some(value) => Ok(Value::String(json_string(value)?)),
        None => Ok(Value::Null),
    }
}

fn modulation_name(modulation: Option<&gw::Modulation>) -> Option<&'static str> {
    match modulation.and_then(|modulation| modulation.parameters.as_ref()) {
        Some(gw::modulation::Parameters::Lora(_)) => Some("LORA"),
        Some(gw::modulation::Parameters::Fsk(_)) => Some("FSK"),
        Some(gw::modulation::Parameters::LrFhss(_)) => Some("LR_FHSS"),
        None => None,
    }
}

fn device_class_name(value: i32) -> String {
    common::DeviceClass::try_from(value)
        .map(|v| v.as_str_name().to_string())
        .unwrap_or_else(|_| value.to_string())
}

fn log_level_name(value: i32) -> String {
    integration::LogLevel::try_from(value)
        .map(|v| v.as_str_name().to_string())
        .unwrap_or_else(|_| value.to_string())
}

fn log_code_name(value: i32) -> String {
    integration::LogCode::try_from(value)
        .map(|v| v.as_str_name().to_string())
        .unwrap_or_else(|_| value.to_string())
}

fn location_source_name(value: i32) -> String {
    common::LocationSource::try_from(value)
        .map(|v| v.as_str_name().to_string())
        .unwrap_or_else(|_| value.to_string())
}

fn map_uplink(
    pl: &integration::UplinkEvent,
    precision: TimestampPrecision,
) -> Result<Vec<MappedRow>> {
    let di = device_info(pl.device_info.as_ref(), "uplink")?;
    let timestamp = event_time(pl.time.as_ref(), precision)?;
    let identity = identity_values(di);
    let base = base_values(di)?;
    let best_rx = pl.rx_info.iter().max_by_key(|rx| rx.rssi);

    let mut values = Vec::new();
    values.extend(identity.iter().cloned());
    values.extend(base.iter().cloned());
    values.push(Value::String(pl.deduplication_id.clone()));
    values.push(Value::String(pl.dev_addr.clone()));
    values.push(Value::Boolean(pl.adr));
    values.push(Value::Int64(i64::from(pl.dr)));
    values.push(Value::Int64(i64::from(pl.f_cnt)));
    values.push(Value::Int64(i64::from(pl.f_port)));
    values.push(Value::Boolean(pl.confirmed));
    values.push(Value::String(
        base64::engine::general_purpose::STANDARD.encode(&pl.data),
    ));
    values.push(optional_json(&pl.object)?);
    values.push(Value::String(json_string(&pl.rx_info)?));
    values.push(optional_json(&pl.tx_info)?);
    values.push(
        best_rx
            .map(|rx| Value::Int32(rx.rssi))
            .unwrap_or(Value::Null),
    );
    values.push(
        best_rx
            .map(|rx| Value::Float(rx.snr))
            .unwrap_or(Value::Null),
    );
    values.push(
        pl.tx_info
            .as_ref()
            .map(|tx| Value::Int64(i64::from(tx.frequency)))
            .unwrap_or(Value::Null),
    );
    values.push(
        pl.tx_info
            .as_ref()
            .and_then(|tx| modulation_name(tx.modulation.as_ref()))
            .map(|name| Value::String(name.to_string()))
            .unwrap_or(Value::Null),
    );
    values.push(
        best_rx
            .map(|rx| Value::String(rx.gateway_id.clone()))
            .unwrap_or(Value::Null),
    );
    values.push(
        best_rx
            .map(|rx| Value::Int64(i64::from(rx.uplink_id)))
            .unwrap_or(Value::Null),
    );
    values.push(optional_json(&pl.relay_rx_info)?);
    values.push(optional_json(&pl.join_server_context)?);
    values.push(Value::String(pl.region_config_id.clone()));

    let mut rows = vec![MappedRow {
        table: TableId::Uplink,
        timestamp,
        values,
    }];

    if let Some(object) = &pl.object {
        for (key, scalar) in flatten_struct(object)? {
            let mut values = Vec::new();
            values.extend(identity.iter().cloned());
            values.push(Value::String(key));
            values.extend(base.iter().cloned());
            values.push(Value::String(pl.deduplication_id.clone()));
            let (double, text, boolean) = match scalar {
                Scalar::Double(value) => (Value::Double(value), Value::Null, Value::Null),
                Scalar::String(value) => (Value::Null, Value::String(value), Value::Null),
                Scalar::Bool(value) => (Value::Null, Value::Null, Value::Boolean(value)),
            };
            values.push(double);
            values.push(text);
            values.push(boolean);

            rows.push(MappedRow {
                table: TableId::FrmPayload,
                timestamp,
                values,
            });
        }
    }

    Ok(rows)
}

fn map_status(
    pl: &integration::StatusEvent,
    precision: TimestampPrecision,
) -> Result<Vec<MappedRow>> {
    let di = device_info(pl.device_info.as_ref(), "status")?;
    let timestamp = event_time(pl.time.as_ref(), precision)?;
    let mut values = identity_values(di);
    values.extend(base_values(di)?);
    values.push(Value::String(pl.deduplication_id.clone()));
    values.push(Value::Int32(pl.margin));
    values.push(Value::Boolean(pl.external_power_source));
    values.push(Value::Boolean(pl.battery_level_unavailable));
    values.push(Value::Float(pl.battery_level));

    Ok(vec![MappedRow {
        table: TableId::Status,
        timestamp,
        values,
    }])
}

fn map_join(pl: &integration::JoinEvent, precision: TimestampPrecision) -> Result<Vec<MappedRow>> {
    let di = device_info(pl.device_info.as_ref(), "join")?;
    let timestamp = event_time(pl.time.as_ref(), precision)?;
    let mut values = identity_values(di);
    values.extend(base_values(di)?);
    values.push(Value::String(pl.deduplication_id.clone()));
    values.push(Value::String(pl.dev_addr.clone()));
    values.push(optional_json(&pl.relay_rx_info)?);
    values.push(optional_json(&pl.join_server_context)?);
    values.push(Value::String(pl.region_config_id.clone()));

    Ok(vec![MappedRow {
        table: TableId::Join,
        timestamp,
        values,
    }])
}

fn map_ack(pl: &integration::AckEvent, precision: TimestampPrecision) -> Result<Vec<MappedRow>> {
    let di = device_info(pl.device_info.as_ref(), "ack")?;
    let timestamp = event_time(pl.time.as_ref(), precision)?;
    let mut values = identity_values(di);
    values.extend(base_values(di)?);
    values.push(Value::String(pl.deduplication_id.clone()));
    values.push(Value::String(pl.queue_item_id.clone()));
    values.push(Value::Boolean(pl.acknowledged));
    values.push(Value::Int64(i64::from(pl.f_cnt_down)));

    Ok(vec![MappedRow {
        table: TableId::Ack,
        timestamp,
        values,
    }])
}

fn map_txack(
    pl: &integration::TxAckEvent,
    precision: TimestampPrecision,
) -> Result<Vec<MappedRow>> {
    let di = device_info(pl.device_info.as_ref(), "txack")?;
    let timestamp = event_time(pl.time.as_ref(), precision)?;
    let mut values = identity_values(di);
    values.extend(base_values(di)?);
    values.push(Value::Int64(i64::from(pl.downlink_id)));
    values.push(Value::String(pl.queue_item_id.clone()));
    values.push(Value::Int64(i64::from(pl.f_cnt_down)));
    values.push(Value::String(pl.gateway_id.clone()));
    values.push(optional_json(&pl.tx_info)?);

    Ok(vec![MappedRow {
        table: TableId::TxAck,
        timestamp,
        values,
    }])
}

fn map_log(pl: &integration::LogEvent, precision: TimestampPrecision) -> Result<Vec<MappedRow>> {
    let di = device_info(pl.device_info.as_ref(), "log")?;
    let timestamp = event_time(pl.time.as_ref(), precision)?;
    let mut values = identity_values(di);
    values.extend(base_values(di)?);
    values.push(Value::String(log_level_name(pl.level)));
    values.push(Value::String(log_code_name(pl.code)));
    values.push(Value::String(pl.description.clone()));
    values.push(Value::String(json_string(&pl.context)?));

    Ok(vec![MappedRow {
        table: TableId::Log,
        timestamp,
        values,
    }])
}

fn map_location(
    pl: &integration::LocationEvent,
    precision: TimestampPrecision,
) -> Result<Vec<MappedRow>> {
    let di = device_info(pl.device_info.as_ref(), "location")?;
    let timestamp = event_time(pl.time.as_ref(), precision)?;
    let mut values = identity_values(di);
    values.extend(base_values(di)?);
    values.push(Value::String(pl.deduplication_id.clone()));

    match &pl.location {
        Some(location) => {
            values.push(Value::Double(location.latitude));
            values.push(Value::Double(location.longitude));
            values.push(Value::Double(location.altitude));
            values.push(Value::String(location_source_name(location.source)));
            values.push(Value::Float(location.accuracy));
        }
        None => {
            for _ in 0..5 {
                values.push(Value::Null);
            }
        }
    }

    Ok(vec![MappedRow {
        table: TableId::Location,
        timestamp,
        values,
    }])
}

#[derive(Debug, Clone, PartialEq)]
pub enum Scalar {
    Double(f64),
    String(String),
    Bool(bool),
}

const MAX_FLATTEN_DEPTH: usize = 8;

/// Flattens the codec `object` of an uplink into scalar values. Nested struct
/// keys are joined with `_`; list indexes are appended as `_0`, `_1`, ...
pub fn flatten_struct(object: &pbjson_types::Struct) -> Result<Vec<(String, Scalar)>> {
    let mut out = Vec::new();
    flatten_fields(&object.fields, "", 0, &mut out)?;
    Ok(out)
}

fn flatten_fields(
    fields: &HashMap<String, pbjson_types::Value>,
    prefix: &str,
    depth: usize,
    out: &mut Vec<(String, Scalar)>,
) -> Result<()> {
    for (key, value) in fields {
        let key = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}_{key}")
        };
        flatten_value(&key, value, depth, out)?;
    }
    Ok(())
}

fn flatten_value(
    key: &str,
    value: &pbjson_types::Value,
    depth: usize,
    out: &mut Vec<(String, Scalar)>,
) -> Result<()> {
    match &value.kind {
        None | Some(pbjson_types::value::Kind::NullValue(_)) => {}
        Some(pbjson_types::value::Kind::NumberValue(value)) => {
            out.push((key.to_string(), Scalar::Double(*value)));
        }
        Some(pbjson_types::value::Kind::StringValue(value)) => {
            out.push((key.to_string(), Scalar::String(value.clone())));
        }
        Some(pbjson_types::value::Kind::BoolValue(value)) => {
            out.push((key.to_string(), Scalar::Bool(*value)));
        }
        Some(pbjson_types::value::Kind::StructValue(value)) => {
            if depth >= MAX_FLATTEN_DEPTH {
                out.push((key.to_string(), Scalar::String(json_string(value)?)));
            } else {
                flatten_fields(&value.fields, key, depth + 1, out)?;
            }
        }
        Some(pbjson_types::value::Kind::ListValue(value)) => {
            if depth >= MAX_FLATTEN_DEPTH {
                out.push((key.to_string(), Scalar::String(json_string(value)?)));
            } else {
                for (index, value) in value.values.iter().enumerate() {
                    let key = format!("{key}_{index}");
                    flatten_value(&key, value, depth + 1, out)?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema;
    use chirpstack_api::prost::Message;

    fn test_device_info() -> integration::DeviceInfo {
        integration::DeviceInfo {
            tenant_id: "tenant-1".into(),
            tenant_name: "Tenant One".into(),
            application_id: "app-1".into(),
            application_name: "Application One".into(),
            device_profile_id: "profile-1".into(),
            device_profile_name: "Profile One".into(),
            device_name: "Device One".into(),
            dev_eui: "0102030405060708".into(),
            device_class_enabled: common::DeviceClass::ClassB as i32,
            tags: HashMap::from([("site".to_string(), "lab".to_string())]),
        }
    }

    fn timestamp(seconds: i64, nanos: i32) -> pbjson_types::Timestamp {
        pbjson_types::Timestamp { seconds, nanos }
    }

    fn by_name(table: TableId, row: &MappedRow) -> HashMap<&'static str, Value> {
        let schema = schema::schema("chirpstack", table);
        assert_eq!(
            row.values.len(),
            schema.columns.len(),
            "row for {table:?} must match its schema"
        );
        schema
            .columns
            .into_iter()
            .map(|column| column.name)
            .zip(row.values.iter().cloned())
            .collect()
    }

    fn value<'a>(values: &'a HashMap<&str, Value>, name: &str) -> &'a Value {
        values
            .get(name)
            .unwrap_or_else(|| panic!("missing column {name}"))
    }

    #[test]
    fn maps_uplink_with_object_and_best_gateway() {
        let mut object = HashMap::new();
        object.insert("temperature".to_string(), pbjson_types::Value::from(21.5));
        object.insert(
            "gps".to_string(),
            pbjson_types::Value::from(HashMap::from([
                ("latitude".to_string(), pbjson_types::Value::from(52.1)),
                ("longitude".to_string(), pbjson_types::Value::from(4.3)),
            ])),
        );
        object.insert("ok".to_string(), pbjson_types::Value::from(true));
        object.insert("label".to_string(), pbjson_types::Value::from("x"));

        let event = integration::UplinkEvent {
            deduplication_id: "dedup-1".into(),
            time: Some(timestamp(1_700_000_000, 500_000_000)),
            device_info: Some(test_device_info()),
            dev_addr: "01020304".into(),
            adr: true,
            dr: 5,
            f_cnt: 42,
            f_port: 1,
            confirmed: false,
            data: b"hello".to_vec(),
            object: Some(pbjson_types::Struct { fields: object }),
            rx_info: vec![
                gw::UplinkRxInfo {
                    gateway_id: "gw-1".into(),
                    uplink_id: 11,
                    rssi: -110,
                    snr: 1.5,
                    ..Default::default()
                },
                gw::UplinkRxInfo {
                    gateway_id: "gw-2".into(),
                    uplink_id: 12,
                    rssi: -80,
                    snr: 6.5,
                    ..Default::default()
                },
            ],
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
        };

        let encoded = event.encode_to_vec();
        let decoded = DecodedEvent::decode("up", &encoded).unwrap();
        assert_eq!(decoded.field_name(), "up");
        let precision = TimestampPrecision::Ms;
        let rows = map_event(&decoded, precision).unwrap();

        let uplink = rows
            .iter()
            .find(|r| r.table == TableId::Uplink)
            .expect("uplink row");
        assert_eq!(uplink.timestamp, 1_700_000_000_500);
        let values = by_name(TableId::Uplink, uplink);

        assert_eq!(
            value(&values, "tenant_id"),
            &Value::String("tenant-1".into())
        );
        assert_eq!(
            value(&values, "device_name"),
            &Value::String("Device One".into())
        );
        assert_eq!(
            value(&values, "device_class"),
            &Value::String("CLASS_B".into())
        );
        assert_eq!(
            value(&values, "dev_eui"),
            &Value::String("0102030405060708".into())
        );
        assert_eq!(value(&values, "adr"), &Value::Boolean(true));
        assert_eq!(value(&values, "dr"), &Value::Int64(5));
        assert_eq!(value(&values, "f_cnt"), &Value::Int64(42));
        assert_eq!(
            value(&values, "data_b64"),
            &Value::String("aGVsbG8=".into())
        );
        assert_eq!(value(&values, "rssi"), &Value::Int32(-80));
        assert_eq!(value(&values, "snr"), &Value::Float(6.5));
        assert_eq!(value(&values, "frequency"), &Value::Int64(868_100_000));
        assert_eq!(value(&values, "modulation"), &Value::String("LORA".into()));
        assert_eq!(value(&values, "gateway_id"), &Value::String("gw-2".into()));
        assert_eq!(value(&values, "uplink_id"), &Value::Int64(12));
        assert_eq!(
            value(&values, "region_config_id"),
            &Value::String("eu868".into())
        );
        assert_eq!(value(&values, "relay_rx_info_json"), &Value::Null);
        assert_eq!(value(&values, "join_server_context_json"), &Value::Null);

        let object_json = match value(&values, "object_json") {
            Value::String(s) => serde_json::from_str::<serde_json::Value>(s).unwrap(),
            other => panic!("unexpected object_json: {other:?}"),
        };
        assert_eq!(object_json["temperature"], 21.5);
        assert_eq!(object_json["gps"]["latitude"], 52.1);
        assert_eq!(object_json["ok"], true);

        let tags = match value(&values, "device_tags_json") {
            Value::String(s) => serde_json::from_str::<serde_json::Value>(s).unwrap(),
            other => panic!("unexpected tags: {other:?}"),
        };
        assert_eq!(tags["site"], "lab");

        let mut payload_rows: Vec<_> = rows
            .iter()
            .filter(|r| r.table == TableId::FrmPayload)
            .collect();
        assert_eq!(payload_rows.len(), 5);
        payload_rows.sort_by(|a, b| match (&a.values[4], &b.values[4]) {
            (Value::String(a), Value::String(b)) => a.cmp(b),
            _ => std::cmp::Ordering::Equal,
        });
        let keys: Vec<String> = payload_rows
            .iter()
            .map(|r| match &r.values[4] {
                Value::String(key) => key.clone(),
                other => panic!("unexpected payload key: {other:?}"),
            })
            .collect();
        assert_eq!(
            keys,
            vec![
                "gps_latitude",
                "gps_longitude",
                "label",
                "ok",
                "temperature"
            ]
        );

        let temperature = by_name(TableId::FrmPayload, payload_rows[4]);
        assert_eq!(value(&temperature, "value_double"), &Value::Double(21.5));
        assert_eq!(value(&temperature, "value_string"), &Value::Null);
        assert_eq!(value(&temperature, "value_bool"), &Value::Null);
        assert_eq!(
            value(&temperature, "deduplication_id"),
            &Value::String("dedup-1".into())
        );
        assert_eq!(
            temperature["payload_key"],
            Value::String("temperature".into())
        );

        let ok = by_name(TableId::FrmPayload, payload_rows[3]);
        assert_eq!(value(&ok, "value_bool"), &Value::Boolean(true));
        let label = by_name(TableId::FrmPayload, payload_rows[2]);
        assert_eq!(value(&label, "value_string"), &Value::String("x".into()));
    }

    #[test]
    fn maps_all_other_events() {
        let di = test_device_info();
        let time = Some(timestamp(1_700_000_000, 0));

        let status = integration::StatusEvent {
            deduplication_id: "d".into(),
            time,
            device_info: Some(di.clone()),
            margin: 7,
            external_power_source: true,
            battery_level_unavailable: false,
            battery_level: 3.5,
        };
        let rows = map_event(&DecodedEvent::Status(status), TimestampPrecision::Ms).unwrap();
        let values = by_name(TableId::Status, &rows[0]);
        assert_eq!(value(&values, "margin"), &Value::Int32(7));
        assert_eq!(
            value(&values, "external_power_source"),
            &Value::Boolean(true)
        );
        assert_eq!(value(&values, "battery_level"), &Value::Float(3.5));

        let join = integration::JoinEvent {
            deduplication_id: "d".into(),
            time,
            device_info: Some(di.clone()),
            dev_addr: "01020304".into(),
            relay_rx_info: None,
            join_server_context: None,
            region_config_id: "eu868".into(),
        };
        let rows = map_event(&DecodedEvent::Join(join), TimestampPrecision::Ms).unwrap();
        let values = by_name(TableId::Join, &rows[0]);
        assert_eq!(
            value(&values, "dev_addr"),
            &Value::String("01020304".into())
        );

        let ack = integration::AckEvent {
            deduplication_id: "d".into(),
            time,
            device_info: Some(di.clone()),
            queue_item_id: "q".into(),
            acknowledged: true,
            f_cnt_down: 9,
        };
        let rows = map_event(&DecodedEvent::Ack(ack), TimestampPrecision::Ms).unwrap();
        let values = by_name(TableId::Ack, &rows[0]);
        assert_eq!(value(&values, "queue_item_id"), &Value::String("q".into()));
        assert_eq!(value(&values, "f_cnt_down"), &Value::Int64(9));

        let txack = integration::TxAckEvent {
            downlink_id: 3,
            time,
            device_info: Some(di.clone()),
            queue_item_id: "q".into(),
            f_cnt_down: 4,
            gateway_id: "gw".into(),
            tx_info: None,
        };
        let rows = map_event(&DecodedEvent::TxAck(txack), TimestampPrecision::Ms).unwrap();
        let values = by_name(TableId::TxAck, &rows[0]);
        assert_eq!(value(&values, "downlink_id"), &Value::Int64(3));
        assert_eq!(value(&values, "gateway_id"), &Value::String("gw".into()));

        let log = integration::LogEvent {
            time,
            device_info: Some(di.clone()),
            level: integration::LogLevel::Warning as i32,
            code: integration::LogCode::Otaa as i32,
            description: "otaa failed".into(),
            context: HashMap::from([("a".to_string(), "b".to_string())]),
        };
        let rows = map_event(&DecodedEvent::Log(log), TimestampPrecision::Ms).unwrap();
        let values = by_name(TableId::Log, &rows[0]);
        assert_eq!(
            value(&values, "log_level"),
            &Value::String("WARNING".into())
        );
        assert_eq!(value(&values, "log_code"), &Value::String("OTAA".into()));
        let context = match value(&values, "context_json") {
            Value::String(s) => serde_json::from_str::<serde_json::Value>(s).unwrap(),
            other => panic!("unexpected context: {other:?}"),
        };
        assert_eq!(context["a"], "b");

        let location = integration::LocationEvent {
            deduplication_id: "d".into(),
            time,
            device_info: Some(di),
            location: Some(common::Location {
                latitude: 52.0,
                longitude: 4.0,
                altitude: 10.0,
                source: common::LocationSource::Gps as i32,
                accuracy: 5.0,
            }),
        };
        let rows = map_event(&DecodedEvent::Location(location), TimestampPrecision::Ms).unwrap();
        let values = by_name(TableId::Location, &rows[0]);
        assert_eq!(value(&values, "latitude"), &Value::Double(52.0));
        assert_eq!(value(&values, "source"), &Value::String("GPS".into()));
        assert_eq!(value(&values, "accuracy"), &Value::Float(5.0));
    }

    #[test]
    fn missing_device_info_or_time_is_an_error() {
        let event = integration::UplinkEvent {
            time: Some(timestamp(1, 0)),
            ..Default::default()
        };
        assert!(
            map_event(&DecodedEvent::Uplink(event), TimestampPrecision::Ms)
                .unwrap_err()
                .to_string()
                .contains("device_info")
        );

        let event = integration::UplinkEvent {
            device_info: Some(test_device_info()),
            time: None,
            ..Default::default()
        };
        assert!(
            map_event(&DecodedEvent::Uplink(event), TimestampPrecision::Ms)
                .unwrap_err()
                .to_string()
                .contains("timestamp")
        );
    }

    #[test]
    fn applies_timestamp_precision() {
        let event = integration::AckEvent {
            deduplication_id: "d".into(),
            time: Some(timestamp(1_700_000_000, 0)),
            device_info: Some(test_device_info()),
            queue_item_id: "q".into(),
            acknowledged: true,
            f_cnt_down: 1,
        };
        let ms = map_event(&DecodedEvent::Ack(event.clone()), TimestampPrecision::Ms).unwrap()[0]
            .timestamp;
        let us = map_event(&DecodedEvent::Ack(event.clone()), TimestampPrecision::Us).unwrap()[0]
            .timestamp;
        let ns = map_event(&DecodedEvent::Ack(event.clone()), TimestampPrecision::Ns).unwrap()[0]
            .timestamp;
        assert_eq!(ms, 1_700_000_000_000);
        assert_eq!(us, 1_700_000_000_000_000);
        assert_eq!(ns, 1_700_000_000_000_000_000);

        let err = map_event(&DecodedEvent::Ack(event), TimestampPrecision::Auto).unwrap_err();
        assert!(err.to_string().contains("not resolved"));
    }

    #[test]
    fn flattens_nested_objects_and_lists() {
        let object = pbjson_types::Struct {
            fields: HashMap::from([
                (
                    "nested".to_string(),
                    pbjson_types::Value::from(HashMap::from([
                        ("a".to_string(), pbjson_types::Value::from(1.0)),
                        (
                            "list".to_string(),
                            pbjson_types::Value::from(vec![
                                pbjson_types::Value::from("x"),
                                pbjson_types::Value::from(false),
                            ]),
                        ),
                    ])),
                ),
                ("nil".to_string(), pbjson_types::Value::from(())),
            ]),
        };
        let mut flattened = flatten_struct(&object).unwrap();
        flattened.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            flattened,
            vec![
                ("nested_a".to_string(), Scalar::Double(1.0)),
                ("nested_list_0".to_string(), Scalar::String("x".into())),
                ("nested_list_1".to_string(), Scalar::Bool(false)),
            ]
        );
    }

    #[test]
    fn deeply_nested_values_fall_back_to_json() {
        let mut value = pbjson_types::Value::from(1.0);
        for _ in 0..(MAX_FLATTEN_DEPTH + 2) {
            value = pbjson_types::Value::from(HashMap::from([("k".to_string(), value)]));
        }
        let object = pbjson_types::Struct {
            fields: HashMap::from([("root".to_string(), value)]),
        };
        let flattened = flatten_struct(&object).unwrap();
        assert_eq!(flattened.len(), 1);
        assert!(flattened[0].0.starts_with("root_k"));
        assert!(matches!(flattened[0].1, Scalar::String(_)));
    }

    #[test]
    fn unknown_stream_field_is_rejected() {
        let err = DecodedEvent::decode("down", b"").unwrap_err();
        assert!(err.to_string().contains("unknown stream event field"));
    }

    #[test]
    fn malformed_payload_is_rejected() {
        assert!(DecodedEvent::decode("up", &[0xff, 0xff]).is_err());
    }

    #[test]
    fn timestamp_precision_parses_from_toml() {
        #[derive(Deserialize)]
        struct Wrapper {
            value: TimestampPrecision,
        }
        let parsed: Wrapper = toml::from_str("value = \"ns\"").unwrap();
        assert_eq!(parsed.value, TimestampPrecision::Ns);
        assert!(toml::from_str::<Wrapper>("value = \"seconds\"").is_err());
    }
}
