# ChirpStack to Apache IoTDB Connector

English | [中文](README_ZH.md)

Writes ChirpStack integration events to Apache IoTDB 2.x with the Apache IoTDB
Rust native client and the Table model.

[![CI](https://github.com/iotdb-ecosystem/chirpstack-iotdb-connector/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/chirpstack-iotdb-connector/actions/workflows/ci.yml)

This is an independent community integration for Apache IoTDB. It is not an
official Apache IoTDB, Apache Software Foundation, Timecho, or ChirpStack
project, and it is not affiliated with or endorsed by them.

## Compatibility

| Component | Supported |
| --- | --- |
| Apache IoTDB server | 2.0.10 and 2.0.12; Table model; ms, us and ns timestamp precision |
| Data model | Table |
| Protocol | IoTDB native Thrift RPC (default port 6667) through the `iotdb-client-rust` client |
| ChirpStack | 4.x integration events (`chirpstack_api` 4.20.2); Redis Stream `device:stream:event` |
| Redis | 6.2 or later (Streams, consumer groups and `XAUTOCLAIM`) |
| Rust | 1.94.1 (`rust-toolchain.toml`) |

## What it does

- Reads the ChirpStack integration events (`up`, `join`, `ack`, `txack`,
  `status`, `log` and `location`) from the Redis Stream
  `device:stream:event`, the stream used by ChirpStack standalone integrations.
- Writes the events into IoTDB Table-model tables with the Apache IoTDB Rust
  native client over Thrift RPC. No changes to ChirpStack are required.
- Creates the database and tables on startup when `auto_create = true`.
- Batches rows into Tablets, retries failed writes, and acknowledges a Redis
  Stream entry only after its rows have been written.
- Processes pending stream entries for its consumer on startup and periodically
  claims stale pending entries from other consumers (`XAUTOCLAIM`).
- Logs malformed or unsupported events and acknowledges them so that they do not
  block the stream.

## Requirements

- ChirpStack must publish integration events to Redis. In `chirpstack.toml`,
  set `[monitoring] device_event_log_max_history` to a value sized for your
  event rate and expected downtime. The default is 10. The Redis Stream is
  trimmed with `MAXLEN ~`; events can be lost if the connector is offline longer
  than the retained stream history covers.
- Redis must be reachable from both ChirpStack and the connector. Keep the
  `[redis] key_prefix` setting consistent with ChirpStack's `[redis] key_prefix`.
- Use a consumer group that is unique to this sink. The default is
  `integration_iotdb`; do not share it with another integration that reads the
  same stream.
- Building from source requires Rust 1.94.1, `protoc` (the `chirpstack_api`
  crate generates code from the ChirpStack protobuf definitions at build time)
  and network access for the pinned `iotdb-client-rust` git dependency.

## Build

```sh
cargo build --release
```

If `protoc` is not on `PATH`, set `PROTOC` to the compiler binary before
building.

On Debian or Ubuntu, install both `protobuf-compiler` and `libprotobuf-dev`;
the latter provides the well-known `.proto` files imported by the ChirpStack
protobuf definitions.

## Run

```sh
./target/release/chirpstack-iotdb-connector --config configuration/chirpstack-iotdb-integration.toml
```

With Docker:

```sh
docker build -t chirpstack-iotdb-connector .
docker run --rm \
  -v "$PWD/configuration/chirpstack-iotdb-integration.toml:/etc/chirpstack-iotdb/configuration.toml:ro" \
  chirpstack-iotdb-connector
```

Adjust the Redis and IoTDB endpoints in the configuration for the container
network.

## Configuration

See
[configuration/chirpstack-iotdb-integration.toml](configuration/chirpstack-iotdb-integration.toml)
for the complete, commented reference. The main settings are:

- `redis.servers`, `redis.cluster`, `redis.key_prefix`, `redis.consumer_group`
  and `redis.consumer_name` for the Redis Stream source.
- `iotdb.endpoints`, `iotdb.username`, `iotdb.password` and `iotdb.database` for
  the IoTDB connection and database.
- `iotdb.table_prefix` for the table names (`{table_prefix}_uplink`, ...).
  Database and table-prefix values must match `[A-Za-z_][A-Za-z0-9_]*`.
- `iotdb.auto_create` to create the database and tables on startup.
- `iotdb.timestamp_precision`: `auto` (default), `ms`, `us` or `ns`. With `auto`
  the server precision is detected at startup and checked against an explicit
  value.
- `iotdb.max_rows_per_tablet` and `iotdb.max_connections` for write batching and
  session pooling.

The connector retries failed IoTDB writes with an exponential backoff
(`iotdb.retry_initial_ms` / `iotdb.retry_max_ms`). A stream entry stays pending
until its write succeeds.

## Data model

The connector creates a database (default `chirpstack`) and eight tables:
`{prefix}_uplink`, `{prefix}_status`, `{prefix}_join`, `{prefix}_ack`,
`{prefix}_txack`, `{prefix}_log`, `{prefix}_location` and
`{prefix}_frmpayload`.

All tables have the same device columns:

- `time` is the Table-model timestamp and holds the event time.
- TAGs: `tenant_id`, `application_id`, `device_profile_id`, `dev_eui`.
- FIELDs: `tenant_name`, `application_name`, `device_profile_name`,
  `device_name`, `device_class`, `device_tags_json` (the device tag map as
  JSON).

Table-specific fields:

- `{prefix}_uplink`: `deduplication_id`, `dev_addr`, `adr`, `dr`, `f_cnt`,
  `f_port`, `confirmed`, `data_b64`, `object_json`, `rx_info_json`,
  `tx_info_json`, `rssi`, `snr`, `frequency`, `modulation`, `gateway_id`,
  `uplink_id`, `relay_rx_info_json`, `join_server_context_json`,
  `region_config_id`.
- `{prefix}_status`: `deduplication_id`, `margin`, `external_power_source`,
  `battery_level_unavailable`, `battery_level`.
- `{prefix}_join`: `deduplication_id`, `dev_addr`, `relay_rx_info_json`,
  `join_server_context_json`, `region_config_id`.
- `{prefix}_ack`: `deduplication_id`, `queue_item_id`, `acknowledged`,
  `f_cnt_down`.
- `{prefix}_txack`: `downlink_id`, `queue_item_id`, `f_cnt_down`, `gateway_id`,
  `tx_info_json`.
- `{prefix}_log`: `log_level`, `log_code`, `description`, `context_json`.
- `{prefix}_location`: `deduplication_id`, `latitude`, `longitude`, `altitude`,
  `source`, `accuracy`.
- `{prefix}_frmpayload`: TAG `payload_key`; FIELDs `deduplication_id`,
  `value_double`, `value_string`, `value_bool`.

Mapping details:

- Event time is converted from ChirpStack's millisecond timestamp to the IoTDB
  server timestamp precision. For `us` and `ns` servers the millisecond value is
  scaled by 1000 and 1,000,000 respectively.
- `data_b64` is the Base64 encoding of the raw FRMPayload.
- `rssi`, `snr`, `gateway_id` and `uplink_id` come from the receiver with the
  highest RSSI; `rx_info_json` contains the complete receiver list.
- `tx_info_json`, `rx_info_json`, `context_json`, `relay_rx_info_json` and
  `join_server_context_json` store the corresponding protobuf messages as JSON.
- `modulation`, `log_level`, `log_code` and `source` store protobuf enum names
  (for example `LORA`, `WARNING`, `OTAA`, `GPS`).
- The codec `object` is stored as JSON in `object_json`. Its scalar values are
  also written to `{prefix}_frmpayload`, one row per leaf: nested keys are joined
  with `_`, list indexes are appended as `_0`, `_1`, numbers use
  `value_double`, strings use `value_string` and booleans use `value_bool`.
- Rows are identified by `time` and the TAG columns. Writing the same event
  again overwrites the same row, which makes retries idempotent;
  `deduplication_id` is available as a field.

Example queries:

```sql
SELECT time, device_name, data_b64, rssi, snr
FROM chirpstack_uplink
WHERE dev_eui = '0102030405060708'
ORDER BY time DESC
LIMIT 10;

SELECT time, payload_key, value_double, value_string, value_bool
FROM chirpstack_frmpayload
WHERE dev_eui = '0102030405060708' AND payload_key = 'temperature'
ORDER BY time DESC
LIMIT 10;
```

## Testing

Unit tests run without Redis or IoTDB:

```sh
cargo test
```

An end-to-end test against a live Redis server and IoTDB instance is skipped
unless both environment variables are set:

```sh
CHIRPSTACK_IOTDB_TEST_ENDPOINTS=127.0.0.1:6667 \
CHIRPSTACK_IOTDB_TEST_REDIS=redis://127.0.0.1:6379/ \
cargo test --test e2e -- --nocapture
```

The test creates a temporary database, publishes one event of each type to a
prefixed stream, verifies the resulting tables and rows, and removes the
database and stream key afterwards. `CHIRPSTACK_IOTDB_TEST_USERNAME` and
`CHIRPSTACK_IOTDB_TEST_PASSWORD` can override the default `root` / `root`
credentials.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
