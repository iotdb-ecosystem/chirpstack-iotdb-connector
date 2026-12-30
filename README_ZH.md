# ChirpStack 到 Apache IoTDB 连接器

[English](README.md) | 中文

使用 Apache IoTDB 官方 Rust 原生客户端和表模型，将 ChirpStack 集成事件写入
Apache IoTDB 2.x。

[![CI](https://github.com/iotdb-ecosystem/chirpstack-iotdb-connector/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/chirpstack-iotdb-connector/actions/workflows/ci.yml)

这是一个面向 Apache IoTDB 的独立社区集成。它不是 Apache IoTDB、Apache 软件基金会、
天谋科技或 ChirpStack 的官方项目，也不受这些组织认可或与之关联。

## 兼容性

| 组件 | 支持范围 |
| --- | --- |
| Apache IoTDB 服务端 | 2.0.10 和 2.0.12；表模型；ms、us、ns 时间戳精度 |
| 数据模型 | 表模型 |
| 协议 | 通过 `iotdb-client-rust` 客户端使用 IoTDB 原生 Thrift RPC（默认端口 6667） |
| ChirpStack | 4.x 集成事件（`chirpstack_api` 4.20.2）；Redis Stream `device:stream:event` |
| Redis | 6.2 或更高版本（Streams、消费者组和 `XAUTOCLAIM`） |
| Rust | 1.94.1（见 `rust-toolchain.toml`） |

## 功能

- 从 Redis Stream `device:stream:event` 读取 ChirpStack 集成事件（`up`、`join`、
  `ack`、`txack`、`status`、`log`、`location`）。该 Stream 也是 ChirpStack
  独立集成使用的入口。
- 使用 Apache IoTDB 官方 Rust 原生客户端通过 Thrift RPC 写入 IoTDB 表模型，不需要
  改动 ChirpStack。
- 当 `auto_create = true` 时，启动时自动创建数据库和表。
- 将行批量组装为 Tablet，写入失败时重试，并仅在该条目对应的行写入成功后才确认
  （XACK）Redis Stream 条目。
- 启动时先处理当前消费者的 pending 条目，并定期通过 `XAUTOCLAIM` 接管其他消费者
  长期未确认的 pending 条目。
- 记录格式错误或无法处理的事件并确认它们，避免阻塞 Stream。

## 前置条件

- ChirpStack 必须把集成事件发布到 Redis。在 `chirpstack.toml` 中把
  `[monitoring] device_event_log_max_history` 设为与事件速率和预期停机时间相匹配的
  值。默认值是 10。Redis Stream 使用 `MAXLEN ~` 裁剪；如果连接器离线时间超过保留的
  Stream 历史，事件可能丢失。
- ChirpStack 和连接器都必须能访问 Redis。连接器的 `[redis] key_prefix` 必须与
  ChirpStack 的 `[redis] key_prefix` 保持一致。
- 使用一个只属于该 sink 的消费者组。默认值为 `integration_iotdb`，不要与其他读取
  同一 Stream 的集成共用。
- 从源码构建需要 Rust 1.94.1、`protoc`（`chirpstack_api` 会在构建时根据 ChirpStack
  protobuf 定义生成代码）以及网络访问，用于获取固定版本的 `iotdb-client-rust` git
  依赖。

## 构建

```sh
cargo build --release
```

如果 `protoc` 不在 `PATH` 中，请在构建前通过 `PROTOC` 指定其路径。

在 Debian 或 Ubuntu 上需要同时安装 `protobuf-compiler` 和 `libprotobuf-dev`；
后者提供 ChirpStack protobuf 定义所导入的 well-known `.proto` 文件。

## 运行

```sh
./target/release/chirpstack-iotdb-connector --config configuration/chirpstack-iotdb-integration.toml
```

使用 Docker：

```sh
docker build -t chirpstack-iotdb-connector .
docker run --rm \
  -v "$PWD/configuration/chirpstack-iotdb-integration.toml:/etc/chirpstack-iotdb/configuration.toml:ro" \
  chirpstack-iotdb-connector
```

请根据容器网络调整配置中的 Redis 和 IoTDB 地址。

## 配置

完整的带注释配置见
[configuration/chirpstack-iotdb-integration.toml](configuration/chirpstack-iotdb-integration.toml)。
主要配置项：

- `redis.servers`、`redis.cluster`、`redis.key_prefix`、`redis.consumer_group`、
  `redis.consumer_name`：Redis Stream 数据源。
- `iotdb.endpoints`、`iotdb.username`、`iotdb.password`、`iotdb.database`：IoTDB
  连接和数据库。
- `iotdb.table_prefix`：表名前缀（`{table_prefix}_uplink` 等）。数据库名和表前缀必须
  匹配 `[A-Za-z_][A-Za-z0-9_]*`。
- `iotdb.auto_create`：启动时是否创建数据库和表。
- `iotdb.timestamp_precision`：`auto`（默认）、`ms`、`us`、`ns`。使用 `auto` 时会
  在启动时探测服务端精度；如果显式配置了精度，会与探测结果校验。
- `iotdb.max_rows_per_tablet`、`iotdb.max_connections`：批量写入的行数和会话池大小。

IoTDB 写入失败时，连接器按指数退避重试（`iotdb.retry_initial_ms` /
`iotdb.retry_max_ms`）。在写入成功前，对应的 Stream 条目保持 pending。

## 数据模型

连接器创建一个数据库（默认 `chirpstack`）和八张表：`{prefix}_uplink`、
`{prefix}_status`、`{prefix}_join`、`{prefix}_ack`、`{prefix}_txack`、
`{prefix}_log`、`{prefix}_location`、`{prefix}_frmpayload`。

所有表都有相同的设备列：

- `time`：表模型时间列，保存事件时间。
- TAG：`tenant_id`、`application_id`、`device_profile_id`、`dev_eui`。
- FIELD：`tenant_name`、`application_name`、`device_profile_name`、`device_name`、
  `device_class`、`device_tags_json`（设备标签的 JSON）。

各表专有字段：

- `{prefix}_uplink`：`deduplication_id`、`dev_addr`、`adr`、`dr`、`f_cnt`、
  `f_port`、`confirmed`、`data_b64`、`object_json`、`rx_info_json`、
  `tx_info_json`、`rssi`、`snr`、`frequency`、`modulation`、`gateway_id`、
  `uplink_id`、`relay_rx_info_json`、`join_server_context_json`、
  `region_config_id`。
- `{prefix}_status`：`deduplication_id`、`margin`、`external_power_source`、
  `battery_level_unavailable`、`battery_level`。
- `{prefix}_join`：`deduplication_id`、`dev_addr`、`relay_rx_info_json`、
  `join_server_context_json`、`region_config_id`。
- `{prefix}_ack`：`deduplication_id`、`queue_item_id`、`acknowledged`、
  `f_cnt_down`。
- `{prefix}_txack`：`downlink_id`、`queue_item_id`、`f_cnt_down`、`gateway_id`、
  `tx_info_json`。
- `{prefix}_log`：`log_level`、`log_code`、`description`、`context_json`。
- `{prefix}_location`：`deduplication_id`、`latitude`、`longitude`、
  `altitude`、`source`、`accuracy`。
- `{prefix}_frmpayload`：TAG `payload_key`；FIELD `deduplication_id`、
  `value_double`、`value_string`、`value_bool`。

映射细节：

- 事件时间由 ChirpStack 的毫秒时间戳换算为 IoTDB 服务端时间戳精度。服务端为 `us`
  或 `ns` 时，毫秒值分别乘以 1000 或 1,000,000。
- `data_b64` 是原始 FRMPayload 的 Base64 编码。
- `rssi`、`snr`、`gateway_id`、`uplink_id` 取自 RSSI 最高的接收网关；
  `rx_info_json` 保存完整接收列表。
- `tx_info_json`、`rx_info_json`、`context_json`、`relay_rx_info_json`、
  `join_server_context_json` 将对应的 protobuf 消息以 JSON 保存。
- `modulation`、`log_level`、`log_code`、`source` 保存 protobuf 枚举名（例如
  `LORA`、`WARNING`、`OTAA`、`GPS`）。
- codec 解析出的 `object` 以 JSON 保存在 `object_json`。其标量值还会写入
  `{prefix}_frmpayload`，每个叶子一行：嵌套键以下划线 `_` 连接，列表下标追加为
  `_0`、`_1`，数值写入 `value_double`，字符串写入 `value_string`，布尔值写入
  `value_bool`。
- 行由 `time` 和 TAG 列确定。重复写入同一事件会覆盖同一行，因此重试是幂等的；
  `deduplication_id` 作为普通字段保留。

查询示例：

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

## 测试

单元测试不需要 Redis 或 IoTDB：

```sh
cargo test
```

只有在同时设置以下环境变量时才会运行真实 Redis 和 IoTDB 的端到端测试：

```sh
CHIRPSTACK_IOTDB_TEST_ENDPOINTS=127.0.0.1:6667 \
CHIRPSTACK_IOTDB_TEST_REDIS=redis://127.0.0.1:6379/ \
cargo test --test e2e -- --nocapture
```

该测试会创建临时数据库，向带前缀的 Stream 发布每种类型的一个事件，校验生成的表和
行，最后删除数据库和 Stream key。可以通过 `CHIRPSTACK_IOTDB_TEST_USERNAME` 和
`CHIRPSTACK_IOTDB_TEST_PASSWORD` 覆盖默认的 `root` / `root` 凭据。

## 许可证

Apache License 2.0。见 [LICENSE](LICENSE) 和 [NOTICE](NOTICE)。
