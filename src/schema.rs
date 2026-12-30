use iotdb_client::{ColumnCategory, TSDataType};

/// Logical tables written by the connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TableId {
    Uplink,
    Status,
    Join,
    Ack,
    TxAck,
    Log,
    Location,
    FrmPayload,
}

impl TableId {
    pub const ALL: [TableId; 8] = [
        TableId::Uplink,
        TableId::Status,
        TableId::Join,
        TableId::Ack,
        TableId::TxAck,
        TableId::Log,
        TableId::Location,
        TableId::FrmPayload,
    ];

    pub fn suffix(self) -> &'static str {
        match self {
            TableId::Uplink => "uplink",
            TableId::Status => "status",
            TableId::Join => "join",
            TableId::Ack => "ack",
            TableId::TxAck => "txack",
            TableId::Log => "log",
            TableId::Location => "location",
            TableId::FrmPayload => "frmpayload",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Column {
    pub name: &'static str,
    pub data_type: TSDataType,
    pub category: ColumnCategory,
}

const fn tag(name: &'static str) -> Column {
    Column {
        name,
        data_type: TSDataType::String,
        category: ColumnCategory::Tag,
    }
}

const fn field(name: &'static str, data_type: TSDataType) -> Column {
    Column {
        name,
        data_type,
        category: ColumnCategory::Field,
    }
}

/// Stable device identity columns used as the table-model TAGs.
pub const IDENTITY_TAGS: [Column; 4] = [
    tag("tenant_id"),
    tag("application_id"),
    tag("device_profile_id"),
    tag("dev_eui"),
];

/// Device metadata stored as fields so that renaming a device does not create a
/// new time-series identity.
pub const BASE_FIELDS: [Column; 6] = [
    field("tenant_name", TSDataType::String),
    field("application_name", TSDataType::String),
    field("device_profile_name", TSDataType::String),
    field("device_name", TSDataType::String),
    field("device_class", TSDataType::String),
    field("device_tags_json", TSDataType::String),
];

const UPLINK_FIELDS: [Column; 20] = [
    field("deduplication_id", TSDataType::String),
    field("dev_addr", TSDataType::String),
    field("adr", TSDataType::Boolean),
    field("dr", TSDataType::Int64),
    field("f_cnt", TSDataType::Int64),
    field("f_port", TSDataType::Int64),
    field("confirmed", TSDataType::Boolean),
    field("data_b64", TSDataType::String),
    field("object_json", TSDataType::String),
    field("rx_info_json", TSDataType::String),
    field("tx_info_json", TSDataType::String),
    field("rssi", TSDataType::Int32),
    field("snr", TSDataType::Float),
    field("frequency", TSDataType::Int64),
    field("modulation", TSDataType::String),
    field("gateway_id", TSDataType::String),
    field("uplink_id", TSDataType::Int64),
    field("relay_rx_info_json", TSDataType::String),
    field("join_server_context_json", TSDataType::String),
    field("region_config_id", TSDataType::String),
];

const STATUS_FIELDS: [Column; 5] = [
    field("deduplication_id", TSDataType::String),
    field("margin", TSDataType::Int32),
    field("external_power_source", TSDataType::Boolean),
    field("battery_level_unavailable", TSDataType::Boolean),
    field("battery_level", TSDataType::Float),
];

const JOIN_FIELDS: [Column; 5] = [
    field("deduplication_id", TSDataType::String),
    field("dev_addr", TSDataType::String),
    field("relay_rx_info_json", TSDataType::String),
    field("join_server_context_json", TSDataType::String),
    field("region_config_id", TSDataType::String),
];

const ACK_FIELDS: [Column; 4] = [
    field("deduplication_id", TSDataType::String),
    field("queue_item_id", TSDataType::String),
    field("acknowledged", TSDataType::Boolean),
    field("f_cnt_down", TSDataType::Int64),
];

const TXACK_FIELDS: [Column; 5] = [
    field("downlink_id", TSDataType::Int64),
    field("queue_item_id", TSDataType::String),
    field("f_cnt_down", TSDataType::Int64),
    field("gateway_id", TSDataType::String),
    field("tx_info_json", TSDataType::String),
];

const LOG_FIELDS: [Column; 4] = [
    field("log_level", TSDataType::String),
    field("log_code", TSDataType::String),
    field("description", TSDataType::String),
    field("context_json", TSDataType::String),
];

const LOCATION_FIELDS: [Column; 6] = [
    field("deduplication_id", TSDataType::String),
    field("latitude", TSDataType::Double),
    field("longitude", TSDataType::Double),
    field("altitude", TSDataType::Double),
    field("source", TSDataType::String),
    field("accuracy", TSDataType::Float),
];

const FRMPAYLOAD_FIELDS: [Column; 4] = [
    field("deduplication_id", TSDataType::String),
    field("value_double", TSDataType::Double),
    field("value_string", TSDataType::String),
    field("value_bool", TSDataType::Boolean),
];

fn event_fields(id: TableId) -> &'static [Column] {
    match id {
        TableId::Uplink => &UPLINK_FIELDS,
        TableId::Status => &STATUS_FIELDS,
        TableId::Join => &JOIN_FIELDS,
        TableId::Ack => &ACK_FIELDS,
        TableId::TxAck => &TXACK_FIELDS,
        TableId::Log => &LOG_FIELDS,
        TableId::Location => &LOCATION_FIELDS,
        TableId::FrmPayload => &FRMPAYLOAD_FIELDS,
    }
}

/// All columns of a table in the exact order used for DDL and Tablets. The
/// implicit `time` column is not included.
pub fn columns(id: TableId) -> Vec<Column> {
    let mut out = Vec::new();
    out.extend_from_slice(&IDENTITY_TAGS);
    if id == TableId::FrmPayload {
        out.push(tag("payload_key"));
    }
    out.extend_from_slice(&BASE_FIELDS);
    out.extend_from_slice(event_fields(id));
    out
}

pub fn table_name(prefix: &str, id: TableId) -> String {
    format!("{prefix}_{}", id.suffix())
}

#[derive(Debug, Clone)]
pub struct TableSchema {
    pub id: TableId,
    pub name: String,
    pub columns: Vec<Column>,
}

pub fn schema(prefix: &str, id: TableId) -> TableSchema {
    TableSchema {
        id,
        name: table_name(prefix, id),
        columns: columns(id),
    }
}

pub fn all_schemas(prefix: &str) -> Vec<TableSchema> {
    TableId::ALL.iter().map(|id| schema(prefix, *id)).collect()
}

fn sql_type(data_type: TSDataType) -> &'static str {
    match data_type {
        TSDataType::Boolean => "BOOLEAN",
        TSDataType::Int32 => "INT32",
        TSDataType::Int64 => "INT64",
        TSDataType::Float => "FLOAT",
        TSDataType::Double => "DOUBLE",
        TSDataType::String => "STRING",
        TSDataType::Text => "TEXT",
        TSDataType::Timestamp => "TIMESTAMP",
        TSDataType::Date => "DATE",
        TSDataType::Blob => "BLOB",
        _ => "STRING",
    }
}

fn category_keyword(category: ColumnCategory) -> &'static str {
    match category {
        ColumnCategory::Tag => "TAG",
        ColumnCategory::Field => "FIELD",
        ColumnCategory::Attribute => "ATTRIBUTE",
    }
}

pub fn create_database_sql(database: &str) -> String {
    format!("CREATE DATABASE IF NOT EXISTS {database}")
}

pub fn create_table_sql(prefix: &str, id: TableId) -> String {
    let mut sql = format!("CREATE TABLE IF NOT EXISTS {} (", table_name(prefix, id));
    for (index, column) in columns(id).iter().enumerate() {
        if index > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&format!(
            "{} {} {}",
            column.name,
            sql_type(column.data_type),
            category_keyword(column.category)
        ));
    }
    sql.push(')');
    sql
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_names_use_prefix_and_suffix() {
        assert_eq!(
            table_name("chirpstack", TableId::Uplink),
            "chirpstack_uplink"
        );
        assert_eq!(table_name("cs", TableId::FrmPayload), "cs_frmpayload");
        assert_eq!(
            TableId::ALL.map(|id| id.suffix()),
            [
                "uplink",
                "status",
                "join",
                "ack",
                "txack",
                "log",
                "location",
                "frmpayload"
            ]
        );
    }

    #[test]
    fn identity_tags_come_first() {
        for id in TableId::ALL {
            let cols = columns(id);
            assert_eq!(&cols[..4], &IDENTITY_TAGS);
            assert!(cols[..4].iter().all(|c| c.category == ColumnCategory::Tag));
        }
    }

    #[test]
    fn frmpayload_has_payload_key_tag_before_fields() {
        let cols = columns(TableId::FrmPayload);
        assert_eq!(cols[4].name, "payload_key");
        assert_eq!(cols[4].category, ColumnCategory::Tag);
        assert_eq!(cols[5].category, ColumnCategory::Field);
        assert!(
            cols[5..]
                .iter()
                .all(|c| c.category == ColumnCategory::Field)
        );
    }

    #[test]
    fn ddl_contains_every_column_without_explicit_time() {
        let ddl = create_table_sql("chirpstack", TableId::Uplink);
        assert!(ddl.starts_with("CREATE TABLE IF NOT EXISTS chirpstack_uplink ("));
        assert!(ddl.ends_with(')'));
        assert!(!ddl.contains("time TIMESTAMP"));
        for col in columns(TableId::Uplink) {
            assert!(ddl.contains(&format!("{} ", col.name)));
        }
        assert!(ddl.contains("dev_eui STRING TAG"));
        assert!(ddl.contains("data_b64 STRING FIELD"));
        assert!(ddl.contains("snr FLOAT FIELD"));
        assert!(ddl.contains("rssi INT32 FIELD"));
    }

    #[test]
    fn all_schemas_cover_all_tables() {
        let schemas = all_schemas("cs");
        assert_eq!(schemas.len(), TableId::ALL.len());
        for s in &schemas {
            assert!(s.name.starts_with("cs_"));
            assert!(!s.columns.is_empty());
        }
    }

    #[test]
    fn column_names_are_unique_within_a_table() {
        for id in TableId::ALL {
            let cols = columns(id);
            let mut names: Vec<&str> = cols.iter().map(|c| c.name).collect();
            names.sort_unstable();
            let before = names.len();
            names.dedup();
            assert_eq!(before, names.len(), "duplicate column in {id:?}");
        }
    }

    #[test]
    fn database_sql_is_plain() {
        assert_eq!(
            create_database_sql("chirpstack"),
            "CREATE DATABASE IF NOT EXISTS chirpstack"
        );
    }
}
