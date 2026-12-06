//! Atomic text persistence for [`SubscriptionRegistry`].
//!
//! The format is line oriented and hex-encodes every string/value so rows and
//! parameters survive round trips exactly. Saving records each subscription's
//! stable id/name, watermark/cursor, baseline result and both queue phases
//! (queued and inflight/unacknowledged), which is what lets a reopened
//! subscription redeliver the same notification identities after an
//! acknowledgement loss.

use super::{Notification, SubscriptionRecord, SubscriptionRegistry, SubscriptionStatus};
use crate::dialect::Value;
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::fs;
use std::path::{Path, PathBuf};

pub const FORMAT_HEADER: &str = "cachedialect-subscriptions-v1";

#[derive(Debug)]
pub enum SubscriptionPersistError {
    Io(std::io::Error),
    Invalid(String),
}

impl Display for SubscriptionPersistError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "subscription persistence: {e}"),
            Self::Invalid(e) => write!(f, "invalid subscription file: {e}"),
        }
    }
}

impl std::error::Error for SubscriptionPersistError {}

impl From<std::io::Error> for SubscriptionPersistError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscriptionLoadReport {
    pub subscriptions: usize,
    pub notifications: usize,
    pub next_id: u64,
}

pub fn save_subscriptions(
    path: impl AsRef<Path>,
    registry: &SubscriptionRegistry,
) -> Result<(), SubscriptionPersistError> {
    let path = path.as_ref();
    let mut text = String::new();
    text.push_str(FORMAT_HEADER);
    text.push('\n');
    text.push_str(&format!("registry\tnext_id\t{}\n", registry.next_id_value()));
    for record in registry.records().values() {
        write_record(&mut text, record);
    }
    let tmp = temp_path(path);
    fs::write(&tmp, text.as_bytes())?;
    fs::rename(&tmp, path)?;
    Ok(())
}

pub fn load_subscriptions(
    path: impl AsRef<Path>,
    registry: &mut SubscriptionRegistry,
) -> Result<SubscriptionLoadReport, SubscriptionPersistError> {
    let text = fs::read_to_string(path)?;
    let mut report = SubscriptionLoadReport::default();
    let mut lines = text.lines();
    let header = lines
        .next()
        .ok_or_else(|| SubscriptionPersistError::Invalid("empty file".into()))?;
    if header != FORMAT_HEADER {
        return Err(SubscriptionPersistError::Invalid(format!(
            "unknown header {header:?}"
        )));
    }

    let mut current: Option<RecordBuilder> = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        match fields.first().copied() {
            Some("registry") => {
                // registry\tnext_id\t<n>
                if fields.len() >= 3 && fields[1] == "next_id" {
                    report.next_id = parse_u64(fields[2])?;
                }
            }
            Some("sub") => {
                finish_builder(current.take(), registry, &mut report)?;
                current = Some(RecordBuilder::parse_meta(&fields)?);
            }
            Some("sql") => {
                let builder = current
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("sql outside sub".into()))?;
                builder.sql = Some(unhex(fields.get(1).copied().unwrap_or(""))?);
            }
            Some("params") => {
                let builder = current
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("params outside sub".into()))?;
                builder.params = parse_params(fields.get(1).copied().unwrap_or(""))?;
            }
            Some("base") => {
                let builder = current
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("base outside sub".into()))?;
                builder.mode = BlockMode::Base;
            }
            Some("row") => {
                let builder = current
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("row outside sub".into()))?;
                if builder.mode != BlockMode::Base {
                    return Err(SubscriptionPersistError::Invalid(
                        "row outside base block".into(),
                    ));
                }
                builder.baseline.push(parse_row(&fields[1..])?);
            }
            Some("endbase") => {
                let builder = current
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("endbase outside sub".into()))?;
                builder.mode = BlockMode::None;
            }
            Some("notif") => {
                let builder = current
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("notif outside sub".into()))?;
                builder.start_notification(&fields[1..])?;
            }
            Some("nrow") => {
                let builder = current.as_mut().ok_or_else(|| {
                    SubscriptionPersistError::Invalid("nrow outside notification".into())
                })?;
                let notification = builder
                    .notification
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("nrow before notif".into()))?;
                notification.rows.push(parse_row(&fields[1..])?);
            }
            Some("endnotif") => {
                let builder = current
                    .as_mut()
                    .ok_or_else(|| SubscriptionPersistError::Invalid("endnotif outside sub".into()))?;
                builder.finish_notification(&mut report)?;
            }
            Some("endsub") => {
                finish_builder(current.take(), registry, &mut report)?;
            }
            Some(other) => {
                return Err(SubscriptionPersistError::Invalid(format!(
                    "unexpected line tag {other:?}"
                )));
            }
            None => {}
        }
    }
    finish_builder(current.take(), registry, &mut report)?;
    report.next_id = registry.next_id_value();
    Ok(report)
}

fn write_record(text: &mut String, record: &SubscriptionRecord) {
    let name = record
        .name
        .as_deref()
        .map(|n| hex(n.as_bytes()))
        .unwrap_or_else(|| "-".into());
    let last_tx = record
        .last_transaction_id
        .map(|v| v.to_string())
        .unwrap_or_else(|| "-".into());
    let (gap_expected, gap_observed) = match record.gap {
        Some(gap) => (gap.expected.to_string(), gap.observed.to_string()),
        None => ("-".into(), "-".into()),
    };
    let status = match record.status {
        SubscriptionStatus::Active => "active",
        SubscriptionStatus::Paused => "paused",
    };
    text.push_str(&format!(
        "sub\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
        record.id,
        name,
        record.watermark,
        record.next_sequence,
        record.generation,
        last_tx,
        status,
        gap_expected,
        gap_observed,
        record.next_notification_id,
    ));
    text.push_str(&format!("sql\t{}\n", hex(record.sql.as_bytes())));
    let params = record
        .params
        .iter()
        .map(|v| hex(v.encode().as_bytes()))
        .collect::<Vec<_>>()
        .join(",");
    text.push_str(&format!("params\t{params}\n"));
    text.push_str("base\n");
    for row in &record.baseline {
        text.push_str("row");
        for (column, value) in row {
            text.push_str(&format!(
                "\t{}={}",
                hex(column.as_bytes()),
                hex(value.encode().as_bytes())
            ));
        }
        text.push('\n');
    }
    text.push_str("endbase\n");
    for notification in &record.queue {
        write_notification(text, notification, "queue");
    }
    for notification in &record.inflight {
        write_notification(text, notification, "inflight");
    }
    text.push_str("endsub\n");
}

fn write_notification(text: &mut String, notification: &Notification, phase: &str) {
    text.push_str(&format!(
        "notif\t{}\t{}\t{}\t{}\t{phase}\n",
        notification.id,
        notification.sequence,
        notification.transaction_id,
        notification.generation,
    ));
    for row in &notification.rows {
        text.push_str("nrow");
        for (column, value) in row {
            text.push_str(&format!(
                "\t{}={}",
                hex(column.as_bytes()),
                hex(value.encode().as_bytes())
            ));
        }
        text.push('\n');
    }
    text.push_str("endnotif\n");
}

#[derive(PartialEq, Eq)]
enum BlockMode {
    None,
    Base,
}

struct NotificationBuilder {
    id: u64,
    sequence: u64,
    transaction_id: u64,
    generation: u64,
    phase: String,
    rows: Vec<crate::engine::Row>,
}

struct RecordBuilder {
    id: u64,
    name: Option<String>,
    watermark: u64,
    next_sequence: u64,
    generation: u64,
    last_transaction_id: Option<u64>,
    status: SubscriptionStatus,
    gap_expected: Option<u64>,
    gap_observed: Option<u64>,
    next_notification_id: u64,
    sql: Option<String>,
    params: Vec<Value>,
    baseline: Vec<crate::engine::Row>,
    mode: BlockMode,
    notification: Option<NotificationBuilder>,
    queue_items: Vec<Notification>,
    inflight: Vec<Notification>,
}

impl RecordBuilder {
    fn parse_meta(fields: &[&str]) -> Result<Self, SubscriptionPersistError> {
        // sub\tid\tname\twatermark\tnext\tgeneration\tlast_tx\tstatus\tgap_e\tgap_o\tnext_notif
        if fields.len() < 11 {
            return Err(SubscriptionPersistError::Invalid(format!(
                "sub line has {} fields",
                fields.len()
            )));
        }
        let id = parse_u64(fields[1])?;
        let name = if fields[2] == "-" {
            None
        } else {
            Some(unhex(fields[2])?)
        };
        let watermark = parse_u64(fields[3])?;
        let next_sequence = parse_u64(fields[4])?;
        let generation = parse_u64(fields[5])?;
        let last_transaction_id = if fields[6] == "-" {
            None
        } else {
            Some(parse_u64(fields[6])?)
        };
        let status = match fields[7] {
            "active" => SubscriptionStatus::Active,
            "paused" => SubscriptionStatus::Paused,
            other => {
                return Err(SubscriptionPersistError::Invalid(format!(
                    "unknown subscription status {other:?}"
                )))
            }
        };
        let gap_expected = optional_u64(fields[8])?;
        let gap_observed = optional_u64(fields[9])?;
        let next_notification_id = parse_u64(fields[10])?;
        Ok(Self {
            id,
            name,
            watermark,
            next_sequence,
            generation,
            last_transaction_id,
            status,
            gap_expected,
            gap_observed,
            next_notification_id,
            sql: None,
            params: Vec::new(),
            baseline: Vec::new(),
            mode: BlockMode::None,
            notification: None,
            queue_items: Vec::new(),
            inflight: Vec::new(),
        })
    }

    fn start_notification(
        &mut self,
        fields: &[&str],
    ) -> Result<(), SubscriptionPersistError> {
        // notif\tid\tsequence\ttxid\tgeneration\tphase; the tag is stripped by
        // the caller, so `fields` here is the five remaining columns.
        if fields.len() < 5 {
            return Err(SubscriptionPersistError::Invalid(
                "notif line has too few fields".into(),
            ));
        }
        self.notification = Some(NotificationBuilder {
            id: parse_u64(fields[0])?,
            sequence: parse_u64(fields[1])?,
            transaction_id: parse_u64(fields[2])?,
            generation: parse_u64(fields[3])?,
            phase: fields[4].to_string(),
            rows: Vec::new(),
        });
        Ok(())
    }

    fn finish_notification(
        &mut self,
        report: &mut SubscriptionLoadReport,
    ) -> Result<(), SubscriptionPersistError> {
        let Some(builder) = self.notification.take() else {
            return Err(SubscriptionPersistError::Invalid(
                "endnotif without notif".into(),
            ));
        };
        let notification = Notification {
            id: builder.id,
            subscription_id: self.id,
            sequence: builder.sequence,
            transaction_id: builder.transaction_id,
            generation: builder.generation,
            rows: builder.rows,
        };
        report.notifications += 1;
        match builder.phase.as_str() {
            "queue" => self.queue_items.push(notification),
            "inflight" => self.inflight.push(notification),
            other => {
                return Err(SubscriptionPersistError::Invalid(format!(
                    "unknown notification phase {other:?}"
                )))
            }
        }
        Ok(())
    }
}

fn finish_builder(
    builder: Option<RecordBuilder>,
    registry: &mut SubscriptionRegistry,
    report: &mut SubscriptionLoadReport,
) -> Result<(), SubscriptionPersistError> {
    let Some(builder) = builder else {
        return Ok(());
    };
    let sql = builder
        .sql
        .ok_or_else(|| SubscriptionPersistError::Invalid("subscription missing sql".into()))?;
    let query = crate::dialect::parse_query(&sql)
        .map_err(|e| SubscriptionPersistError::Invalid(format!("restored sql does not parse: {e}")))?;
    let gap = match (builder.gap_expected, builder.gap_observed) {
        (Some(expected), Some(observed)) => Some(super::GapInfo { expected, observed }),
        _ => None,
    };
    let mut queue = std::collections::VecDeque::new();
    queue.extend(builder.queue_items);
    let mut inflight = std::collections::VecDeque::new();
    inflight.extend(builder.inflight);
    let record = SubscriptionRecord {
        id: builder.id,
        name: builder.name,
        sql,
        params: builder.params,
        query,
        watermark: builder.watermark,
        next_sequence: builder.next_sequence,
        generation: builder.generation,
        last_transaction_id: builder.last_transaction_id,
        baseline: builder.baseline,
        status: builder.status,
        gap,
        next_notification_id: builder.next_notification_id,
        inflight,
        queue,
    };
    registry.restore_record(record);
    report.subscriptions += 1;
    Ok(())
}

fn parse_row(fields: &[&str]) -> Result<crate::engine::Row, SubscriptionPersistError> {
    let mut row: BTreeMap<String, Value> = BTreeMap::new();
    for field in fields {
        let (column_hex, value_hex) = field
            .split_once('=')
            .ok_or_else(|| SubscriptionPersistError::Invalid(format!("bad row field {field:?}")))?;
        let column = unhex(column_hex)?;
        let encoded = unhex(value_hex)?;
        let value = decode_value(&encoded)?;
        row.insert(column, value);
    }
    Ok(row)
}

fn parse_params(text: &str) -> Result<Vec<Value>, SubscriptionPersistError> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut params = Vec::new();
    for part in text.split(',') {
        let encoded = unhex(part)?;
        params.push(decode_value(&encoded)?);
    }
    Ok(params)
}

fn parse_u64(value: &str) -> Result<u64, SubscriptionPersistError> {
    value
        .parse()
        .map_err(|_| SubscriptionPersistError::Invalid(format!("bad integer {value:?}")))
}

fn optional_u64(value: &str) -> Result<Option<u64>, SubscriptionPersistError> {
    if value == "-" {
        Ok(None)
    } else {
        Ok(Some(parse_u64(value)?))
    }
}

fn hex(value: &[u8]) -> String {
    value.iter().map(|v| format!("{v:02x}")).collect()
}

fn unhex(value: &str) -> Result<String, SubscriptionPersistError> {
    if value.len() % 2 != 0 {
        return Err(SubscriptionPersistError::Invalid("odd hex string".into()));
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().chunks(2) {
        let text = std::str::from_utf8(pair)
            .map_err(|_| SubscriptionPersistError::Invalid("bad hex".into()))?;
        bytes.push(
            u8::from_str_radix(text, 16)
                .map_err(|_| SubscriptionPersistError::Invalid("bad hex".into()))?,
        );
    }
    String::from_utf8(bytes)
        .map_err(|_| SubscriptionPersistError::Invalid("hex is not utf8".into()))
}

fn decode_value(value: &str) -> Result<Value, SubscriptionPersistError> {
    if value == "n:" {
        return Ok(Value::Null);
    }
    if value == "b:1" {
        return Ok(Value::Bool(true));
    }
    if value == "b:0" {
        return Ok(Value::Bool(false));
    }
    if let Some(v) = value.strip_prefix("i:") {
        return v
            .parse()
            .map(Value::Int)
            .map_err(|_| SubscriptionPersistError::Invalid(format!("bad int value {value:?}")));
    }
    if let Some(text) = value.strip_prefix("s:") {
        let (_, payload) = text
            .split_once(':')
            .ok_or_else(|| SubscriptionPersistError::Invalid(format!("bad text value {value:?}")))?;
        return Ok(Value::Text(payload.to_string()));
    }
    Err(SubscriptionPersistError::Invalid(format!(
        "unknown encoded value {value:?}"
    )))
}

fn temp_path(path: &Path) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(".tmp");
    PathBuf::from(value)
}
