use super::{CacheEntry, CacheKey, CacheStore};
use crate::dependency::{QueryEvidence, RowImage};
use crate::dialect::{DayContextKey, Fingerprint, Value};
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Debug)]
pub enum PersistError {
    Io(std::io::Error),
    Invalid(String),
}

impl Display for PersistError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            PersistError::Io(e) => write!(f, "cache persistence: {e}"),
            PersistError::Invalid(e) => write!(f, "invalid cache file: {e}"),
        }
    }
}

impl std::error::Error for PersistError {}
impl From<std::io::Error> for PersistError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedCache {
    pub format_version: u8,
    pub imported_entries: usize,
    pub reusable_entries: usize,
}

pub fn save_cache_file(path: impl AsRef<Path>, store: &CacheStore) -> Result<(), PersistError> {
    let path = path.as_ref();
    let tmp = temp_path(path);
    let mut text = String::from("cachedialect-cache-v3\n");
    for entry in store.entries() {
        text.push_str(&format!(
            "entry\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
            entry.id,
            entry.key.fingerprint.hash,
            hex(&entry.key.fingerprint.canonical),
            hex(&entry.key.bound),
            entry.published_generation,
            entry.feed_watermark,
            hex(&entry.evidence.table),
            encode_day_context(&entry.key.day)
        ));
        for row in entry.rows.iter() {
            text.push_str("row");
            for (column, value) in row {
                text.push_str(&format!("\t{}={}", hex(column), hex(&value.encode())));
            }
            text.push('\n');
        }
        text.push_str("end\n");
    }
    fs::write(&tmp, text.as_bytes())?;
    fs::rename(&tmp, path)?;
    Ok(())
}

pub fn write_v1_sample(
    path: impl AsRef<Path>,
    table: &str,
    fingerprint: &str,
    rows: &[RowImage],
) -> Result<(), PersistError> {
    let mut text = format!(
        "cachedialect-cache-v1\nentry\t1\t{}\t{}\n",
        hex(table),
        hex(fingerprint)
    );
    for row in rows {
        text.push_str("row");
        for (column, value) in row {
            text.push_str(&format!("\t{}={}", hex(column), hex(&value.encode())));
        }
        text.push('\n');
    }
    text.push_str("end\n");
    fs::write(path, text)?;
    Ok(())
}

pub fn load_cache_file(
    path: impl AsRef<Path>,
    store: &mut CacheStore,
) -> Result<PersistedCache, PersistError> {
    let text = fs::read_to_string(path)?;
    let mut lines = text.lines();
    let header = lines
        .next()
        .ok_or_else(|| PersistError::Invalid("empty file".into()))?;
    let version = match header {
        "cachedialect-cache-v1" => 1,
        "cachedialect-cache-v2" => 2,
        "cachedialect-cache-v3" => 3,
        _ => return Err(PersistError::Invalid("unknown header".into())),
    };
    let mut imported = 0;
    let mut reusable = 0;
    let mut current: Option<(u64, CacheKey, u64, u64, String, Vec<RowImage>)> = None;
    for line in lines {
        let fields = line.split('\t').collect::<Vec<_>>();
        match fields.first().copied() {
            Some("entry") if version == 3 && fields.len() == 9 => {
                flush(&mut current, store, version, &mut imported, &mut reusable)?;
                let id = parse_u64(fields[1])?;
                let hash = parse_u64(fields[2])?;
                let canonical = unhex(fields[3])?;
                let bound = unhex(fields[4])?;
                let generation = parse_u64(fields[5])?;
                let watermark = parse_u64(fields[6])?;
                let table = unhex(fields[7])?;
                let day = decode_day_context(fields[8])?;
                current = Some((
                    id,
                    CacheKey {
                        fingerprint: Fingerprint {
                            version: 3,
                            canonical,
                            hash,
                        },
                        bound,
                        day,
                    },
                    generation,
                    watermark,
                    table,
                    Vec::new(),
                ));
            }
            Some("entry") if version == 2 && fields.len() == 8 => {
                flush(&mut current, store, version, &mut imported, &mut reusable)?;
                let id = parse_u64(fields[1])?;
                let hash = parse_u64(fields[2])?;
                let canonical = unhex(fields[3])?;
                let bound = unhex(fields[4])?;
                let generation = parse_u64(fields[5])?;
                let watermark = parse_u64(fields[6])?;
                let table = unhex(fields[7])?;
                current = Some((
                    id,
                    CacheKey {
                        fingerprint: Fingerprint {
                            version: 2,
                            canonical,
                            hash,
                        },
                        bound,
                        day: None,
                    },
                    generation,
                    watermark,
                    table,
                    Vec::new(),
                ));
            }
            Some("entry") if version == 1 && fields.len() == 4 => {
                flush(&mut current, store, version, &mut imported, &mut reusable)?;
                let id = parse_u64(fields[1])?;
                let table = unhex(fields[2])?;
                let canonical = unhex(fields[3])?;
                current = Some((
                    id,
                    CacheKey {
                        fingerprint: Fingerprint {
                            version: 1,
                            hash: stable_hash(&canonical),
                            canonical,
                        },
                        bound: String::new(),
                        day: None,
                    },
                    0,
                    0,
                    table,
                    Vec::new(),
                ));
            }
            Some("row") => {
                let Some(value) = current.as_mut() else {
                    return Err(PersistError::Invalid("row outside entry".into()));
                };
                let mut row = BTreeMap::new();
                for field in fields.iter().skip(1) {
                    let (column, encoded) = field
                        .split_once('=')
                        .ok_or_else(|| PersistError::Invalid("bad row field".into()))?;
                    row.insert(unhex(column)?, decode_value(&unhex(encoded)?)?);
                }
                value.5.push(row);
            }
            Some("end") => flush(&mut current, store, version, &mut imported, &mut reusable)?,
            Some("") | None => {}
            _ => return Err(PersistError::Invalid(format!("unexpected line {line:?}"))),
        }
    }
    flush(&mut current, store, version, &mut imported, &mut reusable)?;
    Ok(PersistedCache {
        format_version: version,
        imported_entries: imported,
        reusable_entries: reusable,
    })
}

fn flush(
    current: &mut Option<(u64, CacheKey, u64, u64, String, Vec<RowImage>)>,
    store: &mut CacheStore,
    version: u8,
    imported: &mut usize,
    _reusable: &mut usize,
) -> Result<(), PersistError> {
    let Some((id, key, generation, watermark, table, rows)) = current.take() else {
        return Ok(());
    };
    let evidence = QueryEvidence::legacy(table);
    let entry = CacheEntry {
        id,
        key,
        rows: Arc::new(rows),
        evidence,
        snapshot_generation: generation,
        published_generation: generation,
        feed_watermark: watermark,
        invalidated_generation: None,
        invalidation_reason: Some(format!(
            "imported v{version} without complete executable predicate evidence"
        )),
    };
    store.install_imported(entry);
    *imported += 1;
    Ok(())
}

fn temp_path(path: &Path) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(".tmp");
    PathBuf::from(value)
}

fn encode_day_context(day: &Option<DayContextKey>) -> String {
    match day {
        None => "-".to_string(),
        Some(key) => format!("{}:{}", key.timezone_minutes, key.calendar_version),
    }
}

fn decode_day_context(value: &str) -> Result<Option<DayContextKey>, PersistError> {
    if value == "-" {
        return Ok(None);
    }
    let (timezone, version) = value
        .split_once(':')
        .ok_or_else(|| PersistError::Invalid(format!("bad day context {value}")))?;
    let timezone_minutes = timezone
        .parse()
        .map_err(|_| PersistError::Invalid(format!("bad day context timezone {value}")))?;
    let calendar_version = version
        .parse()
        .map_err(|_| PersistError::Invalid(format!("bad day context version {value}")))?;
    Ok(Some(DayContextKey {
        timezone_minutes,
        calendar_version,
    }))
}

fn parse_u64(value: &str) -> Result<u64, PersistError> {
    value
        .parse()
        .map_err(|_| PersistError::Invalid(format!("bad integer {value}")))
}

fn hex(value: &str) -> String {
    value
        .as_bytes()
        .iter()
        .map(|v| format!("{v:02x}"))
        .collect()
}
fn unhex(value: &str) -> Result<String, PersistError> {
    if value.len() % 2 != 0 {
        return Err(PersistError::Invalid("odd hex string".into()));
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().chunks(2) {
        let text =
            std::str::from_utf8(pair).map_err(|_| PersistError::Invalid("bad hex".into()))?;
        bytes.push(
            u8::from_str_radix(text, 16).map_err(|_| PersistError::Invalid("bad hex".into()))?,
        );
    }
    String::from_utf8(bytes).map_err(|_| PersistError::Invalid("hex is not utf8".into()))
}

fn decode_value(value: &str) -> Result<Value, PersistError> {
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
            .map_err(|_| PersistError::Invalid("bad int value".into()));
    }
    if let Some(v) = value.strip_prefix("s:") {
        let (_, text) = v
            .split_once(':')
            .ok_or_else(|| PersistError::Invalid("bad text value".into()))?;
        return Ok(Value::Text(text.into()));
    }
    Err(PersistError::Invalid("unknown value".into()))
}

fn stable_hash(value: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}
