use std::fmt::{Display, Formatter};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub version: u8,
    pub next_sequence: u64,
    pub database_generation: u64,
    pub last_transaction_id: Option<u64>,
}

#[derive(Debug)]
pub enum CheckpointError {
    Io(std::io::Error),
    Invalid(String),
}

impl Display for CheckpointError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "checkpoint: {e}"),
            Self::Invalid(e) => write!(f, "invalid checkpoint: {e}"),
        }
    }
}

impl std::error::Error for CheckpointError {}
impl From<std::io::Error> for CheckpointError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

pub fn save_checkpoint(
    path: impl AsRef<Path>,
    checkpoint: &Checkpoint,
) -> Result<(), CheckpointError> {
    let path = path.as_ref();
    let mut tmp = PathBuf::from(path);
    tmp.set_extension("checkpoint.tmp");
    let tx = checkpoint
        .last_transaction_id
        .map(|v| v.to_string())
        .unwrap_or_else(|| "-".into());
    fs::write(
        &tmp,
        format!(
            "cachedialect-feed-v2\nnext={}\ngeneration={}\ntransaction={}\n",
            checkpoint.next_sequence, checkpoint.database_generation, tx
        ),
    )?;
    fs::rename(tmp, path)?;
    Ok(())
}

pub fn load_checkpoint(path: impl AsRef<Path>) -> Result<Checkpoint, CheckpointError> {
    let text = fs::read_to_string(path)?;
    let mut lines = text.lines();
    let header = lines
        .next()
        .ok_or_else(|| CheckpointError::Invalid("empty".into()))?;
    let version = match header {
        "cachedialect-feed-v1" => 1,
        "cachedialect-feed-v2" => 2,
        _ => return Err(CheckpointError::Invalid("unknown header".into())),
    };
    let mut next = None;
    let mut generation = None;
    let mut transaction = None;
    for line in lines {
        let (key, value) = line
            .split_once('=')
            .ok_or_else(|| CheckpointError::Invalid(format!("bad line {line}")))?;
        match key {
            "next" => next = Some(parse(value)?),
            "generation" => generation = Some(parse(value)?),
            "transaction" if value == "-" => transaction = Some(None),
            "transaction" => transaction = Some(Some(parse(value)?)),
            _ => return Err(CheckpointError::Invalid(format!("unknown field {key}"))),
        }
    }
    Ok(Checkpoint {
        version,
        next_sequence: next.ok_or_else(|| CheckpointError::Invalid("missing next".into()))?,
        database_generation: generation.unwrap_or(0),
        last_transaction_id: transaction.unwrap_or(None),
    })
}

fn parse(value: &str) -> Result<u64, CheckpointError> {
    value
        .parse()
        .map_err(|_| CheckpointError::Invalid(format!("bad integer {value}")))
}
