use crate::dialect::Value;
use crate::engine::{CacheDialect, CacheMode, Row, ServiceError};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Comparison {
    pub cached_rows: Vec<Row>,
    pub reference_rows: Vec<Row>,
    pub identical: bool,
    pub used_cache: bool,
}

pub fn compare_query(
    service: &mut CacheDialect,
    sql: &str,
    params: &[Value],
) -> Result<Comparison, ServiceError> {
    let cached = service.query(sql, params, CacheMode::Use)?;
    let reference = service.query(sql, params, CacheMode::Bypass)?;
    Ok(Comparison {
        identical: cached.rows == reference.rows,
        cached_rows: cached.rows,
        reference_rows: reference.rows,
        used_cache: cached.cache_hit,
    })
}
