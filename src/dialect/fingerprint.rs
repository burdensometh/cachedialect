use super::ast::{Dialect, Expr, Literal, Query, SelectItem, Value};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Fingerprint {
    pub version: u8,
    pub canonical: String,
    pub hash: u64,
}

/// Fingerprints under the current dialect (v3, three-valued NULL logic).
pub fn fingerprint(query: &Query) -> Fingerprint {
    fingerprint_for(Dialect::current(), query)
}

/// Fingerprints never mix across dialects: the version is hashed into the
/// fingerprint and stored alongside it, so a v3 key can never collide with a
/// v2 key even when the canonical text is identical. Synonymous NULL
/// predicates are canonicalized before hashing, so `IS [NOT] DISTINCT FROM
/// NULL` merges with `IS [NOT] NULL` under the same dialect.
pub fn fingerprint_for(dialect: Dialect, query: &Query) -> Fingerprint {
    let projection = query
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::All => "*".to_string(),
            SelectItem::Column(c) => c.clone(),
        })
        .collect::<Vec<_>>()
        .join(",");
    let order = query
        .order_by
        .iter()
        .map(|v| format!("{}:{}", v.column, if v.descending { "d" } else { "a" }))
        .collect::<Vec<_>>()
        .join(",");
    let predicate = query.predicate.canonicalize();
    let canonical = format!(
        "select:{projection}|from:{}|where:{}|order:{order}|limit:{}",
        query.table,
        expr_key(&predicate, false),
        query
            .limit
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into())
    );
    Fingerprint {
        version: dialect.version(),
        hash: versioned_hash(dialect.version(), &canonical),
        canonical,
    }
}

pub(crate) fn versioned_hash(version: u8, canonical: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    version.hash(&mut hasher);
    canonical.hash(&mut hasher);
    hasher.finish()
}

pub fn bound_key(query: &Query, params: &[Value]) -> Result<String, String> {
    let mut parts = Vec::new();
    let predicate = query.predicate.canonicalize();
    collect_bound(&predicate, params, &mut parts)?;
    Ok(parts.join("|"))
}

fn literal_key(value: &Literal, erase_parameter_index: bool) -> String {
    match value {
        Literal::Value(v) => format!("lit:{}", v.encode()),
        Literal::Parameter(_) if erase_parameter_index => "param:?".into(),
        Literal::Parameter(i) => format!("param:{i}"),
    }
}

fn expr_key(expr: &Expr, include_parameter_index: bool) -> String {
    match expr {
        Expr::True => "true".into(),
        Expr::Compare { column, op, value } => format!(
            "cmp:{column}:{}:{}",
            op.symbol(),
            literal_key(value, !include_parameter_index)
        ),
        Expr::Between { column, low, high } => format!(
            "between:{column}:{}:{}",
            literal_key(low, !include_parameter_index),
            literal_key(high, !include_parameter_index)
        ),
        Expr::In { column, values } => {
            let mut values = values
                .iter()
                .map(|v| literal_key(v, !include_parameter_index))
                .collect::<Vec<_>>();
            values.sort();
            format!("in:{column}:{}", values.join(","))
        }
        Expr::IsNull { column, negated } => format!("null:{column}:{negated}"),
        Expr::IsDistinct {
            column,
            negated,
            value,
        } => format!(
            "dist:{column}:{negated}:{}",
            literal_key(value, !include_parameter_index)
        ),
        Expr::And(items) => {
            let mut keys = flatten(items, true)
                .iter()
                .map(|v| expr_key(v, include_parameter_index))
                .collect::<Vec<_>>();
            keys.sort();
            format!("and({})", keys.join(";"))
        }
        Expr::Or(items) => {
            let mut keys = flatten(items, false)
                .iter()
                .map(|v| expr_key(v, include_parameter_index))
                .collect::<Vec<_>>();
            keys.sort();
            format!("or({})", keys.join(";"))
        }
    }
}

fn flatten(items: &[Expr], and: bool) -> Vec<&Expr> {
    let mut out = Vec::new();
    for item in items {
        match item {
            Expr::And(inner) if and => out.extend(flatten(inner, and)),
            Expr::Or(inner) if !and => out.extend(flatten(inner, and)),
            other => out.push(other),
        }
    }
    out
}

fn collect_bound(expr: &Expr, params: &[Value], out: &mut Vec<String>) -> Result<(), String> {
    match expr {
        Expr::True | Expr::IsNull { .. } => {}
        Expr::Compare { column, op, value } => out.push(format!(
            "{column}:{}:{}",
            op.symbol(),
            value.resolve(params)?.encode()
        )),
        Expr::IsDistinct {
            column,
            negated,
            value,
        } => out.push(format!(
            "{column}:dist:{negated}:{}",
            value.resolve(params)?.encode()
        )),
        Expr::Between { column, low, high } => out.push(format!(
            "{column}:between:{}:{}",
            low.resolve(params)?.encode(),
            high.resolve(params)?.encode()
        )),
        Expr::In { column, values } => {
            let mut bound = values
                .iter()
                .map(|v| v.resolve(params).map(|x| x.encode()))
                .collect::<Result<Vec<_>, _>>()?;
            bound.sort();
            out.push(format!("{column}:in:{}", bound.join(",")));
        }
        Expr::And(items) | Expr::Or(items) => {
            let mut nested = Vec::new();
            for item in items {
                let mut local = Vec::new();
                collect_bound(item, params, &mut local)?;
                nested.push(local.join("&"));
            }
            nested.sort();
            out.extend(nested);
        }
    }
    out.sort();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialect::parse_query;

    #[test]
    fn conjunction_order_is_semantically_identical() {
        let a = parse_query("SELECT id,name FROM users WHERE age >= $1 AND active = true").unwrap();
        let b = parse_query("select id,name from users where active=true and age >= $2").unwrap();
        assert_eq!(fingerprint(&a), fingerprint(&b));
        assert_eq!(
            bound_key(&a, &[Value::Int(18)]).unwrap(),
            bound_key(&b, &[Value::Null, Value::Int(18)]).unwrap()
        );
    }
}
