use super::ast::{Expr, Literal, Query, SelectItem, Value};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Fingerprint {
    pub version: u8,
    pub canonical: String,
    pub hash: u64,
}

pub fn fingerprint(query: &Query) -> Fingerprint {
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
    let canonical = format!(
        "select:{projection}|from:{}|join:{}|where:{}|order:{order}|limit:{}",
        query.table,
        query
            .join
            .as_ref()
            .map(|join| {
                // `a = b` and `b = a` describe the same equi-join, so order the
                // operands canonically before hashing.
                let (first, second) = if join.a <= join.b {
                    (join.a.as_str(), join.b.as_str())
                } else {
                    (join.b.as_str(), join.a.as_str())
                };
                format!("{}:{first}={second}", join.table)
            })
            .unwrap_or_else(|| "-".into()),
        expr_key(&query.predicate, false),
        query
            .limit
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into())
    );
    let mut hasher = DefaultHasher::new();
    2u8.hash(&mut hasher);
    canonical.hash(&mut hasher);
    Fingerprint {
        version: 2,
        canonical,
        hash: hasher.finish(),
    }
}

pub fn bound_key(query: &Query, params: &[Value]) -> Result<String, String> {
    let mut parts = Vec::new();
    collect_bound(&query.predicate, params, &mut parts)?;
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
