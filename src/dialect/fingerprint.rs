use super::ast::{narrow_text_to_int, Expr, Query, SelectItem, TypeTag, Value};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

/// Current key semantics. Version 3 keeps the fingerprint purely structural
/// and canonicalizes every condition value — bound or literal, cast or not —
/// column-directedly inside the bound key. Records written under older
/// versions never compare equal to a version-3 key.
pub const FINGERPRINT_VERSION: u8 = 3;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Fingerprint {
    pub version: u8,
    pub canonical: String,
    pub hash: u64,
}

/// Builds the stable structural fingerprint of a query. The fingerprint
/// describes the query *shape* only: each condition value position — literal,
/// placeholder, or explicit cast — canonicalizes to `?`, while the canonical
/// values live in [`bound_key`]. That split is what lets one integer
/// condition spelled as a bound integer, a safely narrowable text, or an
/// explicit cast share a single cache entry.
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
        "select:{projection}|from:{}|where:{}|order:{order}|limit:{}",
        query.table,
        expr_key(&query.predicate),
        query
            .limit
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into())
    );
    let mut hasher = DefaultHasher::new();
    FINGERPRINT_VERSION.hash(&mut hasher);
    canonical.hash(&mut hasher);
    Fingerprint {
        version: FINGERPRINT_VERSION,
        canonical,
        hash: hasher.finish(),
    }
}

/// Encodes the canonical bound values of a query. Casts are applied during
/// resolution (a failed cast is a binding error), and each resolved value is
/// canonicalized against the compared column's type via `typing`, so
/// equivalent spellings of one condition share a single cache key while
/// unsafe or foreign-collation values keep separate keys.
pub fn bound_key(
    query: &Query,
    params: &[Value],
    typing: &dyn Fn(&str) -> Option<TypeTag>,
) -> Result<String, String> {
    let mut parts = Vec::new();
    collect_bound(&query.predicate, params, typing, &mut parts)?;
    Ok(parts.join("|"))
}

/// The canonical cache-key form of a resolved condition value. On an integer
/// column, safely narrowable text becomes the integer; overflow or
/// unparseable text keeps its textual identity and stays a separate
/// condition. Everywhere else the value keeps its own encoding, so text
/// collation semantics never alias integer semantics.
fn value_key(value: &Value, tag: Option<TypeTag>) -> String {
    match (tag, value) {
        (Some(TypeTag::Int), Value::Text(text)) => match narrow_text_to_int(text) {
            Some(v) => format!("i:{v}"),
            None => value.encode(),
        },
        _ => value.encode(),
    }
}

fn expr_key(expr: &Expr) -> String {
    match expr {
        Expr::True => "true".into(),
        Expr::Compare { column, op, .. } => format!("cmp:{column}:{}:?", op.symbol()),
        Expr::Between { column, .. } => format!("between:{column}:?:?"),
        Expr::In { column, values } => {
            let marks = vec!["?"; values.len()].join(",");
            format!("in:{column}:{marks}")
        }
        Expr::IsNull { column, negated } => format!("null:{column}:{negated}"),
        Expr::And(items) => {
            let mut keys = flatten(items, true)
                .iter()
                .map(|v| expr_key(v))
                .collect::<Vec<_>>();
            keys.sort();
            format!("and({})", keys.join(";"))
        }
        Expr::Or(items) => {
            let mut keys = flatten(items, false)
                .iter()
                .map(|v| expr_key(v))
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

fn collect_bound(
    expr: &Expr,
    params: &[Value],
    typing: &dyn Fn(&str) -> Option<TypeTag>,
    out: &mut Vec<String>,
) -> Result<(), String> {
    match expr {
        Expr::True | Expr::IsNull { .. } => {}
        Expr::Compare { column, op, value } => out.push(format!(
            "{column}:{}:{}",
            op.symbol(),
            value_key(&value.resolve(params)?, typing(column))
        )),
        Expr::Between { column, low, high } => {
            let tag = typing(column);
            out.push(format!(
                "{column}:between:{}:{}",
                value_key(&low.resolve(params)?, tag),
                value_key(&high.resolve(params)?, tag)
            ));
        }
        Expr::In { column, values } => {
            let tag = typing(column);
            let mut bound = values
                .iter()
                .map(|v| v.resolve(params).map(|x| value_key(&x, tag)))
                .collect::<Result<Vec<_>, _>>()?;
            bound.sort();
            out.push(format!("{column}:in:{}", bound.join(",")));
        }
        Expr::And(items) | Expr::Or(items) => {
            let mut nested = Vec::new();
            for item in items {
                let mut local = Vec::new();
                collect_bound(item, params, typing, &mut local)?;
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

    fn no_typing(_: &str) -> Option<TypeTag> {
        None
    }

    fn users_typing(column: &str) -> Option<TypeTag> {
        match column {
            "id" | "age" => Some(TypeTag::Int),
            "name" | "note" => Some(TypeTag::Text),
            _ => None,
        }
    }

    #[test]
    fn conjunction_order_is_semantically_identical() {
        let a = parse_query("SELECT id,name FROM users WHERE age >= $1 AND active = true").unwrap();
        let b = parse_query("select id,name from users where active=true and age >= $2").unwrap();
        assert_eq!(fingerprint(&a), fingerprint(&b));
        assert_eq!(
            bound_key(&a, &[Value::Int(18)], &no_typing).unwrap(),
            bound_key(&b, &[Value::Null, Value::Int(18)], &no_typing).unwrap()
        );
    }

    #[test]
    fn integer_condition_spellings_share_one_key() {
        let queries = [
            "select id from users where age >= 18",
            "select id from users where age >= '18'",
            "select id from users where age >= cast('18' as int)",
            "select id from users where age >= $1",
            "select id from users where age >= cast($1 as int)",
        ]
        .map(|sql| parse_query(sql).unwrap());
        let expected = fingerprint(&queries[0]);
        assert_eq!(expected.version, FINGERPRINT_VERSION);
        for query in &queries[1..] {
            assert_eq!(&fingerprint(query), &expected);
        }

        let bound = "age:>=:i:18";
        assert_eq!(bound_key(&queries[0], &[], &users_typing).unwrap(), bound);
        assert_eq!(bound_key(&queries[1], &[], &users_typing).unwrap(), bound);
        assert_eq!(bound_key(&queries[2], &[], &users_typing).unwrap(), bound);
        assert_eq!(
            bound_key(&queries[3], &[Value::Int(18)], &users_typing).unwrap(),
            bound
        );
        assert_eq!(
            bound_key(&queries[3], &[Value::Text("18".into())], &users_typing).unwrap(),
            bound
        );
        assert_eq!(
            bound_key(&queries[4], &[Value::Text("18".into())], &users_typing).unwrap(),
            bound
        );
    }

    #[test]
    fn unsafe_text_and_other_collations_keep_separate_bound_keys() {
        // Same shape, so one structural fingerprint; the separation the
        // cache must keep lives in the canonical bound values.
        let shapes = [
            "select id from users where age >= 18",
            "select id from users where age >= '99999999999999999999'",
            "select id from users where age >= 'abc'",
            "select id from users where age >= ' 18'",
        ]
        .map(|sql| parse_query(sql).unwrap());
        let expected = fingerprint(&shapes[0]);
        for query in &shapes[1..] {
            assert_eq!(&fingerprint(query), &expected);
        }
        let bounds = shapes.map(|query| bound_key(&query, &[], &users_typing).unwrap());
        assert_eq!(bounds[0], "age:>=:i:18");
        // Overflow, unparseable, and decorated text keep their textual
        // identity: separate entries, separate (empty) results.
        assert_eq!(bounds[1], "age:>=:s:20:99999999999999999999");
        assert_eq!(bounds[2], "age:>=:s:3:abc");
        assert_eq!(bounds[3], "age:>=:s:3: 18");

        // A text column keeps its collation: '18' on name is a text
        // comparison and never aliases the integer condition.
        let name_text = bound_key(
            &parse_query("select id from users where name >= '18'").unwrap(),
            &[],
            &users_typing,
        )
        .unwrap();
        let name_int = bound_key(
            &parse_query("select id from users where name >= 18").unwrap(),
            &[],
            &users_typing,
        )
        .unwrap();
        assert_eq!(name_text, "name:>=:s:2:18");
        assert_eq!(name_int, "name:>=:i:18");
        assert_ne!(name_text, name_int);
    }

    #[test]
    fn between_and_in_canonicalize_per_value() {
        let int_between = parse_query("select id from users where age between 18 and 30").unwrap();
        let text_between =
            parse_query("select id from users where age between '18' and '30'").unwrap();
        assert_eq!(fingerprint(&int_between), fingerprint(&text_between));
        assert_eq!(
            bound_key(&int_between, &[], &users_typing).unwrap(),
            bound_key(&text_between, &[], &users_typing).unwrap()
        );

        let int_in = parse_query("select id from users where age in (18, 40)").unwrap();
        let mixed_in = parse_query("select id from users where age in ('18', 40)").unwrap();
        assert_eq!(fingerprint(&int_in), fingerprint(&mixed_in));
        assert_eq!(
            bound_key(&int_in, &[], &users_typing).unwrap(),
            bound_key(&mixed_in, &[], &users_typing).unwrap()
        );
        // IN arity stays part of the shape.
        let wider_in = parse_query("select id from users where age in (18, 40, 60)").unwrap();
        assert_ne!(fingerprint(&int_in), fingerprint(&wider_in));
    }
}
