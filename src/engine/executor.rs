use super::{Database, DatabaseError, Row};
use crate::dependency::{ColumnReadSet, JoinDependency};
use crate::dialect::{Expr, Join, Query, SelectItem, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Execution {
    pub rows: Vec<Row>,
    pub evidence_rows: Vec<Row>,
    pub scanned_rows: usize,
    pub matched_rows: usize,
    pub join: Option<JoinDependency>,
}

pub fn execute(
    database: &Database,
    query: &Query,
    params: &[Value],
    generation: u64,
) -> Result<Execution, DatabaseError> {
    let table = database
        .table(&query.table)
        .ok_or_else(|| DatabaseError::UnknownTable(query.table.clone()))?;
    match &query.join {
        None => execute_single(database, query, params, generation, table),
        Some(join) => execute_join(database, query, params, generation, table, join),
    }
}

fn execute_single(
    _database: &Database,
    query: &Query,
    params: &[Value],
    generation: u64,
    table: &super::Table,
) -> Result<Execution, DatabaseError> {
    validate_query(table, query)?;
    let mut matched = Vec::new();
    let mut scanned = 0;
    for (_, row) in table.visible_rows(generation) {
        scanned += 1;
        let is_match = query
            .predicate
            .evaluate(|column| row.get(column).cloned(), params)
            .map_err(DatabaseError::InvalidRow)?;
        if is_match {
            matched.push(row.clone());
        }
    }
    if !query.order_by.is_empty() {
        matched.sort_by(|a, b| {
            for term in &query.order_by {
                let order = a
                    .get(&term.column)
                    .unwrap_or(&Value::Null)
                    .total_cmp(b.get(&term.column).unwrap_or(&Value::Null));
                if order != Ordering::Equal {
                    return if term.descending {
                        order.reverse()
                    } else {
                        order
                    };
                }
            }
            a.get(&table.primary_key)
                .unwrap_or(&Value::Null)
                .total_cmp(b.get(&table.primary_key).unwrap_or(&Value::Null))
        });
    }
    let matched_rows = matched.len();
    if let Some(limit) = query.limit {
        matched.truncate(limit);
    }
    let rows = matched
        .iter()
        .map(|row| project(row, &query.projection))
        .collect();
    Ok(Execution {
        rows,
        evidence_rows: matched,
        scanned_rows: scanned,
        matched_rows,
        join: None,
    })
}

/// Which side of the join a column reference belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

struct Resolver<'a> {
    left_name: &'a str,
    right_name: &'a str,
    left_columns: &'a BTreeMap<String, super::Column>,
    right_columns: &'a BTreeMap<String, super::Column>,
}

impl<'a> Resolver<'a> {
    fn side_of(&self, reference: &str) -> Result<(Side, String), DatabaseError> {
        if let Some((qualifier, column)) = reference.split_once('.') {
            let column = column.to_ascii_lowercase();
            if qualifier.eq_ignore_ascii_case(self.left_name) {
                if self.left_columns.contains_key(&column) {
                    return Ok((Side::Left, column));
                }
            } else if qualifier.eq_ignore_ascii_case(self.right_name) {
                if self.right_columns.contains_key(&column) {
                    return Ok((Side::Right, column));
                }
            }
            return Err(DatabaseError::InvalidRow(format!(
                "query references unknown column {reference}"
            )));
        }
        let column = reference.to_ascii_lowercase();
        let in_left = self.left_columns.contains_key(&column);
        let in_right = self.right_columns.contains_key(&column);
        match (in_left, in_right) {
            (true, false) => Ok((Side::Left, column)),
            (false, true) => Ok((Side::Right, column)),
            (true, true) => Err(DatabaseError::InvalidRow(format!(
                "column {reference} is ambiguous across the joined tables"
            ))),
            (false, false) => Err(DatabaseError::InvalidRow(format!(
                "query references unknown column {reference}"
            ))),
        }
    }

    fn canonical(&self, side: Side, column: &str) -> String {
        let table = match side {
            Side::Left => self.left_name,
            Side::Right => self.right_name,
        };
        format!("{table}.{column}")
    }
}

fn execute_join(
    database: &Database,
    query: &Query,
    params: &[Value],
    generation: u64,
    left: &super::Table,
    join: &Join,
) -> Result<Execution, DatabaseError> {
    let right = database
        .table(&join.table)
        .ok_or_else(|| DatabaseError::UnknownTable(join.table.clone()))?;
    if left.name.eq_ignore_ascii_case(&right.name) {
        return Err(DatabaseError::InvalidRow(
            "a table cannot be joined to itself".into(),
        ));
    }
    let resolver = Resolver {
        left_name: &left.name,
        right_name: &right.name,
        left_columns: &left.columns,
        right_columns: &right.columns,
    };

    let (left_key, right_key) = resolve_join_keys(&resolver, join)?;

    let mut left_reads = ColumnReadSet::default();
    let mut right_reads = ColumnReadSet::default();
    mark_projection_reads(
        &mut left_reads,
        &mut right_reads,
        &resolver,
        &query.projection,
    )?;
    mark_expr_reads(
        &mut left_reads,
        &mut right_reads,
        &resolver,
        &query.predicate,
    )?;
    for term in &query.order_by {
        let (side, column) = resolver.side_of(&term.column)?;
        add_read(&mut left_reads, &mut right_reads, side, &column);
    }
    add_read(&mut left_reads, &mut right_reads, Side::Left, &left_key);
    add_read(&mut left_reads, &mut right_reads, Side::Right, &right_key);

    let predicate = canonicalize_expr(&resolver, &query.predicate)?;
    // To judge whether a left row can take part in any join result, keep the
    // left-side leaves and neutralise the right-side ones.
    let left_predicate = relax_expr(&predicate, &left.name, &right.name, Side::Right);

    // One merged, parenthesised predicate on the canonical column names used
    // for evaluation once a candidate pair is known to join.
    let mut scanned = 0;
    let mut left_candidates = BTreeSet::new();
    for (_, row) in left.visible_rows(generation) {
        scanned += 1;
        if eval_on_side(&left_predicate, row, &left.name, params)? {
            if let Some(key) = join_key_value(row, &left_key) {
                left_candidates.insert(key);
            }
        }
    }

    // Index the right table by its encoded join key. Rows with a null join key
    // never match, mirroring SQL `NULL = NULL` evaluating false.
    let mut index: BTreeMap<String, Vec<(&String, &Row)>> = BTreeMap::new();
    for (_, row) in right.visible_rows(generation) {
        if let Some(key) = join_key_value(row, &right_key) {
            index
                .entry(key)
                .or_default()
                .push((&right.primary_key, row));
        }
    }

    let mut matched = Vec::new();
    for (_, left_row) in left.visible_rows(generation) {
        let Some(left_value) = join_key_value(left_row, &left_key) else {
            continue;
        };
        if !eval_on_side(&left_predicate, left_row, &left.name, params)? {
            continue;
        }
        let Some(candidates) = index.get(&left_value) else {
            continue;
        };
        for (_, right_row) in candidates {
            let mut merged = BTreeMap::new();
            for (column, value) in left_row {
                merged.insert(resolver.canonical(Side::Left, column), value.clone());
            }
            for (column, value) in *(right_row) {
                merged.insert(resolver.canonical(Side::Right, column), value.clone());
            }
            if query
                .predicate
                .evaluate(
                    |column| {
                        let omitted = column;
                        let resolved = resolver.side_of(omitted).ok();
                        resolved.and_then(|(side, col)| {
                            merged.get(&resolver.canonical(side, &col)).cloned()
                        })
                    },
                    params,
                )
                .map_err(DatabaseError::InvalidRow)?
            {
                matched.push(merged);
            }
        }
    }

    if !query.order_by.is_empty() {
        let mut resolved_terms = Vec::new();
        for term in &query.order_by {
            let (side, column) = resolver.side_of(&term.column)?;
            resolved_terms.push((resolver.canonical(side, &column), term.descending));
        }
        matched.sort_by(|a, b| {
            for (column, descending) in &resolved_terms {
                let order = a
                    .get(column)
                    .unwrap_or(&Value::Null)
                    .total_cmp(b.get(column).unwrap_or(&Value::Null));
                if order != Ordering::Equal {
                    return if *descending { order.reverse() } else { order };
                }
            }
            let left_pk = resolver.canonical(Side::Left, &left.primary_key);
            a.get(&left_pk)
                .unwrap_or(&Value::Null)
                .total_cmp(b.get(&left_pk).unwrap_or(&Value::Null))
        });
    }

    let matched_rows = matched.len();
    if let Some(limit) = query.limit {
        matched.truncate(limit);
    }
    let rows = matched
        .iter()
        .map(|row| project_join(row, &query.projection, &resolver))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Execution {
        rows,
        evidence_rows: matched,
        scanned_rows: scanned,
        matched_rows,
        join: Some(JoinDependency {
            left: left.name.clone(),
            right: right.name.clone(),
            left_key: resolver.canonical(Side::Left, &left_key),
            right_key: resolver.canonical(Side::Right, &right_key),
            left_pk: left.primary_key.clone(),
            right_pk: right.primary_key.clone(),
            left_reads,
            right_reads,
            left_candidates,
            left_predicate,
            predicate,
        }),
    })
}

fn resolve_join_keys(
    resolver: &Resolver<'_>,
    join: &Join,
) -> Result<(String, String), DatabaseError> {
    let (a_side, a_column) = resolver.side_of(&join.a)?;
    let (b_side, b_column) = resolver.side_of(&join.b)?;
    let (left_column, right_column) = match (a_side, b_side) {
        (Side::Left, Side::Right) => (a_column, b_column),
        (Side::Right, Side::Left) => (b_column, a_column),
        _ => {
            return Err(DatabaseError::InvalidRow(
                "JOIN ON must equate a column from each joined table".into(),
            ))
        }
    };
    Ok((left_column, right_column))
}

fn join_key_value(row: &Row, column: &str) -> Option<String> {
    match row.get(column) {
        Some(Value::Null) | None => None,
        Some(value) => Some(value.encode()),
    }
}

fn add_read(
    left_reads: &mut ColumnReadSet,
    right_reads: &mut ColumnReadSet,
    side: Side,
    column: &str,
) {
    match side {
        Side::Left => {
            left_reads.projected.insert(column.to_string());
        }
        Side::Right => {
            right_reads.projected.insert(column.to_string());
        }
    }
}

fn mark_projection_reads(
    left_reads: &mut ColumnReadSet,
    right_reads: &mut ColumnReadSet,
    resolver: &Resolver<'_>,
    projection: &[SelectItem],
) -> Result<(), DatabaseError> {
    for item in projection {
        match item {
            SelectItem::All => {
                left_reads.all_columns = true;
                right_reads.all_columns = true;
            }
            SelectItem::Column(reference) => {
                let (side, column) = resolver.side_of(reference)?;
                match side {
                    Side::Left => {
                        left_reads.projected.insert(column);
                    }
                    Side::Right => {
                        right_reads.projected.insert(column);
                    }
                }
            }
        }
    }
    Ok(())
}

fn mark_expr_reads(
    left_reads: &mut ColumnReadSet,
    right_reads: &mut ColumnReadSet,
    resolver: &Resolver<'_>,
    expr: &Expr,
) -> Result<(), DatabaseError> {
    match expr {
        Expr::True => {}
        Expr::Compare { column, .. }
        | Expr::Between { column, .. }
        | Expr::In { column, .. }
        | Expr::IsNull { column, .. } => {
            let (side, column) = resolver.side_of(column)?;
            match side {
                Side::Left => {
                    left_reads.predicate.insert(column);
                }
                Side::Right => {
                    right_reads.predicate.insert(column);
                }
            }
        }
        Expr::And(items) | Expr::Or(items) => {
            for item in items {
                mark_expr_reads(left_reads, right_reads, resolver, item)?;
            }
        }
    }
    Ok(())
}

fn canonicalize_expr(resolver: &Resolver<'_>, expr: &Expr) -> Result<Expr, DatabaseError> {
    Ok(match expr {
        Expr::True => Expr::True,
        Expr::Compare { column, op, value } => {
            let (side, column) = resolver.side_of(column)?;
            Expr::Compare {
                column: resolver.canonical(side, &column),
                op: *op,
                value: value.clone(),
            }
        }
        Expr::Between { column, low, high } => {
            let (side, column) = resolver.side_of(column)?;
            Expr::Between {
                column: resolver.canonical(side, &column),
                low: low.clone(),
                high: high.clone(),
            }
        }
        Expr::In { column, values } => {
            let (side, column) = resolver.side_of(column)?;
            Expr::In {
                column: resolver.canonical(side, &column),
                values: values.clone(),
            }
        }
        Expr::IsNull { column, negated } => {
            let (side, column) = resolver.side_of(column)?;
            Expr::IsNull {
                column: resolver.canonical(side, &column),
                negated: *negated,
            }
        }
        Expr::And(items) => Expr::And(
            items
                .iter()
                .map(|item| canonicalize_expr(resolver, item))
                .collect::<Result<_, _>>()?,
        ),
        Expr::Or(items) => Expr::Or(
            items
                .iter()
                .map(|item| canonicalize_expr(resolver, item))
                .collect::<Result<_, _>>()?,
        ),
    })
}

/// Replace every leaf that belongs to `drop` with `TRUE`, giving an
/// over-approximation of the predicate restricted to the other side.
fn relax_expr(expr: &Expr, left_name: &str, right_name: &str, drop: Side) -> Expr {
    match expr {
        Expr::True => Expr::True,
        Expr::Compare { .. } | Expr::Between { .. } | Expr::In { .. } | Expr::IsNull { .. } => {
            let column = leaf_column(expr);
            let side = if column.starts_with(&format!("{left_name}.")) {
                Side::Left
            } else if column.starts_with(&format!("{right_name}.")) {
                Side::Right
            } else {
                drop
            };
            if side == drop {
                Expr::True
            } else {
                expr.clone()
            }
        }
        Expr::And(items) => Expr::And(
            items
                .iter()
                .map(|item| relax_expr(item, left_name, right_name, drop))
                .collect(),
        ),
        Expr::Or(items) => Expr::Or(
            items
                .iter()
                .map(|item| relax_expr(item, left_name, right_name, drop))
                .collect(),
        ),
    }
}

fn leaf_column(expr: &Expr) -> &str {
    match expr {
        Expr::Compare { column, .. }
        | Expr::Between { column, .. }
        | Expr::In { column, .. }
        | Expr::IsNull { column, .. } => column,
        _ => "",
    }
}

/// Evaluate an expression whose leaves all carry a `table.column` prefix,
/// against a single-side row keyed by bare column name.
fn eval_on_side(
    expr: &Expr,
    row: &Row,
    table: &str,
    params: &[Value],
) -> Result<bool, DatabaseError> {
    expr.evaluate(
        |reference| {
            let bare = reference
                .strip_prefix(&format!("{table}."))
                .unwrap_or(reference);
            row.get(bare).cloned()
        },
        params,
    )
    .map_err(DatabaseError::InvalidRow)
}

fn project_join(
    row: &Row,
    projection: &[SelectItem],
    resolver: &Resolver<'_>,
) -> Result<Row, DatabaseError> {
    if projection.iter().any(|v| matches!(v, SelectItem::All)) {
        return Ok(row.clone());
    }
    let mut out = BTreeMap::new();
    for item in projection {
        let SelectItem::Column(reference) = item else {
            continue;
        };
        let (side, column) = resolver.side_of(reference)?;
        let value = row
            .get(&resolver.canonical(side, &column))
            .cloned()
            .unwrap_or(Value::Null);
        out.insert(reference.clone(), value);
    }
    Ok(out)
}

fn validate_query(table: &super::Table, query: &Query) -> Result<(), DatabaseError> {
    let mut referenced = Vec::new();
    query.predicate.visit_columns(&mut referenced);
    referenced.extend(query.order_by.iter().map(|v| v.column.clone()));
    referenced.extend(query.projection.iter().filter_map(|v| match v {
        SelectItem::Column(c) => Some(c.clone()),
        SelectItem::All => None,
    }));
    for column in referenced {
        if !table.columns.contains_key(&column) {
            return Err(DatabaseError::InvalidRow(format!(
                "query references unknown column {}.{column}",
                table.name
            )));
        }
    }
    Ok(())
}

fn project(row: &Row, projection: &[SelectItem]) -> Row {
    if projection.iter().any(|v| matches!(v, SelectItem::All)) {
        return row.clone();
    }
    projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::Column(column) => Some((
                column.clone(),
                row.get(column).cloned().unwrap_or(Value::Null),
            )),
            SelectItem::All => None,
        })
        .collect()
}
