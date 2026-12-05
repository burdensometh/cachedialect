use super::business::BusinessDayContext;
use std::cmp::Ordering;
use std::fmt::{Display, Formatter};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
}

impl Value {
    pub fn kind(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::Text(_) => "text",
        }
    }

    pub fn encode(&self) -> String {
        match self {
            Value::Null => "n:".to_string(),
            Value::Bool(v) => format!("b:{}", if *v { 1 } else { 0 }),
            Value::Int(v) => format!("i:{v}"),
            Value::Text(v) => format!("s:{}:{}", v.len(), v),
        }
    }

    pub fn truthy(&self) -> Option<bool> {
        match self {
            Value::Bool(v) => Some(*v),
            Value::Null => None,
            _ => None,
        }
    }

    pub fn semantic_cmp(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Value::Null, _) | (_, Value::Null) => None,
            (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
            (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
            (Value::Text(a), Value::Text(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    pub fn total_cmp(&self, other: &Value) -> Ordering {
        let rank = |v: &Value| match v {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int(_) => 2,
            Value::Text(_) => 3,
        };
        match rank(self).cmp(&rank(other)) {
            Ordering::Equal => match (self, other) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
                (Value::Int(a), Value::Int(b)) => a.cmp(b),
                (Value::Text(a), Value::Text(b)) => a.cmp(b),
                _ => Ordering::Equal,
            },
            other => other,
        }
    }
}

impl Display for Value {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Null => write!(f, "NULL"),
            Value::Bool(v) => write!(f, "{v}"),
            Value::Int(v) => write!(f, "{v}"),
            Value::Text(v) => write!(f, "{v}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Literal {
    Value(Value),
    Parameter(usize),
    /// The business day of the moment the read view opened, resolved by the
    /// service against the captured session context before execution.
    CurrentBusinessDay,
}

impl Literal {
    pub fn resolve(&self, params: &[Value]) -> Result<Value, String> {
        match self {
            Literal::Value(v) => Ok(v.clone()),
            Literal::Parameter(index) => params
                .get(index.saturating_sub(1))
                .cloned()
                .ok_or_else(|| format!("missing parameter ${index}")),
            Literal::CurrentBusinessDay => Err(
                "current_business_day was not resolved against a read view".to_string()
            ),
        }
    }
}

/// A column reference, optionally lifted to its business day. The business
/// day of a timestamp column is interpreted in the session timezone against
/// the session calendar, never in a server-default timezone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnRef {
    Column(String),
    BusinessDay(String),
}

impl ColumnRef {
    pub fn base(&self) -> &str {
        match self {
            ColumnRef::Column(column) | ColumnRef::BusinessDay(column) => column,
        }
    }

    pub fn key(&self) -> String {
        match self {
            ColumnRef::Column(column) => column.clone(),
            ColumnRef::BusinessDay(column) => format!("business_day({column})"),
        }
    }

    pub fn uses_business_day(&self) -> bool {
        matches!(self, ColumnRef::BusinessDay(_))
    }
}

impl Display for ColumnRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ColumnRef::Column(column) => write!(f, "{column}"),
            ColumnRef::BusinessDay(column) => write!(f, "business_day({column})"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    pub fn symbol(self) -> &'static str {
        match self {
            CmpOp::Eq => "=",
            CmpOp::Ne => "!=",
            CmpOp::Lt => "<",
            CmpOp::Le => "<=",
            CmpOp::Gt => ">",
            CmpOp::Ge => ">=",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    True,
    Compare {
        column: ColumnRef,
        op: CmpOp,
        value: Literal,
    },
    Between {
        column: ColumnRef,
        low: Literal,
        high: Literal,
    },
    In {
        column: ColumnRef,
        values: Vec<Literal>,
    },
    IsNull {
        column: ColumnRef,
        negated: bool,
    },
    And(Vec<Expr>),
    Or(Vec<Expr>),
}

impl Expr {
    pub fn visit_columns(&self, out: &mut Vec<String>) {
        let mut refs = Vec::new();
        self.visit_column_refs(&mut refs);
        out.extend(refs.into_iter().map(|r| r.base().to_string()));
    }

    pub fn visit_column_refs(&self, out: &mut Vec<ColumnRef>) {
        match self {
            Expr::True => {}
            Expr::Compare { column, .. }
            | Expr::Between { column, .. }
            | Expr::In { column, .. }
            | Expr::IsNull { column, .. } => out.push(column.clone()),
            Expr::And(items) | Expr::Or(items) => {
                for item in items {
                    item.visit_column_refs(out);
                }
            }
        }
    }

    /// True when the predicate depends on the business-day interpretation:
    /// either a `business_day(...)` column reference or a
    /// `current_business_day` literal.
    pub fn uses_business_day(&self) -> bool {
        match self {
            Expr::True => false,
            Expr::Compare { column, value, .. } => {
                column.uses_business_day() || literal_uses_current_day(value)
            }
            Expr::Between {
                column, low, high, ..
            } => {
                column.uses_business_day()
                    || literal_uses_current_day(low)
                    || literal_uses_current_day(high)
            }
            Expr::In { column, values } => {
                column.uses_business_day() || values.iter().any(literal_uses_current_day)
            }
            Expr::IsNull { column, .. } => column.uses_business_day(),
            Expr::And(items) | Expr::Or(items) => items.iter().any(Expr::uses_business_day),
        }
    }

    /// Substitute every `current_business_day` literal with the concrete date
    /// resolved for the read view that this execution runs under.
    pub fn resolve_current_business_day(&mut self, date: &str) {
        match self {
            Expr::True | Expr::IsNull { .. } => {}
            Expr::Compare { value, .. } => resolve_literal(value, date),
            Expr::Between { low, high, .. } => {
                resolve_literal(low, date);
                resolve_literal(high, date);
            }
            Expr::In { values, .. } => {
                for value in values {
                    resolve_literal(value, date);
                }
            }
            Expr::And(items) | Expr::Or(items) => {
                for item in items {
                    item.resolve_current_business_day(date);
                }
            }
        }
    }

    pub fn evaluate<F>(
        &self,
        mut get: F,
        params: &[Value],
        day: Option<&BusinessDayContext>,
    ) -> Result<bool, String>
    where
        F: FnMut(&str) -> Option<Value> + Copy,
    {
        match self {
            Expr::True => Ok(true),
            Expr::Compare { column, op, value } => {
                let left = column_value(column, &mut get, day)?;
                let right = value.resolve(params)?;
                let Some(ordering) = left.semantic_cmp(&right) else {
                    return Ok(false);
                };
                Ok(match op {
                    CmpOp::Eq => ordering == Ordering::Equal,
                    CmpOp::Ne => ordering != Ordering::Equal,
                    CmpOp::Lt => ordering == Ordering::Less,
                    CmpOp::Le => ordering != Ordering::Greater,
                    CmpOp::Gt => ordering == Ordering::Greater,
                    CmpOp::Ge => ordering != Ordering::Less,
                })
            }
            Expr::Between { column, low, high } => {
                let left = column_value(column, &mut get, day)?;
                let low = low.resolve(params)?;
                let high = high.resolve(params)?;
                Ok(matches!(
                    left.semantic_cmp(&low),
                    Some(Ordering::Equal | Ordering::Greater)
                ) && matches!(
                    left.semantic_cmp(&high),
                    Some(Ordering::Equal | Ordering::Less)
                ))
            }
            Expr::In { column, values } => {
                let left = column_value(column, &mut get, day)?;
                for value in values {
                    if left.semantic_cmp(&value.resolve(params)?) == Some(Ordering::Equal) {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::IsNull { column, negated } => {
                let is_null = matches!(column_value(column, &mut get, day)?, Value::Null);
                Ok(if *negated { !is_null } else { is_null })
            }
            Expr::And(items) => {
                for item in items {
                    if !item.evaluate(get, params, day)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Expr::Or(items) => {
                for item in items {
                    if item.evaluate(get, params, day)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }
}

fn literal_uses_current_day(value: &Literal) -> bool {
    matches!(value, Literal::CurrentBusinessDay)
}

fn resolve_literal(value: &mut Literal, date: &str) {
    if matches!(value, Literal::CurrentBusinessDay) {
        *value = Literal::Value(Value::Text(date.to_string()));
    }
}

fn column_value<F>(
    column: &ColumnRef,
    get: &mut F,
    day: Option<&BusinessDayContext>,
) -> Result<Value, String>
where
    F: FnMut(&str) -> Option<Value>,
{
    match column {
        ColumnRef::Column(name) => Ok(get(name).unwrap_or(Value::Null)),
        ColumnRef::BusinessDay(name) => {
            let Some(context) = day else {
                return Err(format!(
                    "business_day({name}) needs a session day context"
                ));
            };
            match get(name) {
                Some(Value::Int(epoch_seconds)) => {
                    Ok(Value::Text(context.business_day_date(epoch_seconds)))
                }
                _ => Ok(Value::Null),
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectItem {
    All,
    Column(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderTerm {
    pub column: String,
    pub descending: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    pub table: String,
    pub projection: Vec<SelectItem>,
    pub predicate: Expr,
    pub order_by: Vec<OrderTerm>,
    pub limit: Option<usize>,
}

impl Query {
    pub fn projected_columns(&self) -> Option<Vec<String>> {
        if self.projection.iter().any(|v| matches!(v, SelectItem::All)) {
            None
        } else {
            Some(
                self.projection
                    .iter()
                    .filter_map(|v| match v {
                        SelectItem::Column(c) => Some(c.clone()),
                        SelectItem::All => None,
                    })
                    .collect(),
            )
        }
    }

    /// True when the query's result depends on the session business-day
    /// interpretation (timezone, calendar version, and the captured clock).
    pub fn uses_business_day(&self) -> bool {
        self.predicate.uses_business_day()
    }

    /// Bind every `current_business_day` literal to the date captured by the
    /// read view this query runs under.
    pub fn resolve_current_business_day(&mut self, date: &str) {
        self.predicate.resolve_current_business_day(date);
    }
}
