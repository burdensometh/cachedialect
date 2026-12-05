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
}

impl Literal {
    pub fn resolve(&self, params: &[Value]) -> Result<Value, String> {
        match self {
            Literal::Value(v) => Ok(v.clone()),
            Literal::Parameter(index) => params
                .get(index.saturating_sub(1))
                .cloned()
                .ok_or_else(|| format!("missing parameter ${index}")),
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
        column: String,
        op: CmpOp,
        value: Literal,
    },
    Between {
        column: String,
        low: Literal,
        high: Literal,
    },
    In {
        column: String,
        values: Vec<Literal>,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    And(Vec<Expr>),
    Or(Vec<Expr>),
}

impl Expr {
    pub fn visit_columns(&self, out: &mut Vec<String>) {
        match self {
            Expr::True => {}
            Expr::Compare { column, .. }
            | Expr::Between { column, .. }
            | Expr::In { column, .. }
            | Expr::IsNull { column, .. } => out.push(column.clone()),
            Expr::And(items) | Expr::Or(items) => {
                for item in items {
                    item.visit_columns(out);
                }
            }
        }
    }

    pub fn evaluate<F>(&self, mut get: F, params: &[Value]) -> Result<bool, String>
    where
        F: FnMut(&str) -> Option<Value> + Copy,
    {
        match self {
            Expr::True => Ok(true),
            Expr::Compare { column, op, value } => {
                let left = get(column).unwrap_or(Value::Null);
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
                let left = get(column).unwrap_or(Value::Null);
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
                let left = get(column).unwrap_or(Value::Null);
                for value in values {
                    if left.semantic_cmp(&value.resolve(params)?) == Some(Ordering::Equal) {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::IsNull { column, negated } => {
                let is_null = matches!(get(column), None | Some(Value::Null));
                Ok(if *negated { !is_null } else { is_null })
            }
            Expr::And(items) => {
                for item in items {
                    if !item.evaluate(get, params)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Expr::Or(items) => {
                for item in items {
                    if item.evaluate(get, params)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectItem {
    All,
    Column(String),
    Count,
    CountColumn(String),
    Sum(String),
}

impl SelectItem {
    pub fn is_aggregate(&self) -> bool {
        matches!(
            self,
            SelectItem::Count | SelectItem::CountColumn(_) | SelectItem::Sum(_)
        )
    }

    /// Name of the output column produced by this projection item.
    pub fn output_column(&self) -> Option<String> {
        match self {
            SelectItem::All => None,
            SelectItem::Column(c) => Some(c.clone()),
            SelectItem::Count => Some("count".into()),
            SelectItem::CountColumn(c) => Some(format!("count_{c}")),
            SelectItem::Sum(c) => Some(format!("sum_{c}")),
        }
    }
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
    pub group_by: Vec<String>,
    pub order_by: Vec<OrderTerm>,
    pub limit: Option<usize>,
}

impl Query {
    pub fn is_aggregate(&self) -> bool {
        !self.group_by.is_empty() || self.projection.iter().any(SelectItem::is_aggregate)
    }

    pub fn projected_columns(&self) -> Option<Vec<String>> {
        if self.projection.iter().any(|v| matches!(v, SelectItem::All)) {
            None
        } else {
            Some(
                self.projection
                    .iter()
                    .filter_map(|v| match v {
                        SelectItem::Column(c) => Some(c.clone()),
                        _ => None,
                    })
                    .collect(),
            )
        }
    }
}

/// Encodes a group-by key (a list of values) so each distinct key maps to a
/// distinct string. Every `Value::encode` form is self-delimiting, so the
/// unit separator makes the concatenation injective.
pub fn encode_values(values: &[Value]) -> String {
    values
        .iter()
        .map(Value::encode)
        .collect::<Vec<_>>()
        .join("\u{1f}")
}

/// Deterministic total order over value lists, used to sort aggregate groups.
pub fn compare_values(left: &[Value], right: &[Value]) -> Ordering {
    for (a, b) in left.iter().zip(right.iter()) {
        let order = a.total_cmp(b);
        if order != Ordering::Equal {
            return order;
        }
    }
    left.len().cmp(&right.len())
}
