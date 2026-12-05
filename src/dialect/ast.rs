use std::cmp::Ordering;
use std::fmt::{Display, Formatter};

/// Dialect versions pin the semantics a cached entry was produced under.
/// V2 is the frozen two-valued baseline; V3 evaluates NULL comparisons with
/// explicit three-valued logic and accepts `IS [NOT] DISTINCT FROM`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Dialect {
    V2,
    V3,
}

impl Dialect {
    pub fn version(self) -> u8 {
        match self {
            Dialect::V2 => 2,
            Dialect::V3 => 3,
        }
    }

    pub fn from_version(version: u8) -> Option<Self> {
        match version {
            2 => Some(Dialect::V2),
            3 => Some(Dialect::V3),
            _ => None,
        }
    }

    pub fn current() -> Self {
        Dialect::V3
    }
}

impl Default for Dialect {
    fn default() -> Self {
        Dialect::current()
    }
}

impl Display for Dialect {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "v{}", self.version())
    }
}

/// Explicit three-valued truth used by dialect v3. SQL NULL comparisons yield
/// `Unknown`; a row only enters a `WHERE` result when the predicate is `True`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Tri {
    False,
    Unknown,
    True,
}

impl Tri {
    pub fn from_bool(value: bool) -> Self {
        if value {
            Tri::True
        } else {
            Tri::False
        }
    }

    pub fn is_true(self) -> bool {
        matches!(self, Tri::True)
    }

    pub fn and(self, other: Self) -> Self {
        match (self, other) {
            (Tri::False, _) | (_, Tri::False) => Tri::False,
            (Tri::True, Tri::True) => Tri::True,
            _ => Tri::Unknown,
        }
    }

    pub fn or(self, other: Self) -> Self {
        match (self, other) {
            (Tri::True, _) | (_, Tri::True) => Tri::True,
            (Tri::False, Tri::False) => Tri::False,
            _ => Tri::Unknown,
        }
    }

    pub fn not(self) -> Self {
        match self {
            Tri::True => Tri::False,
            Tri::False => Tri::True,
            Tri::Unknown => Tri::Unknown,
        }
    }
}

impl Display for Tri {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Tri::False => write!(f, "false"),
            Tri::Unknown => write!(f, "unknown"),
            Tri::True => write!(f, "true"),
        }
    }
}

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
    IsDistinct {
        column: String,
        negated: bool,
        value: Literal,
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
            | Expr::IsNull { column, .. }
            | Expr::IsDistinct { column, .. } => out.push(column.clone()),
            Expr::And(items) | Expr::Or(items) => {
                for item in items {
                    item.visit_columns(out);
                }
            }
        }
    }

    /// Whether the expression uses v3-only surface syntax. `IS [NOT] DISTINCT
    /// FROM NULL` canonicalizes to `IS [NOT] NULL` first, so only a DISTINCT
    /// comparison against a non-NULL value remains v3-only.
    pub fn uses_is_distinct(&self) -> bool {
        match self {
            Expr::IsDistinct { .. } => true,
            Expr::And(items) | Expr::Or(items) => items.iter().any(Expr::uses_is_distinct),
            _ => false,
        }
    }

    /// Rewrites synonymous NULL predicates to one canonical shape so they
    /// share a fingerprint: `IS DISTINCT FROM NULL` is `IS NOT NULL`, and
    /// `IS NOT DISTINCT FROM NULL` is `IS NULL`. Idempotent.
    pub fn canonicalize(&self) -> Expr {
        match self {
            Expr::IsDistinct {
                column,
                negated,
                value: Literal::Value(Value::Null),
            } => Expr::IsNull {
                column: column.clone(),
                negated: !negated,
            },
            Expr::And(items) => Expr::And(items.iter().map(Expr::canonicalize).collect()),
            Expr::Or(items) => Expr::Or(items.iter().map(Expr::canonicalize).collect()),
            other => other.clone(),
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
            Expr::IsDistinct {
                column,
                negated,
                value,
            } => {
                // DISTINCT comparisons are two-valued by nature, so the legacy
                // evaluator agrees with the three-valued one here.
                let left = get(column).unwrap_or(Value::Null);
                let right = value.resolve(params)?;
                let distinct = values_distinct(&left, &right);
                Ok(if *negated { !distinct } else { distinct })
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

    /// Dialect v3 evaluation: NULL comparisons yield `Tri::Unknown` instead of
    /// a hard `false`. A row enters a `WHERE` result only when the outcome is
    /// `Tri::True`; callers use `Tri::is_true` for membership.
    pub fn evaluate_tri<F>(&self, mut get: F, params: &[Value]) -> Result<Tri, String>
    where
        F: FnMut(&str) -> Option<Value> + Copy,
    {
        match self {
            Expr::True => Ok(Tri::True),
            Expr::Compare { column, op, value } => {
                let left = get(column).unwrap_or(Value::Null);
                let right = value.resolve(params)?;
                let Some(ordering) = left.semantic_cmp(&right) else {
                    return Ok(Tri::Unknown);
                };
                Ok(Tri::from_bool(match op {
                    CmpOp::Eq => ordering == Ordering::Equal,
                    CmpOp::Ne => ordering != Ordering::Equal,
                    CmpOp::Lt => ordering == Ordering::Less,
                    CmpOp::Le => ordering != Ordering::Greater,
                    CmpOp::Gt => ordering == Ordering::Greater,
                    CmpOp::Ge => ordering != Ordering::Less,
                }))
            }
            Expr::Between { column, low, high } => {
                let left = get(column).unwrap_or(Value::Null);
                let low = low.resolve(params)?;
                let high = high.resolve(params)?;
                let lower = match left.semantic_cmp(&low) {
                    None => Tri::Unknown,
                    Some(Ordering::Less) => Tri::False,
                    Some(_) => Tri::True,
                };
                let upper = match left.semantic_cmp(&high) {
                    None => Tri::Unknown,
                    Some(Ordering::Greater) => Tri::False,
                    Some(_) => Tri::True,
                };
                Ok(lower.and(upper))
            }
            Expr::In { column, values } => {
                let left = get(column).unwrap_or(Value::Null);
                let mut acc = Tri::False;
                for value in values {
                    let right = value.resolve(params)?;
                    let equal = match left.semantic_cmp(&right) {
                        None => Tri::Unknown,
                        Some(Ordering::Equal) => Tri::True,
                        Some(_) => Tri::False,
                    };
                    acc = acc.or(equal);
                }
                Ok(acc)
            }
            Expr::IsNull { column, negated } => {
                let is_null = matches!(get(column), None | Some(Value::Null));
                Ok(Tri::from_bool(if *negated { !is_null } else { is_null }))
            }
            Expr::IsDistinct {
                column,
                negated,
                value,
            } => {
                let left = get(column).unwrap_or(Value::Null);
                let right = value.resolve(params)?;
                let distinct = values_distinct(&left, &right);
                Ok(Tri::from_bool(if *negated { !distinct } else { distinct }))
            }
            Expr::And(items) => {
                let mut acc = Tri::True;
                for item in items {
                    acc = acc.and(item.evaluate_tri(get, params)?);
                }
                Ok(acc)
            }
            Expr::Or(items) => {
                let mut acc = Tri::False;
                for item in items {
                    acc = acc.or(item.evaluate_tri(get, params)?);
                }
                Ok(acc)
            }
        }
    }
}

/// SQL `IS DISTINCT FROM` value rule: NULL is distinct from any non-NULL
/// value, two NULLs are not distinct, and non-NULL values follow equality.
/// Values that cannot be ordered (e.g. mismatched types) count as distinct.
fn values_distinct(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Null, Value::Null) => false,
        (Value::Null, _) | (_, Value::Null) => true,
        _ => left.semantic_cmp(right) != Some(Ordering::Equal),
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
    /// Returns the query with synonymous NULL predicates rewritten to their
    /// canonical shape (see `Expr::canonicalize`).
    pub fn canonicalized(&self) -> Query {
        Query {
            predicate: self.predicate.canonicalize(),
            ..self.clone()
        }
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
                        SelectItem::All => None,
                    })
                    .collect(),
            )
        }
    }
}
