use std::cmp::Ordering;
use std::fmt::{Display, Formatter};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
}

/// The semantic type of a column as far as condition canonicalization cares.
/// The engine maps its column types onto these tags when building cache keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TypeTag {
    Bool,
    Int,
    Text,
}

/// Narrows a text value to an integer when the text is a strict decimal
/// integer that fits `i64`: an optional `+`/`-` sign followed by ASCII
/// digits, nothing else. Overflow, whitespace, and any other decoration keep
/// the value textual so it never aliases an integer condition.
pub fn narrow_text_to_int(text: &str) -> Option<i64> {
    let digits = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse::<i64>().ok()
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
            // An integer column value compared with text narrows the text to
            // an integer when that is safe; overflow or unparseable text has
            // no integer meaning and matches nothing. The reverse direction
            // (text value, integer literal) is *not* narrowed: text ordering
            // follows the column's collation and stays a separate condition.
            (Value::Int(a), Value::Text(text)) => narrow_text_to_int(text).map(|b| a.cmp(&b)),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastTarget {
    Int,
    Text,
}

impl CastTarget {
    pub fn name(self) -> &'static str {
        match self {
            CastTarget::Int => "int",
            CastTarget::Text => "text",
        }
    }
}

/// Applies an explicit cast. Casts are strict: a failed cast (unparseable or
/// overflowing text to int, bool to int) is a binding error, never a silent
/// fallback to some other comparison semantics.
pub fn cast_value(value: &Value, target: CastTarget) -> Result<Value, String> {
    match target {
        CastTarget::Int => match value {
            Value::Int(_) | Value::Null => Ok(value.clone()),
            Value::Text(text) => narrow_text_to_int(text)
                .map(Value::Int)
                .ok_or_else(|| format!("cannot cast text {text:?} to int")),
            other => Err(format!("cannot cast {} to int", other.kind())),
        },
        CastTarget::Text => match value {
            Value::Text(_) | Value::Null => Ok(value.clone()),
            Value::Int(v) => Ok(Value::Text(v.to_string())),
            Value::Bool(v) => Ok(Value::Text(v.to_string())),
        },
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Literal {
    Value(Value),
    Parameter(usize),
    Cast {
        inner: Box<Literal>,
        target: CastTarget,
    },
}

impl Literal {
    pub fn resolve(&self, params: &[Value]) -> Result<Value, String> {
        match self {
            Literal::Value(v) => Ok(v.clone()),
            Literal::Parameter(index) => params
                .get(index.saturating_sub(1))
                .cloned()
                .ok_or_else(|| format!("missing parameter ${index}")),
            Literal::Cast { inner, target } => {
                let value = inner.resolve(params)?;
                cast_value(&value, *target)
            }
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn narrows_only_strict_decimal_text() {
        assert_eq!(narrow_text_to_int("18"), Some(18));
        assert_eq!(narrow_text_to_int("-18"), Some(-18));
        assert_eq!(narrow_text_to_int("+18"), Some(18));
        assert_eq!(narrow_text_to_int("007"), Some(7));
        assert_eq!(narrow_text_to_int("9223372036854775807"), Some(i64::MAX));
        // Overflow, junk, and decoration stay textual.
        assert_eq!(narrow_text_to_int("9223372036854775808"), None);
        assert_eq!(narrow_text_to_int("-9223372036854775809"), None);
        assert_eq!(narrow_text_to_int("abc"), None);
        assert_eq!(narrow_text_to_int("18 "), None);
        assert_eq!(narrow_text_to_int(" 18"), None);
        assert_eq!(narrow_text_to_int(""), None);
        assert_eq!(narrow_text_to_int("-"), None);
        assert_eq!(narrow_text_to_int("1.5"), None);
        assert_eq!(narrow_text_to_int("0x12"), None);
    }

    #[test]
    fn int_text_comparison_narrows_but_text_collation_stays_separate() {
        assert_eq!(
            Value::Int(18).semantic_cmp(&Value::Text("18".into())),
            Some(Ordering::Equal)
        );
        assert_eq!(
            Value::Int(2).semantic_cmp(&Value::Text("18".into())),
            Some(Ordering::Less)
        );
        // Unparseable or overflowing text has no integer meaning.
        assert_eq!(
            Value::Int(18).semantic_cmp(&Value::Text("abc".into())),
            None
        );
        assert_eq!(
            Value::Int(18).semantic_cmp(&Value::Text("99999999999999999999".into())),
            None
        );
        // The reverse direction is not narrowed: text ordering is a
        // different condition with its own collation.
        assert_eq!(Value::Text("18".into()).semantic_cmp(&Value::Int(18)), None);
        assert_eq!(
            Value::Text("2".into()).semantic_cmp(&Value::Text("18".into())),
            Some(Ordering::Greater)
        );
    }

    #[test]
    fn explicit_casts_are_strict() {
        assert_eq!(
            cast_value(&Value::Text("18".into()), CastTarget::Int),
            Ok(Value::Int(18))
        );
        assert_eq!(
            cast_value(&Value::Int(18), CastTarget::Text),
            Ok(Value::Text("18".into()))
        );
        assert_eq!(cast_value(&Value::Null, CastTarget::Int), Ok(Value::Null));
        assert!(cast_value(&Value::Text("abc".into()), CastTarget::Int).is_err());
        assert!(cast_value(&Value::Text("99999999999999999999".into()), CastTarget::Int).is_err());
        assert!(cast_value(&Value::Bool(true), CastTarget::Int).is_err());
    }
}
