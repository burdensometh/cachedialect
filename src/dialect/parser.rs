use super::ast::{CastTarget, CmpOp, Expr, Literal, OrderTerm, Query, SelectItem, Value};
use super::lexer::{lex, LexError, Token};
use std::fmt::{Display, Formatter};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    pub token: usize,
    pub message: String,
}

impl Display for ParseError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "parse error at token {}: {}", self.token, self.message)
    }
}

impl std::error::Error for ParseError {}

impl From<LexError> for ParseError {
    fn from(value: LexError) -> Self {
        Self {
            token: value.offset,
            message: value.message,
        }
    }
}

pub fn parse_query(input: &str) -> Result<Query, ParseError> {
    Parser::new(lex(input)?).parse()
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn parse(mut self) -> Result<Query, ParseError> {
        self.word("select")?;
        let projection = self.projection()?;
        self.word("from")?;
        let table = self.identifier()?;
        let predicate = if self.peek_word("where") {
            self.pos += 1;
            self.or_expr()?
        } else {
            Expr::True
        };
        let order_by = if self.peek_word("order") {
            self.pos += 1;
            self.word("by")?;
            self.order_terms()?
        } else {
            Vec::new()
        };
        let limit = if self.peek_word("limit") {
            self.pos += 1;
            match self.next() {
                Some(Token::Number(n)) if n >= 0 => Some(n as usize),
                _ => return self.err("LIMIT expects a non-negative integer"),
            }
        } else {
            None
        };
        if matches!(self.peek(), Some(Token::Semi)) {
            self.pos += 1;
        }
        if self.pos != self.tokens.len() {
            return self.err("unexpected trailing input");
        }
        Ok(Query {
            table,
            projection,
            predicate,
            order_by,
            limit,
        })
    }

    fn projection(&mut self) -> Result<Vec<SelectItem>, ParseError> {
        if matches!(self.peek(), Some(Token::Star)) {
            self.pos += 1;
            return Ok(vec![SelectItem::All]);
        }
        let mut items = Vec::new();
        loop {
            items.push(SelectItem::Column(self.identifier()?));
            if matches!(self.peek(), Some(Token::Comma)) {
                self.pos += 1;
            } else {
                break;
            }
        }
        if items.is_empty() {
            self.err("SELECT needs at least one projection")
        } else {
            Ok(items)
        }
    }

    fn order_terms(&mut self) -> Result<Vec<OrderTerm>, ParseError> {
        let mut terms = Vec::new();
        loop {
            let column = self.identifier()?;
            let descending = if self.peek_word("desc") {
                self.pos += 1;
                true
            } else {
                if self.peek_word("asc") {
                    self.pos += 1;
                }
                false
            };
            terms.push(OrderTerm { column, descending });
            if matches!(self.peek(), Some(Token::Comma)) {
                self.pos += 1;
            } else {
                break;
            }
        }
        Ok(terms)
    }

    fn or_expr(&mut self) -> Result<Expr, ParseError> {
        let mut items = vec![self.and_expr()?];
        while self.peek_word("or") {
            self.pos += 1;
            items.push(self.and_expr()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            Expr::Or(items)
        })
    }

    fn and_expr(&mut self) -> Result<Expr, ParseError> {
        let mut items = vec![self.factor()?];
        while self.peek_word("and") {
            self.pos += 1;
            items.push(self.factor()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            Expr::And(items)
        })
    }

    fn factor(&mut self) -> Result<Expr, ParseError> {
        if matches!(self.peek(), Some(Token::LParen)) {
            self.pos += 1;
            let expr = self.or_expr()?;
            self.expect(Token::RParen, "expected closing parenthesis")?;
            return Ok(expr);
        }
        let column = self.identifier()?;
        if self.peek_word("between") {
            self.pos += 1;
            let low = self.literal()?;
            self.word("and")?;
            let high = self.literal()?;
            return Ok(Expr::Between { column, low, high });
        }
        if self.peek_word("in") {
            self.pos += 1;
            self.expect(Token::LParen, "IN expects (")?;
            let mut values = vec![self.literal()?];
            while matches!(self.peek(), Some(Token::Comma)) {
                self.pos += 1;
                values.push(self.literal()?);
            }
            self.expect(Token::RParen, "IN expects )")?;
            return Ok(Expr::In { column, values });
        }
        if self.peek_word("is") {
            self.pos += 1;
            let negated = if self.peek_word("not") {
                self.pos += 1;
                true
            } else {
                false
            };
            self.word("null")?;
            return Ok(Expr::IsNull { column, negated });
        }
        let op = match self.next() {
            Some(Token::Eq) => CmpOp::Eq,
            Some(Token::Ne) => CmpOp::Ne,
            Some(Token::Lt) => CmpOp::Lt,
            Some(Token::Le) => CmpOp::Le,
            Some(Token::Gt) => CmpOp::Gt,
            Some(Token::Ge) => CmpOp::Ge,
            _ => return self.err("expected comparison operator, BETWEEN, IN, or IS NULL"),
        };
        let value = self.literal()?;
        Ok(Expr::Compare { column, op, value })
    }

    fn literal(&mut self) -> Result<Literal, ParseError> {
        if self.peek_word("cast") {
            self.pos += 1;
            self.expect(Token::LParen, "CAST expects (")?;
            let inner = self.literal()?;
            self.word("as")?;
            let target = match self.next() {
                Some(Token::Word(word)) if word == "int" || word == "integer" => CastTarget::Int,
                Some(Token::Word(word)) if word == "text" => CastTarget::Text,
                _ => return self.err("CAST expects INT or TEXT"),
            };
            self.expect(Token::RParen, "CAST expects )")?;
            return Ok(Literal::Cast {
                inner: Box::new(inner),
                target,
            });
        }
        match self.next() {
            Some(Token::Number(v)) => Ok(Literal::Value(Value::Int(v))),
            Some(Token::Text(v)) => Ok(Literal::Value(Value::Text(v))),
            Some(Token::Parameter(v)) => Ok(Literal::Parameter(v)),
            Some(Token::Word(v)) if v == "null" => Ok(Literal::Value(Value::Null)),
            Some(Token::Word(v)) if v == "true" => Ok(Literal::Value(Value::Bool(true))),
            Some(Token::Word(v)) if v == "false" => Ok(Literal::Value(Value::Bool(false))),
            _ => self.err("expected literal or parameter"),
        }
    }

    fn identifier(&mut self) -> Result<String, ParseError> {
        match self.next() {
            Some(Token::Word(value)) if !is_keyword(&value) => Ok(value),
            Some(Token::Word(value)) => {
                self.err(&format!("keyword {value} cannot be an identifier here"))
            }
            _ => self.err("expected identifier"),
        }
    }

    fn word(&mut self, expected: &str) -> Result<(), ParseError> {
        match self.next() {
            Some(Token::Word(value)) if value == expected => Ok(()),
            _ => self.err(&format!("expected {expected}")),
        }
    }

    fn expect(&mut self, token: Token, message: &str) -> Result<(), ParseError> {
        if self.peek() == Some(&token) {
            self.pos += 1;
            Ok(())
        } else {
            self.err(message)
        }
    }

    fn peek_word(&self, word: &str) -> bool {
        matches!(self.peek(), Some(Token::Word(value)) if value == word)
    }

    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).cloned();
        if token.is_some() {
            self.pos += 1;
        }
        token
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn err<T>(&self, message: &str) -> Result<T, ParseError> {
        Err(ParseError {
            token: self.pos,
            message: message.to_string(),
        })
    }
}

fn is_keyword(value: &str) -> bool {
    matches!(
        value,
        "select"
            | "from"
            | "where"
            | "and"
            | "or"
            | "between"
            | "in"
            | "is"
            | "not"
            | "null"
            | "order"
            | "by"
            | "limit"
            | "asc"
            | "desc"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_explicit_casts_in_value_positions() {
        let query = parse_query("select id from users where age >= cast('18' as int)").unwrap();
        match query.predicate {
            Expr::Compare {
                value: Literal::Cast { target, .. },
                ..
            } => assert_eq!(target, CastTarget::Int),
            other => panic!("expected cast comparison, got {other:?}"),
        }
        let query = parse_query(
            "select id from users where age between cast($1 as integer) and 30 and name = cast(18 as text)",
        )
        .unwrap();
        let mut casts = 0;
        fn count_casts(expr: &Expr, casts: &mut usize) {
            match expr {
                Expr::Compare { value, .. } => {
                    if matches!(value, Literal::Cast { .. }) {
                        *casts += 1;
                    }
                }
                Expr::Between { low, .. } => {
                    if matches!(low, Literal::Cast { .. }) {
                        *casts += 1;
                    }
                }
                Expr::And(items) | Expr::Or(items) => {
                    for item in items {
                        count_casts(item, casts);
                    }
                }
                _ => {}
            }
        }
        count_casts(&query.predicate, &mut casts);
        assert_eq!(casts, 2);
    }

    #[test]
    fn rejects_malformed_casts() {
        assert!(parse_query("select id from users where age >= cast('18' as bool)").is_err());
        assert!(parse_query("select id from users where age >= cast('18')").is_err());
        assert!(parse_query("select id from users where age >= cast '18' as int").is_err());
        assert!(parse_query("select id from users where age >= cast('18' as int").is_err());
    }
}
