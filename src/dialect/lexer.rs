use std::fmt::{Display, Formatter};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Token {
    Word(String),
    Number(i64),
    Text(String),
    Parameter(usize),
    Comma,
    LParen,
    RParen,
    Star,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Semi,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LexError {
    pub offset: usize,
    pub message: String,
}

impl Display for LexError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "lex error at {}: {}", self.offset, self.message)
    }
}

impl std::error::Error for LexError {}

pub fn lex(input: &str) -> Result<Vec<Token>, LexError> {
    let chars: Vec<char> = input.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        match c {
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            '*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            ';' => {
                tokens.push(Token::Semi);
                i += 1;
            }
            '=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            '<' => {
                if chars.get(i + 1) == Some(&'=') {
                    tokens.push(Token::Le);
                    i += 2;
                } else if chars.get(i + 1) == Some(&'>') {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if chars.get(i + 1) == Some(&'=') {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '!' => {
                if chars.get(i + 1) == Some(&'=') {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    return Err(LexError {
                        offset: i,
                        message: "expected !=".into(),
                    });
                }
            }
            '$' => {
                let start = i;
                i += 1;
                let digit_start = i;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if digit_start == i {
                    return Err(LexError {
                        offset: start,
                        message: "parameter needs a positive index".into(),
                    });
                }
                let text: String = chars[digit_start..i].iter().collect();
                let value = text.parse::<usize>().map_err(|_| LexError {
                    offset: start,
                    message: "parameter index is too large".into(),
                })?;
                if value == 0 {
                    return Err(LexError {
                        offset: start,
                        message: "parameter indices start at one".into(),
                    });
                }
                tokens.push(Token::Parameter(value));
            }
            '\'' => {
                let start = i;
                i += 1;
                let mut value = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if chars.get(i + 1) == Some(&'\'') {
                            value.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        value.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(LexError {
                        offset: start,
                        message: "unterminated string".into(),
                    });
                }
                tokens.push(Token::Text(value));
            }
            '-' if chars.get(i + 1).is_some_and(|v| v.is_ascii_digit()) => {
                let start = i;
                i += 1;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                let text: String = chars[start..i].iter().collect();
                tokens.push(Token::Number(text.parse().map_err(|_| LexError {
                    offset: start,
                    message: "integer is out of range".into(),
                })?));
            }
            d if d.is_ascii_digit() => {
                let start = i;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                let text: String = chars[start..i].iter().collect();
                tokens.push(Token::Number(text.parse().map_err(|_| LexError {
                    offset: start,
                    message: "integer is out of range".into(),
                })?));
            }
            a if a == '_' || a.is_ascii_alphabetic() => {
                let start = i;
                i += 1;
                // Qualified names such as `users.plan_id` are lexed as a
                // single word so `.` never has to be a standalone token. A `.`
                // must be followed by another identifier character.
                loop {
                    while i < chars.len() && (chars[i] == '_' || chars[i].is_ascii_alphanumeric()) {
                        i += 1;
                    }
                    if i < chars.len()
                        && chars[i] == '.'
                        && i + 1 < chars.len()
                        && (chars[i + 1] == '_' || chars[i + 1].is_ascii_alphabetic())
                    {
                        i += 2;
                    } else {
                        break;
                    }
                }
                let word: String = chars[start..i].iter().collect();
                tokens.push(Token::Word(word.to_ascii_lowercase()));
            }
            _ => {
                return Err(LexError {
                    offset: i,
                    message: format!("unexpected character {c:?}"),
                })
            }
        }
    }
    Ok(tokens)
}
