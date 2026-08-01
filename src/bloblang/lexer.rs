//! Tokenizer for the Bloblang subset. Newlines separate statements, so
//! they are tokens — but only at bracket depth zero, letting expressions
//! (if-blocks, literals, argument lists) span lines.

use anyhow::{bail, Result};

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Tok {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    Dot,
    Comma,
    Dollar,
    LParen,
    RParen,
    LBrace,
    RBrace,
    LBracket,
    RBracket,
    Colon,
    Assign,
    Eq,
    Ne,
    Lt,
    Gt,
    Le,
    Ge,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Not,
    And,
    Or,
    Arrow,
    Newline,
}

#[derive(Debug, Clone)]
pub(crate) struct Token {
    pub tok: Tok,
    pub line: usize,
}

pub(crate) fn lex(src: &str) -> Result<Vec<Token>> {
    let mut tokens = Vec::new();
    let mut chars = src.chars().peekable();
    let mut line = 1usize;
    let mut depth = 0usize;

    let push = |tok: Tok, line: usize, tokens: &mut Vec<Token>| {
        tokens.push(Token { tok, line });
    };

    while let Some(&c) = chars.peek() {
        match c {
            '\n' => {
                chars.next();
                if depth == 0 {
                    push(Tok::Newline, line, &mut tokens);
                }
                line += 1;
            }
            ' ' | '\t' | '\r' => {
                chars.next();
            }
            '#' => {
                for next in chars.by_ref() {
                    if next == '\n' {
                        if depth == 0 {
                            push(Tok::Newline, line, &mut tokens);
                        }
                        line += 1;
                        break;
                    }
                }
            }
            '"' => {
                chars.next();
                let mut s = String::new();
                loop {
                    match chars.next() {
                        None => bail!("line {line}: unterminated string"),
                        Some('"') => break,
                        Some('\\') => match chars.next() {
                            Some('n') => s.push('\n'),
                            Some('t') => s.push('\t'),
                            Some('r') => s.push('\r'),
                            Some('"') => s.push('"'),
                            Some('\\') => s.push('\\'),
                            other => bail!("line {line}: bad escape {other:?}"),
                        },
                        Some('\n') => bail!("line {line}: unterminated string"),
                        Some(other) => s.push(other),
                    }
                }
                push(Tok::Str(s), line, &mut tokens);
            }
            '0'..='9' => {
                let mut text = String::new();
                while let Some(&d) = chars.peek() {
                    if d.is_ascii_digit() || d == '.' || d == 'e' || d == 'E' || d == '_' {
                        // Only consume '.' if a digit follows: `1.foo()` is
                        // a method call on the integer 1.
                        if d == '.' {
                            let mut ahead = chars.clone();
                            ahead.next();
                            if !ahead.peek().is_some_and(|c| c.is_ascii_digit()) {
                                break;
                            }
                        }
                        text.push(d);
                        chars.next();
                    } else {
                        break;
                    }
                }
                let text = text.replace('_', "");
                if text.contains(['.', 'e', 'E']) {
                    let value: f64 = text
                        .parse()
                        .map_err(|_| anyhow::anyhow!("line {line}: invalid number {text:?}"))?;
                    push(Tok::Float(value), line, &mut tokens);
                } else {
                    match text.parse::<i64>() {
                        Ok(value) => push(Tok::Int(value), line, &mut tokens),
                        Err(_) => bail!("line {line}: invalid number {text:?}"),
                    }
                }
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let mut ident = String::new();
                while let Some(&a) = chars.peek() {
                    if a.is_ascii_alphanumeric() || a == '_' {
                        ident.push(a);
                        chars.next();
                    } else {
                        break;
                    }
                }
                push(Tok::Ident(ident), line, &mut tokens);
            }
            _ => {
                chars.next();
                let tok = match c {
                    '.' => Tok::Dot,
                    ',' => Tok::Comma,
                    '$' => Tok::Dollar,
                    ':' => Tok::Colon,
                    '(' => {
                        depth += 1;
                        Tok::LParen
                    }
                    ')' => {
                        depth = depth.saturating_sub(1);
                        Tok::RParen
                    }
                    '{' => {
                        depth += 1;
                        Tok::LBrace
                    }
                    '}' => {
                        depth = depth.saturating_sub(1);
                        Tok::RBrace
                    }
                    '[' => {
                        depth += 1;
                        Tok::LBracket
                    }
                    ']' => {
                        depth = depth.saturating_sub(1);
                        Tok::RBracket
                    }
                    '+' => Tok::Plus,
                    '-' => match chars.peek() {
                        Some('>') => {
                            chars.next();
                            Tok::Arrow
                        }
                        _ => Tok::Minus,
                    },
                    '*' => Tok::Star,
                    '/' => Tok::Slash,
                    '%' => Tok::Percent,
                    '=' => match chars.peek() {
                        Some('=') => {
                            chars.next();
                            Tok::Eq
                        }
                        _ => Tok::Assign,
                    },
                    '!' => match chars.peek() {
                        Some('=') => {
                            chars.next();
                            Tok::Ne
                        }
                        _ => Tok::Not,
                    },
                    '<' => match chars.peek() {
                        Some('=') => {
                            chars.next();
                            Tok::Le
                        }
                        _ => Tok::Lt,
                    },
                    '>' => match chars.peek() {
                        Some('=') => {
                            chars.next();
                            Tok::Ge
                        }
                        _ => Tok::Gt,
                    },
                    '&' => match chars.next() {
                        Some('&') => Tok::And,
                        _ => bail!("line {line}: expected && (single & is not an operator)"),
                    },
                    '|' => match chars.next() {
                        Some('|') => Tok::Or,
                        _ => bail!("line {line}: expected || (single | is not an operator)"),
                    },
                    other => bail!("line {line}: unexpected character {other:?}"),
                };
                push(tok, line, &mut tokens);
            }
        }
    }
    Ok(tokens)
}
