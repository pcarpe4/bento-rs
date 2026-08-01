//! Recursive-descent parser for the Bloblang subset: newline-separated
//! `root`/`meta`/`let` assignments over a precedence-climbing expression
//! grammar with method chains and if-expressions.

use anyhow::{bail, Result};

use super::lexer::{lex, Tok, Token};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Gt,
    Le,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum UnOp {
    Not,
    Neg,
}

#[derive(Debug, Clone)]
pub(crate) enum Fn {
    Meta,
    Env,
    Now,
    TimestampUnix,
    Deleted,
}

#[derive(Debug, Clone)]
pub(crate) enum Expr {
    Lit(serde_json::Value),
    This,
    Root,
    Var(String),
    Field(Box<Expr>, String),
    Call(Fn, Vec<Expr>),
    Method(Box<Expr>, String, Vec<Expr>),
    Unary(UnOp, Box<Expr>),
    Binary(BinOp, Box<Expr>, Box<Expr>),
    If {
        branches: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
    Array(Vec<Expr>),
    Object(Vec<(String, Expr)>),
    /// `x -> expr` — only valid as a method argument (map_each, filter, ...).
    Lambda {
        param: String,
        body: Box<Expr>,
    },
}

#[derive(Debug, Clone)]
pub(crate) enum Target {
    /// `root` / `root.path.to.field`
    Root(Vec<String>),
    /// `meta key`
    Meta(String),
    /// `let name`
    Let(String),
}

#[derive(Debug, Clone)]
pub(crate) struct Stmt {
    pub target: Target,
    pub expr: Expr,
    pub line: usize,
}

pub(crate) fn parse(src: &str) -> Result<Vec<Stmt>> {
    let tokens = lex(src)?;
    let mut parser = Parser {
        tokens,
        pos: 0,
        lambda_params: Vec::new(),
    };
    parser.statements()
}

/// Parses a single standalone expression (e.g. a switch-output check).
pub(crate) fn parse_expression(src: &str) -> Result<Expr> {
    let tokens = lex(src)?;
    let mut parser = Parser {
        tokens,
        pos: 0,
        lambda_params: Vec::new(),
    };
    parser.skip_newlines();
    let expr = parser.expression()?;
    parser.skip_newlines();
    if let Some(extra) = parser.peek() {
        bail!(
            "line {}: unexpected {extra:?} after the expression",
            parser.line()
        );
    }
    Ok(expr)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    /// Lambda parameters currently in scope, so a bare `t` inside
    /// `map_each(t -> ...)` resolves to the parameter rather than `this.t`.
    lambda_params: Vec<String>,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.tokens.get(self.pos).map(|t| &t.tok)
    }

    fn line(&self) -> usize {
        self.tokens
            .get(self.pos.min(self.tokens.len().saturating_sub(1)))
            .map(|t| t.line)
            .unwrap_or(0)
    }

    fn next(&mut self) -> Option<Tok> {
        let tok = self.tokens.get(self.pos).map(|t| t.tok.clone());
        self.pos += 1;
        tok
    }

    fn eat(&mut self, expected: &Tok) -> bool {
        if self.peek() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: &Tok, what: &str) -> Result<()> {
        if self.eat(expected) {
            Ok(())
        } else {
            bail!(
                "line {}: expected {what}, found {:?}",
                self.line(),
                self.peek()
            )
        }
    }

    fn skip_newlines(&mut self) {
        while self.eat(&Tok::Newline) {}
    }

    fn statements(&mut self) -> Result<Vec<Stmt>> {
        let mut stmts = Vec::new();
        loop {
            self.skip_newlines();
            if self.peek().is_none() {
                return Ok(stmts);
            }
            stmts.push(self.statement()?);
            if self.peek().is_some() {
                self.expect(&Tok::Newline, "end of statement")?;
            }
        }
    }

    fn statement(&mut self) -> Result<Stmt> {
        let line = self.line();
        let target = match self.next() {
            Some(Tok::Ident(word)) if word == "root" => {
                let mut path = Vec::new();
                while self.eat(&Tok::Dot) {
                    path.push(self.path_segment()?);
                }
                Target::Root(path)
            }
            Some(Tok::Ident(word)) if word == "meta" => {
                let key = self.path_segment()?;
                Target::Meta(key)
            }
            Some(Tok::Ident(word)) if word == "let" => match self.next() {
                Some(Tok::Ident(name)) => Target::Let(name),
                other => bail!("line {line}: expected variable name after let, found {other:?}"),
            },
            other => {
                bail!("line {line}: statements must start with root, meta or let, found {other:?}")
            }
        };
        self.expect(&Tok::Assign, "=")?;
        let expr = self.expression()?;
        Ok(Stmt { target, expr, line })
    }

    /// A path segment: an identifier or a quoted string (`root."a b" = 1`).
    fn path_segment(&mut self) -> Result<String> {
        match self.next() {
            Some(Tok::Ident(seg)) => Ok(seg),
            Some(Tok::Str(seg)) => Ok(seg),
            other => bail!(
                "line {}: expected a field name, found {other:?}",
                self.line()
            ),
        }
    }

    fn expression(&mut self) -> Result<Expr> {
        if matches!(self.peek(), Some(Tok::Ident(word)) if word == "if") {
            return self.if_expression();
        }
        self.binary(0)
    }

    fn if_expression(&mut self) -> Result<Expr> {
        self.pos += 1; // "if"
        let mut branches = Vec::new();
        let mut otherwise = None;
        loop {
            let cond = self.binary(0)?;
            self.expect(&Tok::LBrace, "{ after if condition")?;
            let value = self.expression()?;
            self.expect(&Tok::RBrace, "} after if body")?;
            branches.push((cond, value));

            if matches!(self.peek(), Some(Tok::Ident(word)) if word == "else") {
                self.pos += 1;
                if matches!(self.peek(), Some(Tok::Ident(word)) if word == "if") {
                    self.pos += 1;
                    continue;
                }
                self.expect(&Tok::LBrace, "{ after else")?;
                otherwise = Some(Box::new(self.expression()?));
                self.expect(&Tok::RBrace, "} after else body")?;
            }
            return Ok(Expr::If {
                branches,
                otherwise,
            });
        }
    }

    /// Precedence climbing over binary operators.
    fn binary(&mut self, min_level: u8) -> Result<Expr> {
        let mut left = self.unary()?;
        loop {
            let (op, level) = match self.peek() {
                Some(Tok::Or) => (BinOp::Or, 1),
                Some(Tok::And) => (BinOp::And, 2),
                Some(Tok::Eq) => (BinOp::Eq, 3),
                Some(Tok::Ne) => (BinOp::Ne, 3),
                Some(Tok::Lt) => (BinOp::Lt, 4),
                Some(Tok::Gt) => (BinOp::Gt, 4),
                Some(Tok::Le) => (BinOp::Le, 4),
                Some(Tok::Ge) => (BinOp::Ge, 4),
                Some(Tok::Plus) => (BinOp::Add, 5),
                Some(Tok::Minus) => (BinOp::Sub, 5),
                Some(Tok::Star) => (BinOp::Mul, 6),
                Some(Tok::Slash) => (BinOp::Div, 6),
                Some(Tok::Percent) => (BinOp::Mod, 6),
                _ => return Ok(left),
            };
            if level < min_level {
                return Ok(left);
            }
            self.pos += 1;
            let right = self.binary(level + 1)?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
    }

    fn unary(&mut self) -> Result<Expr> {
        match self.peek() {
            Some(Tok::Not) => {
                self.pos += 1;
                Ok(Expr::Unary(UnOp::Not, Box::new(self.unary()?)))
            }
            Some(Tok::Minus) => {
                self.pos += 1;
                Ok(Expr::Unary(UnOp::Neg, Box::new(self.unary()?)))
            }
            _ => self.postfix(),
        }
    }

    /// A primary expression followed by any chain of `.field` accesses and
    /// `.method(args)` calls.
    fn postfix(&mut self) -> Result<Expr> {
        let mut expr = self.primary()?;
        while self.eat(&Tok::Dot) {
            let name = self.path_segment()?;
            if self.eat(&Tok::LParen) {
                let args = self.arguments()?;
                expr = Expr::Method(Box::new(expr), name, args);
            } else {
                expr = Expr::Field(Box::new(expr), name);
            }
        }
        Ok(expr)
    }

    fn arguments(&mut self) -> Result<Vec<Expr>> {
        let mut args = Vec::new();
        if self.eat(&Tok::RParen) {
            return Ok(args);
        }
        loop {
            args.push(self.argument()?);
            if self.eat(&Tok::RParen) {
                return Ok(args);
            }
            self.expect(&Tok::Comma, ", or ) in argument list")?;
        }
    }

    /// A method argument: a lambda (`x -> expr`) or a plain expression.
    fn argument(&mut self) -> Result<Expr> {
        if let (Some(Tok::Ident(param)), Some(Tok::Arrow)) =
            (self.peek(), self.tokens.get(self.pos + 1).map(|t| &t.tok))
        {
            let param = param.clone();
            self.pos += 2;
            self.lambda_params.push(param.clone());
            let body = self.expression();
            self.lambda_params.pop();
            return Ok(Expr::Lambda {
                param,
                body: Box::new(body?),
            });
        }
        self.expression()
    }

    fn primary(&mut self) -> Result<Expr> {
        let line = self.line();
        match self.next() {
            Some(Tok::Int(n)) => Ok(Expr::Lit(serde_json::json!(n))),
            Some(Tok::Float(n)) => Ok(Expr::Lit(serde_json::json!(n))),
            Some(Tok::Str(s)) => Ok(Expr::Lit(serde_json::Value::String(s))),
            Some(Tok::Dollar) => match self.next() {
                Some(Tok::Ident(name)) => Ok(Expr::Var(name)),
                other => bail!("line {line}: expected variable name after $, found {other:?}"),
            },
            Some(Tok::LParen) => {
                let expr = self.expression()?;
                self.expect(&Tok::RParen, ")")?;
                Ok(expr)
            }
            Some(Tok::LBracket) => {
                let mut items = Vec::new();
                if self.eat(&Tok::RBracket) {
                    return Ok(Expr::Array(items));
                }
                loop {
                    items.push(self.expression()?);
                    if self.eat(&Tok::RBracket) {
                        return Ok(Expr::Array(items));
                    }
                    self.expect(&Tok::Comma, ", or ] in array literal")?;
                }
            }
            Some(Tok::LBrace) => {
                let mut fields = Vec::new();
                if self.eat(&Tok::RBrace) {
                    return Ok(Expr::Object(fields));
                }
                loop {
                    let key = self.path_segment()?;
                    self.expect(&Tok::Colon, ": in object literal")?;
                    fields.push((key, self.expression()?));
                    if self.eat(&Tok::RBrace) {
                        return Ok(Expr::Object(fields));
                    }
                    self.expect(&Tok::Comma, ", or } in object literal")?;
                }
            }
            Some(Tok::Ident(word)) => match word.as_str() {
                "true" => Ok(Expr::Lit(serde_json::Value::Bool(true))),
                "false" => Ok(Expr::Lit(serde_json::Value::Bool(false))),
                "null" => Ok(Expr::Lit(serde_json::Value::Null)),
                "this" => Ok(Expr::This),
                "root" => Ok(Expr::Root),
                "meta" if self.eat(&Tok::LParen) => Ok(Expr::Call(Fn::Meta, self.arguments()?)),
                "env" if self.eat(&Tok::LParen) => Ok(Expr::Call(Fn::Env, self.arguments()?)),
                "now" if self.eat(&Tok::LParen) => Ok(Expr::Call(Fn::Now, self.arguments()?)),
                "timestamp_unix" if self.eat(&Tok::LParen) => {
                    Ok(Expr::Call(Fn::TimestampUnix, self.arguments()?))
                }
                "deleted" if self.eat(&Tok::LParen) => {
                    Ok(Expr::Call(Fn::Deleted, self.arguments()?))
                }
                _ if self.peek() == Some(&Tok::LParen) => {
                    bail!("line {line}: unknown function {word:?}")
                }
                // A lambda parameter in scope wins over a bare path.
                _ if self.lambda_params.contains(&word) => Ok(Expr::Var(word)),
                // A bare identifier is a path rooted at `this`.
                _ => Ok(Expr::Field(Box::new(Expr::This), word)),
            },
            other => bail!("line {line}: unexpected {other:?} in expression"),
        }
    }
}
