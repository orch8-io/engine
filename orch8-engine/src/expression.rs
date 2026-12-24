use std::borrow::Cow;
use std::sync::Arc;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::LazyLock;

use orch8_types::context::ExecutionContext;
use tracing::warn;

// This file is also compiled into `orch8-wasm` (via `#[path]`) so the browser
// playground evaluates conditions with exactly the engine's semantics. moka's
// time-to-idle needs `Instant::now()`, which panics on wasm32-unknown-unknown,
// so the wasm build tokenizes without the cache.
#[cfg(not(target_arch = "wasm32"))]
static TOKEN_CACHE: LazyLock<moka::sync::Cache<String, Arc<[Token]>>> = LazyLock::new(|| {
    moka::sync::Cache::builder()
        .max_capacity(10_000)
        .time_to_idle(std::time::Duration::from_secs(600))
        .build()
});

#[cfg(not(target_arch = "wasm32"))]
fn tokenize_cached(input: &str) -> Arc<[Token]> {
    if let Some(cached) = TOKEN_CACHE.get(input) {
        return cached;
    }
    let tokens: Arc<[Token]> = tokenize(input).into();
    TOKEN_CACHE.insert(input.to_owned(), Arc::clone(&tokens));
    tokens
}

#[cfg(target_arch = "wasm32")]
fn tokenize_cached(input: &str) -> Arc<[Token]> {
    tokenize(input).into()
}

/// Expression evaluation error with position information.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExprError {
    pub message: String,
    pub position: usize,
    pub expr: String,
}

impl std::fmt::Display for ExprError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "expression error at position {}: {} in \"{}\"",
            self.position, self.message, self.expr
        )
    }
}

/// Environment for the three expression functions with external inputs.
pub(crate) trait ExpressionRuntime {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }

    fn random_u64(&self) -> u64 {
        rand::random()
    }

    fn uuid(&self) -> uuid::Uuid {
        uuid::Uuid::new_v4()
    }
}

struct SystemRuntime;
impl ExpressionRuntime for SystemRuntime {}

/// Evaluate an expression, returning a detailed error on parse failure.
pub fn try_evaluate(
    expr: &str,
    context: &ExecutionContext,
    outputs: &serde_json::Value,
) -> Result<serde_json::Value, ExprError> {
    try_evaluate_with(expr, context, outputs, &SystemRuntime)
}

fn try_evaluate_with(
    expr: &str,
    context: &ExecutionContext,
    outputs: &serde_json::Value,
    runtime: &dyn ExpressionRuntime,
) -> Result<serde_json::Value, ExprError> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    let tokens = tokenize_cached(trimmed);
    // Fail fast if the tokenizer flagged any errors.
    for (pos, tok) in tokens.iter().enumerate() {
        if let Token::Error(msg) = tok {
            return Err(ExprError {
                message: msg.clone(),
                position: pos,
                expr: expr.to_string(),
            });
        }
    }
    let mut parser = Parser::new(&tokens, context, outputs, runtime);
    let result = parser.parse_ternary();
    if let Some(message) = parser.error {
        return Err(ExprError {
            message,
            position: parser.pos,
            expr: expr.to_string(),
        });
    }
    if parser.pos < tokens.len() {
        return Err(ExprError {
            message: format!("unexpected token {:?}", tokens[parser.pos]),
            position: parser.pos,
            expr: expr.to_string(),
        });
    }
    Ok(result.into_owned())
}

/// Evaluate a simple expression against context and outputs.
///
/// Supported syntax:
/// - Path references: `context.data.x`, `outputs.step_1.result`, `steps.x.y`
/// - Literals: `"hello"`, `42`, `true`, `false`, `null`
/// - Comparisons: `==`, `!=`, `>`, `<`, `>=`, `<=`
/// - Membership: `x in [a, b, c]`
/// - Logical: `&&`, `||`
/// - Arithmetic: `+`, `-`, `*`, `/`
/// - Unary negation: `!expr`
/// - Ternary: `condition ? then : else`
/// - Functions: `abs(x)`, `len(arr)`, `json(obj)`
/// - Array literals: `[1, 2, 3]`
///
/// Returns the evaluated result as a JSON value.
pub fn evaluate(
    expr: &str,
    context: &ExecutionContext,
    outputs: &serde_json::Value,
) -> serde_json::Value {
    evaluate_with(expr, context, outputs, &SystemRuntime)
}

pub(crate) fn evaluate_with(
    expr: &str,
    context: &ExecutionContext,
    outputs: &serde_json::Value,
    runtime: &dyn ExpressionRuntime,
) -> serde_json::Value {
    match try_evaluate_with(strip_template_braces(expr), context, outputs, runtime) {
        Ok(value) => value,
        Err(error) => {
            warn!(%error, "invalid expression evaluated as null");
            serde_json::Value::Null
        }
    }
}

/// Strip `{{ }}` template wrappers if present so callers can pass either
/// `"context.data.x == 1"` or `"{{ context.data.x == 1 }}"`.
fn strip_template_braces(expr: &str) -> &str {
    let s = expr.trim();
    if let Some(inner) = s.strip_prefix("{{")
        && let Some(inner) = inner.strip_suffix("}}")
    {
        return inner.trim();
    }
    s
}

/// Identify paths used directly by operators that require numeric operands.
/// Shared tokenization excludes string literals and recognizes unary minus.
pub(crate) fn direct_numeric_operand_paths(expression: &str) -> Vec<String> {
    let tokens = tokenize_cached(strip_template_braces(expression));
    let is_numeric_operator =
        |token: &Token| matches!(token, Token::Minus | Token::Star | Token::Slash);
    tokens
        .iter()
        .enumerate()
        .filter_map(|(index, token)| {
            let Token::Path(path) = token else {
                return None;
            };
            let previous = index.checked_sub(1).and_then(|i| tokens.get(i));
            let next = tokens.get(index + 1);
            if next == Some(&Token::LParen) {
                return None;
            }
            let before_number = next == Some(&Token::Plus)
                && matches!(tokens.get(index + 2), Some(Token::Number(_)));
            let after_number = previous == Some(&Token::Plus)
                && matches!(
                    index.checked_sub(2).and_then(|i| tokens.get(i)),
                    Some(Token::Number(_))
                );
            (previous.is_some_and(is_numeric_operator)
                || next.is_some_and(is_numeric_operator)
                || before_number
                || after_number)
                .then(|| path.clone())
        })
        .collect()
}

/// Check if an expression evaluates to a truthy value.
pub fn is_truthy(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::Bool(b) => *b,
        serde_json::Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        serde_json::Value::String(s) => !s.is_empty(),
        serde_json::Value::Array(a) => !a.is_empty(),
        serde_json::Value::Object(_) => true,
    }
}

/// Evaluate a condition string (used by router and loop).
/// Supports the same expression syntax as `evaluate`.
pub fn evaluate_condition(
    condition: &str,
    context: &ExecutionContext,
    outputs: &serde_json::Value,
) -> bool {
    let result = evaluate(condition, context, outputs);
    is_truthy(&result)
}

/// Strict variant of [`evaluate_condition`]: surfaces tokenizer/parse errors
/// as `Err` instead of swallowing them to `null` → `false`. Used by the
/// step-execution `when` guard so a malformed guard fails loudly rather than
/// silently skipping the step (and everything downstream of it). Semantic
/// oddities the lenient path also tolerates (unknown function, missing path,
/// non-numeric arithmetic operand) still evaluate to `null`/falsy — only
/// genuine parse failures become `Err`.
pub fn evaluate_condition_strict(
    condition: &str,
    context: &ExecutionContext,
    outputs: &serde_json::Value,
) -> Result<bool, ExprError> {
    evaluate_condition_strict_with(condition, context, outputs, &SystemRuntime)
}

pub(crate) fn evaluate_condition_strict_with(
    condition: &str,
    context: &ExecutionContext,
    outputs: &serde_json::Value,
    runtime: &dyn ExpressionRuntime,
) -> Result<bool, ExprError> {
    let result = try_evaluate_with(strip_template_braces(condition), context, outputs, runtime)?;
    Ok(is_truthy(&result))
}

// === Tokenizer ===

#[derive(Debug, Clone, PartialEq)]
enum Token {
    String(String),
    Number(f64),
    Bool(bool),
    Null,
    Path(String),
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    And,
    Or,
    Not,
    Plus,
    Minus,
    Star,
    Slash,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    Question,
    Colon,
    In,
    Error(String),
}

fn tokenize(input: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        match chars[i] {
            ' ' | '\t' | '\n' | '\r' => i += 1,
            '"' | '\'' => i = tokenize_string(&chars, i, &mut tokens),
            '+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            '*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            '/' => {
                tokens.push(Token::Slash);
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
            '[' => {
                tokens.push(Token::LBracket);
                i += 1;
            }
            ']' => {
                tokens.push(Token::RBracket);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '?' => {
                tokens.push(Token::Question);
                i += 1;
            }
            ':' => {
                tokens.push(Token::Colon);
                i += 1;
            }
            '-' => {
                tokens.push(Token::Minus);
                i += 1;
            }
            _ => i = tokenize_complex(&chars, i, &mut tokens),
        }
    }
    tokens
}

fn tokenize_string(chars: &[char], start: usize, tokens: &mut Vec<Token>) -> usize {
    let quote = chars[start];
    let mut i = start + 1;
    let begin = i;
    while i < chars.len() && chars[i] != quote {
        i += 1;
    }
    let s: String = chars[begin..i].iter().collect();
    tokens.push(Token::String(s));
    if i < chars.len() { i + 1 } else { i }
}

fn tokenize_complex(chars: &[char], i: usize, tokens: &mut Vec<Token>) -> usize {
    let next = if i + 1 < chars.len() {
        Some(chars[i + 1])
    } else {
        None
    };
    match (chars[i], next) {
        ('=', Some('=')) => {
            tokens.push(Token::Eq);
            i + 2
        }
        ('!', Some('=')) => {
            tokens.push(Token::Ne);
            i + 2
        }
        ('>', Some('=')) => {
            tokens.push(Token::Ge);
            i + 2
        }
        ('<', Some('=')) => {
            tokens.push(Token::Le);
            i + 2
        }
        ('&', Some('&')) => {
            tokens.push(Token::And);
            i + 2
        }
        ('|', Some('|')) => {
            tokens.push(Token::Or);
            i + 2
        }
        ('>', _) => {
            tokens.push(Token::Gt);
            i + 1
        }
        ('<', _) => {
            tokens.push(Token::Lt);
            i + 1
        }
        ('!', _) => {
            tokens.push(Token::Not);
            i + 1
        }
        (c, _) if c.is_ascii_digit() => tokenize_number(chars, i, tokens),
        (c, _) if c.is_ascii_alphabetic() || c == '_' => tokenize_word(chars, i, tokens),
        (c, _) => {
            tokens.push(Token::Error(format!("unexpected character '{c}'")));
            i + 1
        }
    }
}

fn tokenize_number(chars: &[char], start: usize, tokens: &mut Vec<Token>) -> usize {
    let mut i = start;
    let mut has_dot = false;
    while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
        if chars[i] == '.' {
            if has_dot {
                break; // stop at second dot (e.g. "1.2.3" -> parse "1.2")
            }
            has_dot = true;
        }
        i += 1;
    }
    let num_str: String = chars[start..i].iter().collect();
    if let Ok(n) = num_str.parse::<f64>()
        && n.is_finite()
    {
        tokens.push(Token::Number(n));
    }
    i
}

fn tokenize_word(chars: &[char], start: usize, tokens: &mut Vec<Token>) -> usize {
    let mut i = start;
    while i < chars.len()
        && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.')
    {
        i += 1;
    }
    let word: String = chars[start..i].iter().collect();
    tokens.push(match word.as_str() {
        "true" => Token::Bool(true),
        "false" => Token::Bool(false),
        "null" => Token::Null,
        "in" => Token::In,
        _ => Token::Path(word),
    });
    i
}

// === Recursive Descent Parser ===

/// Depth budget for the recursive-descent parser. Each parenthesized
/// subexpression re-enters the full 8-function parse chain (`parse_ternary`
/// down to `parse_primary`), so the effective limit is ~8 levels of
/// parenthesized nesting.
const MAX_PARSE_DEPTH: u32 = 64;

/// Upper bound on the element count an array-scanning built-in (`unique`,
/// `sort`, `count`, `sum`, `avg`, `min`, `max`, `slice`, `values`) will
/// process. Expressions run synchronously on the async
/// runtime thread and operate on prior-step outputs, which an attacker-authored
/// workflow controls; an unbounded array — especially inside a loop condition —
/// otherwise pins a worker. Above this the function returns `null`.
const MAX_ARRAY_FN_ELEMENTS: usize = 100_000;

/// Byte bound on the string produced by the `json(...)` built-in, mirroring
/// `MAX_TEMPLATE_FILTER_RESULT_BYTES` in template.rs. Serializing an
/// attacker-sized value into an unbounded string would otherwise pin the
/// worker; above this the function returns `null`.
const MAX_JSON_FN_RESULT_BYTES: usize = 4 * 1024 * 1024;

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
    context: &'a ExecutionContext,
    outputs: &'a serde_json::Value,
    runtime: &'a dyn ExpressionRuntime,
    depth: u32,
    /// First parse error encountered (missing ternary `:`, depth overflow).
    /// The lenient [`evaluate`] path ignores it and keeps the `null` result;
    /// [`try_evaluate`] surfaces it as an `Err`.
    error: Option<String>,
}

impl<'a> Parser<'a> {
    const fn new(
        tokens: &'a [Token],
        context: &'a ExecutionContext,
        outputs: &'a serde_json::Value,
        runtime: &'a dyn ExpressionRuntime,
    ) -> Self {
        Self {
            tokens,
            pos: 0,
            context,
            outputs,
            runtime,
            depth: 0,
            error: None,
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn advance(&mut self) -> Option<&Token> {
        let tok = self.tokens.get(self.pos);
        self.pos += 1;
        tok
    }

    fn enter(&mut self) -> bool {
        if self.depth >= MAX_PARSE_DEPTH {
            // Record the overflow as a parse error instead of silently
            // yielding `null`. The depth is deliberately NOT incremented:
            // the caller returns early without a matching `leave()`, so
            // counting the failed frame would leak depth.
            if self.error.is_none() {
                self.error = Some(format!(
                    "expression exceeds maximum parse depth of {MAX_PARSE_DEPTH}"
                ));
            }
            return false;
        }
        self.depth += 1;
        true
    }

    const fn leave(&mut self) {
        self.depth -= 1;
    }

    // ternary: or (? or : or)? — when `?` is present the `: else` branch is
    // required; a missing colon is a parse error.
    //
    // The whole `parse_*` chain returns `Cow<Value>`: path resolution yields a
    // `Borrowed` view into context/outputs, so a value that is only inspected
    // (comparison, `len`/`count`, truthiness) is never cloned. Operators that
    // synthesize a new value (booleans, arithmetic, functions) return `Owned`.
    fn parse_ternary(&mut self) -> Cow<'a, serde_json::Value> {
        if !self.enter() {
            return Cow::Owned(serde_json::Value::Null);
        }
        let cond = self.parse_or();
        if self.peek() == Some(&Token::Question) {
            self.advance();
            let then_val = self.parse_or();
            if self.peek() != Some(&Token::Colon) {
                // `cond ? then` without `: else` is malformed; silently
                // defaulting the else branch hides authoring mistakes.
                if self.error.is_none() {
                    self.error =
                        Some("ternary expression is missing the ':' else branch".to_string());
                }
                self.leave();
                return Cow::Owned(serde_json::Value::Null);
            }
            self.advance();
            let else_val = self.parse_or();
            self.leave();
            return if is_truthy(&cond) { then_val } else { else_val };
        }
        self.leave();
        cond
    }

    // or: and (|| and)*
    fn parse_or(&mut self) -> Cow<'a, serde_json::Value> {
        if !self.enter() {
            return Cow::Owned(serde_json::Value::Null);
        }
        let mut left = self.parse_and();
        while self.peek() == Some(&Token::Or) {
            self.advance();
            let right = self.parse_and();
            left = Cow::Owned(serde_json::Value::Bool(
                is_truthy(&left) || is_truthy(&right),
            ));
        }
        self.leave();
        left
    }

    // and: comparison (&& comparison)*
    fn parse_and(&mut self) -> Cow<'a, serde_json::Value> {
        if !self.enter() {
            return Cow::Owned(serde_json::Value::Null);
        }
        let mut left = self.parse_comparison();
        while self.peek() == Some(&Token::And) {
            self.advance();
            let right = self.parse_comparison();
            left = Cow::Owned(serde_json::Value::Bool(
                is_truthy(&left) && is_truthy(&right),
            ));
        }
        self.leave();
        left
    }

    // comparison: additive (== | != | > | >= | < | <= additive | in array)?
    fn parse_comparison(&mut self) -> Cow<'a, serde_json::Value> {
        if !self.enter() {
            return Cow::Owned(serde_json::Value::Null);
        }
        let left = self.parse_additive();
        let result = match self.peek() {
            Some(Token::Eq) => {
                self.advance();
                let right = self.parse_additive();
                Cow::Owned(serde_json::Value::Bool(json_eq(&left, &right)))
            }
            Some(Token::Ne) => {
                self.advance();
                let right = self.parse_additive();
                Cow::Owned(serde_json::Value::Bool(!json_eq(&left, &right)))
            }
            Some(Token::Gt) => {
                self.advance();
                let right = self.parse_additive();
                Cow::Owned(serde_json::Value::Bool(
                    json_cmp(&left, &right).is_some_and(|o| o == std::cmp::Ordering::Greater),
                ))
            }
            Some(Token::Ge) => {
                self.advance();
                let right = self.parse_additive();
                Cow::Owned(serde_json::Value::Bool(
                    json_cmp(&left, &right).is_some_and(|o| o != std::cmp::Ordering::Less),
                ))
            }
            Some(Token::Lt) => {
                self.advance();
                let right = self.parse_additive();
                Cow::Owned(serde_json::Value::Bool(
                    json_cmp(&left, &right).is_some_and(|o| o == std::cmp::Ordering::Less),
                ))
            }
            Some(Token::Le) => {
                self.advance();
                let right = self.parse_additive();
                Cow::Owned(serde_json::Value::Bool(
                    json_cmp(&left, &right).is_some_and(|o| o != std::cmp::Ordering::Greater),
                ))
            }
            Some(Token::In) => {
                self.advance();
                let right = self.parse_primary();
                let found = match right.as_ref() {
                    serde_json::Value::Array(arr) => arr.iter().any(|v| json_eq(&left, v)),
                    _ => false,
                };
                Cow::Owned(serde_json::Value::Bool(found))
            }
            _ => left,
        };
        self.leave();
        result
    }

    // additive: multiplicative ((+ | -) multiplicative)*
    fn parse_additive(&mut self) -> Cow<'a, serde_json::Value> {
        if !self.enter() {
            return Cow::Owned(serde_json::Value::Null);
        }
        let mut left = self.parse_multiplicative();
        loop {
            match self.peek() {
                Some(Token::Plus) => {
                    self.advance();
                    let right = self.parse_multiplicative();
                    left = Cow::Owned(json_add(&left, &right));
                }
                Some(Token::Minus) => {
                    self.advance();
                    let right = self.parse_multiplicative();
                    left = Cow::Owned(json_sub(&left, &right));
                }
                _ => break,
            }
        }
        self.leave();
        left
    }

    // multiplicative: unary ((* | /) unary)*
    fn parse_multiplicative(&mut self) -> Cow<'a, serde_json::Value> {
        if !self.enter() {
            return Cow::Owned(serde_json::Value::Null);
        }
        let mut left = self.parse_unary();
        loop {
            match self.peek() {
                Some(Token::Star) => {
                    self.advance();
                    let right = self.parse_unary();
                    left = Cow::Owned(json_mul(&left, &right));
                }
                Some(Token::Slash) => {
                    self.advance();
                    let right = self.parse_unary();
                    left = Cow::Owned(json_div(&left, &right));
                }
                _ => break,
            }
        }
        self.leave();
        left
    }

    // unary: !unary | -unary | primary
    fn parse_unary(&mut self) -> Cow<'a, serde_json::Value> {
        if !self.enter() {
            return Cow::Owned(serde_json::Value::Null);
        }
        if self.peek() == Some(&Token::Not) {
            self.advance();
            let val = self.parse_unary();
            self.leave();
            return Cow::Owned(serde_json::Value::Bool(!is_truthy(&val)));
        }
        if self.peek() == Some(&Token::Minus) {
            self.advance();
            let val = self.parse_unary();
            self.leave();
            return if let Some(n) = to_f64(&val) {
                Cow::Owned(serde_json::json!(-n))
            } else {
                #[cfg(test)]
                record_unary_arithmetic_warning(
                    "expression arithmetic: non-numeric operand in negation",
                    val.as_ref(),
                );
                warn!(
                    value = %val.as_ref(),
                    "expression arithmetic: non-numeric operand in negation"
                );
                Cow::Owned(serde_json::Value::Null)
            };
        }
        let result = self.parse_primary();
        self.leave();
        result
    }

    // primary: literal | path | function(expr) | (expr) | [expr, ...]
    fn parse_primary(&mut self) -> Cow<'a, serde_json::Value> {
        match self.advance().cloned() {
            Some(Token::String(s)) => Cow::Owned(serde_json::Value::String(s)),
            Some(Token::Number(n)) => Cow::Owned(serde_json::json!(n)),
            Some(Token::Bool(b)) => Cow::Owned(serde_json::Value::Bool(b)),
            Some(Token::Null) => Cow::Owned(serde_json::Value::Null),
            Some(Token::Path(path)) => {
                if self.peek() == Some(&Token::LParen) {
                    self.advance(); // consume (
                    let mut args: Vec<Cow<'a, serde_json::Value>> = Vec::new();
                    if self.peek() != Some(&Token::RParen) {
                        args.push(self.parse_ternary());
                        while self.peek() == Some(&Token::Comma) {
                            self.advance();
                            if self.peek() == Some(&Token::RParen) {
                                break;
                            }
                            args.push(self.parse_ternary());
                        }
                    }
                    if self.peek() == Some(&Token::RParen) {
                        self.advance(); // consume )
                    }
                    // Pass arguments by reference so a large container argument
                    // (e.g. `len(outputs.big_array)`) is inspected, not cloned.
                    let arg_refs: Vec<&serde_json::Value> = args.iter().map(Cow::as_ref).collect();
                    return Cow::Owned(self.apply_function(&path, &arg_refs));
                }
                self.resolve_path(&path)
            }
            Some(Token::LParen) => {
                let val = self.parse_ternary();
                if self.peek() == Some(&Token::RParen) {
                    self.advance();
                }
                val
            }
            Some(Token::LBracket) => {
                // Array literal: [expr, expr, ...] — elements must be owned.
                let mut items = Vec::new();
                if self.peek() != Some(&Token::RBracket) {
                    items.push(self.parse_ternary().into_owned());
                    while self.peek() == Some(&Token::Comma) {
                        self.advance();
                        if self.peek() == Some(&Token::RBracket) {
                            break; // trailing comma
                        }
                        items.push(self.parse_ternary().into_owned());
                    }
                }
                if self.peek() == Some(&Token::RBracket) {
                    self.advance();
                }
                Cow::Owned(serde_json::Value::Array(items))
            }
            Some(Token::Error(msg)) => {
                warn!(error = %msg, "tokenizer error in expression");
                Cow::Owned(serde_json::Value::Null)
            }
            Some(token) => {
                if self.error.is_none() {
                    self.error = Some(format!("expected an expression operand, found {token:?}"));
                }
                Cow::Owned(serde_json::Value::Null)
            }
            None => {
                if self.error.is_none() {
                    self.error = Some("expected an expression operand, found end of input".into());
                }
                Cow::Owned(serde_json::Value::Null)
            }
        }
    }

    #[allow(
        clippy::too_many_lines,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    fn apply_function(&self, name: &str, args: &[&serde_json::Value]) -> serde_json::Value {
        let arg: &serde_json::Value = args.first().copied().unwrap_or(&serde_json::Value::Null);
        match name {
            "abs" => match to_f64(arg) {
                Some(n) => serde_json::json!(n.abs()),
                None => serde_json::Value::Null,
            },
            "len" => {
                let n = match arg {
                    serde_json::Value::Array(a) => a.len(),
                    serde_json::Value::Object(m) => m.len(),
                    // Characters, not UTF-8 bytes: `len("é")` is 1.
                    serde_json::Value::String(s) => s.chars().count(),
                    _ => 0,
                };
                serde_json::json!(n)
            }
            "json" => {
                let serialized = arg.to_string();
                if serialized.len() > MAX_JSON_FN_RESULT_BYTES {
                    serde_json::Value::Null
                } else {
                    serde_json::Value::String(serialized)
                }
            }
            // --- template-enhancements-v0.3.1 ---
            "now" => serde_json::json!(self.runtime.now().to_rfc3339()),
            "uuid" => serde_json::json!(self.runtime.uuid().to_string()),
            "random" => {
                let min = args.first().copied().and_then(to_f64).unwrap_or(0.0) as i64;
                let max = args.get(1).copied().and_then(to_f64).unwrap_or(100.0) as i64;
                if max <= min {
                    return serde_json::json!(min);
                }
                // i128 throughout: `i64::MAX - i64::MIN` overflows i64 (a debug
                // panic / release garbage when an attacker passes extreme bounds
                // via context data), and the final value — always in [min, max)
                // — is reconstructed without wrapping. `range > 0` since max > min,
                // so the modulus can never divide by zero.
                let range = (i128::from(max) - i128::from(min)) as u128;
                // `% range` is in [0, range) ⊆ [0, u64::MAX], so both casts are
                // lossless here despite the general lint.
                #[allow(clippy::cast_possible_wrap, clippy::cast_possible_truncation)]
                let n = {
                    let offset = (u128::from(self.runtime.random_u64()) % range) as i128;
                    (i128::from(min) + offset) as i64
                };
                serde_json::json!(n)
            }
            "format_date" => {
                let iso = arg.as_str().unwrap_or("");
                let fmt = args
                    .get(1)
                    .copied()
                    .and_then(|v| v.as_str())
                    .unwrap_or("%Y-%m-%d");
                chrono::DateTime::parse_from_rfc3339(iso).map_or(serde_json::Value::Null, |dt| {
                    // `DelayedFormat`'s `Display` returns `fmt::Error` for an
                    // invalid strftime spec (e.g. `%Q`), and `to_string()`
                    // panics on that. Author-controlled formats (reachable
                    // even from lint) must degrade to `null` instead.
                    use std::fmt::Write as _;
                    let mut out = String::new();
                    if write!(out, "{}", dt.format(fmt)).is_ok() {
                        serde_json::Value::String(out)
                    } else {
                        serde_json::Value::Null
                    }
                })
            }
            "day_of_week" => {
                let iso = arg.as_str().unwrap_or("");
                chrono::DateTime::parse_from_rfc3339(iso).map_or(serde_json::Value::Null, |dt| {
                    use chrono::Datelike;
                    serde_json::json!(dt.weekday().num_days_from_monday())
                })
            }
            "keys" => match arg {
                serde_json::Value::Object(m) => {
                    serde_json::json!(m.keys().collect::<Vec<_>>())
                }
                _ => serde_json::json!([]),
            },
            "values" => match arg {
                serde_json::Value::Object(m) if m.len() <= MAX_ARRAY_FN_ELEMENTS => {
                    serde_json::Value::Array(m.values().cloned().collect())
                }
                serde_json::Value::Object(_) => serde_json::Value::Null,
                _ => serde_json::json!([]),
            },
            "contains" => {
                let needle = args.get(1).copied().unwrap_or(&serde_json::Value::Null);
                let found = match arg {
                    serde_json::Value::Array(a) => a.iter().any(|v| json_eq(v, needle)),
                    serde_json::Value::String(s) => needle.as_str().is_some_and(|n| s.contains(n)),
                    _ => false,
                };
                serde_json::Value::Bool(found)
            }
            "starts_with" => {
                let prefix = args.get(1).copied().and_then(|v| v.as_str()).unwrap_or("");
                let s = arg.as_str().unwrap_or("");
                serde_json::Value::Bool(s.starts_with(prefix))
            }
            "ends_with" => {
                let suffix = args.get(1).copied().and_then(|v| v.as_str()).unwrap_or("");
                let s = arg.as_str().unwrap_or("");
                serde_json::Value::Bool(s.ends_with(suffix))
            }
            // --- engine-enhancements: array/math ---
            "sum" => match arg {
                serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => {
                    let s: f64 = a.iter().filter_map(to_f64).sum();
                    serde_json::json!(s)
                }
                _ => serde_json::Value::Null,
            },
            "avg" => match arg {
                serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => {
                    let nums: Vec<f64> = a.iter().filter_map(to_f64).collect();
                    if nums.is_empty() {
                        serde_json::Value::Null
                    } else {
                        let s: f64 = nums.iter().sum();
                        serde_json::json!(s / nums.len() as f64)
                    }
                }
                _ => serde_json::Value::Null,
            },
            "min" => match arg {
                serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => a
                    .iter()
                    .filter_map(to_f64)
                    .reduce(f64::min)
                    .map_or(serde_json::Value::Null, |v| serde_json::json!(v)),
                _ => serde_json::Value::Null,
            },
            "max" => match arg {
                serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => a
                    .iter()
                    .filter_map(to_f64)
                    .reduce(f64::max)
                    .map_or(serde_json::Value::Null, |v| serde_json::json!(v)),
                _ => serde_json::Value::Null,
            },
            "first" => match arg {
                serde_json::Value::Array(a) => {
                    a.first().cloned().unwrap_or(serde_json::Value::Null)
                }
                _ => serde_json::Value::Null,
            },
            "last" => match arg {
                serde_json::Value::Array(a) => a.last().cloned().unwrap_or(serde_json::Value::Null),
                _ => serde_json::Value::Null,
            },
            "slice" => {
                let start = args.get(1).copied().and_then(to_f64).unwrap_or(0.0) as usize;
                let end = args.get(2).copied().and_then(to_f64);
                match arg {
                    serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => {
                        let end_idx = end.map_or(a.len(), |e| (e as usize).min(a.len()));
                        // Clamp start to end_idx (not just a.len()): otherwise
                        // `slice(arr, 5, 2)` yields start_idx > end_idx and the
                        // `a[start..end]` range panics. start > end now yields an
                        // empty slice.
                        let start_idx = start.min(end_idx);
                        serde_json::Value::Array(a[start_idx..end_idx].to_vec())
                    }
                    _ => serde_json::Value::Null,
                }
            }
            "sort" => {
                let order = args
                    .get(1)
                    .copied()
                    .and_then(|v| v.as_str())
                    .unwrap_or("asc");
                match arg {
                    serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => {
                        let mut sorted = a.clone();
                        sorted.sort_by(|a, b| {
                            // Total order is mandatory: Rust's sort panics on
                            // a comparator that violates transitivity, and
                            // `json_cmp` alone returns `None` for mixed types
                            // (1 < 2, 2 == "x", 1 == "x" would be such a
                            // violation) — a workflow expression must never be
                            // able to panic the engine.
                            let cmp = json_cmp_total(a, b);
                            if order == "desc" { cmp.reverse() } else { cmp }
                        });
                        serde_json::Value::Array(sorted)
                    }
                    _ => serde_json::Value::Null,
                }
            }
            "unique" => match arg {
                serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => {
                    // O(n) dedup keyed on canonical serialization (serde_json
                    // Maps are sorted, so the string is stable per logical
                    // value). The previous Vec + linear scan was O(n²) and a
                    // DoS on attacker-sized arrays.
                    let mut seen_keys = std::collections::HashSet::new();
                    let mut out = Vec::new();
                    for v in a {
                        let key = serde_json::to_string(v).unwrap_or_default();
                        if seen_keys.insert(key) {
                            out.push(v.clone());
                        }
                    }
                    serde_json::Value::Array(out)
                }
                _ => serde_json::Value::Null,
            },
            "count" => {
                let needle = args.get(1).copied().unwrap_or(&serde_json::Value::Null);
                match arg {
                    serde_json::Value::Array(a) if a.len() <= MAX_ARRAY_FN_ELEMENTS => {
                        let n = a.iter().filter(|v| json_eq(v, needle)).count();
                        serde_json::json!(n)
                    }
                    serde_json::Value::Array(_) => serde_json::Value::Null,
                    _ => serde_json::json!(0),
                }
            }
            "change_pct" => {
                let old = to_f64(arg);
                let new = args.get(1).copied().and_then(to_f64);
                match (old, new) {
                    (Some(o), Some(n)) if o != 0.0 => serde_json::json!((n - o) / o * 100.0),
                    _ => serde_json::Value::Null,
                }
            }
            "clamp" => {
                let val = to_f64(arg);
                let min = args.get(1).copied().and_then(to_f64);
                let max = args.get(2).copied().and_then(to_f64);
                match (val, min, max) {
                    (Some(v), Some(lo), Some(hi)) => serde_json::json!(v.clamp(lo, hi)),
                    _ => arg.clone(),
                }
            }
            _ => serde_json::Value::Null,
        }
    }

    fn resolve_path(&self, path: &str) -> Cow<'a, serde_json::Value> {
        // Copy the `'a` borrows out of `&self` so the returned `Cow` borrows
        // from context/outputs (lifetime `'a`), not from the `&self` borrow.
        let context = self.context;
        let outputs = self.outputs;
        let parts: Vec<&str> = path.split('.').collect();
        match parts.first().copied() {
            Some("context") => {
                let section = parts.get(1).copied().unwrap_or("");
                let source = match section {
                    "data" => &context.data,
                    "config" => &context.config,
                    _ => return Cow::Owned(serde_json::Value::Null),
                };
                navigate_json(source, &parts[2..])
            }
            Some("outputs" | "steps") => navigate_json(outputs, &parts[1..]),
            Some("input") => {
                let mut full = vec!["input"];
                full.extend_from_slice(&parts[1..]);
                navigate_json(&context.data, &full)
            }
            Some("instance_id") => {
                let id = context.runtime.instance_id.as_deref().unwrap_or("");
                Cow::Owned(serde_json::Value::String(id.to_string()))
            }
            Some("config") => navigate_json(&context.config, &parts[1..]),
            Some("data") => navigate_json(&context.data, &parts[1..]),
            Some("runtime") => {
                // Fast-path the common scalar fields straight from the typed
                // struct. The fallback serializes the *entire* RuntimeContext to
                // JSON on every access (~2.5x the cost of a normal path), which
                // is wasteful for `runtime.attempt` / `runtime.dry_run` etc. in a
                // per-iteration loop condition. Only single-segment scalar
                // accesses are fast-pathed; anything else (dates, resource_key,
                // nested/unknown paths) falls back so semantics are identical.
                let rt = &context.runtime;
                let owned = match parts.get(1).copied() {
                    Some("attempt") if parts.len() == 2 => serde_json::Value::from(rt.attempt),
                    Some("total_steps_executed") if parts.len() == 2 => {
                        serde_json::Value::from(rt.total_steps_executed)
                    }
                    Some("dry_run") if parts.len() == 2 => serde_json::Value::from(rt.dry_run),
                    Some("dry_run_auto_approve") if parts.len() == 2 => {
                        serde_json::Value::from(rt.dry_run_auto_approve)
                    }
                    Some("instance_id") if parts.len() == 2 => rt
                        .instance_id
                        .as_deref()
                        .map_or(serde_json::Value::Null, serde_json::Value::from),
                    _ => {
                        // Serialized RuntimeContext is a temporary, so the
                        // navigated value must be owned.
                        let rt_json = serde_json::to_value(rt).unwrap_or(serde_json::Value::Null);
                        navigate_json(&rt_json, &parts[1..]).into_owned()
                    }
                };
                Cow::Owned(owned)
            }
            _ => {
                // Bare path — resolve from context.data for backwards compatibility.
                navigate_json(&context.data, &parts)
            }
        }
    }
}

/// Walk a JSON value by path segments, returning a *borrow* of the terminal
/// node. Returning `Cow::Borrowed` (rather than an owned clone) keeps the hot
/// path allocation-free: a value that is only inspected downstream
/// (`len`/`count`, comparison, truthiness) is never cloned. A dead-end yields
/// `Cow::Owned(Null)`.
fn navigate_json<'v>(value: &'v serde_json::Value, path: &[&str]) -> Cow<'v, serde_json::Value> {
    let mut current = value;
    for &segment in path {
        match current {
            serde_json::Value::Object(map) => match map.get(segment) {
                Some(v) => current = v,
                None => return Cow::Owned(serde_json::Value::Null),
            },
            serde_json::Value::Array(arr) => match segment.parse::<usize>() {
                Ok(idx) => match arr.get(idx) {
                    Some(v) => current = v,
                    None => return Cow::Owned(serde_json::Value::Null),
                },
                Err(_) => return Cow::Owned(serde_json::Value::Null),
            },
            _ => return Cow::Owned(serde_json::Value::Null),
        }
    }
    Cow::Borrowed(current)
}

// === JSON value operations ===

fn json_eq(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    match (a, b) {
        (serde_json::Value::Number(a), serde_json::Value::Number(b)) => {
            number_cmp(a, b) == Some(std::cmp::Ordering::Equal)
        }
        _ => a == b,
    }
}

/// Compare two JSON numbers exactly when both are integers (ids above 2^53
/// are not representable as `f64`, T1-GAP-271), otherwise as `f64`.
fn number_cmp(a: &serde_json::Number, b: &serde_json::Number) -> Option<std::cmp::Ordering> {
    let as_int = |n: &serde_json::Number| {
        n.as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from))
    };
    match (as_int(a), as_int(b)) {
        (Some(a), Some(b)) => Some(a.cmp(&b)),
        _ => a.as_f64()?.partial_cmp(&b.as_f64()?),
    }
}

fn json_cmp(a: &serde_json::Value, b: &serde_json::Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (serde_json::Value::Number(a), serde_json::Value::Number(b)) => number_cmp(a, b),
        (serde_json::Value::String(a), serde_json::Value::String(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

/// Total-order variant of [`json_cmp`] used by `sort`: compare type ranks
/// first (null < bool < number < string < array < object), then values within
/// a rank. Same-rank types [`json_cmp`] can't order (bools, arrays, objects)
/// all compare `Equal`, which stays transitive — the sort comparator never
/// violates a total order, so mixed-type arrays sort deterministically
/// instead of panicking the runtime thread.
fn json_cmp_total(a: &serde_json::Value, b: &serde_json::Value) -> std::cmp::Ordering {
    fn rank(v: &serde_json::Value) -> u8 {
        match v {
            serde_json::Value::Null => 0,
            serde_json::Value::Bool(_) => 1,
            serde_json::Value::Number(_) => 2,
            serde_json::Value::String(_) => 3,
            serde_json::Value::Array(_) => 4,
            serde_json::Value::Object(_) => 5,
        }
    }
    rank(a)
        .cmp(&rank(b))
        .then_with(|| json_cmp(a, b).unwrap_or(std::cmp::Ordering::Equal))
}

fn to_f64(v: &serde_json::Value) -> Option<f64> {
    let f = match v {
        serde_json::Value::Number(n) => n.as_f64()?,
        serde_json::Value::String(s) => s.parse().ok()?,
        serde_json::Value::Bool(b) => {
            if *b {
                1.0
            } else {
                0.0
            }
        }
        _ => return None,
    };
    if f.is_finite() { Some(f) } else { None }
}

#[cfg(test)]
mod test_warning_capture {
    use std::cell::RefCell;
    use std::collections::HashMap;

    #[derive(Debug, Clone)]
    pub(super) struct CapturedWarning {
        pub(super) message: String,
        pub(super) fields: HashMap<String, String>,
    }

    thread_local! {
        static WARNINGS: RefCell<Option<Vec<CapturedWarning>>> = const { RefCell::new(None) };
    }

    pub(super) fn capture<F: FnOnce()>(f: F) -> Vec<CapturedWarning> {
        WARNINGS.with(|warnings| {
            *warnings.borrow_mut() = Some(Vec::new());
        });
        f();
        WARNINGS.with(|warnings| warnings.borrow_mut().take().unwrap_or_default())
    }

    pub(super) fn record(message: &'static str, fields: &[(&'static str, String)]) {
        WARNINGS.with(|warnings| {
            let mut borrowed = warnings.borrow_mut();
            let Some(warnings) = borrowed.as_mut() else {
                return;
            };
            warnings.push(CapturedWarning {
                message: message.to_string(),
                fields: fields
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), value.clone()))
                    .collect(),
            });
        });
    }
}

#[cfg(test)]
fn record_arithmetic_warning(
    message: &'static str,
    left: &serde_json::Value,
    right: &serde_json::Value,
) {
    test_warning_capture::record(
        message,
        &[("left", left.to_string()), ("right", right.to_string())],
    );
}

#[cfg(test)]
fn record_unary_arithmetic_warning(message: &'static str, value: &serde_json::Value) {
    test_warning_capture::record(message, &[("value", value.to_string())]);
}

/// Shared core of the numeric binary operators: coerce both operands with
/// `to_f64`, apply `op`, and on a non-numeric operand record/warn with
/// `message` and yield `null`.
fn json_arith(
    a: &serde_json::Value,
    b: &serde_json::Value,
    op: fn(f64, f64) -> f64,
    message: &'static str,
) -> serde_json::Value {
    if let (Some(a), Some(b)) = (to_f64(a), to_f64(b)) {
        serde_json::json!(op(a, b))
    } else {
        #[cfg(test)]
        record_arithmetic_warning(message, a, b);
        warn!(
            left = %a,
            right = %b,
            "{}", message
        );
        serde_json::Value::Null
    }
}

fn json_add(a: &serde_json::Value, b: &serde_json::Value) -> serde_json::Value {
    // String concatenation when both sides are strings.
    if let (serde_json::Value::String(a), serde_json::Value::String(b)) = (a, b) {
        return serde_json::Value::String(format!("{a}{b}"));
    }
    json_arith(
        a,
        b,
        |a, b| a + b,
        "expression arithmetic: non-numeric operand in addition",
    )
}

fn json_sub(a: &serde_json::Value, b: &serde_json::Value) -> serde_json::Value {
    json_arith(
        a,
        b,
        |a, b| a - b,
        "expression arithmetic: non-numeric operand in subtraction",
    )
}

fn json_mul(a: &serde_json::Value, b: &serde_json::Value) -> serde_json::Value {
    json_arith(
        a,
        b,
        |a, b| a * b,
        "expression arithmetic: non-numeric operand in multiplication",
    )
}

fn json_div(a: &serde_json::Value, b: &serde_json::Value) -> serde_json::Value {
    match (to_f64(a), to_f64(b)) {
        (Some(a), Some(b)) if b != 0.0 => serde_json::json!(a / b),
        (Some(_), Some(_)) => {
            // Both operands numeric but the divisor is zero.
            #[cfg(test)]
            record_arithmetic_warning("expression arithmetic: division by zero", a, b);
            warn!(
                left = %a,
                right = %b,
                "expression arithmetic: division by zero"
            );
            serde_json::Value::Null
        }
        _ => json_arith(
            a,
            b,
            |a, b| a / b,
            "expression arithmetic: non-numeric operand in division",
        ),
    }
}

#[cfg(test)]
#[path = "expression_tests.rs"]
mod tests;
