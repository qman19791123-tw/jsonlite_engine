//! 受限数学表达式求值：与 Python 版 `engine/expression.py` 对齐。
//!
//! 只允许算术、括号、字段名和 `abs/min/max/sum/round`，不执行属性访问、
//! 下标或任意函数调用。数值默认使用 [`rust_decimal::Decimal`]，避免金额先转
//! 成浮点；日期字段支持「日期 ± 天数」与「日期 - 日期」，与 Python 版一致。

use std::str::FromStr;

use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, NaiveDateTime, Timelike};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::errors::EngineError;
use crate::value::Value;

/// 求值错误统一归入 `EngineError::Validation`。
fn error(message: impl Into<String>) -> EngineError {
    EngineError::Validation(message.into())
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Number(String),
    Str(String),
    Name(String),
    Plus,
    Minus,
    Star,
    Slash,
    FloorDiv,
    Mod,
    Pow,
    LParen,
    RParen,
    Comma,
    End,
}

fn lex(source: &str) -> Result<Vec<Token>, EngineError> {
    let chars: Vec<char> = source.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0usize;
    while index < chars.len() {
        let ch = chars[index];
        if ch.is_whitespace() {
            index += 1;
            continue;
        }
        match ch {
            '+' => {
                tokens.push(Token::Plus);
                index += 1;
            }
            '-' => {
                tokens.push(Token::Minus);
                index += 1;
            }
            '*' => {
                if chars.get(index + 1) == Some(&'*') {
                    tokens.push(Token::Pow);
                    index += 2;
                } else {
                    tokens.push(Token::Star);
                    index += 1;
                }
            }
            '/' => {
                if chars.get(index + 1) == Some(&'/') {
                    tokens.push(Token::FloorDiv);
                    index += 2;
                } else {
                    tokens.push(Token::Slash);
                    index += 1;
                }
            }
            '%' => {
                tokens.push(Token::Mod);
                index += 1;
            }
            '(' => {
                tokens.push(Token::LParen);
                index += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                index += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                index += 1;
            }
            '\'' | '"' => {
                let quote = ch;
                index += 1;
                let mut text = String::new();
                let mut closed = false;
                while index < chars.len() {
                    let current = chars[index];
                    index += 1;
                    if current == quote {
                        closed = true;
                        break;
                    }
                    if current == '\\' {
                        if let Some(next) = chars.get(index) {
                            text.push(match next {
                                'n' => '\n',
                                't' => '\t',
                                other => *other,
                            });
                            index += 1;
                            continue;
                        }
                    }
                    text.push(current);
                }
                if !closed {
                    return Err(error("字符串字面量未闭合"));
                }
                tokens.push(Token::Str(text));
            }
            _ if ch.is_ascii_digit() || ch == '.' => {
                let start = index;
                index += 1;
                while index < chars.len() {
                    let current = chars[index];
                    if current.is_ascii_digit() || current == '.' {
                        index += 1;
                    } else if current == 'e' || current == 'E' {
                        index += 1;
                        if matches!(chars.get(index), Some('+') | Some('-')) {
                            index += 1;
                        }
                    } else {
                        break;
                    }
                }
                tokens.push(Token::Number(chars[start..index].iter().collect()));
            }
            _ if ch.is_alphabetic() || ch == '_' => {
                let start = index;
                index += 1;
                while index < chars.len() {
                    let current = chars[index];
                    if current.is_alphanumeric() || current == '_' {
                        index += 1;
                    } else {
                        break;
                    }
                }
                tokens.push(Token::Name(chars[start..index].iter().collect()));
            }
            other => return Err(error(format!("不支持的字符：{other}"))),
        }
    }
    tokens.push(Token::End);
    Ok(tokens)
}

struct Parser<'a> {
    tokens: Vec<Token>,
    position: usize,
    document: &'a Value,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> &Token {
        &self.tokens[self.position]
    }

    fn advance(&mut self) -> Token {
        let token = self.tokens[self.position].clone();
        if self.position + 1 < self.tokens.len() {
            self.position += 1;
        }
        token
    }

    fn expect(&mut self, expected: Token) -> Result<(), EngineError> {
        if self.peek() == &expected {
            self.advance();
            Ok(())
        } else {
            Err(error("表达式缺少右括号或逗号"))
        }
    }

    /// expr := term (('+'|'-') term)*
    fn parse_expr(&mut self) -> Result<Value, EngineError> {
        let mut left = self.parse_term()?;
        loop {
            match self.peek() {
                Token::Plus => {
                    self.advance();
                    let right = self.parse_term()?;
                    left = add(left, right)?;
                }
                Token::Minus => {
                    self.advance();
                    let right = self.parse_term()?;
                    left = subtract(left, right)?;
                }
                _ => return Ok(left),
            }
        }
    }

    /// term := unary (('*'|'/'|'//'|'%') unary)*
    fn parse_term(&mut self) -> Result<Value, EngineError> {
        let mut left = self.parse_unary()?;
        loop {
            let operator = self.peek().clone();
            match operator {
                Token::Star | Token::Slash | Token::FloorDiv | Token::Mod => {
                    self.advance();
                    let right = self.parse_unary()?;
                    left = match operator {
                        Token::Star => multiply(left, right)?,
                        Token::Slash => divide(left, right)?,
                        Token::FloorDiv => floor_divide(left, right)?,
                        _ => modulo(left, right)?,
                    };
                }
                _ => return Ok(left),
            }
        }
    }

    /// unary := ('+'|'-') unary | power
    fn parse_unary(&mut self) -> Result<Value, EngineError> {
        match self.peek() {
            Token::Plus => {
                self.advance();
                let value = self.parse_unary()?;
                Ok(Value::Decimal(number(&value)?.to_string()))
            }
            Token::Minus => {
                self.advance();
                let value = self.parse_unary()?;
                Ok(Value::Decimal((-number(&value)?).to_string()))
            }
            _ => self.parse_power(),
        }
    }

    /// power := primary ('**' unary)?
    fn parse_power(&mut self) -> Result<Value, EngineError> {
        let base = self.parse_primary()?;
        if self.peek() == &Token::Pow {
            self.advance();
            let exponent = self.parse_unary()?;
            return power(base, exponent);
        }
        Ok(base)
    }

    fn parse_primary(&mut self) -> Result<Value, EngineError> {
        match self.advance() {
            Token::Number(text) => Decimal::from_str(&text)
                .map(|value| Value::Decimal(value.to_string()))
                .map_err(|_| error(format!("不是有效数字：{text}"))),
            Token::Str(text) => Ok(Value::Str(text)),
            Token::LParen => {
                let value = self.parse_expr()?;
                self.expect(Token::RParen)?;
                Ok(value)
            }
            Token::Name(name) => {
                if self.peek() == &Token::LParen {
                    self.advance();
                    let mut args: Vec<Value> = Vec::new();
                    if self.peek() != &Token::RParen {
                        loop {
                            args.push(self.parse_expr()?);
                            if self.peek() == &Token::Comma {
                                self.advance();
                                continue;
                            }
                            break;
                        }
                    }
                    self.expect(Token::RParen)?;
                    call_function(&name, args)
                } else {
                    self.document
                        .get(&name)
                        .cloned()
                        .ok_or_else(|| error(format!("字段不存在：{name}")))
                }
            }
            other => Err(error(format!("不支持的表达式片段：{other:?}"))),
        }
    }
}

/// 求值入口。
pub fn evaluate(expression: &str, document: &Value) -> Result<Value, EngineError> {
    let source = expression.trim();
    if source.is_empty() {
        return Err(error("表达式不能为空"));
    }
    let tokens = lex(source)?;
    let mut parser = Parser {
        tokens,
        position: 0,
        document,
    };
    let value = parser.parse_expr()?;
    if parser.peek() != &Token::End {
        return Err(error("表达式存在多余内容"));
    }
    Ok(value)
}

fn number(value: &Value) -> Result<Decimal, EngineError> {
    match value {
        Value::Bool(_) => Err(error("布尔值不能参与数学运算")),
        Value::Int(item) => Decimal::from_str(&item.to_string())
            .map_err(|_| error(format!("不是有效数字：{item}"))),
        Value::Float(item) => Decimal::from_str(&format!("{item}"))
            .map_err(|_| error(format!("不是有效数字：{item}"))),
        Value::Decimal(item) => {
            Decimal::from_str(item).map_err(|_| error(format!("不是有效数字：{item}")))
        }
        Value::Str(item) => {
            Decimal::from_str(item).map_err(|_| error(format!("不是有效数字：{item}")))
        }
        other => Err(error(format!("不是有效数字：{other}"))),
    }
}

/// 日期字段（Date / DateTime）的解析结果。
enum DateValue {
    Date(NaiveDate),
    DateTime(NaiveDateTime),
}

fn as_date(value: &Value) -> Option<DateValue> {
    match value {
        Value::Date(text) | Value::Decimal(text) | Value::Str(text) => {
            if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
                return Some(DateValue::Date(date));
            }
            parse_datetime(text).map(DateValue::DateTime)
        }
        Value::DateTime(text) | Value::Uuid(text) => parse_datetime(text).map(DateValue::DateTime),
        _ => None,
    }
}

fn parse_datetime(text: &str) -> Option<NaiveDateTime> {
    if let Ok(value) = DateTime::parse_from_rfc3339(text) {
        return Some(value.naive_local());
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(value) = NaiveDateTime::parse_from_str(text, format) {
            return Some(value);
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return Some(date.and_hms_opt(0, 0, 0)?);
    }
    None
}

fn date_to_value_date(date: NaiveDate) -> Value {
    Value::Date(date.format("%Y-%m-%d").to_string())
}

fn date_to_value_datetime(value: NaiveDateTime) -> Value {
    let text = if value.nanosecond() == 0 {
        value.format("%Y-%m-%dT%H:%M:%S").to_string()
    } else {
        value.format("%Y-%m-%dT%H:%M:%S%.f").to_string()
    };
    Value::DateTime(text)
}

fn add(left: Value, right: Value) -> Result<Value, EngineError> {
    if let (Some(left_date), None) = (as_date(&left), as_date(&right)) {
        let days = number(&right)?;
        return shift_date(left_date, days);
    }
    if let (None, Some(right_date)) = (as_date(&left), as_date(&right)) {
        let days = number(&left)?;
        return shift_date(right_date, days);
    }
    if as_date(&left).is_some() || as_date(&right).is_some() {
        return Err(error("日期不能直接相加"));
    }
    Ok(Value::Decimal((number(&left)? + number(&right)?).to_string()))
}

fn subtract(left: Value, right: Value) -> Result<Value, EngineError> {
    match (as_date(&left), as_date(&right)) {
        (Some(left_date), Some(right_date)) => {
            return Ok(Value::Decimal(date_difference(left_date, right_date).to_string()));
        }
        (Some(left_date), None) => {
            let days = number(&right)?;
            return shift_date(left_date, -days);
        }
        (None, Some(_)) => return Err(error("日期不能作为减数参与标量减法")),
        (None, None) => {}
    }
    Ok(Value::Decimal((number(&left)? - number(&right)?).to_string()))
}

fn multiply(left: Value, right: Value) -> Result<Value, EngineError> {
    Ok(Value::Decimal(
        (number(&left)? * number(&right)?).to_string(),
    ))
}

fn divide(left: Value, right: Value) -> Result<Value, EngineError> {
    let divisor = number(&right)?;
    if divisor.is_zero() {
        return Err(error("除数不能为 0"));
    }
    Ok(Value::Decimal((number(&left)? / divisor).to_string()))
}

fn floor_divide(left: Value, right: Value) -> Result<Value, EngineError> {
    let divisor = number(&right)?;
    if divisor.is_zero() {
        return Err(error("除数不能为 0"));
    }
    let quotient = number(&left)? / divisor;
    Ok(Value::Decimal(quotient.floor().to_string()))
}

fn modulo(left: Value, right: Value) -> Result<Value, EngineError> {
    let divisor = number(&right)?;
    if divisor.is_zero() {
        return Err(error("除数不能为 0"));
    }
    let value = number(&left)?;
    // 与 Python 一致：余数符号跟随被除数
    let remainder = value - (value / divisor).trunc() * divisor;
    Ok(Value::Decimal(remainder.to_string()))
}

fn power(base: Value, exponent: Value) -> Result<Value, EngineError> {
    let base_value = number(&base)?;
    let exponent_value = number(&exponent)?;
    if exponent_value.fract().is_zero() {
        if let Some(integer) = exponent_value.trunc().to_i64() {
            if let Some(result) = decimal_pow(base_value, integer) {
                return Ok(Value::Decimal(result.to_string()));
            }
        }
    }
    let result = base_value
        .to_string()
        .parse::<f64>()
        .ok()
        .zip(exponent_value.to_string().parse::<f64>().ok())
        .map(|(base, exponent)| base.powf(exponent))
        .ok_or_else(|| error("幂运算失败"))?;
    Ok(Value::Float(result))
}

/// 整数幂：快速幂实现，避免依赖 rust_decimal 的 `maths` 特性。
fn decimal_pow(base: Decimal, exponent: i64) -> Option<Decimal> {
    let negative = exponent < 0;
    let mut count = exponent.unsigned_abs();
    if count > 64 {
        return None;
    }
    let mut result = Decimal::ONE;
    let mut factor = base;
    while count > 0 {
        if count & 1 == 1 {
            result *= factor;
        }
        count >>= 1;
        if count > 0 {
            factor *= factor;
        }
    }
    if negative {
        if result.is_zero() {
            return None;
        }
        Some(Decimal::ONE / result)
    } else {
        Some(result)
    }
}

fn shift_date(value: DateValue, days: Decimal) -> Result<Value, EngineError> {    match value {
        DateValue::Date(date) => {
            let whole_days = days.trunc().to_string().parse::<i64>().unwrap_or(0);
            Ok(date_to_value_date(
                date + ChronoDuration::days(whole_days),
            ))
        }
        DateValue::DateTime(value) => {
            let seconds = (days * Decimal::from(86400))
                .trunc()
                .to_string()
                .parse::<i64>()
                .unwrap_or(0);
            Ok(date_to_value_datetime(
                value + ChronoDuration::seconds(seconds),
            ))
        }
    }
}

fn date_difference(left: DateValue, right: DateValue) -> Decimal {
    match (left, right) {
        (DateValue::Date(a), DateValue::Date(b)) => Decimal::from((a - b).num_days()),
        (DateValue::DateTime(a), DateValue::DateTime(b)) => {
            let seconds = Decimal::from((a - b).num_seconds());
            seconds / Decimal::from(86400)
        }
        (DateValue::DateTime(a), DateValue::Date(b)) => {
            let seconds = Decimal::from((a - b.and_hms_opt(0, 0, 0).unwrap()).num_seconds());
            seconds / Decimal::from(86400)
        }
        (DateValue::Date(a), DateValue::DateTime(b)) => {
            let seconds = Decimal::from((a.and_hms_opt(0, 0, 0).unwrap() - b).num_seconds());
            seconds / Decimal::from(86400)
        }
    }
}

fn call_function(name: &str, args: Vec<Value>) -> Result<Value, EngineError> {
    match name {
        "abs" => {
            if args.len() != 1 {
                return Err(error("abs 只接受一个参数"));
            }
            Ok(Value::Decimal(number(&args[0])?.abs().to_string()))
        }
        "min" | "max" => {
            if args.is_empty() {
                return Err(error(format!("{name} 至少需要一个参数")));
            }
            let mut best = args[0].clone();
            for item in &args[1..] {
                let ordering = crate::store::compare_values(item, &best);
                let better = if name == "min" {
                    ordering.is_lt()
                } else {
                    ordering.is_gt()
                };
                if better {
                    best = item.clone();
                }
            }
            Ok(best)
        }
        "sum" => {
            let mut values: Vec<Value> = args;
            if values.len() == 1 {
                if let Some(items) = values[0].as_array() {
                    values = items.clone();
                }
            }
            let mut total = Decimal::ZERO;
            for item in &values {
                total += number(item)?;
            }
            Ok(Value::Decimal(total.to_string()))
        }
        "round" => {
            if args.is_empty() || args.len() > 2 {
                return Err(error("round 接受 1 或 2 个参数"));
            }
            let value = number(&args[0])?;
            let digits = if args.len() == 2 {
                number(&args[1])?
                    .trunc()
                    .to_string()
                    .parse::<u32>()
                    .unwrap_or(0)
            } else {
                0
            };
            let rounded = value.round_dp_with_strategy(
                digits,
                rust_decimal::RoundingStrategy::MidpointNearestEven,
            );
            Ok(Value::Decimal(rounded.to_string()))
        }
        other => Err(error(format!("只允许 abs/min/max/sum/round：{other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc() -> Value {
        Value::Object(vec![
            ("price".to_string(), Value::Decimal("19.90".to_string())),
            ("qty".to_string(), Value::Int(3)),
            ("name".to_string(), Value::Str("苹果".to_string())),
        ])
    }

    #[test]
    fn 四则运算使用_decimal() {
        let value = evaluate("price * qty + 0.10", &doc()).unwrap();
        assert_eq!(value, Value::Decimal("59.80".to_string()));
        let value = evaluate("(price + 10) / 2", &doc()).unwrap();
        assert_eq!(value, Value::Decimal("14.95".to_string()));
        let value = evaluate("qty ** 2", &doc()).unwrap();
        assert_eq!(value, Value::Decimal("9".to_string()));
        let value = evaluate("qty // 2", &doc()).unwrap();
        assert_eq!(value, Value::Decimal("1".to_string()));
        let value = evaluate("qty % 2", &doc()).unwrap();
        assert_eq!(value, Value::Decimal("1".to_string()));
    }

    #[test]
    fn 函数与错误处理() {
        assert_eq!(
            evaluate("round(price, 1)", &doc()).unwrap(),
            Value::Decimal("19.9".to_string())
        );
        assert_eq!(
            evaluate("min(qty, 2, 5)", &doc()).unwrap(),
            Value::Decimal("2".to_string())
        );
        assert_eq!(
            evaluate("sum(qty, 2)", &doc()).unwrap(),
            Value::Decimal("5".to_string())
        );
        assert!(evaluate("missing + 1", &doc()).is_err());
        assert!(evaluate("price / 0", &doc()).is_err());
        assert!(evaluate("qty(1)", &doc()).is_err());
    }
}
