//! Bounded YAML-1 scalar candidate; no schema validator, interpolation or evaluator.
pub const PROFILE: &str = "YAML1_STRICT_SCALARS_CANDIDATE_1";

#[derive(Debug, PartialEq, Eq)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int(String),
    Float(u64),
    Text(String),
}
#[derive(Debug)]
pub struct Budget {
    pub remaining: usize,
    pub bytes: usize,
    pub integer_digits: usize,
}
impl Budget {
    pub fn charge(&mut self, amount: usize) -> Result<(), &'static str> {
        self.remaining = self.remaining.checked_sub(amount).ok_or("RESOURCE_LIMIT")?;
        Ok(())
    }
    fn reserve(&mut self, amount: usize) -> Result<(), &'static str> {
        self.bytes = self.bytes.checked_sub(amount).ok_or("RESOURCE_LIMIT")?;
        Ok(())
    }
    fn text(&mut self, value: &str) -> Result<Scalar, &'static str> {
        self.reserve(value.len())?;
        Ok(Scalar::Text(value.to_owned()))
    }
}

fn exact_integer(raw: &str, budget: &mut Budget) -> Result<Scalar, &'static str> {
    let negative = raw.starts_with('-');
    let signed = raw.starts_with(['+', '-']);
    let body = raw.strip_prefix(['+', '-']).unwrap_or(raw);
    let (base, digits) = if let Some(digits) = body.strip_prefix("0x") {
        (16, digits)
    } else if let Some(digits) = body.strip_prefix("0o") {
        (8, digits)
    } else {
        (10, body)
    };
    if digits.is_empty() || (base != 10 && signed) {
        return Err("YAML_UNSUPPORTED_NUMERIC");
    }
    if base == 10 {
        if !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err("YAML_UNSUPPORTED_NUMERIC");
        }
        if digits.len() > 1 && digits.starts_with('0') {
            return Err("YAML_AMBIGUOUS_NUMERIC");
        }
        if digits.len() > budget.integer_digits {
            return Err("RESOURCE_LIMIT");
        }
        let sign = negative && digits != "0";
        let size = digits.len() + usize::from(sign);
        budget.reserve(size)?;
        budget.charge(size)?;
        let mut result = String::new();
        result
            .try_reserve_exact(size)
            .map_err(|_| "RESOURCE_LIMIT")?;
        if sign {
            result.push('-');
        }
        result.push_str(digits);
        return Ok(Scalar::Int(result));
    }
    let cap = budget.integer_digits.min(budget.bytes);
    if cap == 0 {
        return Err("RESOURCE_LIMIT");
    }
    let mut decimal = vec![0u8];
    for character in digits.chars() {
        let mut carry = character.to_digit(base).ok_or("YAML_UNSUPPORTED_NUMERIC")?;
        for digit in &mut decimal {
            budget.charge(1)?;
            let n = u32::from(*digit) * base + carry;
            *digit = (n % 10) as u8;
            carry = n / 10;
        }
        while carry != 0 {
            budget.charge(1)?;
            if decimal.len() >= cap {
                return Err("RESOURCE_LIMIT");
            }
            decimal.try_reserve(1).map_err(|_| "RESOURCE_LIMIT")?;
            decimal.push((carry % 10) as u8);
            carry /= 10;
        }
    }
    budget.reserve(decimal.len())?;
    budget.charge(decimal.len())?;
    let mut result = String::new();
    result
        .try_reserve_exact(decimal.len())
        .map_err(|_| "RESOURCE_LIMIT")?;
    for digit in decimal.iter().rev() {
        result.push(char::from(b'0' + digit));
    }
    Ok(Scalar::Int(result))
}

fn float_grammar(raw: &str) -> bool {
    let body = raw.strip_prefix(['+', '-']).unwrap_or(raw);
    let mut exponents = body.split(['e', 'E']);
    let mantissa = exponents.next().unwrap_or("");
    if let Some(exponent) = exponents.next() {
        let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        if exponent.is_empty()
            || !exponent.bytes().all(|b| b.is_ascii_digit())
            || exponents.next().is_some()
        {
            return false;
        }
    }
    let mut point = mantissa.split('.');
    let first = point.next().unwrap_or("");
    if let Some(second) = point.next() {
        if point.next().is_some() || (first.is_empty() && second.is_empty()) {
            return false;
        }
        first.bytes().all(|b| b.is_ascii_digit()) && second.bytes().all(|b| b.is_ascii_digit())
    } else {
        !first.is_empty() && first.bytes().all(|b| b.is_ascii_digit())
    }
}

pub fn normalize(style: &str, raw: &str, budget: &mut Budget) -> Result<Scalar, &'static str> {
    budget.charge(
        raw.len()
            .checked_mul(8)
            .and_then(|n| n.checked_add(1))
            .ok_or("RESOURCE_LIMIT")?,
    )?;
    if !["Plain", "SingleQuoted", "DoubleQuoted", "Literal", "Folded"].contains(&style) {
        return Err("YAML_UNSUPPORTED_STYLE");
    }
    if style != "Plain" {
        return budget.text(raw);
    }
    if ["", "~", "null", "Null", "NULL"].contains(&raw) {
        return Ok(Scalar::Null);
    }
    if ["true", "True", "TRUE"].contains(&raw) {
        budget.reserve(1)?;
        return Ok(Scalar::Bool(true));
    }
    if ["false", "False", "FALSE"].contains(&raw) {
        budget.reserve(1)?;
        return Ok(Scalar::Bool(false));
    }
    if ["yes", "no", "y", "n", "on", "off", "null", "true", "false"]
        .iter()
        .any(|text| raw.eq_ignore_ascii_case(text))
    {
        return Err("YAML_AMBIGUOUS_SCALAR");
    }
    if [".nan", ".inf", "+.inf", "-.inf"]
        .iter()
        .any(|text| raw.eq_ignore_ascii_case(text))
    {
        return Err("YAML_NONFINITE_SCALAR");
    }
    let b = raw.as_bytes();
    if b.len() >= 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
    {
        return Err("YAML_AMBIGUOUS_SCALAR");
    }
    let body = raw.strip_prefix(['+', '-']).unwrap_or(raw);
    if body.starts_with("0x") || body.starts_with("0o") {
        return exact_integer(raw, budget);
    }
    if body.starts_with("0b") || body.starts_with("0X") || body.starts_with("0O") {
        return Err("YAML_UNSUPPORTED_NUMERIC");
    }
    if !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit()) {
        return exact_integer(raw, budget);
    }
    let numeric = body.bytes().any(|b| b.is_ascii_digit())
        && body
            .bytes()
            .all(|b| b.is_ascii_digit() || b".eE+-_:".contains(&b));
    if numeric {
        if !float_grammar(raw) || !(raw.contains('.') || raw.contains(['e', 'E'])) {
            return Err("YAML_UNSUPPORTED_NUMERIC");
        }
        let value = raw.parse::<f64>().map_err(|_| "YAML_UNSUPPORTED_NUMERIC")?;
        if !value.is_finite() {
            return Err("YAML_NONFINITE_SCALAR");
        }
        budget.reserve(16)?;
        return Ok(Scalar::Float(value.to_bits()));
    }
    budget.text(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn budget() -> Budget {
        Budget {
            remaining: 100000,
            bytes: 1048576,
            integer_digits: 4096,
        }
    }
    #[test]
    fn integers_never_pass_through_float() {
        let raw = "9".repeat(400);
        assert_eq!(
            normalize("Plain", &raw, &mut budget()).unwrap(),
            Scalar::Int(raw)
        );
    }
    #[test]
    fn radix_integer_growth_is_admitted_before_output_allocation() {
        let mut b = budget();
        b.integer_digits = 2;
        assert_eq!(
            normalize("Plain", "0xffff", &mut b).unwrap_err(),
            "RESOURCE_LIMIT"
        );
    }
    #[test]
    fn scalar_collection_has_one_shared_budget() {
        let mut b = budget();
        b.bytes = 3;
        assert!(normalize("DoubleQuoted", "ab", &mut b).is_ok());
        assert_eq!(
            normalize("DoubleQuoted", "cd", &mut b).unwrap_err(),
            "RESOURCE_LIMIT"
        );
    }
    #[test]
    fn zero_and_quoted_null_keep_distinct_types() {
        assert_eq!(
            normalize("Plain", "-0", &mut budget()).unwrap(),
            Scalar::Int("0".into())
        );
        assert_eq!(
            normalize("DoubleQuoted", "null", &mut budget()).unwrap(),
            Scalar::Text("null".into())
        );
        assert_eq!(
            normalize("Plain", "-0.0", &mut budget()).unwrap(),
            Scalar::Float(1u64 << 63)
        );
    }
}
