//! Exact finite numeric comparisons; never round arbitrary integers through f64.
use crate::typed_scalar::{Budget, Scalar};
use std::cmp::Ordering;

fn charge(b: &mut Budget, n: usize) -> Result<(), &'static str> {
    b.charge(n)
}
fn reserve(b: &mut Budget, n: usize) -> Result<(), &'static str> {
    b.bytes = b.bytes.checked_sub(n).ok_or("RESOURCE_LIMIT")?;
    Ok(())
}
fn digits(text: &str, b: &mut Budget) -> Result<Vec<u8>, &'static str> {
    charge(b, text.len())?;
    if text.len() > b.integer_digits {
        return Err("RESOURCE_LIMIT");
    }
    reserve(b, text.len())?;
    let mut result = Vec::new();
    result
        .try_reserve_exact(text.len())
        .map_err(|_| "RESOURCE_LIMIT")?;
    result.extend(text.bytes().rev().map(|byte| byte - b'0'));
    Ok(result)
}
fn times_two(value: &mut Vec<u8>, power: usize, b: &mut Budget) -> Result<(), &'static str> {
    let mut left = power;
    while left != 0 {
        let shift = left.min(29);
        left -= shift;
        let factor = 1u64 << shift;
        let mut carry = 0u64;
        for digit in value.iter_mut() {
            charge(b, 1)?;
            let n = u64::from(*digit) * factor + carry;
            *digit = (n % 10) as u8;
            carry = n / 10;
        }
        while carry != 0 {
            charge(b, 1)?;
            if value.len() >= b.integer_digits {
                return Err("RESOURCE_LIMIT");
            }
            reserve(b, 1)?;
            value.try_reserve(1).map_err(|_| "RESOURCE_LIMIT")?;
            value.push((carry % 10) as u8);
            carry /= 10;
        }
    }
    Ok(())
}
fn dyadic(value: &Scalar, b: &mut Budget) -> Result<(bool, Vec<u8>, usize), &'static str> {
    match value {
        Scalar::Int(text) => {
            let magnitude = text.strip_prefix('-').unwrap_or(text);
            Ok((
                text.starts_with('-') && magnitude != "0",
                digits(magnitude, b)?,
                0,
            ))
        }
        Scalar::Float(bits) => {
            let value = f64::from_bits(*bits);
            if !value.is_finite() {
                return Err("SCHEMA_NONFINITE_NUMBER");
            }
            let exponent = ((bits >> 52) & 0x7ff) as i32;
            let fraction = bits & ((1u64 << 52) - 1);
            let mantissa = if exponent == 0 {
                fraction
            } else {
                fraction | (1u64 << 52)
            };
            let power = if exponent == 0 {
                -1074
            } else {
                exponent - 1023 - 52
            };
            let mut magnitude = digits(&mantissa.to_string(), b)?;
            if power > 0 {
                times_two(&mut magnitude, power as usize, b)?;
            }
            Ok((
                bits >> 63 != 0 && mantissa != 0,
                magnitude,
                if power < 0 { (-power) as usize } else { 0 },
            ))
        }
        _ => Err("SCHEMA_EXPECTED_NUMBER"),
    }
}
pub fn is_number(value: &Scalar) -> bool {
    matches!(value, Scalar::Int(_) | Scalar::Float(_))
}
pub fn is_integer(value: &Scalar) -> bool {
    match value {
        Scalar::Int(_) => true,
        Scalar::Float(bits) => {
            let value = f64::from_bits(*bits);
            value.is_finite() && value.fract() == 0.0
        }
        _ => false,
    }
}
pub fn compare(left: &Scalar, right: &Scalar, b: &mut Budget) -> Result<Ordering, &'static str> {
    charge(b, 1)?;
    if let (Scalar::Float(a), Scalar::Float(c)) = (left, right) {
        return f64::from_bits(*a)
            .partial_cmp(&f64::from_bits(*c))
            .ok_or("SCHEMA_NONFINITE_NUMBER");
    }
    // Every finite binary64 magnitude is < 2^1024 < 10^309. A canonical
    // nonzero integer with more than 309 decimal digits therefore dominates
    // every finite float in magnitude, without constructing a huge dyadic.
    // Scan/charge the integer before using that exact bound; never parse it as
    // f64 or assume a nonfinite operand is a permitted comparison.
    match (left, right) {
        (Scalar::Int(integer), Scalar::Float(bits))
            if integer.strip_prefix('-').unwrap_or(integer).len() > 309 =>
        {
            if !f64::from_bits(*bits).is_finite() {
                return Err("SCHEMA_NONFINITE_NUMBER");
            }
            charge(b, integer.len())?;
            if integer.strip_prefix('-').unwrap_or(integer).len() > b.integer_digits {
                return Err("RESOURCE_LIMIT");
            }
            return Ok(if integer.starts_with('-') {
                Ordering::Less
            } else {
                Ordering::Greater
            });
        }
        (Scalar::Float(bits), Scalar::Int(integer))
            if integer.strip_prefix('-').unwrap_or(integer).len() > 309 =>
        {
            if !f64::from_bits(*bits).is_finite() {
                return Err("SCHEMA_NONFINITE_NUMBER");
            }
            charge(b, integer.len())?;
            if integer.strip_prefix('-').unwrap_or(integer).len() > b.integer_digits {
                return Err("RESOURCE_LIMIT");
            }
            return Ok(if integer.starts_with('-') {
                Ordering::Greater
            } else {
                Ordering::Less
            });
        }
        _ => {}
    }
    let (negative_left, mut a, denom_a) = dyadic(left, b)?;
    let (negative_right, mut c, denom_c) = dyadic(right, b)?;
    if negative_left != negative_right {
        return Ok(if negative_left {
            Ordering::Less
        } else {
            Ordering::Greater
        });
    }
    let denominator = denom_a.max(denom_c);
    times_two(&mut a, denominator - denom_a, b)?;
    times_two(&mut c, denominator - denom_c, b)?;
    charge(b, a.len().min(c.len()))?;
    let order = a
        .len()
        .cmp(&c.len())
        .then_with(|| a.iter().rev().cmp(c.iter().rev()));
    Ok(if negative_left {
        order.reverse()
    } else {
        order
    })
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
    fn large_integer_float_dominance_is_exact_bounded_and_sign_correct() {
        let positive = Scalar::Int(format!("1{}", "0".repeat(309)));
        let negative = Scalar::Int(format!("-1{}", "0".repeat(309)));
        for value in [f64::MAX, -f64::MAX, 0.0, -0.0, 5e-324] {
            let float = Scalar::Float(value.to_bits());
            for (integer, expected) in [(&positive, Ordering::Greater), (&negative, Ordering::Less)]
            {
                let mut b = Budget {
                    remaining: 1024,
                    bytes: 0,
                    integer_digits: 4096,
                };
                assert_eq!(compare(integer, &float, &mut b).unwrap(), expected);
                assert_eq!(
                    compare(&float, integer, &mut b).unwrap(),
                    expected.reverse()
                );
                assert_eq!(b.bytes, 0);
            }
        }
        let mut exhausted = Budget {
            remaining: 1,
            bytes: 0,
            integer_digits: 4096,
        };
        assert_eq!(
            compare(
                &positive,
                &Scalar::Float(f64::MAX.to_bits()),
                &mut exhausted
            ),
            Err("RESOURCE_LIMIT")
        );
        assert_eq!(
            compare(
                &positive,
                &Scalar::Float(f64::INFINITY.to_bits()),
                &mut budget()
            ),
            Err("SCHEMA_NONFINITE_NUMBER")
        );
        let mut digits = Budget {
            remaining: 1024,
            bytes: 0,
            integer_digits: 309,
        };
        assert_eq!(
            compare(&positive, &Scalar::Float(f64::MAX.to_bits()), &mut digits),
            Err("RESOURCE_LIMIT")
        );
    }
    #[test]
    fn float_integer_boundary_is_not_rounded() {
        assert_eq!(
            compare(
                &Scalar::Int("9007199254740993".into()),
                &Scalar::Float((9007199254740992.0f64).to_bits()),
                &mut budget()
            )
            .unwrap(),
            Ordering::Greater
        );
    }
    #[test]
    fn schema_numeric_zero_equality_does_not_erase_value_bits() {
        assert_eq!(
            compare(
                &Scalar::Int("0".into()),
                &Scalar::Float(1u64 << 63),
                &mut budget()
            )
            .unwrap(),
            Ordering::Equal
        );
    }
    #[test]
    fn fractional_comparison_is_exact() {
        assert_eq!(
            compare(
                &Scalar::Int("1".into()),
                &Scalar::Float(1.5f64.to_bits()),
                &mut budget()
            )
            .unwrap(),
            Ordering::Less
        );
    }
}
