//! Exact finite binomial weights for the two predeclared order-statistic bounds.
//! Not a generic integer library: n<=1000, p=19/20 or 1/2, risk divisor 20/160.
use flow_model::Error;
use std::cmp::Ordering;

pub const MAX_SAMPLES: usize = 1000;
pub const LIMBS: usize = 160;

#[derive(Clone)]
struct Weight {
    words: [u32; LIMBS],
    len: usize,
}
impl Weight {
    fn one() -> Self {
        let mut words = [0; LIMBS];
        words[0] = 1;
        Self { words, len: 1 }
    }
    fn zero() -> Self {
        Self {
            words: [0; LIMBS],
            len: 1,
        }
    }
    fn trim(&mut self) {
        while self.len > 1 && self.words[self.len - 1] == 0 {
            self.len -= 1;
        }
    }
    fn mul(&mut self, factor: u32) -> Result<(), Error> {
        let mut carry = 0_u64;
        for word in &mut self.words[..self.len] {
            let product = u64::from(*word) * u64::from(factor) + carry;
            *word = product as u32;
            carry = product >> 32;
        }
        if carry != 0 {
            if self.len == LIMBS {
                return Err(Error("RESOURCE_LIMIT"));
            }
            self.words[self.len] = carry as u32;
            self.len += 1;
        }
        self.trim();
        Ok(())
    }
    fn div_exact(&mut self, divisor: u32) -> Result<(), Error> {
        let mut remainder = 0_u64;
        for word in self.words[..self.len].iter_mut().rev() {
            let dividend = (remainder << 32) | u64::from(*word);
            *word = (dividend / u64::from(divisor)) as u32;
            remainder = dividend % u64::from(divisor);
        }
        if remainder != 0 {
            return Err(Error("INTERNAL_ANALYSIS_ARITHMETIC"));
        }
        self.trim();
        Ok(())
    }
    fn add(&mut self, other: &Self) -> Result<(), Error> {
        let end = self.len.max(other.len);
        let mut carry = 0_u64;
        for index in 0..end {
            let sum = u64::from(self.words[index]) + u64::from(other.words[index]) + carry;
            self.words[index] = sum as u32;
            carry = sum >> 32;
        }
        self.len = end;
        if carry != 0 {
            if end == LIMBS {
                return Err(Error("RESOURCE_LIMIT"));
            }
            self.words[end] = carry as u32;
            self.len += 1;
        }
        Ok(())
    }
    fn sub(&mut self, other: &Self) -> Result<(), Error> {
        let mut borrow = 0_u64;
        for index in 0..self.len {
            let left = u64::from(self.words[index]);
            let right = u64::from(other.words[index]) + borrow;
            if left < right {
                self.words[index] = ((1_u64 << 32) + left - right) as u32;
                borrow = 1;
            } else {
                self.words[index] = (left - right) as u32;
                borrow = 0;
            }
        }
        if borrow != 0 {
            return Err(Error("INTERNAL_ANALYSIS_ARITHMETIC"));
        }
        self.trim();
        Ok(())
    }
    fn compare(&self, other: &Self) -> Ordering {
        self.len.cmp(&other.len).then_with(|| {
            self.words[..self.len]
                .iter()
                .rev()
                .cmp(other.words[..other.len].iter().rev())
        })
    }
    fn hex(&self) -> String {
        let mut result = format!("0x{:x}", self.words[self.len - 1]);
        for word in self.words[..self.len - 1].iter().rev() {
            result.push_str(&format!("{word:08x}"));
        }
        result
    }
}

pub struct Bound {
    pub rank: usize,
    pub coverage_numerator_hex: String,
    pub coverage_denominator_hex: String,
}

fn rank(n: usize, numerator: u32, risk: u32, upper: bool) -> Result<Option<Bound>, Error> {
    if n == 0 || n > MAX_SAMPLES || ![1, 19].contains(&numerator) || ![20, 160].contains(&risk) {
        return Err(Error("UNSUPPORTED_ANALYSIS_COUNT"));
    }
    // 20^1000 and temporary recurrence/scaling products need <4352 bits;
    // 160 32-bit limbs provide 5120 bits with checked carry admission.
    let mut denominator = Weight::one();
    for _ in 0..n {
        denominator.mul(numerator + 1)?;
    }
    let mut threshold = denominator.clone();
    threshold.mul(risk - 1)?;
    let mut mass = Weight::one();
    let mut cumulative = Weight::zero();
    let mut lower = None;
    for k in 0..n {
        cumulative.add(&mass)?;
        let mut scaled = cumulative.clone();
        scaled.mul(risk)?;
        if upper && scaled.compare(&threshold) != Ordering::Less {
            return Ok(Some(Bound {
                rank: k + 1,
                coverage_numerator_hex: cumulative.hex(),
                coverage_denominator_hex: denominator.hex(),
            }));
        }
        if !upper {
            if scaled.compare(&denominator) == Ordering::Greater {
                break;
            }
            let mut coverage = denominator.clone();
            coverage.sub(&cumulative)?;
            lower = Some(Bound {
                rank: k + 1,
                coverage_numerator_hex: coverage.hex(),
                coverage_denominator_hex: denominator.hex(),
            });
        }
        if k + 1 < n {
            mass.mul(u32::try_from(n - k).map_err(|_| Error("RESOURCE_LIMIT"))? * numerator)?;
            mass.div_exact(u32::try_from(k + 1).map_err(|_| Error("RESOURCE_LIMIT"))?)?;
        }
    }
    Ok(lower)
}
pub fn p95_upper(n: usize, risk: u32) -> Result<Option<Bound>, Error> {
    rank(n, 19, risk, true)
}
pub fn paired_median_lower(n: usize) -> Result<Option<Bound>, Error> {
    rank(n, 1, 160, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn source_rank_and_familywise_rank_are_distinct() {
        assert_eq!(p95_upper(200, 20).unwrap().unwrap().rank, 196);
        assert_eq!(p95_upper(200, 160).unwrap().unwrap().rank, 198);
        assert_eq!(paired_median_lower(200).unwrap().unwrap().rank, 82);
    }
    #[test]
    fn inadequate_and_oversized_counts_never_get_an_invented_bound() {
        assert!(p95_upper(98, 160).unwrap().is_none());
        assert_eq!(p95_upper(99, 160).unwrap().unwrap().rank, 99);
        assert!(paired_median_lower(7).unwrap().is_none());
        assert!(p95_upper(0, 160).is_err());
        assert!(p95_upper(1001, 160).is_err());
    }
}
