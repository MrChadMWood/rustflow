//! Restricted structural JSON: exact integers, duplicate rejection and bounded
//! recursion/work before growing the corresponding object or array.

use crate::{Error, Limits};
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;

struct Seed<'a> {
    remaining: &'a mut usize,
    depth: usize,
    max_depth: usize,
}

impl<'de> DeserializeSeed<'de> for Seed<'_> {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        if self.depth > self.max_depth || *self.remaining == 0 {
            return Err(D::Error::custom("RESOURCE_LIMIT"));
        }
        *self.remaining -= 1;
        deserializer.deserialize_any(self)
    }
}

impl Seed<'_> {
    fn child(&mut self) -> Seed<'_> {
        Seed {
            remaining: self.remaining,
            depth: self.depth + 1,
            max_depth: self.max_depth,
        }
    }
}

impl<'de> Visitor<'de> for Seed<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bounded structural JSON with typed data numbers")
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }
    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Value, E> {
        if value.unsigned_abs() > (1 << 53) - 1 {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        Ok(Value::Number(Number::from(value)))
    }
    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Value, E> {
        if value > (1 << 53) - 1 {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        Ok(Value::Number(Number::from(value)))
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Value, E> {
        Err(E::custom("STRUCTURAL_FLOAT_FORBIDDEN"))
    }
    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }
    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut sequence: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(self.child())? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }
    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<Value, A::Error> {
        let mut values = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if values.contains_key(&key) {
                return Err(A::Error::custom("DUPLICATE_KEY"));
            }
            let value = map.next_value_seed(self.child())?;
            values.insert(key, value);
        }
        Ok(Value::Object(values))
    }
}

pub fn parse(raw: &[u8], limits: Limits) -> Result<Value, Error> {
    limits.validate()?;
    if raw.len() > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut decoder = serde_json::Deserializer::from_slice(raw);
    let mut remaining = limits.nodes;
    let seed = Seed {
        remaining: &mut remaining,
        depth: 0,
        max_depth: limits.depth,
    };
    let result = seed.deserialize(&mut decoder).map_err(|error| {
        let text = error.to_string();
        if text.contains("RESOURCE_LIMIT") || text.contains("recursion limit") {
            Error("RESOURCE_LIMIT")
        } else if text.contains("DUPLICATE_KEY") {
            Error("DUPLICATE_KEY")
        } else {
            Error("INVALID_JSON")
        }
    })?;
    decoder.end().map_err(|_| Error("INVALID_JSON"))?;
    Ok(result)
}
