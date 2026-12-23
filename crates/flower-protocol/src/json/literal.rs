//! Decode field names literally, even if a dependency enables serde_json's
//! raw_value feature. The default Value deserializer interprets a leading
//! "$serde_json::private::RawValue" field as a serialization marker.
use flower_sdk::value::MAX_VALUE_DEPTH;
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Number, Value as Json};
use std::fmt;
use std::marker::PhantomData;

use super::Value;

/// Decode stored bytes directly into the guest model.
pub fn parse_value(bytes: &[u8]) -> serde_json::Result<Value> {
    serde_json::from_slice::<Literal<Value>>(bytes).map(|literal| literal.0)
}

/// Decode wire JSON, preserving full-width integer counters.
pub fn parse_json(bytes: &[u8]) -> serde_json::Result<Json> {
    serde_json::from_slice::<Literal<Json>>(bytes).map(|literal| literal.0)
}

pub(crate) struct Literal<T>(pub T);

// Share the visitor without allocating an intermediate JSON tree for every
// record read or converting protocol counters to guest f64s.
trait Target: From<()> + From<bool> + From<String> + From<Vec<Self>> {
    type Object: Default + Extend<(String, Self)> + Into<Self>;
    fn number(n: Number) -> Option<Self>;
}

impl Target for Value {
    type Object = std::collections::BTreeMap<String, Value>;

    fn number(n: Number) -> Option<Self> {
        n.as_f64().filter(|n| n.is_finite()).map(Value::Number)
    }
}

impl Target for Json {
    type Object = serde_json::Map<String, Json>;

    fn number(n: Number) -> Option<Self> {
        Some(Json::Number(n))
    }
}

impl<'de, T: Target> Deserialize<'de> for Literal<T> {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        input.deserialize_any(Read(0, PhantomData)).map(Literal)
    }
}

struct Read<T>(usize, PhantomData<T>);

impl<'de, T: Target> de::DeserializeSeed<'de> for Read<T> {
    type Value = T;

    fn deserialize<D: Deserializer<'de>>(self, input: D) -> Result<T, D::Error> {
        if self.0 > MAX_VALUE_DEPTH {
            return Err(de::Error::custom("JSON exceeds depth bound"));
        }
        input.deserialize_any(self)
    }
}

impl<'de, T: Target> Visitor<'de> for Read<T> {
    type Value = T;

    fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<T, E> {
        Ok(().into())
    }

    fn visit_bool<E>(self, flag: bool) -> Result<T, E> {
        Ok(flag.into())
    }

    fn visit_i64<E: de::Error>(self, n: i64) -> Result<T, E> {
        T::number(n.into()).ok_or_else(|| E::custom("invalid JSON integer"))
    }

    fn visit_u64<E: de::Error>(self, n: u64) -> Result<T, E> {
        T::number(n.into()).ok_or_else(|| E::custom("invalid JSON integer"))
    }

    fn visit_f64<E: de::Error>(self, n: f64) -> Result<T, E> {
        Number::from_f64(n)
            .and_then(T::number)
            .ok_or_else(|| E::custom("nonfinite JSON number"))
    }

    fn visit_str<E>(self, text: &str) -> Result<T, E> {
        Ok(text.to_owned().into())
    }

    fn visit_string<E>(self, text: String) -> Result<T, E> {
        Ok(text.into())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<T, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = items.next_element_seed(Read::<T>(self.0 + 1, PhantomData))? {
            values.push(value);
        }
        Ok(values.into())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<T, A::Error> {
        let mut values = T::Object::default();
        while let Some(key) = fields.next_key()? {
            let value = fields.next_value_seed(Read::<T>(self.0 + 1, PhantomData))?;
            values.extend([(key, value)]);
        }
        Ok(values.into())
    }
}
