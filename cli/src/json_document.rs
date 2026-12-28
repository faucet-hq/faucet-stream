use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use std::collections::HashSet;
use std::fmt;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("duplicate JSON object key")]
    DuplicateKey,
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

pub(crate) fn parse(text: &str) -> Result<Value, Error> {
    let mut deserializer = serde_json::Deserializer::from_str(text);
    let mut duplicate = false;
    CheckKeys(&mut duplicate).deserialize(&mut deserializer)?;
    deserializer.end()?;
    if duplicate {
        return Err(Error::DuplicateKey);
    }
    Ok(serde_json::from_str(text)?)
}

struct CheckKeys<'a>(&'a mut bool);

impl<'de> DeserializeSeed<'de> for CheckKeys<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for CheckKeys<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element_seed(CheckKeys(self.0))?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut keys = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            *self.0 |= !keys.insert(key);
            map.next_value_seed(CheckKeys(self.0))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_nested_and_escape_equivalent_duplicates() {
        for text in [
            r#"{"x":1,"x":2}"#,
            r#"{"rows":[{"x":1,"\u0078":2}]}"#,
            r#"{"😀":1,"\ud83d\ude00":2}"#,
            r#"{"$serde_json::private::Number":"42","$serde_json::private::Number":"43"}"#,
        ] {
            assert!(matches!(parse(text), Err(Error::DuplicateKey)), "{text}");
        }
    }

    #[test]
    fn preserves_serde_json_representation_and_object_order() {
        for text in [
            "18446744073709551616",
            "-9223372036854775809",
            "0.1000000000000000055511151231257827",
            r#"{"z":[null,true,false,18446744073709551615,-0.0],"a":{"x":1},"b":{"x":2}}"#,
            r#"{"$serde_json::private::Number":"42"}"#,
            r#"{"prefix":true,"$serde_json::private::Number":{"member":"literal"}}"#,
        ] {
            let expected: Value = serde_json::from_str(text).unwrap();
            assert_eq!(parse(text).unwrap().to_string(), expected.to_string());
        }
    }

    #[test]
    fn syntax_or_trailing_input_takes_precedence_over_duplicates() {
        for text in [
            r#"{"x":1,"x":}"#,
            r#"{"x":1,"x":2,}"#,
            r#"{"x":1,"x":2} null"#,
            r#"{"x":NaN}"#,
        ] {
            let Err(Error::Json(error)) = parse(text) else {
                panic!("expected a JSON parse error for {text}");
            };
            assert_eq!(
                error.to_string(),
                serde_json::from_str::<Value>(text).unwrap_err().to_string()
            );
        }
    }
}
