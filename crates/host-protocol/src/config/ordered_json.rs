use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, MapAccess, Visitor},
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

/// The outer object's insertion order affects encoding, not semantic equality.
#[derive(Clone, Debug, Default, Eq)]
pub struct OrderedJsonObject(Vec<(String, Value)>);

impl OrderedJsonObject {
    pub fn from_entries(entries: Vec<(String, Value)>) -> Result<Self, crate::ValidationError> {
        let mut keys = BTreeSet::new();
        if entries.iter().any(|(k, _)| !keys.insert(k)) {
            return Err(crate::invalid("duplicate JSON field"));
        }
        Ok(Self(entries))
    }
    pub fn entries(&self) -> &[(String, Value)] {
        &self.0
    }
}

impl PartialEq for OrderedJsonObject {
    fn eq(&self, other: &Self) -> bool {
        if self.0.len() != other.0.len() {
            return false;
        }
        let fields: BTreeMap<_, _> = self.0.iter().map(|(k, v)| (k, v)).collect();
        other.0.iter().all(|(k, v)| fields.get(k) == Some(&v))
    }
}

impl Serialize for OrderedJsonObject {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(k, v)| (k, v)))
    }
}

impl<'de> Deserialize<'de> for OrderedJsonObject {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = OrderedJsonObject;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object with unique keys")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut names = BTreeSet::new();
                let mut fields = Vec::new();
                while let Some(name) = map.next_key::<String>()? {
                    if !names.insert(name.clone()) {
                        return Err(de::Error::custom("duplicate JSON field"));
                    }
                    fields.push((name, map.next_value()?));
                }
                Ok(OrderedJsonObject(fields))
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_order_is_independent_of_object_equality() {
        let raw = r#"{"z":1,"a":[false,null]}"#;
        let object: OrderedJsonObject = serde_json::from_str(raw).unwrap();
        assert_eq!(serde_json::to_string(&object).unwrap(), raw);
        let sorted: OrderedJsonObject =
            serde_json::from_str(r#"{"a":[false,null],"z":1}"#).unwrap();
        assert_eq!(object, sorted);
        assert_eq!(
            object,
            OrderedJsonObject::deserialize(&serde_json::to_value(&object).unwrap()).unwrap()
        );
        assert_ne!(
            object,
            serde_json::from_str::<OrderedJsonObject>(r#"{"z":2,"a":[false,null]}"#).unwrap()
        );
    }

    #[test]
    fn rejects_non_objects_and_duplicate_keys() {
        for raw in ["[]", "null", "42", r#"{"a":1,"\u0061":2}"#] {
            assert!(serde_json::from_str::<OrderedJsonObject>(raw).is_err());
        }
    }
}
