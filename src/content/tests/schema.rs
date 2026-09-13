use crate::*;
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Clone, Serialize, Deserialize)]
struct External(String);
impl JsonSchema for External {
    fn schema_name() -> Cow<'static, str> {
        "External".into()
    }
    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        schemars::json_schema!({"$ref": "file:///tmp/never-resolve.json"})
    }
}
impl MemoryContent for External {
    const REVISION: &'static str = "1";
    fn text(&self) -> Cow<'_, str> {
        self.0.as_str().into()
    }
}

/// Rejects external references before validator construction, even with provider feature unification.
#[test]
fn rejects_external_schema_references() {
    assert!(matches!(
        ExtractionContract::new::<External>(&MemoryLimits::default()),
        Err(ContentError::ExternalReference)
    ));
    for reference in [
        "https://example.invalid/schema",
        "other.json",
        "/tmp/schema.json",
    ] {
        let schema = serde_json::json!({"$defs":{"nested":{"$dynamicRef":reference}}});
        assert!(super::super::schema::local_references(&schema).is_err());
    }
}

/// Reference-looking strings in constant application data are not schema references.
#[test]
fn permits_literal_reference_data() {
    let schema = serde_json::json!({"const":{"$ref":"https://example.invalid/data"},"properties":{"$ref":{"type":"string"}}});
    assert!(super::super::schema::local_references(&schema).is_ok());
}

/// Built-in String identity is generated consistently with the generic schema path.
#[test]
fn default_profile_matches_string() {
    assert_eq!(
        ContentProfile::default(),
        ContentProfile::of::<String>().unwrap()
    );
}

/// Object key order canonicalizes, while array order and exact text remain significant.
#[test]
fn canonical_payload_equality() {
    let left: serde_json::Value = serde_json::from_str(r#"{"b":2,"a":{"d":4,"c":3}}"#).unwrap();
    let right: serde_json::Value = serde_json::from_str(r#"{"a":{"c":3,"d":4},"b":2}"#).unwrap();
    assert_eq!(
        super::super::profile::canonical(&left).unwrap(),
        super::super::profile::canonical(&right).unwrap()
    );
    assert_ne!(
        super::super::profile::canonical(&vec![1, 2]).unwrap(),
        super::super::profile::canonical(&vec![2, 1]).unwrap()
    );
}
