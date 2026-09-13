use schemars::{JsonSchema, generate::SchemaSettings};
use serde_json::{Value, json};

use crate::{ContentError, ExtractedMemory, MemoryContent, MemoryLimits};

/// Complete wire envelope; String remains a genuine content schema, not an escape hatch.
#[derive(serde::Serialize, serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct Output<C> {
    pub memories: Vec<ExtractedMemory<C>>,
}

pub(super) fn generate<T: JsonSchema>() -> Value {
    SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<T>()
        .to_value()
}

/// Applies extraction bounds to envelope/common annotations, never the content fingerprint.
pub(super) fn output<C: MemoryContent>(limits: &MemoryLimits) -> Result<Value, ContentError> {
    let mut schema = generate::<Output<C>>();
    schema["properties"]["memories"]["maxItems"] = json!(limits.max_memories_per_evidence);
    schema["x-evimora-max-content-bytes"] = json!(limits.max_memory_bytes);
    let claim_ref = schema
        .pointer("/properties/memories/items/$ref")
        .and_then(Value::as_str)
        .ok_or(ContentError::InvalidSchema)?
        .to_owned();
    let claim = schema
        .pointer_mut(
            claim_ref
                .strip_prefix('#')
                .ok_or(ContentError::InvalidSchema)?,
        )
        .ok_or(ContentError::InvalidSchema)?;
    claim["properties"]["metadata"] = json!({"type":"object"});
    let content = claim["properties"]["content"].take();
    claim["properties"]["content"] =
        json!({"allOf":[content], "minLength":1, "maxLength":limits.max_memory_bytes});
    bound_arrays(
        &mut claim["properties"]["entities"],
        limits.max_entities_per_memory,
    );
    let entity_ref = array_item_ref(&claim["properties"]["entities"])
        .ok_or(ContentError::InvalidSchema)?
        .to_owned();
    let entity = schema
        .pointer_mut(
            entity_ref
                .strip_prefix('#')
                .ok_or(ContentError::InvalidSchema)?,
        )
        .ok_or(ContentError::InvalidSchema)?;
    bound_entity(entity, limits);
    local_references(&schema)?;
    Ok(schema)
}

fn array_item_ref(value: &Value) -> Option<&str> {
    value
        .pointer("/items/$ref")
        .and_then(Value::as_str)
        .or_else(|| {
            value
                .get("anyOf")?
                .as_array()?
                .iter()
                .find_map(array_item_ref)
        })
}

/// Bounds only Evimora's annotation definition, never look-alike fields in application content.
fn bound_entity(entity: &mut Value, limits: &MemoryLimits) {
    let properties = &mut entity["properties"];
    for field in ["entity_key", "kind", "canonical_name"] {
        properties[field]["minLength"] = json!(1);
        properties[field]["maxLength"] = json!(512);
    }
    properties["aliases"]["maxItems"] = json!(limits.max_aliases_per_entity);
    properties["aliases"]["items"]["minLength"] = json!(1);
    properties["aliases"]["items"]["maxLength"] = json!(512);
    properties["metadata"] = json!({"type":"object"});
}

fn bound_arrays(value: &mut Value, limit: usize) {
    if value.get("items").is_some() {
        value["maxItems"] = json!(limit);
    }
    if let Some(branches) = value.get_mut("anyOf").and_then(Value::as_array_mut) {
        for branch in branches {
            bound_arrays(branch, limit);
        }
    }
}

/// Rejects resource relocation as well as external references before validator construction.
pub(super) fn local_references(value: &Value) -> Result<(), ContentError> {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if matches!(
                    key.as_str(),
                    "$ref" | "$dynamicRef" | "$recursiveRef" | "$id"
                ) && value
                    .as_str()
                    .is_some_and(|reference| !reference.starts_with('#'))
                {
                    return Err(ContentError::ExternalReference);
                }
                check_subschemas(key, value)?;
            }
        }
        Value::Array(values) => {
            for value in values {
                local_references(value)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Visits schema-bearing keywords without interpreting literal payload constants as schemas.
fn check_subschemas(key: &str, value: &Value) -> Result<(), ContentError> {
    if matches!(
        key,
        "properties" | "patternProperties" | "$defs" | "definitions" | "dependentSchemas"
    ) {
        if let Some(schemas) = value.as_object() {
            for child in schemas.values() {
                local_references(child)?;
            }
        }
    } else if matches!(
        key,
        "items"
            | "prefixItems"
            | "additionalProperties"
            | "unevaluatedProperties"
            | "unevaluatedItems"
            | "contains"
            | "propertyNames"
            | "allOf"
            | "anyOf"
            | "oneOf"
            | "not"
            | "if"
            | "then"
            | "else"
            | "additionalItems"
            | "contentSchema"
    ) {
        local_references(value)?;
    }
    Ok(())
}
