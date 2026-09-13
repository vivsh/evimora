use super::EntityId;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// One canonical entity mentioned by a memory claim.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entity {
    /// Internal UUIDv7 identity.
    pub id: EntityId,
    /// Stable extractor or application-compatible entity identity.
    pub entity_key: String,
    /// Entity class such as `person`, `organization`, or `product`.
    pub kind: String,
    /// Canonical display name.
    pub canonical_name: String,
    /// Alternate scoped keys or names recognized during entity retrieval.
    pub aliases: Vec<String>,
    /// Extractor metadata that Evimora does not interpret.
    pub metadata: JsonValue,
}
