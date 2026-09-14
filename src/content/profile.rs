use std::borrow::Cow;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

/// Authoritative claim payload and its deterministic retrieval representation.
/// Rendering must be independently understandable and stable for this revision.
pub trait MemoryContent:
    Serialize + DeserializeOwned + JsonSchema + Clone + Send + Sync + 'static
{
    /// Bump when payload semantics or textual rendering changes.
    const REVISION: &'static str;
    /// Derives searchable/context text; this is never a second writable payload.
    fn text(&self) -> Cow<'_, str>;
}

impl MemoryContent for String {
    const REVISION: &'static str = "evimora.string.v1";
    fn text(&self) -> Cow<'_, str> {
        Cow::Borrowed(self)
    }
}

/// Immutable compatibility identity; operation limits do not affect its fingerprint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentProfile {
    /// Rust type's Schemars schema identity.
    pub schema_id: String,
    /// Application-declared payload and rendering revision.
    pub revision: String,
    /// SHA-256 of canonical, recursively key-sorted content schema JSON.
    pub schema_hash: [u8; 32],
}

impl ContentProfile {
    /// Generates an identity, rejecting blank revisions and nonlocal schema references.
    pub fn of<C: MemoryContent>() -> Result<Self, ContentError> {
        if C::REVISION.trim().is_empty() || C::schema_id().trim().is_empty() {
            return Err(ContentError::InvalidIdentity);
        }
        let schema = super::schema::generate::<C>();
        super::schema::local_references(&schema)?;
        Ok(Self {
            schema_id: C::schema_id().into_owned(),
            revision: C::REVISION.into(),
            schema_hash: Sha256::digest(canonical(&schema)?).into(),
        })
    }
}

impl Default for ContentProfile {
    fn default() -> Self {
        let mut schema = super::schema::generate::<String>();
        sort_keys(&mut schema);
        Self {
            schema_id: String::schema_id().into_owned(),
            revision: <String as MemoryContent>::REVISION.into(),
            schema_hash: Sha256::digest(schema.to_string().as_bytes()).into(),
        }
    }
}

/// Schema and payload failures without echoing private provider output.
#[derive(Debug, thiserror::Error)]
pub enum ContentError {
    /// Content identity and revision must be nonempty.
    #[error("content schema identity and revision must not be empty")]
    InvalidIdentity,
    /// Schemas must be self-contained; no remote or file resolution is performed.
    #[error("external schema references or resource identifiers are unsupported")]
    ExternalReference,
    /// Invalid Rust-generated schema.
    #[error("invalid content extraction schema")]
    InvalidSchema,
    /// Requested Rust decoder differs from the configured contract.
    #[error("content profile does not match extraction contract")]
    ProfileMismatch,
    /// JSON could not be parsed or deserialized as the requested content.
    #[error("invalid content JSON")]
    InvalidJson,
    /// Output does not satisfy the configured schema.
    #[error("content output violates schema at {path}")]
    Validation {
        /// JSON pointer, without rejected values.
        path: String,
    },
    /// Serialized payload or rendered text exceeds the configured byte bound.
    #[error("empty or oversized memory content")]
    SizeLimit,
    /// A claim refers to a source outside the operation's eligible input indices.
    #[error("claim references an ineligible evidence index")]
    EvidenceReference,
    /// An explicitly requested summary was omitted or blank.
    #[error("a nonblank evidence summary is required")]
    SummaryRequired,
    /// A provider returned a summary when none was requested.
    #[error("evidence summary was not requested")]
    SummaryUnexpected,
    /// A summary or its requested bound violates the UTF-8 byte constraint.
    #[error("invalid or exceeded evidence summary byte limit")]
    SummarySize,
}

/// Canonicalizes object key order without changing array order or string content.
pub(crate) fn canonical(value: &impl Serialize) -> Result<Vec<u8>, ContentError> {
    let mut value = serde_json::to_value(value).map_err(|_| ContentError::InvalidJson)?;
    sort_keys(&mut value);
    serde_json::to_vec(&value).map_err(|_| ContentError::InvalidJson)
}

/// Recursively sorts objects even when a downstream crate enables serde_json's preserve_order feature.
fn sort_keys(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            map.sort_keys();
            for value in map.values_mut() {
                sort_keys(value);
            }
        }
        serde_json::Value::Array(values) => values.iter_mut().for_each(sort_keys),
        _ => {}
    }
}
