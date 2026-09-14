use serde_json::Value;

use super::{profile::canonical, schema};
use crate::{ContentError, ContentProfile, Extraction, MemoryContent, MemoryLimits};

/// Immutable complete output schema and reusable validator owned by one manager.
/// Construction never resolves HTTP/file references or installs a global registry.
#[derive(Debug)]
pub struct ExtractionContract {
    profile: ContentProfile,
    schema: Value,
    validator: jsonschema::Validator,
}

impl ExtractionContract {
    /// Generates and compiles a Draft 2020-12 contract for a Rust content type.
    pub fn new<C: MemoryContent>(limits: &MemoryLimits) -> Result<Self, ContentError> {
        let profile = ContentProfile::of::<C>()?;
        let schema = schema::output::<C>(limits)?;
        let validator = jsonschema::options()
            .with_draft(jsonschema::Draft::Draft202012)
            .with_retriever(referencing::DefaultRetriever)
            .should_validate_formats(true)
            .build(&schema)
            .map_err(|_| ContentError::InvalidSchema)?;
        Ok(Self {
            profile,
            schema,
            validator,
        })
    }

    /// Borrows the compatibility identity independently of extraction limits.
    pub fn profile(&self) -> &ContentProfile {
        &self.profile
    }

    /// Borrows the full provider response schema, including envelope and annotations.
    pub fn schema(&self) -> &Value {
        &self.schema
    }

    /// Validates raw JSON before deserializing; mismatched decoders fail explicitly.
    pub fn decode<C: MemoryContent>(
        &self,
        json: &str,
        extract_indices: &[usize],
        summary_max_bytes: Option<usize>,
    ) -> Result<Extraction<C>, ContentError> {
        self.check_profile::<C>()?;
        let value: Value = serde_json::from_str(json).map_err(|_| ContentError::InvalidJson)?;
        self.validate_value(&value)?;
        super::operation::validate(&value, extract_indices, summary_max_bytes)?;
        serde_json::from_value(value).map_err(|_| ContentError::InvalidJson)
    }

    /// Independently validates typed provider output using the already compiled validator.
    pub fn validate<C: MemoryContent>(
        &self,
        output: &Extraction<C>,
        extract_indices: &[usize],
        summary_max_bytes: Option<usize>,
    ) -> Result<(), ContentError> {
        self.check_profile::<C>()?;
        let value = serde_json::to_value(output).map_err(|_| ContentError::InvalidJson)?;
        self.validate_value(&value)?;
        super::operation::validate(&value, extract_indices, summary_max_bytes)
    }

    fn check_profile<C: MemoryContent>(&self) -> Result<(), ContentError> {
        if self.profile != ContentProfile::of::<C>()? {
            return Err(ContentError::ProfileMismatch);
        }
        Ok(())
    }

    /// Combines reusable schema validation with the stricter serialized UTF-8 byte bound.
    fn validate_value(&self, value: &Value) -> Result<(), ContentError> {
        self.validator
            .validate(value)
            .map_err(|error| ContentError::Validation {
                path: error.instance_path().to_string(),
            })?;
        let max = self.schema["x-evimora-max-content-bytes"]
            .as_u64()
            .ok_or(ContentError::InvalidSchema)?;
        if let Some(claims) = value["memories"].as_array() {
            for claim in claims {
                if canonical(&claim["content"])?.len() as u64 > max {
                    return Err(ContentError::SizeLimit);
                }
            }
        }
        Ok(())
    }
}

/// Applies byte limits separately from JSON Schema's Unicode-character length semantics.
pub(crate) fn validate_size<C: MemoryContent>(
    content: &C,
    text: &str,
    max: usize,
) -> Result<(), ContentError> {
    if text.trim().is_empty() || text.len() > max || canonical(content)?.len() > max {
        return Err(ContentError::SizeLimit);
    }
    Ok(())
}
