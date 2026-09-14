use crate::{
    ExtractedMemory, ExtractionRequest, Memory, MemoryContent, ReconciliationClaim, RerankCandidate,
};
use std::borrow::Cow;

impl<I, E, C: MemoryContent> crate::SearchResult<I, E, C> {
    /// Derives the retrieved claim's default presentation text from its payload.
    pub fn text(&self) -> Cow<'_, str> {
        self.memory.text()
    }
}

impl<I, E, C: MemoryContent> Memory<I, E, C> {
    /// Derives the retrieval representation from authoritative content.
    pub fn text(&self) -> Cow<'_, str> {
        self.content.text()
    }
}
impl<C: MemoryContent> ExtractedMemory<C> {
    /// Derives the independently understandable claim text.
    pub fn text(&self) -> Cow<'_, str> {
        self.content.text()
    }
}
impl<I, C: MemoryContent> ReconciliationClaim<I, C> {
    /// Derives presentation text without hiding the complete typed payload.
    pub fn text(&self) -> Cow<'_, str> {
        self.content.text()
    }
}
impl<I, C: MemoryContent> RerankCandidate<I, C> {
    /// Derives the candidate's default ranking text.
    pub fn text(&self) -> Cow<'_, str> {
        self.content.text()
    }
}
impl ExtractionRequest<'_> {
    /// Validates the supplied raw envelope before decoding its configured Rust content.
    pub fn decode<C: MemoryContent>(
        &self,
        json: &str,
    ) -> Result<crate::Extraction<C>, crate::ContentError> {
        self.contract
            .decode(json, self.extract_indices, self.summary_max_bytes)
    }

    /// Projects eligible source indices and summary requirements into the provider schema.
    /// This copies schema JSON but does not compile a new validator or retain a cache.
    pub fn schema(&self) -> serde_json::Value {
        super::operation::schema(
            self.contract.schema(),
            self.extract_indices,
            self.summary_max_bytes,
        )
    }
}
