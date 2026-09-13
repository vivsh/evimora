use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use evimora::{Embedding, EmbeddingProfile, EmbeddingProvider, ProviderError};
use fastembed::{EmbeddingModel, TextEmbedding, TextInitOptions};
use thiserror::Error;

const DEFAULT_REVISION: &str = "fastembed-6.0.1:bge-small-en-v1.5-q:prefix-v1";
const DEFAULT_DOCUMENT_PREFIX: &str = "passage: ";
const DEFAULT_QUERY_PREFIX: &str = "query: ";

/// Construction or inference failure from the local embedding runtime.
#[derive(Debug, Error)]
pub enum FastEmbedError {
    /// Builder settings were invalid and are reported together.
    #[error("invalid FastEmbed configuration: {0:?}")]
    Configuration(Vec<String>),
    /// The model could not be downloaded or initialized.
    #[error("FastEmbed initialization failed: {0}")]
    Initialization(String),
    /// A blocking inference worker could not complete.
    #[error("FastEmbed worker failed: {0}")]
    Worker(String),
    /// The model rejected an embedding request.
    #[error("FastEmbed inference failed: {0}")]
    Inference(String),
    /// A returned vector violated Evimora's embedding contract.
    #[error("FastEmbed returned an invalid vector at position {position}: {message}")]
    InvalidVector {
        /// Input position of the invalid vector.
        position: usize,
        /// Safe validation description.
        message: String,
    },
}

/// Accumulating builder for one bounded local FastEmbed session.
pub struct FastEmbedProviderBuilder {
    model: EmbeddingModel,
    revision: String,
    document_prefix: String,
    query_prefix: String,
    batch_size: usize,
    cache_dir: Option<PathBuf>,
    intra_threads: Option<usize>,
    show_download_progress: bool,
    errors: Vec<String>,
}

impl Default for FastEmbedProviderBuilder {
    fn default() -> Self {
        Self {
            model: EmbeddingModel::BGESmallENV15Q,
            revision: DEFAULT_REVISION.to_owned(),
            document_prefix: DEFAULT_DOCUMENT_PREFIX.to_owned(),
            query_prefix: DEFAULT_QUERY_PREFIX.to_owned(),
            batch_size: 256,
            cache_dir: None,
            intra_threads: None,
            show_download_progress: false,
            errors: Vec::new(),
        }
    }
}

impl FastEmbedProviderBuilder {
    /// Creates the quantized BGE-small English provider configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Selects any text model supported by the enabled FastEmbed runtime.
    pub fn model(mut self, model: EmbeddingModel) -> Self {
        self.model = model;
        self
    }

    /// Sets the stable application-visible model and formatting revision.
    pub fn revision(mut self, revision: impl Into<String>) -> Self {
        self.revision = revision.into();
        self
    }

    /// Sets document and query prefixes required by the selected retrieval model.
    pub fn prefixes(
        mut self,
        document_prefix: impl Into<String>,
        query_prefix: impl Into<String>,
    ) -> Self {
        self.document_prefix = document_prefix.into();
        self.query_prefix = query_prefix.into();
        self
    }

    /// Sets the maximum number of texts processed in one ONNX batch.
    pub fn batch_size(mut self, batch_size: usize) -> Self {
        if batch_size == 0 {
            self.errors.push("batch size must be positive".to_owned());
        } else {
            self.batch_size = batch_size;
        }
        self
    }

    /// Overrides FastEmbed's model cache directory.
    pub fn cache_dir(mut self, cache_dir: impl Into<PathBuf>) -> Self {
        self.cache_dir = Some(cache_dir.into());
        self
    }

    /// Caps ONNX Runtime intra-operation CPU threads.
    pub fn intra_threads(mut self, intra_threads: usize) -> Self {
        if intra_threads == 0 {
            self.errors
                .push("intra-operation thread count must be positive".to_owned());
        } else {
            self.intra_threads = Some(intra_threads);
        }
        self
    }

    /// Controls model-download progress output during construction.
    pub fn show_download_progress(mut self, show: bool) -> Self {
        self.show_download_progress = show;
        self
    }

    /// Downloads or loads the model and returns a ready bounded provider.
    pub async fn build(self) -> Result<FastEmbedProvider, FastEmbedError> {
        let config = self.validate()?;
        let profile = config.profile()?;
        let options = config.init_options();
        let model = tokio::task::spawn_blocking(move || TextEmbedding::try_new(options))
            .await
            .map_err(|error| FastEmbedError::Worker(error.to_string()))?
            .map_err(|error| FastEmbedError::Initialization(error.to_string()))?;
        Ok(FastEmbedProvider {
            model: Arc::new(Mutex::new(model)),
            profile,
            document_prefix: config.document_prefix,
            query_prefix: config.query_prefix,
            batch_size: config.batch_size,
        })
    }

    fn validate(self) -> Result<Self, FastEmbedError> {
        let mut errors = self.errors.clone();
        if self.revision.trim().is_empty() {
            errors.push("revision must not be empty".to_owned());
        }
        if errors.is_empty() {
            Ok(self)
        } else {
            Err(FastEmbedError::Configuration(errors))
        }
    }

    fn profile(&self) -> Result<EmbeddingProfile, FastEmbedError> {
        let info = TextEmbedding::get_model_info(&self.model)
            .map_err(|error| FastEmbedError::Initialization(error.to_string()))?;
        Ok(EmbeddingProfile {
            model: info.model_code.clone(),
            revision: self.revision.clone(),
            dimensions: info.dim,
            document_format_revision: format!("prefix:{}", self.document_prefix),
        })
    }

    fn init_options(&self) -> TextInitOptions {
        let mut options = TextInitOptions::new(self.model.clone())
            .with_show_download_progress(self.show_download_progress);
        if let Some(cache_dir) = &self.cache_dir {
            options = options.with_cache_dir(cache_dir.clone());
        }
        if let Some(intra_threads) = self.intra_threads {
            options = options.with_intra_threads(intra_threads);
        }
        options
    }
}

/// Local query-aware embedding provider backed by one serialized FastEmbed session.
pub struct FastEmbedProvider {
    model: Arc<Mutex<TextEmbedding>>,
    profile: EmbeddingProfile,
    document_prefix: String,
    query_prefix: String,
    batch_size: usize,
}

impl FastEmbedProvider {
    /// Returns a builder using quantized BGE-small-en-v1.5 defaults.
    pub fn builder() -> FastEmbedProviderBuilder {
        FastEmbedProviderBuilder::new()
    }

    async fn embed_formatted(
        &self,
        texts: &[String],
        prefix: &str,
    ) -> Result<Vec<Embedding>, FastEmbedError> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let formatted = format_texts(texts, prefix);
        let model = Arc::clone(&self.model);
        let batch_size = self.batch_size;
        let vectors = tokio::task::spawn_blocking(move || {
            let mut model = model
                .lock()
                .map_err(|_| FastEmbedError::Worker("model lock was poisoned".to_owned()))?;
            model
                .embed(formatted, Some(batch_size))
                .map_err(|error| FastEmbedError::Inference(error.to_string()))
        })
        .await
        .map_err(|error| FastEmbedError::Worker(error.to_string()))??;
        convert_vectors(vectors)
    }
}

#[async_trait]
impl EmbeddingProvider for FastEmbedProvider {
    fn profile(&self) -> EmbeddingProfile {
        self.profile.clone()
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        self.embed_documents(texts).await
    }

    async fn embed_documents(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        self.embed_formatted(texts, &self.document_prefix)
            .await
            .map_err(provider_error)
    }

    async fn embed_queries(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        self.embed_formatted(texts, &self.query_prefix)
            .await
            .map_err(provider_error)
    }
}

fn format_texts(texts: &[String], prefix: &str) -> Vec<String> {
    texts.iter().map(|text| format!("{prefix}{text}")).collect()
}

fn convert_vectors(vectors: Vec<Vec<f32>>) -> Result<Vec<Embedding>, FastEmbedError> {
    vectors
        .into_iter()
        .enumerate()
        .map(|(position, values)| {
            Embedding::new(values).map_err(|error| FastEmbedError::InvalidVector {
                position,
                message: error.to_string(),
            })
        })
        .collect()
}

fn provider_error(error: FastEmbedError) -> ProviderError {
    let retryable = matches!(
        error,
        FastEmbedError::Initialization(_)
            | FastEmbedError::Worker(_)
            | FastEmbedError::Inference(_)
    );
    ProviderError::new("local_embedding_failed", error.to_string(), retryable)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies document and query formatting remain explicitly distinct.
    #[test]
    fn formats_documents_and_queries() {
        let texts = vec!["Vivek likes Rust".to_owned()];
        assert_eq!(
            format_texts(&texts, "passage: "),
            ["passage: Vivek likes Rust"]
        );
        assert_eq!(format_texts(&texts, "query: "), ["query: Vivek likes Rust"]);
    }

    /// Verifies invalid builder values accumulate until the terminal operation.
    #[tokio::test]
    async fn builder_accumulates_errors() {
        let result = FastEmbedProvider::builder()
            .batch_size(0)
            .intra_threads(0)
            .revision(" ")
            .build()
            .await;
        let Err(FastEmbedError::Configuration(errors)) = result else {
            panic!("expected configuration failure");
        };
        assert_eq!(errors.len(), 3);
    }
}
