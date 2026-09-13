#![doc = include_str!("../README.md")]

#[cfg(feature = "ort")]
mod provider;

#[cfg(feature = "ort")]
pub use fastembed::EmbeddingModel;
#[cfg(feature = "ort")]
pub use provider::{FastEmbedError, FastEmbedProvider, FastEmbedProviderBuilder};
