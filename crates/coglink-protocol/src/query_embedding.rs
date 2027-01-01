use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryEmbeddingRequest {
    pub text: String,
    pub embedding_model: String,
    pub embedding_dim: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryEmbeddingResponse {
    pub embedding_model: String,
    pub embedding_model_revision: String,
    pub embedding_dim: usize,
    pub vector_format: String,
    pub embedding: String,
}
