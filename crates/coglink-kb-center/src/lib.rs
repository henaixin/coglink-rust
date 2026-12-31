//! Center knowledge records and resumable snapshot/delta synchronization.

use coglink_kb_tokenizer::tokenize;
use coglink_storage_pg::{KnowledgeChunk, PgStorage};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const CRATE_NAME: &str = "coglink-kb-center";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KnowledgeDocument {
    pub center_id: String,
    pub title: Option<String>,
    pub content: String,
    pub service: Option<String>,
    pub error_code: Option<String>,
    pub version: Option<String>,
    pub metadata: Value,
    pub revision: i64,
    pub deleted: bool,
    pub embedding: Option<Vec<f32>>,
    #[serde(default)]
    pub embedding_model: Option<String>,
    #[serde(default)]
    pub embedding_model_revision: Option<String>,
    #[serde(default)]
    pub vector_format: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncSnapshot {
    pub version: String,
    pub revision: i64,
    pub documents: Vec<KnowledgeDocument>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncDelta {
    pub version: String,
    pub from_revision: i64,
    pub to_revision: i64,
    pub changes: Vec<KnowledgeDocument>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncError {
    RevisionGap { expected: i64, actual: i64 },
    InvalidRange,
    EmptyVersion,
    InvalidEmbedding { expected: usize, actual: usize },
}
impl std::fmt::Display for SyncError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RevisionGap { expected, actual } => write!(
                formatter,
                "sync revision gap: expected {expected}, got {actual}"
            ),
            Self::InvalidRange => formatter.write_str("sync range is invalid"),
            Self::EmptyVersion => formatter.write_str("sync version is empty"),
            Self::InvalidEmbedding { expected, actual } => write!(
                formatter,
                "embedding dimension mismatch: expected {expected}, got {actual}"
            ),
        }
    }
}
impl std::error::Error for SyncError {}

impl KnowledgeDocument {
    pub fn tokenized(&self) -> TokenizedDocument {
        TokenizedDocument {
            document: self.clone(),
            title_tokens: self.title.as_deref().map(tokenize).unwrap_or_default(),
            content_tokens: tokenize(&self.content),
            service_tokens: self.service.as_deref().map(tokenize).unwrap_or_default(),
            error_code_tokens: self.error_code.as_deref().map(tokenize).unwrap_or_default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TokenizedDocument {
    pub document: KnowledgeDocument,
    pub title_tokens: String,
    pub content_tokens: String,
    pub service_tokens: String,
    pub error_code_tokens: String,
}

#[derive(Clone)]
pub struct CenterKnowledge {
    storage: PgStorage,
    version: String,
    embedding_dimension: usize,
    embedding_model: String,
    embedding_model_revision: String,
    vector_format: String,
}

impl CenterKnowledge {
    pub fn new(storage: PgStorage, version: impl Into<String>) -> Self {
        Self {
            storage,
            version: version.into(),
            embedding_dimension: 1536,
            embedding_model: "coglink-embedding".into(),
            embedding_model_revision: "v1".into(),
            vector_format: "f32le".into(),
        }
    }
    pub fn new_with_embedding_dimension(
        storage: PgStorage,
        version: impl Into<String>,
        embedding_dimension: usize,
    ) -> Self {
        let mut center = Self::new(storage, version);
        center.embedding_dimension = embedding_dimension;
        center
    }
    pub fn with_embedding_config(
        mut self,
        model: impl Into<String>,
        model_revision: impl Into<String>,
        vector_format: impl Into<String>,
    ) -> Self {
        self.embedding_model = model.into();
        self.embedding_model_revision = model_revision.into();
        self.vector_format = vector_format.into();
        self
    }
    pub async fn upsert(&self, document: &KnowledgeDocument) -> Result<(), sqlx::Error> {
        if let Some(embedding) = document.embedding.as_deref()
            && embedding.len() != self.embedding_dimension
        {
            return Err(sqlx::Error::Protocol(format!(
                "embedding dimension mismatch: expected {}, got {}",
                self.embedding_dimension,
                embedding.len()
            )));
        }
        if document
            .embedding
            .as_deref()
            .is_some_and(|embedding| embedding.is_empty())
        {
            return Err(sqlx::Error::Protocol(
                "embedding dimension must be positive".into(),
            ));
        }
        if document.embedding.is_some() {
            let fields = [
                (
                    "embedding_model",
                    document.embedding_model.as_deref(),
                    self.embedding_model.as_str(),
                ),
                (
                    "embedding_model_revision",
                    document.embedding_model_revision.as_deref(),
                    self.embedding_model_revision.as_str(),
                ),
                (
                    "vector_format",
                    document.vector_format.as_deref(),
                    self.vector_format.as_str(),
                ),
            ];
            for (name, actual, expected) in fields {
                if actual != Some(expected) {
                    return Err(sqlx::Error::Protocol(format!(
                        "{name} mismatch: expected {expected}"
                    )));
                }
            }
        }
        let tokenized = document.tokenized();
        let embedding = document.embedding.as_deref().map(encode_f32);
        let mut metadata = document.metadata.clone();
        if document.embedding.is_some()
            && let Some(object) = metadata.as_object_mut()
        {
            object.insert(
                "embedding_model".into(),
                Value::String(document.embedding_model.clone().unwrap_or_default()),
            );
            object.insert(
                "embedding_model_revision".into(),
                Value::String(
                    document
                        .embedding_model_revision
                        .clone()
                        .unwrap_or_default(),
                ),
            );
            object.insert(
                "vector_format".into(),
                Value::String(document.vector_format.clone().unwrap_or_default()),
            );
        }
        let chunk = KnowledgeChunk {
            center_id: document.center_id.clone(),
            title: document.title.clone(),
            content: document.content.clone(),
            service: document.service.clone(),
            error_code: document.error_code.clone(),
            version: document.version.clone(),
            metadata,
            title_tokens: tokenized.title_tokens,
            content_tokens: tokenized.content_tokens,
            service_tokens: tokenized.service_tokens,
            error_code_tokens: tokenized.error_code_tokens,
            revision: document.revision,
            deleted: document.deleted,
            embedding: embedding.clone(),
            embedding_sha256: embedding
                .as_deref()
                .map(sha256)
                .map(|bytes| bytes.iter().map(|byte| format!("{byte:02x}")).collect()),
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };
        self.storage.knowledge().upsert_chunk(&chunk).await
    }
    pub async fn snapshot(&self) -> Result<SyncSnapshot, sqlx::Error> {
        let documents = self
            .storage
            .knowledge()
            .snapshot()
            .await?
            .into_iter()
            .map(document_from_chunk)
            .collect::<Vec<_>>();
        let revision = documents
            .iter()
            .map(|document| document.revision)
            .max()
            .unwrap_or(0);
        Ok(SyncSnapshot {
            version: self.version.clone(),
            revision,
            documents,
        })
    }
    pub async fn delta(&self, from_revision: i64, limit: i64) -> Result<SyncDelta, sqlx::Error> {
        let payloads = self
            .storage
            .knowledge()
            .changes_since(from_revision, limit)
            .await?;
        let changes = payloads
            .into_iter()
            .map(|payload| {
                serde_json::from_value::<KnowledgeChunk>(payload)
                    .map(document_from_chunk)
                    .map_err(|error| {
                        sqlx::Error::Protocol(format!("invalid knowledge delta payload: {error}"))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let to_revision = changes
            .iter()
            .map(|document| document.revision)
            .max()
            .unwrap_or(from_revision);
        Ok(SyncDelta {
            version: self.version.clone(),
            from_revision,
            to_revision,
            changes,
        })
    }
    pub fn storage(&self) -> &PgStorage {
        &self.storage
    }
}

pub fn validate_delta(delta: &SyncDelta, current_revision: i64) -> Result<(), SyncError> {
    if delta.version.is_empty() {
        return Err(SyncError::EmptyVersion);
    }
    if delta.from_revision != current_revision || delta.to_revision < delta.from_revision {
        return Err(SyncError::InvalidRange);
    }
    let mut expected = current_revision + 1;
    for change in &delta.changes {
        if change.revision != expected {
            return Err(SyncError::RevisionGap {
                expected,
                actual: change.revision,
            });
        }
        expected += 1;
    }
    if delta.to_revision != current_revision && expected - 1 != delta.to_revision {
        return Err(SyncError::InvalidRange);
    }
    Ok(())
}

fn document_from_chunk(chunk: KnowledgeChunk) -> KnowledgeDocument {
    let metadata = chunk.metadata.clone();
    KnowledgeDocument {
        center_id: chunk.center_id,
        title: chunk.title,
        content: chunk.content,
        service: chunk.service,
        error_code: chunk.error_code,
        version: chunk.version,
        metadata,
        revision: chunk.revision,
        deleted: chunk.deleted,
        embedding: chunk.embedding.as_deref().map(decode_f32),
        embedding_model: chunk
            .metadata
            .get("embedding_model")
            .and_then(Value::as_str)
            .map(str::to_owned),
        embedding_model_revision: chunk
            .metadata
            .get("embedding_model_revision")
            .and_then(Value::as_str)
            .map(str::to_owned),
        vector_format: chunk
            .metadata
            .get("vector_format")
            .and_then(Value::as_str)
            .map(str::to_owned),
    }
}
pub fn encode_f32(values: &[f32]) -> Vec<u8> {
    values
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect()
}
pub fn decode_f32(bytes: &[u8]) -> Vec<f32> {
    let (chunks, _) = bytes.as_chunks::<4>();
    chunks
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect()
}
fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn change(revision: i64) -> KnowledgeDocument {
        KnowledgeDocument {
            center_id: revision.to_string(),
            title: None,
            content: "内容".into(),
            service: None,
            error_code: None,
            version: Some("v1".into()),
            metadata: serde_json::json!({}),
            revision,
            deleted: false,
            embedding: Some(vec![1.0, 0.5]),
            embedding_model: None,
            embedding_model_revision: None,
            vector_format: None,
        }
    }
    #[test]
    fn tokenizes_records_with_the_shared_versioned_tokenizer() {
        assert_eq!(change(1).tokenized().content_tokens, "内 容");
        assert_eq!(coglink_kb_tokenizer::TOKENIZER_VERSION, "fts5-cjk-v1");
    }
    #[test]
    fn validates_resumable_delta_and_rejects_gaps() {
        let delta = SyncDelta {
            version: "v1".into(),
            from_revision: 3,
            to_revision: 5,
            changes: vec![change(4), change(5)],
        };
        assert!(validate_delta(&delta, 3).is_ok());
        let mut broken = delta;
        broken.changes[0].revision = 5;
        assert!(matches!(
            validate_delta(&broken, 3),
            Err(SyncError::RevisionGap { .. })
        ));
    }
    #[test]
    fn empty_delta_keeps_cursor() {
        let delta = SyncDelta {
            version: "v1".into(),
            from_revision: 4,
            to_revision: 4,
            changes: vec![],
        };
        assert!(validate_delta(&delta, 4).is_ok());
    }
}
