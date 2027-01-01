//! Client-side FTS5, vector and hybrid knowledge search.

use coglink_kb_tokenizer::tokenize;
use coglink_protocol::{QueryEmbeddingRequest, QueryEmbeddingResponse};
use coglink_storage_sqlite::{SqliteKnowledgeStore, StoredDocument};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

pub const CRATE_NAME: &str = "coglink-kb-local";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SearchResult {
    pub center_id: String,
    pub title: Option<String>,
    pub content: String,
    pub service: Option<String>,
    pub error_code: Option<String>,
    pub version: Option<String>,
    pub origin: String,
    pub metadata: serde_json::Value,
    pub score: f64,
    pub keyword_score: f64,
    pub vector_score: f64,
    pub vector_distance: Option<f64>,
    pub final_score: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchFilter {
    pub service: Option<String>,
    pub version: Option<String>,
    pub error_code: Option<String>,
}

#[derive(Default)]
pub struct QueryEmbeddingCache {
    entries: BTreeMap<String, (Instant, Vec<f32>)>,
    ttl: Duration,
}

pub struct RemoteQueryEmbeddingClient {
    http: reqwest::Client,
    endpoint: String,
    model: String,
    model_revision: String,
    dimensions: usize,
    timeout: Duration,
    cache: QueryEmbeddingCache,
}

impl RemoteQueryEmbeddingClient {
    pub fn new(
        endpoint: impl Into<String>,
        model: impl Into<String>,
        dimensions: usize,
        ttl: Duration,
        timeout: Duration,
    ) -> Self {
        Self {
            http: reqwest::Client::new(),
            endpoint: endpoint.into(),
            model: model.into(),
            model_revision: "v1".into(),
            dimensions,
            timeout,
            cache: QueryEmbeddingCache::new(ttl),
        }
    }
    pub fn with_model_revision(mut self, revision: impl Into<String>) -> Self {
        self.model_revision = revision.into();
        self
    }
    pub async fn embedding_or_none(&mut self, query: &str) -> Option<Vec<f32>> {
        if let Some((created, embedding)) = self.cache.entries.get(query)
            && created.elapsed() < self.cache.ttl
        {
            return Some(embedding.clone());
        }
        let response = self
            .http
            .post(&self.endpoint)
            .timeout(self.timeout)
            .json(&QueryEmbeddingRequest {
                text: query.to_owned(),
                embedding_model: self.model.clone(),
                embedding_dim: self.dimensions,
            })
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?
            .json::<QueryEmbeddingResponse>()
            .await
            .ok()?;
        if response.embedding_model != self.model
            || response.embedding_model_revision != self.model_revision
            || response.embedding_dim != self.dimensions
            || response.vector_format != "f32le"
        {
            return None;
        }
        let bytes = base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            response.embedding,
        )
        .ok()?;
        let (chunks, remainder) = bytes.as_chunks::<4>();
        if !remainder.is_empty() || chunks.len() != self.dimensions {
            return None;
        }
        let embedding = chunks
            .iter()
            .map(|chunk| f32::from_le_bytes(*chunk))
            .collect::<Vec<_>>();
        self.cache
            .entries
            .insert(query.to_owned(), (Instant::now(), embedding.clone()));
        Some(embedding)
    }
}

impl QueryEmbeddingCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            entries: BTreeMap::new(),
            ttl,
        }
    }
    pub fn get_or_insert_with<F>(&mut self, query: &str, create: F) -> Vec<f32>
    where
        F: FnOnce() -> Vec<f32>,
    {
        let now = Instant::now();
        if let Some((created, embedding)) = self.entries.get(query)
            && now.duration_since(*created) < self.ttl
        {
            return embedding.clone();
        }
        let embedding = create();
        self.entries
            .insert(query.to_owned(), (now, embedding.clone()));
        embedding
    }
}

#[derive(Debug)]
pub enum SearchError {
    Storage(rusqlite::Error),
    InvalidWeights,
    InvalidQueryEmbedding { expected: usize, actual: usize },
}
impl std::fmt::Display for SearchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(error) => write!(formatter, "knowledge storage error: {error}"),
            Self::InvalidWeights => {
                formatter.write_str("search weights must be finite and non-negative")
            }
            Self::InvalidQueryEmbedding { expected, actual } => write!(
                formatter,
                "query embedding dimension mismatch: expected {expected}, got {actual}"
            ),
        }
    }
}
impl std::error::Error for SearchError {}
impl From<rusqlite::Error> for SearchError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage(error)
    }
}

pub struct LocalKnowledgeIndex {
    store: SqliteKnowledgeStore,
    keyword_weight: f64,
    vector_weight: f64,
}

#[derive(Clone, Debug, Deserialize)]
struct SyncSnapshot {
    version: String,
    revision: i64,
    documents: Vec<SyncDocument>,
}

#[derive(Clone, Debug, Deserialize)]
struct SyncDelta {
    version: String,
    from_revision: i64,
    to_revision: i64,
    changes: Vec<SyncDocument>,
}

#[derive(Clone, Debug, Deserialize)]
struct SyncDocument {
    center_id: String,
    title: Option<String>,
    content: String,
    service: Option<String>,
    error_code: Option<String>,
    version: Option<String>,
    metadata: serde_json::Value,
    revision: i64,
    deleted: bool,
    embedding: Option<Vec<f32>>,
}

#[derive(Debug)]
pub enum SyncError {
    Storage(rusqlite::Error),
    Http(reqwest::Error),
    InvalidPayload(String),
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(error) => write!(formatter, "knowledge sync storage error: {error}"),
            Self::Http(error) => write!(formatter, "knowledge sync HTTP error: {error}"),
            Self::InvalidPayload(error) => {
                write!(formatter, "invalid knowledge sync payload: {error}")
            }
        }
    }
}

impl std::error::Error for SyncError {}

impl From<rusqlite::Error> for SyncError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage(error)
    }
}

impl From<reqwest::Error> for SyncError {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error)
    }
}

pub struct KnowledgeSyncClient {
    http: reqwest::Client,
    endpoint: String,
    batch_size: i64,
    retries: usize,
}

impl KnowledgeSyncClient {
    pub fn new(endpoint: impl Into<String>, timeout: Duration) -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(timeout)
                .build()
                .expect("valid knowledge sync HTTP client"),
            endpoint: endpoint.into().trim_end_matches('/').to_owned(),
            batch_size: 1000,
            retries: 2,
        }
    }

    pub fn with_batch_size(mut self, batch_size: i64) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn with_retries(mut self, retries: usize) -> Self {
        self.retries = retries;
        self
    }

    pub async fn synchronize(&self, index: &mut LocalKnowledgeIndex) -> Result<(), SyncError> {
        let current_revision = index.store.revision()?;
        let current_version = index.store.version()?;
        if current_revision == 0 || current_version.is_empty() {
            self.apply_snapshot(index).await?;
        }
        loop {
            let from_revision = index.store.revision()?;
            let delta = self.fetch_delta(from_revision).await?;
            let current_version = index.store.version()?;
            if !current_version.is_empty() && delta.version != current_version {
                self.apply_snapshot(index).await?;
                continue;
            }
            validate_delta(&delta, from_revision)?;
            for document in &delta.changes {
                index.store.upsert(&to_stored_document(document))?;
            }
            if delta.to_revision == from_revision {
                return Ok(());
            }
            index
                .store
                .set_sync_state(delta.to_revision, &delta.version)?;
        }
    }

    async fn apply_snapshot(&self, index: &mut LocalKnowledgeIndex) -> Result<(), SyncError> {
        let snapshot = self.fetch_snapshot().await?;
        index.store.reset_center_for_snapshot()?;
        for document in &snapshot.documents {
            index.store.upsert(&to_stored_document(document))?;
        }
        index
            .store
            .set_sync_state(snapshot.revision, &snapshot.version)?;
        Ok(())
    }

    async fn fetch_snapshot(&self) -> Result<SyncSnapshot, SyncError> {
        self.request_json("/sync/snapshot", &[]).await
    }

    async fn fetch_delta(&self, from_revision: i64) -> Result<SyncDelta, SyncError> {
        let from = from_revision.to_string();
        let limit = self.batch_size.to_string();
        self.request_json(
            "/sync/delta",
            &[("from_revision", from.as_str()), ("limit", limit.as_str())],
        )
        .await
    }

    async fn request_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<T, SyncError> {
        let url = format!("{}{}", self.endpoint, path);
        let mut last_error = None;
        for attempt in 0..=self.retries {
            match self.http.get(&url).query(query).send().await {
                Ok(response) => match response.error_for_status() {
                    Ok(response) => match response.json::<T>().await {
                        Ok(value) => return Ok(value),
                        Err(error) => last_error = Some(SyncError::Http(error)),
                    },
                    Err(error) => last_error = Some(SyncError::Http(error)),
                },
                Err(error) => last_error = Some(SyncError::Http(error)),
            }
            if attempt < self.retries {
                tokio::time::sleep(Duration::from_millis(50 * (attempt as u64 + 1))).await;
            }
        }
        Err(last_error.unwrap_or_else(|| SyncError::InvalidPayload("empty HTTP response".into())))
    }
}

fn validate_delta(delta: &SyncDelta, current_revision: i64) -> Result<(), SyncError> {
    if delta.version.is_empty()
        || delta.from_revision != current_revision
        || delta.to_revision < current_revision
    {
        return Err(SyncError::InvalidPayload(
            "invalid delta range or version".into(),
        ));
    }
    let mut expected = current_revision + 1;
    for change in &delta.changes {
        if change.revision != expected {
            return Err(SyncError::InvalidPayload(format!(
                "revision gap, expected {expected}, got {}",
                change.revision
            )));
        }
        expected += 1;
    }
    if delta.to_revision != current_revision && delta.to_revision != expected - 1 {
        return Err(SyncError::InvalidPayload(
            "delta cursor does not match changes".into(),
        ));
    }
    Ok(())
}

fn to_stored_document(document: &SyncDocument) -> StoredDocument {
    StoredDocument {
        center_id: document.center_id.clone(),
        title: document.title.clone(),
        content: document.content.clone(),
        service: document.service.clone(),
        error_code: document.error_code.clone(),
        version: document.version.clone(),
        metadata: document.metadata.clone(),
        title_tokens: document.title.as_deref().map(tokenize).unwrap_or_default(),
        content_tokens: tokenize(&document.content),
        service_tokens: document
            .service
            .as_deref()
            .map(tokenize)
            .unwrap_or_default(),
        error_code_tokens: document
            .error_code
            .as_deref()
            .map(tokenize)
            .unwrap_or_default(),
        revision: document.revision,
        deleted: document.deleted,
        origin: "center".into(),
        embedding: document.embedding.clone(),
    }
}

impl LocalKnowledgeIndex {
    pub fn open(
        path: impl AsRef<std::path::Path>,
        keyword_weight: f64,
        vector_weight: f64,
    ) -> Result<Self, SearchError> {
        if !valid_weight(keyword_weight)
            || !valid_weight(vector_weight)
            || keyword_weight + vector_weight <= 0.0
        {
            return Err(SearchError::InvalidWeights);
        }
        Ok(Self {
            store: SqliteKnowledgeStore::open(path)?,
            keyword_weight,
            vector_weight,
        })
    }
    pub fn open_in_memory(keyword_weight: f64, vector_weight: f64) -> Result<Self, SearchError> {
        if !valid_weight(keyword_weight)
            || !valid_weight(vector_weight)
            || keyword_weight + vector_weight <= 0.0
        {
            return Err(SearchError::InvalidWeights);
        }
        Ok(Self {
            store: SqliteKnowledgeStore::open_in_memory()?,
            keyword_weight,
            vector_weight,
        })
    }
    pub fn store(&self) -> &SqliteKnowledgeStore {
        &self.store
    }
    pub fn store_mut(&mut self) -> &mut SqliteKnowledgeStore {
        &mut self.store
    }
    pub fn apply(&mut self, document: &StoredDocument) -> Result<(), SearchError> {
        self.store.upsert(document).map_err(Into::into)
    }
    pub async fn search_remote(
        &self,
        client: &mut RemoteQueryEmbeddingClient,
        query: &str,
        limit: usize,
        filter: &SearchFilter,
    ) -> Result<Vec<SearchResult>, SearchError> {
        let embedding = client.embedding_or_none(query).await;
        self.search_with_filter(query, embedding.as_deref(), limit, filter)
    }
    pub fn search(
        &self,
        query: &str,
        query_embedding: Option<&[f32]>,
        limit: usize,
    ) -> Result<Vec<SearchResult>, SearchError> {
        self.search_with_filter(query, query_embedding, limit, &SearchFilter::default())
    }
    pub fn search_with_filter(
        &self,
        query: &str,
        query_embedding: Option<&[f32]>,
        limit: usize,
        filter: &SearchFilter,
    ) -> Result<Vec<SearchResult>, SearchError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        if let Some(query_embedding) = query_embedding
            && let Some(expected) = self.store.embedding_dimension()?
            && query_embedding.len() != expected
        {
            return Err(SearchError::InvalidQueryEmbedding {
                expected,
                actual: query_embedding.len(),
            });
        }
        let keyword_hits = self
            .store
            .keyword_search(&tokenize(query), limit.saturating_mul(4))?;
        let max_keyword = keyword_hits
            .iter()
            .map(|hit| hit.rank)
            .fold(0.0_f64, f64::max);
        let mut scores = BTreeMap::<String, (f64, f64, bool)>::new();
        for hit in keyword_hits {
            let Some(document) = self.store.get(&hit.center_id)? else {
                continue;
            };
            if !matches_filter(&document, filter) {
                continue;
            }
            scores.insert(
                hit.center_id,
                (
                    if max_keyword > 0.0 {
                        hit.rank / max_keyword
                    } else {
                        0.0
                    },
                    0.0,
                    false,
                ),
            );
        }
        if let Some(query_embedding) = query_embedding {
            for (id, embedding) in self.store.vector_candidates()? {
                let Some(document) = self.store.get(&id)? else {
                    continue;
                };
                if !matches_filter(&document, filter) {
                    continue;
                }
                let vector_score = cosine_similarity(query_embedding, &embedding);
                let entry = scores.entry(id).or_insert((0.0, 0.0, false));
                entry.1 = vector_score;
                entry.2 = true;
            }
        }
        let divisor = self.keyword_weight + self.vector_weight;
        let mut results = scores
            .into_iter()
            .filter_map(|(center_id, (keyword_score, vector_score, has_vector))| {
                let document = self.store.get(&center_id).ok()??;
                let final_score = (self.keyword_weight * keyword_score
                    + self.vector_weight * vector_score)
                    / divisor;
                Some(SearchResult {
                    center_id,
                    title: document.title,
                    content: document.content,
                    service: document.service,
                    error_code: document.error_code,
                    version: document.version,
                    origin: document.origin,
                    metadata: document.metadata,
                    score: final_score,
                    keyword_score,
                    vector_score,
                    vector_distance: query_embedding
                        .filter(|_| has_vector)
                        .map(|_| 1.0 - vector_score),
                    final_score,
                })
            })
            .collect::<Vec<_>>();
        results.sort_by(|left, right| {
            right
                .final_score
                .total_cmp(&left.final_score)
                .then_with(|| left.center_id.cmp(&right.center_id))
        });
        results.truncate(limit);
        Ok(results)
    }
}

fn matches_filter(document: &StoredDocument, filter: &SearchFilter) -> bool {
    filter
        .service
        .as_deref()
        .is_none_or(|value| document.service.as_deref() == Some(value))
        && filter
            .version
            .as_deref()
            .is_none_or(|value| document.version.as_deref() == Some(value))
        && filter
            .error_code
            .as_deref()
            .is_none_or(|value| document.error_code.as_deref() == Some(value))
}

fn valid_weight(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

pub fn cosine_similarity(left: &[f32], right: &[f32]) -> f64 {
    if left.is_empty() || left.len() != right.len() {
        return 0.0;
    }
    let (mut dot, mut left_norm, mut right_norm) = (0.0_f64, 0.0_f64, 0.0_f64);
    for (&a, &b) in left.iter().zip(right) {
        let (a, b) = (a as f64, b as f64);
        dot += a * b;
        left_norm += a * a;
        right_norm += b * b;
    }
    if left_norm == 0.0 || right_norm == 0.0 {
        0.0
    } else {
        (dot / (left_norm.sqrt() * right_norm.sqrt())).max(0.0)
    }
}

/// A deterministic local fallback used when no remote embedding service is configured.
pub fn hash_embedding(text: &str, dimensions: usize) -> Vec<f32> {
    let mut result = vec![0.0; dimensions];
    if dimensions == 0 {
        return result;
    }
    for token in tokenize(text).split_whitespace() {
        let hash = token.bytes().fold(0_u64, |value, byte| {
            value.wrapping_mul(31).wrapping_add(byte as u64)
        });
        result[(hash as usize) % dimensions] += 1.0;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    fn document(id: &str, embedding: Vec<f32>) -> StoredDocument {
        StoredDocument {
            center_id: id.into(),
            title: Some(id.into()),
            content: id.into(),
            service: None,
            error_code: None,
            version: None,
            metadata: serde_json::json!({}),
            title_tokens: tokenize(id),
            content_tokens: tokenize(id),
            service_tokens: String::new(),
            error_code_tokens: String::new(),
            revision: 1,
            deleted: false,
            origin: "center".into(),
            embedding: Some(embedding),
        }
    }
    #[test]
    fn hybrid_search_combines_keyword_and_vector_scores() {
        let mut index = LocalKnowledgeIndex::open_in_memory(0.6, 0.4).unwrap();
        index.apply(&document("队列", vec![1.0, 0.0])).unwrap();
        index.apply(&document("网络", vec![0.0, 1.0])).unwrap();
        let results = index.search("队列", Some(&[0.0, 1.0]), 2).unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].center_id, "队列");
        assert!(results[0].keyword_score > 0.0 && results[0].vector_score < 1.0);
        assert_eq!(results[0].metadata, serde_json::json!({}));
        assert_eq!(results[0].vector_distance, Some(1.0));
    }
    #[test]
    fn cosine_rejects_dimension_mismatch() {
        assert_eq!(cosine_similarity(&[1.0], &[1.0, 0.0]), 0.0);
    }

    #[test]
    fn search_rejects_query_embedding_dimension_mismatch() {
        let mut index = LocalKnowledgeIndex::open_in_memory(0.6, 0.4).unwrap();
        index.apply(&document("队列", vec![1.0, 0.0])).unwrap();
        assert!(matches!(
            index.search("队列", Some(&[1.0, 0.0, 0.0]), 1),
            Err(SearchError::InvalidQueryEmbedding {
                expected: 2,
                actual: 3
            })
        ));
    }

    #[test]
    fn local_documents_have_no_vector_distance() {
        let mut index = LocalKnowledgeIndex::open_in_memory(0.6, 0.4).unwrap();
        let mut local = document("local", vec![1.0, 0.0]);
        local.origin = "local".into();
        index.apply(&local).unwrap();
        let results = index.search("local", Some(&[1.0, 0.0]), 1).unwrap();
        assert_eq!(results[0].origin, "local");
        assert_eq!(results[0].vector_distance, None);
    }

    #[test]
    fn sync_delta_requires_contiguous_revisions() {
        let delta = SyncDelta {
            version: "site".into(),
            from_revision: 2,
            to_revision: 4,
            changes: vec![SyncDocument {
                center_id: "doc".into(),
                title: None,
                content: "content".into(),
                service: None,
                error_code: None,
                version: None,
                metadata: serde_json::json!({}),
                revision: 4,
                deleted: false,
                embedding: None,
            }],
        };
        assert!(validate_delta(&delta, 2).is_err());
    }
}
