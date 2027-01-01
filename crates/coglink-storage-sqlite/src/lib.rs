//! SQLite persistence for the Client knowledge index.

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Once;

pub const CRATE_NAME: &str = "coglink-storage-sqlite";
const TOKENIZER_VERSION: &str = "fts5-cjk-v1";
const VECTOR_FORMAT: &str = "f32le";
const SQLITE_VEC_VERSION: &str = "v0.1.9";
static SQLITE_VEC_REGISTERED: Once = Once::new();

fn register_sqlite_vec() {
    SQLITE_VEC_REGISTERED.call_once(|| {
        #[allow(unsafe_code, clippy::missing_transmute_annotations)]
        unsafe {
            rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
                sqlite_vec::sqlite3_vec_init as *const (),
            )));
        }
    });
}
const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS knowledge_documents (
    center_id TEXT PRIMARY KEY, title TEXT, content TEXT NOT NULL, service TEXT,
    error_code TEXT, version TEXT, metadata TEXT NOT NULL DEFAULT '{}',
    title_tokens TEXT NOT NULL DEFAULT '', content_tokens TEXT NOT NULL DEFAULT '',
    service_tokens TEXT NOT NULL DEFAULT '', error_code_tokens TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
    origin TEXT NOT NULL DEFAULT 'center',
    embedding BLOB, embedding_sha256 TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_knowledge_documents_revision ON knowledge_documents(revision);
CREATE VIRTUAL TABLE IF NOT EXISTS knowledge_fts USING fts5(
    center_id UNINDEXED, title, content, service, error_code, tokenize = 'unicode61'
);
CREATE TABLE IF NOT EXISTS knowledge_vec (
    center_id TEXT PRIMARY KEY REFERENCES knowledge_documents(center_id) ON DELETE CASCADE,
    embedding BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS knowledge_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS knowledge_sync_state (
    id INTEGER PRIMARY KEY CHECK (id = 1), revision INTEGER NOT NULL DEFAULT 0,
    version TEXT NOT NULL DEFAULT ''
);
INSERT OR IGNORE INTO knowledge_sync_state(id) VALUES (1);
"#;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredDocument {
    pub center_id: String,
    pub title: Option<String>,
    pub content: String,
    pub service: Option<String>,
    pub error_code: Option<String>,
    pub version: Option<String>,
    pub metadata: Value,
    pub title_tokens: String,
    pub content_tokens: String,
    pub service_tokens: String,
    pub error_code_tokens: String,
    pub revision: i64,
    pub deleted: bool,
    #[serde(default = "default_origin")]
    pub origin: String,
    pub embedding: Option<Vec<f32>>,
}

fn default_origin() -> String {
    "center".into()
}

#[derive(Clone, Debug, PartialEq)]
pub struct KeywordHit {
    pub center_id: String,
    pub rank: f64,
}

pub struct SqliteKnowledgeStore {
    connection: Connection,
    vector_index_usable: bool,
}

impl SqliteKnowledgeStore {
    pub fn open(path: impl AsRef<std::path::Path>) -> rusqlite::Result<Self> {
        register_sqlite_vec();
        Self::from_connection(Connection::open(path)?)
    }
    pub fn open_in_memory() -> rusqlite::Result<Self> {
        register_sqlite_vec();
        Self::from_connection(Connection::open_in_memory()?)
    }
    pub fn from_connection(connection: Connection) -> rusqlite::Result<Self> {
        register_sqlite_vec();
        connection.execute_batch(SCHEMA)?;
        let _ = connection.execute(
            "ALTER TABLE knowledge_documents ADD COLUMN origin TEXT NOT NULL DEFAULT 'center'",
            [],
        );
        for (key, value) in [
            ("tokenizer", TOKENIZER_VERSION),
            ("model", "coglink-embedding"),
            ("model_revision", "v1"),
            ("vector_format", VECTOR_FORMAT),
            ("sqlite_vec_version", SQLITE_VEC_VERSION),
            ("index_schema_version", "knowledge-v2"),
        ] {
            connection.execute(
                "INSERT OR IGNORE INTO knowledge_meta(key,value) VALUES (?1,?2)",
                params![key, value],
            )?;
        }
        let actual_vec_version: String =
            connection.query_row("SELECT vec_version()", [], |row| row.get(0))?;
        connection.execute(
            "UPDATE knowledge_meta SET value = ?1 WHERE key = 'sqlite_vec_version' AND value = 'unavailable'",
            params![actual_vec_version],
        )?;
        let tokenizer_compatible = meta_value(&connection, "tokenizer")? == TOKENIZER_VERSION;
        let model_compatible = meta_value(&connection, "model")? == "coglink-embedding"
            && meta_value(&connection, "model_revision")? == "v1";
        let dimension_compatible = connection
            .query_row(
                "SELECT value FROM knowledge_meta WHERE key = 'embedding_dim'",
                [],
                |row| row.get::<_, String>(0),
            )
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .is_none_or(|dimension| {
                connection
                    .query_row(
                        "SELECT sql FROM sqlite_master WHERE name = 'knowledge_vec'",
                        [],
                        |row| row.get::<_, String>(0),
                    )
                    .map(|sql| sql.contains(&format!("float[{dimension}]")))
                    .unwrap_or(false)
            });
        let compatible = [
            ("tokenizer", TOKENIZER_VERSION),
            ("vector_format", VECTOR_FORMAT),
            ("sqlite_vec_version", SQLITE_VEC_VERSION),
            ("model", "coglink-embedding"),
            ("model_revision", "v1"),
            ("index_schema_version", "knowledge-v2"),
        ]
        .into_iter()
        .all(|(key, expected)| {
            connection
                .query_row(
                    "SELECT value FROM knowledge_meta WHERE key = ?1",
                    params![key],
                    |row| row.get::<_, String>(0),
                )
                .map(|value| value == expected)
                .unwrap_or(false)
        }) && dimension_compatible;
        let mut store = Self {
            connection,
            vector_index_usable: compatible,
        };
        if !tokenizer_compatible {
            store.reset_fts_and_sync_state()?;
        }
        if !model_compatible {
            store.invalidate_embeddings_and_sync_state()?;
        } else if !compatible {
            store.rebuild_vector_index()?;
        }
        Ok(store)
    }
    pub fn revision(&self) -> rusqlite::Result<i64> {
        self.connection.query_row(
            "SELECT revision FROM knowledge_sync_state WHERE id = 1",
            [],
            |row| row.get(0),
        )
    }
    pub fn version(&self) -> rusqlite::Result<String> {
        self.connection.query_row(
            "SELECT version FROM knowledge_sync_state WHERE id = 1",
            [],
            |row| row.get(0),
        )
    }
    pub fn document_count(&self) -> rusqlite::Result<i64> {
        self.connection.query_row(
            "SELECT COUNT(*) FROM knowledge_documents WHERE deleted = 0",
            [],
            |row| row.get(0),
        )
    }
    pub fn documents_by_origin(&self, origin: &str) -> rusqlite::Result<Vec<StoredDocument>> {
        let mut statement = self.connection.prepare(
            "SELECT center_id,title,content,service,error_code,version,metadata,title_tokens,content_tokens,service_tokens,error_code_tokens,revision,deleted,origin,embedding FROM knowledge_documents WHERE origin = ?1",
        )?;
        statement
            .query_map(params![origin], read_document)?
            .collect()
    }
    pub fn set_sync_state(&self, revision: i64, version: &str) -> rusqlite::Result<()> {
        let indexed_revision: i64 = self.connection.query_row(
            "SELECT COALESCE(MAX(revision), 0) FROM knowledge_documents",
            [],
            |row| row.get(0),
        )?;
        if revision > indexed_revision {
            return Err(rusqlite::Error::InvalidParameterName(
                "sync revision is ahead of indexed documents".into(),
            ));
        }
        self.connection.execute(
            "UPDATE knowledge_sync_state SET revision = ?1, version = ?2 WHERE id = 1 AND revision <= ?1",
            params![revision, version],
        )?;
        Ok(())
    }
    pub fn reset_for_snapshot(&mut self) -> rusqlite::Result<()> {
        let transaction = self.connection.transaction()?;
        transaction.execute("DELETE FROM knowledge_fts", [])?;
        transaction.execute("DELETE FROM knowledge_vec", [])?;
        transaction.execute("DELETE FROM knowledge_documents", [])?;
        transaction.execute(
            "UPDATE knowledge_sync_state SET revision = 0, version = '' WHERE id = 1",
            [],
        )?;
        transaction.commit()
    }
    pub fn reset_center_for_snapshot(&mut self) -> rusqlite::Result<()> {
        let transaction = self.connection.transaction()?;
        transaction.execute("DELETE FROM knowledge_fts WHERE center_id IN (SELECT center_id FROM knowledge_documents WHERE origin = 'center')", [])?;
        transaction.execute("DELETE FROM knowledge_vec WHERE center_id IN (SELECT center_id FROM knowledge_documents WHERE origin = 'center')", [])?;
        transaction.execute(
            "DELETE FROM knowledge_documents WHERE origin = 'center'",
            [],
        )?;
        transaction.execute(
            "UPDATE knowledge_sync_state SET revision = 0, version = '' WHERE id = 1",
            [],
        )?;
        transaction.commit()
    }
    pub fn remove_local_documents(&mut self) -> rusqlite::Result<()> {
        let transaction = self.connection.transaction()?;
        transaction.execute("DELETE FROM knowledge_fts WHERE center_id IN (SELECT center_id FROM knowledge_documents WHERE origin = 'local')", [])?;
        transaction.execute("DELETE FROM knowledge_documents WHERE origin = 'local'", [])?;
        transaction.commit()
    }
    pub fn remove_document(&mut self, center_id: &str) -> rusqlite::Result<()> {
        let transaction = self.connection.transaction()?;
        transaction.execute(
            "DELETE FROM knowledge_fts WHERE center_id = ?1",
            params![center_id],
        )?;
        transaction.execute(
            "DELETE FROM knowledge_vec WHERE center_id = ?1",
            params![center_id],
        )?;
        transaction.execute(
            "DELETE FROM knowledge_documents WHERE center_id = ?1",
            params![center_id],
        )?;
        transaction.commit()
    }
    pub fn embedding_dimension(&self) -> rusqlite::Result<Option<usize>> {
        self.connection
            .query_row(
                "SELECT value FROM knowledge_meta WHERE key = 'embedding_dim'",
                [],
                |row| row.get::<_, String>(0).map(|value| value.parse().ok()),
            )
            .optional()
            .map(|value| value.flatten())
    }
    pub fn upsert(&mut self, document: &StoredDocument) -> rusqlite::Result<()> {
        if let Some(current) = self.get(&document.center_id)?
            && document.revision <= current.revision
        {
            return Ok(());
        }
        self.validate_embedding(document.embedding.as_deref())?;
        if let Some(embedding) = document.embedding.as_deref() {
            self.ensure_vector_table(embedding.len())?;
        }
        let virtual_table = self.vector_table_is_virtual()?;
        let transaction = self.connection.transaction()?;
        transaction.execute(
            "INSERT INTO knowledge_documents
             (center_id,title,content,service,error_code,version,metadata,title_tokens,content_tokens,
              service_tokens,error_code_tokens,revision,deleted,origin,embedding,embedding_sha256)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)
             ON CONFLICT(center_id) DO UPDATE SET title=excluded.title, content=excluded.content,
              service=excluded.service, error_code=excluded.error_code, version=excluded.version,
              metadata=excluded.metadata, title_tokens=excluded.title_tokens,
              content_tokens=excluded.content_tokens, service_tokens=excluded.service_tokens,
              error_code_tokens=excluded.error_code_tokens, revision=excluded.revision,
              deleted=excluded.deleted, origin=excluded.origin, embedding=excluded.embedding,
              embedding_sha256=excluded.embedding_sha256",
            params![document.center_id, document.title, document.content, document.service,
                document.error_code, document.version, document.metadata.to_string(),
                document.title_tokens, document.content_tokens, document.service_tokens,
                document.error_code_tokens, document.revision, document.deleted as i32,
                document.origin, document.embedding.as_deref().map(encode_f32), embedding_sha256(document.embedding.as_deref())],
        )?;
        transaction.execute(
            "DELETE FROM knowledge_fts WHERE center_id = ?1",
            params![document.center_id],
        )?;
        transaction.execute(
            "DELETE FROM knowledge_vec WHERE center_id = ?1",
            params![document.center_id],
        )?;
        if !document.deleted {
            transaction.execute("INSERT INTO knowledge_fts(center_id,title,content,service,error_code) VALUES (?1,?2,?3,?4,?5)",
                params![document.center_id, document.title_tokens, document.content_tokens, document.service_tokens, document.error_code_tokens])?;
            if self.vector_index_usable
                && document.origin == "center"
                && let Some(embedding) = &document.embedding
            {
                let encoded_embedding = encode_f32(embedding);
                if virtual_table {
                    transaction.execute(
                        "INSERT INTO knowledge_vec(embedding,center_id) VALUES (?1,?2)",
                        params![&encoded_embedding, &document.center_id],
                    )?;
                } else {
                    transaction.execute(
                        "INSERT INTO knowledge_vec(center_id,embedding) VALUES (?1,?2)",
                        params![&document.center_id, &encoded_embedding],
                    )?;
                }
            }
        }
        transaction.execute(
            "UPDATE knowledge_sync_state SET revision = ?1 WHERE id = 1 AND revision < ?1",
            params![document.revision],
        )?;
        transaction.commit()
    }
    pub fn get(&self, center_id: &str) -> rusqlite::Result<Option<StoredDocument>> {
        self.connection.query_row("SELECT center_id,title,content,service,error_code,version,metadata,title_tokens,content_tokens,service_tokens,error_code_tokens,revision,deleted,origin,embedding FROM knowledge_documents WHERE center_id = ?1", params![center_id], read_document).optional()
    }
    pub fn keyword_search(&self, query: &str, limit: usize) -> rusqlite::Result<Vec<KeywordHit>> {
        let terms = query
            .split_whitespace()
            .map(|term| format!("\"{}\"", term.replace('"', "")))
            .collect::<Vec<_>>()
            .join(" AND ");
        if terms.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let mut statement = self.connection.prepare("SELECT center_id, bm25(knowledge_fts) AS rank FROM knowledge_fts JOIN knowledge_documents USING(center_id) WHERE knowledge_fts MATCH ?1 AND deleted = 0 ORDER BY rank LIMIT ?2")?;
        statement
            .query_map(params![terms, limit as i64], |row| {
                Ok(KeywordHit {
                    center_id: row.get(0)?,
                    rank: (-row.get::<_, f64>(1)?).max(0.0),
                })
            })?
            .collect()
    }
    pub fn vector_candidates(&self) -> rusqlite::Result<Vec<(String, Vec<f32>)>> {
        if !self.vector_index_usable {
            return Ok(Vec::new());
        }
        let mut statement = self.connection.prepare("SELECT knowledge_vec.center_id, knowledge_vec.embedding FROM knowledge_vec JOIN knowledge_documents USING(center_id) WHERE knowledge_documents.deleted = 0 AND knowledge_documents.origin = 'center'")?;
        statement
            .query_map([], |row| {
                let bytes: Vec<u8> = row.get(1)?;
                Ok((row.get(0)?, decode_f32(&bytes)))
            })?
            .collect()
    }

    fn vector_table_is_virtual(&self) -> rusqlite::Result<bool> {
        let sql: Option<String> = self
            .connection
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'knowledge_vec'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        Ok(sql.is_some_and(|value| value.contains("VIRTUAL TABLE")))
    }
    fn ensure_vector_table(&mut self, dimension: usize) -> rusqlite::Result<()> {
        if !self.vector_index_usable {
            return Ok(());
        }
        if self.vector_table_is_virtual()? && self.vector_table_dimension()? == Some(dimension) {
            return Ok(());
        }
        self.rebuild_vector_index_with_dimension(dimension)?;
        Ok(())
    }
    fn rebuild_vector_index(&mut self) -> rusqlite::Result<()> {
        let dimension: Option<usize> = self
            .connection
            .query_row(
                "SELECT value FROM knowledge_meta WHERE key = 'embedding_dim'",
                [],
                |row| row.get::<_, String>(0).map(|value| value.parse().ok()),
            )
            .optional()?
            .flatten();
        if let Some(dimension) = dimension {
            self.rebuild_vector_index_with_dimension(dimension)?;
        }
        self.connection.execute_batch(
            "UPDATE knowledge_meta SET value = 'fts5-cjk-v1' WHERE key = 'tokenizer';
             UPDATE knowledge_meta SET value = 'f32le' WHERE key = 'vector_format';
             UPDATE knowledge_meta SET value = 'v0.1.9' WHERE key = 'sqlite_vec_version';
             UPDATE knowledge_meta SET value = 'coglink-embedding' WHERE key = 'model';
             UPDATE knowledge_meta SET value = 'v1' WHERE key = 'model_revision';
             UPDATE knowledge_meta SET value = 'knowledge-v2' WHERE key = 'index_schema_version';",
        )?;
        self.vector_index_usable = true;
        Ok(())
    }
    fn reset_fts_and_sync_state(&self) -> rusqlite::Result<()> {
        self.connection.execute("DELETE FROM knowledge_fts", [])?;
        self.connection
            .execute("UPDATE knowledge_documents SET revision = 0", [])?;
        self.connection.execute(
            "UPDATE knowledge_sync_state SET revision = 0, version = '' WHERE id = 1",
            [],
        )?;
        Ok(())
    }
    fn invalidate_embeddings_and_sync_state(&mut self) -> rusqlite::Result<()> {
        self.connection.execute(
            "UPDATE knowledge_documents SET embedding = NULL, embedding_sha256 = ''",
            [],
        )?;
        self.connection.execute("DELETE FROM knowledge_vec", [])?;
        self.connection.execute_batch(
            "UPDATE knowledge_meta SET value = 'coglink-embedding' WHERE key = 'model';
             UPDATE knowledge_meta SET value = 'v1' WHERE key = 'model_revision';",
        )?;
        self.connection
            .execute("UPDATE knowledge_documents SET revision = 0", [])?;
        self.connection.execute(
            "UPDATE knowledge_sync_state SET revision = 0, version = '' WHERE id = 1",
            [],
        )?;
        self.rebuild_vector_index()?;
        Ok(())
    }
    fn vector_table_dimension(&self) -> rusqlite::Result<Option<usize>> {
        let sql: Option<String> = self
            .connection
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'knowledge_vec'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        Ok(sql.and_then(|value| {
            value
                .split("float[")
                .nth(1)?
                .split(']')
                .next()?
                .parse()
                .ok()
        }))
    }
    fn rebuild_vector_index_with_dimension(&mut self, dimension: usize) -> rusqlite::Result<()> {
        self.connection.execute_batch("DROP TABLE knowledge_vec")?;
        self.connection.execute_batch(&format!(
            "CREATE VIRTUAL TABLE knowledge_vec USING vec0(embedding float[{dimension}], +center_id text)"
        ))?;
        let incompatible_ids = {
            let mut statement = self.connection.prepare(
                "SELECT center_id, embedding FROM knowledge_documents WHERE embedding IS NOT NULL",
            )?;
            statement
                .query_map([], |row| {
                    let bytes: Vec<u8> = row.get(1)?;
                    Ok((row.get::<_, String>(0)?, decode_f32(&bytes).len()))
                })?
                .filter_map(Result::ok)
                .filter(|(_, length)| *length != dimension)
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        };
        for center_id in incompatible_ids {
            self.connection.execute(
                "UPDATE knowledge_documents SET embedding = NULL, embedding_sha256 = '' WHERE center_id = ?1",
                params![center_id],
            )?;
        }
        let mut statement = self.connection.prepare(
            "SELECT center_id, embedding FROM knowledge_documents
             WHERE deleted = 0 AND origin = 'center' AND embedding IS NOT NULL",
        )?;
        let rows = statement
            .query_map([], |row| {
                let bytes: Vec<u8> = row.get(1)?;
                Ok((row.get::<_, String>(0)?, bytes))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (center_id, bytes) in rows {
            if decode_f32(&bytes).len() == dimension {
                self.connection.execute(
                    "INSERT INTO knowledge_vec(embedding,center_id) VALUES (?1,?2)",
                    params![bytes, center_id],
                )?;
            }
        }
        Ok(())
    }
}

fn read_document(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredDocument> {
    let embedding: Option<Vec<u8>> = row.get(14)?;
    Ok(StoredDocument {
        center_id: row.get(0)?,
        title: row.get(1)?,
        content: row.get(2)?,
        service: row.get(3)?,
        error_code: row.get(4)?,
        version: row.get(5)?,
        metadata: serde_json::from_str(&row.get::<_, String>(6)?).unwrap_or(Value::Null),
        title_tokens: row.get(7)?,
        content_tokens: row.get(8)?,
        service_tokens: row.get(9)?,
        error_code_tokens: row.get(10)?,
        revision: row.get(11)?,
        deleted: row.get::<_, i32>(12)? != 0,
        origin: row.get(13)?,
        embedding: embedding.map(|bytes| decode_f32(&bytes)),
    })
}

fn meta_value(connection: &Connection, key: &str) -> rusqlite::Result<String> {
    connection.query_row(
        "SELECT value FROM knowledge_meta WHERE key = ?1",
        params![key],
        |row| row.get(0),
    )
}

impl SqliteKnowledgeStore {
    fn validate_embedding(&self, embedding: Option<&[f32]>) -> rusqlite::Result<()> {
        let Some(embedding) = embedding else {
            return Ok(());
        };
        if embedding.is_empty() {
            return Err(rusqlite::Error::InvalidParameterName(
                "embedding dimension must be positive".into(),
            ));
        }
        let current: Option<String> = self
            .connection
            .query_row(
                "SELECT value FROM knowledge_meta WHERE key = 'embedding_dim'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        match current {
            Some(value) if value != embedding.len().to_string() => Err(
                rusqlite::Error::InvalidParameterName("embedding dimension mismatch".into()),
            ),
            Some(_) => Ok(()),
            None => {
                self.connection.execute(
                    "INSERT INTO knowledge_meta(key,value) VALUES ('embedding_dim',?1)",
                    params![embedding.len().to_string()],
                )?;
                Ok(())
            }
        }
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
pub fn embedding_sha256(values: Option<&[f32]>) -> String {
    let Some(values) = values else {
        return String::new();
    };
    Sha256::digest(encode_f32(values))
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn document(id: &str, revision: i64, embedding: Option<Vec<f32>>) -> StoredDocument {
        StoredDocument {
            center_id: id.into(),
            title: Some("错误码".into()),
            content: "队列满".into(),
            service: Some("edge".into()),
            error_code: Some("e_busy".into()),
            version: None,
            metadata: serde_json::json!({}),
            title_tokens: "错 误 码".into(),
            content_tokens: "队 列 满".into(),
            service_tokens: "edge".into(),
            error_code_tokens: "e_busy".into(),
            revision,
            deleted: false,
            origin: "center".into(),
            embedding,
        }
    }
    #[test]
    fn persists_fts_and_vector_rows_atomically() {
        let mut store = SqliteKnowledgeStore::open_in_memory().unwrap();
        store
            .upsert(&document("a", 1, Some(vec![1.0, 0.0])))
            .unwrap();
        assert_eq!(store.keyword_search("队 列", 10).unwrap()[0].center_id, "a");
        assert_eq!(store.vector_candidates().unwrap()[0].1, vec![1.0, 0.0]);
        let table_sql: String = store
            .connection
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name = 'knowledge_vec'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(table_sql.contains("VIRTUAL TABLE") && table_sql.contains("vec0"));
    }
    #[test]
    fn tombstone_removes_searchable_rows_but_keeps_revisioned_document() {
        let mut store = SqliteKnowledgeStore::open_in_memory().unwrap();
        store.upsert(&document("a", 1, None)).unwrap();
        let mut deleted = document("a", 2, None);
        deleted.deleted = true;
        store.upsert(&deleted).unwrap();
        assert!(store.keyword_search("队", 10).unwrap().is_empty());
        assert!(store.get("a").unwrap().unwrap().deleted);
    }

    #[test]
    fn older_revision_cannot_regress_document_or_cursor() {
        let mut store = SqliteKnowledgeStore::open_in_memory().unwrap();
        store
            .upsert(&document("a", 2, Some(vec![1.0, 0.0])))
            .unwrap();
        store
            .upsert(&document("a", 1, Some(vec![0.0, 1.0])))
            .unwrap();
        assert_eq!(store.get("a").unwrap().unwrap().revision, 2);
        assert_eq!(store.revision().unwrap(), 2);
    }

    #[test]
    fn embedding_dimension_is_fixed_per_index() {
        let mut store = SqliteKnowledgeStore::open_in_memory().unwrap();
        store
            .upsert(&document("a", 1, Some(vec![1.0, 0.0])))
            .unwrap();
        assert!(
            store
                .upsert(&document("b", 2, Some(vec![1.0, 0.0, 0.0])))
                .is_err()
        );
    }

    #[test]
    fn sync_cursor_cannot_advance_past_indexed_revision() {
        let mut store = SqliteKnowledgeStore::open_in_memory().unwrap();
        store.upsert(&document("a", 2, None)).unwrap();
        assert!(store.set_sync_state(3, "v1").is_err());
        store.set_sync_state(2, "v1").unwrap();
        assert_eq!(store.revision().unwrap(), 2);
    }

    #[test]
    fn sqlite_vec_extension_supports_virtual_table() {
        register_sqlite_vec();
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute(
                "CREATE VIRTUAL TABLE test_vec USING vec0(embedding float[2])",
                [],
            )
            .unwrap();
        assert!(
            connection
                .query_row("SELECT vec_version()", [], |row| row.get::<_, String>(0))
                .unwrap()
                .starts_with('v')
        );
    }

    #[test]
    fn migration_preserves_vectors_and_rebuilds_incompatible_metadata() {
        let path = std::env::temp_dir().join(format!("coglink-kb-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let mut store = SqliteKnowledgeStore::open(&path).unwrap();
            store
                .upsert(&document("a", 1, Some(vec![1.0, 0.0])))
                .unwrap();
            store
                .upsert(&document("b", 2, Some(vec![0.0, 1.0])))
                .unwrap();
        }
        {
            let connection = Connection::open(&path).unwrap();
            connection
                .execute(
                    "UPDATE knowledge_meta SET value = 'old-tokenizer' WHERE key = 'tokenizer'",
                    [],
                )
                .unwrap();
        }
        let store = SqliteKnowledgeStore::open(&path).unwrap();
        assert_eq!(store.vector_candidates().unwrap().len(), 2);
        let tokenizer: String = store
            .connection
            .query_row(
                "SELECT value FROM knowledge_meta WHERE key = 'tokenizer'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tokenizer, TOKENIZER_VERSION);
        drop(store);
        let connection = Connection::open(&path).unwrap();
        connection
            .execute(
                "UPDATE knowledge_meta SET value = '4' WHERE key = 'embedding_dim'",
                [],
            )
            .unwrap();
        drop(connection);
        let mut store = SqliteKnowledgeStore::open(&path).unwrap();
        assert!(store.vector_candidates().unwrap().is_empty());
        store
            .upsert(&document("c", 3, Some(vec![1.0, 0.0, 0.0, 0.0])))
            .unwrap();
        assert_eq!(store.vector_candidates().unwrap().len(), 1);
        assert_eq!(store.vector_candidates().unwrap()[0].0, "c");
        drop(store);
        let _ = std::fs::remove_file(path);
    }
}
