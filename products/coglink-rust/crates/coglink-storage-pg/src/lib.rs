//! PostgreSQL storage for the Coglink Center.
//!
//! Task state, its audit events, and websocket notifications are written in
//! one transaction. Dynamic SQL keeps builds independent of a development DB.

use chrono::{DateTime, Utc};
use rusqlite::{Connection, Row as SqliteRow};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::path::Path;
use uuid::Uuid;

pub const CRATE_NAME: &str = "coglink-storage-pg";
pub const MIGRATION_0001: &str = include_str!("../../../migrations/postgres/0001_initial.sql");

#[derive(Clone, Debug)]
pub struct PgStorage {
    pool: PgPool,
}

impl PgStorage {
    pub async fn connect(database_url: &str, max_connections: u32) -> Result<Self, sqlx::Error> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(max_connections)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn migrate(&self) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(MIGRATION_0001).execute(&self.pool).await?;
        Ok(())
    }

    pub fn tasks(&self) -> TaskRepository<'_> {
        TaskRepository { pool: &self.pool }
    }

    pub fn outbox(&self) -> OutboxRepository<'_> {
        OutboxRepository { pool: &self.pool }
    }

    pub fn knowledge(&self) -> KnowledgeRepository<'_> {
        KnowledgeRepository { pool: &self.pool }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Task {
    pub task_id: Uuid,
    pub principal_id: String,
    pub action: String,
    pub input: Value,
    pub status: String,
    pub deadline_at: Option<DateTime<Utc>>,
    pub result: Option<Value>,
    pub error_code: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct TaskEvent {
    pub event_id: i64,
    pub task_id: Uuid,
    pub event_type: String,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct OutboxMessage {
    pub outbox_id: i64,
    pub event_type: String,
    pub entity_id: String,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
    pub sent_at: Option<DateTime<Utc>>,
    pub retry_count: i32,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct KnowledgeChunk {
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
    pub embedding: Option<Vec<u8>>,
    pub embedding_sha256: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub struct TaskRepository<'a> {
    pool: &'a PgPool,
}

impl TaskRepository<'_> {
    pub async fn create(
        &self,
        principal_id: &str,
        action: &str,
        input: &Value,
        deadline_at: Option<DateTime<Utc>>,
    ) -> Result<Uuid, sqlx::Error> {
        let task_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO forward.task (task_id, principal_id, action, input, status, deadline_at)
             VALUES ($1, $2, $3, $4, 'pending', $5)",
        )
        .bind(task_id)
        .bind(principal_id)
        .bind(action)
        .bind(input)
        .bind(deadline_at)
        .execute(self.pool)
        .await?;
        Ok(task_id)
    }

    pub async fn get(&self, task_id: Uuid) -> Result<Option<Task>, sqlx::Error> {
        sqlx::query_as::<_, Task>("SELECT * FROM forward.task WHERE task_id = $1")
            .bind(task_id)
            .fetch_optional(self.pool)
            .await
    }

    /// Apply a result once and enqueue its notification atomically.
    /// A late result remains in the audit log and cannot replace a terminal one.
    pub async fn finish(
        &self,
        task_id: Uuid,
        status: &str,
        result: Option<&Value>,
        error_code: Option<&str>,
        event_payload: &Value,
    ) -> Result<bool, sqlx::Error> {
        if !VALID_TERMINAL_STATUSES.contains(&status) {
            return Err(sqlx::Error::Protocol(format!(
                "invalid terminal status: {status}"
            )));
        }
        let mut tx = self.pool.begin().await?;
        let current: Option<String> =
            sqlx::query_scalar("SELECT status FROM forward.task WHERE task_id = $1 FOR UPDATE")
                .bind(task_id)
                .fetch_optional(&mut *tx)
                .await?;
        let Some(current) = current else {
            return Err(sqlx::Error::RowNotFound);
        };
        let terminal = VALID_TERMINAL_STATUSES.contains(&current.as_str());
        let event_type = if terminal { "late_result" } else { "result" };
        if !terminal {
            sqlx::query(
                "UPDATE forward.task SET status = $2, result = $3, error_code = $4, updated_at = now()
                 WHERE task_id = $1",
            )
            .bind(task_id)
            .bind(status)
            .bind(result)
            .bind(error_code)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query(
            "INSERT INTO forward.task_event (task_id, event_type, payload) VALUES ($1, $2, $3)",
        )
        .bind(task_id)
        .bind(event_type)
        .bind(event_payload)
        .execute(&mut *tx)
        .await?;
        if !terminal {
            sqlx::query(
                "INSERT INTO forward.websocket_outbox (event_type, entity_id, payload)
                 VALUES ('task.result', $1, $2)",
            )
            .bind(task_id.to_string())
            .bind(event_payload)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(!terminal)
    }

    pub async fn events(&self, task_id: Uuid) -> Result<Vec<TaskEvent>, sqlx::Error> {
        sqlx::query_as::<_, TaskEvent>(
            "SELECT * FROM forward.task_event WHERE task_id = $1 ORDER BY event_id",
        )
        .bind(task_id)
        .fetch_all(self.pool)
        .await
    }
}

const VALID_TERMINAL_STATUSES: [&str; 5] = [
    "succeeded",
    "failed",
    "timeout_not_started",
    "timeout_unknown",
    "cancelled",
];

pub struct OutboxRepository<'a> {
    pool: &'a PgPool,
}

impl OutboxRepository<'_> {
    pub async fn pending(&self, limit: i64) -> Result<Vec<OutboxMessage>, sqlx::Error> {
        sqlx::query_as::<_, OutboxMessage>(
            "SELECT * FROM forward.websocket_outbox
             WHERE sent_at IS NULL ORDER BY created_at, outbox_id LIMIT $1",
        )
        .bind(limit)
        .fetch_all(self.pool)
        .await
    }

    pub async fn mark_sent(&self, outbox_id: i64) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            "UPDATE forward.websocket_outbox SET sent_at = now(), last_error = NULL
             WHERE outbox_id = $1 AND sent_at IS NULL",
        )
        .bind(outbox_id)
        .execute(self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn record_failure(&self, outbox_id: i64, error: &str) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            "UPDATE forward.websocket_outbox SET retry_count = retry_count + 1, last_error = $2
             WHERE outbox_id = $1 AND sent_at IS NULL",
        )
        .bind(outbox_id)
        .bind(error)
        .execute(self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}

pub struct KnowledgeRepository<'a> {
    pool: &'a PgPool,
}

impl KnowledgeRepository<'_> {
    pub async fn upsert_chunk(&self, chunk: &KnowledgeChunk) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO knowledge.chunks (
                center_id, title, content, service, error_code, version, metadata,
                title_tokens, content_tokens, service_tokens, error_code_tokens,
                revision, deleted, embedding, embedding_sha256, updated_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,now())
             ON CONFLICT (center_id) DO UPDATE SET
                title=EXCLUDED.title, content=EXCLUDED.content, service=EXCLUDED.service,
                error_code=EXCLUDED.error_code, version=EXCLUDED.version, metadata=EXCLUDED.metadata,
                title_tokens=EXCLUDED.title_tokens, content_tokens=EXCLUDED.content_tokens,
                service_tokens=EXCLUDED.service_tokens, error_code_tokens=EXCLUDED.error_code_tokens,
                revision=EXCLUDED.revision, deleted=EXCLUDED.deleted, embedding=EXCLUDED.embedding,
                embedding_sha256=EXCLUDED.embedding_sha256, updated_at=now()",
        )
        .bind(&chunk.center_id)
        .bind(&chunk.title)
        .bind(&chunk.content)
        .bind(&chunk.service)
        .bind(&chunk.error_code)
        .bind(&chunk.version)
        .bind(&chunk.metadata)
        .bind(&chunk.title_tokens)
        .bind(&chunk.content_tokens)
        .bind(&chunk.service_tokens)
        .bind(&chunk.error_code_tokens)
        .bind(chunk.revision)
        .bind(chunk.deleted)
        .bind(&chunk.embedding)
        .bind(&chunk.embedding_sha256)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO knowledge.change_log (revision, center_id, operation, payload)
             VALUES ($1,$2,$3,$4) ON CONFLICT (revision) DO NOTHING",
        )
        .bind(chunk.revision)
        .bind(&chunk.center_id)
        .bind(if chunk.deleted { "delete" } else { "update" })
        .bind(serde_json::to_value(chunk).map_err(|e| sqlx::Error::Protocol(e.to_string()))?)
        .execute(&mut *tx)
        .await?;
        tx.commit().await
    }

    pub async fn changes_since(
        &self,
        revision: i64,
        limit: i64,
    ) -> Result<Vec<Value>, sqlx::Error> {
        let rows = sqlx::query(
            "SELECT payload FROM knowledge.change_log WHERE revision > $1 ORDER BY revision LIMIT $2",
        )
        .bind(revision)
        .bind(limit)
        .fetch_all(self.pool)
        .await?;
        rows.into_iter().map(|row| row.try_get("payload")).collect()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ImportReport {
    pub tables: Vec<(String, u64)>,
}

/// Import legacy Center SQLite tables without application-level reserialization.
/// Missing optional legacy tables are skipped so older databases remain usable.
pub struct SqliteImporter<'a> {
    pool: &'a PgPool,
}

impl<'a> SqliteImporter<'a> {
    pub fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub async fn import_path(&self, path: impl AsRef<Path>) -> Result<ImportReport, ImportError> {
        let path = path.as_ref().to_owned();
        let records = tokio::task::spawn_blocking(move || read_legacy_rows(&path))
            .await
            .map_err(|error| ImportError::Join(error.to_string()))??;
        let mut tx = self.pool.begin().await?;
        let mut report = ImportReport::default();
        for record in records {
            let count = insert_legacy_record(&mut tx, &record).await?;
            report.tables.push((record.table, count));
        }
        tx.commit().await?;
        Ok(report)
    }
}

#[derive(Debug)]
pub enum ImportError {
    Sqlite(rusqlite::Error),
    Join(String),
    Postgres(sqlx::Error),
}

impl From<rusqlite::Error> for ImportError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

impl From<sqlx::Error> for ImportError {
    fn from(error: sqlx::Error) -> Self {
        Self::Postgres(error)
    }
}

struct LegacyRecord {
    table: String,
    columns: Vec<String>,
    values: Vec<Vec<Option<String>>>,
}

fn read_legacy_rows(path: &Path) -> Result<Vec<LegacyRecord>, rusqlite::Error> {
    let connection = Connection::open(path)?;
    let mut names = connection.prepare(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )?;
    let tables = names.query_map([], |row| row.get::<_, String>(0))?;
    let mut records = Vec::new();
    for table in tables {
        let table = table?;
        let escaped = table.replace('"', "\"\"");
        let mut statement = connection.prepare(&format!("SELECT * FROM \"{escaped}\""))?;
        let columns = statement
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let mut rows = statement.query([])?;
        let mut values = Vec::new();
        while let Some(row) = rows.next()? {
            values.push(read_sqlite_row(row, columns.len())?);
        }
        records.push(LegacyRecord {
            table,
            columns,
            values,
        });
    }
    Ok(records)
}

fn read_sqlite_row(
    row: &SqliteRow<'_>,
    count: usize,
) -> Result<Vec<Option<String>>, rusqlite::Error> {
    (0..count)
        .map(|index| row.get::<usize, Option<String>>(index))
        .collect()
}

async fn insert_legacy_record(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
) -> Result<u64, sqlx::Error> {
    let target = match record.table.as_str() {
        "admin_user" => "admin.user",
        "admin_session" => "admin.session",
        "admin_token" => "admin.token",
        "admin_audit" => "admin.audit",
        "principal" => "forward.principal",
        "edge_enroll_token" => "forward.edge_enroll_token",
        "edge_enroll_event" => "forward.edge_enroll_event",
        "task" => "forward.task",
        "task_event" => "forward.task_event",
        "task_output" => "forward.task_output",
        "kb_blob" => "knowledge.blob",
        "kb_release" => "knowledge.release",
        "kb_release_file" => "knowledge.release_file",
        "kb_submission" => "knowledge.submission",
        "kb_node" => "knowledge.node",
        "kb_sync_event" => "knowledge.sync_event",
        _ => return Ok(0),
    };
    if record.columns.is_empty() || record.values.is_empty() {
        return Ok(0);
    }
    let columns = record
        .columns
        .iter()
        .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
        .collect::<Vec<_>>();
    let placeholders = (1..=record.columns.len())
        .map(|index| format!("${index}"))
        .collect::<Vec<_>>();
    let sql = format!(
        "INSERT INTO {target} ({}) VALUES ({}) ON CONFLICT DO NOTHING",
        columns.join(", "),
        placeholders.join(", ")
    );
    let mut inserted = 0;
    for values in &record.values {
        let mut query = sqlx::query(&sql);
        for value in values {
            query = query.bind(value);
        }
        inserted += query.execute(&mut **tx).await?.rows_affected();
    }
    Ok(inserted)
}

#[cfg(test)]
mod tests {
    use super::{MIGRATION_0001, read_legacy_rows};
    use rusqlite::Connection;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn migration_declares_all_center_schemas_and_transaction_tables() {
        for expected in [
            "CREATE SCHEMA IF NOT EXISTS admin",
            "CREATE SCHEMA IF NOT EXISTS forward",
            "CREATE SCHEMA IF NOT EXISTS knowledge",
            "CREATE TABLE IF NOT EXISTS forward.task",
            "CREATE TABLE IF NOT EXISTS forward.task_event",
            "CREATE TABLE IF NOT EXISTS forward.websocket_outbox",
            "CREATE TABLE IF NOT EXISTS knowledge.chunks",
            "CREATE TABLE IF NOT EXISTS knowledge.change_log",
        ] {
            assert!(MIGRATION_0001.contains(expected), "missing {expected}");
        }
    }

    #[test]
    fn sqlite_reader_preserves_nullable_legacy_values_and_table_names() {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!("coglink-import-{suffix}.db"));
        let connection = Connection::open(&path).expect("open sqlite database");
        connection
            .execute_batch(
                "CREATE TABLE task (task_id TEXT, status TEXT, result TEXT); INSERT INTO task VALUES ('t1', 'succeeded', NULL);",
            )
            .expect("create legacy table");
        drop(connection);

        let rows = read_legacy_rows(&path).expect("read legacy rows");
        let task = rows
            .iter()
            .find(|record| record.table == "task")
            .expect("task table");
        assert_eq!(task.columns, ["task_id", "status", "result"]);
        assert_eq!(
            task.values,
            vec![vec![Some("t1".into()), Some("succeeded".into()), None]]
        );
        fs::remove_file(path).expect("remove temporary database");
    }
}
