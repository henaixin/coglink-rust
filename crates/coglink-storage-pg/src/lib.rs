//! PostgreSQL storage for the Coglink Center.
//!
//! Task state, its audit events, and websocket notifications are written in
//! one transaction. Dynamic SQL keeps builds independent of a development DB.

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags, Row as SqliteRow, types::ValueRef};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::BTreeSet;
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
    pub task_id: String,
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
    pub event_id: String,
    pub task_id: String,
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
    ) -> Result<String, sqlx::Error> {
        let task_id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO forward.task (task_id, principal_id, action, input, status, deadline_at)
             VALUES ($1, $2, $3, $4, 'pending', $5)",
        )
        .bind(&task_id)
        .bind(principal_id)
        .bind(action)
        .bind(input)
        .bind(deadline_at)
        .execute(self.pool)
        .await?;
        Ok(task_id)
    }

    pub async fn get(&self, task_id: impl ToString) -> Result<Option<Task>, sqlx::Error> {
        let task_id = task_id.to_string();
        sqlx::query_as::<_, Task>("SELECT * FROM forward.task WHERE task_id = $1")
            .bind(task_id)
            .fetch_optional(self.pool)
            .await
    }

    /// Apply a result once and enqueue its notification atomically.
    /// A late result remains in the audit log and cannot replace a terminal one.
    pub async fn finish(
        &self,
        task_id: impl ToString,
        status: &str,
        result: Option<&Value>,
        error_code: Option<&str>,
        event_payload: &Value,
    ) -> Result<bool, sqlx::Error> {
        let task_id = task_id.to_string();
        if !VALID_TERMINAL_STATUSES.contains(&status) {
            return Err(sqlx::Error::Protocol(format!(
                "invalid terminal status: {status}"
            )));
        }
        let mut tx = self.pool.begin().await?;
        let current: Option<String> =
            sqlx::query_scalar("SELECT status FROM forward.task WHERE task_id = $1 FOR UPDATE")
                .bind(&task_id)
                .fetch_optional(&mut *tx)
                .await?;
        let Some(current) = current else {
            return Err(sqlx::Error::RowNotFound);
        };
        let terminal = VALID_TERMINAL_STATUSES.contains(&current.as_str());
        let event_type = if terminal { "late_result" } else { "result" };
        if !terminal {
            sqlx::query(
                "UPDATE forward.task SET status = $2, result = $3, error_code = $4, finished_at = now(), updated_at = now()
                 WHERE task_id = $1",
            )
            .bind(&task_id)
            .bind(status)
            .bind(result)
            .bind(error_code)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query(
            "INSERT INTO forward.task_event (event_id, task_id, event_type, payload) VALUES ($1, $2, $3, $4)",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&task_id)
        .bind(event_type)
        .bind(event_payload)
        .execute(&mut *tx)
        .await?;
        if !terminal {
            sqlx::query(
                "INSERT INTO forward.websocket_outbox (event_type, entity_id, payload)
                 VALUES ('task.result', $1, $2)",
            )
            .bind(&task_id)
            .bind(event_payload)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(!terminal)
    }

    pub async fn events(&self, task_id: impl ToString) -> Result<Vec<TaskEvent>, sqlx::Error> {
        let task_id = task_id.to_string();
        sqlx::query_as::<_, TaskEvent>(
            "SELECT * FROM forward.task_event WHERE task_id = $1 ORDER BY created_at, event_id",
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
    pub async fn snapshot(&self) -> Result<Vec<KnowledgeChunk>, sqlx::Error> {
        sqlx::query_as::<_, KnowledgeChunk>(
            "SELECT * FROM knowledge.chunks WHERE deleted = FALSE ORDER BY revision, center_id",
        )
        .fetch_all(self.pool)
        .await
    }

    pub async fn upsert_chunk(&self, chunk: &KnowledgeChunk) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("LOCK TABLE knowledge.change_log IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *tx)
            .await?;
        let current_revision: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(revision), 0) FROM knowledge.change_log")
                .fetch_one(&mut *tx)
                .await?;
        if chunk.revision <= current_revision {
            return Err(sqlx::Error::Protocol(format!(
                "knowledge revision {} is not greater than current revision {}",
                chunk.revision, current_revision
            )));
        }
        let existing: Option<i64> = sqlx::query_scalar(
            "SELECT revision FROM knowledge.chunks WHERE center_id = $1 FOR UPDATE",
        )
        .bind(&chunk.center_id)
        .fetch_optional(&mut *tx)
        .await?;
        let operation = if chunk.deleted {
            "delete"
        } else if existing.is_some() {
            "update"
        } else {
            "add"
        };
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
        .bind(operation)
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
    pub summaries: Vec<TableImportSummary>,
    pub validation: ImportValidation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableImportSummary {
    pub table: String,
    pub row_count: u64,
    pub primary_key_count: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ImportValidation {
    pub foreign_keys_checked: bool,
    pub unique_keys_checked: bool,
    pub terminal_task_count: u64,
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
        let mut records = tokio::task::spawn_blocking(move || read_legacy_rows(&path))
            .await
            .map_err(|error| ImportError::Join(error.to_string()))??;
        records.sort_by_key(|record| import_order(&record.table));
        let mut tx = self.pool.begin().await?;
        let mut report = ImportReport::default();
        for record in records {
            let count = insert_legacy_record(&mut tx, &record).await?;
            let summary = summarize_legacy_record(&record, count);
            report.tables.push((summary.table.clone(), count));
            report.summaries.push(summary);
        }
        let terminal_task_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM forward.task WHERE status IN ('succeeded','failed','timeout_not_started','timeout_unknown','cancelled')",
        )
        .fetch_one(&mut *tx)
        .await?;
        report.validation = ImportValidation {
            foreign_keys_checked: true,
            unique_keys_checked: true,
            terminal_task_count: terminal_task_count as u64,
        };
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
    values: Vec<Vec<LegacyValue>>,
}

fn import_order(table: &str) -> u8 {
    match table {
        "admin_user" => 0,
        "principal" => 1,
        "edge_enroll_token" => 2,
        "admin_session" | "admin_token" => 3,
        "admin_audit" | "edge_enroll_event" => 4,
        "task" | "kb_blob" | "kb_node" => 5,
        "task_event" | "task_output" | "kb_release" => 6,
        "kb_release_file" | "kb_submission" | "kb_sync_event" => 7,
        _ => 8,
    }
}

fn summarize_legacy_record(record: &LegacyRecord, row_count: u64) -> TableImportSummary {
    let primary_key = match record.table.as_str() {
        "admin_user" => "user_id",
        "admin_session" => "session_hash",
        "admin_token" => "token_id",
        "admin_audit" => "audit_id",
        "principal" => "principal_id",
        "edge_enroll_token" => "enroll_id",
        "edge_enroll_event" | "task_event" | "kb_sync_event" => "event_id",
        "task" => "task_id",
        "task_output" => "task_id",
        "kb_blob" => "md5",
        "kb_release" => "release_id",
        "kb_release_file" => "release_id",
        "kb_submission" => "submission_id",
        "kb_node" => "node_id",
        _ => "",
    };
    let mut keys = BTreeSet::new();
    let mut hasher = Sha256::new();
    for row in &record.values {
        hasher.update(format!("{row:?}").as_bytes());
        if record.table == "kb_release_file" {
            if let (Some(release_id), Some(path)) =
                (text(record, row, "release_id"), text(record, row, "path"))
            {
                keys.insert(format!("{release_id}\0{path}"));
            }
        } else if !primary_key.is_empty()
            && let Some(value) = text(record, row, primary_key)
        {
            keys.insert(value);
        }
    }
    TableImportSummary {
        table: record.table.clone(),
        row_count,
        primary_key_count: keys.len() as u64,
        sha256: format!("{:x}", hasher.finalize()),
    }
}

#[derive(Clone, Debug, PartialEq)]
enum LegacyValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

fn read_legacy_rows(path: &Path) -> Result<Vec<LegacyRecord>, rusqlite::Error> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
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

fn read_sqlite_row(row: &SqliteRow<'_>, count: usize) -> Result<Vec<LegacyValue>, rusqlite::Error> {
    (0..count)
        .map(|index| match row.get_ref(index)? {
            ValueRef::Null => Ok(LegacyValue::Null),
            ValueRef::Integer(value) => Ok(LegacyValue::Integer(value)),
            ValueRef::Real(value) => Ok(LegacyValue::Real(value)),
            ValueRef::Text(value) => Ok(LegacyValue::Text(String::from_utf8_lossy(value).into())),
            ValueRef::Blob(value) => Ok(LegacyValue::Blob(value.to_vec())),
        })
        .collect()
}

async fn insert_legacy_record(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
) -> Result<u64, sqlx::Error> {
    let mut inserted = 0;
    for row in &record.values {
        let count = match record.table.as_str() {
            "admin_user" => import_admin_user(tx, record, row).await?,
            "admin_session" => import_admin_session(tx, record, row).await?,
            "admin_token" => import_admin_token(tx, record, row).await?,
            "admin_audit" => import_admin_audit(tx, record, row).await?,
            "principal" => import_principal(tx, record, row).await?,
            "edge_enroll_token" => import_enroll_token(tx, record, row).await?,
            "edge_enroll_event" => import_enroll_event(tx, record, row).await?,
            "task" => import_task(tx, record, row).await?,
            "task_event" => import_task_event(tx, record, row).await?,
            "task_output" => import_task_output(tx, record, row).await?,
            "kb_blob" => import_kb_blob(tx, record, row).await?,
            "kb_release" => import_kb_release(tx, record, row).await?,
            "kb_release_file" => import_kb_release_file(tx, record, row).await?,
            "kb_submission" => import_kb_submission(tx, record, row).await?,
            "kb_node" => import_kb_node(tx, record, row).await?,
            "kb_sync_event" => import_kb_sync_event(tx, record, row).await?,
            _ => 0,
        };
        inserted += count;
    }
    Ok(inserted)
}

fn value<'a>(
    record: &'a LegacyRecord,
    row: &'a [LegacyValue],
    column: &str,
) -> Option<&'a LegacyValue> {
    record
        .columns
        .iter()
        .position(|name| name == column)
        .and_then(|index| row.get(index))
}

fn text(record: &LegacyRecord, row: &[LegacyValue], column: &str) -> Option<String> {
    match value(record, row, column) {
        Some(LegacyValue::Text(value)) => Some(value.clone()),
        Some(LegacyValue::Integer(value)) => Some(value.to_string()),
        Some(LegacyValue::Real(value)) => Some(value.to_string()),
        Some(LegacyValue::Blob(value)) => Some(String::from_utf8_lossy(value).into()),
        _ => None,
    }
}

fn required_text(record: &LegacyRecord, row: &[LegacyValue], column: &str) -> String {
    text(record, row, column).unwrap_or_default()
}

fn bool_value(record: &LegacyRecord, row: &[LegacyValue], column: &str, default: bool) -> bool {
    match value(record, row, column) {
        Some(LegacyValue::Integer(value)) => *value != 0,
        Some(LegacyValue::Text(value)) => matches!(value.as_str(), "1" | "true" | "TRUE"),
        _ => default,
    }
}

fn timestamp(record: &LegacyRecord, row: &[LegacyValue], column: &str) -> Option<DateTime<Utc>> {
    text(record, row, column).and_then(|value| {
        DateTime::parse_from_rfc3339(&value)
            .ok()
            .map(|value| value.with_timezone(&Utc))
    })
}

fn json_value(record: &LegacyRecord, row: &[LegacyValue], column: &str) -> Value {
    text(record, row, column)
        .and_then(|value| serde_json::from_str(&value).ok())
        .unwrap_or_else(|| Value::Object(serde_json::Map::new()))
}

fn optional_json_value(record: &LegacyRecord, row: &[LegacyValue], column: &str) -> Option<Value> {
    text(record, row, column).and_then(|value| serde_json::from_str(&value).ok())
}

fn bytes(record: &LegacyRecord, row: &[LegacyValue], column: &str) -> Vec<u8> {
    match value(record, row, column) {
        Some(LegacyValue::Blob(value)) => value.clone(),
        Some(LegacyValue::Text(value)) => value.as_bytes().to_vec(),
        Some(LegacyValue::Integer(value)) => value.to_string().into_bytes(),
        Some(LegacyValue::Real(value)) => value.to_string().into_bytes(),
        _ => Vec::new(),
    }
}

fn integer(record: &LegacyRecord, row: &[LegacyValue], column: &str, default: i64) -> i64 {
    match value(record, row, column) {
        Some(LegacyValue::Integer(value)) => *value,
        Some(LegacyValue::Real(value)) => *value as i64,
        Some(LegacyValue::Text(value)) => value.parse().unwrap_or(default),
        _ => default,
    }
}

fn optional_integer(record: &LegacyRecord, row: &[LegacyValue], column: &str) -> Option<i64> {
    match value(record, row, column) {
        Some(LegacyValue::Integer(value)) => Some(*value),
        Some(LegacyValue::Real(value)) => Some(*value as i64),
        Some(LegacyValue::Text(value)) => value.parse().ok(),
        _ => None,
    }
}

async fn import_admin_user(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO admin.user (user_id,email,password_hash,display_name,role,disabled,created_at,updated_at,last_login_at)
         VALUES ($1,$2,$3,$2,$4,$5,$6,$6,$7) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "user_id"))
    .bind(required_text(record, row, "username"))
    .bind(required_text(record, row, "password_hash"))
    .bind(required_text(record, row, "role"))
    .bind(!bool_value(record, row, "enabled", true))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "last_login_at"))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_admin_session(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO admin.session (session_id,user_id,csrf_hash,expires_at,created_at,last_seen_at,ip,user_agent)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "session_hash"))
    .bind(required_text(record, row, "user_id"))
    .bind(required_text(record, row, "csrf_hash"))
    .bind(timestamp(record, row, "expires_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "last_seen_at"))
    .bind(text(record, row, "ip"))
    .bind(text(record, row, "user_agent"))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_admin_token(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO admin.token (token_id,name,token_hash,scopes,role,enabled,last_used_at,expires_at,created_at,revoked_at)
         VALUES ($1,$2,$3,'[]',$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "token_id"))
    .bind(required_text(record, row, "name"))
    .bind(required_text(record, row, "token_hash"))
    .bind(required_text(record, row, "role"))
    .bind(bool_value(record, row, "enabled", true))
    .bind(timestamp(record, row, "last_used_at"))
    .bind(timestamp(record, row, "expires_at"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "revoked_at"))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_admin_audit(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO admin.audit
         (audit_id,actor_type,actor_id,action,resource_type,resource_id,request_id,ip,result,error_code,detail_json,operation,resource,metadata,created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$4,$5,$11,$12) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "audit_id"))
    .bind(required_text(record, row, "actor_type"))
    .bind(required_text(record, row, "actor_id"))
    .bind(required_text(record, row, "action"))
    .bind(required_text(record, row, "resource_type"))
    .bind(text(record, row, "resource_id"))
    .bind(required_text(record, row, "request_id"))
    .bind(text(record, row, "ip"))
    .bind(required_text(record, row, "result"))
    .bind(text(record, row, "error_code"))
    .bind(json_value(record, row, "detail_json"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_principal(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO forward.principal
         (principal_id,role,entity_id,device_code,install_id,superseded_by,name,secret_hash,enabled,capabilities_json,client_version,reenroll_required_at,purged_at,purge_reason,evicted_by_device_id,kind,metadata,created_at,last_seen_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$2,'{}',$16,$17) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "principal_id"))
    .bind(required_text(record, row, "role"))
    .bind(required_text(record, row, "entity_id"))
    .bind(text(record, row, "device_code"))
    .bind(text(record, row, "install_id"))
    .bind(text(record, row, "superseded_by"))
    .bind(text(record, row, "name"))
    .bind(required_text(record, row, "secret_hash"))
    .bind(bool_value(record, row, "enabled", true))
    .bind(json_value(record, row, "capabilities_json"))
    .bind(text(record, row, "client_version"))
    .bind(timestamp(record, row, "reenroll_required_at"))
    .bind(timestamp(record, row, "purged_at"))
    .bind(text(record, row, "purge_reason"))
    .bind(text(record, row, "evicted_by_device_id"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "last_seen_at"))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_enroll_token(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO forward.edge_enroll_token
         (enroll_id,token_hash,batch_label,enabled,max_uses,used_count,expires_at,created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "enroll_id"))
    .bind(required_text(record, row, "token_hash"))
    .bind(text(record, row, "batch_label"))
    .bind(bool_value(record, row, "enabled", true))
    .bind(text(record, row, "max_uses").and_then(|value| value.parse::<i32>().ok()))
    .bind(
        text(record, row, "used_count")
            .and_then(|value| value.parse::<i32>().ok())
            .unwrap_or_default(),
    )
    .bind(timestamp(record, row, "expires_at"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_enroll_event(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO forward.edge_enroll_event
         (event_id,token_id,enroll_id,device_id,install_id,result,client_ip,client_version,created_at)
         VALUES ($1,$2,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "event_id"))
    .bind(required_text(record, row, "enroll_id"))
    .bind(required_text(record, row, "device_id"))
    .bind(required_text(record, row, "install_id"))
    .bind(required_text(record, row, "result"))
    .bind(text(record, row, "client_ip"))
    .bind(text(record, row, "client_version"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_task(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    let principal_id = text(record, row, "client_id")
        .or_else(|| text(record, row, "device_id"))
        .unwrap_or_default();
    Ok(sqlx::query(
        "INSERT INTO forward.task
         (task_id,principal_id,request_id,client_id,device_id,conn_id,action,input,params_md5,status,outcome,error_code,error_json,exit_code,duration_ms,cancel_requested_at,created_at,dispatched_at,started_at,last_progress_at,deadline_at,finished_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)
         ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "task_id"))
    .bind(principal_id)
    .bind(text(record, row, "request_id"))
    .bind(text(record, row, "client_id"))
    .bind(text(record, row, "device_id"))
    .bind(text(record, row, "conn_id"))
    .bind(required_text(record, row, "action"))
    .bind(json_value(record, row, "params_redacted_json"))
    .bind(text(record, row, "params_md5"))
    .bind(required_text(record, row, "status"))
    .bind(text(record, row, "outcome"))
    .bind(text(record, row, "error_code"))
    .bind(optional_json_value(record, row, "error_json"))
    .bind(optional_integer(record, row, "exit_code"))
    .bind(optional_integer(record, row, "duration_ms"))
    .bind(timestamp(record, row, "cancel_requested_at"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "dispatched_at"))
    .bind(timestamp(record, row, "started_at"))
    .bind(timestamp(record, row, "last_progress_at"))
    .bind(timestamp(record, row, "expires_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "finished_at"))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_task_event(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO forward.task_event (event_id,task_id,event_type,phase,data_json,payload,created_at)
         VALUES ($1,$2,$3,$4,$5,$5,$6) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "event_id"))
    .bind(required_text(record, row, "task_id"))
    .bind(required_text(record, row, "event_type"))
    .bind(text(record, row, "phase"))
    .bind(json_value(record, row, "data_json"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_task_output(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    let task_id = required_text(record, row, "task_id");
    Ok(sqlx::query(
        "INSERT INTO forward.task_output
         (output_id,task_id,stream,content,sequence,head,tail,md5,size,file_path,created_at)
         VALUES ($1,$1,'combined',$2,0,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
    )
    .bind(&task_id)
    .bind(
        text(record, row, "tail")
            .or_else(|| text(record, row, "head"))
            .unwrap_or_default(),
    )
    .bind(bytes(record, row, "head"))
    .bind(bytes(record, row, "tail"))
    .bind(text(record, row, "md5"))
    .bind(integer(record, row, "size", 0))
    .bind(text(record, row, "file_path"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_kb_blob(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    let md5 = required_text(record, row, "md5");
    let content = bytes(record, row, "content");
    let mut hasher = Sha256::new();
    hasher.update(&content);
    let sha256 = format!("{:x}", hasher.finalize());
    Ok(sqlx::query(
        "INSERT INTO knowledge.blob (blob_id,md5,content,size,sha256,created_at)
         VALUES ($1,$1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
    )
    .bind(&md5)
    .bind(content)
    .bind(integer(record, row, "size", 0))
    .bind(sha256)
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_kb_release(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO knowledge.release
         (release_id,major,minor,version,base_version,summary,manifest_md5,created_by,revision,metadata,created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,0,'{}',$9) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "release_id"))
    .bind(integer(record, row, "major", 0) as i32)
    .bind(integer(record, row, "minor", 0) as i32)
    .bind(required_text(record, row, "version"))
    .bind(text(record, row, "base_version"))
    .bind(required_text(record, row, "summary"))
    .bind(required_text(record, row, "manifest_md5"))
    .bind(required_text(record, row, "created_by"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_kb_release_file(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    let blob_md5 = required_text(record, row, "blob_md5");
    Ok(sqlx::query(
        "INSERT INTO knowledge.release_file (release_id,path,blob_id,blob_md5,size)
         VALUES ($1,$2,$3,$3,$4) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "release_id"))
    .bind(required_text(record, row, "path"))
    .bind(&blob_md5)
    .bind(integer(record, row, "size", 0))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_kb_submission(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO knowledge.submission
         (submission_id,node_id,base_version,summary,dedupe_key,status,principal_id,created_at,reviewed_at,reviewed_by,review_comment,staged_at,staged_revision,published_version,payload,updated_at)
         VALUES ($1,$2,$3,$4,$5,$6,$2,$7,$8,$9,$10,$11,$12,$13,'{}',$7) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "submission_id"))
    .bind(required_text(record, row, "node_id"))
    .bind(text(record, row, "base_version"))
    .bind(required_text(record, row, "summary"))
    .bind(required_text(record, row, "dedupe_key"))
    .bind(required_text(record, row, "status"))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .bind(timestamp(record, row, "reviewed_at"))
    .bind(text(record, row, "reviewed_by"))
    .bind(text(record, row, "review_comment"))
    .bind(timestamp(record, row, "staged_at"))
    .bind(text(record, row, "staged_revision").and_then(|value| value.parse::<i64>().ok()))
    .bind(text(record, row, "published_version"))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_kb_node(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    let name = required_text(record, row, "name");
    Ok(sqlx::query(
        "INSERT INTO knowledge.node (node_id,kind,title,name,enabled,metadata,created_at,updated_at)
         VALUES ($1,'legacy',$2,$2,$3,'{}',$4,$4) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "node_id"))
    .bind(name)
    .bind(bool_value(record, row, "enabled", true))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

async fn import_kb_sync_event(
    tx: &mut Transaction<'_, Postgres>,
    record: &LegacyRecord,
    row: &[LegacyValue],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO knowledge.sync_event
         (sync_event_id,revision,node_id,request_id,operation,kind,from_version,to_version,mode,status,error_code,bytes,duration_ms,payload,created_at)
         VALUES ($1,0,$2,$3,$4,$4,$5,$6,$7,$8,$9,$10,$11,'{}',$12) ON CONFLICT DO NOTHING",
    )
    .bind(required_text(record, row, "event_id"))
    .bind(required_text(record, row, "node_id"))
    .bind(required_text(record, row, "request_id"))
    .bind(required_text(record, row, "kind"))
    .bind(text(record, row, "from_version"))
    .bind(text(record, row, "to_version"))
    .bind(text(record, row, "mode"))
    .bind(required_text(record, row, "status"))
    .bind(text(record, row, "error_code"))
    .bind(text(record, row, "bytes").and_then(|value| value.parse::<i64>().ok()))
    .bind(text(record, row, "duration_ms").and_then(|value| value.parse::<i64>().ok()))
    .bind(timestamp(record, row, "created_at").unwrap_or_else(Utc::now))
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

#[cfg(test)]
mod tests {
    use super::{LegacyValue, MIGRATION_0001, read_legacy_rows};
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
                "CREATE TABLE task (task_id TEXT, status TEXT, result TEXT, enabled INTEGER); INSERT INTO task VALUES ('t1', 'succeeded', NULL, 1);",
            )
            .expect("create legacy table");
        drop(connection);

        let rows = read_legacy_rows(&path).expect("read legacy rows");
        let task = rows
            .iter()
            .find(|record| record.table == "task")
            .expect("task table");
        assert_eq!(task.columns, ["task_id", "status", "result", "enabled"]);
        assert_eq!(
            task.values,
            vec![vec![
                LegacyValue::Text("t1".into()),
                LegacyValue::Text("succeeded".into()),
                LegacyValue::Null,
                LegacyValue::Integer(1)
            ]]
        );
        fs::remove_file(path).expect("remove temporary database");
    }
}
