-- Coglink Center PostgreSQL schema. Kept as one transaction by PgStorage::migrate.
CREATE SCHEMA IF NOT EXISTS admin;
CREATE SCHEMA IF NOT EXISTS forward;
CREATE SCHEMA IF NOT EXISTS knowledge;

CREATE TABLE IF NOT EXISTS admin.user (
    user_id TEXT PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    display_name TEXT,
    role TEXT NOT NULL DEFAULT 'viewer',
    disabled BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_login_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS admin.session (
    session_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES admin.user(user_id) ON DELETE CASCADE,
    csrf_hash TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ,
    ip TEXT,
    user_agent TEXT,
    revoked_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS admin.token (
    token_id TEXT PRIMARY KEY,
    user_id TEXT REFERENCES admin.user(user_id) ON DELETE SET NULL,
    name TEXT NOT NULL DEFAULT '',
    token_hash TEXT NOT NULL UNIQUE,
    scopes JSONB NOT NULL DEFAULT '[]',
    role TEXT NOT NULL DEFAULT 'viewer',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    last_used_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ
);
ALTER TABLE admin.token ADD COLUMN IF NOT EXISTS token_prefix TEXT NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS admin.audit (
    audit_id TEXT PRIMARY KEY,
    user_id TEXT,
    actor_type TEXT,
    actor_id TEXT,
    action TEXT,
    resource_type TEXT,
    resource_id TEXT,
    request_id TEXT,
    ip TEXT,
    result TEXT,
    error_code TEXT,
    detail_json JSONB NOT NULL DEFAULT '{}',
    operation TEXT NOT NULL,
    resource TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS admin.login_lock (
    email TEXT PRIMARY KEY,
    failures INTEGER NOT NULL DEFAULT 0,
    first_failure_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS forward.principal (
    principal_id TEXT PRIMARY KEY,
    role TEXT NOT NULL DEFAULT 'edge',
    entity_id TEXT NOT NULL DEFAULT '',
    device_code TEXT,
    install_id TEXT,
    superseded_by TEXT,
    name TEXT,
    secret_hash TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    capabilities_json JSONB NOT NULL DEFAULT '[]',
    client_version TEXT,
    reenroll_required_at TIMESTAMPTZ,
    purged_at TIMESTAMPTZ,
    purge_reason TEXT,
    evicted_by_device_id TEXT,
    kind TEXT,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS forward.edge_enroll_token (
    enroll_id TEXT PRIMARY KEY,
    token_id TEXT,
    token_hash TEXT NOT NULL UNIQUE,
    batch_label TEXT,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    max_uses INTEGER,
    used_count INTEGER NOT NULL DEFAULT 0,
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS forward.edge_enroll_event (
    event_id TEXT PRIMARY KEY,
    token_id TEXT,
    device_id TEXT,
    enroll_id TEXT,
    install_id TEXT,
    result TEXT,
    client_ip TEXT,
    client_version TEXT,
    event_type TEXT,
    payload JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS forward.task (
    task_id TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL,
    request_id TEXT,
    client_id TEXT,
    device_id TEXT,
    conn_id TEXT,
    action TEXT NOT NULL,
    input JSONB NOT NULL DEFAULT '{}',
    params_md5 TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending','dispatched','running','succeeded','failed','timeout_not_started','timeout_unknown','cancelled')),
    outcome TEXT,
    deadline_at TIMESTAMPTZ,
    result JSONB,
    error_code TEXT,
    error_json JSONB,
    exit_code INTEGER,
    duration_ms INTEGER,
    cancel_requested_at TIMESTAMPTZ,
    dispatched_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ,
    last_progress_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_task_principal_created ON forward.task(principal_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_task_status ON forward.task(status);
CREATE TABLE IF NOT EXISTS forward.task_event (
    event_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES forward.task(task_id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    phase TEXT,
    data_json JSONB NOT NULL DEFAULT '{}',
    payload JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_task_event_task ON forward.task_event(task_id, event_id);
CREATE TABLE IF NOT EXISTS forward.task_output (
    output_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL UNIQUE REFERENCES forward.task(task_id) ON DELETE CASCADE,
    stream TEXT NOT NULL,
    content TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    head BYTEA,
    tail BYTEA,
    md5 TEXT,
    size BIGINT NOT NULL DEFAULT 0,
    file_path TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(task_id, stream, sequence)
);
CREATE TABLE IF NOT EXISTS forward.websocket_outbox (
    outbox_id BIGSERIAL PRIMARY KEY,
    event_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at TIMESTAMPTZ,
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_websocket_outbox_pending
    ON forward.websocket_outbox(created_at, outbox_id) WHERE sent_at IS NULL;

CREATE TABLE IF NOT EXISTS knowledge.embedding_config (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE,
    model_name TEXT NOT NULL,
    model_revision TEXT NOT NULL,
    embedding_dim INTEGER NOT NULL CHECK (embedding_dim > 0),
    vector_format TEXT NOT NULL DEFAULT 'f32le',
    sqlite_vec_ver TEXT NOT NULL,
    tokenizer_ver TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS knowledge.chunks (
    center_id TEXT PRIMARY KEY,
    title TEXT,
    content TEXT NOT NULL,
    service TEXT,
    error_code TEXT,
    version TEXT,
    metadata JSONB NOT NULL DEFAULT '{}',
    title_tokens TEXT NOT NULL DEFAULT '',
    content_tokens TEXT NOT NULL DEFAULT '',
    service_tokens TEXT NOT NULL DEFAULT '',
    error_code_tokens TEXT NOT NULL DEFAULT '',
    revision BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    embedding BYTEA,
    embedding_sha256 TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_chunks_revision ON knowledge.chunks(revision);
CREATE TABLE IF NOT EXISTS knowledge.change_log (
    revision BIGINT PRIMARY KEY,
    center_id TEXT NOT NULL,
    operation TEXT NOT NULL CHECK (operation IN ('add','update','delete')),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS knowledge.blob (
    blob_id TEXT PRIMARY KEY,
    md5 TEXT UNIQUE,
    content BYTEA NOT NULL,
    size BIGINT NOT NULL DEFAULT 0,
    sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS knowledge.release (
    release_id TEXT PRIMARY KEY,
    major INTEGER,
    minor INTEGER,
    version TEXT UNIQUE,
    base_version TEXT,
    summary TEXT,
    manifest_md5 TEXT,
    created_by TEXT,
    revision BIGINT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS knowledge.release_file (
    release_id TEXT NOT NULL REFERENCES knowledge.release(release_id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    blob_id TEXT REFERENCES knowledge.blob(blob_id),
    blob_md5 TEXT,
    size BIGINT,
    PRIMARY KEY (release_id, path)
);
CREATE TABLE IF NOT EXISTS knowledge.submission (
    submission_id TEXT PRIMARY KEY,
    node_id TEXT,
    base_version TEXT,
    summary TEXT,
    dedupe_key TEXT,
    principal_id TEXT,
    status TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    reviewed_at TIMESTAMPTZ,
    reviewed_by TEXT,
    review_comment TEXT,
    staged_at TIMESTAMPTZ,
    staged_revision BIGINT,
    published_version TEXT
);
CREATE TABLE IF NOT EXISTS knowledge.node (
    node_id TEXT PRIMARY KEY,
    parent_id TEXT REFERENCES knowledge.node(node_id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    title TEXT,
    name TEXT,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    content TEXT,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS knowledge.sync_event (
    sync_event_id TEXT PRIMARY KEY,
    revision BIGINT NOT NULL DEFAULT 0,
    node_id TEXT,
    request_id TEXT,
    operation TEXT NOT NULL,
    kind TEXT,
    from_version TEXT,
    to_version TEXT,
    mode TEXT,
    status TEXT,
    error_code TEXT,
    bytes BIGINT,
    duration_ms BIGINT,
    payload JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
