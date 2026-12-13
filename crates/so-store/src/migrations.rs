//! Embedded schema migrations, versioned with `PRAGMA user_version`.

use rusqlite::{Connection, TransactionBehavior};

use crate::error::{Result, StoreError};

const V1: &str = "
CREATE TABLE schema_versions (table_name TEXT PRIMARY KEY, version INTEGER NOT NULL);

CREATE TABLE sessions (
  id TEXT PRIMARY KEY, kind TEXT NOT NULL, client TEXT NOT NULL, cwd TEXT, account TEXT,
  pid INTEGER, started_at TEXT NOT NULL, ended_at TEXT, status TEXT NOT NULL
);

CREATE TABLE runs (
  id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL REFERENCES sessions(id),
  parent_run_id TEXT, depth INTEGER NOT NULL DEFAULT 0, name TEXT, agent TEXT, choice_id TEXT,
  harness TEXT NOT NULL, account TEXT, model TEXT, effort TEXT, cwd TEXT, worktree_path TEXT,
  branch TEXT, native_session_id TEXT, state TEXT NOT NULL, review INTEGER NOT NULL DEFAULT 0,
  output_schema TEXT, result_json TEXT, error_kind TEXT, prompt TEXT,
  created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT,
  isolation TEXT NOT NULL DEFAULT 'none', max_turns INTEGER, worktree_base TEXT,
  worktree_repo TEXT, timeout_ms INTEGER
);
CREATE INDEX idx_runs_session ON runs(session_id);
CREATE INDEX idx_runs_state ON runs(state);
CREATE INDEX idx_runs_parent ON runs(parent_run_id);
CREATE INDEX idx_runs_account_state ON runs(account, state);
CREATE INDEX idx_runs_state_created ON runs(state, created_at);

CREATE TABLE attempts (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id),
  account TEXT NOT NULL, pool TEXT, started_at TEXT NOT NULL, ended_at TEXT, outcome TEXT
);
CREATE INDEX idx_attempts_run ON attempts(run_id);

CREATE TABLE events (
  id TEXT PRIMARY KEY, session_id TEXT NOT NULL, run_id TEXT, ts TEXT NOT NULL,
  type TEXT NOT NULL, data_json TEXT NOT NULL
);
CREATE INDEX idx_events_session_ts ON events(session_id, ts, id);
CREATE INDEX idx_events_run_ts ON events(run_id, ts, id);
CREATE INDEX idx_events_ts ON events(ts);

CREATE TABLE messages (
  id TEXT PRIMARY KEY, session_id TEXT NOT NULL, from_run TEXT, to_run TEXT,
  kind TEXT NOT NULL, body TEXT NOT NULL, created_at TEXT NOT NULL, read_at TEXT
);
CREATE INDEX idx_messages_to_run_read ON messages(to_run, read_at);

CREATE TABLE headroom (
  account TEXT NOT NULL, pool TEXT NOT NULL,
  five_hour_remaining_pct REAL, five_hour_resets_at TEXT,
  weekly_remaining_pct REAL, weekly_resets_at TEXT,
  status TEXT NOT NULL, source TEXT NOT NULL, observed_at TEXT NOT NULL,
  PRIMARY KEY (account, pool)
);

CREATE TABLE ledger (
  id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, pool TEXT NOT NULL, run_id TEXT,
  ts TEXT NOT NULL, input_tokens INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0, cost REAL NOT NULL DEFAULT 0
);
CREATE INDEX idx_ledger_account_pool_ts ON ledger(account, pool, ts);

CREATE TABLE flags (
  account TEXT NOT NULL, pool TEXT NOT NULL, until TEXT NOT NULL, reason TEXT NOT NULL,
  PRIMARY KEY (account, pool)
);

CREATE TABLE workflow_cache (
  key_hash TEXT PRIMARY KEY, workflow TEXT NOT NULL, result_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE workflow_runs (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, session_id TEXT, state TEXT NOT NULL,
  args_json TEXT NOT NULL, started_at TEXT NOT NULL, finished_at TEXT
);

CREATE TABLE workflow_steps (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  workflow_run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
  step_index INTEGER NOT NULL, phase TEXT, prompt_hash TEXT NOT NULL, run_id TEXT,
  state TEXT NOT NULL, started_at TEXT NOT NULL, finished_at TEXT,
  UNIQUE (workflow_run_id, step_index)
);

INSERT INTO schema_versions (table_name, version) VALUES
  ('sessions',1),('runs',1),('attempts',1),('events',1),('messages',1),('headroom',1),
  ('ledger',1),('flags',1),('workflow_cache',1),('workflow_runs',1),('workflow_steps',1);
";

const V2: &str = "
-- Per-run extras. No foreign key: the row is written before the run is inserted.
CREATE TABLE run_meta (
  run_id TEXT PRIMARY KEY, checks_json TEXT NOT NULL DEFAULT '[]', fork_from TEXT
);
UPDATE schema_versions SET version = 2 WHERE table_name = 'runs';
";

const V3: &str = "
-- A finished run that was sent a message but found no free slot goes back to `queued`
-- with the text it is to be resumed with.
ALTER TABLE run_meta ADD COLUMN resume_prompt TEXT;
";

const V4: &str = "
-- How a run was routed (the caller's pins), kept so a failover can route again within them.
ALTER TABLE run_meta ADD COLUMN route_json TEXT;
";

const V5: &str = "
-- A workflow run keeps its result (or why it failed) so `workflow_status` can report it later.
ALTER TABLE workflow_runs ADD COLUMN result_json TEXT;
ALTER TABLE workflow_runs ADD COLUMN error TEXT;
";

const V6: &str = "
-- The prompt of a run's current turn (start, resume, review feedback), so a failover
-- re-sends that and not the first prompt; and a failover that is waiting for a free slot.
ALTER TABLE run_meta ADD COLUMN turn_prompt TEXT;
ALTER TABLE run_meta ADD COLUMN failover_json TEXT;
";

const V7: &str = "
-- A queued run moved to another account: its route_decision is announced once it starts.
ALTER TABLE run_meta ADD COLUMN queued_route_json TEXT;
";

const V8: &str = "
-- When the process behind a session started, so a reused pid is not mistaken for it.
ALTER TABLE sessions ADD COLUMN pid_start TEXT;
";

const V9: &str = "
-- Per-run RPC identity proof. NULL on legacy runs deliberately refuses run claims.
ALTER TABLE run_meta ADD COLUMN rpc_token_hash BLOB;
ALTER TABLE workflow_runs ADD COLUMN owner_run_id TEXT;
-- schema_versions is deliberately not touched: V3-V8 also only added columns without
-- bumping it, and only PRAGMA user_version tracks the schema.
";

const V10: &str = "
-- Per-run check attempt limit override; NULL uses config.review.check_attempts.
ALTER TABLE run_meta ADD COLUMN check_attempts INTEGER;
";

const V11: &str = "
ALTER TABLE runs ADD COLUMN checkpoints_json TEXT;
ALTER TABLE runs ADD COLUMN report_json TEXT;
";

const V12: &str = "
-- Per-run opt-out of terse RunReport JSON final instructions (1 = prose, 0/NULL = terse).
ALTER TABLE run_meta ADD COLUMN prose_result INTEGER;
";

const V13: &str = "
-- Keyset pagination indexes for list_runs (created_at DESC, id DESC).
CREATE INDEX IF NOT EXISTS idx_runs_created_id ON runs(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_runs_session_created_id ON runs(session_id, created_at DESC, id DESC);
";

const V14: &str = "
CREATE TABLE mesh_log (
    slot INTEGER PRIMARY KEY CHECK (slot IN (0, 1)),
    history TEXT NOT NULL,
    invite_digest TEXT,
    endpoint_id TEXT
);
CREATE TABLE mesh_status (
    endpoint_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    received_at INTEGER NOT NULL
);
";

const V15: &str = "
CREATE TABLE mesh_account_flags (
    account TEXT NOT NULL,
    pool TEXT NOT NULL,
    until TEXT NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY (account, pool)
);
";

const V16: &str = "
-- A store-wide, strictly increasing sequence on events. A Remote run's events reach the
-- origin by this number, so a replay after a reconnect is idempotent (SPEC 22.6).
CREATE TABLE event_seq (id INTEGER PRIMARY KEY CHECK (id = 1), last INTEGER NOT NULL);
ALTER TABLE events ADD COLUMN seq INTEGER;
UPDATE events SET seq = rowid;
INSERT INTO event_seq (id, last) SELECT 1, COALESCE(MAX(seq), 0) FROM events;
CREATE UNIQUE INDEX idx_events_seq ON events(seq);
-- Origin side: one row per mirrored run. `root_run_id` is NULL for the run that was
-- dispatched and names it for the runs it spawned on the Machine. `remote_seq` is the
-- durable cursor of the root's event stream.
CREATE TABLE remote_runs (
    run_id TEXT PRIMARY KEY,
    machine TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    remote_run_id TEXT NOT NULL,
    root_run_id TEXT,
    repo_id TEXT,
    base_commit TEXT,
    remote_branch TEXT,
    remote_seq INTEGER NOT NULL DEFAULT 0,
    -- What the Machine last said about joining the run, shown as `on <machine>: <command>`.
    join_command TEXT,
    join_cwd TEXT,
    -- The Machine was told the result arrived (roots only); until then the follower resumes.
    result_acked INTEGER NOT NULL DEFAULT 0,
    UNIQUE (machine_id, remote_run_id)
);
CREATE INDEX idx_remote_runs_root ON remote_runs(root_run_id);
-- Host side: an origin cancelled a run before its spawn arrived (or while it was in flight and
-- found nothing): a spawn with that id is refused.
CREATE TABLE remote_cancelled (
    origin_machine_id TEXT NOT NULL,
    origin_run_id TEXT NOT NULL,
    cancelled_at TEXT NOT NULL,
    PRIMARY KEY (origin_machine_id, origin_run_id)
);
-- Host side: the run a Machine started for an origin. The result stays until acknowledged.
CREATE TABLE remote_origin (
    run_id TEXT PRIMARY KEY,
    origin_machine_id TEXT NOT NULL,
    origin_machine TEXT NOT NULL,
    origin_session_id TEXT NOT NULL,
    origin_run_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    repo_id TEXT NOT NULL,
    base_commit TEXT NOT NULL,
    acked_seq INTEGER NOT NULL DEFAULT 0,
    result_acked INTEGER NOT NULL DEFAULT 0,
    UNIQUE (origin_machine_id, origin_run_id)
);
";

const V17: &str = "
ALTER TABLE remote_runs ADD COLUMN spawn_policy TEXT;
CREATE TABLE superseded_remote_attempts(
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    machine TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    remote_run_id TEXT NOT NULL,
    outcome TEXT NOT NULL DEFAULT 'superseded',
    cancelled INTEGER NOT NULL DEFAULT 0,
    UNIQUE(run_id,machine_id)
);
";

/// Ordered migrations; entry `i` brings the database to version `i + 1`.
const MIGRATIONS: &[&str] = &[
    V1, V2, V3, V4, V5, V6, V7, V8, V9, V10, V11, V12, V13, V14, V15, V16, V17,
];

/// Latest schema version known to this build.
pub fn latest_version() -> i64 {
    MIGRATIONS.len() as i64
}

/// Applies pending migrations inside one immediate transaction (safe under concurrent opens).
pub fn migrate(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if current < 0 {
        return Err(StoreError::InvalidSchemaVersion(current));
    }
    if current > latest_version() {
        return Err(StoreError::SchemaTooNew {
            found: current,
            supported: latest_version(),
        });
    }
    for (i, sql) in MIGRATIONS.iter().enumerate().skip(current as usize) {
        tx.execute_batch(sql)?;
        tx.execute_batch(&format!("PRAGMA user_version = {}", i + 1))?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn run_report_migrates_existing_v9_file_without_changing_raw_result() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        for sql in super::MIGRATIONS.iter().take(9) {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 9;
             INSERT INTO sessions (id, kind, client, started_at, status)
                 VALUES ('session', 'orchestrator', 'test', '2026-01-01T00:00:00Z', 'active');
             INSERT INTO runs (id, session_id, harness, state, created_at, result_json)
                 VALUES ('legacy', 'session', 'codex', 'succeeded', '2026-01-01T00:00:00Z', '42');",
        )
        .unwrap();
        drop(conn);

        let store = crate::Store::open(&path).unwrap();
        assert_eq!(store.schema_version().unwrap(), super::latest_version());
        assert!(!store.get_run_prose_result("legacy").unwrap());
        let row = store.get_run("legacy").unwrap().unwrap();
        assert!(row.checkpoints_json.is_none());
        assert!(row.report_json.is_none());
        assert_eq!(row.result_json.as_deref(), Some("42"));
    }

    #[test]
    fn run_identity_migrates_from_v8_without_authenticating_old_runs() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        for sql in super::MIGRATIONS.iter().take(8) {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 8; INSERT INTO run_meta (run_id) VALUES ('legacy');",
        )
        .unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            8
        );
        super::migrate(&mut conn).unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            super::latest_version()
        );
        let hash: Option<Vec<u8>> = conn
            .query_row(
                "SELECT rpc_token_hash FROM run_meta WHERE run_id = 'legacy'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(hash.is_none());
    }

    #[test]
    fn event_sequence_migrates_from_v15_and_keeps_order() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        for sql in super::MIGRATIONS.iter().take(15) {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 15;
             INSERT INTO events (id, session_id, run_id, ts, type, data_json)
                 VALUES ('a', 's', 'r', '2026-01-01T00:00:00Z', 'progress', '{}'),
                        ('b', 's', 'r', '2026-01-01T00:00:01Z', 'progress', '{}');",
        )
        .unwrap();
        super::migrate(&mut conn).unwrap();
        let seqs: Vec<i64> = conn
            .prepare("SELECT seq FROM events ORDER BY seq")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(seqs, vec![1, 2]);
        let last: i64 = conn
            .query_row("SELECT last FROM event_seq WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(last, 2);
        assert!(
            conn.execute(
                "INSERT INTO events (id, session_id, ts, type, data_json, seq)
                 VALUES ('c', 's', 't', 'progress', '{}', 2)",
                [],
            )
            .is_err(),
            "a sequence number is never reused"
        );
        for table in ["remote_runs", "remote_origin"] {
            conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap();
        }
    }
}
