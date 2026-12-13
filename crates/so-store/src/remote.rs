//! Remote runs (SPEC 22.6): the origin's mirror rows and event cursors, and the host's record
//! of who a run belongs to and whether its result was acknowledged.

use rusqlite::{OptionalExtension, Row, TransactionBehavior, params};
use so_core::Event;

use crate::codec::{enum_to_sql, ts_to_sql};
use crate::error::Result;
use crate::events::append_event_on;
use crate::store::Store;

/// A run mirrored on the origin Machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRunRow {
    pub run_id: String,
    pub machine: String,
    pub machine_id: String,
    pub remote_run_id: String,
    /// The mirrored run that was dispatched, for a run it spawned on the Machine.
    pub root_run_id: Option<String>,
    pub repo_id: Option<String>,
    pub base_commit: Option<String>,
    pub remote_branch: Option<String>,
    /// Highest event sequence number applied (roots only).
    pub remote_seq: u64,
    /// How to join the run on its Machine, as that Machine last reported it.
    pub join_command: Option<String>,
    pub join_cwd: Option<String>,
}

/// A run a Machine hosts for another Machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteOriginRow {
    pub run_id: String,
    pub origin_machine_id: String,
    pub origin_machine: String,
    pub origin_session_id: String,
    pub origin_run_id: String,
    pub session_id: String,
    pub repo_id: String,
    pub base_commit: String,
    pub acked_seq: u64,
    pub result_acked: bool,
}

/// What [`Store::apply_remote_event`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyRemote {
    /// Stored; the local event sequence number is attached when an event was written.
    Applied(Option<u64>),
    /// The cursor was already at or past this sequence number.
    Duplicate,
}

const RUN_COLS: &str = "run_id, machine, machine_id, remote_run_id, root_run_id, repo_id, base_commit, remote_branch, remote_seq, join_command, join_cwd";

fn map_run(r: &Row<'_>) -> rusqlite::Result<RemoteRunRow> {
    let seq: i64 = r.get(8)?;
    Ok(RemoteRunRow {
        run_id: r.get(0)?,
        machine: r.get(1)?,
        machine_id: r.get(2)?,
        remote_run_id: r.get(3)?,
        root_run_id: r.get(4)?,
        repo_id: r.get(5)?,
        base_commit: r.get(6)?,
        remote_branch: r.get(7)?,
        remote_seq: u64::try_from(seq).unwrap_or(0),
        join_command: r.get(9)?,
        join_cwd: r.get(10)?,
    })
}

const ORIGIN_COLS: &str = "run_id, origin_machine_id, origin_machine, origin_session_id, origin_run_id, session_id, repo_id, base_commit, acked_seq, result_acked";

fn map_origin(r: &Row<'_>) -> rusqlite::Result<RemoteOriginRow> {
    let acked: i64 = r.get(8)?;
    Ok(RemoteOriginRow {
        run_id: r.get(0)?,
        origin_machine_id: r.get(1)?,
        origin_machine: r.get(2)?,
        origin_session_id: r.get(3)?,
        origin_run_id: r.get(4)?,
        session_id: r.get(5)?,
        repo_id: r.get(6)?,
        base_commit: r.get(7)?,
        acked_seq: u64::try_from(acked).unwrap_or(0),
        result_acked: r.get::<_, i64>(9)? != 0,
    })
}

impl Store {
    /// Switch the one authoritative cursor only if the old attempt is still current.
    /// An intervening cancellation, result or review must win over a late spawn reply.
    pub fn replace_remote_attempt(&self, old: &RemoteRunRow, new: &RemoteRunRow) -> Result<bool> {
        let mut conn = self.conn();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed=tx.execute(
            "UPDATE remote_runs SET machine=?1,machine_id=?2,remote_run_id=?3,remote_seq=0,
             remote_branch=NULL,join_cwd=NULL,join_command=NULL
             WHERE run_id=?4 AND machine_id=?5 AND remote_run_id=?6 AND remote_seq=?7
             AND result_acked=0 AND root_run_id IS NULL
             AND EXISTS (SELECT 1 FROM runs WHERE id=?4 AND state IN ('starting','running','queued'))",
            params![new.machine,new.machine_id,new.remote_run_id,old.run_id,old.machine_id,old.remote_run_id,old.remote_seq as i64])?;
        if changed != 1 {
            return Ok(false);
        }
        tx.execute("INSERT INTO superseded_remote_attempts(run_id,machine,machine_id,remote_run_id) VALUES(?1,?2,?3,?4)",
            params![old.run_id,old.machine,old.machine_id,old.remote_run_id])?;
        tx.execute("UPDATE runs SET branch=NULL WHERE id=?1", [&old.run_id])?;
        tx.commit()?;
        Ok(true)
    }

    pub fn remote_policy(&self, id: &str) -> Result<Option<String>> {
        Ok(self.conn().query_row(
            "SELECT spawn_policy FROM remote_runs WHERE run_id=?1",
            [id],
            |r| r.get(0),
        )?)
    }

    pub fn prior_remote_attempts(&self, id: &str) -> Result<Vec<(String, String)>> {
        let conn = self.conn();
        let mut statement = conn.prepare(
            "SELECT machine,machine_id FROM superseded_remote_attempts WHERE run_id=?1 ORDER BY id",
        )?;
        Ok(statement
            .query_map([id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn pending_remote_cancellations(&self) -> Result<Vec<(String, String)>> {
        let conn = self.conn();
        let mut statement = conn.prepare(
            "SELECT run_id,machine_id FROM superseded_remote_attempts WHERE cancelled=0",
        )?;
        Ok(statement
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn mark_remote_cancelled(&self, id: &str, host: &str) -> Result<()> {
        self.conn().execute(
            "UPDATE superseded_remote_attempts SET cancelled=1 WHERE run_id=?1 AND machine_id=?2",
            params![id, host],
        )?;
        Ok(())
    }

    pub fn insert_remote_run(&self, row: &RemoteRunRow) -> Result<()> {
        self.conn().execute(
            &format!(
                "INSERT INTO remote_runs ({RUN_COLS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)"
            ),
            params![
                row.run_id,
                row.machine,
                row.machine_id,
                row.remote_run_id,
                row.root_run_id,
                row.repo_id,
                row.base_commit,
                row.remote_branch,
                row.remote_seq as i64,
                row.join_command,
                row.join_cwd
            ],
        )?;
        Ok(())
    }

    pub fn get_remote_run(&self, run_id: &str) -> Result<Option<RemoteRunRow>> {
        Ok(self
            .conn()
            .query_row(
                &format!("SELECT {RUN_COLS} FROM remote_runs WHERE run_id = ?1"),
                [run_id],
                map_run,
            )
            .optional()?)
    }

    /// The mirror of the run `remote_run_id` on the Machine `machine_id`.
    pub fn get_remote_run_by_remote(
        &self,
        machine_id: &str,
        remote_run_id: &str,
    ) -> Result<Option<RemoteRunRow>> {
        Ok(self
            .conn()
            .query_row(
                &format!(
                    "SELECT {RUN_COLS} FROM remote_runs WHERE machine_id = ?1 AND remote_run_id = ?2"
                ),
                params![machine_id, remote_run_id],
                map_run,
            )
            .optional()?)
    }

    /// The Machine of every mirrored run, by run id.
    pub fn remote_machines(&self) -> Result<std::collections::HashMap<String, String>> {
        let conn = self.conn();
        let mut st = conn.prepare("SELECT run_id, machine FROM remote_runs")?;
        let rows = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Mirrored runs that were dispatched (not their children) whose Machine has not yet been
    /// told the result arrived, finished here or not.
    pub fn list_open_remote_roots(&self) -> Result<Vec<RemoteRunRow>> {
        let conn = self.conn();
        let cols = RUN_COLS
            .split(", ")
            .map(|c| format!("remote_runs.{c}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut st = conn.prepare(&format!(
            "SELECT {cols} FROM remote_runs JOIN runs ON runs.id = remote_runs.run_id \
             WHERE remote_runs.root_run_id IS NULL AND remote_runs.result_acked = 0 \
             ORDER BY runs.created_at"
        ))?;
        let rows = st.query_map([], map_run)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Machines (by id) a run of the repository `repo_id` was ever sent to: the ones whose Repo
    /// cache holds it.
    pub fn remote_machines_with_repo(&self, repo_id: &str) -> Result<Vec<String>> {
        let conn = self.conn();
        let mut st =
            conn.prepare("SELECT DISTINCT machine_id FROM remote_runs WHERE repo_id = ?1")?;
        let rows = st.query_map(params![repo_id], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Host side: remembers that the origin cancelled `origin_run_id` before it was started.
    pub fn insert_remote_tombstone(
        &self,
        origin_machine_id: &str,
        origin_run_id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        self.conn().execute(
            "INSERT OR IGNORE INTO remote_cancelled VALUES (?1, ?2, ?3)",
            params![origin_machine_id, origin_run_id, ts_to_sql(&at)],
        )?;
        Ok(())
    }

    /// Host side: whether the origin cancelled `origin_run_id` before it was started.
    pub fn has_remote_tombstone(
        &self,
        origin_machine_id: &str,
        origin_run_id: &str,
    ) -> Result<bool> {
        Ok(self
            .conn()
            .query_row(
                "SELECT 1 FROM remote_cancelled WHERE origin_machine_id = ?1 AND origin_run_id = ?2",
                params![origin_machine_id, origin_run_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// Host side: forgets tombstones older than `before`.
    pub fn prune_remote_tombstones(&self, before: chrono::DateTime<chrono::Utc>) -> Result<()> {
        self.conn().execute(
            "DELETE FROM remote_cancelled WHERE cancelled_at < ?1",
            params![ts_to_sql(&before)],
        )?;
        Ok(())
    }

    /// Records that the Machine acknowledged the result of the root `run_id`.
    pub fn set_remote_result_acked(&self, run_id: &str) -> Result<()> {
        self.conn().execute(
            "UPDATE remote_runs SET result_acked = 1 WHERE run_id = ?1",
            params![run_id],
        )?;
        Ok(())
    }

    /// Whether the Machine acknowledged the result of the root `run_id`.
    pub fn remote_result_acked(&self, run_id: &str) -> Result<bool> {
        Ok(self
            .conn()
            .query_row(
                "SELECT result_acked FROM remote_runs WHERE run_id = ?1",
                params![run_id],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some_and(|v| v != 0))
    }

    /// Host side: every run a Machine started for an origin that has not acknowledged it.
    pub fn list_unacked_remote_origins(&self) -> Result<Vec<RemoteOriginRow>> {
        let conn = self.conn();
        let mut st = conn.prepare(&format!(
            "SELECT {ORIGIN_COLS} FROM remote_origin WHERE result_acked = 0"
        ))?;
        let rows = st.query_map([], map_origin)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Host side: gives up on an origin that will not take the result. The events of the run
    /// and the runs it spawned are dropped and the run counts as acknowledged, so ordinary
    /// retention applies to what is left.
    pub fn purge_remote_origin(&self, run_id: &str) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "WITH RECURSIVE tree(id) AS (SELECT ?1 UNION SELECT r.id FROM runs r \
             JOIN tree t ON r.parent_run_id = t.id) \
             DELETE FROM events WHERE run_id IN (SELECT id FROM tree)",
            params![run_id],
        )?;
        tx.execute(
            "UPDATE remote_origin SET result_acked = 1 WHERE run_id = ?1",
            params![run_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Records the branch and join information the Machine last reported.
    pub fn set_remote_info(
        &self,
        run_id: &str,
        branch: Option<&str>,
        join_command: Option<&str>,
        join_cwd: Option<&str>,
    ) -> Result<()> {
        self.conn().execute(
            "UPDATE remote_runs SET remote_branch = COALESCE(?2, remote_branch), \
             join_command = COALESCE(?3, join_command), join_cwd = COALESCE(?4, join_cwd) \
             WHERE run_id = ?1",
            params![run_id, branch, join_command, join_cwd],
        )?;
        Ok(())
    }

    /// Inserts a mirrored run and its remote row together.
    pub fn insert_run_with_remote(&self, run: &crate::RunRow, remote: &RemoteRunRow) -> Result<()> {
        self.insert_remote_with_policy(run, remote, None)
    }
    pub fn insert_remote_with_policy(
        &self,
        run: &crate::RunRow,
        remote: &RemoteRunRow,
        policy: Option<&str>,
    ) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::runs::insert_run_on(&tx, run)?;
        tx.execute(
            &format!(
                "INSERT INTO remote_runs ({RUN_COLS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)"
            ),
            params![
                remote.run_id,
                remote.machine,
                remote.machine_id,
                remote.remote_run_id,
                remote.root_run_id,
                remote.repo_id,
                remote.base_commit,
                remote.remote_branch,
                remote.remote_seq as i64,
                remote.join_command,
                remote.join_cwd
            ],
        )?;
        if let Some(policy) = policy {
            tx.execute(
                "UPDATE remote_runs SET spawn_policy=?1 WHERE run_id=?2",
                params![policy, remote.run_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Stores `event` and `message` (if any) and moves the root's cursor to `seq` in one
    /// transaction. A `seq` that is not above the cursor changes nothing, so a replay is
    /// harmless.
    pub fn apply_remote_event(
        &self,
        root: &str,
        seq: u64,
        event: Option<&Event>,
        message: Option<&crate::MessageRow>,
    ) -> Result<ApplyRemote> {
        let mut conn = self.conn();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cursor: i64 = tx.query_row(
            "SELECT remote_seq FROM remote_runs WHERE run_id = ?1",
            [root],
            |r| r.get(0),
        )?;
        if u64::try_from(cursor).unwrap_or(0) >= seq {
            return Ok(ApplyRemote::Duplicate);
        }
        let local = event.map(|e| append_event_on(&tx, e)).transpose()?;
        if let Some(message) = message {
            crate::messages::insert_message_on(&tx, message)?;
        }
        tx.execute(
            "UPDATE remote_runs SET remote_seq = ?2 WHERE run_id = ?1",
            params![root, seq as i64],
        )?;
        tx.commit()?;
        Ok(ApplyRemote::Applied(local))
    }

    /// Forgets a hosted run whose spawn failed.
    pub fn delete_remote_origin(&self, run_id: &str) -> Result<()> {
        self.conn()
            .execute("DELETE FROM remote_origin WHERE run_id = ?1", [run_id])?;
        Ok(())
    }

    /// The runs of the tree rooted at `root` (itself first) with their states.
    pub fn run_tree_states(&self, root: &str) -> Result<Vec<(String, so_core::RunState)>> {
        let conn = self.conn();
        let mut st = conn.prepare_cached(
            "WITH RECURSIVE tree(id, depth) AS (SELECT ?1, 0 UNION ALL \
             SELECT r.id, t.depth + 1 FROM runs r JOIN tree t ON r.parent_run_id = t.id) \
             SELECT runs.id, runs.state FROM tree JOIN runs ON runs.id = tree.id \
             ORDER BY tree.depth, runs.created_at, runs.id",
        )?;
        let rows = st.query_map([root], |r| {
            Ok((r.get::<_, String>(0)?, crate::codec::get_enum(r, 1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn insert_remote_origin(&self, row: &RemoteOriginRow) -> Result<()> {
        self.conn().execute(
            &format!(
                "INSERT INTO remote_origin ({ORIGIN_COLS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)"
            ),
            params![
                row.run_id,
                row.origin_machine_id,
                row.origin_machine,
                row.origin_session_id,
                row.origin_run_id,
                row.session_id,
                row.repo_id,
                row.base_commit,
                row.acked_seq as i64,
                i64::from(row.result_acked)
            ],
        )?;
        Ok(())
    }

    pub fn get_remote_origin(&self, run_id: &str) -> Result<Option<RemoteOriginRow>> {
        Ok(self
            .conn()
            .query_row(
                &format!("SELECT {ORIGIN_COLS} FROM remote_origin WHERE run_id = ?1"),
                [run_id],
                map_origin,
            )
            .optional()?)
    }

    /// The run an origin dispatched, found by the origin's own run id.
    pub fn get_remote_origin_by_origin(
        &self,
        origin_machine_id: &str,
        origin_run_id: &str,
    ) -> Result<Option<RemoteOriginRow>> {
        Ok(self
            .conn()
            .query_row(
                &format!(
                    "SELECT {ORIGIN_COLS} FROM remote_origin \
                     WHERE origin_machine_id = ?1 AND origin_run_id = ?2"
                ),
                params![origin_machine_id, origin_run_id],
                map_origin,
            )
            .optional()?)
    }

    /// Records that the origin applied events up to `seq`; with `result` also that it has
    /// the result, which lets the host forget it. The cursor never moves back.
    pub fn ack_remote_origin(&self, run_id: &str, seq: u64, result: bool) -> Result<()> {
        self.conn().execute(
            "UPDATE remote_origin SET acked_seq = MAX(acked_seq, ?2), \
             result_acked = MAX(result_acked, ?3) WHERE run_id = ?1",
            params![run_id, seq as i64, i64::from(result)],
        )?;
        Ok(())
    }

    /// The session a host keeps for an origin's session. Created on first use, and reopened
    /// when it had ended.
    pub fn ensure_remote_session(
        &self,
        id: &str,
        client: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let conn = self.conn();
        conn.execute(
            "INSERT INTO sessions (id, kind, client, started_at, status) \
             VALUES (?1, ?2, ?3, ?4, 'active') \
             ON CONFLICT(id) DO UPDATE SET status = 'active', ended_at = NULL",
            params![
                id,
                enum_to_sql(&so_core::SessionKind::Remote),
                client,
                ts_to_sql(&now)
            ],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use so_core::EventType;

    fn event(session: &str, run: &str) -> Event {
        Event {
            id: so_core::new_id(),
            session_id: session.into(),
            run_id: Some(run.into()),
            ts: Utc::now(),
            event_type: EventType::Progress,
            data: serde_json::json!({}),
        }
    }

    fn test_run(id: &str) -> crate::RunRow {
        let mut row = crate::runs::tests::run("s", None);
        row.id = id.into();
        row
    }

    fn mirror(store: &Store, run: &str) {
        store
            .insert_remote_run(&RemoteRunRow {
                run_id: run.into(),
                machine: "b".into(),
                machine_id: "id-b".into(),
                remote_run_id: format!("remote-{run}"),
                root_run_id: None,
                repo_id: None,
                base_commit: None,
                remote_branch: None,
                remote_seq: 0,
                join_command: None,
                join_cwd: None,
            })
            .unwrap();
    }

    #[test]
    fn event_sequence_numbers_increase_and_are_never_reused() {
        let s = Store::open_in_memory().unwrap();
        for _ in 0..3 {
            s.append_event(&event("s", "r")).unwrap();
        }
        let seqs: Vec<u64> = s
            .events_of_tree_after("r", 0, 10)
            .unwrap()
            .into_iter()
            .map(|(seq, _)| seq)
            .collect();
        assert_eq!(seqs, vec![1, 2, 3]);
        s.prune_events_before(Utc::now() + chrono::Duration::seconds(1))
            .unwrap();
        s.append_event(&event("s", "r")).unwrap();
        assert_eq!(s.last_tree_seq("r").unwrap(), 4);
    }

    #[test]
    fn the_event_stream_of_a_run_covers_its_children_and_resumes_after_a_cursor() {
        let s = Store::open_in_memory().unwrap();
        s.insert_session(&crate::SessionRow {
            id: "s".into(),
            kind: so_core::SessionKind::Remote,
            client: "a".into(),
            cwd: None,
            account: None,
            pid: None,
            started_at: Utc::now(),
            ended_at: None,
            status: "active".into(),
        })
        .unwrap();
        for (id, parent) in [("root", None), ("child", Some("root")), ("other", None)] {
            let mut row = test_run(id);
            row.parent_run_id = parent.map(Into::into);
            s.insert_run(&row).unwrap();
        }
        for run in ["root", "child", "other", "child", "root"] {
            s.append_event(&event("s", run)).unwrap();
        }
        let all = s.events_of_tree_after("root", 0, 10).unwrap();
        assert_eq!(all.len(), 4);
        let rest = s.events_of_tree_after("root", all[1].0, 10).unwrap();
        assert_eq!(rest.len(), 2);
        assert!(rest.iter().all(|(seq, _)| *seq > all[1].0));
        assert_eq!(s.events_of_tree_after("root", 0, 2).unwrap().len(), 2);
    }

    #[test]
    fn mesh_004_replacement_requires_current_attempt_and_resets_cursor() {
        let s = Store::open_in_memory().unwrap();
        s.insert_session(&crate::SessionRow {
            id: "s".into(),
            kind: so_core::SessionKind::Orchestrator,
            client: "a".into(),
            cwd: None,
            account: None,
            pid: None,
            started_at: Utc::now(),
            ended_at: None,
            status: "active".into(),
        })
        .unwrap();
        let mut row = test_run("m");
        row.state = so_core::RunState::Running;
        s.insert_run(&row).unwrap();
        mirror(&s, "m");
        let prior = s.get_remote_run("m").unwrap().unwrap();
        let mut next = prior.clone();
        next.machine = "c".into();
        next.machine_id = "id-c".into();
        next.remote_run_id = "remote-c".into();
        assert!(s.replace_remote_attempt(&prior, &next).unwrap());
        assert!(!s.replace_remote_attempt(&prior, &next).unwrap());
        assert_eq!(s.get_remote_run("m").unwrap(), Some(next));
    }

    #[test]
    fn applying_an_event_twice_stores_it_once_and_the_cursor_never_moves_back() {
        let s = Store::open_in_memory().unwrap();
        s.insert_session(&crate::SessionRow {
            id: "s".into(),
            kind: so_core::SessionKind::Orchestrator,
            client: "a".into(),
            cwd: None,
            account: None,
            pid: None,
            started_at: Utc::now(),
            ended_at: None,
            status: "active".into(),
        })
        .unwrap();
        s.insert_run(&test_run("m")).unwrap();
        mirror(&s, "m");
        let e = event("s", "m");
        assert!(matches!(
            s.apply_remote_event("m", 5, Some(&e), None).unwrap(),
            ApplyRemote::Applied(Some(_))
        ));
        assert_eq!(
            s.apply_remote_event("m", 5, Some(&event("s", "m")), None)
                .unwrap(),
            ApplyRemote::Duplicate
        );
        assert_eq!(
            s.apply_remote_event("m", 3, Some(&event("s", "m")), None)
                .unwrap(),
            ApplyRemote::Duplicate
        );
        assert_eq!(s.get_remote_run("m").unwrap().unwrap().remote_seq, 5);
        assert_eq!(s.events_of_tree_after("m", 0, 10).unwrap().len(), 1);
        // A skipped event still moves the cursor.
        assert_eq!(
            s.apply_remote_event("m", 6, None, None).unwrap(),
            ApplyRemote::Applied(None)
        );
        assert_eq!(s.get_remote_run("m").unwrap().unwrap().remote_seq, 6);
    }

    #[test]
    fn a_result_is_kept_until_it_is_acknowledged_and_an_ack_is_idempotent() {
        let s = Store::open_in_memory().unwrap();
        let row = RemoteOriginRow {
            run_id: "r".into(),
            origin_machine_id: "a".into(),
            origin_machine: "a".into(),
            origin_session_id: "os".into(),
            origin_run_id: "or".into(),
            session_id: "s".into(),
            repo_id: "x".into(),
            base_commit: "y".into(),
            acked_seq: 0,
            result_acked: false,
        };
        s.insert_remote_origin(&row).unwrap();
        assert!(
            s.insert_remote_origin(&RemoteOriginRow {
                run_id: "r2".into(),
                ..row.clone()
            })
            .is_err()
        );
        s.ack_remote_origin("r", 7, false).unwrap();
        s.ack_remote_origin("r", 3, true).unwrap();
        s.ack_remote_origin("r", 3, false).unwrap();
        let got = s.get_remote_origin("r").unwrap().unwrap();
        assert_eq!((got.acked_seq, got.result_acked), (7, true));
        assert_eq!(
            s.get_remote_origin_by_origin("a", "or")
                .unwrap()
                .unwrap()
                .run_id,
            "r"
        );
    }

    #[test]
    fn a_remote_session_is_reopened_on_reuse() {
        let s = Store::open_in_memory().unwrap();
        s.ensure_remote_session("r-1", "a", Utc::now()).unwrap();
        s.end_session("r-1", "ended", Utc::now()).unwrap();
        s.ensure_remote_session("r-1", "a", Utc::now()).unwrap();
        let row = s.get_session("r-1").unwrap().unwrap();
        assert_eq!(row.kind, so_core::SessionKind::Remote);
        assert_eq!(row.status, "active");
        assert!(row.ended_at.is_none());
    }

    #[test]
    fn unacknowledged_results_survive_event_pruning() {
        let s = Store::open_in_memory().unwrap();
        s.append_event(&event("s", "kept")).unwrap();
        s.append_event(&event("s", "gone")).unwrap();
        s.insert_remote_origin(&RemoteOriginRow {
            run_id: "kept".into(),
            origin_machine_id: "a".into(),
            origin_machine: "a".into(),
            origin_session_id: "os".into(),
            origin_run_id: "or".into(),
            session_id: "s".into(),
            repo_id: "x".into(),
            base_commit: "y".into(),
            acked_seq: 0,
            result_acked: false,
        })
        .unwrap();
        s.prune_events_before(Utc::now() + chrono::Duration::seconds(1))
            .unwrap();
        assert_eq!(s.events_of_tree_after("kept", 0, 10).unwrap().len(), 1);
        assert!(s.events_of_tree_after("gone", 0, 10).unwrap().is_empty());
        s.ack_remote_origin("kept", 1, true).unwrap();
        s.prune_events_before(Utc::now() + chrono::Duration::seconds(1))
            .unwrap();
        assert!(s.events_of_tree_after("kept", 0, 10).unwrap().is_empty());
    }

    #[test]
    fn a_root_stays_open_until_its_result_is_acknowledged_even_when_finished() {
        let s = Store::open_in_memory().unwrap();
        s.insert_session(&crate::SessionRow {
            id: "s".into(),
            kind: so_core::SessionKind::Orchestrator,
            client: "a".into(),
            cwd: None,
            account: None,
            pid: None,
            started_at: Utc::now(),
            ended_at: None,
            status: "active".into(),
        })
        .unwrap();
        let mut run = test_run("m");
        run.state = so_core::RunState::Succeeded;
        s.insert_run(&run).unwrap();
        mirror(&s, "m");
        assert_eq!(s.list_open_remote_roots().unwrap().len(), 1);
        assert!(!s.remote_result_acked("m").unwrap());
        s.set_remote_result_acked("m").unwrap();
        assert!(s.remote_result_acked("m").unwrap());
        assert!(s.list_open_remote_roots().unwrap().is_empty());
    }

    #[test]
    fn purging_an_origin_drops_its_events_and_counts_it_acknowledged() {
        let s = Store::open_in_memory().unwrap();
        s.append_event(&event("s", "r")).unwrap();
        s.insert_remote_origin(&RemoteOriginRow {
            run_id: "r".into(),
            origin_machine_id: "a".into(),
            origin_machine: "a".into(),
            origin_session_id: "os".into(),
            origin_run_id: "or".into(),
            session_id: "s".into(),
            repo_id: "x".into(),
            base_commit: "y".into(),
            acked_seq: 0,
            result_acked: false,
        })
        .unwrap();
        assert_eq!(s.list_unacked_remote_origins().unwrap().len(), 1);
        s.purge_remote_origin("r").unwrap();
        assert!(s.list_unacked_remote_origins().unwrap().is_empty());
        assert!(s.events_of_tree_after("r", 0, 10).unwrap().is_empty());
    }

    #[test]
    fn a_cancelled_origin_run_leaves_a_tombstone_that_expires() {
        let s = Store::open_in_memory().unwrap();
        assert!(!s.has_remote_tombstone("a", "r").unwrap());
        s.insert_remote_tombstone("a", "r", Utc::now()).unwrap();
        s.insert_remote_tombstone("a", "r", Utc::now()).unwrap();
        assert!(s.has_remote_tombstone("a", "r").unwrap());
        assert!(!s.has_remote_tombstone("b", "r").unwrap());
        s.prune_remote_tombstones(Utc::now() + chrono::Duration::seconds(1))
            .unwrap();
        assert!(!s.has_remote_tombstone("a", "r").unwrap());
    }
}
