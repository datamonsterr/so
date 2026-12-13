//! Durable Mesh history, Invite promotion journal and last-received Status.
use rusqlite::{OptionalExtension, params};

use crate::{Result, Store};

impl Store {
    pub fn mesh_history(&self) -> Result<Option<String>> {
        Ok(self
            .conn()
            .query_row("SELECT history FROM mesh_log WHERE slot = 0", [], |row| {
                row.get(0)
            })
            .optional()?)
    }

    pub fn staged_mesh_history(&self) -> Result<Option<(String, String)>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT invite_digest, endpoint_id FROM mesh_log WHERE slot = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    pub fn finish_mesh_promotion(&self, committed: bool) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        if committed {
            tx.execute(
                "INSERT OR REPLACE INTO mesh_log (slot, history) SELECT 0, history FROM mesh_log WHERE slot = 1",
                [],
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO mesh_account_claims
                 SELECT 0, account, endpoint_id FROM mesh_account_claims WHERE slot = 1",
                [],
            )?;
        }
        tx.execute("DELETE FROM mesh_log WHERE slot = 1", [])?;
        tx.execute("DELETE FROM mesh_account_claims WHERE slot = 1", [])?;
        Ok(tx.commit()?)
    }

    pub fn write_mesh_history(
        &self,
        history: &str,
        invite: Option<(&str, &str)>,
        claims: &[(String, String)],
    ) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM mesh_account_claims WHERE slot = 1", [])?;
        if let Some((digest, endpoint)) = invite {
            tx.execute(
                "INSERT OR REPLACE INTO mesh_log VALUES (1, ?1, ?2, ?3)",
                params![history, digest, endpoint],
            )?;
        } else {
            tx.execute(
                "INSERT OR REPLACE INTO mesh_log (slot, history) VALUES (0, ?1)",
                [history],
            )?;
            tx.execute("DELETE FROM mesh_log WHERE slot = 1", [])?;
        }
        {
            let slot = i64::from(invite.is_some());
            let mut insert =
                tx.prepare_cached("INSERT OR IGNORE INTO mesh_account_claims VALUES (?1, ?2, ?3)")?;
            for (account, endpoint) in claims {
                insert.execute(params![slot, account, endpoint])?;
            }
        }
        Ok(tx.commit()?)
    }

    /// A previously observed claim can only deny a launch. The signed history must
    /// separately establish a unique current lease.
    pub fn mesh_other_account_claim(&self, account: &str, endpoint: Option<&str>) -> Result<bool> {
        Ok(self.conn().query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM mesh_account_claims
                 WHERE slot = 0 AND account = ?1 AND (?2 IS NULL OR endpoint_id != ?2)
             )",
            params![account, endpoint],
            |row| row.get(0),
        )?)
    }

    pub fn mesh_statuses(&self) -> Result<Vec<(String, String, i64)>> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT endpoint_id, status, received_at FROM mesh_status")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn write_mesh_status(
        &self,
        endpoint_id: &str,
        status: &str,
        received_at: i64,
    ) -> Result<()> {
        self.conn().execute(
            "INSERT OR REPLACE INTO mesh_status VALUES (?1, ?2, ?3)",
            params![endpoint_id, status, received_at],
        )?;
        Ok(())
    }

    pub fn remove_mesh_status(&self, endpoint_id: &str) -> Result<()> {
        self.conn().execute(
            "DELETE FROM mesh_status WHERE endpoint_id = ?1",
            [endpoint_id],
        )?;
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn observed_account_claims_survive_pruning_but_discard_uncommitted_invites() {
    let store = Store::open_in_memory().unwrap();
    let claim = |endpoint: &str| ("codex-shared".to_owned(), endpoint.to_owned());
    store
        .write_mesh_history("first", None, &[claim("a")])
        .unwrap();
    store
        .write_mesh_history("staged", Some(("invite", "b")), &[claim("b")])
        .unwrap();
    assert!(
        !store
            .mesh_other_account_claim("codex-shared", Some("a"))
            .unwrap()
    );

    store.finish_mesh_promotion(false).unwrap();
    assert!(
        !store
            .mesh_other_account_claim("codex-shared", Some("a"))
            .unwrap()
    );
    store
        .write_mesh_history("staged", Some(("invite", "b")), &[claim("b")])
        .unwrap();
    store.finish_mesh_promotion(true).unwrap();
    store
        .write_mesh_history("pruned", None, &[claim("b")])
        .unwrap();

    assert_eq!(store.mesh_history().unwrap().as_deref(), Some("pruned"));
    assert!(
        store
            .mesh_other_account_claim("codex-shared", Some("b"))
            .unwrap()
    );
    assert!(
        store
            .mesh_other_account_claim("codex-shared", Some("a"))
            .unwrap()
    );
}
