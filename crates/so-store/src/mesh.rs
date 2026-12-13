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
        }
        tx.execute("DELETE FROM mesh_log WHERE slot = 1", [])?;
        Ok(tx.commit()?)
    }

    pub fn write_mesh_history(&self, history: &str, invite: Option<(&str, &str)>) -> Result<()> {
        if let Some((digest, endpoint)) = invite {
            self.conn().execute(
                "INSERT OR REPLACE INTO mesh_log VALUES (1, ?1, ?2, ?3)",
                params![history, digest, endpoint],
            )?;
        } else {
            let mut conn = self.conn();
            let tx = conn.transaction()?;
            tx.execute(
                "INSERT OR REPLACE INTO mesh_log (slot, history) VALUES (0, ?1)",
                [history],
            )?;
            tx.execute("DELETE FROM mesh_log WHERE slot = 1", [])?;
            tx.commit()?;
        }
        Ok(())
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
