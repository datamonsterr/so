//! History replication over Peer channels: digest exchange, missing-entry sync and leave notice.
use std::time::Duration;

use iroh::endpoint::Connection;
use serde_json::{Value, json};
use so_core::proto::RpcError;
use tokio::time::timeout;

use super::Mesh;
use super::invalid;
use super::mesh_log::{History, Signed};
use super::peer::{DIGEST, HANDSHAKE_BYTES, HISTORY_FRAME_BYTES, MIGRATE, SYNC, call};

impl Mesh {
    pub(super) async fn replicate_history(&self, conn: Connection) {
        let mut revision = self.members.revision.subscribe();
        let mut periodic = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = conn.closed() => break,
                result = revision.changed() => if result.is_err() { break },
                _ = periodic.tick() => {}
            }
            let _ = timeout(self.handshake_timeout(), async {
                let Some(history) = self.members.full_history().await? else {
                    return Ok::<_, RpcError>(());
                };
                let digest = history.digest()?;
                let missing: Option<Vec<String>> =
                    call(&conn, DIGEST, json!(digest), HISTORY_FRAME_BYTES).await?;
                if let Some(present) = missing {
                    let missing = history.missing_from(&present)?;
                    if !missing.is_empty() {
                        let sent = send_history(&conn, &missing).await;
                        if sent.is_err()
                            && history.root == self.endpoint.id()
                            && history.migrated(self.endpoint.id(), conn.remote_id())
                        {
                            let legacy = history.shareable(&history.replay()?)?;
                            call::<Value>(&conn, MIGRATE, json!(legacy), HANDSHAKE_BYTES).await?;
                        } else {
                            sent?;
                        }
                    }
                }
                Ok(())
            })
            .await;
        }
    }
}

pub(super) async fn notify_leave(conn: &Connection, history: &History) -> bool {
    let removed = matches!(
        timeout(Duration::from_secs(2), send_history(conn, &history.entries)).await,
        Ok(Ok(()))
    );
    conn.close(1u32.into(), b"Machine disconnected");
    removed
}

async fn send_history(conn: &Connection, entries: &[Signed]) -> Result<(), RpcError> {
    let params = json!(entries);
    #[cfg(any(test, feature = "test-support"))]
    if let Some(path) = so_core::env::get("MESH_TEST_ACCOUNT_HISTORY") {
        let mut bytes = serde_json::to_vec(&params).map_err(|_| invalid("mesh_log_invalid"))?;
        bytes.push(b'\n');
        tokio::task::spawn_blocking(move || {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .append(true)
                .open(path)?
                .write_all(&bytes)
        })
        .await
        .map_err(|_| invalid("mesh_test_capture"))?
        .map_err(|_| invalid("mesh_test_capture"))?;
    }
    let reply: Value = call(conn, SYNC, params, HANDSHAKE_BYTES).await?;
    if reply["ok"] == true {
        Ok(())
    } else {
        Err(invalid("invalid Mesh sync reply"))
    }
}
