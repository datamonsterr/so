use std::collections::BTreeMap;
use std::sync::MutexGuard;

use iroh::EndpointId;
use so_core::proto::RpcError;

use super::super::status::Status;
use super::super::{invalid, member_required, unavailable};
use super::Members;
use std::sync::Arc;

impl Members {
    pub(super) fn statuses(&self) -> MutexGuard<'_, BTreeMap<EndpointId, (Status, i64)>> {
        self.statuses.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub fn status(&self, id: EndpointId) -> Option<(Status, i64)> {
        self.statuses().get(&id).cloned()
    }

    pub async fn receive_status(
        self: &Arc<Self>,
        id: EndpointId,
        status: Status,
    ) -> Result<(), RpcError> {
        status.validate()?;
        if !self.is_member(id) {
            return Err(member_required());
        }
        if !self.status_limit.allow(id, std::time::Instant::now()) {
            return Err(invalid("rate_limited"));
        }
        self.update(move |members, _| {
            if !members.is_member(id) {
                return Err(member_required());
            }
            let now = members.now();
            let encoded =
                serde_json::to_string(&status).map_err(|_| invalid("mesh_status_invalid"))?;
            members
                .store
                .write_mesh_status(&id.to_string(), &encoded, now)
                .map_err(|_| unavailable("mesh_status_storage_failure"))?;
            members.statuses().insert(id, (status, now));
            Ok(())
        })
        .await
    }
}
