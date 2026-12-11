//! `subscribe` / `unsubscribe`: live event streaming outside `wait_agent`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use so_core::proto::{
    AckResult, CAP_EXCEEDED, INVALID_REQUEST, NOT_FOUND, NOTIFICATION_SUBSCRIPTION_EVENT,
    NOTIFICATION_SUBSCRIPTION_LAGGED, SubscribeParams, SubscribeResult, SubscriptionEvent,
    SubscriptionLagged, UnsubscribeParams,
};
use so_core::{EventType, new_id};
use tokio::sync::watch;

use super::{R, RunManager, Subscription, rpc};
use crate::dispatch::{
    ConnCtx, ConnectionSubs, MAX_SUBSCRIPTIONS_PER_CONN, Notifier, SubControl, TrySendOutcome,
};

const LAG_FLUSH_INTERVAL: Duration = Duration::from_millis(25);

enum FlushResult {
    Ok,
    Closed,
}

struct SubCleanupGuard {
    id: String,
    subs: Arc<ConnectionSubs>,
    stopped: watch::Sender<bool>,
}

impl Drop for SubCleanupGuard {
    fn drop(&mut self) {
        self.subs.remove(&self.id);
        self.stopped.send_replace(true);
    }
}

async fn wait_true(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|v| *v).await;
}

fn flush_lagged(notifier: &Notifier, subscription_id: &str, dropped: &mut u64) -> FlushResult {
    if *dropped == 0 {
        return FlushResult::Ok;
    }
    let payload = SubscriptionLagged {
        subscription_id: subscription_id.to_string(),
        dropped: *dropped,
    };
    match notifier.try_notify(NOTIFICATION_SUBSCRIPTION_LAGGED, &payload) {
        TrySendOutcome::Sent => {
            *dropped = 0;
            FlushResult::Ok
        }
        TrySendOutcome::Full => FlushResult::Ok,
        TrySendOutcome::Closed => FlushResult::Closed,
    }
}

async fn is_visible_to_run(
    mgr: &RunManager,
    caller: &str,
    session_id: &str,
    run_id: &str,
    cache: &mut HashMap<String, bool>,
) -> bool {
    if run_id == caller {
        return true;
    }
    if let Some(&allowed) = cache.get(run_id) {
        return allowed;
    }
    let caller_owned = caller.to_string();
    let session_owned = session_id.to_string();
    let target_owned = run_id.to_string();
    let found = mgr
        .db(move |s| {
            let mut next = Some(target_owned);
            let mut seen = HashSet::new();
            let mut saw_target = false;
            while let Some(id) = next {
                if !seen.insert(id.clone()) {
                    return Ok(Some(false));
                }
                let Some(r) = s.get_run(&id)? else {
                    return Ok(saw_target.then_some(false));
                };
                saw_target = true;
                if r.session_id != session_owned {
                    return Ok(Some(false));
                }
                if r.id == caller_owned {
                    return Ok(Some(true));
                }
                next = r.parent_run_id;
            }
            Ok(Some(false))
        })
        .await
        .ok()
        .flatten();
    if let Some(allowed) = found {
        cache.insert(run_id.to_string(), allowed);
        allowed
    } else {
        false
    }
}

#[allow(clippy::too_many_arguments)]
async fn forward_subscription(
    mgr: RunManager,
    subscription_id: String,
    mut sub: Subscription,
    types: Option<HashSet<EventType>>,
    run_scope: Option<(String, String)>,
    notifier: Notifier,
    mut stop_rx: watch::Receiver<bool>,
    mut conn_closed: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
    cleanup: SubCleanupGuard,
) {
    let _cleanup = cleanup;
    let mut subtree_cache: HashMap<String, bool> = HashMap::new();
    let mut dropped: u64 = 0;
    let mut sub_open = true;

    loop {
        tokio::select! {
            biased;
            _ = wait_true(&mut stop_rx) => break,
            _ = wait_true(&mut conn_closed) => break,
            _ = wait_true(&mut shutdown) => break,
            _ = tokio::time::sleep(LAG_FLUSH_INTERVAL), if dropped > 0 => {
                if matches!(flush_lagged(&notifier, &subscription_id, &mut dropped), FlushResult::Closed) {
                    break;
                }
            }
            msg = sub.recv(), if sub_open => {
                let Some(delivered) = msg else {
                    sub_open = false;
                    continue;
                };
                if let Some(allowed_types) = &types
                    && !allowed_types.contains(&delivered.event.event_type)
                {
                    continue;
                }
                if let Some((caller, sess)) = run_scope.as_ref() {
                    let Some(rid) = delivered.event.run_id.as_deref() else {
                        continue;
                    };
                    if !is_visible_to_run(&mgr, caller, sess, rid, &mut subtree_cache).await {
                        continue;
                    }
                }
                if dropped > 0 {
                    if matches!(flush_lagged(&notifier, &subscription_id, &mut dropped), FlushResult::Closed) {
                        break;
                    }
                    if dropped > 0 {
                        dropped += 1;
                        continue;
                    }
                }
                let mut ev = delivered.event;
                so_core::redact::redact_json(&mut ev.data);
                let payload = SubscriptionEvent {
                    subscription_id: subscription_id.clone(),
                    seq: delivered.seq,
                    event: ev,
                };
                match notifier.try_notify(NOTIFICATION_SUBSCRIPTION_EVENT, &payload) {
                    TrySendOutcome::Sent => {}
                    TrySendOutcome::Full => {
                        dropped += 1;
                    }
                    TrySendOutcome::Closed => break,
                }
            }
        }
    }
}

impl RunManager {
    /// Starts a live event subscription on `ctx`, returning `subscription_id` immediately.
    pub async fn subscribe_events(
        &self,
        ctx: &ConnCtx,
        shutdown: watch::Receiver<bool>,
        p: SubscribeParams,
    ) -> R<SubscribeResult> {
        if ctx.subscriptions().is_full() {
            return Err(rpc(
                CAP_EXCEEDED,
                format!(
                    "too many active subscriptions on this connection (max {MAX_SUBSCRIPTIONS_PER_CONN})"
                ),
            ));
        }

        let is_inspect = ctx.is_inspect();
        let caller_session = ctx.session_id.clone();
        if !is_inspect && caller_session.is_none() {
            return Err(rpc(INVALID_REQUEST, "hello required"));
        }

        let run_scope = match (&ctx.run_id, &caller_session, &p.runs) {
            (Some(caller), Some(sess), None) => Some((caller.clone(), sess.clone())),
            _ => None,
        };

        let sub = match p.runs {
            None => {
                if is_inspect {
                    self.subscribe_all()
                } else {
                    let sess = caller_session
                        .as_ref()
                        .ok_or_else(|| rpc(INVALID_REQUEST, "hello required"))?;
                    self.subscribe(std::slice::from_ref(sess), None)
                }
            }
            Some(refs) => {
                let mut ids = Vec::with_capacity(refs.len());
                let mut sessions = Vec::new();
                for r in &refs {
                    let row = self.resolve_run(r).await?;
                    self.authorize_run_or_inspect(ctx, &row).await?;
                    if !ids.contains(&row.id) {
                        ids.push(row.id.clone());
                    }
                    if !sessions.contains(&row.session_id) {
                        sessions.push(row.session_id.clone());
                    }
                }
                self.subscribe(&sessions, Some(&ids))
            }
        };

        let subscription_id = new_id();
        let types: Option<HashSet<EventType>> = p.types.map(|list| list.into_iter().collect());
        let (stop_tx, stop_rx) = watch::channel(false);
        let (stopped_tx, stopped_rx) = watch::channel(false);
        let ctl = SubControl {
            stop: stop_tx,
            stopped: stopped_rx,
        };
        if !ctx
            .subscriptions()
            .insert_checked(subscription_id.clone(), ctl)
        {
            return Err(rpc(
                CAP_EXCEEDED,
                format!(
                    "too many active subscriptions on this connection (max {MAX_SUBSCRIPTIONS_PER_CONN})"
                ),
            ));
        }

        let cleanup = SubCleanupGuard {
            id: subscription_id.clone(),
            subs: ctx.subscriptions().clone(),
            stopped: stopped_tx,
        };
        tokio::spawn(forward_subscription(
            self.clone(),
            subscription_id.clone(),
            sub,
            types,
            run_scope,
            ctx.notifier.clone(),
            stop_rx,
            ctx.connection_closed(),
            shutdown,
            cleanup,
        ));

        Ok(SubscribeResult { subscription_id })
    }

    /// Stops an active subscription belonging to `ctx`'s connection.
    pub async fn unsubscribe_events(&self, ctx: &ConnCtx, p: UnsubscribeParams) -> R<AckResult> {
        let Some(mut ctl) = ctx.subscriptions().take(&p.subscription_id) else {
            return Err(rpc(
                NOT_FOUND,
                format!("subscription not found: {}", p.subscription_id),
            ));
        };
        ctl.stop.send_replace(true);
        let _ = ctl.stopped.wait_for(|v| *v).await;
        Ok(AckResult { ok: true })
    }
}

#[cfg(test)]
mod tests {
    use super::super::testutil::{insert_run, manager};
    use super::*;
    use so_core::RunState;
    use so_core::proto::Notification;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn full_notifier_queue_counts_drops_and_emits_lagged() {
        let (m, _dir) = manager();
        let row = insert_run(&m, RunState::Running);
        let sub = m.subscribe_all();

        let (tx, mut rx) = mpsc::channel::<String>(2);
        let notifier = Notifier::new(tx);
        let (stop_tx, stop_rx) = watch::channel(false);
        let (_closed_tx, closed_rx) = watch::channel(false);
        let (_down_tx, down_rx) = watch::channel(false);
        let (stopped_tx, mut stopped_rx) = watch::channel(false);
        let subs = Arc::new(ConnectionSubs::default());

        let task = tokio::spawn(forward_subscription(
            m.clone(),
            "sub-lag".into(),
            sub,
            None,
            None,
            notifier,
            stop_rx,
            closed_rx,
            down_rx,
            SubCleanupGuard {
                id: "sub-lag".into(),
                subs,
                stopped: stopped_tx,
            },
        ));

        // Emit 8 events while nobody reads `rx` (queue capacity is 2 -> 6 dropped).
        for i in 0..8 {
            m.emit(
                &row.session_id,
                Some(&row.id),
                EventType::Progress,
                serde_json::json!({"i": i}),
            )
            .await;
        }
        // Let the forwarding task process all 8 events before draining.
        tokio::time::sleep(Duration::from_millis(20)).await;

        let mut received = Vec::new();
        while let Ok(line) = rx.try_recv() {
            received.push(serde_json::from_str::<Notification>(&line).unwrap());
        }
        assert_eq!(received.len(), 2);
        assert_eq!(received[0].method, NOTIFICATION_SUBSCRIPTION_EVENT);
        assert_eq!(received[1].method, NOTIFICATION_SUBSCRIPTION_EVENT);

        // Wait for the lag flush timer to emit `subscription/lagged`.
        let lagged = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let note: Notification = serde_json::from_str(&lagged).unwrap();
        assert_eq!(note.method, NOTIFICATION_SUBSCRIPTION_LAGGED);
        let parsed: SubscriptionLagged = serde_json::from_value(note.params).unwrap();
        assert_eq!(parsed.subscription_id, "sub-lag");
        assert_eq!(parsed.dropped, 6);

        stop_tx.send_replace(true);
        let _ = stopped_rx.wait_for(|v| *v).await;
        task.await.unwrap();
    }
}
