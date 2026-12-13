//! US-03 unit tests that need real Machines: dial bounds, Status limits and log rejection.
use std::net::SocketAddr;
use std::time::Instant;

use iroh::SecretKey;
use serde_json::{Value, json};
use so_core::RunState;

use crate::SupervisorHandle;

use super::mesh_log::{Body, Signed};
use super::peer::{HANDSHAKE_BYTES, SYNC, call};
use super::status::{MIN_RECEIVE_INTERVAL, RateLimit, Status};
use super::tests::{MeshLog, machine};
use super::*;

async fn join(inviter: &ActiveMesh, joiner: &(SupervisorHandle, ActiveMesh)) {
    let offer = inviter.mesh.invite().await.unwrap();
    joiner
        .1
        .mesh
        .join(joiner.0.state(), Ticket::parse(&offer.link).unwrap(), None)
        .await
        .unwrap();
}

fn joined(key: &SecretKey, name: &str) -> Body {
    Body::Joined {
        address: Address {
            endpoint_id: key.public(),
            relay_url: None,
            direct_addrs: vec![],
        },
        name: name.into(),
        version: "1.0.0".into(),
        legacy: false,
    }
}

fn unreachable_address() -> Address {
    Address {
        endpoint_id: SecretKey::generate().public(),
        relay_url: None,
        direct_addrs: vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 1))],
    }
}

#[test]
fn dial_filter_drops_unusable_member_addresses() {
    for ip in [
        "0.0.0.0",
        "::",
        "224.0.0.1",
        "ff02::1",
        "127.0.0.1",
        "::1",
        "169.254.1.1",
        "fe80::1",
        "255.255.255.255",
        "::ffff:127.0.0.1",
        "::ffff:169.254.1.1",
        "::ffff:0.0.0.0",
    ] {
        assert!(!dialable(ip.parse().unwrap(), false), "{ip}");
    }
    for ip in ["192.168.1.5", "10.0.0.2", "2001:db8::1"] {
        assert!(dialable(ip.parse().unwrap(), false), "{ip}");
        assert!(!dialable(ip.parse().unwrap(), true), "{ip}");
    }
    assert!(dialable("127.0.0.1".parse().unwrap(), true));
}

#[tokio::test]
async fn dials_wait_for_a_slot_and_never_exceed_the_bound() {
    use std::sync::atomic::Ordering;
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_supervisor, a) = machine(root.path(), "a", 1, "1.0.0").await;
    *a.mesh.dial_timeout.write().unwrap() = Duration::from_millis(300);
    // With every slot held, a due dial must not start.
    let held = a
        .mesh
        .dials
        .acquire_many(MAX_CONCURRENT_DIALS as u32)
        .await
        .unwrap();
    let mesh = Arc::clone(&a.mesh);
    let address = unreachable_address();
    let blocked = tokio::spawn(async move { mesh.dial_bounded(&address).await });
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(a.mesh.dials_peak.load(Ordering::SeqCst), 0);
    drop(held);
    assert!(
        timeout(so_testkit::WAIT_TIMEOUT, blocked)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(a.mesh.dials_peak.load(Ordering::SeqCst), 1);
    // A burst far above the bound still stays within it.
    let mut burst = JoinSet::new();
    for _ in 0..3 * MAX_CONCURRENT_DIALS {
        let mesh = Arc::clone(&a.mesh);
        let address = unreachable_address();
        burst.spawn(async move { mesh.dial_bounded(&address).await.is_err() });
    }
    timeout(so_testkit::WAIT_TIMEOUT, async {
        while let Some(done) = burst.join_next().await {
            assert!(done.unwrap());
        }
    })
    .await
    .unwrap();
    let peak = a.mesh.dials_peak.load(Ordering::SeqCst);
    assert!((1..=MAX_CONCURRENT_DIALS).contains(&peak), "{peak}");
    assert_eq!(a.mesh.dials_active.load(Ordering::SeqCst), 0);
}

#[test]
fn status_rate_limit_spaces_updates_per_member() {
    let limit = RateLimit::default();
    let (one, two) = (
        SecretKey::generate().public(),
        SecretKey::generate().public(),
    );
    let start = Instant::now();
    assert!(limit.allow(one, start));
    assert!(!limit.allow(one, start + MIN_RECEIVE_INTERVAL / 2));
    assert!(limit.allow(two, start + MIN_RECEIVE_INTERVAL / 2));
    assert!(limit.allow(one, start + MIN_RECEIVE_INTERVAL));
    limit.retain(|id| *id == two);
    assert!(limit.allow(one, start + MIN_RECEIVE_INTERVAL));
}

#[tokio::test]
async fn a_member_sending_status_too_fast_is_rate_limited() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let a = machine(root.path(), "a", 1, "1.0.0").await;
    let b = machine(root.path(), "b", 1, "1.0.0").await;
    join(&a.1, &b).await;
    let id = b.1.mesh.endpoint.id();
    let status = b.1.mesh.sample_status(b.0.state()).await.unwrap();
    // The member's own push task may have used the first slot; the burst cannot all pass.
    let mut limited = 0;
    for _ in 0..5 {
        match a.1.mesh.members.receive_status(id, status.clone()).await {
            Ok(()) => {}
            Err(err) => {
                assert_eq!(err.message, "rate_limited");
                limited += 1;
            }
        }
    }
    assert!(limited >= 4, "{limited}");
}

#[tokio::test]
async fn configured_cap_is_reloaded_only_when_the_config_changes() {
    use std::sync::atomic::Ordering;
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (supervisor, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let state = supervisor.state();
    let first = a.mesh.sample_status(state).await.unwrap();
    for _ in 0..5 {
        a.mesh.sample_status(state).await.unwrap();
    }
    assert_eq!(a.mesh.cap_loads.load(Ordering::Relaxed), 1);
    let new_cap = first.cap + 7;
    Config::set_in_file(&state.paths, "limits.global_cap", &new_cap.to_string()).unwrap();
    assert_eq!(a.mesh.sample_status(state).await.unwrap().cap, new_cap);
    a.mesh.sample_status(state).await.unwrap();
    assert_eq!(a.mesh.cap_loads.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn unchanged_samples_do_not_wake_status_pushers() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (supervisor, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let mut rx = a.mesh.status.subscribe();
    let sample = a.mesh.sample_status(supervisor.state()).await.unwrap();
    a.mesh.publish_status(sample.clone());
    assert!(rx.has_changed().unwrap());
    rx.borrow_and_update();
    a.mesh.publish_status(sample.clone());
    assert!(!rx.has_changed().unwrap());
    a.mesh.publish_status(Status {
        runs_active: 1,
        ..sample
    });
    assert!(rx.has_changed().unwrap());
}

#[tokio::test]
async fn a_status_change_reaches_a_member_within_the_configured_window() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let a = machine(root.path(), "a", 1, "1.0.0").await;
    let b = machine(root.path(), "b", 1, "1.0.0").await;
    assert_eq!(b.1.mesh.status_interval(), Duration::from_secs(2));
    join(&a.1, &b).await;
    let window = Duration::from_millis(600);
    b.1.mesh.set_status_interval(window);
    let id = b.1.mesh.endpoint.id();
    let wait = |active, queued| {
        let mesh = Arc::clone(&a.1.mesh);
        async move {
            so_testkit::poll_until(
                Duration::from_millis(10),
                || async {
                    mesh.members
                        .status(id)
                        .filter(|(status, _)| {
                            status.runs_active == active && status.runs_queued == queued
                        })
                        .map(|_| ())
                },
                || format!("Status did not reach {active}/{queued}"),
            )
            .await;
        }
    };
    wait(0, 0).await;
    // A change is published at most one window, one sample tick and some transit later.
    let bound = window + Duration::from_millis(250) + Duration::from_millis(750);
    let started = tokio::time::Instant::now();
    so_testkit::insert_mesh_run(&b.0.state().paths, "run-active", RunState::Running);
    timeout(bound, wait(1, 0))
        .await
        .expect("running run reaches A in time");
    so_testkit::insert_mesh_run(&b.0.state().paths, "run-queued", RunState::Queued);
    timeout(bound, wait(1, 1))
        .await
        .expect("queued run reaches A in time");
    assert!(started.elapsed() < 2 * bound);
}

#[tokio::test]
async fn bad_signatures_and_non_member_authors_are_refused_and_logged() {
    let log = MeshLog::default();
    let _capture = log.capture();
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let a = machine(root.path(), "a", 1, "1.0.0").await;
    let b = machine(root.path(), "b", 1, "1.0.0").await;
    join(&a.1, &b).await;
    let conn = b.1.mesh.members.connection(a.1.mesh.endpoint.id()).unwrap();
    let key = b.1.mesh.endpoint.secret_key().clone();
    let stranger = SecretKey::generate();
    let tampered = Signed::signed_by(&key, 900, joined(&stranger, "stranger"))
        .unwrap()
        .with_body(joined(&SecretKey::generate(), "evil"));
    let outsider = Signed::signed_by(&stranger, 901, joined(&stranger, "stranger")).unwrap();
    let before =
        a.1.mesh
            .members
            .history()
            .await
            .unwrap()
            .unwrap()
            .digest()
            .unwrap();
    let err = call::<Value>(&conn, SYNC, json!([tampered]), HANDSHAKE_BYTES)
        .await
        .unwrap_err();
    assert_eq!(err.message, "mesh_log_invalid");
    // A well-signed entry by a non-member is dropped without failing the batch.
    call::<Value>(&conn, SYNC, json!([outsider]), HANDSHAKE_BYTES)
        .await
        .unwrap();
    let after =
        a.1.mesh
            .members
            .history()
            .await
            .unwrap()
            .unwrap()
            .digest()
            .unwrap();
    assert_eq!(before, after);
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    for reason in ["signature", "non_member_author"] {
        assert!(
            text.lines()
                .any(|line| line.contains("Mesh log entry rejected") && line.contains(reason)),
            "no rejection logged for {reason}"
        );
    }
}

#[tokio::test]
async fn an_old_log_copy_listing_a_removed_member_cannot_bring_it_back() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let a = machine(root.path(), "a", 1, "1.0.0").await;
    let b = machine(root.path(), "b", 1, "1.0.0").await;
    let c = machine(root.path(), "c", 1, "1.0.0").await;
    join(&a.1, &b).await;
    join(&a.1, &c).await;
    let (a_id, b_id, c_id) = (
        a.1.mesh.endpoint.id(),
        b.1.mesh.endpoint.id(),
        c.1.mesh.endpoint.id(),
    );
    let lists = |mesh: &Arc<Mesh>, id: EndpointId| mesh.members.is_member(id);
    let old = {
        let mesh = Arc::clone(&c.1.mesh);
        so_testkit::poll_until(
            Duration::from_millis(10),
            || async {
                let history = mesh.members.history().await.unwrap()?;
                history
                    .replay()
                    .ok()?
                    .members
                    .contains_key(&b_id)
                    .then_some(history)
            },
            || "C never learned about B".into(),
        )
        .await
    };
    let member = a.1.mesh.members.member_named("b").unwrap();
    a.1.mesh.disconnect(&member).await.unwrap();
    let mesh = Arc::clone(&c.1.mesh);
    so_testkit::poll_until(
        Duration::from_millis(10),
        || async { (!lists(&mesh, b_id)).then_some(()) },
        || "C never learned about the tombstone".into(),
    )
    .await;
    // The stale copy reaches A from C and C from A over their Peer channels.
    for (from, to) in [(&c.1.mesh, a_id), (&a.1.mesh, c_id)] {
        let conn = from.members.connection(to).unwrap();
        let reply: Value = call(&conn, SYNC, json!(old.entries), HANDSHAKE_BYTES)
            .await
            .unwrap();
        assert_eq!(reply["ok"], true);
    }
    for mesh in [&a.1.mesh, &c.1.mesh] {
        assert!(!mesh.members.is_member(b_id));
        let history = mesh.members.history().await.unwrap().unwrap();
        assert!(!history.replay().unwrap().members.contains_key(&b_id));
    }
}

#[tokio::test]
async fn a_hello_replaces_a_channel_that_stopped_answering_but_not_a_live_one() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    // The conflict only arises when the tie-break favours the old channel, which depends on
    // how the two keys compare, so give the larger key the inviter's role.
    let first = machine(root.path(), "m1", 1, "1.0.0").await;
    let second = machine(root.path(), "m2", 1, "1.0.0").await;
    let (a, b) = if first.1.mesh.endpoint.id() > second.1.mesh.endpoint.id() {
        (first, second)
    } else {
        (second, first)
    };
    join(&a.1, &b).await;
    let a_id = a.1.mesh.endpoint.id();
    let b_address = b.1.mesh.address().await;
    let old = b.1.mesh.members.connection(a_id).unwrap();

    // A live old channel answers its ping, so a second hello is refused.
    assert!(a.1.mesh.dial_peer(&b_address).await.is_err());
    assert!(old.close_reason().is_none());

    // One that does not answer is closed and replaced.
    a.1.mesh
        .silent_pings
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let started = Instant::now();
    let _ = a.1.mesh.dial_peer(&b_address).await;
    assert!(old.close_reason().is_some());
    // The old channel was probed for the full timeout, not closed by anything else.
    assert!(started.elapsed() >= Duration::from_secs(3));
    assert!(started.elapsed() < Duration::from_secs(10));
    a.0.shutdown().await;
    b.0.shutdown().await;
}
