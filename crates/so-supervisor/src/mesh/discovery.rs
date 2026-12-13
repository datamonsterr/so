use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
#[cfg(any(test, feature = "test-support"))]
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use iroh::EndpointId;
#[cfg(any(test, feature = "test-support"))]
use serde::{Deserialize, Serialize};
#[cfg(any(test, feature = "test-support"))]
use so_core::fsutil::write_atomic;
use swarm_discovery::{Discoverer, DropGuard, IpClass, Peer};
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, timeout_at};

use super::Address;

const SERVICE_NAME: &str = "so-mesh-invite";
const INVITE_TXT_KEY: &str = "so-invite";
const MAX_ADVERTS: usize = 64;
/// Queue between the mDNS callback and the single consumer task.
pub(super) const MDNS_INGRESS_CAPACITY: usize = 64;
/// A live inviter is re-announced on every mDNS response, so an entry that stays silent this long
/// is stale (for example after a dropped expiry) and is aged out.
const ADVERT_TTL: Duration = Duration::from_secs(120);
const MAX_ADVERT_ADDRESSES: usize = 8;
pub(super) const MAX_JOIN_CANDIDATES: usize = 8;
#[cfg(any(test, feature = "test-support"))]
const FILE_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Clone, Debug)]
pub(super) struct DiscoveredPeer {
    pub address: Address,
    pub digits: BTreeSet<u8>,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Debug, Serialize, Deserialize)]
struct FileAdvert {
    #[serde(flatten)]
    address: Address,
    digits: BTreeSet<u8>,
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(super) struct MemoryLan {
    pub(super) peers: Mutex<BTreeMap<EndpointId, DiscoveredPeer>>,
    pub(super) changed: Notify,
}

#[cfg(test)]
impl MemoryLan {
    pub fn snapshot(&self) -> BTreeMap<EndpointId, DiscoveredPeer> {
        self.peers.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

#[derive(Debug)]
pub(super) enum MdnsEvent {
    Seen(DiscoveredPeer),
    Expired(EndpointId),
}

/// Bounded hand-off from the synchronous mDNS callback to one consumer task.
///
/// The callback never spawns and never waits: when the queue is full the event is dropped and
/// counted. A live inviter is announced again on every mDNS response, so a dropped event only
/// delays discovery.
/// Consumer side of [`MdnsIngress`]; reports events dropped since the last receive.
#[derive(Debug)]
pub(super) struct MdnsReceiver {
    rx: mpsc::Receiver<MdnsEvent>,
    dropped: Arc<AtomicU64>,
    reported: u64,
}

impl MdnsReceiver {
    pub async fn recv(&mut self) -> Option<MdnsEvent> {
        let event = self.rx.recv().await;
        let dropped = self.dropped.load(Ordering::Relaxed);
        if dropped > self.reported {
            tracing::debug!(
                dropped = dropped - self.reported,
                "Invite mDNS events dropped while the queue was full"
            );
            self.reported = dropped;
        }
        event
    }

    #[cfg(test)]
    pub fn try_recv(&mut self) -> Result<MdnsEvent, mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.rx.len()
    }
}

#[derive(Clone, Debug)]
pub(super) struct MdnsIngress {
    tx: mpsc::Sender<MdnsEvent>,
    dropped: Arc<AtomicU64>,
}

impl MdnsIngress {
    pub fn channel(capacity: usize) -> (Self, MdnsReceiver) {
        let (tx, rx) = mpsc::channel(capacity);
        let dropped = Arc::<AtomicU64>::default();
        let receiver = MdnsReceiver {
            rx,
            dropped: Arc::clone(&dropped),
            reported: 0,
        };
        (Self { tx, dropped }, receiver)
    }

    pub fn push(&self, event: MdnsEvent) {
        if self.tx.try_send(event).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[cfg(test)]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub(super) fn on_peer(&self, local_id: EndpointId, peer_id: &str, peer: &Peer) {
        let Ok(endpoint_id) = EndpointId::from_str(peer_id) else {
            return;
        };
        if endpoint_id == local_id {
            return;
        }
        if peer.is_expiry() {
            self.push(MdnsEvent::Expired(endpoint_id));
            return;
        }
        let digits = peer
            .txt_attribute(INVITE_TXT_KEY)
            .flatten()
            .map(parse_digits)
            .unwrap_or_default();
        self.push(MdnsEvent::Seen(DiscoveredPeer {
            address: Address {
                endpoint_id,
                relay_url: None,
                direct_addrs: peer
                    .addrs()
                    .iter()
                    .take(MAX_ADVERT_ADDRESSES)
                    .map(|(ip, port)| SocketAddr::new(*ip, *port))
                    .collect(),
            },
            digits,
        }));
    }
}

pub(super) struct Mdns(DropGuard);

impl fmt::Debug for Mdns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Mdns")
    }
}

/// Start the Invite mDNS service. Discovery runs on `swarm-discovery` directly because the
/// `iroh-mdns-address-lookup` wrapper spawns one task per callback and suppresses unchanged
/// records for subscribers.
pub(super) fn start_mdns(local_id: EndpointId) -> io::Result<(Mdns, MdnsReceiver)> {
    start_mdns_on(local_id, SERVICE_NAME, Vec::new())
}

fn start_mdns_on(
    local_id: EndpointId,
    service: &str,
    interfaces: Vec<Ipv4Addr>,
) -> io::Result<(Mdns, MdnsReceiver)> {
    let (ingress, events) = MdnsIngress::channel(MDNS_INGRESS_CAPACITY);
    let peer_id = data_encoding::BASE32_NOPAD
        .encode(local_id.as_bytes())
        .to_ascii_lowercase();
    let guard = Discoverer::new_interactive(service.into(), peer_id)
        .with_multicast_interfaces_v4(interfaces)
        .with_callback(move |peer_id, peer| ingress.on_peer(local_id, peer_id, peer))
        .with_ip_class(IpClass::Auto)
        .spawn(&tokio::runtime::Handle::current())
        .map_err(io::Error::other)?;
    Ok((Mdns(guard), events))
}

#[derive(Debug)]
struct Cached {
    at: Instant,
    seq: u64,
    peer: DiscoveredPeer,
}

#[derive(Debug)]
pub(super) struct LanDiscovery {
    local_id: EndpointId,
    mdns: Option<Mdns>,
    discovered: Mutex<BTreeMap<EndpointId, Cached>>,
    clock: AtomicU64,
    changed: Notify,
    #[cfg(any(test, feature = "test-support"))]
    file_dir: Option<PathBuf>,
    #[cfg(test)]
    memory: Option<Arc<MemoryLan>>,
}

impl LanDiscovery {
    pub fn new(
        local_id: EndpointId,
        mdns: Option<Mdns>,
        #[cfg(any(test, feature = "test-support"))] file_dir: Option<PathBuf>,
        #[cfg(test)] memory: Option<Arc<MemoryLan>>,
    ) -> Self {
        Self {
            local_id,
            mdns,
            discovered: Mutex::default(),
            clock: AtomicU64::new(0),
            changed: Notify::new(),
            #[cfg(any(test, feature = "test-support"))]
            file_dir,
            #[cfg(test)]
            memory,
        }
    }

    pub async fn advertise(&self, address: &Address, digits: &BTreeSet<u8>) {
        #[cfg(test)]
        if let Some(memory) = &self.memory {
            let mut peers = memory.peers.lock().unwrap_or_else(|e| e.into_inner());
            if digits.is_empty() {
                peers.remove(&self.local_id);
            } else {
                peers.insert(
                    self.local_id,
                    DiscoveredPeer {
                        address: address.clone(),
                        digits: digits.clone(),
                    },
                );
            }
            drop(peers);
            memory.changed.notify_waiters();
            return;
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(dir) = &self.file_dir {
            let path = dir.join(format!("{}.json", self.local_id));
            let advert = (!digits.is_empty()).then(|| FileAdvert {
                address: address.clone(),
                digits: digits.clone(),
            });
            let _ = tokio::task::spawn_blocking(move || match advert {
                Some(advert) => {
                    if let Ok(bytes) = serde_json::to_vec(&advert) {
                        let _ = write_atomic(&path, &bytes);
                    }
                }
                None => {
                    let _ = std::fs::remove_file(&path);
                }
            })
            .await;
            return;
        }
        if let Some(Mdns(mdns)) = &self.mdns {
            mdns.remove_all();
            if digits.is_empty() {
                mdns.remove_txt_attribute(INVITE_TXT_KEY.into());
                return;
            }
            let mut by_port = BTreeMap::<u16, Vec<IpAddr>>::new();
            for addr in &address.direct_addrs {
                by_port.entry(addr.port()).or_default().push(addr.ip());
            }
            for (port, ips) in by_port {
                mdns.add(port, ips);
            }
            let _ = mdns.set_txt_attribute(INVITE_TXT_KEY.into(), Some(encode_digits(digits)));
        }
    }

    pub fn clear(&self) {
        #[cfg(test)]
        if let Some(memory) = &self.memory {
            memory
                .peers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.local_id);
            memory.changed.notify_waiters();
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(dir) = &self.file_dir {
            let _ = std::fs::remove_file(dir.join(format!("{}.json", self.local_id)));
        }
    }

    pub fn apply_mdns_event(&self, event: MdnsEvent) {
        let mut guard = self.discovered.lock().unwrap_or_else(|e| e.into_inner());
        prune(&mut guard, Instant::now());
        match event {
            MdnsEvent::Seen(mut peer) => {
                peer.address.direct_addrs.truncate(MAX_ADVERT_ADDRESSES);
                let id = peer.address.endpoint_id;
                if id == self.local_id {
                    return;
                }
                if peer.digits.is_empty() {
                    guard.remove(&id);
                } else {
                    if guard.len() == MAX_ADVERTS
                        && !guard.contains_key(&id)
                        && let Some((&oldest, _)) = guard.iter().min_by_key(|(_, c)| c.seq)
                    {
                        guard.remove(&oldest);
                    }
                    guard.insert(
                        id,
                        Cached {
                            at: Instant::now(),
                            seq: self.clock.fetch_add(1, Ordering::Relaxed),
                            peer,
                        },
                    );
                }
            }
            MdnsEvent::Expired(id) => {
                guard.remove(&id);
            }
        }
        drop(guard);
        self.changed.notify_waiters();
    }

    pub async fn next_candidates(
        &self,
        digit: u8,
        tried: &HashSet<EndpointId>,
        direct_only: bool,
        deadline: Instant,
    ) -> Vec<Address> {
        while tried.len() < MAX_JOIN_CANDIDATES {
            let changed = self.changed.notified();
            #[cfg(test)]
            let memory_changed = self.memory.as_ref().map(|memory| memory.changed.notified());
            let mut candidates = Vec::new();
            let mut seen = tried.clone();
            {
                let mut guard = self.discovered.lock().unwrap_or_else(|e| e.into_inner());
                prune(&mut guard, Instant::now());
                collect_matching(
                    guard.values().map(|cached| &cached.peer),
                    self.local_id,
                    digit,
                    &mut seen,
                    direct_only,
                    &mut candidates,
                );
            }
            #[cfg(test)]
            if let Some(memory) = &self.memory {
                let guard = memory.peers.lock().unwrap_or_else(|e| e.into_inner());
                collect_matching(
                    guard.values(),
                    self.local_id,
                    digit,
                    &mut seen,
                    direct_only,
                    &mut candidates,
                );
            }
            #[cfg(any(test, feature = "test-support"))]
            if let Some(dir) = self.file_dir.clone() {
                let local_id = self.local_id;
                let file_peers = tokio::task::spawn_blocking(move || read_file_peers(&dir))
                    .await
                    .unwrap_or_default();
                collect_matching(
                    file_peers.iter(),
                    local_id,
                    digit,
                    &mut seen,
                    direct_only,
                    &mut candidates,
                );
            }
            if !candidates.is_empty() {
                return candidates;
            }
            let now = Instant::now();
            if now >= deadline {
                return Vec::new();
            }
            #[cfg(any(test, feature = "test-support"))]
            if self.file_dir.is_some() {
                let wait_until = (now + FILE_POLL_INTERVAL).min(deadline);
                let _ = timeout_at(wait_until, changed).await;
                continue;
            }
            #[cfg(test)]
            if let Some(memory_changed) = memory_changed {
                if timeout_at(deadline, memory_changed).await.is_err() {
                    return Vec::new();
                }
                continue;
            }
            if timeout_at(deadline, changed).await.is_err() {
                return Vec::new();
            }
        }
        Vec::new()
    }
}

fn prune(cache: &mut BTreeMap<EndpointId, Cached>, now: Instant) {
    cache.retain(|_, cached| now.saturating_duration_since(cached.at) < ADVERT_TTL);
}

fn collect_matching<'a>(
    peers: impl IntoIterator<Item = &'a DiscoveredPeer>,
    local_id: EndpointId,
    digit: u8,
    seen: &mut HashSet<EndpointId>,
    direct_only: bool,
    out: &mut Vec<Address>,
) {
    for peer in peers {
        if seen.len() == MAX_JOIN_CANDIDATES {
            break;
        }
        let id = peer.address.endpoint_id;
        if id == local_id || !peer.digits.contains(&digit) {
            continue;
        }
        let usable = !peer.address.direct_addrs.is_empty()
            || (!direct_only && peer.address.relay_url.is_some());
        if usable && seen.insert(id) {
            out.push(peer.address.clone());
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
fn read_file_peers(dir: &PathBuf) -> Vec<DiscoveredPeer> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.starts_with('.') || path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        if let Ok(advert) = serde_json::from_slice::<FileAdvert>(&bytes) {
            out.push(DiscoveredPeer {
                address: advert.address,
                digits: advert.digits,
            });
        }
    }
    out
}

pub(super) fn encode_digits(digits: &BTreeSet<u8>) -> String {
    digits
        .iter()
        .filter(|d| **d <= 9)
        .map(u8::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

pub(super) fn parse_digits(list: &str) -> BTreeSet<u8> {
    list.split(',')
        .filter_map(|part| part.parse::<u8>().ok().filter(|d| *d <= 9))
        .collect()
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;

    use super::*;

    fn id(value: u8) -> EndpointId {
        SecretKey::from_bytes(&[value; 32]).public()
    }

    fn seen(id: EndpointId, ports: impl IntoIterator<Item = u16>) -> MdnsEvent {
        MdnsEvent::Seen(DiscoveredPeer {
            address: Address {
                endpoint_id: id,
                relay_url: None,
                direct_addrs: ports
                    .into_iter()
                    .map(|port| ([127, 0, 0, 1], port).into())
                    .collect(),
            },
            digits: [7].into(),
        })
    }

    fn discovery() -> LanDiscovery {
        LanDiscovery::new(id(0), None, None, None)
    }

    async fn candidates(discovery: &LanDiscovery) -> Vec<Address> {
        // The deadline is already reached, so this only reports what is cached.
        discovery
            .next_candidates(7, &Default::default(), true, Instant::now())
            .await
    }

    #[tokio::test]
    async fn invite_discovery_bounds_adverts_addresses_and_candidates() {
        let discovery = discovery();
        let mut first = None;
        for value in 1..100 {
            first.get_or_insert(id(value));
            discovery.apply_mdns_event(seen(id(value), 1..20));
        }
        {
            let cache = discovery.discovered.lock().unwrap();
            assert_eq!(cache.len(), MAX_ADVERTS);
            assert!(!cache.contains_key(&first.unwrap()));
        }
        let candidates = candidates(&discovery).await;
        assert_eq!(candidates.len(), MAX_JOIN_CANDIDATES);
        assert!(candidates.iter().all(|entry| entry.direct_addrs.len() == 8));
    }

    #[tokio::test]
    async fn live_inviter_is_rediscovered_after_cache_eviction() {
        let discovery = discovery();
        discovery.apply_mdns_event(seen(id(1), [1]));
        for value in 2..2 + MAX_ADVERTS as u8 {
            discovery.apply_mdns_event(seen(id(value), [1]));
        }
        assert!(!discovery.discovered.lock().unwrap().contains_key(&id(1)));
        // The inviter keeps advertising unchanged records; each response reaches the cache again.
        discovery.apply_mdns_event(seen(id(1), [1]));
        for value in 2..2 + MAX_ADVERTS as u8 {
            discovery.apply_mdns_event(MdnsEvent::Expired(id(value)));
        }
        let found = candidates(&discovery).await;
        assert_eq!(
            found.iter().map(|a| a.endpoint_id).collect::<Vec<_>>(),
            [id(1)]
        );
    }

    #[tokio::test]
    async fn dropped_notification_is_recovered_by_the_next_response() {
        let discovery = discovery();
        let (ingress, mut events) = MdnsIngress::channel(2);
        for value in 1..=3 {
            ingress.push(seen(id(value), [1]));
        }
        assert_eq!(ingress.dropped(), 1);
        while let Ok(event) = events.try_recv() {
            discovery.apply_mdns_event(event);
        }
        assert!(!discovery.discovered.lock().unwrap().contains_key(&id(3)));
        ingress.push(seen(id(3), [1]));
        discovery.apply_mdns_event(events.try_recv().unwrap());
        assert!(discovery.discovered.lock().unwrap().contains_key(&id(3)));
    }

    #[tokio::test]
    async fn stale_advert_whose_expiry_was_dropped_ages_out() {
        let discovery = discovery();
        discovery.apply_mdns_event(seen(id(1), [1]));
        discovery.apply_mdns_event(seen(id(2), [1]));
        let stale = Instant::now().checked_sub(ADVERT_TTL * 2).unwrap();
        discovery
            .discovered
            .lock()
            .unwrap()
            .get_mut(&id(1))
            .unwrap()
            .at = stale;
        let found = candidates(&discovery).await;
        assert_eq!(
            found.iter().map(|a| a.endpoint_id).collect::<Vec<_>>(),
            [id(2)]
        );
    }

    const LOOPBACK: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 1);

    /// Real `swarm-discovery` peers on the loopback interface. `None` when the host cannot
    /// bind or join multicast, in which case the caller skips.
    fn real_mdns(local_id: EndpointId, service: &str) -> Option<(Mdns, MdnsReceiver)> {
        match start_mdns_on(local_id, service, vec![LOOPBACK]) {
            Ok(started) => Some(started),
            Err(err) => {
                eprintln!("skipping real mDNS test, cannot start discovery: {err}");
                None
            }
        }
    }

    async fn pump(
        discovery: &LanDiscovery,
        events: &mut MdnsReceiver,
        until: Instant,
    ) -> Result<(), tokio::time::error::Elapsed> {
        let event = timeout_at(until, events.recv()).await?;
        if let Some(event) = event {
            discovery.apply_mdns_event(event);
        }
        Ok(())
    }

    #[tokio::test]
    async fn real_mdns_advertises_a_digit_and_the_peer_discovers_then_expires_it() {
        let service = format!("so-test-{:x}", rand_suffix());
        let (a_id, b_id) = (id(11), id(12));
        let Some((a_mdns, _a_events)) = real_mdns(a_id, &service) else {
            return;
        };
        let Some((b_mdns, mut b_events)) = real_mdns(b_id, &service) else {
            return;
        };
        let a = LanDiscovery::new(a_id, Some(a_mdns), None, None);
        let b = LanDiscovery::new(b_id, Some(b_mdns), None, None);
        let address = Address {
            endpoint_id: a_id,
            relay_url: None,
            direct_addrs: vec![([127, 0, 0, 1], 4242).into()],
        };
        a.advertise(&address, &[7].into()).await;

        let deadline = Instant::now() + Duration::from_secs(15);
        let found = loop {
            let found = b
                .next_candidates(7, &Default::default(), true, Instant::now())
                .await;
            if !found.is_empty() {
                break found;
            }
            if pump(&b, &mut b_events, deadline).await.is_err() {
                // Multicast may be filtered; report instead of failing the build.
                eprintln!("skipping real mDNS test, no response on loopback multicast");
                return;
            }
        };
        assert_eq!(found[0].endpoint_id, a_id);
        assert_eq!(found[0].direct_addrs, address.direct_addrs);
        assert!(
            b.next_candidates(8, &Default::default(), true, Instant::now())
                .await
                .is_empty()
        );

        // Stopping the advertiser makes swarm-discovery report an expiry.
        drop(a);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if b.next_candidates(7, &Default::default(), true, Instant::now())
                .await
                .is_empty()
            {
                break;
            }
            pump(&b, &mut b_events, deadline)
                .await
                .expect("advertiser expiry was never delivered");
        }
    }

    #[tokio::test]
    async fn mdns_burst_through_the_real_callback_is_bounded_and_spawns_no_tasks() {
        use std::sync::Mutex as StdMutex;
        use swarm_discovery::Peer;

        let service = format!("so-test-{:x}", rand_suffix());
        let (a_id, b_id) = (id(21), id(22));
        let Some((a_mdns, _a_events)) = real_mdns(a_id, &service) else {
            return;
        };
        // Capture one genuine Peer from a second discoverer's callback.
        let captured: Arc<StdMutex<Option<(String, Peer)>>> = Arc::default();
        let sink = Arc::clone(&captured);
        let notify = Arc::new(Notify::new());
        let wake = Arc::clone(&notify);
        let Ok(_probe) = Discoverer::new_interactive(service.clone(), "probe".into())
            .with_multicast_interfaces_v4(vec![LOOPBACK])
            .with_callback(move |peer_id, peer| {
                if peer_id != "probe" {
                    *sink.lock().unwrap() = Some((peer_id.into(), peer.clone()));
                    wake.notify_one();
                }
            })
            .spawn(&tokio::runtime::Handle::current())
        else {
            eprintln!("skipping real mDNS burst test, cannot start probe");
            return;
        };
        let a = LanDiscovery::new(a_id, Some(a_mdns), None, None);
        a.advertise(
            &Address {
                endpoint_id: a_id,
                relay_url: None,
                direct_addrs: vec![([127, 0, 0, 1], 4242).into()],
            },
            &[7].into(),
        )
        .await;
        if timeout_at(Instant::now() + Duration::from_secs(15), notify.notified())
            .await
            .is_err()
        {
            eprintln!("skipping real mDNS burst test, no response on loopback multicast");
            return;
        }
        let (peer_id, peer) = captured.lock().unwrap().take().unwrap();

        let (ingress, mut events) = MdnsIngress::channel(MDNS_INGRESS_CAPACITY);
        let tasks = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        let burst = MDNS_INGRESS_CAPACITY * 100;
        for _ in 0..burst {
            ingress.on_peer(b_id, &peer_id, &peer);
        }
        assert_eq!(events.len(), MDNS_INGRESS_CAPACITY);
        assert_eq!(ingress.dropped(), (burst - MDNS_INGRESS_CAPACITY) as u64);
        assert_eq!(
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks(),
            tasks
        );
        let Ok(MdnsEvent::Seen(seen)) = events.try_recv() else {
            panic!("expected a Seen event");
        };
        assert_eq!(seen.address.endpoint_id, a_id);
        assert_eq!(seen.digits, BTreeSet::from([7]));
        // A relayed local id is ignored.
        while events.try_recv().is_ok() {}
        ingress.on_peer(a_id, &peer_id, &peer);
        assert!(events.try_recv().is_err());
    }

    fn rand_suffix() -> u64 {
        use std::hash::{BuildHasher, RandomState};
        RandomState::new().hash_one(std::process::id())
    }
}
