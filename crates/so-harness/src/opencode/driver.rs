//! opencode v2 driver (ADR-0004 "opencode"): `opencode serve` over HTTP, with
//! `GET /api/event` server-sent events. The server is owned by the run; the
//! password travels only in `OPENCODE_SERVER_PASSWORD`, never in argv, the
//! transcript or `Debug` output.

use std::fmt;
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};
use so_core::{ErrorKind, Harness};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use super::protocol::{
    EventMapper, Frame, SseFramer, classify_text, run_config, split_model, str_at, truncate,
};
use crate::driver::{
    Channel, Driver, DriverConfig, DriverError, Endpoint, HarnessEvent, JoinCommand, JoinInfo,
    LaunchSpec, RunControl, RunHandle, ShutdownOutcome,
};
use crate::process::{
    ExitWatch, LineParser, MAX_LINE_BYTES, ProcessHandle, TRUNCATED_MARK, create_private_dir,
    default_truncated_event, record, spawn_supervised, startup_failure, write_private,
};
use crate::transcript::{Dir, SharedTranscript, TranscriptWriter};

/// Time allowed for the server to print its URL and answer `/api/info`.
const READY_TIMEOUT: Duration = Duration::from_secs(20);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const USERNAME: &str = "opencode";
const PASSWORD_ENV: &str = "OPENCODE_SERVER_PASSWORD";
/// Longest HTTP body kept in a transcript summary.
const MAX_BODY_LOG: usize = 2048;
/// No bytes (not even a heartbeat, sent about every 30 s) for this long means
/// the stream is dead.
const SSE_IDLE_TIMEOUT: Duration = Duration::from_secs(600);
/// Waits before each of the three reconnect attempts.
const RECONNECT_BACKOFF: [Duration; 3] = [
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
];

/// Where the server comes from.
#[derive(Clone, Default)]
enum ServerMode {
    /// Spawn `opencode serve` (production).
    #[default]
    Spawn,
    /// Use a server that is already running (tests, external servers). The
    /// driver neither starts nor kills it.
    Existing { url: String, password: String },
}

impl fmt::Debug for ServerMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServerMode::Spawn => f.write_str("Spawn"),
            ServerMode::Existing { url, .. } => f
                .debug_struct("Existing")
                .field("url", url)
                .finish_non_exhaustive(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct OpencodeDriver {
    config: DriverConfig,
    server: ServerMode,
}

impl OpencodeDriver {
    pub fn new(config: DriverConfig) -> Self {
        Self {
            config,
            server: ServerMode::Spawn,
        }
    }

    /// Test hook: talk to an already running server instead of spawning one.
    /// No process is owned, so `pid()` is `None` and shutdown only stops the
    /// event stream.
    pub fn with_existing_server(
        config: DriverConfig,
        url: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            config,
            server: ServerMode::Existing {
                url: url.into().trim_end_matches('/').to_string(),
                password: password.into(),
            },
        }
    }
}

/// 32 random bytes as hex.
fn random_password() -> std::io::Result<String> {
    let mut bytes = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

// ---------------------------------------------------------------------------
// Output: transcript plus event channel, shared by every task of one run.
// ---------------------------------------------------------------------------

/// The single event sender of a run. Closing it (after `Exited`) lets the
/// consumer's channel end.
struct Out {
    tx: Mutex<Option<mpsc::UnboundedSender<HarnessEvent>>>,
    transcript: SharedTranscript,
}

impl Out {
    fn new(tx: mpsc::UnboundedSender<HarnessEvent>, transcript: SharedTranscript) -> Arc<Self> {
        Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            transcript,
        })
    }

    /// Records `raw` in the transcript, then emits `Raw` and `events`.
    fn emit(&self, dir: Dir, channel: Channel, raw: &str, events: Vec<HarnessEvent>) {
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let Some(tx) = guard.as_ref() else { return };
        let offset = record(&self.transcript, dir, channel, raw, &events, tx);
        let _ = tx.send(HarnessEvent::Raw {
            channel,
            line: raw.to_string(),
            offset,
        });
        for e in events {
            let _ = tx.send(e);
        }
    }

    fn event(&self, e: HarnessEvent) {
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(tx) = guard.as_ref() {
            let _ = tx.send(e);
        }
    }

    /// Sends the terminal event and closes the channel.
    fn close_with(&self, last: HarnessEvent) {
        let mut guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(tx) = guard.take() {
            let _ = tx.send(last);
        }
    }
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

/// Authenticated access to one server. Cheap to clone.
#[derive(Clone)]
struct Api {
    http: reqwest::Client,
    base: String,
    password: String,
    directory: PathBuf,
    out: Arc<Out>,
}

impl fmt::Debug for Api {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Api")
            .field("base", &self.base)
            .field("directory", &self.directory)
            .finish_non_exhaustive()
    }
}

/// An error answer of the server. The status code is the harness's own signal: 401 and
/// 403 are auth, 429 a rate limit, and both are returned as [`DriverError::Exited`] so the
/// supervisor can fail the run over. The body is never used to classify.
fn http_error(method: &str, path: &str, status: reqwest::StatusCode, body: &str) -> DriverError {
    let text = format!(
        "opencode {method} {path}: HTTP {status} {}",
        truncate(body.trim(), 300)
    );
    match status.as_u16() {
        401 | 403 => DriverError::Exited {
            kind: so_core::ErrorKind::Auth,
            text,
        },
        429 => DriverError::Exited {
            kind: so_core::ErrorKind::RateLimit,
            text,
        },
        _ => DriverError::Other(text),
    }
}

impl Api {
    fn builder(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.base))
            .basic_auth(USERNAME, Some(&self.password))
            .header("x-opencode-directory", self.directory.display().to_string())
    }

    /// Sends a request and records a summary of both sides (never the auth
    /// header) in the transcript.
    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<String, DriverError> {
        let mut req = self.builder(method.clone(), path).timeout(REQUEST_TIMEOUT);
        let summary = match body {
            Some(b) => {
                req = req.json(b);
                format!("{method} {path} {}", truncate(&b.to_string(), MAX_BODY_LOG))
            }
            None => format!("{method} {path}"),
        };
        self.out.emit(Dir::Out, Channel::Http, &summary, vec![]);
        let resp = req.send().await.map_err(|e| {
            DriverError::Other(format!("opencode {method} {path}: request failed: {e}"))
        })?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        self.out.emit(
            Dir::In,
            Channel::Http,
            &format!(
                "{} {method} {path} {}",
                status.as_u16(),
                truncate(&text, MAX_BODY_LOG)
            ),
            vec![],
        );
        if status.is_success() {
            Ok(text)
        } else {
            Err(http_error(method.as_str(), path, status, &text))
        }
    }

    /// Info probe that is not recorded. `Ok(true)` when healthy and v2+.
    async fn healthy(&self) -> Result<bool, DriverError> {
        match self
            .builder(reqwest::Method::GET, "/api/info")
            .timeout(Duration::from_secs(3))
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => {
                let text = r.text().await.unwrap_or_default();
                let Ok(v) = serde_json::from_str::<Value>(&text) else {
                    return Err(DriverError::Other(
                        "opencode v2 or later is required, found non-JSON /api/info response"
                            .into(),
                    ));
                };
                let Some(version) = v.get("version").and_then(Value::as_str) else {
                    return Err(DriverError::Other(
                        "opencode v2 or later is required, found /api/info without version".into(),
                    ));
                };
                let major = version
                    .trim_start_matches('v')
                    .split('.')
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                if major < 2 {
                    return Err(DriverError::Other(format!(
                        "opencode v2 or later is required, found {version}"
                    )));
                }
                Ok(true)
            }
            Ok(r) if matches!(r.status().as_u16(), 401 | 403) => {
                Err(http_error("GET", "/api/info", r.status(), ""))
            }
            Ok(r) if matches!(r.status().as_u16(), 404 | 405) => Err(DriverError::Other(format!(
                "opencode v2 or later is required, found HTTP {} on /api/info",
                r.status()
            ))),
            _ => Ok(false),
        }
    }

    /// Opens `GET /api/event`.
    async fn open_events(&self) -> Result<reqwest::Response, DriverError> {
        let resp = self
            .builder(reqwest::Method::GET, "/api/event")
            .header("accept", "text/event-stream")
            .send()
            .await
            .map_err(|e| {
                DriverError::Other(format!("opencode GET /api/event: request failed: {e}"))
            })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(http_error("GET", "/api/event", status, &body));
        }
        Ok(resp)
    }

    /// Polls `/api/info` until `deadline`; fails early when the server
    /// process exits.
    async fn wait_ready(
        &self,
        deadline: tokio::time::Instant,
        mut exit: Option<ExitWatch>,
    ) -> Result<(), DriverError> {
        let timeout =
            || DriverError::Other("opencode server did not become healthy within 20 s".into());
        loop {
            let probe = tokio::time::timeout_at(deadline, self.healthy());
            let healthy = match exit.as_mut() {
                Some(e) => tokio::select! {
                    r = probe => r.map_err(|_| timeout())??,
                    _ = e.wait_for(|v| v.is_some()) => {
                        return Err(DriverError::Other(
                            "opencode serve exited before becoming healthy".into(),
                        ));
                    }
                },
                None => probe.await.map_err(|_| timeout())??,
            };
            if healthy {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(timeout());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// Records a frame's lines and attaches the mapped events to the last one.
fn dispatch(frame: Frame, out: &Out, mapper: &mut EventMapper) {
    let mut events = Vec::new();
    if frame.truncated {
        events.push(default_truncated_event());
        events.extend(mapper.on_stream_end("opencode event exceeded 4 MiB"));
    } else if let Some(d) = &frame.data {
        events = mapper.map_line(d);
    }
    let n = frame.lines.len();
    if n == 0 {
        // Only a cut line was recorded.
        out.emit(Dir::In, Channel::Sse, TRUNCATED_MARK, events);
        return;
    }
    let mut events = Some(events);
    for (i, line) in frame.lines.iter().enumerate() {
        let evs = if i + 1 == n {
            events.take().unwrap_or_default()
        } else {
            vec![]
        };
        out.emit(Dir::In, Channel::Sse, line, evs);
    }
}

/// Stop signals for the SSE task: the control was dropped or shut down, or
/// the server process exited.
struct Signals {
    stop: watch::Receiver<()>,
    exit: Option<ExitWatch>,
}

impl Signals {
    async fn fired(&mut self) {
        match &mut self.exit {
            Some(e) => tokio::select! {
                _ = self.stop.changed() => {}
                _ = e.wait_for(|v| v.is_some()) => {}
            },
            None => {
                let _ = self.stop.changed().await;
            }
        }
    }
}

enum Read {
    Stopped,
    Dropped(String),
}

async fn read_stream(
    resp: &mut reqwest::Response,
    framer: &mut SseFramer,
    out: &Out,
    mapper: &mut EventMapper,
    sig: &mut Signals,
) -> Read {
    loop {
        let chunk = tokio::select! {
            _ = sig.fired() => return Read::Stopped,
            c = tokio::time::timeout(SSE_IDLE_TIMEOUT, resp.chunk()) => c,
        };
        let bytes = match chunk {
            Err(_) => return Read::Dropped("no data for 10 minutes".into()),
            Ok(Ok(Some(b))) => b,
            Ok(Ok(None)) => return Read::Dropped("stream closed by the server".into()),
            Ok(Err(e)) => return Read::Dropped(format!("stream failed: {e}")),
        };
        for frame in framer.feed(&bytes) {
            dispatch(frame, out, mapper);
        }
    }
}

/// Reconnects `GET /api/event` with backoff. `None` if stopped meanwhile.
async fn reconnect(api: &Api, sig: &mut Signals) -> Option<Result<reqwest::Response, DriverError>> {
    let mut last = DriverError::Other("no attempt".into());
    for delay in RECONNECT_BACKOFF {
        tokio::select! {
            _ = sig.fired() => return None,
            _ = tokio::time::sleep(delay) => {}
        }
        api.out.emit(
            Dir::Out,
            Channel::Http,
            "GET /api/event (reconnect)",
            vec![],
        );
        match api.open_events().await {
            Ok(r) => return Some(Ok(r)),
            Err(e) => last = e,
        }
    }
    Some(Err(last))
}

/// Reads `resp` as server-sent events until stopped. A dropped stream is
/// reopened; if that fails the run ends: open turn failed, `Error`, server
/// stopped, `Exited`.
async fn sse_loop(
    mut resp: reqwest::Response,
    api: Api,
    mut mapper: EventMapper,
    mut sig: Signals,
    proc: Option<Arc<ProcessHandle>>,
) {
    let out = api.out.clone();
    let mut framer = SseFramer::new(MAX_LINE_BYTES);
    loop {
        let reason = match read_stream(&mut resp, &mut framer, &out, &mut mapper, &mut sig).await {
            Read::Stopped => return,
            Read::Dropped(r) => r,
        };
        for line in framer.finish() {
            out.emit(Dir::In, Channel::Sse, &line, vec![]);
        }
        match reconnect(&api, &mut sig).await {
            None => return,
            Some(Ok(r)) => {
                resp = r;
                framer = SseFramer::new(MAX_LINE_BYTES);
                resync(&api, &mut mapper).await;
            }
            Some(Err(e)) => {
                let msg = format!("opencode event stream lost ({reason}): {e}");
                for ev in mapper.on_stream_end(&msg) {
                    out.event(ev);
                }
                out.event(HarnessEvent::Error {
                    kind: ErrorKind::Other,
                    message: msg,
                });
                match &proc {
                    // The forwarder closes the channel on `Exited`.
                    Some(p) => {
                        p.shutdown(Duration::ZERO).await;
                    }
                    None => out.close_with(HarnessEvent::Exited { code: None }),
                }
                return;
            }
        }
    }
}

/// After a reconnect events may have been missed. If a turn is open but the
/// server says the session is not active, close the turn.
async fn resync(api: &Api, mapper: &mut EventMapper) {
    if !mapper.active() {
        return;
    }
    let Ok(text) = api
        .call(reqwest::Method::GET, "/api/session/active", None)
        .await
    else {
        return;
    };
    let busy = serde_json::from_str::<Value>(&text)
        .ok()
        .and_then(|v| v.pointer("/data")?.get(&mapper.session_id).cloned())
        .is_some_and(|s| str_at(&s, &["type"]) == Some("running"));
    if !busy {
        for ev in mapper.on_idle_detected() {
            api.out.event(ev);
        }
    }
}

// ---------------------------------------------------------------------------
// Process
// ---------------------------------------------------------------------------

/// Finds `opencode server listening on <url>` on stdout.
struct ListenParser {
    url: Option<oneshot::Sender<String>>,
}

impl LineParser for ListenParser {
    fn parse_line(&mut self, line: &str) -> Vec<HarnessEvent> {
        if self.url.is_some()
            && let Some((_, rest)) = line.split_once("listening on ")
            && let Some(url) = rest.split_whitespace().next()
            && url.starts_with("http")
            && let Some(tx) = self.url.take()
        {
            let _ = tx.send(url.trim_end_matches('/').to_string());
        }
        vec![]
    }
}

// ---------------------------------------------------------------------------
// Control
// ---------------------------------------------------------------------------

struct Inner {
    api: Api,
    session_id: String,
    stop: Arc<watch::Sender<()>>,
    sse: Arc<Mutex<Option<JoinHandle<()>>>>,
    proc: Option<Arc<ProcessHandle>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let _ = self.stop.send(());
    }
}

/// Cheap clonable handle for live control of one opencode run.
#[derive(Clone)]
pub struct OpencodeControl {
    inner: Arc<Inner>,
}

impl fmt::Debug for OpencodeControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpencodeControl")
            .field("url", &self.inner.api.base)
            .field("session", &self.inner.session_id)
            .field("pid", &self.pid())
            .finish_non_exhaustive()
    }
}

impl OpencodeControl {
    /// Sends a user message (`POST /api/session/{id}/prompt`, 200).
    pub async fn send(&self, text: &str) -> Result<(), DriverError> {
        let path = format!("/api/session/{}/prompt", self.inner.session_id);
        self.inner
            .api
            .call(reqwest::Method::POST, &path, Some(&json!({ "text": text })))
            .await
            .map(|_| ())
    }

    /// Interrupts the running turn (`POST /api/session/{id}/interrupt`); the session
    /// stays usable.
    pub async fn interrupt(&self) -> Result<(), DriverError> {
        let path = format!("/api/session/{}/interrupt", self.inner.session_id);
        self.inner
            .api
            .call(reqwest::Method::POST, &path, None)
            .await
            .map(|_| ())
    }

    /// Drops the event stream and stops the server. A server is not stopped by
    /// closing input, so it is sent SIGTERM at once (SIGKILL after the grace
    /// period); `deadline` is not used. With a pre-started server nothing is
    /// killed.
    pub async fn shutdown(&self, _deadline: Duration) -> Result<ShutdownOutcome, DriverError> {
        let _ = self.inner.stop.send(());
        let sse = self.inner.sse.lock().ok().and_then(|mut s| s.take());
        if let Some(h) = sse {
            let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
        }
        match &self.inner.proc {
            Some(p) => {
                // The forwarder task closes the event channel on `Exited`.
                let outcome = p.shutdown(Duration::ZERO).await;
                Ok(outcome)
            }
            None => {
                self.inner
                    .api
                    .out
                    .close_with(HarnessEvent::Exited { code: None });
                Ok(ShutdownOutcome::Exited(None))
            }
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.inner.proc.as_ref().and_then(|p| p.pid)
    }
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

impl Driver for OpencodeDriver {
    fn harness(&self) -> Harness {
        Harness::Opencode
    }

    async fn launch(&self, spec: LaunchSpec) -> Result<RunHandle, DriverError> {
        crate::driver::check_launch_values(
            Harness::Opencode,
            spec.model.as_deref(),
            spec.effort.as_deref(),
            spec.resume.as_deref(),
        )?;
        create_private_dir(&spec.run_dir)?;
        let model = spec.model.as_deref().map(split_model).transpose()?;
        let (tx, events) = mpsc::unbounded_channel();
        // One budget for the URL and the health check.
        let deadline = tokio::time::Instant::now() + READY_TIMEOUT;

        // Server: spawned (own transcript via the process pipeline) or given.
        let (proc, forward, out, base, password) = match &self.server {
            ServerMode::Spawn => {
                let config_path = spec.run_dir.join("opencode.json");
                write_private(
                    &config_path,
                    &serde_json::to_vec_pretty(&run_config(&spec)).map_err(std::io::Error::from)?,
                )?;
                let password = random_password().map_err(|e| {
                    DriverError::Other(format!("cannot read random bytes from /dev/urandom: {e}"))
                })?;
                let (url_tx, url_rx) = oneshot::channel();
                let mut cmd = Command::new(&spec.launch.program);
                cmd.args(&spec.launch.argv_prefix)
                    .args(&spec.launch.extra_args)
                    .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
                    .envs(spec.launch.vars.iter().map(|(k, v)| (k, v)))
                    .env("OPENCODE_CONFIG", &config_path)
                    .env("OPENCODE_SERVER_USERNAME", USERNAME)
                    // OpenCode only documents environment-based server auth:
                    // https://opencode.ai/docs/server/#authentication
                    // Its own tool subprocesses may inherit this per-run password.
                    .env(PASSWORD_ENV, &password)
                    .current_dir(&spec.cwd);
                let sup = spawn_supervised(
                    cmd,
                    &spec.run_dir,
                    self.config.shutdown_grace,
                    ListenParser { url: Some(url_tx) },
                    &spec.launch.pass_env,
                )?;
                let out = Out::new(tx, sup.transcript.clone());
                let mut exit = sup.handle.exit.clone();
                let url = tokio::select! {
                    u = tokio::time::timeout_at(deadline, url_rx) => match u {
                        Ok(Ok(u)) => Ok(u),
                        Ok(Err(_)) => Err("opencode serve exited before printing its URL".to_string()),
                        Err(_) => Err("opencode serve did not print its URL within 20 s".to_string()),
                    },
                    _ = exit.wait_for(|v| v.is_some()) => {
                        Err("opencode serve exited before printing its URL".to_string())
                    }
                };
                match url {
                    Ok(url) => (
                        Some(Arc::new(sup.handle)),
                        Some(sup.events),
                        out,
                        url,
                        password,
                    ),
                    Err(msg) => {
                        sup.handle.shutdown(Duration::ZERO).await;
                        let mut sup_events = sup.events;
                        return Err(startup_failure(
                            DriverError::Other(msg),
                            &mut sup_events,
                            |t| self.classify_error(t),
                        )
                        .await);
                    }
                }
            }
            ServerMode::Existing { url, password } => {
                let transcript: SharedTranscript =
                    Arc::new(Mutex::new(TranscriptWriter::create(&spec.run_dir)?));
                (
                    None,
                    None,
                    Out::new(tx, transcript),
                    url.clone(),
                    password.clone(),
                )
            }
        };

        let http = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| DriverError::Other(format!("http client: {e}")))?;
        let api = Api {
            http,
            base,
            password,
            directory: spec.cwd.clone(),
            out: out.clone(),
        };

        // A server that dies or stalls before it is healthy says why on its stderr (not
        // signed in, out of quota): report that, classified, so the run can fail over.
        let mut forward = forward;
        if let Err(e) = api
            .wait_ready(deadline, proc.as_ref().map(|p| p.exit.clone()))
            .await
        {
            if let Some(p) = &proc {
                p.shutdown(Duration::ZERO).await;
            }
            return Err(match forward.as_mut() {
                Some(sup_events) => {
                    startup_failure(e, sup_events, |t| self.classify_error(t)).await
                }
                None => e,
            });
        }

        let sse_slot: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::new(Mutex::new(None));
        let (stop, stop_rx) = watch::channel(());
        let stop = Arc::new(stop);
        if let Some(mut sup_events) = forward {
            let out = out.clone();
            let slot = sse_slot.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                while let Some(ev) = sup_events.recv().await {
                    if let HarnessEvent::Exited { .. } = ev {
                        // Tell the SSE task first so it does not retry against a dead server.
                        let _ = stop.send(());
                        let sse = slot.lock().ok().and_then(|mut s| s.take());
                        if let Some(h) = sse {
                            let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
                        }
                        out.close_with(ev);
                        return;
                    }
                    out.event(ev);
                }
            });
        }

        let started = self
            .start_session(
                &spec,
                model.as_ref(),
                &api,
                &out,
                (stop_rx, &proc),
                &sse_slot,
            )
            .await;
        let session_id = match started {
            Ok(id) => id,
            Err(e) => {
                let _ = stop.send(());
                match &proc {
                    Some(p) => {
                        p.shutdown(Duration::ZERO).await;
                    }
                    None => out.close_with(HarnessEvent::Exited { code: None }),
                }
                return Err(e);
            }
        };

        let control = OpencodeControl {
            inner: Arc::new(Inner {
                api: api.clone(),
                session_id: session_id.clone(),
                stop,
                sse: sse_slot,
                proc,
            }),
        };
        let initial_prompt = if spec.resume.is_none() && !spec.system_addendum.is_empty() {
            format!("{}\n\n{}", spec.system_addendum, spec.prompt)
        } else {
            spec.prompt.clone()
        };
        if let Err(e) = control.send(&initial_prompt).await {
            let _ = control.shutdown(Duration::ZERO).await;
            return Err(e);
        }
        Ok(RunHandle {
            events,
            control: RunControl::Opencode(control),
            native_session_id: Some(session_id.clone()),
            join: JoinInfo {
                account_name: spec.account.name.clone(),
                native_session_id: session_id,
                endpoint: Some(Endpoint {
                    url: api.base.clone(),
                    secret_env: Some((PASSWORD_ENV.into(), api.password.clone())),
                    directory: Some(spec.cwd.clone()),
                }),
                cwd: spec.cwd.clone(),
            },
        })
    }

    /// Live (endpoint known): `opencode attach <url> --session <id>` with the
    /// password in the environment. Afterwards: `<account> --session <id>`.
    fn join_command(&self, j: &JoinInfo) -> JoinCommand {
        match &j.endpoint {
            Some(ep) => {
                let mut argv: Vec<String> = [
                    "opencode",
                    "attach",
                    ep.url.as_str(),
                    "--session",
                    j.native_session_id.as_str(),
                ]
                .map(String::from)
                .into();
                if let Some(d) = &ep.directory {
                    argv.extend(["--dir".into(), d.display().to_string()]);
                }
                JoinCommand {
                    argv,
                    env: ep.secret_env.iter().cloned().collect(),
                    cwd: j.cwd.clone(),
                }
            }
            None => JoinCommand {
                argv: vec![
                    j.account_name.clone(),
                    "--session".into(),
                    j.native_session_id.clone(),
                ],
                env: vec![],
                cwd: j.cwd.clone(),
            },
        }
    }

    fn classify_error(&self, text: &str) -> ErrorKind {
        classify_text(text)
    }
}

impl OpencodeDriver {
    /// Waits for the server, opens the event stream, then creates (or reuses)
    /// the session. The stream is opened first so no event is missed.
    async fn start_session(
        &self,
        spec: &LaunchSpec,
        model: Option<&(String, String)>,
        api: &Api,
        out: &Arc<Out>,
        (stop_rx, proc): (watch::Receiver<()>, &Option<Arc<ProcessHandle>>),
        sse_slot: &Arc<Mutex<Option<JoinHandle<()>>>>,
    ) -> Result<String, DriverError> {
        let resp = api.open_events().await?;
        out.emit(Dir::Out, Channel::Http, "GET /api/event", vec![]);

        let session_id = match &spec.resume {
            Some(id) if spec.fork => {
                let text = api
                    .call(
                        reqwest::Method::POST,
                        &format!("/api/session/{id}/fork"),
                        Some(&json!({})),
                    )
                    .await?;
                serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| {
                        v.pointer("/data/id")
                            .and_then(Value::as_str)
                            .map(String::from)
                    })
                    .ok_or_else(|| {
                        DriverError::Other("opencode session fork: response has no data.id".into())
                    })?
            }
            Some(id) => id.clone(),
            None => {
                let mut body = Map::new();
                body.insert("title".into(), json!(spec.run_id));
                body.insert("location".into(), json!({"directory": spec.cwd}));
                if let Some(a) = &spec.agent.agent_name {
                    body.insert("agent".into(), json!(a));
                }
                if let Some((provider, model_id)) = model {
                    let mut m = Map::new();
                    m.insert("providerID".into(), json!(provider));
                    m.insert("id".into(), json!(model_id));
                    if let Some(v) = &spec.effort {
                        m.insert("variant".into(), json!(v));
                    }
                    body.insert("model".into(), Value::Object(m));
                }
                let text = api
                    .call(
                        reqwest::Method::POST,
                        "/api/session",
                        Some(&Value::Object(body)),
                    )
                    .await?;
                serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| {
                        v.pointer("/data/id")
                            .and_then(Value::as_str)
                            .map(String::from)
                    })
                    .ok_or_else(|| {
                        DriverError::Other(
                            "opencode POST /api/session: response has no data.id".into(),
                        )
                    })?
            }
        };
        let mapper = EventMapper::new(&session_id, spec.output_schema.is_some());
        let sig = Signals {
            stop: stop_rx,
            exit: proc.as_ref().map(|p| p.exit.clone()),
        };
        let handle = tokio::spawn(sse_loop(resp, api.clone(), mapper, sig, proc.clone()));
        if let Ok(mut slot) = sse_slot.lock() {
            *slot = Some(handle);
        }
        out.event(HarnessEvent::SessionStarted {
            native_session_id: session_id.clone(),
        });
        Ok(session_id)
    }
}
