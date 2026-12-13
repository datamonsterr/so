//! Codex driver (ADR-0004 "codex"): `codex app-server` listening on a loopback
//! WebSocket, spoken to with JSON-RPC (no `jsonrpc` field).
//!
//! Launch: pick a free port, write a random bearer token to
//! `<run_dir>/ws-token` (0600), start
//! `<launch> codex app-server --listen ws://127.0.0.1:<port> --ws-auth
//! capability-token --ws-token-file <run_dir>/ws-token`, poll `GET /readyz`,
//! connect with `Authorization: Bearer <token>`, then `initialize`,
//! `thread/start` (or `thread/resume`) and `turn/start`.
//!
//! The server is started on `ws://127.0.0.1:0`; its banner line
//! `listening on: ws://127.0.0.1:<port>` gives the real port, and the host must
//! be 127.0.0.1 before the token is sent anywhere. The token only ever lives in
//! the token file (deleted on shutdown), in the WebSocket upgrade header, and
//! in the join command environment, never in argv, the transcript or `Debug`
//! output.
//!
//! The superorchestrator MCP server and the system addendum travel in the
//! `thread/start` params (`config.mcp_servers.superorchestrator` and
//! `developerInstructions`), not in files. Their env values are redacted in
//! the transcript.

use std::collections::HashMap;
use std::io::Read as _;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use so_core::{ErrorKind, Harness};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::Message;

use super::protocol::{
    CodexParser, Kind, RpcError, Shared, loopback_port, redact_frame, thread_params,
};
use crate::driver::{
    Channel, Driver, DriverConfig, DriverError, HarnessEvent, JoinCommand, JoinInfo, LaunchSpec,
    RunControl, RunHandle, ShutdownOutcome, check_launch_values, classify_common,
};
use crate::process::{
    EventSink, ExitWatch, LineParser, ProcessHandle, ProducerGuard, Supervised, create_private_dir,
    record_with, spawn_supervised_with, startup_failure, write_private,
};
use crate::transcript::{Dir, SharedTranscript};

/// How long the server gets to print its listening banner.
const BANNER_TIMEOUT: Duration = Duration::from_secs(15);
/// How long the server gets to answer `/readyz`.
const READY_TIMEOUT: Duration = Duration::from_secs(15);
/// Time allowed for the WebSocket upgrade.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Time allowed for an ordinary JSON-RPC response.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long `interrupt` waits for the `turn/interrupt` response.
const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(5);
/// `app-server` does not exit when its client leaves, so a clean exit is only
/// waited for briefly before the process group is terminated.
const CLEAN_EXIT_WAIT: Duration = Duration::from_millis(500);
/// Name of the env variable that carries the token to `codex resume --remote`.
pub const WS_TOKEN_ENV: &str = "SO_WS_TOKEN";

/// Driver for `codex`.
#[derive(Debug, Clone, Default)]
pub struct CodexDriver {
    config: DriverConfig,
}

impl CodexDriver {
    pub fn new(config: DriverConfig) -> Self {
        Self { config }
    }
}

/// Harness arguments (after `program argv_prefix extra_args`).
pub fn build_args(token_file: &Path) -> Vec<String> {
    vec![
        "app-server".into(),
        "--listen".into(),
        "ws://127.0.0.1:0".into(),
        "--ws-auth".into(),
        "capability-token".into(),
        "--ws-token-file".into(),
        token_file.display().to_string(),
    ]
}

fn random_token() -> std::io::Result<String> {
    let mut bytes = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

impl CodexDriver {
    /// Stops the server that never became ready and explains why from its stderr.
    async fn startup_error(
        &self,
        control: &CodexControl,
        events: &mut mpsc::UnboundedReceiver<HarnessEvent>,
        cause: DriverError,
    ) -> DriverError {
        let _ = control.shutdown(Duration::ZERO).await;
        startup_failure(cause, events, |t| self.classify_error(t)).await
    }
}

impl Driver for CodexDriver {
    fn harness(&self) -> Harness {
        Harness::Codex
    }

    async fn launch(&self, spec: LaunchSpec) -> Result<RunHandle, DriverError> {
        check_launch_values(
            Harness::Codex,
            spec.model.as_deref(),
            spec.effort.as_deref(),
            spec.resume.as_deref(),
        )?;
        create_private_dir(&spec.run_dir)?;
        let token = random_token()?;
        let token_file = spec.run_dir.join("ws-token");
        write_private(&token_file, token.as_bytes())?;

        let mut cmd = Command::new(&spec.launch.program);
        cmd.args(&spec.launch.argv_prefix)
            .args(&spec.launch.extra_args)
            .args(build_args(&token_file))
            .envs(spec.launch.vars.iter().map(|(k, v)| (k, v)))
            .current_dir(&spec.cwd);
        let (banner_tx, banner_rx) = oneshot::channel();
        let banner = Banner(Arc::new(Mutex::new(Some(banner_tx))));
        let sup = spawn_supervised_with(
            cmd,
            &spec.run_dir,
            self.config.shutdown_grace,
            banner.clone(),
            Some(Box::new(banner)),
            &spec.launch.pass_env,
        )?;
        let guard = sup.producer_guard();
        let Supervised {
            mut events,
            handle,
            transcript,
            events_sink,
            ..
        } = sup;

        let shared = Arc::new(Mutex::new(Shared::default()));
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let control = CodexControl {
            inner: Arc::new(Inner {
                proc: handle,
                cmd: cmd_tx,
                shared: shared.clone(),
                effort: spec.effort.clone(),
                output_schema: spec.output_schema.clone(),
                send_lock: tokio::sync::Mutex::new(()),
                token_file,
            }),
        };

        let conn = ConnParts {
            transcript,
            events: events_sink,
            cmd_rx,
            guard,
        };
        let exit = control.inner.proc.exit.clone();
        // A server that dies or stalls before it is ready says why on its stderr (not signed
        // in, out of quota): report that, classified, so the run can fail over. A banner
        // that names another host is a different failure and stays as it is.
        let addr = match wait_banner(banner_rx, &exit).await {
            Ok(addr) => addr,
            Err(e) => return Err(self.startup_error(&control, &mut events, e).await),
        };
        let port = match loopback_port(&addr) {
            Ok(port) => port,
            Err(e) => {
                let _ = control.shutdown(Duration::ZERO).await;
                return Err(e);
            }
        };
        if let Err(e) = wait_ready(port, &exit).await {
            return Err(self.startup_error(&control, &mut events, e).await);
        }
        match start(&spec, &control, &token, port, conn).await {
            Ok((thread_id, port)) => Ok(RunHandle {
                events,
                control: RunControl::Codex(control),
                native_session_id: Some(thread_id.clone()),
                join: JoinInfo {
                    account_name: spec.account.name.clone(),
                    native_session_id: thread_id,
                    endpoint: Some(crate::driver::Endpoint {
                        url: format!("ws://127.0.0.1:{port}"),
                        secret_env: Some((WS_TOKEN_ENV.into(), token)),
                        directory: None,
                    }),
                    cwd: spec.cwd.clone(),
                },
            }),
            Err(e) => {
                let _ = control.shutdown(Duration::ZERO).await;
                Err(e)
            }
        }
    }

    /// Live: `<account> resume --remote <ws url> --remote-auth-token-env
    /// SO_WS_TOKEN <thread>` with the token in the environment. After the run
    /// (no endpoint): `<account> resume <thread>`.
    fn join_command(&self, j: &JoinInfo) -> JoinCommand {
        let mut argv = vec![j.account_name.clone(), "resume".into()];
        let mut env = Vec::new();
        if let Some(ep) = &j.endpoint {
            argv.extend(["--remote".into(), ep.url.clone()]);
            if let Some((var, value)) = &ep.secret_env {
                argv.extend(["--remote-auth-token-env".into(), var.clone()]);
                env.push((var.clone(), value.clone()));
            }
        }
        argv.push(j.native_session_id.clone());
        JoinCommand {
            argv,
            env,
            cwd: j.cwd.clone(),
        }
    }

    fn classify_error(&self, text: &str) -> ErrorKind {
        classify_common(text)
    }
}

/// Everything after the server is ready: WebSocket, handshake, thread and first turn.
/// Returns the thread id.
async fn start(
    spec: &LaunchSpec,
    control: &CodexControl,
    token: &str,
    port: u16,
    conn: ConnParts,
) -> Result<(String, u16), DriverError> {
    let exit = control.inner.proc.exit.clone();

    let mut req = format!("ws://127.0.0.1:{port}")
        .into_client_request()
        .map_err(|e| DriverError::Other(format!("bad websocket request: {e}")))?;
    let bearer = format!("Bearer {token}")
        .parse()
        .map_err(|_| DriverError::Other("token is not a valid header value".into()))?;
    req.headers_mut().insert("Authorization", bearer);
    let ws =
        match tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(req)).await {
            Ok(Ok((ws, _))) => ws,
            Ok(Err(e)) => {
                return Err(DriverError::Other(format!(
                    "codex websocket connect failed: {e}"
                )));
            }
            Err(_) => {
                return Err(DriverError::Other(
                    "codex websocket connect timed out".into(),
                ));
            }
        };
    let (sink, stream) = ws.split();
    tokio::spawn(
        Conn {
            sink,
            stream,
            cmd_rx: conn.cmd_rx,
            pending: HashMap::new(),
            approvals: HashMap::new(),
            next_id: 0,
            parser: CodexParser::new(control.inner.shared.clone(), spec.output_schema.is_some()),
            transcript: conn.transcript,
            events: conn.events,
            exit,
            _guard: conn.guard,
        }
        .run(),
    );

    control
        .request(
            "initialize",
            json!({"clientInfo": {
                "name": "so",
                "title": null,
                "version": env!("CARGO_PKG_VERSION"),
            }}),
            Kind::Plain,
            REQUEST_TIMEOUT,
        )
        .await?;
    let _ = control.inner.cmd.send(Cmd::Notify {
        method: "initialized",
    });

    let method = if spec.resume.is_some() && spec.fork {
        "thread/fork"
    } else if spec.resume.is_some() {
        "thread/resume"
    } else {
        "thread/start"
    };
    let res = control
        .request(method, thread_params(spec), Kind::Thread, REQUEST_TIMEOUT)
        .await?;
    let thread_id = res["thread"]["id"]
        .as_str()
        .ok_or_else(|| DriverError::Other(format!("{method} response has no thread id")))?
        .to_string();
    control.send(&spec.prompt).await?;
    Ok((thread_id, port))
}

struct ConnParts {
    transcript: SharedTranscript,
    events: EventSink,
    cmd_rx: mpsc::UnboundedReceiver<Cmd>,
    guard: ProducerGuard,
}

/// Waits for the server's `listening on:` banner.
async fn wait_banner(
    rx: oneshot::Receiver<String>,
    exit: &ExitWatch,
) -> Result<String, DriverError> {
    let mut exit = exit.clone();
    tokio::select! {
        r = rx => r.map_err(|_| DriverError::Other(
            "codex app-server ended its output before it printed a listening address".into())),
        _ = exit.wait_for(|v| v.is_some()) => Err(DriverError::Other(
            "codex app-server exited before it printed a listening address".into())),
        _ = tokio::time::sleep(BANNER_TIMEOUT) => Err(DriverError::Other(format!(
            "codex app-server printed no listening address within {} s", BANNER_TIMEOUT.as_secs()))),
    }
}

/// Finds the listening address in the server's log lines (either stream).
#[derive(Clone)]
struct Banner(Arc<Mutex<Option<oneshot::Sender<String>>>>);

impl LineParser for Banner {
    fn parse_line(&mut self, line: &str) -> Vec<HarnessEvent> {
        if let Some((_, addr)) = line.split_once("listening on: ")
            && let Some(tx) = self.0.lock().unwrap_or_else(|p| p.into_inner()).take()
        {
            let _ = tx.send(addr.trim().to_string());
        }
        vec![]
    }
}

/// Polls `GET /readyz` until 200, the process exits or the deadline passes.
async fn wait_ready(port: u16, exit: &ExitWatch) -> Result<(), DriverError> {
    let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
    loop {
        if let Some(code) = *exit.borrow() {
            return Err(DriverError::Other(format!(
                "codex app-server exited before it was ready (code {code:?})"
            )));
        }
        if readyz(port).await {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(DriverError::Other(format!(
                "codex app-server not ready on port {port} after {} s",
                READY_TIMEOUT.as_secs()
            )));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn readyz(port: u16) -> bool {
    let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)).await else {
        return false;
    };
    let req =
        format!("GET /readyz HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    if s.write_all(req.as_bytes()).await.is_err() {
        return false;
    }
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        (&mut s).take(8192).read_to_end(&mut buf),
    )
    .await;
    buf.starts_with(b"HTTP/1.1 200") || buf.starts_with(b"HTTP/1.0 200")
}

type Reply = oneshot::Sender<Result<Value, RpcError>>;

enum Cmd {
    Decision(String, bool, oneshot::Sender<Result<(), DriverError>>),
    Request {
        method: &'static str,
        params: Value,
        kind: Kind,
        reply: Reply,
    },
    Notify {
        method: &'static str,
    },
    Close(oneshot::Sender<()>),
}

#[derive(Debug)]
struct Inner {
    proc: ProcessHandle,
    cmd: mpsc::UnboundedSender<Cmd>,
    shared: Arc<Mutex<Shared>>,
    effort: Option<String>,
    output_schema: Option<Value>,
    /// Serialises `send`, so a second concurrent send sees the turn the first
    /// one started and steers it instead of starting another.
    send_lock: tokio::sync::Mutex<()>,
    token_file: std::path::PathBuf,
}

/// Clonable control handle for a running codex app-server. Dropping the last
/// clone kills the process group.
#[derive(Debug, Clone)]
pub struct CodexControl {
    inner: Arc<Inner>,
}

impl CodexControl {
    pub async fn decide(&self, request_id: &str, allow: bool) -> Result<(), DriverError> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .cmd
            .send(Cmd::Decision(request_id.to_owned(), allow, tx))
            .map_err(|_| DriverError::Closed)?;
        tokio::time::timeout(REQUEST_TIMEOUT, rx)
            .await
            .map_err(|_| DriverError::Other("approval timed out".into()))?
            .map_err(|_| DriverError::Closed)?
    }

    async fn request(
        &self,
        method: &'static str,
        params: Value,
        kind: Kind,
        timeout: Duration,
    ) -> Result<Value, DriverError> {
        let (reply, rx) = oneshot::channel();
        self.inner
            .cmd
            .send(Cmd::Request {
                method,
                params,
                kind,
                reply,
            })
            .map_err(|_| DriverError::Closed)?;
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(v))) => Ok(v),
            Ok(Ok(Err(e))) => Err(DriverError::Other(format!(
                "codex {method} failed: {} (code {})",
                e.message, e.code
            ))),
            Ok(Err(_)) => Err(DriverError::Closed),
            Err(_) => Err(DriverError::Other(format!(
                "codex {method} timed out after {} s",
                timeout.as_secs()
            ))),
        }
    }

    fn snapshot(&self) -> (Option<String>, Option<String>) {
        let s = self.inner.shared.lock().unwrap_or_else(|p| p.into_inner());
        (
            s.thread_id.clone(),
            s.active.then(|| s.turn_id.clone()).flatten(),
        )
    }

    /// `turn/start` when idle, `turn/steer` into the running turn otherwise.
    pub async fn send(&self, text: &str) -> Result<(), DriverError> {
        let _serial = self.inner.send_lock.lock().await;
        let (thread, turn) = self.snapshot();
        let thread = thread.ok_or(DriverError::Closed)?;
        let input = json!([{"type": "text", "text": text}]);
        if let Some(turn) = turn {
            let steer = self
                .request(
                    "turn/steer",
                    json!({"threadId": thread, "expectedTurnId": turn, "input": input}),
                    Kind::Plain,
                    REQUEST_TIMEOUT,
                )
                .await;
            if steer.is_ok() {
                return Ok(());
            }
            // Rejected (the turn may have just ended): start a new turn.
        }
        let mut params = json!({"threadId": thread, "input": input});
        if let Some(e) = &self.inner.effort {
            params["effort"] = json!(e);
        }
        if let Some(s) = &self.inner.output_schema {
            params["outputSchema"] = s.clone();
        }
        self.request("turn/start", params, Kind::Turn, REQUEST_TIMEOUT)
            .await
            .map(|_| ())
    }

    /// `turn/interrupt` for the running turn and waits (5 s) for the response.
    /// The turn then ends with `TurnFinished`; the run stays alive. A no-op
    /// when no turn is running.
    pub async fn interrupt(&self) -> Result<(), DriverError> {
        let (thread, turn) = self.snapshot();
        let (Some(thread), Some(turn)) = (thread, turn) else {
            return Ok(());
        };
        self.request(
            "turn/interrupt",
            json!({"threadId": thread, "turnId": turn}),
            Kind::Plain,
            INTERRUPT_TIMEOUT,
        )
        .await
        .map(|_| ())
    }

    /// Closes the WebSocket, deletes the token file and ends the process:
    /// `Exited` if SIGTERM sufficed, `Killed` only after SIGKILL. app-server
    /// never exits by itself, so the wait before SIGTERM is capped at 500 ms.
    pub async fn shutdown(&self, deadline: Duration) -> Result<ShutdownOutcome, DriverError> {
        let (tx, rx) = oneshot::channel();
        if self.inner.cmd.send(Cmd::Close(tx)).is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(1), rx).await;
        }
        let _ = std::fs::remove_file(&self.inner.token_file);
        Ok(self
            .inner
            .proc
            .shutdown_by_signal(deadline.min(CLEAN_EXIT_WAIT))
            .await)
    }

    pub fn pid(&self) -> Option<u32> {
        self.inner.proc.pid
    }
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Owns the WebSocket: writes requests, matches responses, turns
/// notifications into events. Ends when the socket closes, the process exits
/// or every control handle is gone, and drops its event sender then so the
/// event channel can close.
struct Conn {
    sink: futures_util::stream::SplitSink<WsStream, Message>,
    stream: futures_util::stream::SplitStream<WsStream>,
    cmd_rx: mpsc::UnboundedReceiver<Cmd>,
    pending: HashMap<u64, (Kind, Reply)>,
    // A fresh handle prevents a delayed decision from matching a reused wire id.
    approvals: HashMap<String, Value>,
    next_id: u64,
    parser: CodexParser,
    transcript: SharedTranscript,
    events: EventSink,
    exit: ExitWatch,
    /// Holds back `Exited` until this task is done with the event stream.
    _guard: ProducerGuard,
}

impl Conn {
    async fn run(mut self) {
        let mut closing = false;
        let mut process_exited = false;
        let mut exit = self.exit.clone();
        loop {
            tokio::select! {
                cmd = self.cmd_rx.recv() => match cmd {
                    None => { closing = true; break }
                    Some(Cmd::Close(done)) => {
                        closing = true;
                        let _ = self.sink.close().await;
                        let _ = done.send(());
                        break;
                    }
                    Some(Cmd::Decision(key, allow, tx)) => {
                        let result = self.decide(key, allow).await;
                        let _ = tx.send(result);
                    }
                    Some(Cmd::Notify { method }) => {
                        self.write(json!({"method": method})).await;
                    }
                    Some(Cmd::Request { method, params, kind, reply }) => {
                        self.next_id += 1;
                        let id = self.next_id;
                        self.pending.insert(id, (kind, reply));
                        self.write(json!({"method": method, "id": id, "params": params})).await;
                    }
                },
                msg = self.stream.next() => match msg {
                    Some(Ok(Message::Text(t))) => self.incoming(t.as_str()).await,
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        let _ = self.events.send(HarnessEvent::Error {
                            kind: ErrorKind::Other,
                            message: format!("codex websocket error: {e}"),
                        });
                        break;
                    }
                },
                _ = exit.changed() => { process_exited = true; break }
            }
        }
        // Requests still waiting get `Closed` (their senders drop here).
        self.pending.clear();
        let why = if process_exited {
            Some("harness exited")
        } else if !closing {
            Some("connection to codex app-server lost")
        } else {
            None
        };
        if let Some(why) = why {
            for e in self.parser.fail_open_turn(why) {
                self.events.send(e);
            }
        }
    }

    /// Sends one frame, recording it first (secrets redacted).
    async fn write(&mut self, frame: Value) -> bool {
        let shown = redact_frame(&frame).to_string();
        let offset = record_with(&self.transcript, Dir::Out, Channel::Ws, &shown, &[], |e| {
            self.events.send(e);
        });
        let _ = self.events.send(HarnessEvent::Raw {
            channel: Channel::Ws,
            line: shown,
            offset,
        });
        if let Err(e) = self
            .sink
            .send(Message::Text(frame.to_string().into()))
            .await
        {
            let _ = self.events.send(HarnessEvent::Error {
                kind: ErrorKind::Other,
                message: format!("codex websocket write failed: {e}"),
            });
            return false;
        }
        true
    }

    async fn decide(&mut self, request_id: String, allowed: bool) -> Result<(), DriverError> {
        let id = self
            .approvals
            .remove(&request_id)
            .ok_or_else(|| DriverError::Other("stale approval".into()))?;
        let decision = if allowed { "accept" } else { "decline" };
        if !self
            .write(json!({"id":id,"result":{"decision":decision}}))
            .await
        {
            return Err(DriverError::Closed);
        }
        self.events.send(HarnessEvent::ApprovalResolved {
            request_id,
            allowed,
        });
        Ok(())
    }

    fn current_turn(&self, params: &Value) -> bool {
        let state = self.parser.shared();
        state.active
            && state.turn_id.is_some()
            && state.thread_id.is_some()
            && params["turnId"].as_str() == state.turn_id.as_deref()
            && params["threadId"].as_str() == state.thread_id.as_deref()
    }

    async fn incoming(&mut self, text: &str) {
        let v: Option<Value> = serde_json::from_str(text).ok();
        let mut events = Vec::new();
        let mut reply = None;
        if let Some(v) = &v {
            let method = v["method"].as_str();
            match (method, v.get("id")) {
                (
                    Some(
                        m @ ("item/commandExecution/requestApproval"
                        | "item/fileChange/requestApproval"),
                    ),
                    Some(id),
                ) if (id.is_string() || id.is_number()) && self.current_turn(&v["params"]) => {
                    if self.approvals.values().any(|wire| wire == id) {
                        return;
                    }
                    if self.approvals.len() >= 32 {
                        reply = Some(json!({"id":id,"result":{"decision":"decline"}}));
                    } else {
                        let request_id = so_core::new_id();
                        self.approvals.insert(request_id.clone(), id.clone());
                        let details = v["params"]["command"]
                            .as_str()
                            .or_else(|| v["params"]["reason"].as_str())
                            .unwrap_or("");
                        let description = so_core::redact::redact(&format!("{m} {details}"));
                        events.push(HarnessEvent::ApprovalRequested {
                            request_id,
                            description,
                        });
                    }
                }
                (Some(m), Some(id)) => {
                    events.push(HarnessEvent::Error {
                        kind: ErrorKind::Other,
                        message: format!("unsupported server request {m}"),
                    });
                    reply = Some(json!({
                        "id": id,
                        "error": {"code": -32601, "message": format!("method not found: {m}")},
                    }));
                }
                (Some(_), None) => events = self.parser.notification(v),
                (None, Some(id)) => {
                    if let Some((kind, tx)) = id.as_u64().and_then(|n| self.pending.remove(&n)) {
                        let res = match v.get("error") {
                            Some(e) => Err(RpcError {
                                code: e["code"].as_i64().unwrap_or(0),
                                message: e["message"].as_str().unwrap_or("unknown error").into(),
                            }),
                            None => Ok(v["result"].clone()),
                        };
                        if let Ok(r) = &res {
                            events = self.parser.response(kind, r);
                        }
                        let _ = tx.send(res);
                    }
                }
                (None, None) => {}
            }
        }
        if events.iter().any(|e| {
            matches!(
                e,
                HarnessEvent::TurnFinished { .. } | HarnessEvent::TurnStarted
            )
        }) {
            self.approvals.clear();
        }
        let offset = record_with(&self.transcript, Dir::In, Channel::Ws, text, &events, |e| {
            self.events.send(e);
        });
        let _ = self.events.send(HarnessEvent::Raw {
            channel: Channel::Ws,
            line: text.to_string(),
            offset,
        });
        for e in events {
            let _ = self.events.send(e);
        }
        if let Some(r) = reply {
            self.write(r).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_commands() {
        let d = CodexDriver::default();
        let mut j = JoinInfo {
            account_name: "codex-acc2".into(),
            native_session_id: "thr".into(),
            endpoint: Some(crate::driver::Endpoint {
                url: "ws://127.0.0.1:9".into(),
                secret_env: Some((WS_TOKEN_ENV.into(), "s3kr1t".into())),
                directory: None,
            }),
            cwd: "/w".into(),
        };
        let live = d.join_command(&j);
        assert_eq!(
            live.argv,
            [
                "codex-acc2",
                "resume",
                "--remote",
                "ws://127.0.0.1:9",
                "--remote-auth-token-env",
                "SO_WS_TOKEN",
                "thr"
            ]
        );
        assert_eq!(
            live.env,
            [("SO_WS_TOKEN".to_string(), "s3kr1t".to_string())]
        );
        assert!(!live.argv.iter().any(|a| a.contains("s3kr1t")));
        j.endpoint = None;
        let after = d.join_command(&j);
        assert_eq!(after.argv, ["codex-acc2", "resume", "thr"]);
        assert!(after.env.is_empty());
    }
}
