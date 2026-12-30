//! Production UI API session: all HTTP work on a tokio runtime thread.
//!
//! The egui thread never blocks on the network. It polls [`LiveMsg`] once per
//! frame; snapshots refresh on a timer, SSE reconnects with exponential
//! backoff, and actions run concurrently on the runtime's blocking pool.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{watch, Notify};

use crate::api::{
    next_backoff_ms, ApiError, ApiMode, ApiResult, EventStream, HttpApi, RemoteEvent, UiApi,
};
use crate::model::{ActionResult, PanelSnapshot, UiAction, UiEvent};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    Connecting,
    Connected,
    Reconnecting,
    Unauthorized,
    Stopped,
}

impl ConnectionState {
    pub fn label(self) -> &'static str {
        match self {
            Self::Connecting => "CONNECTING",
            Self::Connected => "CONNECTED",
            Self::Reconnecting => "RECONNECTING",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::Stopped => "STOPPED",
        }
    }
}

#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum LiveCommand {
    Refresh,
    Action(UiAction),
    SetInterval(u64),
    SetPaused(bool),
    Shutdown,
}

#[derive(Debug)]
pub enum LiveMsg {
    Snapshot(PanelSnapshot),
    Event(RemoteEvent),
    ActionDone(UiAction, ApiResult<ActionResult>),
    SnapshotError(String),
    Connection {
        state: ConnectionState,
        attempt: u32,
        retry_in_s: u64,
        detail: String,
    },
}

enum SseMsg {
    Event(Box<RemoteEvent>),
    Connection {
        state: ConnectionState,
        attempt: u32,
        retry_in_s: u64,
        detail: String,
    },
}

/// Callback invoked whenever the worker queues a message for the panel. The
/// native shell installs `egui::Context::request_repaint` here so snapshots
/// and SSE frames render without waiting for a mouse move.
pub type Wake = Arc<dyn Fn() + Send + Sync + 'static>;

#[derive(Clone)]
struct Emitter {
    tx: Sender<LiveMsg>,
    wake: Arc<Mutex<Option<Wake>>>,
}

impl Emitter {
    fn send(&self, message: LiveMsg) -> bool {
        let sent = self.tx.send(message).is_ok();
        let wake = self.wake.lock().ok().and_then(|guard| guard.clone());
        if let Some(wake) = wake {
            wake();
        }
        sent
    }
}

pub struct RemoteSession {
    cmd_tx: UnboundedSender<LiveCommand>,
    msg_rx: Receiver<LiveMsg>,
    base: String,
    token_configured: bool,
    wake: Arc<Mutex<Option<Wake>>>,
    finalized: Arc<AtomicBool>,
    _worker: Option<thread::JoinHandle<()>>,
}

impl RemoteSession {
    pub fn spawn(base: String, token: String, refresh_s: u64) -> Result<Self, String> {
        Self::spawn_with_wake(base, token, refresh_s, None)
    }

    pub fn spawn_with_wake(
        base: String,
        token: String,
        refresh_s: u64,
        wake: Option<Wake>,
    ) -> Result<Self, String> {
        let token_configured = !token.is_empty();
        let http = Arc::new(HttpApi::with_token(base.clone(), token));
        let (cmd_tx, cmd_rx) = unbounded_channel();
        let (msg_tx, msg_rx) = channel();
        let wake_slot: Arc<Mutex<Option<Wake>>> = Arc::new(Mutex::new(wake));
        let finalized = Arc::new(AtomicBool::new(false));
        let emitter = Emitter {
            tx: msg_tx,
            wake: Arc::clone(&wake_slot),
        };
        let worker_http = Arc::clone(&http);
        let headline = base.clone();
        let worker_finalized = Arc::clone(&finalized);
        let worker_wake = Arc::clone(&wake_slot);
        let worker = thread::Builder::new()
            .name("rr-ui-io".into())
            .spawn(move || {
                worker_main(worker_http, cmd_rx, emitter, refresh_s);
                worker_finalized.store(true, Ordering::SeqCst);
                let wake = worker_wake.lock().ok().and_then(|guard| guard.clone());
                if let Some(wake) = wake {
                    wake();
                }
            })
            .map_err(|e| format!("spawn UI IO thread: {e} ({headline})"))?;
        Ok(Self {
            cmd_tx,
            msg_rx,
            base,
            token_configured,
            wake: wake_slot,
            finalized,
            _worker: Some(worker),
        })
    }

    /// Install the egui wake callback. Idempotent; the first install sticks
    /// unless a later caller replaces it.
    pub fn set_wake(&self, wake: Wake) {
        if let Ok(mut guard) = self.wake.lock() {
            *guard = Some(wake);
        }
    }

    pub fn has_wake(&self) -> bool {
        self.wake
            .lock()
            .map(|guard| guard.is_some())
            .unwrap_or(false)
    }

    /// True once the background IO thread has ended.
    pub fn is_finalized(&self) -> bool {
        self.finalized.load(Ordering::SeqCst)
    }

    pub fn mode(&self) -> ApiMode {
        ApiMode::Live
    }

    pub fn endpoint(&self) -> String {
        self.base.clone()
    }

    pub fn token_configured(&self) -> bool {
        self.token_configured
    }

    pub fn request_refresh(&self) -> bool {
        self.cmd_tx.send(LiveCommand::Refresh).is_ok()
    }

    pub fn dispatch(&self, action: UiAction) -> bool {
        self.cmd_tx.send(LiveCommand::Action(action)).is_ok()
    }

    pub fn set_interval(&self, seconds: u64) -> bool {
        self.cmd_tx
            .send(LiveCommand::SetInterval(seconds.max(1)))
            .is_ok()
    }

    pub fn set_paused(&self, paused: bool) -> bool {
        self.cmd_tx.send(LiveCommand::SetPaused(paused)).is_ok()
    }

    pub fn try_recv(&self) -> Option<LiveMsg> {
        self.msg_rx.try_recv().ok()
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Option<LiveMsg> {
        self.msg_rx.recv_timeout(timeout).ok()
    }
}

impl Drop for RemoteSession {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(LiveCommand::Shutdown);
    }
}

fn worker_main(
    http: Arc<HttpApi>,
    cmd_rx: UnboundedReceiver<LiveCommand>,
    emitter: Emitter,
    refresh_s: u64,
) {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("rr-ui-net")
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            emitter.send(LiveMsg::Connection {
                state: ConnectionState::Stopped,
                attempt: 0,
                retry_in_s: 0,
                detail: format!("tokio runtime: {err}"),
            });
            return;
        }
    };
    runtime.block_on(run(http, cmd_rx, emitter, refresh_s));
}

async fn run(
    http: Arc<HttpApi>,
    mut cmd_rx: UnboundedReceiver<LiveCommand>,
    emitter: Emitter,
    refresh_s: u64,
) {
    let (sse_tx, mut sse_rx) = unbounded_channel::<SseMsg>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let sse_task = tokio::spawn(events_loop(Arc::clone(&http), sse_tx, shutdown_rx));
    let inflight = Arc::new(AtomicBool::new(false));
    let refresh_notify = Arc::new(Notify::new());
    let mut interval_s = refresh_s.max(1);
    let mut paused = false;
    let mut next = tokio::time::Instant::now();

    spawn_snapshot(Arc::clone(&http), emitter.clone(), Arc::clone(&inflight));
    loop {
        let sleep = tokio::time::sleep_until(next);
        tokio::select! {
            _ = sleep, if !paused => {
                next = tokio::time::Instant::now() + Duration::from_secs(interval_s);
                spawn_snapshot(Arc::clone(&http), emitter.clone(), Arc::clone(&inflight));
            }
            command = cmd_rx.recv() => {
                match command {
                    Some(LiveCommand::Refresh) => {
                        spawn_snapshot(Arc::clone(&http), emitter.clone(), Arc::clone(&inflight));
                    }
                    Some(LiveCommand::Action(action)) => {
                        spawn_action(
                            Arc::clone(&http),
                            emitter.clone(),
                            Arc::clone(&refresh_notify),
                            action,
                        );
                    }
                    Some(LiveCommand::SetInterval(seconds)) => {
                        interval_s = seconds.max(1);
                        paused = false;
                        next = tokio::time::Instant::now();
                    }
                    Some(LiveCommand::SetPaused(value)) => {
                        paused = value;
                        if !paused {
                            next = tokio::time::Instant::now();
                        }
                    }
                    Some(LiveCommand::Shutdown) | None => {
                        break;
                    }
                }
            }
            _ = refresh_notify.notified() => {
                spawn_snapshot(
                    Arc::clone(&http),
                    emitter.clone(),
                    Arc::clone(&inflight),
                );
            }
            message = sse_rx.recv() => {
                match message {
                    Some(SseMsg::Event(event)) => {
                        let event = *event;
                        if matches!(event.event, UiEvent::Gap(_)) {
                            spawn_snapshot(
                                Arc::clone(&http),
                                emitter.clone(),
                                Arc::clone(&inflight),
                            );
                        }
                        let _ = emitter.send(LiveMsg::Event(event));
                    }
                    Some(SseMsg::Connection {
                        state,
                        attempt,
                        retry_in_s,
                        detail,
                    }) => {
                        let _ = emitter.send(LiveMsg::Connection {
                            state,
                            attempt,
                            retry_in_s,
                            detail,
                        });
                    }
                    None => {}
                }
            }
        }
    }
    let _ = shutdown_tx.send(true);
    sse_task.abort();
}

fn spawn_snapshot(http: Arc<HttpApi>, emitter: Emitter, inflight: Arc<AtomicBool>) {
    if inflight.swap(true, Ordering::AcqRel) {
        return;
    }
    tokio::spawn(async move {
        let result = tokio::task::spawn_blocking(move || http.snapshot()).await;
        inflight.store(false, Ordering::Release);
        match result {
            Ok(Ok(snapshot)) => {
                let _ = emitter.send(LiveMsg::Snapshot(snapshot));
            }
            Ok(Err(err)) => {
                let _ = emitter.send(LiveMsg::SnapshotError(err.message));
            }
            Err(err) => {
                let _ = emitter.send(LiveMsg::SnapshotError(format!("snapshot task: {err}")));
            }
        }
    });
}

fn spawn_action(http: Arc<HttpApi>, emitter: Emitter, refresh: Arc<Notify>, action: UiAction) {
    tokio::spawn(async move {
        let request = action.clone();
        let result = tokio::task::spawn_blocking(move || http.action(&request)).await;
        let result = match result {
            Ok(result) => result,
            Err(err) => Err(ApiError::new(format!("action task: {err}"))),
        };
        let ok = result.as_ref().map(|value| value.ok).unwrap_or(false);
        let _ = emitter.send(LiveMsg::ActionDone(action, result));
        if ok {
            refresh.notify_one();
        }
    });
}

async fn events_loop(
    http: Arc<HttpApi>,
    tx: UnboundedSender<SseMsg>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut cursor: Option<String> = None;
    let mut attempt: u32 = 0;
    let mut last_error = String::new();
    loop {
        if *shutdown.borrow() {
            return;
        }
        if attempt == 0 {
            let _ = tx.send(SseMsg::Connection {
                state: ConnectionState::Connecting,
                attempt: 0,
                retry_in_s: 0,
                detail: String::new(),
            });
        } else {
            let delay_ms = next_backoff_ms(attempt.saturating_sub(1));
            let _ = tx.send(SseMsg::Connection {
                state: if last_error.contains("HTTP 401") {
                    ConnectionState::Unauthorized
                } else {
                    ConnectionState::Reconnecting
                },
                attempt,
                retry_in_s: delay_ms.div_ceil(1_000),
                detail: last_error.clone(),
            });
            tokio::select! {
                _ = shutdown.changed() => return,
                _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
            }
        }
        if *shutdown.borrow() {
            return;
        }
        let open_http = Arc::clone(&http);
        let open_cursor = cursor.clone();
        let opened =
            tokio::task::spawn_blocking(move || open_http.events(open_cursor.as_deref())).await;
        let stream: ApiResult<EventStream> = match opened {
            Ok(result) => result,
            Err(err) => Err(ApiError::new(format!("sse task: {err}"))),
        };
        match stream {
            Ok(mut stream) => {
                let _ = tx.send(SseMsg::Connection {
                    state: ConnectionState::Connected,
                    attempt: attempt.saturating_add(1),
                    retry_in_s: 0,
                    detail: String::new(),
                });
                attempt = 0;
                loop {
                    tokio::select! {
                        _ = shutdown.changed() => return,
                        frame = stream.next() => {
                            match frame {
                                Some(mut frame) => {
                                    if let Some(id) = frame.id.take() {
                                        cursor = Some(id);
                                    }
                                    if tx.send(SseMsg::Event(Box::new(frame))).is_err() {
                                        return;
                                    }
                                }
                                None => {
                                    last_error = "SSE stream closed by the server".to_owned();
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(err) => {
                last_error = err.message;
            }
        }
        attempt = attempt.saturating_add(1).max(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_labels_are_distinct() {
        let labels = [
            ConnectionState::Connecting.label(),
            ConnectionState::Connected.label(),
            ConnectionState::Reconnecting.label(),
            ConnectionState::Unauthorized.label(),
            ConnectionState::Stopped.label(),
        ];
        assert_eq!(
            labels,
            [
                "CONNECTING",
                "CONNECTED",
                "RECONNECTING",
                "UNAUTHORIZED",
                "STOPPED"
            ]
        );
    }
}
