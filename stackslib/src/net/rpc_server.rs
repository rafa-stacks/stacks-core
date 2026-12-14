// Copyright (C) 2020-2026 Stacks Open Internet Foundation
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use mio::net as mio_net;
use rusqlite::{Error as SqliteError, ErrorCode as SqliteErrorCode};
use stacks_common::types::net::PeerHost;
use stacks_common::util::get_epoch_time_secs;
use stacks_marf::Error as MARFError;

use crate::monitoring;
use crate::net::connection::ConnectionOptions;
use crate::net::http::error::{HttpBadRequest, HttpServiceUnavailable};
use crate::net::http::{
    HttpRequestContents, HttpRequestPreamble, HttpResponseContents, HttpResponsePreamble,
};
use crate::net::httpcore::{RPCRequestHandler, RPCRouteTable, StacksHttpResponse};
use crate::net::poll::{NetworkPollState, NetworkState};
use crate::net::rpc::{ConversationHttp, InboundHttpMessage};
use crate::net::rpc_state::{ReadOnlyRpcContext, WriteRpcContext};
use crate::net::server::HttpPeer;
use crate::net::Error as NetError;
use crate::util_lib::db::Error as DBError;

/// Default stack size for RPC worker threads (32 MiB), matching `BLOCK_PROCESSOR_STACK_SIZE`
/// so deep Clarity VM evaluations do not overflow the thread stack.
pub const DEFAULT_RPC_WORKER_STACK_SIZE: usize = 32 * 1024 * 1024;

/// Default maximum number of in-flight (queued + active) RPC requests before
/// returning `HTTP 503 Service Unavailable`.
pub const DEFAULT_MAX_INFLIGHT_RPC_REQUESTS: usize = 256;

/// Default poll timeout (ms) for the `rpc-io` reactor loop.
pub const DEFAULT_RPC_IO_POLL_TIMEOUT_MS: u64 = 50;

/// Default capacity of the P2P relay channel connecting `rpc-writer` to `PeerNetwork`.
pub const DEFAULT_RPC_RELAY_CHANNEL_CAPACITY: usize = 256;

/// Default number of read-only RPC worker threads.
///
/// Uses a lean default in test builds so multi-node integration tests do not exhaust
/// file-descriptor or virtual-memory budgets, and scales with available CPU cores in
/// production builds.
pub fn default_rpc_threads() -> usize {
    if cfg!(any(test, feature = "testing")) {
        2
    } else {
        thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .clamp(2, 8)
    }
}

/// Return true if `err` looks like SQLite `SQLITE_CANTOPEN` (often caused by
/// `EMFILE` open-file-descriptor exhaustion) or an OS "Too many open files" error.
fn is_fd_limit_or_cantopen_error(err: &NetError) -> bool {
    let is_sqlite_cantopen = |sql_err: &SqliteError| {
        matches!(
            sql_err,
            SqliteError::SqliteFailure(ffi_err, _) if ffi_err.code == SqliteErrorCode::CannotOpen
        )
    };
    let is_emfile_str = |s: &str| {
        s.contains("CannotOpen")
            || s.contains("unable to open database file")
            || s.to_ascii_lowercase().contains("too many open files")
    };

    match err {
        NetError::DBError(DBError::SqliteError(sql_err)) => is_sqlite_cantopen(sql_err),
        NetError::DBError(DBError::IndexError(MARFError::SQLError(sql_err)))
        | NetError::MARFError(MARFError::SQLError(sql_err)) => is_sqlite_cantopen(sql_err),
        NetError::DBError(DBError::IOError(io_err))
        | NetError::ReadError(io_err)
        | NetError::WriteError(io_err) => is_emfile_str(&io_err.to_string()),
        NetError::ChainstateError(msg) | NetError::SendError(msg) => is_emfile_str(msg),
        _ => false,
    }
}

/// Return an actionable operator hint when [`RpcServer::spawn`] fails due to a
/// likely open-file-descriptor (`RLIMIT_NOFILE` / `ulimit -n`) limit exhaustion.
pub fn rpc_startup_error_hint(err: &NetError, rpc_threads: usize) -> Option<String> {
    if !is_fd_limit_or_cantopen_error(err) {
        return None;
    }
    Some(format!(
        "Hint: each RPC worker opens its own read-only SQLite handles (configured rpc_threads={rpc_threads}), \
         which can exhaust the process open-file-descriptor limit (e.g., macOS defaults to `ulimit -n 256`). \
         Try raising the limit (e.g., `ulimit -n 65536` or `LimitNOFILE=65536`) or lowering `node.rpc_threads` / `STACKS_RPC_THREADS`."
    ))
}

/// Configuration for the multi-threaded HTTP [`RpcServer`].
#[derive(Clone, Debug)]
pub struct RpcServerConfig {
    /// Local address to bind for inbound HTTP RPC traffic.
    pub rpc_bind: SocketAddr,
    /// HTTP connection/framing options (timeouts, `max_http_clients`, auth token, etc.).
    pub connection_opts: ConnectionOptions,
    /// Number of read-only worker threads (`>= 1`).
    pub rpc_threads: usize,
    /// Maximum total in-flight (queued + active) RPC requests before shedding load with HTTP 503.
    pub max_inflight_rpc_requests: usize,
    /// Stack size in bytes for each RPC worker and write-lane thread.
    pub worker_stack_size: usize,
    /// Poll timeout (ms) for the `rpc-io` `mio::Poll` loop.
    pub poll_timeout_ms: u64,
}

impl RpcServerConfig {
    pub fn new(rpc_bind: SocketAddr, connection_opts: ConnectionOptions) -> Self {
        Self {
            rpc_bind,
            connection_opts,
            rpc_threads: default_rpc_threads(),
            max_inflight_rpc_requests: DEFAULT_MAX_INFLIGHT_RPC_REQUESTS,
            worker_stack_size: DEFAULT_RPC_WORKER_STACK_SIZE,
            poll_timeout_ms: DEFAULT_RPC_IO_POLL_TIMEOUT_MS,
        }
    }
}

/// Factory creating a thread-owned [`ReadOnlyRpcContext`] on each `rpc-worker-*` thread.
pub type ReadOnlyContextFactory =
    Arc<dyn Fn() -> Result<ReadOnlyRpcContext, NetError> + Send + Sync>;

/// Factory creating the thread-owned [`WriteRpcContext`] on the dedicated `rpc-writer` thread.
pub type WriteContextFactory = Box<dyn FnOnce() -> Result<WriteRpcContext, NetError> + Send>;

const RPC_LANE_READ: &str = "read";
const RPC_LANE_WRITE: &str = "write";

enum WaitState<T> {
    Waiting,
    Job(T),
    Closed,
}

/// Per-worker direct-handoff slot used to implement LIFO (MRU) idle-worker wakeup.
struct WaitSlot<T> {
    state: Mutex<WaitState<T>>,
    cv: Condvar,
}

impl<T> WaitSlot<T> {
    fn new() -> Self {
        Self {
            state: Mutex::new(WaitState::Waiting),
            cv: Condvar::new(),
        }
    }

    fn deliver(&self, state: WaitState<T>) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = state;
        self.cv.notify_one();
    }

    fn wait_for_job(&self) -> Option<T> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while matches!(*guard, WaitState::Waiting) {
            guard = self
                .cv
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        match std::mem::replace(&mut *guard, WaitState::Waiting) {
            WaitState::Job(item) => Some(item),
            WaitState::Closed => None,
            WaitState::Waiting => unreachable!(),
        }
    }
}

/// Bounded job queue with LIFO (MRU) idle-worker wakeup and FIFO overflow buffering.
///
/// Waking the most-recently-used idle worker keeps low-concurrency traffic warm on a
/// single worker's CPU L1/L2 caches, SQLite page caches, and MARF block/trie caches,
/// while still scaling out across all worker threads immediately under concurrent load.
struct JobQueue<T> {
    lane: &'static str,
    inner: Mutex<JobQueueInner<T>>,
}

struct JobQueueInner<T> {
    queue: VecDeque<T>,
    idle_waiters: Vec<Arc<WaitSlot<T>>>,
    max_len: usize,
    closed: bool,
}

impl<T> JobQueue<T> {
    fn new(lane: &'static str, max_len: usize) -> Self {
        // Pre-register the labeled queue-depth gauge series at 0.
        monitoring::add_rpc_queue_depth(lane, 0);
        Self {
            lane,
            inner: Mutex::new(JobQueueInner {
                queue: VecDeque::new(),
                idle_waiters: Vec::new(),
                max_len: max_len.max(1),
                closed: false,
            }),
        }
    }

    fn try_push(&self, item: T) -> Result<(), T> {
        let handoff_slot = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.closed {
                return Err(item);
            }
            if let Some(slot) = guard.idle_waiters.pop() {
                Some(slot)
            } else {
                if guard.queue.len() >= guard.max_len {
                    return Err(item);
                }
                guard.queue.push_back(item);
                monitoring::add_rpc_queue_depth(self.lane, 1);
                return Ok(());
            }
        };

        if let Some(slot) = handoff_slot {
            slot.deliver(WaitState::Job(item));
        }
        Ok(())
    }

    fn pop(&self, slot: &Arc<WaitSlot<T>>) -> Option<T> {
        {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(item) = guard.queue.pop_front() {
                monitoring::add_rpc_queue_depth(self.lane, -1);
                return Some(item);
            }
            if guard.closed {
                return None;
            }
            guard.idle_waiters.push(Arc::clone(slot));
        }

        slot.wait_for_job()
    }

    fn close(&self) {
        let waiters = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.closed = true;
            let dropped = guard.queue.len() as i64;
            guard.queue.clear();
            if dropped > 0 {
                monitoring::add_rpc_queue_depth(self.lane, -dropped);
            }
            guard.idle_waiters.drain(..).collect::<Vec<_>>()
        };

        for slot in waiters {
            slot.deliver(WaitState::Closed);
        }
    }
}

/// RAII guard that tracks active worker count for a lane, even if a handler panics.
struct ActiveWorkerGuard {
    lane: &'static str,
}

impl ActiveWorkerGuard {
    fn new(lane: &'static str) -> Self {
        monitoring::inc_rpc_active_workers(lane);
        Self { lane }
    }
}

impl Drop for ActiveWorkerGuard {
    fn drop(&mut self) {
        monitoring::dec_rpc_active_workers(self.lane);
    }
}

/// RAII guard that decrements the global in-flight RPC request counter when dropped.
struct InflightGuard {
    counter: Arc<AtomicUsize>,
}

impl InflightGuard {
    fn acquire(counter: &Arc<AtomicUsize>, max_inflight: usize) -> Option<Self> {
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            if cur >= max_inflight {
                return None;
            }
            match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    monitoring::inc_rpc_inflight_requests();
                    return Some(Self {
                        counter: Arc::clone(counter),
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        monitoring::dec_rpc_inflight_requests();
    }
}

struct RpcJob {
    conn_id: usize,
    conn_gen: u64,
    handler: Box<dyn RPCRequestHandler>,
    preamble: HttpRequestPreamble,
    contents: HttpRequestContents,
    peer_addr: SocketAddr,
    keep_alive: bool,
    verb: String,
    path: String,
    metrics_id: String,
    request_latency_ms: u128,
    enqueued_at: Instant,
    _inflight: InflightGuard,
}

struct RpcJobResponse {
    conn_id: usize,
    conn_gen: u64,
    result: Result<(HttpResponsePreamble, HttpResponseContents), NetError>,
    keep_alive: bool,
    canonical_stacks_tip_height: Option<u64>,
    verb: String,
    path: String,
    request_latency_ms: u128,
    processing_time_ms: u128,
    p2p_msg_desc: String,
}

struct RpcClientConn {
    conn_gen: u64,
    convo: ConversationHttp,
    socket: mio_net::TcpStream,
    /// True while one request for this connection is queued or executing on a worker thread.
    inflight: bool,
    /// True when the remote peer half-closed its write side (`PermanentlyDrained` on `recv`).
    peer_write_closed: bool,
}

/// Multi-threaded HTTP RPC server decoupled from `PeerNetwork`.
///
/// Consists of:
/// - A dedicated `rpc-io` `mio::Poll` thread that accepts sockets, parses inbound HTTP requests,
///   dispatches parsed requests to worker queues, and streams responses back over non-blocking TCP.
/// - `rpc_threads` read-only worker threads (`rpc-worker-*`), each owning its own
///   [`ReadOnlyRpcContext`] with strictly read-only SQLite handles and a 32 MiB stack.
/// - A dedicated single `rpc-writer` thread owning [`WriteRpcContext`] so mutating RPCs
///   serialize cleanly without SQLite write-lock storms or P2P blocking.
pub struct RpcServer;

/// Handle to a running [`RpcServer`], supporting clean shutdown and thread joining.
pub struct RpcServerHandle {
    bound_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    io_waker: mio::SetReadiness,
    read_queue: Arc<JobQueue<RpcJob>>,
    write_queue: Arc<JobQueue<RpcJob>>,
    io_thread: Option<JoinHandle<()>>,
    writer_thread: Option<JoinHandle<()>>,
    worker_threads: Vec<JoinHandle<()>>,
    inflight_count: Arc<AtomicUsize>,
}

impl RpcServerHandle {
    /// Actual bound TCP address of the HTTP RPC listener (useful when binding to port `0`).
    pub fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    /// Current number of in-flight (queued + active) RPC requests across all workers.
    pub fn inflight_requests(&self) -> usize {
        self.inflight_count.load(Ordering::Acquire)
    }

    /// Signal shutdown without blocking.
    pub fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        let _ = self.io_waker.set_readiness(mio::Ready::readable());
        self.read_queue.close();
        self.write_queue.close();
    }

    /// Signal shutdown, wait for `rpc-io` to close the listening socket, and join every
    /// worker thread cleanly.
    pub fn shutdown_and_join(mut self) {
        self.shutdown_and_join_inner();
    }

    fn shutdown_and_join_inner(&mut self) {
        self.signal_shutdown();

        if let Some(jh) = self.io_thread.take() {
            if let Err(e) = jh.join() {
                warn!("rpc-io thread panicked during shutdown: {e:?}");
            }
        }

        // Ensure queues are closed even if io_thread exited unexpectedly before closing them.
        self.read_queue.close();
        self.write_queue.close();

        if let Some(jh) = self.writer_thread.take() {
            if let Err(e) = jh.join() {
                warn!("rpc-writer thread panicked during shutdown: {e:?}");
            }
        }

        for jh in self.worker_threads.drain(..) {
            if let Err(e) = jh.join() {
                warn!("rpc-worker thread panicked during shutdown: {e:?}");
            }
        }
    }
}

impl Drop for RpcServerHandle {
    fn drop(&mut self) {
        self.shutdown_and_join_inner();
    }
}

impl RpcServer {
    /// Bind `config.rpc_bind`, initialize all worker DB contexts (failing fast on error),
    /// and spawn the `rpc-io`, `rpc-worker-*`, and `rpc-writer` threads.
    pub fn spawn(
        config: RpcServerConfig,
        should_keep_running: Arc<AtomicBool>,
        read_only_factory: ReadOnlyContextFactory,
        write_factory: WriteContextFactory,
    ) -> Result<RpcServerHandle, NetError> {
        let num_workers = config.rpc_threads.max(1);
        let max_inflight = config.max_inflight_rpc_requests.max(1);
        let stack_size = config.worker_stack_size;

        // Bind the HTTP listening socket synchronously so callers see bind errors immediately
        // and the port is already accepting connections when `spawn()` returns.
        let event_capacity = (config.connection_opts.max_http_clients as usize)
            .max(config.connection_opts.max_sockets)
            .max(64);
        let mut network_state = NetworkState::new(event_capacity)?;
        let (server_handle, bound_addr) = network_state.bind(&config.rpc_bind)?;
        let (_response_waker_id, response_waker) = network_state.register_waker()?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let inflight_count = Arc::new(AtomicUsize::new(0));
        let read_queue = Arc::new(JobQueue::<RpcJob>::new(RPC_LANE_READ, max_inflight));
        let write_queue = Arc::new(JobQueue::<RpcJob>::new(RPC_LANE_WRITE, max_inflight));
        let (response_tx, response_rx) = mpsc::channel::<RpcJobResponse>();

        let mut worker_threads = Vec::with_capacity(num_workers);

        // Spawn read-only worker pool, waiting for each worker to confirm DB open success.
        for worker_idx in 0..num_workers {
            let factory = Arc::clone(&read_only_factory);
            let queue = Arc::clone(&read_queue);
            let resp_tx = response_tx.clone();
            let resp_waker = response_waker.clone();
            let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), NetError>>(1);

            let jh = thread::Builder::new()
                .name(format!("rpc-worker-{worker_idx}"))
                .stack_size(stack_size)
                .spawn(move || {
                    let mut ctx = match factory() {
                        Ok(ctx) => {
                            let _ = ready_tx.send(Ok(()));
                            ctx
                        }
                        Err(e) => {
                            if let Some(hint) = rpc_startup_error_hint(&e, num_workers) {
                                error!("rpc-worker-{worker_idx} failed to initialize read-only context: {e:?}. {hint}");
                            } else {
                                error!("rpc-worker-{worker_idx} failed to initialize read-only context: {e:?}");
                            }
                            let _ = ready_tx.send(Err(e));
                            return;
                        }
                    };
                    Self::run_readonly_worker(worker_idx, &mut ctx, &queue, &resp_tx, &resp_waker);
                })
                .map_err(|e| {
                    NetError::SendError(format!("Failed to spawn rpc-worker-{worker_idx}: {e}"))
                })?;

            match ready_rx.recv() {
                Ok(Ok(())) => worker_threads.push(jh),
                Ok(Err(e)) => {
                    read_queue.close();
                    write_queue.close();
                    let _ = jh.join();
                    for w in worker_threads {
                        let _ = w.join();
                    }
                    return Err(e);
                }
                Err(_) => {
                    read_queue.close();
                    write_queue.close();
                    let _ = jh.join();
                    for w in worker_threads {
                        let _ = w.join();
                    }
                    return Err(NetError::SendError(format!(
                        "rpc-worker-{worker_idx} exited before reporting readiness"
                    )));
                }
            }
        }

        // Spawn the dedicated write-RPC lane thread.
        let writer_thread = {
            let queue = Arc::clone(&write_queue);
            let resp_tx = response_tx.clone();
            let resp_waker = response_waker.clone();
            let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), NetError>>(1);

            let jh = thread::Builder::new()
                .name("rpc-writer".to_string())
                .stack_size(stack_size)
                .spawn(move || {
                    let mut ctx = match write_factory() {
                        Ok(ctx) => {
                            let _ = ready_tx.send(Ok(()));
                            ctx
                        }
                        Err(e) => {
                            if let Some(hint) = rpc_startup_error_hint(&e, num_workers) {
                                error!(
                                    "rpc-writer failed to initialize write context: {e:?}. {hint}"
                                );
                            } else {
                                error!("rpc-writer failed to initialize write context: {e:?}");
                            }
                            let _ = ready_tx.send(Err(e));
                            return;
                        }
                    };
                    Self::run_write_worker(&mut ctx, &queue, &resp_tx, &resp_waker);
                })
                .map_err(|e| NetError::SendError(format!("Failed to spawn rpc-writer: {e}")))?;

            match ready_rx.recv() {
                Ok(Ok(())) => jh,
                Ok(Err(e)) => {
                    read_queue.close();
                    write_queue.close();
                    let _ = jh.join();
                    for w in worker_threads {
                        let _ = w.join();
                    }
                    return Err(e);
                }
                Err(_) => {
                    read_queue.close();
                    write_queue.close();
                    let _ = jh.join();
                    for w in worker_threads {
                        let _ = w.join();
                    }
                    return Err(NetError::SendError(
                        "rpc-writer exited before reporting readiness".into(),
                    ));
                }
            }
        };

        // Drop the local response_tx copy so only workers hold senders.
        drop(response_tx);

        // Spawn the rpc-io reactor thread.
        let io_thread = {
            let io_shutdown = Arc::clone(&shutdown);
            let io_keep_running = should_keep_running;
            let io_read_queue = Arc::clone(&read_queue);
            let io_write_queue = Arc::clone(&write_queue);
            let io_inflight = Arc::clone(&inflight_count);
            let io_waker = response_waker.clone();
            let io_config = config.clone();

            thread::Builder::new()
                .name(format!("rpc-io:{}", bound_addr.port()))
                .spawn(move || {
                    Self::run_io_loop(
                        io_config,
                        network_state,
                        server_handle,
                        io_waker,
                        response_rx,
                        io_read_queue,
                        io_write_queue,
                        io_inflight,
                        io_shutdown,
                        io_keep_running,
                    );
                })
                .map_err(|e| NetError::SendError(format!("Failed to spawn rpc-io: {e}")))?
        };

        info!(
            "Started multi-threaded HTTP RPC server";
            "rpc_bind" => %bound_addr,
            "rpc_threads" => num_workers,
            "max_inflight_rpc_requests" => max_inflight,
        );

        Ok(RpcServerHandle {
            bound_addr,
            shutdown,
            io_waker: response_waker,
            read_queue,
            write_queue,
            io_thread: Some(io_thread),
            writer_thread: Some(writer_thread),
            worker_threads,
            inflight_count,
        })
    }

    fn run_readonly_worker(
        worker_idx: usize,
        ctx: &mut ReadOnlyRpcContext,
        queue: &JobQueue<RpcJob>,
        response_tx: &mpsc::Sender<RpcJobResponse>,
        response_waker: &mio::SetReadiness,
    ) {
        debug!("rpc-worker-{worker_idx} started");
        let wait_slot = Arc::new(WaitSlot::new());
        while let Some(mut job) = queue.pop(&wait_slot) {
            let start_time = Instant::now();
            monitoring::observe_rpc_queue_wait_seconds(
                RPC_LANE_READ,
                start_time
                    .saturating_duration_since(job.enqueued_at)
                    .as_secs_f64(),
            );
            let active_guard = ActiveWorkerGuard::new(RPC_LANE_READ);
            let request_preamble = job.preamble.clone();
            let raw_result = monitoring::instrument_rpc_call(&job.metrics_id, || {
                ctx.handle_request(
                    job.handler.as_mut(),
                    job.preamble,
                    job.contents,
                    Some(job.peer_addr),
                )
            });
            let result = Self::normalize_handler_result(raw_result, &request_preamble, &job.path);
            let tip_height = Some(ctx.canonical_stacks_tip_height());
            let processing_time_ms = start_time.elapsed().as_millis();

            let resp = RpcJobResponse {
                conn_id: job.conn_id,
                conn_gen: job.conn_gen,
                result,
                keep_alive: job.keep_alive,
                canonical_stacks_tip_height: tip_height,
                verb: job.verb,
                path: job.path,
                request_latency_ms: job.request_latency_ms,
                processing_time_ms,
                p2p_msg_desc: "None".to_string(),
            };

            // Release worker-active and in-flight slots once work is complete before waking rpc-io.
            drop(active_guard);
            drop(job._inflight);

            if response_tx.send(resp).is_ok() {
                let _ = response_waker.set_readiness(mio::Ready::readable());
            }
        }
        debug!("rpc-worker-{worker_idx} exiting");
    }

    fn run_write_worker(
        ctx: &mut WriteRpcContext,
        queue: &JobQueue<RpcJob>,
        response_tx: &mpsc::Sender<RpcJobResponse>,
        response_waker: &mio::SetReadiness,
    ) {
        debug!("rpc-writer started");
        let wait_slot = Arc::new(WaitSlot::new());
        while let Some(mut job) = queue.pop(&wait_slot) {
            let start_time = Instant::now();
            monitoring::observe_rpc_queue_wait_seconds(
                RPC_LANE_WRITE,
                start_time
                    .saturating_duration_since(job.enqueued_at)
                    .as_secs_f64(),
            );
            let active_guard = ActiveWorkerGuard::new(RPC_LANE_WRITE);
            let request_preamble = job.preamble.clone();
            let raw_result = monitoring::instrument_rpc_call(&job.metrics_id, || {
                ctx.handle_request(
                    job.handler.as_mut(),
                    job.preamble,
                    job.contents,
                    Some(job.peer_addr),
                )
            });

            let (result, p2p_msg_desc) = match raw_result {
                Ok((rp, rc, leftover_msg)) => {
                    let desc = leftover_msg
                        .as_ref()
                        .map(|m| m.get_message_description())
                        .unwrap_or_else(|| "None".to_string());
                    (Ok((rp, rc)), desc)
                }
                Err(e) => (
                    Self::normalize_handler_result(Err(e), &request_preamble, &job.path),
                    "None".to_string(),
                ),
            };
            let tip_height = Some(ctx.canonical_stacks_tip_height());
            let processing_time_ms = start_time.elapsed().as_millis();

            let resp = RpcJobResponse {
                conn_id: job.conn_id,
                conn_gen: job.conn_gen,
                result,
                keep_alive: job.keep_alive,
                canonical_stacks_tip_height: tip_height,
                verb: job.verb,
                path: job.path,
                request_latency_ms: job.request_latency_ms,
                processing_time_ms,
                p2p_msg_desc,
            };

            drop(active_guard);
            drop(job._inflight);

            if response_tx.send(resp).is_ok() {
                let _ = response_waker.set_readiness(mio::Ready::readable());
            }
        }
        debug!("rpc-writer exiting");
    }

    fn normalize_handler_result(
        result: Result<(HttpResponsePreamble, HttpResponseContents), NetError>,
        request_preamble: &HttpRequestPreamble,
        path: &str,
    ) -> Result<(HttpResponsePreamble, HttpResponseContents), NetError> {
        match result {
            Ok((rp, rc)) => Ok((rp, rc)),
            Err(NetError::Http(e)) => {
                debug!("RPC handler for {path} failed: {e:?}");
                StacksHttpResponse::new_error(request_preamble, &*e.into_http_error())
                    .try_into_contents()
            }
            Err(e) => {
                warn!(
                    "Irrecoverable error when handling RPC request";
                    "path" => %request_preamble.path_and_query_str,
                    "error" => %e
                );
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_io_loop(
        config: RpcServerConfig,
        mut network_state: NetworkState,
        server_handle: usize,
        response_waker: mio::SetReadiness,
        response_rx: mpsc::Receiver<RpcJobResponse>,
        read_queue: Arc<JobQueue<RpcJob>>,
        write_queue: Arc<JobQueue<RpcJob>>,
        inflight_count: Arc<AtomicUsize>,
        shutdown: Arc<AtomicBool>,
        should_keep_running: Arc<AtomicBool>,
    ) {
        let rpc_routes = RPCRouteTable::new(&config.connection_opts);
        let mut clients: HashMap<usize, RpcClientConn> = HashMap::new();
        let mut next_conn_gen: u64 = 1;

        while !shutdown.load(Ordering::Acquire) && should_keep_running.load(Ordering::Acquire) {
            let mut poll_states = match network_state.poll(config.poll_timeout_ms) {
                Ok(ps) => ps,
                Err(e) => {
                    warn!("rpc-io poll error: {e:?}");
                    continue;
                }
            };

            if shutdown.load(Ordering::Acquire) || !should_keep_running.load(Ordering::Acquire) {
                break;
            }

            // 1. Drain completed worker responses first so sockets flush immediately.
            // Reset readiness BEFORE draining so concurrent worker sends cannot lose a wakeup.
            let _ = response_waker.set_readiness(mio::Ready::empty());
            let mut to_close: Vec<usize> = vec![];
            while let Ok(resp) = response_rx.try_recv() {
                let mut should_close = false;
                if let Some(client) = clients.get_mut(&resp.conn_id) {
                    if client.conn_gen == resp.conn_gen {
                        client.inflight = false;
                        let keep_alive = resp.keep_alive && !client.peer_write_closed;

                        match resp.result {
                            Ok((resp_preamble, resp_contents)) => {
                                info!(
                                    "Handled StacksHTTPRequest";
                                    "verb" => %resp.verb,
                                    "path" => %resp.path,
                                    "processing_time_ms" => resp.processing_time_ms,
                                    "latency_ms" => resp.request_latency_ms,
                                    "conn_id" => resp.conn_id,
                                    "peer_addr" => %client.convo.get_peer_addr(),
                                    "p2p_msg" => %resp.p2p_msg_desc,
                                );
                                if let Err(e) = client.convo.queue_response(
                                    resp_preamble,
                                    resp_contents,
                                    keep_alive,
                                    resp.canonical_stacks_tip_height,
                                ) {
                                    debug!(
                                        "Failed to queue HTTP response on event {}: {e:?}",
                                        resp.conn_id
                                    );
                                    should_close = true;
                                } else if let Err(e) = HttpPeer::saturate_http_socket(
                                    &mut client.socket,
                                    &mut client.convo,
                                ) {
                                    debug!(
                                        "Failed to flush HTTP response on event {}: {e:?}",
                                        resp.conn_id
                                    );
                                    should_close = true;
                                }
                            }
                            Err(e) => {
                                debug!(
                                    "RPC worker returned fatal error on event {}: {e:?}",
                                    resp.conn_id
                                );
                                should_close = true;
                            }
                        }

                        if !should_close && client.convo.has_pending_inbox() {
                            if !Self::dispatch_next_from_inbox(
                                resp.conn_id,
                                client,
                                &read_queue,
                                &write_queue,
                                &inflight_count,
                                config.max_inflight_rpc_requests,
                            ) {
                                should_close = true;
                            }
                        }
                    }
                }
                if should_close {
                    to_close.push(resp.conn_id);
                }
            }
            for event_id in to_close.drain(..) {
                Self::close_client(&mut network_state, &mut clients, event_id);
            }

            // 2. Accept newly connected HTTP clients and process ready sockets.
            if let Some(mut poll_state) = poll_states.remove(&server_handle) {
                Self::accept_new_clients(
                    &config,
                    &rpc_routes,
                    &mut network_state,
                    server_handle,
                    &mut poll_state,
                    &mut clients,
                    &mut next_conn_gen,
                );

                for event_id in poll_state.ready {
                    let Some(client) = clients.get_mut(&event_id) else {
                        continue;
                    };

                    let mut alive = true;
                    if !client.peer_write_closed {
                        if let Err(e) = client.convo.recv(&mut client.socket) {
                            match e {
                                NetError::PermanentlyDrained => {
                                    client.peer_write_closed = true;
                                    if !client.convo.has_pending_inbox()
                                        && !client.inflight
                                        && client.convo.is_idle()
                                    {
                                        alive = false;
                                    }
                                }
                                NetError::InvalidMessage => {
                                    info!(
                                        "Got a bad HTTP message on RPC socket {:?}",
                                        &client.socket
                                    );
                                    match client.convo.reply_error(
                                        StacksHttpResponse::new_empty_error(&HttpBadRequest::new(
                                            "Received an HTTP message that the node could not decode"
                                                .to_string(),
                                        )),
                                    ) {
                                        Ok(_) => {
                                            let _ = HttpPeer::saturate_http_socket(
                                                &mut client.socket,
                                                &mut client.convo,
                                            );
                                        }
                                        Err(_) => {
                                            alive = false;
                                        }
                                    }
                                }
                                _ => {
                                    debug!("RPC socket recv error on event {event_id}: {e:?}");
                                    alive = false;
                                }
                            }
                        }
                    }

                    if alive && !client.inflight {
                        if !Self::dispatch_next_from_inbox(
                            event_id,
                            client,
                            &read_queue,
                            &write_queue,
                            &inflight_count,
                            config.max_inflight_rpc_requests,
                        ) {
                            alive = false;
                        }
                    }

                    if alive {
                        if let Err(e) =
                            HttpPeer::saturate_http_socket(&mut client.socket, &mut client.convo)
                        {
                            debug!("RPC socket send error on event {event_id}: {e:?}");
                            alive = false;
                        }
                    }

                    if !alive {
                        to_close.push(event_id);
                    }
                }
            }

            for event_id in to_close.drain(..) {
                Self::close_client(&mut network_state, &mut clients, event_id);
            }

            // 3. Flush streaming replies, close drained non-keepalive sockets, clear timeouts.
            for (&event_id, client) in clients.iter_mut() {
                if !client.convo.is_idle() {
                    if let Err(e) =
                        HttpPeer::saturate_http_socket(&mut client.socket, &mut client.convo)
                    {
                        debug!("Broken RPC connection on event {event_id}: {e:?}");
                        to_close.push(event_id);
                        continue;
                    }
                } else if let Err(e) = client.convo.try_flush() {
                    debug!("Broken RPC connection on event {event_id}: {e:?}");
                    to_close.push(event_id);
                    continue;
                }
                if !client.inflight && client.convo.has_pending_inbox() {
                    if !Self::dispatch_next_from_inbox(
                        event_id,
                        client,
                        &read_queue,
                        &write_queue,
                        &inflight_count,
                        config.max_inflight_rpc_requests,
                    ) {
                        to_close.push(event_id);
                        continue;
                    }
                }
                if !client.inflight
                    && client.convo.is_drained()
                    && (!client.convo.is_keep_alive() || client.peer_write_closed)
                {
                    to_close.push(event_id);
                    continue;
                }
                client.convo.clear_timeouts();
            }

            for event_id in to_close.drain(..) {
                Self::close_client(&mut network_state, &mut clients, event_id);
            }

            // 4. Disconnect idle/unresponsive connections (never while a worker is actively
            //    executing their request).
            let now = get_epoch_time_secs();
            for (&event_id, client) in clients.iter() {
                if client.inflight {
                    continue;
                }
                let mut last_request_time = client.convo.get_last_request_time();
                if last_request_time == 0 {
                    last_request_time = client.convo.get_connection_time();
                }
                let mut last_response_time = client.convo.get_last_response_time();
                if last_response_time == 0 {
                    last_response_time = client.convo.get_connection_time();
                }
                if last_request_time + config.connection_opts.timeout < now
                    && last_response_time + config.connection_opts.idle_timeout < now
                {
                    debug!("Removing idle RPC connection on event {event_id}");
                    to_close.push(event_id);
                }
            }
            for event_id in to_close.drain(..) {
                Self::close_client(&mut network_state, &mut clients, event_id);
            }
        }

        // Shutdown: close all sockets and wake worker threads to exit cleanly.
        let remaining_ids: Vec<usize> = clients.keys().copied().collect();
        for event_id in remaining_ids {
            Self::close_client(&mut network_state, &mut clients, event_id);
        }
        read_queue.close();
        write_queue.close();
        drop(network_state);
        info!("HTTP RPC I/O thread exited");
    }

    fn accept_new_clients(
        config: &RpcServerConfig,
        rpc_routes: &RPCRouteTable,
        network_state: &mut NetworkState,
        server_handle: usize,
        poll_state: &mut NetworkPollState,
        clients: &mut HashMap<usize, RpcClientConn>,
        next_conn_gen: &mut u64,
    ) {
        let max_clients = config.connection_opts.max_http_clients;
        let send_buf_size = config.connection_opts.socket_send_buffer_size;

        for (hint_event_id, client_sock) in poll_state.new.drain() {
            let client_addr = match client_sock.peer_addr() {
                Ok(addr) => addr,
                Err(e) => {
                    debug!("Failed to get peer addr of inbound RPC socket: {e:?}");
                    continue;
                }
            };

            if (clients.len() as u64) + 1 > max_clients {
                debug!("RPC: too many inbound HTTP clients (max is {max_clients})");
                continue;
            }

            let event_id = match network_state.register(server_handle, hint_event_id, &client_sock)
            {
                Ok(id) => id,
                Err(e) => {
                    warn!("Failed to register inbound RPC socket: {e:?}");
                    continue;
                }
            };

            if clients.contains_key(&event_id) {
                let _ = network_state.deregister(event_id, &client_sock);
                continue;
            }

            let peer_host = PeerHost::from_socketaddr(&client_addr);
            let convo = ConversationHttp::new(
                client_addr,
                None,
                peer_host,
                &config.connection_opts,
                rpc_routes,
                event_id,
                send_buf_size,
            );
            let conn_gen = *next_conn_gen;
            *next_conn_gen = next_conn_gen.wrapping_add(1).max(1);

            clients.insert(
                event_id,
                RpcClientConn {
                    conn_gen,
                    convo,
                    socket: client_sock,
                    inflight: false,
                    peer_write_closed: false,
                },
            );
        }
    }

    /// Pop at most one parsed request from `client`'s inbox and dispatch it to the
    /// read-only worker pool or write lane (or reply immediately for 404/405/parse errors/503).
    /// Returns `false` if the connection experienced an unrecoverable error and should close.
    fn dispatch_next_from_inbox(
        conn_id: usize,
        client: &mut RpcClientConn,
        read_queue: &JobQueue<RpcJob>,
        write_queue: &JobQueue<RpcJob>,
        inflight_count: &Arc<AtomicUsize>,
        max_inflight: usize,
    ) -> bool {
        if client.inflight {
            return true;
        }

        let popped = match client.convo.try_pop_inbound_request() {
            Ok(Some(msg)) => msg,
            Ok(None) => return true,
            Err(e) => {
                debug!("Failed to pop inbound RPC request on event {conn_id}: {e:?}");
                return false;
            }
        };

        match popped {
            InboundHttpMessage::Request {
                handler,
                request,
                metrics_id,
            } => {
                let keep_alive = request.preamble().keep_alive && !client.peer_write_closed;
                let verb = request.verb().to_string();
                let path = request.request_path().to_string();
                let request_latency_ms = request.duration_ms();
                let is_read_only = handler.is_read_only();
                let (preamble, contents) = request.destruct();

                let Some(inflight_guard) = InflightGuard::acquire(inflight_count, max_inflight)
                else {
                    return Self::reply_service_unavailable(conn_id, client, &preamble, keep_alive);
                };

                let job = RpcJob {
                    conn_id,
                    conn_gen: client.conn_gen,
                    handler,
                    preamble,
                    contents,
                    peer_addr: *client.convo.get_peer_addr(),
                    keep_alive,
                    verb,
                    path,
                    metrics_id,
                    request_latency_ms,
                    enqueued_at: Instant::now(),
                    _inflight: inflight_guard,
                };

                let push_res = if is_read_only {
                    read_queue.try_push(job)
                } else {
                    write_queue.try_push(job)
                };

                match push_res {
                    Ok(()) => {
                        client.inflight = true;
                        true
                    }
                    Err(rejected_job) => Self::reply_service_unavailable(
                        conn_id,
                        client,
                        &rejected_job.preamble,
                        rejected_job.keep_alive,
                    ),
                }
            }
            InboundHttpMessage::DirectResponse {
                response_preamble,
                response_contents,
                keep_alive,
                verb,
                path,
                latency_ms,
            } => {
                info!(
                    "Handled StacksHTTPRequest";
                    "verb" => %verb,
                    "path" => %path,
                    "processing_time_ms" => 0,
                    "latency_ms" => latency_ms,
                    "conn_id" => conn_id,
                    "peer_addr" => %client.convo.get_peer_addr(),
                    "p2p_msg" => "None",
                );
                let keep_alive = keep_alive && !client.peer_write_closed;
                if let Err(e) = client.convo.queue_response(
                    response_preamble,
                    response_contents,
                    keep_alive,
                    None,
                ) {
                    debug!("Failed to queue direct HTTP response on event {conn_id}: {e:?}");
                    return false;
                }
                HttpPeer::saturate_http_socket(&mut client.socket, &mut client.convo).is_ok()
            }
            InboundHttpMessage::ParseError { path, response } => {
                info!(
                    "Handled StacksHTTPRequest Error";
                    "path" => %path,
                    "processing_time_ms" => 0,
                    "conn_id" => conn_id,
                    "peer_addr" => %client.convo.get_peer_addr(),
                );
                if let Err(e) = client.convo.reply_error(response) {
                    debug!("Failed to queue parse error response on event {conn_id}: {e:?}");
                    return false;
                }
                HttpPeer::saturate_http_socket(&mut client.socket, &mut client.convo).is_ok()
            }
        }
    }

    fn reply_service_unavailable(
        conn_id: usize,
        client: &mut RpcClientConn,
        request_preamble: &HttpRequestPreamble,
        keep_alive: bool,
    ) -> bool {
        monitoring::increment_rpc_rejected_503_counter();
        warn!(
            "RPC server saturated; rejecting request with HTTP 503";
            "conn_id" => conn_id,
            "path" => %request_preamble.path_and_query_str,
        );
        let resp = StacksHttpResponse::new_error(
            request_preamble,
            &HttpServiceUnavailable::new(
                "RPC server overloaded; too many in-flight requests".to_string(),
            ),
        );
        let Ok((resp_preamble, resp_contents)) = resp.try_into_contents() else {
            return false;
        };
        if let Err(e) = client
            .convo
            .queue_response(resp_preamble, resp_contents, keep_alive, None)
        {
            debug!("Failed to queue HTTP 503 response on event {conn_id}: {e:?}");
            return false;
        }
        HttpPeer::saturate_http_socket(&mut client.socket, &mut client.convo).is_ok()
    }

    fn close_client(
        network_state: &mut NetworkState,
        clients: &mut HashMap<usize, RpcClientConn>,
        event_id: usize,
    ) {
        if let Some(client) = clients.remove(&event_id) {
            let _ = network_state.deregister(event_id, &client.socket);
        }
    }
}
