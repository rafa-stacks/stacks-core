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

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpStream};
use std::sync::atomic::AtomicBool;
use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use stacks_common::codec::StacksMessageCodec;
use stacks_common::util::hash::{to_hex, Sha256Sum};

use crate::burnchains::Txid;
use crate::chainstate::burn::db::sortdb::SortitionDB;
use crate::chainstate::stacks::db::StacksChainState;
use crate::core::mempool::{MemPoolDB, ReadOnlyMemPoolDB};
use crate::cost_estimates::metrics::UnitMetric;
use crate::cost_estimates::UnitEstimator;
use crate::net::api::gethealth::RPCGetHealthResponse;
use crate::net::api::getinfo::RPCPeerInfoData;
use crate::net::api::tests::TestRPC;
use crate::net::atlas::{AtlasConfig, AtlasDB};
use crate::net::connection::ConnectionOptions;
use crate::net::db::PeerDB;
use crate::net::httpcore::{
    HttpPreambleExtensions as _, StacksHttp, StacksHttpRequest, StacksHttpResponse,
};
use crate::net::poll::NetworkState;
use crate::net::stackerdb::StackerDBs;
use crate::net::{
    Error as NetError, ProtocolFamily, ReadOnlyContextFactory, ReadOnlyRpcContext,
    ReadOnlyRpcContextPaths, RpcRelaySender, RpcServer, RpcServerConfig, RpcServerHandle,
    StacksMessageType, UnconfirmedStateSyncHook, WriteContextFactory, WriteRpcContext,
};

fn build_factories_for_test_rpc(
    rpc_test: &TestRPC,
    relay_sender: Option<RpcRelaySender>,
    ro_hook: Option<UnconfirmedStateSyncHook>,
) -> (ReadOnlyContextFactory, WriteContextFactory, String) {
    let peer = &rpc_test.peer_1;
    let snapshot_handle = peer.network.rpc_snapshot_handle();
    let proposal_thread = peer.network.proposal_thread_tracker();

    let sortdb_path = peer.chain.config.burnchain.get_db_path();
    let chainstate_path = peer.chain.chainstate_path.clone();
    let cs = &peer.chain.stacks_node.as_ref().unwrap().chainstate;
    let mainnet = cs.mainnet;
    let chain_id = cs.chain_id;
    let mempool_path = MemPoolDB::db_path(&cs.root_path).unwrap();
    let peerdb_path = format!("{}/peers.sqlite", peer.chain.test_path);
    let atlasdb_path = format!("{}/atlas.sqlite", peer.chain.test_path);
    let stackerdbs_path = format!("{}/stacker_db.sqlite", peer.chain.test_path);
    let pox_constants = peer.chain.config.burnchain.pox_constants.clone();
    let marf_opts = peer.chain.config.burnchain.marf_opts.clone();

    let paths = ReadOnlyRpcContextPaths {
        mainnet,
        chain_id,
        sortdb_path: sortdb_path.clone(),
        chainstate_path: chainstate_path.clone(),
        mempool_path: mempool_path.clone(),
        peerdb_path: peerdb_path.clone(),
        atlasdb_path: atlasdb_path.clone(),
        stackerdbs_path: stackerdbs_path.clone(),
        pox_constants: pox_constants.clone(),
        marf_opts: marf_opts.clone(),
        atlas_config: AtlasConfig::new(false),
    };

    let ro_snapshot = snapshot_handle.clone();
    let read_only_factory: ReadOnlyContextFactory = Arc::new(move || {
        let ctx = ReadOnlyRpcContext::open_readonly(
            &paths,
            None,
            None,
            None,
            None,
            Sha256Sum([0x33; 32]),
            true,
            ro_snapshot.clone(),
        )?;
        Ok(ctx.with_unconfirmed_state_sync(ro_hook.clone()))
    });

    let rw_mempool_path = mempool_path.clone();
    let write_factory: WriteContextFactory = Box::new(move || {
        let sortdb = SortitionDB::open(&sortdb_path, false, pox_constants, marf_opts.clone())
            .map_err(NetError::DBError)?;
        let (chainstate, _) =
            StacksChainState::open(mainnet, chain_id, &chainstate_path, marf_opts)?;
        let mempool = MemPoolDB::open_db(
            &rw_mempool_path,
            Box::new(UnitEstimator),
            Box::new(UnitMetric),
        )
        .map_err(NetError::DBError)?;
        let peerdb = PeerDB::open(&peerdb_path, false).map_err(NetError::DBError)?;
        let atlasdb = AtlasDB::connect(AtlasConfig::new(false), &atlasdb_path, true)
            .map_err(NetError::DBError)?;
        let stackerdbs = StackerDBs::connect(&stackerdbs_path, true)?;

        Ok(WriteRpcContext::new(
            sortdb,
            chainstate,
            mempool,
            peerdb,
            atlasdb,
            stackerdbs,
            proposal_thread,
            snapshot_handle,
            None,
            None,
            None,
            None,
            None,
            None,
            Sha256Sum([0x33; 32]),
            true,
            relay_sender,
        ))
    });

    (read_only_factory, write_factory, mempool_path)
}

fn send_http_request_raw(addr: SocketAddr, req_bytes: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(req_bytes).unwrap();
    stream.shutdown(Shutdown::Write).unwrap();

    let mut resp_bytes = vec![];
    stream.read_to_end(&mut resp_bytes).unwrap();
    resp_bytes
}

fn parse_http_response(
    addr: SocketAddr,
    req: &StacksHttpRequest,
    raw: &[u8],
) -> StacksHttpResponse {
    let mut http = StacksHttp::new(addr, &ConnectionOptions::default());
    http.set_response_handler(req.verb(), req.request_path());
    let (preamble, offset) = http.read_preamble(raw).unwrap();
    let resp_preamble = preamble.expect_response();
    let idx = http
        .find_response_handler(req.verb(), req.request_path())
        .unwrap();
    http.try_parse_response(idx, &resp_preamble, &raw[offset..])
        .unwrap()
}

fn spawn_test_server(
    rpc_test: &TestRPC,
    rpc_bind: SocketAddr,
    rpc_threads: usize,
    max_inflight: usize,
    relay_sender: Option<RpcRelaySender>,
    ro_hook: Option<UnconfirmedStateSyncHook>,
) -> (RpcServerHandle, String) {
    let (ro_factory, rw_factory, mempool_path) =
        build_factories_for_test_rpc(rpc_test, relay_sender, ro_hook);
    let mut config = RpcServerConfig::new(rpc_bind, ConnectionOptions::default());
    config.rpc_threads = rpc_threads;
    config.max_inflight_rpc_requests = max_inflight;
    let should_keep_running = Arc::new(AtomicBool::new(true));
    let handle = RpcServer::spawn(config, should_keep_running, ro_factory, rw_factory).unwrap();
    (handle, mempool_path)
}

#[test]
fn test_rpc_server_concurrent_readonly_execution() {
    let mut rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.stacks_tip.height = 42;
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    // Barrier of 3 proves 3 read-only RPC requests execute genuinely in parallel across
    // distinct worker threads: a single-threaded executor would deadlock here.
    let barrier = Arc::new(Barrier::new(3));
    let barrier_hook = Arc::clone(&barrier);
    let ro_hook: UnconfirmedStateSyncHook = Arc::new(move |_, _| {
        barrier_hook.wait();
    });

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (server, _) = spawn_test_server(&rpc_test, bind_addr, 4, 32, None, Some(ro_hook));
    let server_addr = server.bound_addr();

    let mut client_handles = vec![];
    for _ in 0..3 {
        client_handles.push(thread::spawn(move || {
            let mut req = StacksHttpRequest::new_getinfo(server_addr.into(), None);
            req.preamble_mut().keep_alive = false;
            let raw_req = req.try_serialize().unwrap();
            let raw_resp = send_http_request_raw(server_addr, &raw_req);
            let parsed = parse_http_response(server_addr, &req, &raw_resp);
            assert_eq!(parsed.preamble().status_code, 200);
            assert_eq!(
                parsed.preamble().get_canonical_stacks_tip_height(),
                Some(42)
            );
            let info: RPCPeerInfoData = parsed.decode_peer_info().unwrap();
            assert_eq!(info.stacks_tip_height, 42);
            assert!(info.is_fully_synced);
        }));
    }

    for jh in client_handles {
        jh.join().unwrap();
    }

    server.shutdown_and_join();
}

#[test]
fn test_rpc_server_write_lane_and_p2p_relay_wakeup() {
    let rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    let mut network_state = NetworkState::new(16).unwrap();
    let (waker_event_id, waker) = network_state.register_waker().unwrap();
    let (relay_tx, relay_rx) = mpsc::sync_channel(8);
    let relay_sender = RpcRelaySender::new(relay_tx, Some(waker));

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (server, mempool_path) =
        spawn_test_server(&rpc_test, bind_addr, 2, 32, Some(relay_sender), None);
    let server_addr = server.bound_addr();

    let tx = rpc_test.sendable_txs[0].clone();
    let expected_txid = tx.txid();
    let mut req = StacksHttpRequest::new_post_transaction(server_addr.into(), tx);
    req.preamble_mut().keep_alive = false;
    let raw_req = req.try_serialize().unwrap();

    let raw_resp = send_http_request_raw(server_addr, &raw_req);
    let parsed = parse_http_response(server_addr, &req, &raw_resp);
    assert_eq!(parsed.preamble().status_code, 200);
    let returned_txid: Txid = parsed.decode_txid().unwrap();
    assert_eq!(returned_txid, expected_txid);

    // Relay channel received the tx and woke the mio::Poll waker.
    let relayed = relay_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("expected relayed transaction");
    match relayed {
        StacksMessageType::Transaction(relayed_tx) => {
            assert_eq!(relayed_tx.txid(), expected_txid);
        }
        other => panic!("expected Transaction relay message, got {other:?}"),
    }
    let poll_states = network_state.poll(100).unwrap();
    assert!(poll_states.contains_key(&waker_event_id));

    // Transaction persisted in mempool.sqlite.
    let ro_mempool = ReadOnlyMemPoolDB::open_db(&mempool_path).unwrap();
    assert!(MemPoolDB::get_tx(ro_mempool.conn(), &expected_txid)
        .unwrap()
        .is_some());

    server.shutdown_and_join();
}

#[test]
fn test_rpc_server_backpressure_503_when_saturated() {
    let rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    let (entered_tx, entered_rx) = mpsc::sync_channel::<()>(2);
    let (release_tx, release_rx) = mpsc::sync_channel::<()>(2);
    let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
    let gate_enabled = Arc::new(AtomicBool::new(true));

    let gate_flag = Arc::clone(&gate_enabled);
    let ro_hook: UnconfirmedStateSyncHook = Arc::new(move |_, _| {
        if gate_flag.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv();
        }
    });

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    // Single worker and max_inflight = 1 so the 2nd concurrent request hits 503 backpressure.
    let (server, _) = spawn_test_server(&rpc_test, bind_addr, 1, 1, None, Some(ro_hook));
    let server_addr = server.bound_addr();

    let client_1 = thread::spawn(move || {
        let mut req = StacksHttpRequest::new_getinfo(server_addr.into(), None);
        req.preamble_mut().keep_alive = false;
        let raw_resp = send_http_request_raw(server_addr, &req.try_serialize().unwrap());
        let parsed = parse_http_response(server_addr, &req, &raw_resp);
        assert_eq!(parsed.preamble().status_code, 200);
    });

    // Wait until client 1 is actively executing on worker-0.
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("worker did not start request 1");
    assert_eq!(server.inflight_requests(), 1);

    // Client 2 arrives while saturated -> immediate HTTP 503 without blocking.
    let mut req_2 = StacksHttpRequest::new_getinfo(server_addr.into(), None);
    req_2.preamble_mut().keep_alive = false;
    let raw_resp_2 = send_http_request_raw(server_addr, &req_2.try_serialize().unwrap());

    // Release client 1 before asserting so worker-0 never blocks shutdown even on failure.
    release_tx.send(()).unwrap();
    client_1.join().unwrap();

    let parsed_2 = parse_http_response(server_addr, &req_2, &raw_resp_2);
    assert_eq!(parsed_2.preamble().status_code, 503);

    let deadline = Instant::now() + Duration::from_secs(5);
    while server.inflight_requests() != 0 {
        assert!(Instant::now() < deadline, "inflight slot was not released");
        thread::sleep(Duration::from_millis(5));
    }

    let mut req_3 = StacksHttpRequest::new_getinfo(server_addr.into(), None);
    req_3.preamble_mut().keep_alive = false;
    let raw_resp_3 = send_http_request_raw(server_addr, &req_3.try_serialize().unwrap());
    let parsed_3 = parse_http_response(server_addr, &req_3, &raw_resp_3);
    assert_eq!(parsed_3.preamble().status_code, 200);

    server.shutdown_and_join();
}

#[test]
fn test_rpc_server_keep_alive_pipelining_and_client_disconnect() {
    let mut rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.stacks_tip.height = 77;
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    let (entered_tx, entered_rx) = mpsc::sync_channel::<()>(2);
    let (release_tx, release_rx) = mpsc::sync_channel::<()>(2);
    let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
    let pause_next = Arc::new(AtomicBool::new(false));

    let pause_flag = Arc::clone(&pause_next);
    let ro_hook: UnconfirmedStateSyncHook = Arc::new(move |_, _| {
        if pause_flag.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv();
        }
    });

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (server, _) = spawn_test_server(&rpc_test, bind_addr, 2, 16, None, Some(ro_hook));
    let server_addr = server.bound_addr();

    // 1. Send two pipelined requests on a single keep-alive TCP connection:
    //    GET /v2/info (keep-alive) followed by GET /v2/health (Connection: close).
    let mut req_1 = StacksHttpRequest::new_getinfo(server_addr.into(), None);
    req_1.preamble_mut().keep_alive = true;
    let mut req_2 = StacksHttpRequest::new_gethealth(server_addr.into());
    req_2.preamble_mut().keep_alive = false;

    let mut combined = req_1.try_serialize().unwrap();
    combined.extend_from_slice(&req_2.try_serialize().unwrap());

    let mut stream = TcpStream::connect(server_addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(&combined).unwrap();

    // Server must return both responses in strict FIFO order and close after req_2.
    let mut all_resp_bytes = vec![];
    stream.read_to_end(&mut all_resp_bytes).unwrap();

    let mut http = StacksHttp::new(server_addr, &ConnectionOptions::default());
    http.set_response_handler(req_1.verb(), req_1.request_path());
    let (p1, off1) = http.read_preamble(&all_resp_bytes).unwrap();
    let rp1 = p1.expect_response();
    assert_eq!(rp1.status_code, 200);
    let len1 = rp1.content_length.unwrap() as usize;
    let idx1 = http
        .find_response_handler(req_1.verb(), req_1.request_path())
        .unwrap();
    let resp1 = http
        .try_parse_response(idx1, &rp1, &all_resp_bytes[off1..off1 + len1])
        .unwrap();
    let info: RPCPeerInfoData = resp1.decode_peer_info().unwrap();
    assert_eq!(info.stacks_tip_height, 77);

    let rest = &all_resp_bytes[off1 + len1..];
    http.set_response_handler(req_2.verb(), req_2.request_path());
    let (p2, off2) = http.read_preamble(rest).unwrap();
    let rp2 = p2.expect_response();
    assert_eq!(rp2.status_code, 200);
    let idx2 = http
        .find_response_handler(req_2.verb(), req_2.request_path())
        .unwrap();
    let resp2 = http.try_parse_response(idx2, &rp2, &rest[off2..]).unwrap();
    let health: RPCGetHealthResponse = resp2.decode_gethealth().unwrap();
    assert_eq!(health.node_stacks_tip_height, 77);

    // 2. Client disconnects mid-request while worker is executing.
    pause_next.store(true, std::sync::atomic::Ordering::Release);
    {
        let mut doomed_stream = TcpStream::connect(server_addr).unwrap();
        let mut req = StacksHttpRequest::new_getinfo(server_addr.into(), None);
        req.preamble_mut().keep_alive = false;
        doomed_stream
            .write_all(&req.try_serialize().unwrap())
            .unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("worker did not start doomed request");
        // Drop socket immediately while worker is blocked.
    }
    release_tx.send(()).unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while server.inflight_requests() != 0 {
        assert!(
            Instant::now() < deadline,
            "inflight slot leaked after disconnect"
        );
        thread::sleep(Duration::from_millis(5));
    }

    // Subsequent request on a new connection succeeds cleanly.
    let mut req_after = StacksHttpRequest::new_getinfo(server_addr.into(), None);
    req_after.preamble_mut().keep_alive = false;
    let raw_after = send_http_request_raw(server_addr, &req_after.try_serialize().unwrap());
    let parsed_after = parse_http_response(server_addr, &req_after, &raw_after);
    assert_eq!(parsed_after.preamble().status_code, 200);

    server.shutdown_and_join();
}

#[test]
fn test_rpc_server_shutdown_releases_port_for_rebind() {
    let rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (server_1, _) = spawn_test_server(&rpc_test, bind_addr, 2, 16, None, None);
    let bound = server_1.bound_addr();

    let mut req = StacksHttpRequest::new_getinfo(bound.into(), None);
    req.preamble_mut().keep_alive = false;
    let raw = send_http_request_raw(bound, &req.try_serialize().unwrap());
    assert_eq!(
        parse_http_response(bound, &req, &raw)
            .preamble()
            .status_code,
        200
    );

    // Shut down server_1 -> listening socket on `bound` is closed before returning.
    server_1.shutdown_and_join();

    // Immediately rebind server_2 on the exact same port (simulating Neon -> Nakamoto handoff).
    let (server_2, _) = spawn_test_server(&rpc_test, bound, 2, 16, None, None);
    assert_eq!(server_2.bound_addr(), bound);

    let raw_2 = send_http_request_raw(bound, &req.try_serialize().unwrap());
    assert_eq!(
        parse_http_response(bound, &req, &raw_2)
            .preamble()
            .status_code,
        200
    );

    server_2.shutdown_and_join();
}

#[test]
fn test_rpc_server_readonly_workers_see_concurrent_wal_writes_and_checkpoints() {
    let rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (server, mempool_path) = spawn_test_server(&rpc_test, bind_addr, 4, 32, None, None);
    let server_addr = server.bound_addr();

    let tx = rpc_test.sendable_txs[0].clone();
    let txid = tx.txid();
    let expected_tx_hex = to_hex(&tx.serialize_to_vec());

    // 1. Warm up the long-lived read-only worker pool: tx does not exist yet -> 404.
    let mut pre_handles = vec![];
    for _ in 0..8 {
        let txid_copy = txid.clone();
        pre_handles.push(thread::spawn(move || {
            let mut req =
                StacksHttpRequest::new_gettransaction_unconfirmed(server_addr.into(), txid_copy);
            req.preamble_mut().keep_alive = false;
            let raw = send_http_request_raw(server_addr, &req.try_serialize().unwrap());
            let parsed = parse_http_response(server_addr, &req, &raw);
            assert_eq!(parsed.preamble().status_code, 404);
        }));
    }
    for jh in pre_handles {
        jh.join().unwrap();
    }

    // 2. Write the transaction via POST /v2/transactions (rpc-writer WAL commit).
    let mut post_req = StacksHttpRequest::new_post_transaction(server_addr.into(), tx);
    post_req.preamble_mut().keep_alive = false;
    let post_raw = send_http_request_raw(server_addr, &post_req.try_serialize().unwrap());
    let post_parsed = parse_http_response(server_addr, &post_req, &post_raw);
    assert_eq!(post_parsed.preamble().status_code, 200);
    assert_eq!(post_parsed.decode_txid().unwrap(), txid);

    // 3. Existing long-lived read-only workers immediately observe the WAL commit without
    //    reopening their connections or hitting SQLITE_BUSY.
    let mut post_handles = vec![];
    for _ in 0..8 {
        let txid_copy = txid.clone();
        let expected_hex = expected_tx_hex.clone();
        post_handles.push(thread::spawn(move || {
            let mut req =
                StacksHttpRequest::new_gettransaction_unconfirmed(server_addr.into(), txid_copy);
            req.preamble_mut().keep_alive = false;
            let raw = send_http_request_raw(server_addr, &req.try_serialize().unwrap());
            let parsed = parse_http_response(server_addr, &req, &raw);
            assert_eq!(parsed.preamble().status_code, 200);
            let unconfirmed = parsed.decode_gettransaction_unconfirmed().unwrap();
            assert_eq!(unconfirmed.tx, expected_hex);
        }));
    }
    for jh in post_handles {
        jh.join().unwrap();
    }

    // 4. Run a WAL checkpoint on a separate read-write connection while workers stay alive
    //    and confirm read-only workers continue serving 200 OK cleanly.
    let rw_mempool =
        MemPoolDB::open_db(&mempool_path, Box::new(UnitEstimator), Box::new(UnitMetric)).unwrap();
    rw_mempool
        .conn()
        .execute_batch("PRAGMA wal_checkpoint(PASSIVE);")
        .unwrap();
    drop(rw_mempool);

    let mut after_ckpt_handles = vec![];
    for _ in 0..8 {
        let txid_copy = txid.clone();
        let expected_hex = expected_tx_hex.clone();
        after_ckpt_handles.push(thread::spawn(move || {
            let mut req =
                StacksHttpRequest::new_gettransaction_unconfirmed(server_addr.into(), txid_copy);
            req.preamble_mut().keep_alive = false;
            let raw = send_http_request_raw(server_addr, &req.try_serialize().unwrap());
            let parsed = parse_http_response(server_addr, &req, &raw);
            assert_eq!(parsed.preamble().status_code, 200);
            let unconfirmed = parsed.decode_gettransaction_unconfirmed().unwrap();
            assert_eq!(unconfirmed.tx, expected_hex);
        }));
    }
    for jh in after_ckpt_handles {
        jh.join().unwrap();
    }

    server.shutdown_and_join();
}

#[cfg(feature = "monitoring_prom")]
#[test]
fn test_rpc_server_prometheus_metrics() {
    use std::collections::HashSet;

    fn gather_counter(name: &str) -> f64 {
        ::prometheus::gather()
            .into_iter()
            .find(|mf| mf.name() == name)
            .and_then(|mf| mf.get_metric().first().map(|m| m.get_counter().get_value()))
            .unwrap_or(0.0)
    }

    fn gather_gauge(name: &str, label: Option<(&str, &str)>) -> f64 {
        ::prometheus::gather()
            .into_iter()
            .find(|mf| mf.name() == name)
            .and_then(|mf| {
                mf.get_metric()
                    .iter()
                    .find(|m| match label {
                        Some((k, v)) => m
                            .get_label()
                            .iter()
                            .any(|lp| lp.name() == k && lp.value() == v),
                        None => true,
                    })
                    .map(|m| m.get_gauge().get_value())
            })
            .unwrap_or(0.0)
    }

    fn gather_histogram_count(name: &str, label: (&str, &str)) -> u64 {
        ::prometheus::gather()
            .into_iter()
            .find(|mf| mf.name() == name)
            .and_then(|mf| {
                mf.get_metric()
                    .iter()
                    .find(|m| {
                        m.get_label()
                            .iter()
                            .any(|lp| lp.name() == label.0 && lp.value() == label.1)
                    })
                    .map(|m| m.get_histogram().get_sample_count())
            })
            .unwrap_or(0)
    }

    let rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    let before_503 = gather_counter("stacks_node_rpc_rejected_503_total");
    let before_read_wait =
        gather_histogram_count("stacks_node_rpc_queue_wait_seconds", ("lane", "read"));
    let before_write_wait =
        gather_histogram_count("stacks_node_rpc_queue_wait_seconds", ("lane", "write"));

    let (entered_tx, entered_rx) = mpsc::sync_channel::<()>(2);
    let (release_tx, release_rx) = mpsc::sync_channel::<()>(2);
    let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
    let gate_enabled = Arc::new(AtomicBool::new(true));

    let gate_flag = Arc::clone(&gate_enabled);
    let ro_hook: UnconfirmedStateSyncHook = Arc::new(move |_, _| {
        if gate_flag.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv();
        }
    });

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (server, _) = spawn_test_server(&rpc_test, bind_addr, 1, 1, None, Some(ro_hook));
    let server_addr = server.bound_addr();

    // 1. Trigger an active read worker + a 503 backpressure rejection.
    let client_1 = thread::spawn(move || {
        let mut req = StacksHttpRequest::new_getinfo(server_addr.into(), None);
        req.preamble_mut().keep_alive = false;
        let raw = send_http_request_raw(server_addr, &req.try_serialize().unwrap());
        let parsed = parse_http_response(server_addr, &req, &raw);
        assert_eq!(parsed.preamble().status_code, 200);
    });

    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("worker did not start request 1");
    let active_while_running =
        gather_gauge("stacks_node_rpc_active_workers", Some(("lane", "read")));
    let inflight_while_running = gather_gauge("stacks_node_rpc_inflight_requests", None);

    let mut req_503 = StacksHttpRequest::new_getinfo(server_addr.into(), None);
    req_503.preamble_mut().keep_alive = false;
    let raw_503 = send_http_request_raw(server_addr, &req_503.try_serialize().unwrap());

    release_tx.send(()).unwrap();
    client_1.join().unwrap();

    assert!(
        active_while_running >= 1.0,
        "expected >= 1 active read worker, got {active_while_running}"
    );
    assert!(
        inflight_while_running >= 1.0,
        "expected >= 1 inflight RPC request, got {inflight_while_running}"
    );
    assert_eq!(
        parse_http_response(server_addr, &req_503, &raw_503)
            .preamble()
            .status_code,
        503
    );

    // 2. Wait for inflight slot to clear, then exercise the write lane.
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.inflight_requests() != 0 {
        assert!(Instant::now() < deadline, "inflight slot was not released");
        thread::sleep(Duration::from_millis(5));
    }

    let tx = rpc_test.sendable_txs[0].clone();
    let mut post_req = StacksHttpRequest::new_post_transaction(server_addr.into(), tx);
    post_req.preamble_mut().keep_alive = false;
    let post_raw = send_http_request_raw(server_addr, &post_req.try_serialize().unwrap());
    assert_eq!(
        parse_http_response(server_addr, &post_req, &post_raw)
            .preamble()
            .status_code,
        200
    );

    server.shutdown_and_join();

    // 3. Verify scraped counters, histograms, and exported Prometheus metric families.
    assert!(gather_counter("stacks_node_rpc_rejected_503_total") >= before_503 + 1.0);
    assert!(
        gather_histogram_count("stacks_node_rpc_queue_wait_seconds", ("lane", "read"))
            >= before_read_wait + 1
    );
    assert!(
        gather_histogram_count("stacks_node_rpc_queue_wait_seconds", ("lane", "write"))
            >= before_write_wait + 1
    );

    let families: HashSet<String> = ::prometheus::gather()
        .into_iter()
        .map(|mf| mf.name().to_string())
        .collect();
    for expected in [
        "stacks_node_rpc_queue_depth",
        "stacks_node_rpc_active_workers",
        "stacks_node_rpc_queue_wait_seconds",
        "stacks_node_rpc_inflight_requests",
        "stacks_node_rpc_rejected_503_total",
    ] {
        assert!(
            families.contains(expected),
            "expected Prometheus metric family `{expected}` to be registered"
        );
    }
}

#[test]
fn test_rpc_startup_error_hint_for_fd_exhaustion() {
    use rusqlite::ffi::Error as FfiError;
    use rusqlite::{Error as SqliteError, ErrorCode as SqliteErrorCode};
    use stacks_marf::Error as MARFError;

    use crate::net::rpc_startup_error_hint;
    use crate::util_lib::db::Error as DBError;

    let cantopen_marf = NetError::DBError(DBError::IndexError(MARFError::SQLError(
        SqliteError::SqliteFailure(
            FfiError {
                code: SqliteErrorCode::CannotOpen,
                extended_code: 14,
            },
            Some("unable to open database file".to_string()),
        ),
    )));
    let hint = rpc_startup_error_hint(&cantopen_marf, 8)
        .expect("SQLITE_CANTOPEN via MARF should produce an FD-limit hint");
    assert!(hint.contains("ulimit -n"), "unexpected hint: {hint}");
    assert!(hint.contains("rpc_threads=8"), "unexpected hint: {hint}");
    assert!(
        hint.contains("STACKS_RPC_THREADS"),
        "unexpected hint: {hint}"
    );

    let cantopen_direct = NetError::DBError(DBError::SqliteError(SqliteError::SqliteFailure(
        FfiError {
            code: SqliteErrorCode::CannotOpen,
            extended_code: 14,
        },
        None,
    )));
    assert!(rpc_startup_error_hint(&cantopen_direct, 4).is_some());

    let chainstate_err = NetError::ChainstateError(
        "SqliteFailure(Error { code: CannotOpen, extended_code: 14 })".to_string(),
    );
    assert!(rpc_startup_error_hint(&chainstate_err, 4).is_some());

    // Unrelated errors must not produce a misleading FD-limit hint.
    assert!(rpc_startup_error_hint(&NetError::BindError, 8).is_none());
    let busy_err = NetError::DBError(DBError::SqliteError(SqliteError::SqliteFailure(
        FfiError {
            code: SqliteErrorCode::DatabaseBusy,
            extended_code: 5,
        },
        None,
    )));
    assert!(rpc_startup_error_hint(&busy_err, 8).is_none());
}

#[test]
fn test_rpc_server_lifo_worker_affinity_and_burst_scaling() {
    use std::collections::HashSet;
    use std::sync::Mutex;

    let rpc_test = TestRPC::setup(function_name!());
    rpc_test.peer_1.network.publish_rpc_snapshot(false);

    let seen_threads = Arc::new(Mutex::new(Vec::<thread::ThreadId>::new()));
    let burst_barrier: Arc<Mutex<Option<Arc<Barrier>>>> = Arc::new(Mutex::new(None));

    let seen_hook = Arc::clone(&seen_threads);
    let barrier_hook = Arc::clone(&burst_barrier);
    let ro_hook: UnconfirmedStateSyncHook = Arc::new(move |_, _| {
        seen_hook.lock().unwrap().push(thread::current().id());
        let maybe_barrier = barrier_hook.lock().unwrap().clone();
        if let Some(b) = maybe_barrier {
            b.wait();
        }
    });

    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (server, _) = spawn_test_server(&rpc_test, bind_addr, 4, 32, None, Some(ro_hook));
    let server_addr = server.bound_addr();

    // Give all 4 workers a moment to enter the idle LIFO stack before sequential probes.
    thread::sleep(Duration::from_millis(20));

    // 1. Sequential requests with brief pauses must repeatedly wake the most-recently-used
    //    worker thread (LIFO affinity) instead of rotating across all 4 workers.
    for _ in 0..10 {
        let mut req = StacksHttpRequest::new_getinfo(server_addr.into(), None);
        req.preamble_mut().keep_alive = false;
        let raw = send_http_request_raw(server_addr, &req.try_serialize().unwrap());
        assert_eq!(
            parse_http_response(server_addr, &req, &raw)
                .preamble()
                .status_code,
            200
        );
        // Allow the worker to return to the top of the idle stack before sending the next request.
        thread::sleep(Duration::from_millis(5));
    }

    let seq_threads: Vec<thread::ThreadId> = seen_threads.lock().unwrap().drain(..).collect();
    assert_eq!(seq_threads.len(), 10);
    let hot_thread = seq_threads[0];
    let hot_hits = seq_threads.iter().filter(|&&id| id == hot_thread).count();
    assert!(
        hot_hits >= 8,
        "expected LIFO affinity to reuse the hottest worker for sequential requests, got {hot_hits}/10 hits across {} distinct threads",
        seq_threads.iter().collect::<HashSet<_>>().len()
    );

    // 2. A concurrent burst of 3 requests must still immediately fan out across 3 distinct workers.
    *burst_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(3)));
    let mut handles = vec![];
    for _ in 0..3 {
        handles.push(thread::spawn(move || {
            let mut req = StacksHttpRequest::new_getinfo(server_addr.into(), None);
            req.preamble_mut().keep_alive = false;
            let raw = send_http_request_raw(server_addr, &req.try_serialize().unwrap());
            assert_eq!(
                parse_http_response(server_addr, &req, &raw)
                    .preamble()
                    .status_code,
                200
            );
        }));
    }
    for jh in handles {
        jh.join().unwrap();
    }

    let burst_distinct: HashSet<thread::ThreadId> =
        seen_threads.lock().unwrap().drain(..).collect();
    assert_eq!(
        burst_distinct.len(),
        3,
        "expected concurrent burst to fan out across 3 distinct worker threads"
    );

    server.shutdown_and_join();
}
