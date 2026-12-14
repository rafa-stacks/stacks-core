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

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::mpsc::sync_channel;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::OpenFlags;
use stacks_common::types::chainstate::StacksAddress;
use stacks_common::types::Address;
use stacks_common::util::hash::Sha256Sum;

use crate::burnchains::Txid;
use crate::chainstate::burn::db::sortdb::SortitionDB;
use crate::chainstate::stacks::db::StacksChainState;
use crate::core::mempool::{MemPoolDB, ReadOnlyMemPoolDB};
use crate::cost_estimates::metrics::UnitMetric;
use crate::cost_estimates::UnitEstimator;
use crate::net::api::getaccount::AccountEntryResponse;
use crate::net::api::gethealth::RPCGetHealthResponse;
use crate::net::api::getinfo::RPCPeerInfoData;
use crate::net::api::getneighbors::RPCNeighborsInfo;
use crate::net::api::gettenureinfo::RPCGetTenureInfo;
use crate::net::api::tests::TestRPC;
use crate::net::atlas::{AtlasConfig, AtlasDB};
use crate::net::connection::ConnectionOptions;
use crate::net::db::PeerDB;
use crate::net::http::HttpResponseContents;
use crate::net::httpcore::{RPCRequestHandler, StacksHttp, StacksHttpRequest};
use crate::net::poll::NetworkState;
use crate::net::stackerdb::StackerDBs;
use crate::net::{
    ProposalThreadTracker, ProtocolFamily, ReadOnlyRpcContext, ReadOnlyRpcContextPaths,
    RpcRelaySender, StacksMessageType, WriteRpcContext,
};
use crate::util_lib::db::sqlite_open;

fn assert_send<T: Send>() {}

/// Parse a serialized `StacksHttpRequest` through `StacksHttp` and extract its cloned,
/// populated `Box<dyn RPCRequestHandler>` along with the decoded preamble and contents.
fn parse_and_take_handler(
    http: &mut StacksHttp,
    request: &StacksHttpRequest,
) -> (
    Box<dyn RPCRequestHandler>,
    crate::net::http::HttpRequestPreamble,
    crate::net::http::HttpRequestContents,
) {
    let bytes = request.try_serialize().unwrap();
    let (parsed_preamble, offset) = http.read_preamble(&bytes).unwrap();
    let parsed_request = http
        .try_parse_request(&parsed_preamble.expect_request(), &bytes[offset..])
        .unwrap();
    let handler = http
        .try_take_request_handler(&parsed_request)
        .unwrap_or_else(|_| panic!("expected handler for {}", request.request_path()));
    let (preamble, contents) = parsed_request.destruct();
    (handler, preamble, contents)
}

fn decode_json_response<T: serde::de::DeserializeOwned>(contents: HttpResponseContents) -> T {
    match contents {
        HttpResponseContents::RAM(bytes) => {
            serde_json::from_slice(&bytes).expect("failed to deserialize JSON response")
        }
        HttpResponseContents::Stream(_) => panic!("expected RAM JSON response, got stream"),
    }
}

#[test]
fn test_rpc_handler_classification_and_send_bounds() {
    // Compile-time assertion that boxed RPC handlers can be sent to worker threads.
    assert_send::<Box<dyn RPCRequestHandler>>();

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 33333);
    let mut opts = ConnectionOptions::default();
    opts.auth_token = Some("test-auth".to_string());
    let mut http = StacksHttp::new(addr, &opts);

    let mut write_routes = BTreeSet::new();
    let mut read_only_count = 0usize;
    for (verb, handler) in http.iter_route_handlers() {
        if handler.is_read_only() {
            read_only_count += 1;
        } else {
            write_routes.insert((verb, handler.metrics_identifier().to_string()));
        }
    }

    let expected_write_routes: BTreeSet<(&str, String)> = [
        ("POST", "/v2/transactions".to_string()),
        ("POST", "/v2/blocks/upload/:block".to_string()),
        ("POST", "/v3/blocks/upload/".to_string()),
        ("POST", "/v2/microblocks".to_string()),
        (
            "POST",
            "/v2/stackerdb/:principal/:contract_name/chunks".to_string(),
        ),
        ("POST", "/v3/block_proposal".to_string()),
    ]
    .into_iter()
    .collect();

    assert_eq!(
        write_routes, expected_write_routes,
        "unexpected set of write-lane RPC handlers"
    );
    assert!(
        read_only_count >= 40,
        "expected >= 40 read-only handlers, got {read_only_count}"
    );

    // Verify `try_take_request_handler` clones parsed state and returns 404/405 for misses.
    let info_req = StacksHttpRequest::new_getinfo(addr.into(), None);
    let (handler, _, _) = parse_and_take_handler(&mut http, &info_req);
    assert!(handler.is_read_only());

    let missing_req = StacksHttpRequest::new_for_peer(
        addr.into(),
        "GET".into(),
        "/v2/does_not_exist".into(),
        crate::net::http::HttpRequestContents::new(),
    )
    .unwrap();
    let err_resp = http
        .try_take_request_handler(&missing_req)
        .err()
        .expect("unknown path must return Err")
        .expect("unknown path should produce HTTP 404 response");
    assert_eq!(err_resp.0.status_code, 404);

    let bad_method_req = StacksHttpRequest::new_for_peer(
        addr.into(),
        "DELETE".into(),
        "/v2/info".into(),
        crate::net::http::HttpRequestContents::new(),
    )
    .unwrap();
    let err_resp = http
        .try_take_request_handler(&bad_method_req)
        .err()
        .expect("wrong method must return Err")
        .expect("wrong method should produce HTTP 405 response");
    assert_eq!(err_resp.0.status_code, 405);
}

#[test]
fn test_proposal_thread_tracker_lifecycle() {
    let tracker_a = ProposalThreadTracker::new();
    let tracker_b = tracker_a.clone();

    assert!(!tracker_a.is_running());
    assert!(!tracker_b.is_running());

    let (tx, rx) = sync_channel::<()>(1);
    let handle = thread::spawn(move || {
        let _ = rx.recv();
    });
    tracker_a.set(handle);

    // Cloned handle sees the active thread.
    assert!(tracker_b.is_running());
    assert!(tracker_a.is_running());

    // Release the thread and wait for it to finish.
    tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while tracker_b.is_running() {
        assert!(
            Instant::now() < deadline,
            "proposal thread did not finish in time"
        );
        thread::sleep(Duration::from_millis(5));
    }
    assert!(!tracker_a.is_running());
}

#[test]
fn test_readonly_rpc_context_executes_under_active_sqlite_write_locks() {
    let mut rpc_test = TestRPC::setup(function_name!());
    let peer = &mut rpc_test.peer_1;

    // Publish a populated snapshot from PeerNetwork with non-zero neighbor height and ibd=false.
    let neighbor_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 20443);
    peer.network.highest_stacks_neighbor = Some((neighbor_addr, 999));
    let snapshot_handle = peer.network.rpc_snapshot_handle();
    let published = peer.network.publish_rpc_snapshot(false);
    assert_eq!(
        published.highest_stacks_neighbor,
        Some((neighbor_addr, 999))
    );
    assert!(!published.ibd);

    // Collect on-disk paths for all 6 logical DBs (8 SQLite files total).
    let sortdb_path = peer.chain.config.burnchain.get_db_path();
    let chainstate_path = peer.chain.chainstate_path.clone();
    let cs = &peer.chain.stacks_node.as_ref().unwrap().chainstate;
    let mainnet = cs.mainnet;
    let chain_id = cs.chain_id;
    let chainstate_root = PathBuf::from(&cs.root_path);
    let mempool_path = MemPoolDB::db_path(&cs.root_path).unwrap();
    let peerdb_path = format!("{}/peers.sqlite", peer.chain.test_path);
    let atlasdb_path = format!("{}/atlas.sqlite", peer.chain.test_path);
    let stackerdbs_path = format!("{}/stacker_db.sqlite", peer.chain.test_path);

    let paths = ReadOnlyRpcContextPaths {
        mainnet,
        chain_id,
        sortdb_path: sortdb_path.clone(),
        chainstate_path,
        mempool_path: mempool_path.clone(),
        peerdb_path: peerdb_path.clone(),
        atlasdb_path: atlasdb_path.clone(),
        stackerdbs_path: stackerdbs_path.clone(),
        pox_constants: peer.chain.config.burnchain.pox_constants.clone(),
        marf_opts: peer.chain.config.burnchain.marf_opts.clone(),
        atlas_config: AtlasConfig::new(false),
    };

    // Acquire explicit BEGIN IMMEDIATE write locks on EVERY underlying SQLite file simultaneously.
    let sqlite_files = [
        PathBuf::from(&sortdb_path).join("marf.sqlite"),
        StacksChainState::header_index_root_path(chainstate_root.clone()),
        StacksChainState::vm_state_index_marf_path(chainstate_root.clone()),
        PathBuf::from(
            StacksChainState::static_get_nakamoto_staging_blocks_path(chainstate_root).unwrap(),
        ),
        PathBuf::from(&mempool_path),
        PathBuf::from(&peerdb_path),
        PathBuf::from(&atlasdb_path),
        PathBuf::from(&stackerdbs_path),
    ];
    let mut lock_holders = Vec::with_capacity(sqlite_files.len());
    for db_file in &sqlite_files {
        assert!(
            db_file.exists(),
            "expected SQLite DB file to exist: {}",
            db_file.display()
        );
        let conn = sqlite_open(db_file, OpenFlags::SQLITE_OPEN_READ_WRITE, false).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        lock_holders.push(conn);
    }

    // While all 8 SQLite write locks are actively held, open ReadOnlyRpcContext and
    // execute read-only RPC handlers with zero PeerNetwork access.
    let mut ro_ctx = ReadOnlyRpcContext::open_readonly(
        &paths,
        None,
        None,
        None,
        None,
        Sha256Sum([0x11; 32]),
        true,
        snapshot_handle.clone(),
    )
    .expect("ReadOnlyRpcContext::open_readonly must not acquire any SQLite write lock");

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 20443);
    let mut http = StacksHttp::new(addr, &ConnectionOptions::default());

    // 1. GET /v2/info
    let req = StacksHttpRequest::new_getinfo(addr.into(), None);
    let (mut handler, preamble, contents) = parse_and_take_handler(&mut http, &req);
    let (resp_preamble, resp_contents) = ro_ctx
        .handle_request(handler.as_mut(), preamble, contents, Some(addr))
        .unwrap();
    assert_eq!(resp_preamble.status_code, 200);
    let info: RPCPeerInfoData = decode_json_response(resp_contents);
    assert!(info.is_fully_synced);
    assert_eq!(info.genesis_chainstate_hash, Sha256Sum([0x11; 32]));

    // 2. GET /v2/health
    let req = StacksHttpRequest::new_gethealth(addr.into());
    let (mut handler, preamble, contents) = parse_and_take_handler(&mut http, &req);
    let (resp_preamble, resp_contents) = ro_ctx
        .handle_request(handler.as_mut(), preamble, contents, Some(addr))
        .unwrap();
    assert_eq!(resp_preamble.status_code, 200);
    let health: RPCGetHealthResponse = decode_json_response(resp_contents);
    assert_eq!(health.max_stacks_height_of_neighbors, 999);
    assert_eq!(
        health.max_stacks_neighbor_address,
        Some(neighbor_addr.to_string())
    );

    // 3. GET /v2/neighbors (queries PeerDB read-only + active_peers snapshot)
    let req = StacksHttpRequest::new_getneighbors(addr.into());
    let (mut handler, preamble, contents) = parse_and_take_handler(&mut http, &req);
    let (resp_preamble, resp_contents) = ro_ctx
        .handle_request(handler.as_mut(), preamble, contents, Some(addr))
        .unwrap();
    assert_eq!(resp_preamble.status_code, 200);
    let _neighbors: RPCNeighborsInfo = decode_json_response(resp_contents);

    // 4. GET /v2/accounts/:principal (reads Clarity MARF + SortitionDB under write locks!)
    let principal: clarity::vm::types::PrincipalData =
        StacksAddress::from_string("ST2DS4MSWSGJ3W9FBC6BVT0Y92S345HY8N3T6AV7R")
            .unwrap()
            .into();
    let req = StacksHttpRequest::new_getaccount(
        addr.into(),
        principal,
        crate::net::TipRequest::UseLatestAnchoredTip,
        true,
    );
    let (mut handler, preamble, contents) = parse_and_take_handler(&mut http, &req);
    let (resp_preamble, resp_contents) = ro_ctx
        .handle_request(handler.as_mut(), preamble, contents, Some(addr))
        .unwrap();
    assert_eq!(resp_preamble.status_code, 200);
    let account: AccountEntryResponse = decode_json_response(resp_contents);
    assert!(account.balance.starts_with("0x"));

    // 5. GET /v2/transactions/unconfirmed/:txid (reads ReadOnlyMemPoolDB under write lock!)
    let req = StacksHttpRequest::new_gettransaction_unconfirmed(addr.into(), Txid([0xaa; 32]));
    let (mut handler, preamble, contents) = parse_and_take_handler(&mut http, &req);
    let (resp_preamble, _resp_contents) = ro_ctx
        .handle_request(handler.as_mut(), preamble, contents, Some(addr))
        .unwrap();
    assert_eq!(resp_preamble.status_code, 404);

    // 6. GET /v3/tenures/info (pure snapshot read)
    let req = StacksHttpRequest::new_get_nakamoto_tenure_info(addr.into());
    let (mut handler, preamble, contents) = parse_and_take_handler(&mut http, &req);
    let (resp_preamble, resp_contents) = ro_ctx
        .handle_request(handler.as_mut(), preamble, contents, Some(addr))
        .unwrap();
    assert_eq!(resp_preamble.status_code, 200);
    let tenure_info: RPCGetTenureInfo = decode_json_response(resp_contents);
    assert_eq!(tenure_info.tip_height, published.stacks_tip.height);

    // 7. Dispatching a write handler to ReadOnlyRpcContext must be rejected.
    let tx = rpc_test.sendable_txs[0].clone();
    let post_tx_req = StacksHttpRequest::new_post_transaction(addr.into(), tx);
    let (mut write_handler, preamble, contents) = parse_and_take_handler(&mut http, &post_tx_req);
    assert!(!write_handler.is_read_only());
    assert!(
        ro_ctx
            .handle_request(write_handler.as_mut(), preamble, contents, Some(addr))
            .is_err(),
        "ReadOnlyRpcContext must reject write handlers"
    );

    // Verify snapshot handle immutability: existing Arc retains old values after a new store.
    let old_arc = snapshot_handle.load();
    let mut updated = (*old_arc).clone();
    updated.ibd = true;
    updated.stacks_tip.height = old_arc.stacks_tip.height + 10;
    snapshot_handle.store(updated);
    assert!(!old_arc.ibd);
    let new_arc = snapshot_handle.load();
    assert!(new_arc.ibd);
    assert_eq!(new_arc.stacks_tip.height, old_arc.stacks_tip.height + 10);

    // Keep all 8 write locks alive until every read-only assertion completes.
    drop(lock_holders);
}

#[test]
fn test_write_rpc_context_executes_without_peer_network_and_wakes_relay() {
    let rpc_test = TestRPC::setup(function_name!());
    let peer = &rpc_test.peer_1;

    let snapshot_handle = peer.network.rpc_snapshot_handle();
    peer.network.publish_rpc_snapshot(false);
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

    let sortdb = SortitionDB::open(
        &sortdb_path,
        false,
        peer.chain.config.burnchain.pox_constants.clone(),
        peer.chain.config.burnchain.marf_opts.clone(),
    )
    .unwrap();
    let (chainstate, _) = StacksChainState::open(
        mainnet,
        chain_id,
        &chainstate_path,
        peer.chain.config.burnchain.marf_opts.clone(),
    )
    .unwrap();
    let mempool =
        MemPoolDB::open_db(&mempool_path, Box::new(UnitEstimator), Box::new(UnitMetric)).unwrap();
    let peerdb = PeerDB::open(&peerdb_path, false).unwrap();
    let atlasdb = AtlasDB::connect(AtlasConfig::new(false), &atlasdb_path, true).unwrap();
    let stackerdbs = StackerDBs::connect(&stackerdbs_path, true).unwrap();

    // Register a real mio waker on NetworkState + bounded relay channel.
    let mut network_state = NetworkState::new(16).unwrap();
    let (waker_event_id, waker) = network_state.register_waker().unwrap();
    let (relay_tx, relay_rx) = sync_channel(8);
    let relay_sender = RpcRelaySender::new(relay_tx, Some(waker));

    let mut write_ctx = WriteRpcContext::new(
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
        Sha256Sum([0x22; 32]),
        false,
        Some(relay_sender),
    );

    let tx = rpc_test.sendable_txs[0].clone();
    let expected_txid = tx.txid();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 20443);
    let mut http = StacksHttp::new(addr, &ConnectionOptions::default());

    let post_tx_req = StacksHttpRequest::new_post_transaction(addr.into(), tx.clone());
    let (mut handler, preamble, contents) = parse_and_take_handler(&mut http, &post_tx_req);
    assert!(!handler.is_read_only());

    let (resp_preamble, resp_contents, leftover_relay) = write_ctx
        .handle_request(handler.as_mut(), preamble, contents, Some(addr))
        .unwrap();
    assert_eq!(resp_preamble.status_code, 200);
    assert!(
        leftover_relay.is_none(),
        "relay message should have been sent via RpcRelaySender"
    );
    let returned_txid: Txid = decode_json_response(resp_contents);
    assert_eq!(returned_txid, expected_txid);

    // Verify relay channel received the Transaction and the mio::Poll waker fired.
    let relayed = relay_rx
        .try_recv()
        .expect("expected relayed StacksMessageType::Transaction");
    match relayed {
        StacksMessageType::Transaction(relayed_tx) => {
            assert_eq!(relayed_tx.txid(), expected_txid);
        }
        other => panic!("expected Transaction relay message, got {other:?}"),
    }

    let poll_states = network_state.poll(100).unwrap();
    assert!(
        poll_states.contains_key(&waker_event_id),
        "RpcRelaySender must wake the registered mio::Poll waker"
    );

    // Verify the submitted tx is visible from an independent ReadOnlyMemPoolDB handle.
    let ro_mempool = ReadOnlyMemPoolDB::open_db(&mempool_path).unwrap();
    let stored = MemPoolDB::get_tx(ro_mempool.conn(), &expected_txid)
        .unwrap()
        .expect("transaction must be persisted in mempool.sqlite");
    assert_eq!(stored.tx.txid(), expected_txid);
}

#[test]
fn test_publish_rpc_snapshot_if_changed() {
    use std::sync::Arc;

    let mut rpc_test = TestRPC::setup(function_name!());
    let peer = &mut rpc_test.peer_1;

    let s1 = peer.network.publish_rpc_snapshot(false);
    // Calling again with no state changes must return the exact same Arc without rebuilding.
    let s2 = peer.network.publish_rpc_snapshot_if_changed(false);
    assert!(
        Arc::ptr_eq(&s1, &s2),
        "unchanged state should reuse the existing RpcNetworkSnapshot Arc"
    );

    // Flipping IBD must publish a fresh snapshot while still sharing immutable Burnchain /
    // ConnectionOptions Arcs.
    let s3 = peer.network.publish_rpc_snapshot_if_changed(true);
    assert!(!Arc::ptr_eq(&s1, &s3));
    assert!(s3.ibd);
    assert!(Arc::ptr_eq(&s1.burnchain, &s3.burnchain));
    assert!(Arc::ptr_eq(&s1.connection_opts, &s3.connection_opts));

    // Advancing stacks_tip height must publish a fresh snapshot.
    peer.network.stacks_tip.height += 1;
    let s4 = peer.network.publish_rpc_snapshot_if_changed(true);
    assert!(!Arc::ptr_eq(&s3, &s4));
    assert_eq!(s4.stacks_tip.height, s3.stacks_tip.height + 1);

    // Another unchanged call reuses s4.
    let s5 = peer.network.publish_rpc_snapshot_if_changed(true);
    assert!(Arc::ptr_eq(&s4, &s5));
}
