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

use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use stacks::burnchains::PoxConstants;
use stacks::chainstate::burn::db::sortdb::SortitionDB;
use stacks::chainstate::coordinator::comm::CoordinatorChannels;
use stacks::cost_estimates::metrics::UnitMetric;
use stacks::cost_estimates::UnitEstimator;
use stacks::net::atlas::{AtlasConfig, AtlasDB};
use stacks::net::connection::ConnectionOptions;
use stacks::net::db::PeerDB;
use stacks::net::stackerdb::StackerDBs;
use stacks::net::{
    rpc_startup_error_hint, Error as NetError, ProposalThreadTracker, ReadOnlyContextFactory,
    ReadOnlyRpcContext, ReadOnlyRpcContextPaths, RpcNetworkSnapshotHandle, RpcRelaySender,
    RpcServer, RpcServerConfig, RpcServerHandle, UnconfirmedStateSyncHook, WriteContextFactory,
    WriteRpcContext,
};
use stacks_common::util::hash::Sha256Sum;

use crate::neon_node::open_chainstate_with_faults;
use crate::{Config, EventDispatcher};

/// Spawn the multi-threaded HTTP [`RpcServer`] for either a Nakamoto or Neon node.
///
/// Binds `config.node.rpc_bind` synchronously and initializes all per-worker read-only
/// DB handles plus the dedicated write-lane DB handles before returning, so callers
/// (and integration tests) can immediately send HTTP requests once this returns.
#[allow(clippy::too_many_arguments)]
pub fn spawn_node_rpc_server(
    config: &Config,
    pox_constants: PoxConstants,
    atlas_config: AtlasConfig,
    connection_opts: ConnectionOptions,
    mempool_path: String,
    snapshot_handle: RpcNetworkSnapshotHandle,
    proposal_thread: ProposalThreadTracker,
    relay_sender: RpcRelaySender,
    event_dispatcher: EventDispatcher,
    coord_comms: Option<CoordinatorChannels>,
    should_keep_running: Arc<AtomicBool>,
    unconfirmed_state_sync: Option<UnconfirmedStateSyncHook>,
) -> RpcServerHandle {
    let rpc_bind: SocketAddr = config
        .node
        .rpc_bind
        .parse()
        .unwrap_or_else(|_| panic!("Failed to parse socket: {}", config.node.rpc_bind));

    // Ensure configured cost/fee estimator SQLite files exist and have their schema
    // initialized once before read-only RPC workers open them via `*_readonly`.
    let _ = config.make_cost_estimator();
    let _ = config.make_fee_estimator();

    let genesis_chainstate_hash =
        Sha256Sum::from_hex(stx_genesis::GENESIS_CHAINSTATE_HASH).unwrap();
    let exit_at_block_height = config.burnchain.process_exit_at_block_height;
    let txindex = config.node.txindex;
    let fault_injection_hide_blocks = config.node.fault_injection_hide_blocks;

    let ro_paths = ReadOnlyRpcContextPaths {
        mainnet: config.is_mainnet(),
        chain_id: config.burnchain.chain_id,
        sortdb_path: config.get_burn_db_file_path(),
        chainstate_path: config.get_chainstate_path_str(),
        mempool_path,
        peerdb_path: config.get_peer_db_file_path(),
        atlasdb_path: config.get_atlas_db_file_path(),
        stackerdbs_path: config.get_stacker_db_file_path(),
        pox_constants: pox_constants.clone(),
        marf_opts: Some(config.node.get_marf_opts()),
        atlas_config: atlas_config.clone(),
    };

    let ro_config = config.clone();
    let ro_snapshot = snapshot_handle.clone();
    let ro_hash = genesis_chainstate_hash.clone();
    let ro_unconfirmed_sync = unconfirmed_state_sync.clone();
    let read_only_factory: ReadOnlyContextFactory = Arc::new(move || {
        let cost_estimator = ro_config
            .make_cost_estimator_readonly()
            .unwrap_or_else(|| Box::new(UnitEstimator));
        let fee_estimator = ro_config.make_fee_estimator_readonly();
        let cost_metric = ro_config
            .make_cost_metric()
            .unwrap_or_else(|| Box::new(UnitMetric));

        let mut ctx = ReadOnlyRpcContext::open_readonly(
            &ro_paths,
            Some(cost_estimator),
            fee_estimator,
            Some(cost_metric),
            exit_at_block_height,
            ro_hash.clone(),
            txindex,
            ro_snapshot.clone(),
        )?;
        ctx.chainstate_mut().fault_injection.hide_blocks = fault_injection_hide_blocks;
        Ok(ctx.with_unconfirmed_state_sync(ro_unconfirmed_sync.clone()))
    });

    let rw_config = config.clone();
    let rw_snapshot = snapshot_handle;
    let rw_hash = genesis_chainstate_hash;
    let write_factory: WriteContextFactory = Box::new(move || {
        let sortdb = SortitionDB::open(
            &rw_config.get_burn_db_file_path(),
            false,
            pox_constants,
            Some(rw_config.node.get_marf_opts()),
        )
        .map_err(NetError::DBError)?;

        let chainstate = open_chainstate_with_faults(&rw_config)?;
        let mempool = rw_config.connect_mempool_db().map_err(NetError::DBError)?;
        let peerdb =
            PeerDB::open(&rw_config.get_peer_db_file_path(), false).map_err(NetError::DBError)?;
        let atlasdb = AtlasDB::connect(atlas_config, &rw_config.get_atlas_db_file_path(), true)
            .map_err(NetError::DBError)?;
        let stackerdbs = StackerDBs::connect(&rw_config.get_stacker_db_file_path(), true)?;

        let cost_estimator = rw_config
            .make_cost_estimator_readonly()
            .unwrap_or_else(|| Box::new(UnitEstimator));
        let fee_estimator = rw_config.make_fee_estimator_readonly();
        let cost_metric = rw_config
            .make_cost_metric()
            .unwrap_or_else(|| Box::new(UnitMetric));

        Ok(WriteRpcContext::new(
            sortdb,
            chainstate,
            mempool,
            peerdb,
            atlasdb,
            stackerdbs,
            proposal_thread,
            rw_snapshot,
            Some(Box::new(event_dispatcher)),
            Some(cost_estimator),
            fee_estimator,
            Some(cost_metric),
            coord_comms,
            exit_at_block_height,
            rw_hash,
            txindex,
            Some(relay_sender),
        )
        .with_unconfirmed_state_sync(unconfirmed_state_sync))
    });

    let mut server_config = RpcServerConfig::new(rpc_bind, connection_opts);
    server_config.rpc_threads = config.node.rpc_threads;
    server_config.max_inflight_rpc_requests = config.node.max_inflight_rpc_requests;
    let rpc_threads = server_config.rpc_threads;
    RpcServer::spawn(
        server_config,
        should_keep_running,
        read_only_factory,
        write_factory,
    )
    .unwrap_or_else(|e| {
        if let Some(hint) = rpc_startup_error_hint(&e, rpc_threads) {
            panic!("FATAL: failed to start HTTP RPC server on {rpc_bind}: {e:?}\n{hint}");
        }
        panic!("FATAL: failed to start HTTP RPC server on {rpc_bind}: {e:?}");
    })
}
