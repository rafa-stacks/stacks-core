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

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{mpsc, Arc, Mutex, RwLock};
use std::thread::JoinHandle;

use clarity::vm::types::QualifiedContractIdentifier;
use stacks_common::types::chainstate::{BlockHeaderHash, ConsensusHash, StacksBlockId};
use stacks_common::util::get_epoch_time_secs;
use stacks_common::util::hash::{Hash160, Sha256Sum};
use stacks_marf::MARFOpenOpts;

use crate::burnchains::{Burnchain, BurnchainView, PoxConstants, Txid};
use crate::chainstate::burn::db::sortdb::SortitionDB;
use crate::chainstate::burn::BlockSnapshot;
use crate::chainstate::coordinator::comm::CoordinatorChannels;
use crate::chainstate::nakamoto::NakamotoChainState;
use crate::chainstate::stacks::db::StacksChainState;
use crate::core::mempool::{
    MemPoolDB, MemPoolEventDispatcher, MemPoolReadOnlyRef, ReadOnlyMemPoolDB,
};
use crate::core::StacksEpoch;
use crate::cost_estimates::metrics::CostMetric;
use crate::cost_estimates::{CostEstimator, FeeEstimator};
use crate::net::atlas::{AtlasConfig, AtlasDB};
use crate::net::connection::ConnectionOptions;
use crate::net::db::{LocalPeer, PeerDB};
use crate::net::http::error::{HttpNotFound, HttpServerError};
use crate::net::http::{
    HttpRequestContents, HttpRequestPreamble, HttpResponseContents, HttpResponsePreamble,
};
use crate::net::httpcore::{
    HttpRequestContentsExtensions as _, RPCRequestHandler, StacksHttpResponse, TipRequest,
};
use crate::net::p2p::{CurrentRewardSet, StacksTipInfo};
use crate::net::stackerdb::{StackerDBConfig, StackerDBs};
use crate::net::{
    Error as NetError, NeighborKey, RPCHandlerArgs, StacksMessageType, StacksNodeState,
};
use crate::util_lib::db::DBConn;

/// Snapshot of an active P2P neighbor connection, used by read-only `/v2/neighbors`.
#[derive(Clone, Debug, PartialEq)]
pub struct ActivePeerSnapshot {
    pub neighbor_key: NeighborKey,
    pub public_key_hash: Hash160,
    pub authenticated: bool,
    pub stackerdb_contract_ids: Vec<QualifiedContractIdentifier>,
    /// Epoch timestamp (seconds) when the conversation was instantiated.
    pub instantiated: u64,
    pub outbound: bool,
}

impl ActivePeerSnapshot {
    /// Age of this peer conversation in seconds.
    pub fn age(&self) -> u64 {
        get_epoch_time_secs().saturating_sub(self.instantiated)
    }
}

/// Immutable, `Send + Sync` snapshot of P2P network and chain-tip metadata published by
/// `PeerNetwork` for concurrent consumption by RPC worker threads without borrowing
/// `PeerNetwork`.
#[derive(Clone, Debug)]
pub struct RpcNetworkSnapshot {
    /// Current Stacks tip (highest processed block)
    pub stacks_tip: StacksTipInfo,
    /// Parent tenure Stacks tip
    pub parent_stacks_tip: StacksTipInfo,
    /// Block ID of the first block in the current tenure
    pub tenure_start_block_id: StacksBlockId,
    /// Latest burnchain sortition snapshot
    pub burnchain_tip: BlockSnapshot,
    /// Current burnchain view
    pub chain_view: BurnchainView,
    /// Consensus hash of the stable burnchain view height
    pub chain_view_stable_consensus_hash: ConsensusHash,
    /// Last PoX anchor block hash
    pub last_anchor_block_hash: BlockHeaderHash,
    /// Last PoX anchor block txid
    pub last_anchor_block_txid: Txid,
    /// Local peer identity and advertised StackerDBs
    pub local_peer: LocalPeer,
    /// Bound neighbor key (network_id, addr, port)
    pub bound_neighbor_key: NeighborKey,
    /// P2P protocol version
    pub peer_version: u32,
    /// Burnchain configuration
    pub burnchain: Arc<Burnchain>,
    /// Connection options
    pub connection_opts: Arc<ConnectionOptions>,
    /// Current Stacks epoch at `chain_view.burn_block_height`
    pub current_epoch: Option<StacksEpoch>,
    /// Cached reward sets of the past three reward cycles
    pub current_reward_sets: BTreeMap<u64, CurrentRewardSet>,
    /// Configured StackerDBs (used by `POST /v2/stackerdb/...`)
    pub stacker_db_configs: HashMap<QualifiedContractIdentifier, StackerDBConfig>,
    /// Highest Stacks height reported by any neighbor
    pub highest_stacks_neighbor: Option<(SocketAddr, u64)>,
    /// Active P2P neighbor conversations (for `/v2/neighbors`)
    pub active_peers: Vec<ActivePeerSnapshot>,
    /// Whether the node is in Initial Block Download (IBD) phase
    pub ibd: bool,
}

impl RpcNetworkSnapshot {
    pub fn get_local_peer(&self) -> &LocalPeer {
        &self.local_peer
    }

    pub fn bound_neighbor_key(&self) -> &NeighborKey {
        &self.bound_neighbor_key
    }

    pub fn get_connection_opts(&self) -> &ConnectionOptions {
        &self.connection_opts
    }

    pub fn get_chain_view(&self) -> &BurnchainView {
        &self.chain_view
    }

    pub fn get_burnchain(&self) -> &Burnchain {
        &self.burnchain
    }

    pub fn get_current_epoch(&self) -> StacksEpoch {
        self.current_epoch.clone().unwrap_or_else(|| {
            panic!(
                "BUG: block {} is not in a known epoch",
                self.chain_view.burn_block_height
            )
        })
    }
}

/// Shared handle for publishing and reading `RpcNetworkSnapshot` across threads.
#[derive(Clone, Debug)]
pub struct RpcNetworkSnapshotHandle {
    inner: Arc<RwLock<Arc<RpcNetworkSnapshot>>>,
}

impl RpcNetworkSnapshotHandle {
    pub fn new(snapshot: RpcNetworkSnapshot) -> Self {
        Self {
            inner: Arc::new(RwLock::new(Arc::new(snapshot))),
        }
    }

    /// Obtain a cheap `Arc` clone of the latest snapshot.
    pub fn load(&self) -> Arc<RpcNetworkSnapshot> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Publish a new snapshot and return the stored `Arc`.
    pub fn store(&self, snapshot: RpcNetworkSnapshot) -> Arc<RpcNetworkSnapshot> {
        let arc = Arc::new(snapshot);
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Arc::clone(&arc);
        arc
    }
}

/// Shared tracker for the asynchronous `/v2/block_proposal` validation thread.
///
/// Decoupled from `PeerNetwork` so that the write-RPC lane and `PeerNetwork` observe
/// the same in-flight proposal thread state.
#[derive(Clone, Debug, Default)]
pub struct ProposalThreadTracker {
    inner: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl ProposalThreadTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&self, thread: JoinHandle<()>) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(thread);
    }

    pub fn is_running(&self) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(handle) = guard.take() else {
            return false;
        };
        if handle.is_finished() {
            false
        } else {
            *guard = Some(handle);
            true
        }
    }
}

/// Read-only subset of `RPCHandlerArgs`.
///
/// Omits `event_observer` and `coord_comms` so read-only RPC handlers cannot emit
/// mempool events or signal the coordinator at compile time.
#[derive(Default, Clone)]
pub struct ReadOnlyRPCHandlerArgs<'a> {
    /// What height at which this node will terminate (testnet only)
    pub exit_at_block_height: Option<u64>,
    /// What's the hash of the genesis chainstate?
    pub genesis_chainstate_hash: Sha256Sum,
    /// tx runtime cost estimator
    pub cost_estimator: Option<&'a dyn CostEstimator>,
    /// tx fee estimator
    pub fee_estimator: Option<&'a dyn FeeEstimator>,
    /// tx runtime cost metric
    pub cost_metric: Option<&'a dyn CostMetric>,
}

impl<'a> ReadOnlyRPCHandlerArgs<'a> {
    pub fn get_estimators_ref(
        &self,
    ) -> Option<(&dyn CostEstimator, &dyn FeeEstimator, &dyn CostMetric)> {
        match (self.cost_estimator, self.fee_estimator, self.cost_metric) {
            (Some(a), Some(b), Some(c)) => Some((a, b, c)),
            _ => None,
        }
    }
}

impl<'a> From<&'a RPCHandlerArgs<'a>> for ReadOnlyRPCHandlerArgs<'a> {
    fn from(args: &'a RPCHandlerArgs<'a>) -> Self {
        Self {
            exit_at_block_height: args.exit_at_block_height,
            genesis_chainstate_hash: args.genesis_chainstate_hash.clone(),
            cost_estimator: args.cost_estimator,
            fee_estimator: args.fee_estimator,
            cost_metric: args.cost_metric,
        }
    }
}

/// Helper to load the requested Stacks chain tip from read-only storage.
pub(crate) fn load_stacks_chain_tip_inner(
    sortdb: &SortitionDB,
    chainstate: &mut StacksChainState,
    preamble: &HttpRequestPreamble,
    contents: &HttpRequestContents,
) -> Result<StacksBlockId, StacksHttpResponse> {
    let tip_req = contents.tip_request();
    match tip_req {
        TipRequest::UseLatestUnconfirmedTip => {
            let unconfirmed_chain_tip_opt = match &mut chainstate.unconfirmed_state {
                Some(unconfirmed_state) => {
                    match unconfirmed_state.get_unconfirmed_state_if_exists() {
                        Ok(res) => res,
                        Err(msg) => {
                            return Err(StacksHttpResponse::new_error(
                                preamble,
                                &HttpNotFound::new(format!("No unconfirmed tip: {}", &msg)),
                            ));
                        }
                    }
                }
                None => None,
            };

            if let Some(unconfirmed_chain_tip) = unconfirmed_chain_tip_opt {
                Ok(unconfirmed_chain_tip)
            } else {
                match NakamotoChainState::get_canonical_block_header(chainstate.db(), sortdb) {
                    Ok(Some(tip)) => Ok(StacksBlockId::new(
                        &tip.consensus_hash,
                        &tip.anchored_header.block_hash(),
                    )),
                    Ok(None) => Err(StacksHttpResponse::new_error(
                        preamble,
                        &HttpNotFound::new("No such confirmed tip".to_string()),
                    )),
                    Err(e) => Err(StacksHttpResponse::new_error(
                        preamble,
                        &HttpServerError::new(format!("Failed to load chain tip: {:?}", &e)),
                    )),
                }
            }
        }
        TipRequest::SpecificTip(tip) => Ok(tip.clone()),
        TipRequest::UseLatestAnchoredTip => {
            match NakamotoChainState::get_canonical_block_header(chainstate.db(), sortdb) {
                Ok(Some(tip)) => Ok(StacksBlockId::new(
                    &tip.consensus_hash,
                    &tip.anchored_header.block_hash(),
                )),
                Ok(None) => Err(StacksHttpResponse::new_error(
                    preamble,
                    &HttpNotFound::new("No stacks chain tip exists at this point in time.".into()),
                )),
                Err(e) => Err(StacksHttpResponse::new_error(
                    preamble,
                    &HttpServerError::new(format!("Failed to load chain tip: {:?}", &e)),
                )),
            }
        }
    }
}

/// Read-only view of node state passed to read-only RPC handlers.
///
/// Compile-time prevents read-only handlers from accessing `&mut PeerNetwork`,
/// `&mut MemPoolDB`, `&mut AtlasDB`, `&mut StackerDBs`, `EventDispatcher`,
/// `CoordinatorChannels`, `ProposalThreadTracker`, or relay messages.
pub struct ReadOnlyNodeState<'a> {
    snapshot: &'a RpcNetworkSnapshot,
    sortdb: &'a SortitionDB,
    chainstate: &'a mut StacksChainState,
    mempool: MemPoolReadOnlyRef<'a>,
    peerdb_conn: &'a DBConn,
    atlasdb: &'a AtlasDB,
    stackerdbs: &'a StackerDBs,
    rpc_args: ReadOnlyRPCHandlerArgs<'a>,
    http_peer_addr: Option<SocketAddr>,
    txindex: bool,
}

impl<'a> ReadOnlyNodeState<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        snapshot: &'a RpcNetworkSnapshot,
        sortdb: &'a SortitionDB,
        chainstate: &'a mut StacksChainState,
        mempool: MemPoolReadOnlyRef<'a>,
        peerdb_conn: &'a DBConn,
        atlasdb: &'a AtlasDB,
        stackerdbs: &'a StackerDBs,
        rpc_args: ReadOnlyRPCHandlerArgs<'a>,
        http_peer_addr: Option<SocketAddr>,
        txindex: bool,
    ) -> Self {
        Self {
            snapshot,
            sortdb,
            chainstate,
            mempool,
            peerdb_conn,
            atlasdb,
            stackerdbs,
            rpc_args,
            http_peer_addr,
            txindex,
        }
    }

    /// Run `func` with read-only node state components.
    pub fn with_node_state<F, R>(&mut self, func: F) -> R
    where
        F: FnOnce(
            &RpcNetworkSnapshot,
            &SortitionDB,
            &mut StacksChainState,
            MemPoolReadOnlyRef<'_>,
            &ReadOnlyRPCHandlerArgs<'_>,
        ) -> R,
    {
        func(
            self.snapshot,
            self.sortdb,
            self.chainstate,
            self.mempool,
            &self.rpc_args,
        )
    }

    pub fn network(&self) -> &RpcNetworkSnapshot {
        self.snapshot
    }

    pub fn sortdb(&self) -> &SortitionDB {
        self.sortdb
    }

    pub fn chainstate(&mut self) -> &mut StacksChainState {
        self.chainstate
    }

    pub fn mempool(&self) -> MemPoolReadOnlyRef<'_> {
        self.mempool
    }

    pub fn peerdb_conn(&self) -> &DBConn {
        self.peerdb_conn
    }

    pub fn atlasdb(&self) -> &AtlasDB {
        self.atlasdb
    }

    pub fn stackerdbs(&self) -> &StackerDBs {
        self.stackerdbs
    }

    pub fn rpc_args(&self) -> &ReadOnlyRPCHandlerArgs<'a> {
        &self.rpc_args
    }

    pub fn ibd(&self) -> bool {
        self.snapshot.ibd
    }

    pub fn txindex(&self) -> bool {
        self.txindex
    }

    pub fn http_peer_addr(&self) -> Option<SocketAddr> {
        self.http_peer_addr
    }

    pub fn canonical_stacks_tip_height(&self) -> u64 {
        self.snapshot.stacks_tip.height
    }

    pub fn load_stacks_chain_tip(
        &mut self,
        preamble: &HttpRequestPreamble,
        contents: &HttpRequestContents,
    ) -> Result<StacksBlockId, StacksHttpResponse> {
        load_stacks_chain_tip_inner(self.sortdb, self.chainstate, preamble, contents)
    }
}

/// Relay sender used by `WriteRpcContext` to forward accepted P2P messages
/// (transactions, blocks, microblocks, StackerDB chunks) to `PeerNetwork` and
/// wake its `mio::Poll` loop immediately.
#[derive(Clone)]
pub struct RpcRelaySender {
    tx: mpsc::SyncSender<StacksMessageType>,
    waker: Option<mio::SetReadiness>,
}

impl RpcRelaySender {
    pub fn new(tx: mpsc::SyncSender<StacksMessageType>, waker: Option<mio::SetReadiness>) -> Self {
        Self { tx, waker }
    }

    /// Enqueue a P2P message for relay and wake `PeerNetwork` if a waker is registered.
    pub fn send(
        &self,
        msg: StacksMessageType,
    ) -> Result<(), mpsc::TrySendError<StacksMessageType>> {
        self.tx.try_send(msg)?;
        if let Some(ref waker) = self.waker {
            if let Err(e) = waker.set_readiness(mio::Ready::readable()) {
                warn!("Failed to wake PeerNetwork for HTTP relay message: {e:?}");
            }
        }
        Ok(())
    }
}

/// Database paths and open options used to initialize a per-worker `ReadOnlyRpcContext`.
#[derive(Clone, Debug)]
pub struct ReadOnlyRpcContextPaths {
    pub mainnet: bool,
    pub chain_id: u32,
    pub sortdb_path: String,
    pub chainstate_path: String,
    pub mempool_path: String,
    pub peerdb_path: String,
    pub atlasdb_path: String,
    pub stackerdbs_path: String,
    pub pox_constants: PoxConstants,
    pub marf_opts: Option<MARFOpenOpts>,
    pub atlas_config: AtlasConfig,
}

/// Optional hook invoked on a worker's `StacksChainState` before handling an RPC request.
///
/// Used by the Epoch 2.x (Neon) node to synchronize read-only `unconfirmed_state` and
/// `unconfirmed_txs` from `NeonGlobals`. Unused (`None`) in Nakamoto.
pub type UnconfirmedStateSyncHook = Arc<dyn Fn(&mut StacksChainState, &SortitionDB) + Send + Sync>;

/// Per-worker-thread owned read-only RPC execution context.
///
/// Every database handle inside this struct is opened strictly read-only
/// (`SQLITE_OPEN_READ_ONLY`), allowing multiple worker threads to evaluate RPC
/// requests concurrently with zero SQLite write-lock contention.
pub struct ReadOnlyRpcContext {
    sortdb: SortitionDB,
    chainstate: StacksChainState,
    mempool: ReadOnlyMemPoolDB,
    peerdb: PeerDB,
    atlasdb: AtlasDB,
    stackerdbs: StackerDBs,
    cost_estimator: Option<Box<dyn CostEstimator>>,
    fee_estimator: Option<Box<dyn FeeEstimator>>,
    cost_metric: Option<Box<dyn CostMetric>>,
    exit_at_block_height: Option<u64>,
    genesis_chainstate_hash: Sha256Sum,
    txindex: bool,
    network_snapshot: RpcNetworkSnapshotHandle,
    unconfirmed_state_sync: Option<UnconfirmedStateSyncHook>,
}

impl ReadOnlyRpcContext {
    /// Construct a `ReadOnlyRpcContext` from already-opened read-only handles.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        sortdb: SortitionDB,
        chainstate: StacksChainState,
        mempool: ReadOnlyMemPoolDB,
        peerdb: PeerDB,
        atlasdb: AtlasDB,
        stackerdbs: StackerDBs,
        cost_estimator: Option<Box<dyn CostEstimator>>,
        fee_estimator: Option<Box<dyn FeeEstimator>>,
        cost_metric: Option<Box<dyn CostMetric>>,
        exit_at_block_height: Option<u64>,
        genesis_chainstate_hash: Sha256Sum,
        txindex: bool,
        network_snapshot: RpcNetworkSnapshotHandle,
    ) -> Self {
        Self {
            sortdb,
            chainstate,
            mempool,
            peerdb,
            atlasdb,
            stackerdbs,
            cost_estimator,
            fee_estimator,
            cost_metric,
            exit_at_block_height,
            genesis_chainstate_hash,
            txindex,
            network_snapshot,
            unconfirmed_state_sync: None,
        }
    }

    /// Configure an optional hook to synchronize Epoch 2.x unconfirmed microblock state
    /// prior to handling each request.
    pub fn with_unconfirmed_state_sync(mut self, hook: Option<UnconfirmedStateSyncHook>) -> Self {
        self.unconfirmed_state_sync = hook;
        self
    }

    /// Borrow the underlying read-only `StacksChainState` mutably (e.g. for fault-injection flags).
    pub fn chainstate_mut(&mut self) -> &mut StacksChainState {
        &mut self.chainstate
    }

    /// Open all databases in strict read-only mode (`SQLITE_OPEN_READ_ONLY`) from disk paths.
    #[allow(clippy::too_many_arguments)]
    pub fn open_readonly(
        paths: &ReadOnlyRpcContextPaths,
        cost_estimator: Option<Box<dyn CostEstimator>>,
        fee_estimator: Option<Box<dyn FeeEstimator>>,
        cost_metric: Option<Box<dyn CostMetric>>,
        exit_at_block_height: Option<u64>,
        genesis_chainstate_hash: Sha256Sum,
        txindex: bool,
        network_snapshot: RpcNetworkSnapshotHandle,
    ) -> Result<Self, NetError> {
        let sortdb = SortitionDB::open(
            &paths.sortdb_path,
            false,
            paths.pox_constants.clone(),
            paths.marf_opts.clone(),
        )
        .map_err(NetError::DBError)?;

        let chainstate = StacksChainState::open_readonly(
            paths.mainnet,
            paths.chain_id,
            &paths.chainstate_path,
            paths.marf_opts.clone(),
        )?;

        let mempool = ReadOnlyMemPoolDB::open_db(&paths.mempool_path).map_err(NetError::DBError)?;
        let peerdb = PeerDB::open(&paths.peerdb_path, false).map_err(NetError::DBError)?;
        let atlasdb = AtlasDB::connect(paths.atlas_config.clone(), &paths.atlasdb_path, false)
            .map_err(NetError::DBError)?;
        let stackerdbs = StackerDBs::connect(&paths.stackerdbs_path, false)?;

        Ok(Self::new(
            sortdb,
            chainstate,
            mempool,
            peerdb,
            atlasdb,
            stackerdbs,
            cost_estimator,
            fee_estimator,
            cost_metric,
            exit_at_block_height,
            genesis_chainstate_hash,
            txindex,
            network_snapshot,
        ))
    }

    /// Current canonical Stacks tip height from the latest published snapshot.
    pub fn canonical_stacks_tip_height(&self) -> u64 {
        self.network_snapshot.load().stacks_tip.height
    }

    /// Execute a read-only `RPCRequestHandler` against this worker's read-only DB handles
    /// and the latest `RpcNetworkSnapshot`.
    pub fn handle_request(
        &mut self,
        handler: &mut dyn RPCRequestHandler,
        preamble: HttpRequestPreamble,
        contents: HttpRequestContents,
        http_peer_addr: Option<SocketAddr>,
    ) -> Result<(HttpResponsePreamble, HttpResponseContents), NetError> {
        if !handler.is_read_only() {
            handler.restart();
            return Err(NetError::SendError(
                "Write RPC handler dispatched to ReadOnlyRpcContext".into(),
            ));
        }

        if let Some(ref sync_hook) = self.unconfirmed_state_sync {
            sync_hook(&mut self.chainstate, &self.sortdb);
        }

        let snapshot = self.network_snapshot.load();
        let rpc_args = ReadOnlyRPCHandlerArgs {
            exit_at_block_height: self.exit_at_block_height,
            genesis_chainstate_hash: self.genesis_chainstate_hash.clone(),
            cost_estimator: self.cost_estimator.as_deref(),
            fee_estimator: self.fee_estimator.as_deref(),
            cost_metric: self.cost_metric.as_deref(),
        };

        let mut state = ReadOnlyNodeState::new(
            &snapshot,
            &self.sortdb,
            &mut self.chainstate,
            self.mempool.as_read_only(),
            self.peerdb.conn(),
            &self.atlasdb,
            &self.stackerdbs,
            rpc_args,
            http_peer_addr,
            self.txindex,
        );

        let result = handler.try_handle_request_readonly(preamble, contents, &mut state);
        handler.restart();
        result
    }
}

/// Owned execution context for the dedicated write-RPC lane (handling the mutating
/// endpoints such as `POST /v2/transactions`, `POST /v2/blocks`, `POST /v3/blocks`,
/// `POST /v2/microblocks`, `POST /v2/stackerdb/...`, and `POST /v2/block_proposal`).
///
/// Decoupled from `PeerNetwork`: reads chain/network metadata from
/// `RpcNetworkSnapshotHandle`, coordinates block proposal validation via
/// `ProposalThreadTracker`, and forwards accepted P2P relay messages via
/// `RpcRelaySender`.
pub struct WriteRpcContext {
    sortdb: SortitionDB,
    chainstate: StacksChainState,
    mempool: MemPoolDB,
    peerdb: PeerDB,
    atlasdb: AtlasDB,
    stackerdbs: StackerDBs,
    proposal_thread: ProposalThreadTracker,
    network_snapshot: RpcNetworkSnapshotHandle,
    event_observer: Option<Box<dyn MemPoolEventDispatcher + Send>>,
    cost_estimator: Option<Box<dyn CostEstimator>>,
    fee_estimator: Option<Box<dyn FeeEstimator>>,
    cost_metric: Option<Box<dyn CostMetric>>,
    coord_comms: Option<CoordinatorChannels>,
    exit_at_block_height: Option<u64>,
    genesis_chainstate_hash: Sha256Sum,
    txindex: bool,
    relay_sender: Option<RpcRelaySender>,
    unconfirmed_state_sync: Option<UnconfirmedStateSyncHook>,
}

impl WriteRpcContext {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        sortdb: SortitionDB,
        chainstate: StacksChainState,
        mempool: MemPoolDB,
        peerdb: PeerDB,
        atlasdb: AtlasDB,
        stackerdbs: StackerDBs,
        proposal_thread: ProposalThreadTracker,
        network_snapshot: RpcNetworkSnapshotHandle,
        event_observer: Option<Box<dyn MemPoolEventDispatcher + Send>>,
        cost_estimator: Option<Box<dyn CostEstimator>>,
        fee_estimator: Option<Box<dyn FeeEstimator>>,
        cost_metric: Option<Box<dyn CostMetric>>,
        coord_comms: Option<CoordinatorChannels>,
        exit_at_block_height: Option<u64>,
        genesis_chainstate_hash: Sha256Sum,
        txindex: bool,
        relay_sender: Option<RpcRelaySender>,
    ) -> Self {
        Self {
            sortdb,
            chainstate,
            mempool,
            peerdb,
            atlasdb,
            stackerdbs,
            proposal_thread,
            network_snapshot,
            event_observer,
            cost_estimator,
            fee_estimator,
            cost_metric,
            coord_comms,
            exit_at_block_height,
            genesis_chainstate_hash,
            txindex,
            relay_sender,
            unconfirmed_state_sync: None,
        }
    }

    /// Configure an optional hook to synchronize Epoch 2.x unconfirmed microblock state
    /// prior to handling each request.
    pub fn with_unconfirmed_state_sync(mut self, hook: Option<UnconfirmedStateSyncHook>) -> Self {
        self.unconfirmed_state_sync = hook;
        self
    }

    /// Current canonical Stacks tip height from the latest published snapshot.
    pub fn canonical_stacks_tip_height(&self) -> u64 {
        self.network_snapshot.load().stacks_tip.height
    }

    /// Execute an `RPCRequestHandler` with write-capable DB handles and zero `PeerNetwork` access.
    ///
    /// If the handler produces a P2P relay message and a `relay_sender` is configured,
    /// the message is forwarded immediately (waking `PeerNetwork`) and `None` is returned
    /// in the 3rd tuple slot. If no `relay_sender` is configured, any relay message is
    /// returned to the caller.
    pub fn handle_request(
        &mut self,
        handler: &mut dyn RPCRequestHandler,
        preamble: HttpRequestPreamble,
        contents: HttpRequestContents,
        http_peer_addr: Option<SocketAddr>,
    ) -> Result<
        (
            HttpResponsePreamble,
            HttpResponseContents,
            Option<StacksMessageType>,
        ),
        NetError,
    > {
        if let Some(ref sync_hook) = self.unconfirmed_state_sync {
            sync_hook(&mut self.chainstate, &self.sortdb);
        }

        let snapshot = self.network_snapshot.load();
        let event_observer_ref: Option<&dyn MemPoolEventDispatcher> = self
            .event_observer
            .as_deref()
            .map(|o| o as &dyn MemPoolEventDispatcher);
        let rpc_args = RPCHandlerArgs {
            exit_at_block_height: self.exit_at_block_height,
            genesis_chainstate_hash: self.genesis_chainstate_hash.clone(),
            event_observer: event_observer_ref,
            cost_estimator: self.cost_estimator.as_deref(),
            fee_estimator: self.fee_estimator.as_deref(),
            cost_metric: self.cost_metric.as_deref(),
            coord_comms: self.coord_comms.as_ref(),
        };

        let mut state = StacksNodeState::from_write_parts(
            snapshot,
            &self.sortdb,
            &mut self.chainstate,
            &mut self.mempool,
            self.peerdb.conn(),
            &mut self.atlasdb,
            &mut self.stackerdbs,
            &self.proposal_thread,
            &rpc_args,
            self.txindex,
        );
        if let Some(addr) = http_peer_addr {
            state.set_http_peer_addr(addr);
        }

        let result = handler.try_handle_request(preamble, contents, &mut state);
        handler.restart();

        let (resp_preamble, resp_contents) = result?;
        let relay_msg = state.take_relay_message();
        let returned_relay = match (relay_msg, &self.relay_sender) {
            (Some(msg), Some(sender)) => {
                if let Err(e) = sender.send(msg) {
                    warn!("Failed to forward write-RPC relay message to PeerNetwork: {e:?}");
                }
                None
            }
            (msg_opt, _) => msg_opt,
        };

        Ok((resp_preamble, resp_contents, returned_relay))
    }
}
