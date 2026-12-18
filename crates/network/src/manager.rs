use crate::{BlockImportError, BlockValidationError};

use super::{
    BlockImportOutcome, BlockValidation, EthWireBlockWithPeer, EthWirePeerSender,
    NetworkHandleMessage, NewBlockWithPeer, ScrollNetworkHandle, ScrollNetworkManagerEvent,
};
use crate::DogeosNetworkPrimitives;
use alloy_primitives::{Address, Signature, B256, U128};
use dogeos_reth_primitives::DogeosBlock;
use futures::StreamExt;
use metrics::Counter;
use metrics_derive::Metrics;
use reth_chainspec::EthChainSpec;
use reth_eth_wire_types::NewBlock as EthWireNewBlock;
use reth_network::{
    cache::LruCache, NetworkConfig as RethNetworkConfig, NetworkHandle as RethNetworkHandle,
    NetworkManager as RethNetworkManager,
};
use reth_network_api::{FullNetwork, PeerId};
use reth_primitives_traits::{crypto::secp256k1::recover_signer, BlockBody};
use reth_storage_api::BlockNumReader as BlockNumReaderT;
use reth_tokio_util::EventSender;
use rollup_node_primitives::{sig_encode_hash, BlockInfo};
use scroll_wire::{
    NewBlock, ScrollWireConfig, ScrollWireEvent, ScrollWireManager, ScrollWireProtocolHandler,
    LRU_CACHE_SIZE,
};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{
    mpsc::{self, Receiver, UnboundedReceiver},
    watch,
};
use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};
use tracing::trace;

/// The size of the ECDSA signature in bytes.
const ECDSA_SIGNATURE_LEN: usize = 65;

const EVENT_CHANNEL_SIZE: usize = 5000;

/// Peer announcements rejected during admission, with a fixed set of reasons.
#[derive(Metrics)]
#[metrics(scope = "network")]
struct BlockRejections {
    /// Peer block announcements rejected during admission, grouped by reason.
    #[metric(rename = "rejected_blocks", labels = [("reason", "incorrect_signer")])]
    incorrect_signer: Counter,
    /// Peer block announcements rejected during admission, grouped by reason.
    #[metric(rename = "rejected_blocks", labels = [("reason", "invalid_shape")])]
    invalid_shape: Counter,
    /// Peer block announcements rejected during admission, grouped by reason.
    #[metric(rename = "rejected_blocks", labels = [("reason", "tx_root_mismatch")])]
    tx_root_mismatch: Counter,
    /// Peer block announcements rejected during admission, grouped by reason.
    #[metric(rename = "rejected_blocks", labels = [("reason", "duplicate")])]
    duplicate: Counter,
}

/// [`ScrollNetworkManager`] manages the state of the scroll p2p network.
///
/// This manager drives the state of the entire network forward and includes the following
/// components:
/// - `handle`: Used to interact with this [`ScrollNetworkManager`] by sending messages using the
///   [`FullNetwork`].
/// - `from_handle_rx`: Receives commands from the [`FullNetwork`].
/// - `scroll_wire`: The type that manages connections and state of the scroll wire protocol.
#[derive(Debug)]
pub struct ScrollNetworkManager<N, CS> {
    /// The chain spec used by the rollup node.
    _chain_spec: Arc<CS>,
    /// The inner network handle which is used to communicate with the inner network.
    inner_network_handle: N,
    /// Receiver half of the channel set up between this type and the [`FullNetwork`], receives
    /// [`NetworkHandleMessage`]s.
    from_handle_rx: UnboundedReceiverStream<NetworkHandleMessage>,
    /// The receiver for new blocks received from the network (used to bridge from eth-wire).
    eth_wire_listener: Option<ReceiverStream<EthWireBlockWithPeer>>,
    /// The scroll wire protocol manager.
    pub scroll_wire: ScrollWireManager,
    rejections: BlockRejections,
    /// The LRU cache used to track already seen (block,signature) pair.
    pub blocks_seen: LruCache<(B256, Signature)>,
    /// Tracks block hashes received from each peer for duplicate detection.
    peer_state: HashMap<PeerId, LruCache<B256>>,
    /// The constant value that must be added to the block number to get the total difficulty.
    td_constant: U128,
    /// Live consensus signer for inbound blocks. No-op consensus skips recovery.
    inbound_signer: Option<watch::Receiver<Address>>,
    /// Legacy outbound eth-wire filter.
    authorized_signer: Option<Address>,
    /// Whether to gossip blocks to peers.
    #[cfg(feature = "test-utils")]
    gossip: bool,
    /// The event sender for network events.
    event_sender: EventSender<ScrollNetworkManagerEvent>,
}

impl<CS: EthChainSpec + Send + Sync + 'static>
    ScrollNetworkManager<RethNetworkHandle<DogeosNetworkPrimitives>, CS>
{
    /// Creates a new [`ScrollNetworkManager`] instance from the provided configuration and block
    /// import. A fixed authorized signer applies to inbound blocks and outbound eth-wire gossip.
    pub async fn new<C: BlockNumReaderT + 'static>(
        chain_spec: Arc<CS>,
        mut network_config: RethNetworkConfig<C, DogeosNetworkPrimitives>,
        scroll_wire_config: ScrollWireConfig,
        eth_wire_listener: Option<Receiver<EthWireBlockWithPeer>>,
        td_constant: U128,
        authorized_signer: Option<Address>,
    ) -> (Self, ScrollNetworkHandle<RethNetworkHandle<DogeosNetworkPrimitives>>) {
        // Create the scroll-wire protocol handler.
        let (scroll_wire_handler, events) = ScrollWireProtocolHandler::new(scroll_wire_config);

        // Add the scroll-wire protocol to the network configuration.
        network_config.extra_protocols.push(scroll_wire_handler);

        // Create the inner network manager.
        let inner_network_manager =
            RethNetworkManager::<DogeosNetworkPrimitives>::new(network_config).await.unwrap();
        let inner_network_handle = inner_network_manager.handle().clone();

        // Create the channel for sending messages to the network manager.
        let (to_manager_tx, from_handle_rx) = mpsc::unbounded_channel();

        let handle = ScrollNetworkHandle::new(to_manager_tx, inner_network_handle.clone());
        let event_sender = EventSender::new(EVENT_CHANNEL_SIZE);

        // Create the scroll-wire protocol manager.
        let scroll_wire = ScrollWireManager::new(events);

        let blocks_seen = LruCache::new(LRU_CACHE_SIZE);
        let peer_state = HashMap::new();

        // Spawn the inner network manager.
        tokio::spawn(inner_network_manager);

        (
            Self {
                _chain_spec: chain_spec,
                inner_network_handle,
                from_handle_rx: from_handle_rx.into(),
                scroll_wire,
                rejections: BlockRejections::default(),
                blocks_seen,
                peer_state,
                eth_wire_listener: eth_wire_listener.map(Into::into),
                td_constant,
                inbound_signer: authorized_signer.map(|address| watch::channel(address).1),
                authorized_signer,
                event_sender,
                #[cfg(feature = "test-utils")]
                gossip: true,
            },
            handle,
        )
    }
}

impl<
        N: FullNetwork<Primitives = DogeosNetworkPrimitives> + EthWirePeerSender,
        CS: EthChainSpec + Send + Sync + 'static,
    > ScrollNetworkManager<N, CS>
{
    /// Creates a new [`ScrollNetworkManager`] instance from the provided parts.
    ///
    /// This is used when the scroll-wire [`ScrollWireProtocolHandler`] and the inner network
    /// manager [`RethNetworkManager`] are instantiated externally. The inbound consensus signer
    /// can rotate independently of the legacy outbound eth-wire filter.
    pub fn from_parts(
        chain_spec: Arc<CS>,
        inner_network_handle: N,
        events: UnboundedReceiver<ScrollWireEvent>,
        eth_wire_listener: Option<Receiver<EthWireBlockWithPeer>>,
        td_constant: U128,
        authorized_signer: Option<Address>,
        inbound_signer: Option<watch::Receiver<Address>>,
    ) -> (Self, ScrollNetworkHandle<N>) {
        // Create the channel for sending messages to the network manager from the network handle.
        let (to_manager_tx, from_handle_rx) = mpsc::unbounded_channel();

        // Create the scroll-wire protocol manager.
        let scroll_wire = ScrollWireManager::new(events);

        let handle = ScrollNetworkHandle::new(to_manager_tx, inner_network_handle.clone());
        let event_sender = EventSender::new(EVENT_CHANNEL_SIZE);

        let blocks_seen = LruCache::new(LRU_CACHE_SIZE);
        let peer_state = HashMap::new();

        (
            Self {
                _chain_spec: chain_spec,
                inner_network_handle,
                from_handle_rx: from_handle_rx.into(),
                scroll_wire,
                rejections: BlockRejections::default(),
                blocks_seen,
                peer_state,
                eth_wire_listener: eth_wire_listener.map(Into::into),
                td_constant,
                inbound_signer,
                authorized_signer,
                event_sender,
                #[cfg(feature = "test-utils")]
                gossip: true,
            },
            handle,
        )
    }

    /// Checks if a peer has already seen a specific block.
    fn peer_has_seen_block(&self, peer_id: &PeerId, block_hash: &B256) -> bool {
        // Outbound gossip can run before the next admission clears an old generation.
        self.peer_state.get(peer_id).is_some_and(|state| state.contains(block_hash)) &&
            self.inbound_signer.as_ref().is_none_or(|rx| !rx.borrow().has_changed())
    }

    /// Main execution loop for the [`ScrollNetworkManager`].
    pub async fn run(mut self) {
        loop {
            tokio::select! {
                biased;

                // Handle messages from the network handle.
                message = self.from_handle_rx.next() => {
                    match message {
                        Some(message) => {
                            self.on_handle_message(message).await;
                        }
                        // All network handles have been dropped so we can shutdown the network.
                        None => {
                            trace!(target: "scroll::network::manager", "Network handle channel closed, shutting down network manager");
                            return;
                        }
                    }
                }

                // Handle scroll-wire events.
                event = &mut self.scroll_wire => {
                    if let Some(event) = self.on_scroll_wire_event(event) {
                        self.event_sender.notify(event);
                    }
                }

                // Handle blocks received from the eth-wire protocol.
                Some(block) = Self::next_eth_wire_block(&mut self.eth_wire_listener) => {
                    if let Some(event) = self.handle_eth_wire_block(block) {
                        self.event_sender.notify(event);
                    }
                }
            }
        }
    }

    async fn next_eth_wire_block(
        eth_wire_listener: &mut Option<ReceiverStream<EthWireBlockWithPeer>>,
    ) -> Option<EthWireBlockWithPeer> {
        match eth_wire_listener.as_mut() {
            Some(listener) => listener.next().await,
            None => std::future::pending().await,
        }
    }

    /// Announces a new block to the network.
    async fn announce_block(&mut self, block: NewBlock) {
        #[cfg(feature = "test-utils")]
        if !self.gossip {
            return;
        }

        let hash = block.block.hash_slow();

        let peers = match self.inner_network_handle.get_all_peers().await {
            Ok(peers) => peers,
            Err(e) => {
                tracing::error!(target: "scroll::network::manager", "Failed to get all peers: {}", e);
                return;
            }
        };

        // TODO: remove this once we deprecate l2geth.
        let should_announce_eth_wire = self.verify_block_signature(&block);

        // Lazily build eth-wire block only if needed
        let mut eth_wire_new_block = None;

        for peer in peers {
            // Skip peers that have already seen this block
            if self.peer_has_seen_block(&peer.remote_id, &hash) {
                continue;
            }

            // Announce via scroll-wire if peer supports it
            if self.scroll_wire.is_connected(peer.remote_id) {
                if let Err(e) = self.scroll_wire.announce_block(peer.remote_id, &block) {
                    trace!(target: "scroll::network::manager", peer_id = %peer.remote_id, block_number = %block.block.header.number, block_hash = %hash, error = ?e, "Failed to announce block to peer via scroll-wire");
                    self.peer_state.remove(&peer.remote_id);
                }
            } else if should_announce_eth_wire {
                // Build eth-wire block on first use
                let eth_wire_block = eth_wire_new_block.get_or_insert_with(|| {
                    let td = compute_td(self.td_constant, block.block.header.number);
                    let mut eth_wire_block = block.block.clone();
                    eth_wire_block.header.extra_data = block.signature.clone().into();
                    EthWireNewBlock { block: eth_wire_block, td }
                });

                trace!(target: "scroll::network::manager", peer_id = %peer.remote_id, block_number = %block.block.header.number, block_hash = %hash, "Announcing new block to peer via eth-wire");
                self.inner_network_handle.eth_wire_announce_block_to_peer(
                    peer.remote_id,
                    eth_wire_block.clone(),
                    hash,
                );
            }
        }
    }

    /// Verifies the block signature against the authorized signer.
    ///
    /// Returns true if the signature is valid or if no authorized signer is configured.
    fn verify_block_signature(&self, block: &NewBlock) -> bool {
        let Some(authorized_signer) = self.authorized_signer else {
            return true;
        };

        Signature::from_raw(&block.signature)
            .is_ok_and(|signature| signed_by(&block.block, &signature, authorized_signer))
    }

    /// A signature authenticates the header. Check its body before recording either cache entry.
    fn admit_block(
        &mut self,
        peer_id: PeerId,
        block: DogeosBlock,
        signature: Signature,
    ) -> Option<ScrollNetworkManagerEvent> {
        let hash = block.hash_slow();
        // Keep the watch read guard through both cache writes. A rotation cannot split
        // signature recovery from admission, even while the transaction trie is computed.
        let signer = self.inbound_signer.as_mut().map(watch::Receiver::borrow_and_update);
        if signer.as_ref().is_some_and(|current| current.has_changed()) {
            self.peer_state.clear();
            self.blocks_seen = LruCache::new(LRU_CACHE_SIZE);
        }

        let rejection = if self.peer_state.get(&peer_id).is_some_and(|state| state.contains(&hash))
        {
            Some(&self.rejections.duplicate)
        } else if !valid_shape(&block) {
            Some(&self.rejections.invalid_shape)
        } else if signer
            .as_deref()
            .is_some_and(|expected| !signed_by(&block, &signature, *expected))
        {
            Some(&self.rejections.incorrect_signer)
        } else if block.body.calculate_tx_root() != block.header.transactions_root {
            Some(&self.rejections.tx_root_mismatch)
        } else {
            None
        };
        if let Some(counter) = rejection {
            counter.increment(1);
            trace!(target: "scroll::network::manager", ?peer_id, ?hash, "Invalid or duplicate block");
            self.inner_network_handle
                .reputation_change(peer_id, reth_network_api::ReputationChangeKind::BadBlock);
            return None;
        }

        self.peer_state
            .entry(peer_id)
            .or_insert_with(|| LruCache::new(LRU_CACHE_SIZE))
            .insert(hash);
        if self.blocks_seen.contains(&(hash, signature)) {
            return None;
        }
        self.blocks_seen.insert((hash, signature));
        Some(ScrollNetworkManagerEvent::NewBlock(NewBlockWithPeer { peer_id, block, signature }))
    }

    /// Handler for received events from the [`ScrollWireManager`].
    fn on_scroll_wire_event(
        &mut self,
        event: ScrollWireEvent,
    ) -> Option<ScrollNetworkManagerEvent> {
        match event {
            ScrollWireEvent::NewBlock { peer_id, block, signature } => {
                self.admit_block(peer_id, block, signature)
            }
            // Only `NewBlock` events are expected from the scroll-wire protocol.
            _ => {
                unreachable!()
            }
        }
    }

    /// Handler for received messages from the [`ScrollNetworkHandle`].
    async fn on_handle_message(&mut self, message: NetworkHandleMessage) {
        match message {
            NetworkHandleMessage::AnnounceBlock { block, signature } => {
                self.announce_block(NewBlock::new(signature, block)).await
            }
            NetworkHandleMessage::BlockImportOutcome(outcome) => {
                self.on_block_import_result(outcome).await;
            }
            NetworkHandleMessage::Shutdown(tx) => {
                tx.send(()).unwrap()
                // self.perform_network_shutdown().await;
                // let _ = tx.send(());
            }
            NetworkHandleMessage::EventListener(tx) => {
                let _ = tx.send(self.event_sender.new_listener());
            }
            #[cfg(feature = "test-utils")]
            NetworkHandleMessage::SetGossip((enabled, tx)) => {
                self.gossip = enabled;
                let _ = tx.send(());
            }
        }
    }

    /// Handler for the result of a block import.
    async fn on_block_import_result(&mut self, outcome: BlockImportOutcome) {
        let BlockImportOutcome { peer, result } = outcome;
        match result {
            Ok(BlockValidation::ValidBlock { new_block: msg }) |
            Ok(BlockValidation::ValidHeader { new_block: msg }) => {
                trace!(target: "scroll::network::manager", peer_id = ?peer, block = %Into::<BlockInfo>::into(&msg.block), "Block import successful - announcing block to network");
                self.announce_block(msg).await;
            }
            Err(BlockImportError::Consensus(err)) => {
                trace!(target: "scroll::network::manager", peer_id = ?peer, ?err, "Block import failed - consensus error - penalizing peer");
                self.inner_network_handle
                    .reputation_change(peer, reth_network_api::ReputationChangeKind::BadBlock);
            }
            Err(BlockImportError::Validation(BlockValidationError::InvalidBlock)) => {
                trace!(target: "scroll::network::manager", peer_id = ?peer, "Block import failed - invalid block - penalizing peer");
                self.inner_network_handle
                    .reputation_change(peer, reth_network_api::ReputationChangeKind::BadBlock);
            }
            Err(BlockImportError::L2FinalizedBlockReceived(peer)) => {
                trace!(target: "scroll::network::manager", peer_id = ?peer, "Block import failed - finalized block received - penalizing peer");
                self.inner_network_handle
                    .reputation_change(peer, reth_network_api::ReputationChangeKind::BadBlock);
            }
        }
    }

    /// Handles a new block received from the eth-wire protocol.
    fn handle_eth_wire_block(
        &mut self,
        block: EthWireBlockWithPeer,
    ) -> Option<ScrollNetworkManagerEvent> {
        let EthWireBlockWithPeer { peer_id, mut block } = block;

        // DogeOS history begins at Feynman, so signed-header handling is always active: retain the
        // signature bytes separately and hash/import the cleared header.
        let extra_data = block.extra_data.clone();
        block.header.extra_data = Default::default();

        // The legacy bridge carries the signature in the last 65 bytes of extra data.
        if let Some(signature) = extra_data
            .len()
            .checked_sub(ECDSA_SIGNATURE_LEN)
            .and_then(|i| Signature::from_raw(&extra_data[i..]).ok())
        {
            self.admit_block(peer_id, block, signature)
        } else {
            tracing::warn!(target: "scroll::bridge::import", peer_id = %peer_id, "Failed to extract signature from block extra data, penalizing peer");
            self.inner_network_handle
                .reputation_change(peer_id, reth_network_api::ReputationChangeKind::BadBlock);
            None
        }
    }
}

fn signed_by(block: &DogeosBlock, signature: &Signature, expected: Address) -> bool {
    recover_signer(signature, sig_encode_hash(&block.header)).is_ok_and(|signer| signer == expected)
}

/// Mirror DogeosConsensus::validate_header_shape until the next reth repin.
/// The signing digest omits extra data and every optional field after base fee.
fn valid_shape(block: &DogeosBlock) -> bool {
    let header = &block.header;
    header.ommers_hash == alloy_consensus::EMPTY_OMMER_ROOT_HASH &&
        header.mix_hash.is_zero() &&
        header.beneficiary.is_zero() &&
        header.nonce.is_zero() &&
        header.difficulty == alloy_primitives::U256::ONE &&
        header.extra_data.is_empty() &&
        header.base_fee_per_gas.is_some_and(|fee| fee <= dogeos_protocol_types::MAX_L2_BASE_FEE) &&
        header.withdrawals_root.is_none() &&
        header.blob_gas_used.is_none() &&
        header.excess_blob_gas.is_none() &&
        header.parent_beacon_block_root.is_none() &&
        header.requests_hash.is_none() &&
        block.body.ommers.is_empty() &&
        block.body.withdrawals.is_none()
}

/// Compute totally difficulty for a given block number.
fn compute_td(td_constant: U128, block_number: u64) -> U128 {
    td_constant.saturating_add(U128::from(block_number))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{SignableTransaction, TxLegacy};
    use alloy_primitives::U256;
    use alloy_signer::SignerSync;
    use alloy_signer_local::PrivateKeySigner;
    use dogeos_chainspec::{DogeosChainSpec, DOGEOS_DEV};
    use reth_network::NetworkConfigBuilder;

    type Manager =
        ScrollNetworkManager<RethNetworkHandle<DogeosNetworkPrimitives>, DogeosChainSpec>;

    async fn manager(signer: Address) -> Manager {
        let config = NetworkConfigBuilder::<DogeosNetworkPrimitives>::with_rng_secret_key(
            reth_tasks::Runtime::test(),
        )
        .disable_discovery()
        .with_unused_listener_port()
        .with_pow()
        .build_with_noop_provider(DOGEOS_DEV.clone());
        Manager::new(
            DOGEOS_DEV.clone(),
            config,
            ScrollWireConfig::new(true),
            None,
            U128::ZERO,
            Some(signer),
        )
        .await
        .0
    }

    #[derive(Clone, Copy)]
    enum Wire {
        Scroll,
        Eth,
    }

    impl Wire {
        fn receive(
            self,
            manager: &mut Manager,
            announcement: NewBlockWithPeer,
        ) -> Option<ScrollNetworkManagerEvent> {
            let NewBlockWithPeer { peer_id, mut block, signature } = announcement;
            match self {
                Self::Scroll => manager.on_scroll_wire_event(ScrollWireEvent::NewBlock {
                    peer_id,
                    block,
                    signature,
                }),
                Self::Eth => {
                    block.header.extra_data = signature.as_bytes().into();
                    manager.handle_eth_wire_block(EthWireBlockWithPeer { peer_id, block })
                }
            }
        }
    }

    fn signed_block(signer: &PrivateKeySigner) -> NewBlockWithPeer {
        let mut block = DogeosBlock::default();
        block.header.difficulty = U256::ONE;
        block.header.base_fee_per_gas = Some(1);
        let signature = signer.sign_hash_sync(&sig_encode_hash(&block.header)).unwrap();
        NewBlockWithPeer { peer_id: PeerId::repeat_byte(1), block, signature }
    }

    async fn check_signer_rotation(wire: Wire) {
        let a = PrivateKeySigner::from_bytes(&B256::repeat_byte(1)).unwrap();
        let b = PrivateKeySigner::from_bytes(&B256::repeat_byte(2)).unwrap();
        let mut manager = manager(a.address()).await;
        let (tx, rx) = watch::channel(a.address());
        manager.inbound_signer = Some(rx);

        let first = signed_block(&a);
        let retry = signed_block(&b);
        assert_eq!(first.peer_id, retry.peer_id);
        assert_eq!(first.block, retry.block);
        let hash = first.block.hash_slow();
        assert!(wire.receive(&mut manager, first.clone()).is_some());

        tx.send_replace(b.address());
        let Some(ScrollNetworkManagerEvent::NewBlock(received)) =
            wire.receive(&mut manager, retry.clone())
        else {
            panic!("same-peer retry signed by the new signer was suppressed");
        };
        assert_eq!(received, retry);
        assert!(!manager.blocks_seen.contains(&(hash, first.signature)));
        assert!(manager.blocks_seen.contains(&(hash, retry.signature)));
        assert!(wire.receive(&mut manager, retry).is_none());

        let mut stale = first.clone();
        stale.block.header.number += 1;
        stale.signature = a.sign_hash_sync(&sig_encode_hash(&stale.block.header)).unwrap();
        let fresh_hash = stale.block.hash_slow();
        let key = (fresh_hash, stale.signature);
        assert!(wire.receive(&mut manager, stale).is_none());
        assert!(!manager.blocks_seen.contains(&key));
        assert!(!manager.peer_has_seen_block(&first.peer_id, &fresh_hash));

        tx.send_replace(a.address());
        assert!(wire.receive(&mut manager, first).is_some());
    }

    #[tokio::test]
    async fn scroll_accepts_same_peer_retry_after_signer_rotation() {
        check_signer_rotation(Wire::Scroll).await;
    }

    #[tokio::test]
    async fn eth_accepts_same_peer_retry_after_signer_rotation() {
        check_signer_rotation(Wire::Eth).await;
    }

    async fn check_retry(wire: Wire, corrupt: impl FnOnce(&mut NewBlockWithPeer)) {
        let signer = PrivateKeySigner::random();
        let mut manager = manager(signer.address()).await;
        let valid = signed_block(&signer);
        let mut invalid = valid.clone();
        corrupt(&mut invalid);
        let hash = invalid.block.hash_slow();
        let key = (hash, invalid.signature);
        assert!(wire.receive(&mut manager, invalid).is_none());
        assert!(!manager.blocks_seen.contains(&key));
        assert!(!manager.peer_has_seen_block(&valid.peer_id, &hash));

        let Some(ScrollNetworkManagerEvent::NewBlock(received)) =
            wire.receive(&mut manager, valid.clone())
        else {
            panic!("matching announcement was suppressed");
        };
        assert_eq!(received, valid);
        assert!(manager.blocks_seen.contains(&(valid.block.hash_slow(), valid.signature)));
        assert!(wire.receive(&mut manager, valid).is_none());
    }

    fn change_transactions(msg: &mut NewBlockWithPeer) {
        msg.block.body.transactions.push(TxLegacy::default().into_signed(msg.signature).into());
    }

    #[tokio::test]
    async fn counts_each_rejection_by_reason() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let signer = PrivateKeySigner::random();
        let mut manager = manager(signer.address()).await;
        let counts = [(); 4].map(|_| Arc::new(AtomicU64::new(0)));
        let [incorrect_signer, invalid_shape, tx_root_mismatch, duplicate] =
            counts.clone().map(Counter::from_arc);
        manager.rejections =
            BlockRejections { incorrect_signer, invalid_shape, tx_root_mismatch, duplicate };
        let snapshot = || counts.each_ref().map(|count| count.load(Ordering::Relaxed));

        let valid = signed_block(&signer);
        let wrong = signed_block(&PrivateKeySigner::random());
        assert!(Wire::Eth.receive(&mut manager, wrong).is_none());
        assert_eq!(snapshot(), [1, 0, 0, 0]);
        let mut malformed = valid.clone();
        malformed.block.header.extra_data = vec![1].into();
        assert!(Wire::Scroll.receive(&mut manager, malformed).is_none());
        assert_eq!(snapshot(), [1, 1, 0, 0]);
        let mut mismatched = valid.clone();
        change_transactions(&mut mismatched);
        assert!(Wire::Eth.receive(&mut manager, mismatched).is_none());
        assert_eq!(snapshot(), [1, 1, 1, 0]);
        assert!(Wire::Scroll.receive(&mut manager, valid.clone()).is_some());
        assert_eq!(snapshot(), [1, 1, 1, 0]);
        assert!(Wire::Scroll.receive(&mut manager, valid).is_none());
        assert_eq!(snapshot(), [1, 1, 1, 1]);
    }

    #[tokio::test]
    async fn scroll_retries_mismatched_transactions() {
        check_retry(Wire::Scroll, change_transactions).await;
    }

    #[tokio::test]
    async fn eth_retries_mismatched_transactions() {
        check_retry(Wire::Eth, change_transactions).await;
    }

    #[tokio::test]
    async fn rejects_wrong_signer() {
        for wire in [Wire::Scroll, Wire::Eth] {
            check_retry(wire, |msg| {
                msg.signature = signed_block(&PrivateKeySigner::random()).signature
            })
            .await;
        }
    }

    #[tokio::test]
    async fn rejects_unsigned_extra_data() {
        check_retry(Wire::Scroll, |msg| msg.block.header.extra_data = vec![1].into()).await;
    }

    #[tokio::test]
    async fn rejects_unsigned_optional_fields() {
        for wire in [Wire::Scroll, Wire::Eth] {
            check_retry(wire, |msg| msg.block.header.blob_gas_used = Some(0)).await;
        }
    }

    #[tokio::test]
    async fn rejects_ommers() {
        check_retry(Wire::Scroll, |msg| msg.block.body.ommers.push(Default::default())).await;
    }

    #[tokio::test]
    async fn rejects_withdrawals() {
        check_retry(Wire::Eth, |msg| msg.block.body.withdrawals = Some(Default::default())).await;
    }
}
