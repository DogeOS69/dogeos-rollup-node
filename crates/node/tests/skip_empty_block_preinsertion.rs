//! Discarded empty slots must not leave executed blocks in the engine's insertion path.

use alloy_consensus::transaction::TxHashRef;
use alloy_primitives::{Address, U256};
use alloy_rpc_types_engine::{
    ExecutionPayloadV1, ForkchoiceState as AlloyForkchoiceState, ForkchoiceUpdated, PayloadId,
    PayloadStatus,
};
use dogeos_chainspec::DOGEOS_DEV;
use dogeos_protocol_types::TxL1Message;
use dogeos_reth_engine::ScrollPayloadAttributes;
use futures::StreamExt;
use reth_chainspec::EthChainSpec;
use reth_node_api::{payload_builder::Events, BuiltPayload};
use reth_provider::BlockNumReader;
use rollup_node::{
    constants::SCROLL_GAS_LIMIT,
    test_utils::{default_test_scroll_rollup_node_config, setup_engine},
};
use rollup_node_primitives::{BlockInfo, L1MessageEnvelope};
use rollup_node_sequencer::{
    L1MessageInclusionMode, PayloadBuildingConfig, Sequencer, SequencerConfig, SequencerEvent,
};
use scroll_db::{test_utils::setup_test_db, DatabaseWriteOperations};
use scroll_engine::{
    Engine, ForkchoiceState, ScrollAuthApiEngineClient, ScrollEngineApi, ScrollEngineApiResult,
};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

/// Give manual slots distinct timestamps without waiting for the wall clock.
struct SlotEngineClient<E> {
    inner: E,
    timestamp: AtomicU64,
}

#[async_trait::async_trait]
impl<E: ScrollEngineApi> ScrollEngineApi for SlotEngineClient<E> {
    async fn new_payload_v1(
        &self,
        payload: ExecutionPayloadV1,
    ) -> ScrollEngineApiResult<PayloadStatus> {
        self.inner.new_payload_v1(payload).await
    }

    async fn fork_choice_updated_v1(
        &self,
        state: AlloyForkchoiceState,
        mut attributes: Option<ScrollPayloadAttributes>,
    ) -> ScrollEngineApiResult<ForkchoiceUpdated> {
        if let Some(attributes) = &mut attributes {
            attributes.payload_attributes.timestamp = self.timestamp.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.fork_choice_updated_v1(state, attributes).await
    }

    async fn get_payload_v1(
        &self,
        payload_id: PayloadId,
    ) -> ScrollEngineApiResult<ExecutionPayloadV1> {
        self.inner.get_payload_v1(payload_id).await
    }
}

#[tokio::test]
async fn empty_slots_respect_preinsertion_policy() -> eyre::Result<()> {
    tokio::time::timeout(Duration::from_secs(30), check_empty_slots(false)).await??;
    tokio::time::timeout(Duration::from_secs(30), check_empty_slots(true)).await?
}

async fn check_empty_slots(allow_empty_blocks: bool) -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let (mut nodes, _dbs, _) = setup_engine(
        default_test_scroll_rollup_node_config(),
        1,
        DOGEOS_DEV.clone(),
        false,
        false,
        None,
        None,
    )
    .await?;
    let mut node = nodes.pop().unwrap();
    let genesis = BlockInfo { hash: node.inner.chain_spec().genesis_hash(), number: 0 };
    let genesis_timestamp = node.inner.chain_spec().genesis_header().timestamp;
    let client = Arc::new(SlotEngineClient {
        inner: ScrollAuthApiEngineClient::new(node.inner.engine_http_client()),
        timestamp: AtomicU64::new(genesis_timestamp + 1),
    });
    let mut engine = Engine::new(client, ForkchoiceState::from_block_info(genesis));
    let database = Arc::new(setup_test_db().await);
    database.set_latest_l1_block_number(1).await?;
    let mut sequencer = Sequencer::new(
        database.clone(),
        SequencerConfig {
            chain_spec: node.inner.chain_spec(),
            fee_recipient: Address::ZERO,
            auto_start: false,
            payload_building_config: PayloadBuildingConfig {
                block_gas_limit: SCROLL_GAS_LIMIT,
                max_l1_messages_per_block: 4,
                l1_message_inclusion_mode: L1MessageInclusionMode::BlockDepth(0),
            },
            block_time: 1,
            payload_building_duration: 0,
            allow_empty_blocks,
        },
    );

    let mut head = genesis;
    // Three empty slots, then a forced L1-only block with empty blocks disabled.
    for slot in 1..=if allow_empty_blocks { 3 } else { 4 } {
        let l1_message = (!allow_empty_blocks && slot == 4).then(|| TxL1Message {
            queue_index: 0,
            gas_limit: 21_000,
            sender: Address::repeat_byte(0x11),
            to: Address::repeat_byte(0x22),
            value: U256::from(1),
            input: Default::default(),
        });
        let l1_hash = l1_message.as_ref().map(TxL1Message::tx_hash);
        if let Some(transaction) = l1_message {
            database
                .insert_l1_message(L1MessageEnvelope {
                    l1_block_number: 1,
                    l2_block_number: None,
                    queue_hash: None,
                    legacy_queue_hash: None,
                    transaction,
                })
                .await?;
        }
        sequencer.start_payload_building(&mut engine).await?;
        let Some(Ok(Events::Attributes(attributes))) =
            node.payload.payload_event_stream.next().await
        else {
            panic!("expected payload attributes");
        };
        assert_eq!(attributes.payload_attributes.timestamp, genesis_timestamp + slot);
        assert_eq!(attributes.skip_empty_block_preinsertion, !allow_empty_blocks);
        let SequencerEvent::PayloadReady(payload_id) = sequencer.next().await.unwrap() else {
            panic!("expected a payload ready event");
        };
        let block = sequencer.finalize_payload_building(payload_id, &mut engine).await?;
        let built = node.payload.expect_built_payload().await?;
        let candidate = built.block();
        assert_eq!(candidate.timestamp, genesis_timestamp + slot);
        assert_eq!(candidate.parent_hash, head.hash);
        assert_eq!(candidate.number, head.number + 1);
        assert_eq!(candidate.body().transactions.len(), usize::from(l1_hash.is_some()));
        // The launcher only preinserts payloads carrying executed-block data. Observing None
        // here proves suppression without racing its asynchronous insertion task.
        let accepted = allow_empty_blocks || l1_hash.is_some();
        assert_eq!(built.executed_block().is_some(), accepted);
        if accepted {
            let block = block.expect("empty-enabled and L1-only blocks must be accepted");
            assert_eq!(block.header.hash_slow(), candidate.hash());
            if let Some(tx_hash) = l1_hash {
                assert_eq!(*block.body.transactions[0].tx_hash(), tx_hash);
            }
            head = BlockInfo { hash: candidate.hash(), number: candidate.number };
        } else {
            assert!(block.is_none(), "empty-disabled slots must be discarded");
        }
        let canonical = node.inner.provider.chain_info()?;
        assert_eq!((canonical.best_number, canonical.best_hash), (head.number, head.hash));
    }
    Ok(())
}
