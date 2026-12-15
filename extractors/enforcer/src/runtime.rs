//! Continuous enforcer event extraction.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use futures_util::future::try_join_all;
use futures_util::stream::FuturesUnordered;
use futures_util::{Stream, StreamExt};
use shared::liveness::Heartbeat;
use shared::nats_subjects::Subject;
use shared::protobuf::enforcer_extractor as events;
use shared::protobuf::event::event::MonitorEvent;
use shared::protobuf::event::{Event, ObservedBlock};
use shared::recorder::Recorder;
use shared::store::{
    CaptureMethod, ExtractorWorker, SidechainInstanceRef, SnapshotConsistency, SnapshotMetadata,
};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tonic::{Status, Streaming};

use crate::backfill;
use crate::config::Args;
use crate::event::envelope;
use crate::proto::mainchain;
use crate::snapshot::{self, InitialSnapshot, record_snapshot};
use crate::state;
use crate::{EnforcerClient, convert};

type EventStream = Streaming<mainchain::SubscribeEventsResponse>;
type SourceFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;
type DeferredBackfill = Pin<Box<dyn Future<Output = BackfillRequest> + Send>>;
type DeferredSidechainActivation = Pin<Box<dyn Future<Output = String> + Send>>;
const NATS_CLIENT_NAME: &str = "bip300-monitor-enforcer-extractor";
const SNAPSHOT_MAX_ATTEMPTS: u32 = 3;
/// Names the writer of every row this extractor records.
const RECORD_SOURCE: &str = "enforcer";

trait StartupSource: Clone + Send {
    type Stream: Send;

    fn active_instances(&mut self) -> SourceFuture<'_, Vec<SidechainInstanceRef>>;
    fn subscribe_events(&mut self, sidechain: u8) -> SourceFuture<'_, Self::Stream>;
    fn current_tip(&mut self) -> SourceFuture<'_, ObservedBlock>;
    fn collect_snapshot<'a>(
        &'a mut self,
        sidechains: &'a [u8],
    ) -> SourceFuture<'a, InitialSnapshot>;
}

impl StartupSource for EnforcerClient {
    type Stream = EventStream;

    fn active_instances(&mut self) -> SourceFuture<'_, Vec<SidechainInstanceRef>> {
        Box::pin(async move {
            let payload = convert::active_sidechains(self.get_sidechains().await?)?;
            state::active_instances(&payload)
                .context("expected an active-sidechains payload while preparing subscriptions")?
        })
    }

    fn subscribe_events(&mut self, sidechain: u8) -> SourceFuture<'_, Self::Stream> {
        Box::pin(EnforcerClient::subscribe_events(self, sidechain))
    }

    fn current_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
        Box::pin(snapshot::current_tip(self))
    }

    fn collect_snapshot<'a>(
        &'a mut self,
        sidechains: &'a [u8],
    ) -> SourceFuture<'a, InitialSnapshot> {
        Box::pin(snapshot::collect_snapshot(self, sidechains))
    }
}

/// Source used when a sidechain becomes active after startup.
trait SidechainActivationSource: Send {
    type Stream: Send;

    fn open_sidechain_stream(&mut self, sidechain: u8) -> SourceFuture<'_, Self::Stream>;
    fn read_activation_tip(&mut self) -> SourceFuture<'_, ObservedBlock>;
}

impl SidechainActivationSource for EnforcerClient {
    type Stream = EventStream;

    fn open_sidechain_stream(&mut self, sidechain: u8) -> SourceFuture<'_, Self::Stream> {
        Box::pin(EnforcerClient::subscribe_events(self, sidechain))
    }

    fn read_activation_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
        Box::pin(snapshot::current_tip(self))
    }
}

/// Source of the mainchain tip, polled independently of any slot.
trait TipSource: Send {
    fn read_tip(&mut self) -> SourceFuture<'_, ObservedBlock>;
}

/// Source used to bracket one BMM auction response with exact tip reads.
trait BmmSource: Send {
    fn revision(&mut self) -> SourceFuture<'_, Option<String>> {
        Box::pin(async { Ok(None) })
    }

    fn current_tip(&mut self) -> SourceFuture<'_, ObservedBlock>;
    fn bmm_requests(
        &mut self,
        parent: Vec<u8>,
    ) -> SourceFuture<'_, mainchain::GetSeenBmmRequestsResponse>;
}

impl BmmSource for EnforcerClient {
    fn revision(&mut self) -> SourceFuture<'_, Option<String>> {
        Box::pin(async { Ok(None) })
    }

    fn current_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
        Box::pin(snapshot::current_tip(self))
    }

    fn bmm_requests(
        &mut self,
        parent: Vec<u8>,
    ) -> SourceFuture<'_, mainchain::GetSeenBmmRequestsResponse> {
        Box::pin(async move { self.get_seen_bmm_requests(hex::encode(parent), None).await })
    }
}

impl TipSource for EnforcerClient {
    fn read_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
        Box::pin(snapshot::current_tip(self))
    }
}

/// Source of the enforcer state that has to be re-read as the tip advances.
trait StateSource: Send {
    fn collect_state<'a>(
        &'a mut self,
        sidechains: &'a [u8],
        discover_new_slots: bool,
    ) -> SourceFuture<'a, state::Reading>;
}

impl StateSource for EnforcerClient {
    fn collect_state<'a>(
        &'a mut self,
        sidechains: &'a [u8],
        discover_new_slots: bool,
    ) -> SourceFuture<'a, state::Reading> {
        Box::pin(state::collect(self, sidechains, discover_new_slots))
    }
}

struct PreparedStartup {
    mainchain_stream: EventStream,
    recorder: Recorder,
    client: EnforcerClient,
    /// Desired slots: either explicitly configured (including currently inactive
    /// ones) or discovered from the active startup snapshot.
    sidechains: Vec<u8>,
    streams: Vec<(u8, EventStream)>,
    snapshot: InitialSnapshot,
    snapshot_metadata: SnapshotMetadata,
}

struct PreparedObservation<S> {
    streams: Vec<(u8, S)>,
    snapshot: InitialSnapshot,
    snapshot_metadata: SnapshotMetadata,
}

#[derive(Clone)]
struct BackfillRequest {
    instance: SidechainInstanceRef,
    target: ObservedBlock,
}

/// Publish an initial snapshot and then monitor every configured sidechain.
pub async fn run(args: Args, mut shutdown_rx: watch::Receiver<bool>) -> Result<()> {
    args.validate()
        .context("validating extractor configuration")?;

    let startup = prepare_startup(&args);
    tokio::pin!(startup);
    let prepared = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            tracing::info!("shutdown requested during extractor startup");
            return Ok(());
        }
        result = &mut startup => result?,
    };

    let PreparedStartup {
        mainchain_stream,
        recorder,
        client,
        sidechains,
        streams,
        snapshot,
        snapshot_metadata,
    } = prepared;
    let terminal_recorder = recorder.clone();
    let outcome: Result<()> = async {
        if snapshot_metadata.consistency == SnapshotConsistency::Changed {
            tracing::warn!(
                attempts = snapshot_metadata.attempts,
                tip_before = %hex::encode(&snapshot_metadata.tip_before.hash),
                snapshot_tip = %hex::encode(&snapshot.anchor.hash),
                tip_after = %hex::encode(&snapshot_metadata.tip_after.hash),
                "mainchain tip changed during every initial snapshot attempt; \
                 the stored snapshot is explicitly marked inconsistent"
            );
        }

        record_snapshot(&recorder, &snapshot, &snapshot_metadata)
            .await
            .context("recording the initial enforcer snapshot")?;
        recorder
            .record_tip_observation(
                &snapshot.anchor,
                None,
                CaptureMethod::Startup,
                SystemTime::now(),
            )
            .await
            .context("recording the initial mainchain tip")?;
        tracing::info!(
            desired_sidechain_count = sidechains.len(),
            "published initial enforcer snapshot"
        );

        if *shutdown_rx.borrow() {
            tracing::info!("shutdown requested after the initial snapshot");
            return Ok(());
        }

        let instances = active_instances_for_slots(&snapshot.state, &sidechains)?;

        // Every slot worker reports the blocks it sees here, so one state worker can
        // re-read the mutable enforcer state once per tip change instead of once per
        // slot. A tip worker reports there too, and it is what keeps the channel
        // open: with no slot resolved there is no slot worker, and a state worker
        // whose senders are all gone stops on its own — which used to end the whole
        // process with a success code and no work done.
        let snapshot_block = snapshot.anchor.hash.clone();
        let (block_tx, block_rx) = watch::channel(snapshot.anchor.hash.clone());
        // This is deliberately separate from `block_tx`: a healthy slot stream can
        // report a block before the poll sees it, but the poll must still notify
        // every other slot so a silently wedged stream cannot hide behind it.
        let (tip_tx, tip_rx) = watch::channel(snapshot.anchor.clone());
        // Lifecycle changes are announced only after the active-sidechains
        // snapshot is durable. The monitor then reads the exact current instances
        // back from Postgres instead of racing a second RPC-derived truth.
        let (sidechain_state_tx, sidechain_state_rx) = watch::channel(0_u64);
        let (backfill_tx, backfill_rx) = mpsc::channel(256);
        for instance in &instances {
            backfill_tx
                .try_send(BackfillRequest {
                    instance: instance.clone(),
                    target: snapshot.anchor.clone(),
                })
                .expect("at most 256 sidechain slots fit in the initial backfill queue");
        }
        let tracker =
            state::Tracker::new(snapshot.state).with_consistency(snapshot_metadata.consistency);

        let mut workers = JoinSet::new();
        workers.spawn(crate::mainchain::monitor(
            client.clone(),
            mainchain_stream,
            recorder.clone(),
            block_tx.clone(),
            tip_tx.clone(),
            shutdown_rx.clone(),
        ));
        workers.spawn(monitor_sidechains(
            streams,
            instances,
            client.clone(),
            recorder.clone(),
            block_tx.clone(),
            backfill_tx,
            sidechains.clone(),
            args.sidechains.is_empty(),
            sidechain_state_rx,
            tip_rx.clone(),
            args.tip_poll_interval(),
            args.stream_stall_timeout(),
            shutdown_rx.clone(),
        ));
        workers.spawn(monitor_tip(
            client.clone(),
            recorder.clone(),
            args.tip_poll_interval(),
            Heartbeat::new(args.liveness_file.clone()),
            block_tx,
            tip_tx,
            shutdown_rx.clone(),
        ));
        workers.spawn(monitor_bmm_requests(
            client.clone(),
            recorder.clone(),
            args.bmm_request_poll_interval(),
            args.bmm_readiness_grace(),
            tip_rx.clone(),
            shutdown_rx.clone(),
        ));
        workers.spawn(monitor_state(
            client.clone(),
            recorder.clone(),
            sidechains,
            args.sidechains.is_empty(),
            tracker,
            snapshot_block,
            block_rx,
            sidechain_state_tx,
            shutdown_rx.clone(),
        ));
        // Live workers are installed before this task. Historical pages are small,
        // persisted without NATS fan-out, and use the same short Postgres critical
        // section as live writes, so catch-up cannot build an unbounded stream
        // buffer or monopolize the record.
        workers.spawn(backfill_sidechains(
            client,
            recorder,
            backfill_rx,
            backfill::Settings {
                page_blocks: args.backfill_page_blocks,
                page_pause: args.backfill_page_pause(),
            },
            args.tip_poll_interval(),
            tip_rx,
            shutdown_rx,
        ));

        supervise_workers(workers).await?;
        tracing::info!("enforcer extractor stopped");
        Ok(())
    }
    .await;

    match outcome {
        Ok(()) => {
            terminal_recorder
                .finish_run("completed", Some("graceful shutdown"))
                .await
                .context("closing the successful extractor run")?;
            Ok(())
        }
        Err(error) => {
            let reason = format!("{error:#}");
            if let Err(finish_error) = terminal_recorder.finish_run("failed", Some(&reason)).await {
                tracing::error!(
                    error = %finish_error,
                    "failed to mark the extractor run as failed"
                );
            }
            Err(error)
        }
    }
}

fn active_instances_for_slots(
    snapshot_state: &[events::EnforcerEvent],
    sidechains: &[u8],
) -> Result<Vec<SidechainInstanceRef>> {
    select_active_instances(active_instances_from_state(snapshot_state)?, sidechains)
}

fn active_instances_from_state(
    snapshot_state: &[events::EnforcerEvent],
) -> Result<Vec<SidechainInstanceRef>> {
    snapshot_state
        .iter()
        .find_map(state::active_instances)
        .context("initial snapshot has no active-sidechains payload")?
}

async fn backfill_sidechains(
    mut client: EnforcerClient,
    recorder: Recorder,
    mut requests: mpsc::Receiver<BackfillRequest>,
    settings: backfill::Settings,
    retry_interval: Duration,
    mut tip_rx: watch::Receiver<ObservedBlock>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let mut requests_open = true;
    let mut tip_updates_open = true;
    let mut activations = BTreeMap::<u8, SidechainInstanceRef>::new();
    let mut pending = BTreeMap::<u8, BackfillRequest>::new();
    let mut deferred = BTreeSet::<String>::new();
    let mut retries = FuturesUnordered::<DeferredBackfill>::new();

    loop {
        if !requests_open && pending.is_empty() && retries.is_empty() {
            return Ok(());
        }

        let (request, deferred_retry) = if let Some((_, request)) = pending.pop_first() {
            (request, false)
        } else {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => return Ok(()),
                request = requests.recv(), if requests_open => match request {
                    Some(request) => (request, false),
                    None => {
                        requests_open = false;
                        continue;
                    }
                },
                request = retries.next(), if !retries.is_empty() => {
                    (request.expect("a non-empty deferred backfill set yields a request"), true)
                }
                changed = tip_rx.changed(), if tip_updates_open => {
                    if changed.is_err() {
                        tip_updates_open = false;
                        continue;
                    }
                    let target = tip_rx.borrow_and_update().clone();
                    queue_tip_reconciliations(&activations, &mut pending, &target);
                    tracing::debug!(
                        target = %hex::encode(&target.hash),
                        sidechain_count = pending.len(),
                        "queued block-history reconciliation after a polled tip change"
                    );
                    continue;
                }
            }
        };

        let sidechain = request.instance.sidechain;
        let instance_id = request.instance.sidechain_instance_id.clone();
        if deferred_retry {
            deferred.remove(&instance_id);
        }

        let current_instance = recorder
            .store()
            .current_sidechain_instance_id(sidechain)
            .await
            .with_context(|| format!("checking active history instance for slot {sidechain}"))?;
        if current_instance.as_deref() != Some(instance_id.as_str()) {
            if activations.get(&sidechain) == Some(&request.instance) {
                activations.remove(&sidechain);
            }
            tracing::info!(
                sidechain,
                instance = %instance_id,
                "discarded history work for an inactive sidechain instance"
            );
            continue;
        }

        activations.insert(sidechain, request.instance.clone());
        // A request for the active instance subsumes another queued target for
        // that same instance: its post-pass tip read reconciles to the newest
        // branch. Never discard a queued replacement-instance request.
        if pending
            .get(&sidechain)
            .is_some_and(|queued| queued.instance == request.instance)
        {
            pending.remove(&sidechain);
        }

        let BackfillRequest {
            instance,
            mut target,
        } = request;
        loop {
            let requested_target = target.clone();
            let outcome = backfill::run(
                &mut client,
                &recorder,
                &instance,
                &target,
                settings,
                shutdown_rx.clone(),
            )
            .await
            .with_context(|| format!("backfilling sidechain {sidechain}"))?;
            match outcome {
                backfill::Outcome::Interrupted { .. } => {
                    tracing::info!(
                        sidechain,
                        "shutdown requested during block history backfill"
                    );
                    return Ok(());
                }
                backfill::Outcome::Superseded { .. } => {
                    activations.remove(&sidechain);
                    break;
                }
                backfill::Outcome::Quarantined { .. } => {
                    tracing::error!(
                        sidechain,
                        "block history is quarantined by conflicting immutable facts; \
                         live capture continues"
                    );
                    recorder
                        .record_worker_failure(
                            ExtractorWorker::BlockHistory,
                            &format!("slot {sidechain}: {}", shared::store::HISTORY_CONFLICT),
                            1,
                        )
                        .await?;
                    break;
                }
                backfill::Outcome::Deferred {
                    target: deferred_target,
                    ..
                } => {
                    tracing::warn!(
                        sidechain,
                        retry_seconds = retry_interval.as_secs(),
                        "block history is incomplete; scheduling a deferred retry"
                    );
                    schedule_backfill_retry(
                        &mut retries,
                        &mut deferred,
                        BackfillRequest {
                            instance: instance.clone(),
                            target: deferred_target,
                        },
                        retry_interval,
                    );
                    break;
                }
                backfill::Outcome::UpToDate {
                    target: reached_target,
                }
                | backfill::Outcome::Completed {
                    target: reached_target,
                    ..
                } => {
                    if reached_target.hash != requested_target.hash {
                        tracing::info!(
                            sidechain,
                            reached_target = %hex::encode(&reached_target.hash),
                            requested_target = %hex::encode(&requested_target.hash),
                            "completed a persisted history target; reconciling from the reached branch"
                        );
                    }
                    target = reached_target;
                }
            }

            let current_instance = recorder
                .store()
                .current_sidechain_instance_id(sidechain)
                .await
                .with_context(|| {
                    format!("rechecking active history instance for slot {sidechain}")
                })?;
            if current_instance.as_deref() != Some(instance.sidechain_instance_id.as_str()) {
                activations.remove(&sidechain);
                break;
            }

            let current_tip = match snapshot::current_tip(&mut client).await {
                Ok(current_tip) => current_tip,
                Err(error) if backfill::retryable_rpc_error(&error) => {
                    tracing::warn!(
                        sidechain,
                        retry_seconds = retry_interval.as_secs(),
                        error = %format!("{error:#}"),
                        "could not reconcile sidechain history with the tip; retrying"
                    );
                    schedule_backfill_retry(
                        &mut retries,
                        &mut deferred,
                        BackfillRequest {
                            instance: instance.clone(),
                            target: target.clone(),
                        },
                        retry_interval,
                    );
                    break;
                }
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("reconciling sidechain {sidechain} history with the tip")
                    });
                }
            };
            if current_tip.hash == target.hash {
                break;
            }
            tracing::info!(
                sidechain,
                previous_target = %hex::encode(&target.hash),
                current_target = %hex::encode(&current_tip.hash),
                "mainchain advanced during backfill; reconciling the remaining gap"
            );
            target = current_tip;
        }
    }
}

fn schedule_backfill_retry(
    retries: &mut FuturesUnordered<DeferredBackfill>,
    deferred: &mut BTreeSet<String>,
    request: BackfillRequest,
    retry_interval: Duration,
) {
    if deferred.insert(request.instance.sidechain_instance_id.clone()) {
        retries.push(defer_backfill(request, retry_interval));
    }
}

fn queue_tip_reconciliations(
    activations: &BTreeMap<u8, SidechainInstanceRef>,
    pending: &mut BTreeMap<u8, BackfillRequest>,
    target: &ObservedBlock,
) {
    for (&sidechain, instance) in activations {
        pending.insert(
            sidechain,
            BackfillRequest {
                instance: instance.clone(),
                target: target.clone(),
            },
        );
    }
}

fn defer_backfill(request: BackfillRequest, retry_interval: Duration) -> DeferredBackfill {
    Box::pin(async move {
        tokio::time::sleep(retry_interval).await;
        request
    })
}

fn select_active_instances(
    active: Vec<SidechainInstanceRef>,
    configured: &[u8],
) -> Result<Vec<SidechainInstanceRef>> {
    let mut selected = BTreeMap::new();
    for instance in active
        .into_iter()
        .filter(|instance| configured.is_empty() || configured.contains(&instance.sidechain))
    {
        if selected.insert(instance.sidechain, instance).is_some() {
            bail!("active-sidechains snapshot contains a duplicate slot");
        }
    }
    Ok(selected.into_values().collect())
}

async fn prepare_stable_observation<C>(
    client: &mut C,
    configured: &[u8],
) -> Result<(Vec<u8>, PreparedObservation<C::Stream>)>
where
    C: StartupSource,
{
    for lifecycle_attempt in 1..=SNAPSHOT_MAX_ATTEMPTS {
        let expected = select_active_instances(
            client
                .active_instances()
                .await
                .context("reading active sidechains before opening subscriptions")?,
            configured,
        )?;
        let sidechains = if configured.is_empty() {
            expected.iter().map(|instance| instance.sidechain).collect()
        } else {
            configured.to_vec()
        };
        let subscription_slots = expected
            .iter()
            .map(|instance| instance.sidechain)
            .collect::<Vec<_>>();
        let observation = prepare_observation(client, &subscription_slots, &sidechains).await?;
        let actual = select_active_instances(
            active_instances_from_state(&observation.snapshot.state)?,
            configured,
        )?;
        if actual == expected {
            if sidechains.is_empty() {
                tracing::warn!(
                    "no sidechain is active and no slot was configured; recording chain state only"
                );
            } else if configured.is_empty() {
                tracing::info!(
                    sidechains = ?sidechains,
                    "discovered the active sidechain slots"
                );
            }
            return Ok((sidechains, observation));
        }
        tracing::debug!(
            lifecycle_attempt,
            "active sidechain identities changed while preparing subscriptions; retrying"
        );
    }
    bail!("active sidechain identities changed during every startup attempt")
}

async fn prepare_startup(args: &Args) -> Result<PreparedStartup> {
    let mut client = EnforcerClient::connect(&args.enforcer_endpoint, args.request_timeout())
        .await
        .context("connecting the enforcer client")?;

    let mainchain_stream = client.subscribe_events(0).await?;
    let revision_before = None;
    let (sidechains, observation) = prepare_stable_observation(&mut client, &args.sidechains)
        .await
        .context("preparing enforcer subscriptions and initial snapshot")?;
    let PreparedObservation {
        streams,
        snapshot,
        mut snapshot_metadata,
    } = observation;
    snapshot_metadata.revision_before = revision_before;
    snapshot_metadata.revision_after = None;
    if snapshot_metadata.revision_before != snapshot_metadata.revision_after {
        snapshot_metadata.consistency = SnapshotConsistency::Changed;
    }
    validate_chain_identity(args, &snapshot).context("validating the enforcer chain identity")?;
    // Opening the recorder creates an extractor_run. Do it only after every
    // fallible, read-only startup probe has succeeded so a failed connection or
    // subscription cannot leave a misleading forever-running run behind.
    let recorder = Recorder::connect_with_manifest(
        &args.postgres,
        &args.nats,
        Subject::Enforcer,
        RECORD_SOURCE,
        NATS_CLIENT_NAME,
        args.dataset_manifest(),
    )
    .await
    .context("connecting the event recorder")?;
    recorder
        .initialize_worker_statuses(&[
            ExtractorWorker::MainchainTip,
            ExtractorWorker::BmmRequests,
            ExtractorWorker::MainchainEvents,
            ExtractorWorker::EnforcerState,
        ])
        .await
        .context("initializing extractor worker status")?;

    Ok(PreparedStartup {
        mainchain_stream,
        recorder,
        client,
        sidechains,
        streams,
        snapshot,
        snapshot_metadata,
    })
}

/// BIP300 parameters the official enforcer reports for one network preset
/// (`lib/types.rs` at the pinned enforcer commit), keyed by `network_id`.
struct NetworkPreset {
    network_id: &'static str,
    activation_height: u32,
    /// Withdrawal max age and inclusion threshold, then used-slot and
    /// unused-slot proposal max age and activation threshold.
    thresholds: [u32; 6],
}

const NETWORK_PRESETS: &[NetworkPreset] = &[
    // eCash mainnet (`--fork ecash`, enforcer v1.0.0). Withdrawals have
    // 12096 blocks to pass 6048 ACKs, and replacing a used slot is held to
    // the same bar; an unused slot needs 1815 of 2016 blocks, as in BIP300.
    NetworkPreset {
        network_id: "mainnet",
        activation_height: 973_728,
        thresholds: [12_096, 6_048, 12_096, 6_048, 2_016, 1_815],
    },
    NetworkPreset {
        network_id: "betanet",
        activation_height: 967_680,
        thresholds: [26_300, 13_150, 26_300, 13_150, 2_016, 1_008],
    },
    NetworkPreset {
        network_id: "alphanet",
        activation_height: 963_648,
        thresholds: [144, 72, 144, 72, 36, 30],
    },
];

fn reported_thresholds(constants: &events::Bip300Constants) -> [u32; 6] {
    [
        constants.withdrawal_bundle_max_age,
        constants.withdrawal_bundle_inclusion_threshold,
        constants.used_sidechain_slot_proposal_max_age,
        constants.used_sidechain_slot_activation_threshold,
        constants.unused_sidechain_slot_proposal_max_age,
        constants.unused_sidechain_slot_activation_threshold,
    ]
}

fn validate_chain_identity(args: &Args, snapshot: &InitialSnapshot) -> Result<()> {
    let chain_info = snapshot
        .constants
        .iter()
        .find_map(|payload| match payload.event.as_ref() {
            Some(events::enforcer_event::Event::ChainInfo(chain_info)) => Some(chain_info),
            _ => None,
        })
        .context("initial snapshot has no chain-info payload")?;
    let constants = chain_info
        .bip300_constants
        .as_ref()
        .context("chain info has no BIP300 constants")?;
    if constants.activation_height != args.activation_height {
        bail!(
            "enforcer BIP300 activation height is {}, expected {}",
            constants.activation_height,
            args.activation_height
        );
    }
    if let Some(expected_name) = args.expected_enforcer_network.as_deref() {
        let expected = mainchain::Network::from_str_name(expected_name)
            .with_context(|| format!("unknown expected enforcer network `{expected_name}`"))?;
        if chain_info.raw_network != expected as i32 {
            let actual = mainchain::Network::try_from(chain_info.raw_network).map_or_else(
                |_| chain_info.raw_network.to_string(),
                |value| value.as_str_name().to_owned(),
            );
            bail!("enforcer network is {actual}, expected {expected_name}");
        }
    }
    match NETWORK_PRESETS
        .iter()
        .find(|preset| preset.network_id == args.network_id)
    {
        Some(preset) => {
            if preset.activation_height != args.activation_height {
                bail!(
                    "network {} activates at {}, but this dataset is locked to {}",
                    preset.network_id,
                    preset.activation_height,
                    args.activation_height
                );
            }
            let reported = reported_thresholds(constants);
            if reported != preset.thresholds {
                bail!(
                    "enforcer BIP300 thresholds {reported:?} are not the {} preset {:?}; \
                     the enforcer is probably running another network preset",
                    preset.network_id,
                    preset.thresholds
                );
            }
        }
        // Production datasets name their network explicitly (`validate_identity`).
        None if args.expected_enforcer_network.is_some() && !args.allow_unknown_network_preset => {
            bail!(
                "network {} has no known enforcer preset to verify; \
                 set BIP300_MONITOR_ALLOW_UNKNOWN_NETWORK_PRESET to accept it unverified",
                args.network_id
            );
        }
        None => {}
    }
    Ok(())
}

async fn prepare_observation<C>(
    client: &mut C,
    subscription_slots: &[u8],
    sidechains: &[u8],
) -> Result<PreparedObservation<C::Stream>>
where
    C: StartupSource,
{
    let subscriptions = subscription_slots.iter().copied().map(|sidechain| {
        let mut subscription_client = client.clone();
        async move {
            let stream = subscription_client
                .subscribe_events(sidechain)
                .await
                .with_context(|| format!("subscribing to sidechain {sidechain} events"))?;
            tracing::info!(sidechain, "opened live enforcer event stream");
            Ok::<_, anyhow::Error>((sidechain, stream))
        }
    });
    let streams = try_join_all(subscriptions)
        .await
        .context("opening all sidechain subscriptions")?;

    let started_at = SystemTime::now();
    let (snapshot, snapshot_metadata) =
        collect_initial_snapshot_attempts(client, sidechains, started_at).await?;

    Ok(PreparedObservation {
        streams,
        snapshot,
        snapshot_metadata,
    })
}

async fn collect_initial_snapshot_attempts<C>(
    client: &mut C,
    sidechains: &[u8],
    started_at: SystemTime,
) -> Result<(InitialSnapshot, SnapshotMetadata)>
where
    C: StartupSource,
{
    for attempts in 1..=SNAPSHOT_MAX_ATTEMPTS {
        let tip_before = client
            .current_tip()
            .await
            .context("reading the mainchain tip before collecting the snapshot")?;
        let snapshot = client
            .collect_snapshot(sidechains)
            .await
            .context("collecting the initial enforcer snapshot")?;
        let tip_after = client
            .current_tip()
            .await
            .context("reading the mainchain tip after collecting the snapshot")?;
        let consistency = if snapshot_tips_are_consistent(
            &tip_before.hash,
            &snapshot.anchor.hash,
            &tip_after.hash,
        ) {
            SnapshotConsistency::TipMatched
        } else {
            SnapshotConsistency::Changed
        };
        if consistency == SnapshotConsistency::TipMatched || attempts == SNAPSHOT_MAX_ATTEMPTS {
            return Ok((
                snapshot,
                SnapshotMetadata {
                    revision_before: None,
                    revision_after: None,
                    started_at,
                    finished_at: SystemTime::now(),
                    tip_before,
                    tip_after,
                    consistency,
                    attempts,
                },
            ));
        }
        tracing::debug!(attempts, "mainchain tip moved during snapshot; retrying");
    }
    unreachable!("the bounded snapshot loop always returns")
}

#[allow(clippy::too_many_arguments)]
async fn monitor_sidechains(
    streams: Vec<(u8, EventStream)>,
    initial_instances: Vec<SidechainInstanceRef>,
    mut client: EnforcerClient,
    recorder: Recorder,
    block_tx: watch::Sender<Vec<u8>>,
    backfill_tx: mpsc::Sender<BackfillRequest>,
    configured_sidechains: Vec<u8>,
    discover_new_slots: bool,
    mut sidechain_state_rx: watch::Receiver<u64>,
    tip_rx: watch::Receiver<ObservedBlock>,
    activation_retry_interval: Duration,
    stream_stall_timeout: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    struct ManagedWorker {
        instance: SidechainInstanceRef,
        stop_tx: watch::Sender<bool>,
    }

    let configured = configured_sidechains.into_iter().collect::<BTreeSet<_>>();
    let initial_instances = initial_instances
        .into_iter()
        .map(|instance| (instance.sidechain, instance))
        .collect::<BTreeMap<_, _>>();
    let mut managed = BTreeMap::<u8, ManagedWorker>::new();
    let mut workers = JoinSet::new();
    let mut deferred_activations = BTreeSet::<String>::new();
    let mut activation_retries = FuturesUnordered::<DeferredSidechainActivation>::new();
    for (sidechain, stream) in streams {
        let instance = initial_instances
            .get(&sidechain)
            .with_context(|| format!("initial stream for sidechain {sidechain} has no instance"))?
            .clone();
        let (stop_tx, stop_rx) = watch::channel(false);
        let worker_instance = instance.clone();
        let worker_recorder = recorder.clone();
        let worker_block_tx = block_tx.clone();
        let worker_tip_rx = current_tip_receiver(tip_rx.clone());
        let worker_shutdown_rx = shutdown_rx.clone();
        workers.spawn(async move {
            let result = monitor_sidechain(
                stream,
                worker_recorder,
                worker_instance.clone(),
                worker_block_tx,
                worker_tip_rx,
                stream_stall_timeout,
                stop_rx,
                worker_shutdown_rx,
            )
            .await;
            (worker_instance, result)
        });
        managed.insert(sidechain, ManagedWorker { instance, stop_tx });
    }

    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                abort_and_drain(&mut workers).await;
                return Ok(());
            }
            result = workers.join_next(), if !workers.is_empty() => {
                match result {
                    Some(Ok((instance, Ok(StreamExit::Stopped)))) => {
                        if managed
                            .get(&instance.sidechain)
                            .is_some_and(|worker| worker.instance == instance)
                        {
                            managed.remove(&instance.sidechain);
                        }
                    }
                    Some(Ok((_, Ok(StreamExit::Shutdown)))) if *shutdown_rx.borrow() => continue,
                    Some(Ok((instance, Ok(StreamExit::Shutdown)))) => {
                        if managed
                            .get(&instance.sidechain)
                            .is_none_or(|worker| worker.instance != instance)
                        {
                            tracing::debug!(
                                sidechain = instance.sidechain,
                                instance = %instance.sidechain_instance_id,
                                "ignored shutdown from a retired sidechain worker"
                            );
                            continue;
                        }
                        abort_and_drain(&mut workers).await;
                        bail!("sidechain {} event worker stopped unexpectedly", instance.sidechain);
                    }
                    Some(Ok((instance, Err(error)))) => {
                        if managed
                            .get(&instance.sidechain)
                            .is_none_or(|worker| worker.instance != instance)
                        {
                            tracing::warn!(
                                sidechain = instance.sidechain,
                                instance = %instance.sidechain_instance_id,
                                error = %format!("{error:#}"),
                                "ignored failure from a retired sidechain worker"
                            );
                            continue;
                        }
                        abort_and_drain(&mut workers).await;
                        return Err(error);
                    }
                    Some(Err(error)) => {
                        abort_and_drain(&mut workers).await;
                        return Err(error).context("joining a sidechain subscription task");
                    }
                    None => {}
                }
            }
            changed = sidechain_state_rx.changed() => {
                if changed.is_err() {
                    abort_and_drain(&mut workers).await;
                    bail!("durable sidechain-state observer stopped unexpectedly");
                }
                sidechain_state_rx.borrow_and_update();
            }
            instance_id = activation_retries.next(), if !activation_retries.is_empty() => {
                let instance_id = instance_id
                    .expect("a non-empty sidechain activation retry set yields an instance");
                deferred_activations.remove(&instance_id);
                tracing::debug!(
                    instance = %instance_id,
                    "retrying observation setup for a newly active sidechain"
                );
            }
        }

        let active_instances = recorder
            .store()
            .current_sidechain_instances()
            .await
            .context("reading the durable active sidechain snapshot")?;

        let active = active_instances
            .into_iter()
            .filter(|instance| discover_new_slots || configured.contains(&instance.sidechain))
            .map(|instance| (instance.sidechain, instance))
            .collect::<BTreeMap<_, _>>();

        let retired = managed
            .iter()
            .filter(|(slot, worker)| active.get(slot) != Some(&worker.instance))
            .map(|(slot, worker)| (*slot, worker.instance.clone(), worker.stop_tx.clone()))
            .collect::<Vec<_>>();
        for (sidechain, instance, stop_tx) in retired {
            let _ = stop_tx.send(true);
            managed.remove(&sidechain);
            tracing::info!(
                sidechain,
                instance = %instance.sidechain_instance_id,
                "stopped observation for an inactive sidechain instance"
            );
        }

        let additions = active
            .into_values()
            .filter(|instance| {
                !managed.contains_key(&instance.sidechain)
                    && !deferred_activations.contains(&instance.sidechain_instance_id)
            })
            .collect::<Vec<_>>();
        for instance in additions {
            let sidechain = instance.sidechain;
            // Subscribe before fixing the backfill target. Any later block is
            // either delivered live or included by the final reconciliation.
            let (stream, target) = match prepare_sidechain_activation(&mut client, sidechain).await
            {
                Ok(prepared) => prepared,
                Err(error) if backfill::retryable_rpc_error(&error) => {
                    schedule_sidechain_activation_retry(
                        &mut activation_retries,
                        &mut deferred_activations,
                        &instance,
                        activation_retry_interval,
                    );
                    tracing::warn!(
                        sidechain,
                        instance = %instance.sidechain_instance_id,
                        retry_seconds = activation_retry_interval.as_secs(),
                        error = %format!("{error:#}"),
                        "could not prepare observation for a newly active sidechain; retrying"
                    );
                    continue;
                }
                Err(error) => return Err(error),
            };
            let (stop_tx, stop_rx) = watch::channel(false);
            let worker_instance = instance.clone();
            let worker_recorder = recorder.clone();
            let worker_block_tx = block_tx.clone();
            let worker_tip_rx = current_tip_receiver(tip_rx.clone());
            let worker_shutdown_rx = shutdown_rx.clone();
            workers.spawn(async move {
                let result = monitor_sidechain(
                    stream,
                    worker_recorder,
                    worker_instance.clone(),
                    worker_block_tx,
                    worker_tip_rx,
                    stream_stall_timeout,
                    stop_rx,
                    worker_shutdown_rx,
                )
                .await;
                (worker_instance, result)
            });
            managed.insert(
                sidechain,
                ManagedWorker {
                    instance: instance.clone(),
                    stop_tx,
                },
            );
            backfill_tx
                .send(BackfillRequest {
                    instance: instance.clone(),
                    target: target.clone(),
                })
                .await
                .context("queueing a newly active sidechain backfill")?;
            tracing::info!(
                sidechain,
                activation_height = instance.activation_height,
                instance = %instance.sidechain_instance_id,
                "started observation and queued full history for a newly active sidechain"
            );
        }
    }
}

async fn prepare_sidechain_activation<S: SidechainActivationSource>(
    source: &mut S,
    sidechain: u8,
) -> Result<(S::Stream, ObservedBlock)> {
    let stream = source
        .open_sidechain_stream(sidechain)
        .await
        .with_context(|| format!("subscribing to newly active sidechain {sidechain}"))?;
    let target = source
        .read_activation_tip()
        .await
        .with_context(|| format!("anchoring newly active sidechain {sidechain}"))?;
    Ok((stream, target))
}

fn schedule_sidechain_activation_retry(
    retries: &mut FuturesUnordered<DeferredSidechainActivation>,
    deferred: &mut BTreeSet<String>,
    instance: &SidechainInstanceRef,
    retry_interval: Duration,
) {
    if deferred.insert(instance.sidechain_instance_id.clone()) {
        let instance_id = instance.sidechain_instance_id.clone();
        retries.push(Box::pin(async move {
            tokio::time::sleep(retry_interval).await;
            instance_id
        }));
    }
}

fn snapshot_tips_are_consistent(tip_before: &[u8], snapshot_tip: &[u8], tip_after: &[u8]) -> bool {
    tip_before == snapshot_tip && snapshot_tip == tip_after
}

fn current_tip_receiver(
    mut tip_rx: watch::Receiver<ObservedBlock>,
) -> watch::Receiver<ObservedBlock> {
    // Receiver::clone copies the parent's last-seen version. A slot discovered
    // minutes later must not inherit tip movements from before its stream was
    // subscribed.
    tip_rx.borrow_and_update();
    tip_rx
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StreamExit {
    Shutdown,
    Stopped,
}

#[allow(clippy::too_many_arguments)]
async fn monitor_sidechain(
    stream: EventStream,
    recorder: Recorder,
    instance: SidechainInstanceRef,
    block_tx: watch::Sender<Vec<u8>>,
    tip_rx: watch::Receiver<ObservedBlock>,
    stream_stall_timeout: Duration,
    mut stop_rx: watch::Receiver<bool>,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<StreamExit> {
    let sidechain = instance.sidechain;
    tracing::info!(sidechain, "started sidechain event worker");

    let forwarding = forward_stream(
        sidechain,
        stream,
        tip_rx,
        stream_stall_timeout,
        shutdown_rx,
        move |event| {
            let recorder = recorder.clone();
            let block_tx = block_tx.clone();
            let instance = instance.clone();
            async move {
                log_published_event(sidechain, &event);
                // Announced only after the record holds the event, so the block that
                // triggers a refresh is always one the record already has. The
                // refresh then anchors itself to the tip it reads, which under fast
                // blocks can be a later one -- see `state::collect`.
                recorder
                    .record_for_instance(event.clone(), &instance)
                    .await
                    .with_context(|| format!("recording a live event for sidechain {sidechain}"))?;
                announce_block(&block_tx, sidechain, &event);
                Ok(())
            }
        },
    );
    tokio::pin!(forwarding);
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut stop_rx) => {
            tracing::info!(sidechain, "stopped inactive sidechain event worker");
            return Ok(StreamExit::Stopped);
        }
        result = &mut forwarding => result?,
    }

    tracing::info!(sidechain, "stopped sidechain event worker");
    Ok(StreamExit::Shutdown)
}

/// Report the block a published live event refers to, so the state worker can
/// refresh. A send failure only means the state worker already stopped, which
/// its own supervision reports; it must not fail the slot worker.
fn announce_block(block_tx: &watch::Sender<Vec<u8>>, sidechain: u8, event: &Event) {
    let Some(anchor) = event.observed_at_block.as_ref() else {
        tracing::warn!(
            sidechain,
            "published a live event without an observation anchor"
        );
        return;
    };
    let _ = block_tx.send(anchor.hash.clone());
}

/// Report every change of the mainchain tip, independently of any slot.
///
/// The live streams already report every block a slot sees, so on the usual path
/// this only confirms what a slot worker just said and the state worker's own
/// deduplication drops it. Its independent tip channel also reconciles every
/// slot's historical coverage and arms the live-stream watchdog. It therefore
/// covers both an empty observation set and a stream that stops delivering
/// without closing.
///
/// A failed read is not fatal. The record is untouched by a poll, and the state
/// worker still has the slot workers: killing the extractor because one unary
/// call timed out would be a worse trade than waiting for the next tick.
async fn monitor_tip(
    client: EnforcerClient,
    recorder: Recorder,
    interval: Duration,
    heartbeat: Heartbeat,
    block_tx: watch::Sender<Vec<u8>>,
    tip_tx: watch::Sender<ObservedBlock>,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    tracing::info!(
        interval_seconds = interval.as_secs(),
        liveness_file = ?heartbeat.path(),
        "started mainchain tip worker"
    );

    let observation_recorder = recorder.clone();
    let error_recorder = recorder;
    announce_tip_changes(
        client,
        interval,
        heartbeat,
        block_tx,
        tip_tx,
        shutdown_rx,
        move |tip, previous, moved, _recovered| {
            let recorder = observation_recorder.clone();
            async move {
                if moved {
                    recorder
                        .record_tip_observation(
                            &tip,
                            previous.as_ref(),
                            CaptureMethod::Poll,
                            SystemTime::now(),
                        )
                        .await
                        .context("recording a polled mainchain tip")?;
                }
                if let Err(error) = recorder
                    .record_worker_success(ExtractorWorker::MainchainTip)
                    .await
                {
                    tracing::warn!(
                        error = %format!("{error:#}"),
                        "could not persist healthy mainchain-tip worker status"
                    );
                }
                Ok(())
            }
        },
        move |message| {
            let recorder = error_recorder.clone();
            async move {
                if let Err(error) = recorder
                    .record_worker_failure(ExtractorWorker::MainchainTip, &message, 1)
                    .await
                {
                    tracing::warn!(
                        error = %format!("{error:#}"),
                        "could not persist the tip-read error in extractor status"
                    );
                }
            }
        },
    )
    .await?;

    tracing::info!("stopped mainchain tip worker");
    Ok(())
}

/// Sample the live, unconfirmed BMM auction independently of block cadence.
///
/// A successful empty response is evidence that the auction was observed and
/// is recorded as such. RPC failures never manufacture an empty snapshot.
async fn monitor_bmm_requests(
    mut client: EnforcerClient,
    recorder: Recorder,
    interval: Duration,
    readiness_grace: Duration,
    mut tip_rx: watch::Receiver<ObservedBlock>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    const DEGRADED_AFTER_FAILURES: u32 = 3;

    tracing::info!(
        interval_seconds = interval.as_secs(),
        "started live BMM request worker"
    );
    let mut consecutive_failures = 0_u32;
    let ready_at = std::time::Instant::now() + readiness_grace;
    loop {
        match collect_bmm_sample(&mut client, SNAPSHOT_MAX_ATTEMPTS).await {
            Ok((payload, mut metadata)) => {
                metadata.consistency =
                    bmm_consistency(metadata.consistency, std::time::Instant::now(), ready_at);
                let event = envelope(payload, metadata.tip_before.clone())?;
                recorder
                    .record_snapshot_batch(vec![event], CaptureMethod::Poll, &metadata)
                    .await
                    .context("recording a live BMM request snapshot")?;
                if let Err(error) = recorder
                    .record_worker_success(ExtractorWorker::BmmRequests)
                    .await
                {
                    tracing::warn!(
                        error = %format!("{error:#}"),
                        "could not persist healthy BMM polling status"
                    );
                }
                consecutive_failures = 0;
            }
            Err(error) => {
                // RPC and conversion failures are isolated to this worker. No
                // empty auction is fabricated; durable worker health makes a
                // persistent malformed response fail verification after the
                // degradation threshold without discarding unrelated history.
                consecutive_failures = consecutive_failures.saturating_add(1);
                let message = format!("live BMM request poll failed: {error:#}");
                if let Err(status_error) = recorder
                    .record_worker_failure(
                        ExtractorWorker::BmmRequests,
                        &message,
                        DEGRADED_AFTER_FAILURES,
                    )
                    .await
                {
                    tracing::warn!(
                        error = %format!("{status_error:#}"),
                        "could not persist degraded BMM polling status"
                    );
                }
                tracing::warn!(
                    consecutive_failures,
                    error = %format!("{error:#}"),
                    "could not sample live BMM requests; retrying"
                );
            }
        }

        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                tracing::info!("stopped live BMM request worker");
                return Ok(());
            }
            changed = tip_rx.changed() => {
                if changed.is_err() {
                    bail!("mainchain tip observer stopped while BMM polling was running");
                }
                tip_rx.borrow_and_update();
            }
            () = tokio::time::sleep(interval) => {}
        }
    }
}

/// A sample taken before the readiness window ends may describe a mempool the
/// enforcer is still reloading. It is kept as evidence, but never as a complete
/// auction.
fn bmm_consistency(
    sampled: SnapshotConsistency,
    now: std::time::Instant,
    ready_at: std::time::Instant,
) -> SnapshotConsistency {
    if now < ready_at && sampled == SnapshotConsistency::TipMatched {
        SnapshotConsistency::Unknown
    } else {
        sampled
    }
}

async fn collect_bmm_sample<S: BmmSource>(
    source: &mut S,
    max_attempts: u32,
) -> Result<(events::EnforcerEvent, SnapshotMetadata)> {
    let started_at = SystemTime::now();
    for attempts in 1..=max_attempts {
        let revision_before = source.revision().await?;
        let tip_before = source
            .current_tip()
            .await
            .context("reading the mainchain tip before sampling BMM requests")?;
        let response = source
            .bmm_requests(tip_before.hash.clone())
            .await
            .context("sampling live BMM requests")?;
        let tip_after = source
            .current_tip()
            .await
            .context("reading the mainchain tip after sampling BMM requests")?;
        let revision_after = source.revision().await?;
        if tip_before.hash == tip_after.hash && revision_before == revision_after {
            let payload = convert::bmm_requests(tip_before.hash.clone(), response)
                .context("converting live BMM requests")?;
            return Ok((
                payload,
                SnapshotMetadata {
                    revision_before,
                    revision_after,
                    started_at,
                    finished_at: SystemTime::now(),
                    tip_before,
                    tip_after,
                    consistency: SnapshotConsistency::TipMatched,
                    attempts,
                },
            ));
        }
        tracing::debug!(
            attempts,
            tip_before = %hex::encode(&tip_before.hash),
            tip_after = %hex::encode(&tip_after.hash),
            "mainchain tip moved while sampling BMM requests; discarding the response"
        );
    }
    bail!("mainchain tip changed during every BMM snapshot attempt")
}

/// Announce `tip` unless another worker moved the channel past `previous`, the
/// tip this caller compared against, while it was recording its own reading.
///
/// The poll and the global stream both announce here. A second announcement of
/// one block reaches the slot workers with no event left to arrive, and a late
/// one would put an older tip back. A newer tip dropped here is announced by the
/// next poll.
pub(crate) fn announce_tip(
    tip_tx: &watch::Sender<ObservedBlock>,
    previous: &ObservedBlock,
    tip: ObservedBlock,
) {
    tip_tx.send_if_modified(|current| {
        if current != previous || *current == tip {
            return false;
        }
        *current = tip;
        true
    });
}

#[allow(clippy::too_many_arguments)]
async fn announce_tip_changes<S, O, F, E, EF>(
    mut source: S,
    interval: Duration,
    heartbeat: Heartbeat,
    block_tx: watch::Sender<Vec<u8>>,
    tip_tx: watch::Sender<ObservedBlock>,
    mut shutdown_rx: watch::Receiver<bool>,
    mut observe: O,
    mut report_error: E,
) -> Result<()>
where
    S: TipSource,
    O: FnMut(ObservedBlock, Option<ObservedBlock>, bool, bool) -> F,
    F: Future<Output = Result<()>>,
    E: FnMut(String) -> EF,
    EF: Future<Output = ()>,
{
    let mut read_failed = false;
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => return Ok(()),
            () = tokio::time::sleep(interval) => {}
        }

        match source.read_tip().await {
            Ok(tip) => {
                let previous = tip_tx.borrow().clone();
                let moved = previous.hash != tip.hash;
                let recovered = std::mem::take(&mut read_failed);
                let observed_previous = moved.then(|| previous.clone());
                observe(tip.clone(), observed_previous, moved, recovered).await?;

                // A read that succeeded is the proof the healthcheck wants: the
                // process is scheduling and the enforcer is answering. A tip
                // that has not moved still counts, because a quiet chain is not
                // an unhealthy extractor.
                heartbeat.beat();

                // Only a move is reported. Re-announcing the same hash would
                // still mark the channel changed, and the state worker would
                // wake once per tick for nothing.
                if moved {
                    announce_tip(&tip_tx, &previous, tip.clone());
                }
                if *block_tx.borrow() != tip.hash {
                    tracing::debug!(
                        block_hash = %hex::encode(&tip.hash),
                        height = ?tip.height,
                        "the mainchain tip moved"
                    );
                    // A send failure only means the state worker already
                    // stopped, which its own supervision reports.
                    let _ = block_tx.send(tip.hash);
                }
            }
            Err(error) => {
                let message = format!("{error:#}");
                if !read_failed {
                    report_error(message.clone()).await;
                }
                read_failed = true;
                tracing::warn!(
                    error = %message,
                    "could not read the mainchain tip; retrying on the next tick"
                );
            }
        }
    }
}

/// Re-read the mutable enforcer state on every tip change and publish what
/// changed.
#[allow(clippy::too_many_arguments)]
async fn monitor_state(
    client: EnforcerClient,
    recorder: Recorder,
    sidechains: Vec<u8>,
    discover_new_slots: bool,
    tracker: state::Tracker,
    snapshot_block: Vec<u8>,
    block_rx: watch::Receiver<Vec<u8>>,
    sidechain_state_tx: watch::Sender<u64>,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    tracing::info!("started enforcer state worker");
    let health_recorder = recorder.clone();
    // The startup snapshot this worker continues from was a successful read.
    recorder
        .record_worker_success(ExtractorWorker::EnforcerState)
        .await?;

    refresh_on_new_blocks(
        client,
        sidechains,
        discover_new_slots,
        tracker,
        snapshot_block,
        block_rx,
        shutdown_rx,
        move |anchor: ObservedBlock,
              publication: state::Publication,
              metadata: SnapshotMetadata| {
            let recorder = recorder.clone();
            let sidechain_state_tx = sidechain_state_tx.clone();
            async move {
                let published = publication.payloads.len();
                let active_sidechains_changed = publication.active_sidechains_changed();
                let events = publication
                    .payloads
                    .into_iter()
                    .map(|payload| {
                        log_state_event(&payload);
                        envelope(payload, anchor.clone())
                    })
                    .collect::<Result<Vec<_>>>()?;
                recorder
                    .record_snapshot_batch(events, CaptureMethod::Poll, &metadata)
                    .await
                    .context("recording refreshed enforcer state")?;
                if active_sidechains_changed
                    && metadata.consistency == SnapshotConsistency::TipMatched
                {
                    sidechain_state_tx.send_modify(|version| {
                        *version = version.wrapping_add(1);
                    });
                }
                tracing::info!(published, "published refreshed enforcer state");
                Ok(())
            }
        },
        |failure: Option<String>| {
            let recorder = health_recorder.clone();
            async move {
                match failure {
                    Some(error) => {
                        tracing::warn!(%error, "enforcer state read failed; retrying");
                        recorder
                            .record_worker_failure(ExtractorWorker::EnforcerState, &error, 1)
                            .await
                            .map(|_| ())
                    }
                    None => {
                        recorder
                            .record_worker_success(ExtractorWorker::EnforcerState)
                            .await
                    }
                }
            }
        },
    )
    .await?;

    tracing::info!("stopped enforcer state worker");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn refresh_on_new_blocks<S, P, F, H, G>(
    mut source: S,
    sidechains: Vec<u8>,
    discover_new_slots: bool,
    mut tracker: state::Tracker,
    snapshot_block: Vec<u8>,
    mut block_rx: watch::Receiver<Vec<u8>>,
    mut shutdown_rx: watch::Receiver<bool>,
    mut publish: P,
    mut health: H,
) -> Result<()>
where
    S: StateSource,
    P: FnMut(ObservedBlock, state::Publication, SnapshotMetadata) -> F,
    F: Future<Output = Result<()>>,
    // `Some(error)` for a failed read, `None` for a successful one.
    H: FnMut(Option<String>) -> G,
    G: Future<Output = Result<()>>,
{
    // The block the initial snapshot describes. It is taken as an argument
    // rather than read from the channel because a slot worker can report a newer
    // block before this worker first polls, and reading the channel here would
    // silently mark that block as already refreshed. Later values are whatever
    // block a slot worker last published an event for, which during a reorg is
    // the disconnected block rather than a tip.
    let mut refreshed_at = snapshot_block;
    // A failed read is recorded and retried; the official API failing for a
    // moment must not end every other worker of the extractor.
    let mut read_failed = false;

    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => return Ok(()),
            () = tokio::time::sleep(Duration::from_secs(30)), if tracker.needs_retry() || read_failed => {},
            result = block_rx.changed() => {
                if result.is_err() {
                    // Nothing holds a sender any more, so no further tip change
                    // can arrive. In the running extractor the tip worker keeps
                    // one open for as long as the process lives, so this is
                    // reached only once every reporter is already gone.
                    return Ok(());
                }
            }
        }

        let block = block_rx.borrow_and_update().clone();
        // Each configured slot reports the same mainchain block, and startup can
        // replay the snapshot tip. Only the first report of a block refreshes.
        if block == refreshed_at && !tracker.needs_retry() && !read_failed {
            continue;
        }

        for attempt in 1..=SNAPSHOT_MAX_ATTEMPTS {
            let reading = match source
                .collect_state(&sidechains, discover_new_slots)
                .await
                .with_context(|| {
                    format!("refreshing enforcer state at block {}", hex::encode(&block))
                }) {
                Ok(reading) => reading,
                Err(error) => {
                    read_failed = true;
                    health(Some(format!("{error:#}"))).await?;
                    break;
                }
            };
            read_failed = false;
            health(None).await?;
            refreshed_at = block.clone();
            let mut metadata = reading.metadata;
            metadata.attempts = attempt;
            let publication = tracker.take_observation(reading.payloads, metadata.consistency)?;
            publish(reading.anchor, publication, metadata)
                .await
                .context("publishing refreshed enforcer state")?;
            if !tracker.needs_retry() {
                break;
            }
        }
    }
}

async fn forward_stream<S, P, F>(
    sidechain: u8,
    mut stream: S,
    mut tip_rx: watch::Receiver<ObservedBlock>,
    stall_timeout: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
    mut publish: P,
) -> Result<()>
where
    S: Stream<Item = Result<mainchain::SubscribeEventsResponse, Status>> + Unpin,
    P: FnMut(Event) -> F,
    F: Future<Output = Result<()>>,
{
    let mut live_events = 0_u64;
    let mut checked_live_events = 0_u64;
    let mut connected_hash: Option<Vec<u8>> = None;
    let mut stalled_tip = None;
    let mut stall_deadline = None;

    loop {
        let response = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => return Ok(()),
            changed = tip_rx.changed() => {
                if changed.is_err() {
                    bail!("mainchain tip observer stopped while sidechain {sidechain} was running");
                }

                let tip = tip_rx.borrow_and_update().clone();
                // The stream can run ahead of the tip channel, so a tip it has
                // already delivered leaves no event to wait for.
                let delivered = connected_hash.as_ref() == Some(&tip.hash);
                if live_events == checked_live_events && !delivered {
                    stalled_tip = Some(tip);
                    stall_deadline.get_or_insert_with(|| Instant::now() + stall_timeout);
                } else {
                    // This block was delivered, or at least one durable live
                    // event arrived since the previous announced tip. The
                    // independent historical reconciliation verifies the
                    // complete range, so activity is enough here; requiring a
                    // matching hash would falsely fail on a pure disconnect,
                    // whose event does not name the resulting tip.
                    stalled_tip = None;
                    stall_deadline = None;
                }
                checked_live_events = live_events;
                continue;
            }
            () = wait_for_stream_stall(stall_deadline) => {
                let tip = stalled_tip
                    .as_ref()
                    .expect("a stream stall deadline has an observed tip");
                bail!(
                    "sidechain {sidechain} event stream delivered no event for {stall_timeout:?} after the mainchain tip advanced to {}",
                    hex::encode(&tip.hash)
                );
            }
            response = stream.next() => {
                match response {
                    Some(Ok(response)) => response,
                    Some(Err(error)) => {
                        return Err(error).with_context(|| {
                            format!("receiving a live event for sidechain {sidechain}")
                        });
                    }
                    None => {
                        bail!("sidechain {sidechain} event stream ended unexpectedly");
                    }
                }
            }
        };

        let payload = convert::subscription_event(sidechain, response)
            .with_context(|| format!("converting a live event for sidechain {sidechain}"))?;
        let anchor = state::block_anchor(&payload)
            .with_context(|| format!("anchoring a live event for sidechain {sidechain}"))?;
        let connected = matches!(
            payload.event,
            Some(events::enforcer_event::Event::BlockConnected(_))
        )
        .then(|| anchor.hash.clone());
        let event = envelope(payload, anchor)?;
        publish(event)
            .await
            .with_context(|| format!("forwarding a live event for sidechain {sidechain}"))?;
        live_events = live_events.saturating_add(1);
        connected_hash = connected;
        stalled_tip = None;
        stall_deadline = None;
    }
}

async fn wait_for_stream_stall(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown_rx.borrow() {
            return;
        }
        if shutdown_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn supervise_workers(mut workers: JoinSet<Result<()>>) -> Result<()> {
    while let Some(result) = workers.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                abort_and_drain(&mut workers).await;
                return Err(error);
            }
            Err(error) => {
                abort_and_drain(&mut workers).await;
                return Err(error).context("joining a sidechain subscription task");
            }
        }
    }
    Ok(())
}

async fn abort_and_drain<T: 'static>(workers: &mut JoinSet<T>) {
    workers.abort_all();
    while workers.join_next().await.is_some() {}
}

fn enforcer_payload(event: &Event) -> Result<&events::EnforcerEvent> {
    match event.monitor_event.as_ref() {
        Some(MonitorEvent::Enforcer(payload)) => Ok(payload),
        _ => bail!("event envelope does not contain an enforcer event"),
    }
}

fn log_state_event(payload: &events::EnforcerEvent) {
    match payload.event.as_ref() {
        Some(events::enforcer_event::Event::SidechainProposals(proposals)) => {
            tracing::debug!(
                event = "sidechain_proposals",
                proposal_count = proposals.proposals.len(),
                "refreshed enforcer state changed"
            );
        }
        Some(events::enforcer_event::Event::ActiveSidechains(sidechains)) => {
            tracing::debug!(
                event = "active_sidechains",
                sidechain_count = sidechains.sidechains.len(),
                "refreshed enforcer state changed"
            );
        }
        Some(events::enforcer_event::Event::Ctip(ctip)) => {
            tracing::debug!(
                event = "ctip",
                sidechain = ctip.sidechain_number,
                present = ctip.ctip.is_some(),
                "refreshed enforcer state changed"
            );
        }
        Some(events::enforcer_event::Event::WithdrawalBundleProposals(proposals)) => {
            tracing::debug!(
                event = "withdrawal_bundle_proposals",
                sidechain = proposals.sidechain_number,
                proposal_count = proposals.proposals.len(),
                "refreshed enforcer state changed"
            );
        }
        _ => {
            tracing::warn!("refreshed an unexpected enforcer state payload");
        }
    }
}

fn log_published_event(sidechain: u8, event: &Event) {
    let Ok(event) = enforcer_payload(event) else {
        tracing::warn!(
            sidechain,
            "published a live event with an unexpected envelope"
        );
        return;
    };

    match event.event.as_ref() {
        Some(events::enforcer_event::Event::BlockConnected(block)) => {
            if let Some(header) = block.header.as_ref() {
                tracing::info!(
                    event = "block_connected",
                    sidechain,
                    height = header.height,
                    block_hash = %hex::encode(&header.hash),
                    "published live enforcer event"
                );
            } else {
                tracing::warn!(
                    event = "block_connected",
                    sidechain,
                    "published a connected-block event without a header"
                );
            }
        }
        Some(events::enforcer_event::Event::BlockDisconnected(block)) => {
            tracing::info!(
                event = "block_disconnected",
                sidechain,
                block_hash = %hex::encode(&block.block_hash),
                "published live enforcer event"
            );
        }
        _ => {
            tracing::warn!(
                sidechain,
                "published an unexpected live enforcer event type"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, VecDeque};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime};

    use anyhow::{Context as _, anyhow};
    use clap::Parser as _;
    use futures_util::{StreamExt, stream};
    use shared::protobuf::enforcer_extractor as events;
    use shared::protobuf::event::event::MonitorEvent;
    use shared::store::{SidechainInstanceRef, SnapshotConsistency, SnapshotMetadata};
    use tokio::sync::{Notify, watch};
    use tokio::time::timeout;

    use super::{
        BackfillRequest, BmmSource, Heartbeat, SidechainActivationSource, SourceFuture,
        StartupSource, StateSource, TipSource, active_instances_for_slots, announce_tip_changes,
        bmm_consistency, collect_bmm_sample, current_tip_receiver, forward_stream,
        prepare_observation, prepare_sidechain_activation, prepare_stable_observation,
        queue_tip_reconciliations, refresh_on_new_blocks, schedule_backfill_retry,
        schedule_sidechain_activation_retry, snapshot_tips_are_consistent, supervise_workers,
        validate_chain_identity,
    };
    use crate::proto::{common, mainchain};
    use crate::snapshot::InitialSnapshot;
    use crate::state;
    use shared::protobuf::event::ObservedBlock;

    fn reverse_hex(byte: u8) -> Option<common::ReverseHex> {
        Some(common::ReverseHex {
            hex: Some(hex::encode([byte; 32])),
        })
    }

    fn consensus_hex(bytes: &[u8]) -> Option<common::ConsensusHex> {
        Some(common::ConsensusHex {
            hex: Some(hex::encode(bytes)),
        })
    }

    fn observed_tip(byte: u8) -> ObservedBlock {
        ObservedBlock::at_height(vec![byte; 32], 996_259)
    }

    fn chain_identity_snapshot(
        network: mainchain::Network,
        activation_height: u32,
    ) -> InitialSnapshot {
        thresholds_snapshot(
            network,
            activation_height,
            [26_300, 13_150, 26_300, 13_150, 2_016, 1_008],
        )
    }

    fn thresholds_snapshot(
        network: mainchain::Network,
        activation_height: u32,
        thresholds: [u32; 6],
    ) -> InitialSnapshot {
        let [
            withdrawal_bundle_max_age,
            withdrawal_bundle_inclusion_threshold,
            used_sidechain_slot_proposal_max_age,
            used_sidechain_slot_activation_threshold,
            unused_sidechain_slot_proposal_max_age,
            unused_sidechain_slot_activation_threshold,
        ] = thresholds;
        InitialSnapshot {
            constants: vec![events::EnforcerEvent {
                event: Some(events::enforcer_event::Event::ChainInfo(
                    events::ChainInfo {
                        network: events::Network::Mainnet as i32,
                        bip300_constants: Some(events::Bip300Constants {
                            withdrawal_bundle_max_age,
                            withdrawal_bundle_inclusion_threshold,
                            used_sidechain_slot_proposal_max_age,
                            used_sidechain_slot_activation_threshold,
                            unused_sidechain_slot_proposal_max_age,
                            unused_sidechain_slot_activation_threshold,
                            activation_height,
                        }),
                        raw_network: network as i32,
                    },
                )),
            }],
            state: Vec::new(),
            anchor: observed_tip(0x11),
        }
    }

    #[test]
    fn startup_chain_identity_must_match_the_locked_network_and_activation() {
        let mut args = crate::config::Args::try_parse_from(["enforcer-extractor"]).unwrap();
        args.network_id = "betanet".to_owned();
        args.activation_height = 967_680;
        args.expected_enforcer_network = Some("NETWORK_MAINNET".to_owned());
        validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Mainnet, 967_680),
        )
        .expect("matching chain identity");

        let wrong_height = validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Mainnet, 967_681),
        )
        .expect_err("activation mismatch");
        assert!(wrong_height.to_string().contains("activation height"));

        let wrong_network = validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Regtest, 967_680),
        )
        .expect_err("network mismatch");
        assert!(wrong_network.to_string().contains("NETWORK_REGTEST"));

        // Both forks report NETWORK_MAINNET: only the thresholds tell an
        // alphanet-preset enforcer apart at a betanet activation height.
        let wrong_preset = validate_chain_identity(
            &args,
            &thresholds_snapshot(
                mainchain::Network::Mainnet,
                967_680,
                [144, 72, 144, 72, 36, 30],
            ),
        )
        .expect_err("preset mismatch");
        assert!(wrong_preset.to_string().contains("betanet preset"));

        const MAINNET_THRESHOLDS: [u32; 6] = [12_096, 6_048, 12_096, 6_048, 2_016, 1_815];
        args.network_id = "mainnet".to_owned();
        args.activation_height = 973_728;
        validate_chain_identity(
            &args,
            &thresholds_snapshot(mainchain::Network::Mainnet, 973_728, MAINNET_THRESHOLDS),
        )
        .expect("matching mainnet identity");

        let betanet_enforcer = validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Mainnet, 973_728),
        )
        .expect_err("a betanet-preset enforcer at the mainnet activation height");
        assert!(betanet_enforcer.to_string().contains("mainnet preset"));

        // Enforcers before v1.0.0 (d9d9ba8 included) gave eCash mainnet
        // Bitcoin's withdrawal thresholds; only those tell them apart.
        let pre_v1_enforcer = validate_chain_identity(
            &args,
            &thresholds_snapshot(
                mainchain::Network::Mainnet,
                973_728,
                [26_300, 13_150, 26_300, 13_150, 2_016, 1_815],
            ),
        )
        .expect_err("a pre-v1.0.0 enforcer at the mainnet activation height");
        assert!(pre_v1_enforcer.to_string().contains("mainnet preset"));

        args.activation_height = 967_680;
        let wrong_lock = validate_chain_identity(
            &args,
            &thresholds_snapshot(mainchain::Network::Mainnet, 967_680, MAINNET_THRESHOLDS),
        )
        .expect_err("mainnet locked to betanet's activation height");
        assert!(
            wrong_lock
                .to_string()
                .contains("network mainnet activates at 973728")
        );

        args.network_id = "gammanet".to_owned();
        let unknown = validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Mainnet, 967_680),
        )
        .expect_err("an unverifiable production network");
        assert!(unknown.to_string().contains("no known enforcer preset"));
        args.allow_unknown_network_preset = true;
        validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Mainnet, 967_680),
        )
        .expect("explicitly accepted unknown preset");
    }

    #[test]
    fn development_identity_still_requires_the_reported_activation_height() {
        let args = crate::config::Args::try_parse_from(["enforcer-extractor"]).unwrap();
        validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Regtest, 0),
        )
        .expect("the unpinned regtest default activates from genesis");

        let error = validate_chain_identity(
            &args,
            &chain_identity_snapshot(mainchain::Network::Regtest, 10),
        )
        .expect_err("development must not silently use the wrong history floor");
        assert!(error.to_string().contains("activation height"));
    }

    struct FakeSidechainActivationSource {
        calls: Arc<Mutex<Vec<String>>>,
        subscriptions: Arc<Mutex<VecDeque<std::result::Result<(), tonic::Status>>>>,
        tips: Arc<Mutex<VecDeque<std::result::Result<ObservedBlock, tonic::Status>>>>,
    }

    impl SidechainActivationSource for FakeSidechainActivationSource {
        type Stream = ();

        fn open_sidechain_stream(&mut self, sidechain: u8) -> SourceFuture<'_, Self::Stream> {
            let calls = Arc::clone(&self.calls);
            let subscriptions = Arc::clone(&self.subscriptions);
            Box::pin(async move {
                calls
                    .lock()
                    .expect("activation call lock")
                    .push(format!("subscribe:{sidechain}"));
                subscriptions
                    .lock()
                    .expect("activation subscription lock")
                    .pop_front()
                    .context("configured activation subscription")?
                    .map_err(anyhow::Error::new)
            })
        }

        fn read_activation_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
            let calls = Arc::clone(&self.calls);
            let tips = Arc::clone(&self.tips);
            Box::pin(async move {
                calls
                    .lock()
                    .expect("activation call lock")
                    .push("tip".to_owned());
                tips.lock()
                    .expect("activation tip lock")
                    .pop_front()
                    .context("configured activation tip")?
                    .map_err(anyhow::Error::new)
            })
        }
    }

    fn fake_activation_source(
        subscription: std::result::Result<(), tonic::Status>,
        tip: Option<std::result::Result<ObservedBlock, tonic::Status>>,
    ) -> FakeSidechainActivationSource {
        FakeSidechainActivationSource {
            calls: Arc::new(Mutex::new(Vec::new())),
            subscriptions: Arc::new(Mutex::new(VecDeque::from([subscription]))),
            tips: Arc::new(Mutex::new(tip.into_iter().collect())),
        }
    }

    #[tokio::test]
    async fn dynamic_sidechain_setup_classifies_transient_rpc_failures_for_retry() {
        let mut subscribe_failure =
            fake_activation_source(Err(tonic::Status::unavailable("enforcer restarting")), None);
        let error = prepare_sidechain_activation(&mut subscribe_failure, 9)
            .await
            .expect_err("transient subscription failure");
        assert!(crate::backfill::retryable_rpc_error(&error));
        assert_eq!(
            *subscribe_failure.calls.lock().unwrap(),
            vec!["subscribe:9"]
        );

        let mut tip_failure = fake_activation_source(
            Ok(()),
            Some(Err(tonic::Status::deadline_exceeded("tip busy"))),
        );
        let error = prepare_sidechain_activation(&mut tip_failure, 98)
            .await
            .expect_err("transient tip failure");
        assert!(crate::backfill::retryable_rpc_error(&error));
        assert_eq!(
            *tip_failure.calls.lock().unwrap(),
            vec!["subscribe:98", "tip"]
        );

        let mut permanent = fake_activation_source(
            Err(tonic::Status::unimplemented("subscription unsupported")),
            None,
        );
        let error = prepare_sidechain_activation(&mut permanent, 130)
            .await
            .expect_err("permanent subscription failure");
        assert!(!crate::backfill::retryable_rpc_error(&error));
    }

    #[tokio::test]
    async fn dynamic_sidechain_retries_are_deduplicated_by_instance() {
        let mut retries = futures_util::stream::FuturesUnordered::new();
        let mut deferred = BTreeSet::new();
        let sidechain = instance(9, 987_402);

        schedule_sidechain_activation_retry(
            &mut retries,
            &mut deferred,
            &sidechain,
            Duration::ZERO,
        );
        schedule_sidechain_activation_retry(
            &mut retries,
            &mut deferred,
            &sidechain,
            Duration::ZERO,
        );

        assert_eq!(retries.len(), 1);
        assert_eq!(
            deferred,
            BTreeSet::from([sidechain.sidechain_instance_id.clone()])
        );
        assert_eq!(
            retries.next().await.unwrap(),
            sidechain.sidechain_instance_id
        );
    }

    struct FakeBmmSource {
        tips: Arc<Mutex<VecDeque<ObservedBlock>>>,
        parents: Arc<Mutex<Vec<Vec<u8>>>>,
        responses: Arc<Mutex<VecDeque<mainchain::GetSeenBmmRequestsResponse>>>,
    }

    impl BmmSource for FakeBmmSource {
        fn current_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
            let tips = Arc::clone(&self.tips);
            Box::pin(async move {
                tips.lock()
                    .expect("BMM tip lock")
                    .pop_front()
                    .context("configured BMM tip")
            })
        }

        fn bmm_requests(
            &mut self,
            parent: Vec<u8>,
        ) -> SourceFuture<'_, mainchain::GetSeenBmmRequestsResponse> {
            let parents = Arc::clone(&self.parents);
            let responses = Arc::clone(&self.responses);
            Box::pin(async move {
                parents.lock().expect("BMM parent lock").push(parent);
                responses
                    .lock()
                    .expect("BMM response lock")
                    .pop_front()
                    .context("configured BMM response")
            })
        }
    }

    fn fake_bmm_source(tips: &[u8], response_count: usize) -> FakeBmmSource {
        FakeBmmSource {
            tips: Arc::new(Mutex::new(tips.iter().copied().map(observed_tip).collect())),
            parents: Arc::new(Mutex::new(Vec::new())),
            responses: Arc::new(Mutex::new(
                std::iter::repeat_with(|| mainchain::GetSeenBmmRequestsResponse {
                    requests: vec![],
                })
                .take(response_count)
                .collect(),
            )),
        }
    }

    #[test]
    fn bmm_samples_before_readiness_are_not_complete_auctions() {
        let start = std::time::Instant::now();
        let ready_at = start + Duration::from_secs(120);
        assert_eq!(
            bmm_consistency(SnapshotConsistency::TipMatched, start, ready_at),
            SnapshotConsistency::Unknown
        );
        assert_eq!(
            bmm_consistency(SnapshotConsistency::TipMatched, ready_at, ready_at),
            SnapshotConsistency::TipMatched
        );
        assert_eq!(
            bmm_consistency(SnapshotConsistency::Changed, start, ready_at),
            SnapshotConsistency::Changed
        );
    }

    #[tokio::test]
    async fn bmm_samples_are_persistable_only_for_one_stable_parent() {
        let mut source = fake_bmm_source(&[0x11, 0x11], 1);
        let (payload, metadata) = collect_bmm_sample(&mut source, 3)
            .await
            .expect("stable BMM sample");
        assert_eq!(metadata.consistency, SnapshotConsistency::TipMatched);
        assert_eq!(metadata.attempts, 1);
        assert_eq!(metadata.tip_before.hash, vec![0x11; 32]);
        let events::enforcer_event::Event::BmmRequests(snapshot) =
            payload.event.expect("BMM payload")
        else {
            panic!("expected BMM snapshot")
        };
        assert_eq!(snapshot.previous_mainchain_block_hash, vec![0x11; 32]);
    }

    #[tokio::test]
    async fn bmm_samples_discard_a_response_when_the_parent_moves() {
        let mut source = fake_bmm_source(&[0x11, 0x22, 0x22, 0x22], 2);
        let parents = Arc::clone(&source.parents);
        let (payload, metadata) = collect_bmm_sample(&mut source, 3)
            .await
            .expect("second BMM parent is stable");
        assert_eq!(metadata.attempts, 2);
        assert_eq!(metadata.tip_before.hash, vec![0x22; 32]);
        assert_eq!(
            *parents.lock().expect("BMM parent lock"),
            vec![vec![0x11; 32], vec![0x22; 32]]
        );
        let events::enforcer_event::Event::BmmRequests(snapshot) =
            payload.event.expect("BMM payload")
        else {
            panic!("expected BMM snapshot")
        };
        assert_eq!(snapshot.previous_mainchain_block_hash, vec![0x22; 32]);
    }

    #[tokio::test]
    async fn bmm_samples_never_publish_an_unstable_parent() {
        let mut source = fake_bmm_source(&[0x11, 0x12, 0x13, 0x14, 0x15, 0x16], 3);
        let error = collect_bmm_sample(&mut source, 3)
            .await
            .expect_err("every parent moved");
        assert!(error.to_string().contains("every BMM snapshot attempt"));
    }

    #[tokio::test]
    async fn an_invalid_bmm_response_is_a_worker_failure_not_an_empty_snapshot() {
        let mut source = fake_bmm_source(&[0x11, 0x11], 0);
        source
            .responses
            .lock()
            .unwrap()
            .push_back(mainchain::GetSeenBmmRequestsResponse {
                requests: vec![mainchain::get_seen_bmm_requests_response::BmmRequest {
                    sidechain_number: 256,
                    ..Default::default()
                }],
            });

        let error = collect_bmm_sample(&mut source, 3)
            .await
            .expect_err("an invalid response must not become an observed empty auction");
        assert!(error.to_string().contains("converting live BMM requests"));
        assert_eq!(source.parents.lock().unwrap().len(), 1);
    }

    fn instance(sidechain: u8, activation_height: u32) -> SidechainInstanceRef {
        SidechainInstanceRef {
            sidechain,
            sidechain_instance_id: format!("instance-{sidechain}-{activation_height}"),
            activation_height,
        }
    }

    fn active_sidechains(slots: &[(u8, u32)]) -> events::EnforcerEvent {
        events::EnforcerEvent {
            event: Some(events::enforcer_event::Event::ActiveSidechains(
                events::ActiveSidechainsSnapshot {
                    sidechains: slots
                        .iter()
                        .map(|&(sidechain, activation_height)| {
                            let mut raw_description = vec![32];
                            raw_description.extend_from_slice(&[sidechain; 32]);
                            let description_hash =
                                shared::bip300::sidechain_description_hash(&raw_description)
                                    .unwrap();
                            events::ActiveSidechain {
                                sidechain_number: u32::from(sidechain),
                                raw_description,
                                proposal_height: 1,
                                activation_height,
                                description_hash,
                                ..Default::default()
                            }
                        })
                        .collect(),
                },
            )),
        }
    }

    #[test]
    fn configured_slots_resolve_to_their_exact_active_instances() {
        let state = vec![active_sidechains(&[
            (9, 987_402),
            (98, 987_402),
            (130, 996_485),
        ])];
        let instances = active_instances_for_slots(&state, &[9, 130]).expect("active instances");

        assert_eq!(
            instances
                .iter()
                .map(|instance| (instance.sidechain, instance.activation_height))
                .collect::<Vec<_>>(),
            vec![(9, 987_402), (130, 996_485)]
        );
    }

    #[test]
    fn a_tip_change_queues_the_latest_target_for_every_known_slot() {
        let activations = BTreeMap::from([(9, instance(9, 987_402)), (98, instance(98, 987_402))]);
        let mut pending = BTreeMap::new();

        queue_tip_reconciliations(&activations, &mut pending, &observed_tip(0x22));
        queue_tip_reconciliations(&activations, &mut pending, &observed_tip(0x33));

        assert_eq!(pending.len(), 2, "tip updates coalesce by sidechain");
        for (sidechain, request) in pending {
            assert_eq!(request.instance.sidechain, sidechain);
            assert_eq!(request.instance.activation_height, 987_402);
            assert_eq!(request.target, observed_tip(0x33));
        }
    }

    #[test]
    fn deferred_retries_are_deduplicated_by_sidechain() {
        let mut retries = futures_util::stream::FuturesUnordered::new();
        let mut deferred = BTreeSet::new();
        let request = BackfillRequest {
            instance: instance(9, 987_402),
            target: observed_tip(0x22),
        };

        schedule_backfill_retry(
            &mut retries,
            &mut deferred,
            request.clone(),
            Duration::from_secs(1),
        );
        schedule_backfill_retry(&mut retries, &mut deferred, request, Duration::from_secs(1));

        assert_eq!(retries.len(), 1);
        assert_eq!(deferred, BTreeSet::from(["instance-9-987402".to_owned()]));
    }

    fn disconnected(byte: u8) -> mainchain::SubscribeEventsResponse {
        mainchain::SubscribeEventsResponse {
            event: Some(mainchain::subscribe_events_response::Event {
                event: Some(
                    mainchain::subscribe_events_response::event::Event::DisconnectBlock(
                        mainchain::subscribe_events_response::event::DisconnectBlock {
                            block_hash: reverse_hex(byte),
                        },
                    ),
                ),
            }),
        }
    }

    fn connected(hash: u8, previous_hash: u8, height: u32) -> mainchain::SubscribeEventsResponse {
        mainchain::SubscribeEventsResponse {
            event: Some(mainchain::subscribe_events_response::Event {
                event: Some(
                    mainchain::subscribe_events_response::event::Event::ConnectBlock(
                        mainchain::subscribe_events_response::event::ConnectBlock {
                            header_info: Some(mainchain::BlockHeaderInfo {
                                block_hash: reverse_hex(hash),
                                prev_block_hash: reverse_hex(previous_hash),
                                height,
                                work: consensus_hex(&[0x44; 32]),
                                timestamp: 1_750_000_000,
                            }),
                            block_info: Some(mainchain::BlockInfo {
                                bmm_commitment: None,
                                events: Vec::new(),
                            }),
                        },
                    ),
                ),
            }),
        }
    }

    fn payload(event: &shared::protobuf::event::Event) -> &events::enforcer_event::Event {
        let Some(MonitorEvent::Enforcer(event)) = event.monitor_event.as_ref() else {
            panic!("expected enforcer envelope");
        };
        event.event.as_ref().expect("normalized enforcer event")
    }

    fn ctip_payload(sidechain_number: u32, value_sats: u64) -> events::EnforcerEvent {
        events::EnforcerEvent {
            event: Some(events::enforcer_event::Event::Ctip(events::CtipSnapshot {
                sidechain_number,
                ctip: Some(events::Ctip {
                    txid: vec![0x11; 32],
                    vout: 0,
                    value_sats,
                    sequence_number: 1,
                }),
            })),
        }
    }

    #[derive(Clone)]
    struct FakeStartupSource {
        calls: Arc<Mutex<Vec<String>>>,
        tips: Arc<Mutex<VecDeque<Vec<u8>>>>,
        snapshot_tip: Vec<u8>,
        active: Arc<Mutex<VecDeque<Vec<SidechainInstanceRef>>>>,
        snapshot_states: Arc<Mutex<VecDeque<Vec<events::EnforcerEvent>>>>,
    }

    impl StartupSource for FakeStartupSource {
        type Stream = futures_util::stream::Pending<
            std::result::Result<mainchain::SubscribeEventsResponse, tonic::Status>,
        >;

        fn active_instances(&mut self) -> SourceFuture<'_, Vec<SidechainInstanceRef>> {
            let calls = Arc::clone(&self.calls);
            let active = Arc::clone(&self.active);
            Box::pin(async move {
                calls
                    .lock()
                    .expect("startup call lock")
                    .push("active".to_owned());
                active
                    .lock()
                    .expect("active instance lock")
                    .pop_front()
                    .context("configured fake active instances")
            })
        }

        fn subscribe_events(&mut self, sidechain: u8) -> SourceFuture<'_, Self::Stream> {
            let calls = Arc::clone(&self.calls);
            Box::pin(async move {
                calls
                    .lock()
                    .expect("startup call lock")
                    .push(format!("subscribe:{sidechain}"));
                Ok(stream::pending())
            })
        }

        fn current_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
            let calls = Arc::clone(&self.calls);
            let tips = Arc::clone(&self.tips);
            Box::pin(async move {
                calls
                    .lock()
                    .expect("startup call lock")
                    .push("tip".to_owned());
                Ok(ObservedBlock::at_height(
                    tips.lock()
                        .expect("startup tip lock")
                        .pop_front()
                        .expect("configured fake tip"),
                    996_259,
                ))
            })
        }

        fn collect_snapshot<'a>(
            &'a mut self,
            _sidechains: &'a [u8],
        ) -> SourceFuture<'a, InitialSnapshot> {
            let calls = Arc::clone(&self.calls);
            let snapshot_tip = self.snapshot_tip.clone();
            let snapshot_states = Arc::clone(&self.snapshot_states);
            Box::pin(async move {
                calls
                    .lock()
                    .expect("startup call lock")
                    .push("snapshot".to_owned());
                Ok(InitialSnapshot {
                    constants: Vec::new(),
                    state: snapshot_states
                        .lock()
                        .expect("snapshot state lock")
                        .pop_front()
                        .context("configured fake snapshot state")?,
                    anchor: ObservedBlock::at_height(snapshot_tip, 996_259),
                })
            })
        }
    }

    /// Returns a scripted state collection per call, counts the calls, and
    /// signals each one so a test can sequence tip reports deterministically.
    struct FakeStateSource {
        collections: Arc<Mutex<VecDeque<Vec<events::EnforcerEvent>>>>,
        calls: Arc<Mutex<usize>>,
        collected: Arc<Notify>,
    }

    impl FakeStateSource {
        fn new(collections: Vec<Vec<events::EnforcerEvent>>) -> Self {
            Self {
                collections: Arc::new(Mutex::new(VecDeque::from(collections))),
                calls: Arc::new(Mutex::new(0)),
                collected: Arc::new(Notify::new()),
            }
        }
    }

    impl StateSource for FakeStateSource {
        fn collect_state<'a>(
            &'a mut self,
            _sidechains: &'a [u8],
            _discover_new_slots: bool,
        ) -> SourceFuture<'a, state::Reading> {
            let collections = Arc::clone(&self.collections);
            let calls = Arc::clone(&self.calls);
            let collected = Arc::clone(&self.collected);
            Box::pin(async move {
                let call = {
                    let mut calls = calls.lock().expect("state call lock");
                    *calls += 1;
                    *calls
                };
                let collection = collections
                    .lock()
                    .expect("state collection lock")
                    .pop_front();
                collected.notify_one();
                let anchor = ObservedBlock::at_height(vec![call as u8; 32], 996_259 + call as u32);
                Ok(state::Reading {
                    // A distinct anchor per refresh, so a test can tell which
                    // reading a published batch came from.
                    anchor: anchor.clone(),
                    payloads: collection.context("configured fake state collection")?,
                    metadata: SnapshotMetadata {
                        revision_before: None,
                        revision_after: None,
                        started_at: SystemTime::now(),
                        finished_at: SystemTime::now(),
                        tip_before: anchor.clone(),
                        tip_after: anchor,
                        consistency: SnapshotConsistency::TipMatched,
                        attempts: 1,
                    },
                })
            })
        }
    }

    #[tokio::test]
    async fn startup_opens_every_subscription_before_collecting_the_snapshot() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut source = FakeStartupSource {
            calls: Arc::clone(&calls),
            tips: Arc::new(Mutex::new(VecDeque::from([vec![0x11; 32], vec![0x11; 32]]))),
            snapshot_tip: vec![0x11; 32],
            active: Arc::new(Mutex::new(VecDeque::new())),
            snapshot_states: Arc::new(Mutex::new(VecDeque::from([Vec::new()]))),
        };

        let observation = prepare_observation(&mut source, &[9, 98], &[9, 98])
            .await
            .expect("prepared observation");

        assert_eq!(
            observation
                .streams
                .iter()
                .map(|(sidechain, _)| *sidechain)
                .collect::<Vec<_>>(),
            vec![9, 98]
        );

        let calls = calls.lock().expect("startup call lock");
        let tip_positions = calls
            .iter()
            .enumerate()
            .filter_map(|(index, call)| (call == "tip").then_some(index))
            .collect::<Vec<_>>();
        let snapshot_position = calls
            .iter()
            .position(|call| call == "snapshot")
            .expect("snapshot call");

        assert_eq!(tip_positions.len(), 2);
        assert!(
            calls
                .iter()
                .enumerate()
                .filter(|(_, call)| call.starts_with("subscribe:"))
                .all(|(index, _)| index < tip_positions[0])
        );
        assert!(tip_positions[0] < snapshot_position);
        assert!(snapshot_position < tip_positions[1]);
    }

    #[tokio::test]
    async fn explicitly_configured_inactive_slots_wait_without_a_subscription() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let snapshot_state = vec![active_sidechains(&[])];
        let active = state::active_instances(&snapshot_state[0])
            .expect("active-sidechains payload")
            .expect("valid active instance");
        let mut source = FakeStartupSource {
            calls: Arc::clone(&calls),
            tips: Arc::new(Mutex::new(VecDeque::from([vec![0x11; 32], vec![0x11; 32]]))),
            snapshot_tip: vec![0x11; 32],
            active: Arc::new(Mutex::new(VecDeque::from([active]))),
            snapshot_states: Arc::new(Mutex::new(VecDeque::from([snapshot_state]))),
        };

        let (desired, observation) = prepare_stable_observation(&mut source, &[9, 98])
            .await
            .expect("inactive configured slots are allowed");

        assert_eq!(desired, vec![9, 98]);
        assert_eq!(
            observation
                .streams
                .iter()
                .map(|(sidechain, _)| *sidechain)
                .collect::<Vec<_>>(),
            Vec::<u8>::new()
        );
        let calls = calls.lock().expect("startup call lock");
        assert!(!calls.iter().any(|call| call == "subscribe:9"));
        assert!(!calls.iter().any(|call| call == "subscribe:98"));
    }

    #[tokio::test]
    async fn automatic_startup_retries_when_the_active_set_changes() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let first_state = active_sidechains(&[(9, 987_402)]);
        let stable_state = active_sidechains(&[(9, 987_402), (98, 987_500)]);
        let first_active = state::active_instances(&first_state)
            .expect("active-sidechains payload")
            .expect("valid first active set");
        let stable_active = state::active_instances(&stable_state)
            .expect("active-sidechains payload")
            .expect("valid stable active set");
        let mut source = FakeStartupSource {
            calls: Arc::clone(&calls),
            tips: Arc::new(Mutex::new(VecDeque::from([
                vec![0x11; 32],
                vec![0x11; 32],
                vec![0x11; 32],
                vec![0x11; 32],
            ]))),
            snapshot_tip: vec![0x11; 32],
            active: Arc::new(Mutex::new(VecDeque::from([first_active, stable_active]))),
            snapshot_states: Arc::new(Mutex::new(VecDeque::from([
                vec![stable_state.clone()],
                vec![stable_state],
            ]))),
        };

        let (desired, observation) = prepare_stable_observation(&mut source, &[])
            .await
            .expect("startup converges on the stable active set");

        assert_eq!(desired, vec![9, 98]);
        assert_eq!(
            observation
                .streams
                .iter()
                .map(|(sidechain, _)| *sidechain)
                .collect::<Vec<_>>(),
            vec![9, 98]
        );
        assert_eq!(
            calls
                .lock()
                .expect("startup call lock")
                .iter()
                .filter(|call| call.as_str() == "active")
                .count(),
            2
        );
    }

    #[test]
    fn detects_tip_changes_anywhere_in_the_snapshot_window() {
        let tip = vec![0x11; 32];
        let different_tip = vec![0x22; 32];

        assert!(snapshot_tips_are_consistent(&tip, &tip, &tip));
        assert!(!snapshot_tips_are_consistent(&different_tip, &tip, &tip));
        assert!(!snapshot_tips_are_consistent(&tip, &different_tip, &tip));
        assert!(!snapshot_tips_are_consistent(&tip, &tip, &different_tip));
    }

    #[tokio::test]
    async fn publishes_disconnect_then_connect_sequentially() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let published = Arc::new(Mutex::new(Vec::new()));
        let output = Arc::clone(&published);
        let publish_shutdown = shutdown_tx.clone();
        let stream = stream::iter([Ok(disconnected(0x77)), Ok(connected(0x88, 0x66, 501))])
            .chain(stream::pending());

        forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_secs(1),
            shutdown_rx,
            move |event| {
                let output = Arc::clone(&output);
                let publish_shutdown = publish_shutdown.clone();
                async move {
                    let mut output = output.lock().expect("published event lock");
                    output.push(event);
                    if output.len() == 2 {
                        publish_shutdown.send(true).expect("send shutdown");
                    }
                    Ok(())
                }
            },
        )
        .await
        .expect("clean shutdown after both events");

        let published = published.lock().expect("published event lock");
        assert_eq!(published.len(), 2);
        let events::enforcer_event::Event::BlockDisconnected(disconnected) = payload(&published[0])
        else {
            panic!("expected disconnected block first");
        };
        assert_eq!(disconnected.block_hash, vec![0x77; 32]);

        let events::enforcer_event::Event::BlockConnected(connected) = payload(&published[1])
        else {
            panic!("expected connected block second");
        };
        assert_eq!(connected.sidechain_number, 9);
        let header = connected.header.as_ref().expect("connected block header");
        assert_eq!(header.hash, vec![0x88; 32]);
        assert_eq!(header.previous_hash, vec![0x66; 32]);
        assert_eq!(header.height, 501);
    }

    #[tokio::test]
    async fn shutdown_interrupts_an_already_waiting_idle_stream() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let stream = stream::pending::<Result<mainchain::SubscribeEventsResponse, tonic::Status>>();
        let worker = tokio::spawn(forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_millis(10),
            shutdown_rx,
            |_event| async { Ok(()) },
        ));

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !worker.is_finished(),
            "an idle stream on an unchanged tip is healthy"
        );
        shutdown_tx.send(true).expect("send shutdown");

        timeout(Duration::from_secs(1), worker)
            .await
            .expect("worker reacts to changed notification")
            .expect("join worker")
            .expect("clean worker shutdown");
    }

    #[tokio::test]
    async fn a_new_stream_ignores_tip_changes_from_before_its_subscription() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        tip_tx.send(observed_tip(0x22)).expect("advance old tip");
        tip_tx
            .send(observed_tip(0x33))
            .expect("advance old tip again");
        let tip_rx = current_tip_receiver(tip_rx.clone());
        let stream = stream::pending::<Result<mainchain::SubscribeEventsResponse, tonic::Status>>();
        let mut worker = tokio::spawn(forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_millis(10),
            shutdown_rx,
            |_event| async { Ok(()) },
        ));

        timeout(Duration::from_millis(40), &mut worker)
            .await
            .expect_err("old tip versions must not arm the watchdog");
        shutdown_tx.send(true).expect("send shutdown");
        worker
            .await
            .expect("join stream worker")
            .expect("clean worker shutdown");
    }

    #[tokio::test]
    async fn a_silent_stream_fails_after_the_polled_tip_advances() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let stream = stream::pending::<Result<mainchain::SubscribeEventsResponse, tonic::Status>>();
        let worker = tokio::spawn(forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_millis(10),
            shutdown_rx,
            |_event| async { Ok(()) },
        ));

        tip_tx.send(observed_tip(0x22)).expect("advance tip");

        let error = timeout(Duration::from_secs(1), worker)
            .await
            .expect("stalled stream is bounded")
            .expect("join stream worker")
            .expect_err("a stream silent after tip movement must fail");
        let message = error.to_string();
        assert!(message.contains("sidechain 9 event stream delivered no event"));
        assert!(message.contains(&hex::encode([0x22; 32])));
    }

    #[tokio::test]
    async fn live_activity_after_a_tip_change_cancels_the_stall_deadline() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let stream = stream::once(async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(disconnected(0x11))
        })
        .chain(stream::pending())
        .boxed();
        let mut worker = tokio::spawn(forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_millis(20),
            shutdown_rx,
            |_event| async { Ok(()) },
        ));

        tip_tx.send(observed_tip(0x22)).expect("advance tip");

        timeout(Duration::from_millis(60), &mut worker)
            .await
            .expect_err("a stream that resumed must keep running");
        shutdown_tx.send(true).expect("send shutdown");
        timeout(Duration::from_secs(1), worker)
            .await
            .expect("worker reacts to shutdown")
            .expect("join stream worker")
            .expect("clean worker shutdown");
    }

    /// Run a slot stream that delivers `events` and then stays silent, announce
    /// `tips` once all of them are published, and report how the worker ends:
    /// `None` while it keeps running well past the stall timeout.
    async fn outcome_of_tips_after_events(
        events: Vec<mainchain::SubscribeEventsResponse>,
        tips: &[u8],
    ) -> Option<anyhow::Result<()>> {
        const STALL_TIMEOUT: Duration = Duration::from_millis(40);

        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let (published_tx, mut published_rx) = watch::channel(0_usize);
        let expected = events.len();
        let stream = stream::iter(events.into_iter().map(Ok)).chain(stream::pending());
        let mut worker = tokio::spawn(forward_stream(
            9,
            stream,
            tip_rx,
            STALL_TIMEOUT,
            shutdown_rx,
            move |_event| {
                published_tx.send_modify(|published| *published += 1);
                async { Ok(()) }
            },
        ));
        timeout(
            Duration::from_secs(1),
            published_rx.wait_for(|published| *published == expected),
        )
        .await
        .expect("every event is published")
        .expect("the stream worker is running");

        for tip in tips {
            tip_tx.send_replace(observed_tip(*tip));
            // A watch channel keeps only the newest value, so let the worker
            // see this announcement before the next one replaces it.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        match timeout(STALL_TIMEOUT * 4, &mut worker).await {
            Ok(result) => Some(result.expect("join stream worker")),
            Err(_) => {
                worker.abort();
                None
            }
        }
    }

    #[tokio::test]
    async fn a_repeated_tip_announcement_does_not_arm_the_watchdog() {
        let outcome =
            outcome_of_tips_after_events(vec![connected(0x22, 0x11, 996_260)], &[0x22, 0x22]).await;
        assert!(
            outcome.is_none(),
            "the stream already delivered this block: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn blocks_delivered_before_their_tips_do_not_arm_the_watchdog() {
        let outcome = outcome_of_tips_after_events(
            vec![
                connected(0x22, 0x11, 996_260),
                connected(0x33, 0x22, 996_261),
            ],
            &[0x22, 0x33],
        )
        .await;
        assert!(
            outcome.is_none(),
            "the stream was ahead of the tip channel: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn a_stream_that_goes_silent_after_delivering_blocks_still_fails() {
        let error =
            outcome_of_tips_after_events(vec![connected(0x22, 0x11, 996_260)], &[0x22, 0x33])
                .await
                .expect("a stalled stream ends its worker")
                .expect_err("a block that never arrives must fail");
        assert!(error.to_string().contains(&hex::encode([0x33; 32])));
    }

    #[tokio::test]
    async fn a_disconnected_block_no_longer_counts_as_delivered() {
        let error = outcome_of_tips_after_events(
            vec![connected(0x22, 0x11, 996_260), disconnected(0x22)],
            &[0x33, 0x22],
        )
        .await
        .expect("a stalled stream ends its worker")
        .expect_err("a reconnected block needs its own event");
        assert!(error.to_string().contains(&hex::encode([0x22; 32])));
    }

    #[tokio::test]
    async fn a_stream_status_error_is_fatal() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let stream = stream::iter([Err(tonic::Status::internal("upstream failed"))]);

        let error = forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_secs(1),
            shutdown_rx,
            |_event| async { Ok(()) },
        )
        .await
        .expect_err("stream status must fail");

        assert!(format!("{error:#}").contains("upstream failed"));
    }

    #[tokio::test]
    async fn a_publish_error_is_fatal() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let stream = stream::iter([Ok(disconnected(0x77))]).chain(stream::pending());

        let error = forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_secs(1),
            shutdown_rx,
            |_event| async { Err(anyhow!("fake sink failed")) },
        )
        .await
        .expect_err("publish failure must fail");

        assert!(format!("{error:#}").contains("fake sink failed"));
    }

    #[tokio::test]
    async fn an_ended_stream_is_fatal() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_tip_tx, tip_rx) = watch::channel(observed_tip(0x11));
        let stream = stream::empty::<Result<mainchain::SubscribeEventsResponse, tonic::Status>>();

        let error = forward_stream(
            9,
            stream,
            tip_rx,
            Duration::from_secs(1),
            shutdown_rx,
            |_event| async { Ok(()) },
        )
        .await
        .expect_err("unexpected stream end must fail");

        assert!(
            error
                .to_string()
                .contains("sidechain 9 event stream ended unexpectedly")
        );
    }

    #[tokio::test]
    async fn two_blocks_arriving_before_a_refresh_coalesce_into_one() {
        // Pins the documented contract rather than avoiding it: the announcement
        // channel keeps only the newest hash, so a refresh is a poll of "what is
        // true now", not one reading per block. There is no way to do better
        // with this API -- GetCtip and friends answer for the current tip, and no
        // RPC answers "the state at block X" -- so the guarantee is one reading
        // per observation, and consecutive readings are not consecutive blocks.
        let snapshot_tip = vec![0x11; 32];
        let (block_tx, block_rx) = watch::channel(snapshot_tip.clone());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let source = FakeStateSource::new(vec![vec![ctip_payload(9, 250)]]);
        let calls = Arc::clone(&source.calls);
        let collected = Arc::clone(&source.collected);

        let worker = tokio::spawn(refresh_on_new_blocks(
            source,
            vec![9],
            false,
            state::Tracker::new(vec![ctip_payload(9, 100)]),
            snapshot_tip,
            block_rx,
            shutdown_rx,
            |_anchor, _payloads, _metadata| async { Ok(()) },
            |_failure| async { Ok(()) },
        ));

        // Both sends happen with no await between them, so the worker cannot be
        // polled in the middle: it is guaranteed to see only the second block.
        block_tx.send(vec![0x22; 32]).expect("first new block");
        block_tx.send(vec![0x33; 32]).expect("second new block");

        collected.notified().await;
        assert_eq!(
            *calls.lock().expect("state call lock"),
            1,
            "two announcements before a refresh are one reading"
        );

        // And no second reading follows, because 0x22 was never observed.
        timeout(TEST_QUIET_WINDOW, collected.notified())
            .await
            .expect_err("the skipped block must not produce its own reading");
        assert_eq!(*calls.lock().expect("state call lock"), 1);

        shutdown_tx.send(true).expect("send shutdown");
        timeout(Duration::from_secs(1), worker)
            .await
            .expect("state worker finishes")
            .expect("join state worker")
            .expect("clean state worker shutdown");
    }

    #[tokio::test]
    async fn state_refreshes_once_per_block_and_publishes_every_reading() {
        let snapshot_tip = vec![0x11; 32];
        let (block_tx, block_rx) = watch::channel(snapshot_tip.clone());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        // One collection per expected refresh: unchanged, then changed.
        let source =
            FakeStateSource::new(vec![vec![ctip_payload(9, 100)], vec![ctip_payload(9, 250)]]);
        let calls = Arc::clone(&source.calls);
        let collected = Arc::clone(&source.collected);
        let published = Arc::new(Mutex::new(Vec::new()));
        let output = Arc::clone(&published);
        let publish_shutdown = shutdown_tx.clone();

        let worker = tokio::spawn(refresh_on_new_blocks(
            source,
            vec![9],
            false,
            state::Tracker::new(vec![ctip_payload(9, 100)]),
            snapshot_tip.clone(),
            block_rx,
            shutdown_rx,
            move |anchor: ObservedBlock,
                  publication: state::Publication,
                  _metadata: SnapshotMetadata| {
                let output = Arc::clone(&output);
                let publish_shutdown = publish_shutdown.clone();
                async move {
                    let mut output = output.lock().expect("published state lock");
                    output.push((anchor, publication));
                    if output.len() == 2 {
                        publish_shutdown.send(true).expect("send shutdown");
                    }
                    Ok(())
                }
            },
            |_failure| async { Ok(()) },
        ));

        // A replayed snapshot tip must not refresh. The channel only keeps the
        // latest value, so waiting for the refresh is what makes the count of
        // the following reports deterministic.
        block_tx.send(snapshot_tip).expect("replay snapshot tip");
        block_tx.send(vec![0x22; 32]).expect("first new block");
        collected.notified().await;

        // The same block reported by another slot must not refresh again.
        block_tx
            .send(vec![0x22; 32])
            .expect("same block, other slot");
        block_tx.send(vec![0x33; 32]).expect("second new block");

        timeout(Duration::from_secs(1), worker)
            .await
            .expect("state worker finishes")
            .expect("join state worker")
            .expect("clean state worker shutdown");

        let published = published.lock().expect("published state lock");
        assert_eq!(published.len(), 2, "every reading is published");
        // The unchanged reading is evidence that the value still held there.
        let (_, unchanged) = &published[0];
        assert_eq!(unchanged.payloads, vec![ctip_payload(9, 100)]);
        assert!(unchanged.changed.is_empty());
        let (anchor, changed) = &published[1];
        assert_eq!(changed.payloads, vec![ctip_payload(9, 250)]);
        assert_eq!(changed.changed, vec![ctip_payload(9, 250)]);
        assert_eq!(
            anchor.height,
            Some(996_261),
            "the batch carries the anchor of the reading it came from"
        );
        assert_eq!(
            *calls.lock().expect("state call lock"),
            2,
            "one refresh per distinct block, none for the replayed snapshot tip"
        );
    }

    #[tokio::test]
    async fn the_state_worker_stops_when_every_slot_worker_is_gone() {
        let (block_tx, block_rx) = watch::channel(vec![0x11; 32]);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker = tokio::spawn(refresh_on_new_blocks(
            FakeStateSource::new(Vec::new()),
            vec![9],
            false,
            state::Tracker::new(Vec::new()),
            vec![0x11; 32],
            block_rx,
            shutdown_rx,
            |_anchor, _payloads, _metadata| async { Ok(()) },
            |_failure| async { Ok(()) },
        ));

        tokio::task::yield_now().await;
        drop(block_tx);

        timeout(Duration::from_secs(1), worker)
            .await
            .expect("state worker reacts to a closed channel")
            .expect("join state worker")
            .expect("clean state worker shutdown");
    }

    #[tokio::test]
    async fn a_failed_state_refresh_is_recorded_and_retried() {
        let (block_tx, block_rx) = watch::channel(vec![0x11; 32]);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let failures = Arc::new(std::sync::Mutex::new(Vec::<Option<String>>::new()));
        let reported = Arc::clone(&failures);
        let notified = Arc::new(Notify::new());
        let notify = Arc::clone(&notified);

        let worker = tokio::spawn(refresh_on_new_blocks(
            // No scripted collection: the fake reports a failure.
            FakeStateSource::new(Vec::new()),
            vec![9],
            false,
            state::Tracker::new(Vec::new()),
            vec![0x11; 32],
            block_rx,
            shutdown_rx,
            |_anchor, _payloads, _metadata| async { Ok(()) },
            move |failure: Option<String>| {
                reported.lock().expect("failures").push(failure);
                notify.notify_one();
                async { Ok(()) }
            },
        ));

        block_tx.send(vec![0x22; 32]).expect("new block");
        timeout(Duration::from_secs(1), notified.notified())
            .await
            .expect("the failure is reported");

        let recorded = failures.lock().expect("failures").clone();
        assert_eq!(recorded.len(), 1);
        assert!(
            recorded[0]
                .as_deref()
                .is_some_and(|error| error.contains("refreshing enforcer state at block"))
        );
        // The worker keeps running so the rest of the extractor survives.
        assert!(!worker.is_finished());
        worker.abort();
    }

    #[tokio::test]
    async fn a_failed_worker_aborts_its_siblings() {
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let started = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let mut workers = tokio::task::JoinSet::new();

        let failure_started = Arc::clone(&started);
        workers.spawn(async move {
            failure_started.notified().await;
            Err(anyhow!("worker failed"))
        });

        let sibling_started = Arc::clone(&started);
        let sibling_dropped = Arc::clone(&dropped);
        workers.spawn(async move {
            let _guard = Dropped(sibling_dropped);
            sibling_started.notify_one();
            std::future::pending::<anyhow::Result<()>>().await
        });

        let error = supervise_workers(workers)
            .await
            .expect_err("one failed worker must fail the supervisor");

        assert!(error.to_string().contains("worker failed"));
        assert!(dropped.load(Ordering::SeqCst), "sibling future was dropped");
    }

    /// Answers a configured sequence of tips, repeating the last one forever.
    struct FakeTipSource {
        tips: Arc<Mutex<VecDeque<Vec<u8>>>>,
        last: Arc<Mutex<Vec<u8>>>,
        reads: Arc<Mutex<usize>>,
    }

    impl FakeTipSource {
        fn new(tips: Vec<Vec<u8>>) -> Self {
            Self {
                tips: Arc::new(Mutex::new(VecDeque::from(tips))),
                last: Arc::new(Mutex::new(Vec::new())),
                reads: Arc::new(Mutex::new(0)),
            }
        }
    }

    impl TipSource for FakeTipSource {
        fn read_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
            let tips = Arc::clone(&self.tips);
            let last = Arc::clone(&self.last);
            let reads = Arc::clone(&self.reads);
            Box::pin(async move {
                *reads.lock().expect("tip read lock") += 1;
                let mut last = last.lock().expect("tip memo lock");
                if let Some(tip) = tips.lock().expect("tip queue lock").pop_front() {
                    *last = tip;
                }
                Ok(ObservedBlock::at_height(last.clone(), 996_259))
            })
        }
    }

    /// Short enough that a test can see several ticks, long enough that a busy
    /// machine still gets through one.
    const TEST_TIP_INTERVAL: Duration = Duration::from_millis(5);
    /// Covers many ticks, so "nothing was announced" is a real observation
    /// rather than a race the test won.
    const TEST_QUIET_WINDOW: Duration = Duration::from_millis(150);

    fn temporary_liveness_path(test: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("bip300-tip-liveness-{}-{test}", std::process::id()))
    }

    #[tokio::test]
    async fn the_tip_worker_reports_only_a_moved_tip() {
        let source = FakeTipSource::new(vec![
            vec![0x11; 32], // the tip the channel already holds
            vec![0x22; 32], // a move
        ]);
        let (block_tx, mut block_rx) = watch::channel(vec![0x11; 32]);
        let (tip_tx, mut tip_rx) = watch::channel(observed_tip(0x11));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let liveness = temporary_liveness_path("moved-tip");
        let worker = tokio::spawn(announce_tip_changes(
            source,
            TEST_TIP_INTERVAL,
            Heartbeat::new(Some(liveness.clone())),
            block_tx,
            tip_tx,
            shutdown_rx,
            |_tip, _previous, _moved, _recovered| async { Ok(()) },
            |_error| async {},
        ));

        timeout(Duration::from_secs(5), block_rx.changed())
            .await
            .expect("the moved tip is announced")
            .expect("the channel stays open");
        assert_eq!(*block_rx.borrow_and_update(), vec![0x22; 32]);
        timeout(Duration::from_secs(1), tip_rx.changed())
            .await
            .expect("the moved tip is announced for reconciliation")
            .expect("the tip channel stays open");
        assert_eq!(tip_rx.borrow_and_update().hash, vec![0x22; 32]);

        // The fake keeps answering 0x22 from here on. Every following tick must
        // be dropped, or the state worker would re-read the enforcer once per
        // tick for a tip that never moved.
        timeout(TEST_QUIET_WINDOW, block_rx.changed())
            .await
            .expect_err("an unchanged tip must not wake the state worker");

        assert!(
            liveness.exists(),
            "a successful tip read is what the healthcheck reads"
        );
        std::fs::remove_file(&liveness).expect("clean up the liveness file");

        shutdown_tx.send(true).expect("send shutdown");
        timeout(Duration::from_secs(1), worker)
            .await
            .expect("the tip worker reacts to shutdown")
            .expect("join tip worker")
            .expect("clean tip worker shutdown");
    }

    /// The global stream's worker announces `rival` while the poll is still
    /// recording its own first moved tip. Returns the tip left in the channel
    /// and whether anything was announced after the rival's.
    async fn tip_channel_after_a_rival_announcement(
        polled: Vec<Vec<u8>>,
        rival: u8,
    ) -> (Vec<u8>, bool) {
        let (block_tx, _block_rx) = watch::channel(vec![0x11; 32]);
        let (tip_tx, mut tip_rx) = watch::channel(observed_tip(0x11));
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let rival_tx = tip_tx.clone();
        let seen = Arc::new(Notify::new());
        let rival_seen = Arc::clone(&seen);

        let worker = tokio::spawn(announce_tip_changes(
            FakeTipSource::new(polled),
            TEST_TIP_INTERVAL,
            Heartbeat::new(None),
            block_tx,
            tip_tx,
            shutdown_rx,
            move |_tip, _previous, moved, _recovered| {
                let rival_tx = rival_tx.clone();
                let rival_seen = Arc::clone(&rival_seen);
                async move {
                    if moved && rival_tx.borrow().hash == vec![0x11; 32] {
                        rival_tx.send_replace(observed_tip(rival));
                        // Hold the record open until the rival's tip was consumed,
                        // or the channel would merge both announcements into one.
                        rival_seen.notified().await;
                    }
                    Ok(())
                }
            },
            |_error| async {},
        ));

        timeout(Duration::from_secs(1), tip_rx.changed())
            .await
            .expect("the rival's tip is announced")
            .expect("the tip channel stays open");
        assert_eq!(tip_rx.borrow_and_update().hash, vec![rival; 32]);
        seen.notify_one();

        let announced_again = timeout(TEST_QUIET_WINDOW, tip_rx.changed()).await.is_ok();
        worker.abort();
        let tip = tip_rx.borrow().hash.clone();
        (tip, announced_again)
    }

    #[tokio::test]
    async fn a_tip_announced_while_it_was_being_recorded_is_not_announced_twice() {
        let (tip, announced_again) =
            tip_channel_after_a_rival_announcement(vec![vec![0x22; 32]], 0x22).await;
        assert_eq!(tip, vec![0x22; 32]);
        assert!(
            !announced_again,
            "a second announcement arms every slot's stall watchdog"
        );
    }

    #[tokio::test]
    async fn a_slowly_recorded_tip_does_not_replace_a_newer_one() {
        let (tip, announced_again) =
            tip_channel_after_a_rival_announcement(vec![vec![0x22; 32], vec![0x33; 32]], 0x33)
                .await;
        assert_eq!(tip, vec![0x33; 32]);
        assert!(!announced_again, "the older tip must be dropped");
    }

    #[tokio::test]
    async fn a_failed_tip_read_is_not_fatal() {
        struct FailingTipSource;

        impl TipSource for FailingTipSource {
            fn read_tip(&mut self) -> SourceFuture<'_, ObservedBlock> {
                Box::pin(async { Err(anyhow!("the enforcer is not answering")) })
            }
        }

        let (block_tx, _block_rx) = watch::channel(vec![0x11; 32]);
        let (tip_tx, _tip_rx) = watch::channel(observed_tip(0x11));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let liveness = temporary_liveness_path("failed-tip");
        let reported_errors = Arc::new(AtomicUsize::new(0));
        let error_counter = Arc::clone(&reported_errors);
        let mut worker = tokio::spawn(announce_tip_changes(
            FailingTipSource,
            TEST_TIP_INTERVAL,
            Heartbeat::new(Some(liveness.clone())),
            block_tx,
            tip_tx,
            shutdown_rx,
            |_tip, _previous, _moved, _recovered| async { Ok(()) },
            move |_error| {
                error_counter.fetch_add(1, Ordering::SeqCst);
                async {}
            },
        ));

        // A poll is not a record write, so a failure waits for the next tick
        // instead of taking the extractor down with it.
        timeout(TEST_QUIET_WINDOW, &mut worker)
            .await
            .expect_err("a failed tip read must not stop the worker");
        assert!(
            !liveness.exists(),
            "an extractor that cannot read the tip must not report itself healthy"
        );
        assert_eq!(
            reported_errors.load(Ordering::SeqCst),
            1,
            "one failing streak is reported once instead of writing on every tick"
        );

        shutdown_tx.send(true).expect("send shutdown");
        timeout(Duration::from_secs(1), worker)
            .await
            .expect("the tip worker reacts to shutdown")
            .expect("join tip worker")
            .expect("clean tip worker shutdown");
    }

    #[tokio::test]
    async fn the_state_worker_waits_for_shutdown_when_no_slot_is_observed() {
        // Discovery on a network with no activation resolves zero slots, so no
        // slot worker exists to report a block. The state worker must still be
        // waiting on the tip worker's sender rather than deciding it is done:
        // returning here used to end the process with a success code.
        let (block_tx, block_rx) = watch::channel(vec![0x11; 32]);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker = tokio::spawn(refresh_on_new_blocks(
            FakeStateSource::new(Vec::new()),
            Vec::new(),
            true,
            state::Tracker::new(Vec::new()),
            vec![0x11; 32],
            block_rx,
            shutdown_rx,
            |_anchor, _payloads, _metadata| async { Ok(()) },
            |_failure| async { Ok(()) },
        ));

        tokio::task::yield_now().await;
        assert!(
            !worker.is_finished(),
            "a live sender means further tip changes can still arrive"
        );

        shutdown_tx.send(true).expect("send shutdown");
        timeout(Duration::from_secs(1), worker)
            .await
            .expect("the state worker reacts to shutdown")
            .expect("join state worker")
            .expect("clean state worker shutdown");
        drop(block_tx);
    }
}
