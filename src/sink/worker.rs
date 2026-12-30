use std::sync::Condvar;
use std::sync::mpsc::RecvTimeoutError;
use std::time::Instant;

use super::*;
use crate::production::ReadAdmission;

#[derive(Clone)]
pub(super) struct SinkCommandSender(CommandSender);

#[derive(Clone)]
enum CommandSender {
    Fifo(SyncSender<SinkCommand>),
    Reserved(Arc<ReservedSender>),
}

impl fmt::Debug for SinkCommandSender {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SinkCommandSender(..)")
    }
}

pub(super) struct SinkCommandReceiver(CommandReceiver);

enum CommandReceiver {
    Fifo(Receiver<SinkCommand>),
    Reserved(ReservedReceiver),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SinkCommandSendError {
    Closed,
    ReadBusy,
}

impl SinkCommandSendError {
    pub(super) fn query_error(self, unavailable: impl FnOnce() -> String) -> TelemetryError {
        let message = match self {
            Self::Closed => unavailable(),
            Self::ReadBusy => "stripe read queue is full".into(),
        };
        TelemetryError::QueryWorkerUnavailable(message)
    }
}

pub(super) fn sink_command_channel(
    write_slots: usize,
    reserve_writes: bool,
) -> (SinkCommandSender, SinkCommandReceiver) {
    let (sender, receiver) = if reserve_writes {
        let queue = Arc::new(ReservedCommands {
            state: Mutex::new(ReservedState::default()),
            ready: Condvar::new(),
            write_slot_available: Condvar::new(),
            write_slots,
        });
        (
            CommandSender::Reserved(Arc::new(ReservedSender(Arc::clone(&queue)))),
            CommandReceiver::Reserved(ReservedReceiver(queue)),
        )
    } else {
        let (sender, receiver) = sync_channel(write_slots);
        (CommandSender::Fifo(sender), CommandReceiver::Fifo(receiver))
    };
    (SinkCommandSender(sender), SinkCommandReceiver(receiver))
}

impl SinkCommandSender {
    #[cfg(test)]
    pub(super) fn queued_writes(&self) -> usize {
        let CommandSender::Reserved(sender) = &self.0 else {
            panic!("a reserved command queue is required");
        };
        sender.0.state.lock().expect("queue").writes.len()
    }

    pub(super) fn reserves_writes(&self) -> bool {
        matches!(&self.0, CommandSender::Reserved(_))
    }

    pub(super) fn send(&self, command: SinkCommand) -> Result<(), SinkCommandSendError> {
        match &self.0 {
            CommandSender::Fifo(sender) => sender
                .send(command)
                .map_err(|_| SinkCommandSendError::Closed),
            CommandSender::Reserved(sender) => sender.0.send(command),
        }
    }
}

impl SinkCommandReceiver {
    #[cfg(test)]
    fn recv(&self) -> Option<OwnerCommand> {
        self.recv_until(None, None).ok()
    }

    fn recv_until(
        &self,
        deadline: Option<Instant>,
        active: Option<&ActivePublications>,
    ) -> Result<OwnerCommand, RecvTimeoutError> {
        let timeout = deadline.map(|at| at.saturating_duration_since(Instant::now()));
        match &self.0 {
            CommandReceiver::Fifo(receiver) => match timeout {
                Some(wait) => receiver.recv_timeout(wait),
                None => receiver.recv().map_err(|_| RecvTimeoutError::Disconnected),
            }
            .map(OwnerCommand::unbudgeted),
            CommandReceiver::Reserved(receiver) => receiver.0.recv(timeout, active),
        }
    }
}

struct OwnerCommand {
    command: SinkCommand,
    // A caller that already dispatched to other owners can return an admission error
    // while this command still owns queued or executing work.
    read_admission: Option<Arc<ReadAdmission>>,
}

impl OwnerCommand {
    fn unbudgeted(command: SinkCommand) -> Self {
        Self {
            command,
            read_admission: None,
        }
    }

    fn read_rejection(&self) -> Option<&'static str> {
        let admission = self.read_admission.as_ref()?;
        let message = if Instant::now() >= admission.deadline() {
            "stripe read deadline exceeded"
        } else if admission.is_cancelled() {
            "scan consumer stopped"
        } else {
            return None;
        };
        Some(message)
    }

    fn reject_read(self, shard_id: ShardId, reason: &'static str) {
        let error = TelemetryError::QueryWorkerUnavailable(reason.into());
        match self.command {
            #[cfg(test)]
            SinkCommand::VisitOwner(_) => unreachable!("test visit has no read admission"),
            SinkCommand::Query { response, .. }
            | SinkCommand::QueryProjected { response, .. }
            | SinkCommand::QueryProjectedSingle { response, .. } => {
                let _ = response.send((shard_id, Err(error)));
            }
            SinkCommand::ScanLogs { response, .. } => {
                let _ = response.send(Err(error));
            }
            SinkCommand::QueryProjectedEach { response, .. } => {
                let _ = response.send((shard_id, Err(error)));
            }
            SinkCommand::QueryMessagesTopK { response, .. } => {
                let _ = response.send((shard_id, Err(error)));
            }
            SinkCommand::QueryTraceIds { response, .. } => {
                let _ = response.send((shard_id, Err(error)));
            }
            SinkCommand::CountQueries { response, .. }
            | SinkCommand::CountLogs { response, .. } => {
                let _ = response.send((shard_id, Err(error)));
            }
            SinkCommand::GroupQueries { response, .. } => {
                let _ = response.send((shard_id, Err(error)));
            }
            SinkCommand::ActiveLogPartitions { response, .. } => {
                let _ = response.send((shard_id, Err(error)));
            }
            SinkCommand::QueryTraces { response, .. } => {
                let _ = response.send(Err(error));
            }
            SinkCommand::QueryTraceProjected { response, .. } => {
                let _ = response.send(Err(error));
            }
            SinkCommand::QueryMetrics { response, .. }
            | SinkCommand::QueryMetricTimestamps { response, .. } => {
                let _ = response.send(Err(error));
            }
            SinkCommand::Correlate { response, .. } => {
                let _ = response.send(Err(error));
            }
            SinkCommand::RetainedPayloadBytes { response } => {
                let _ = response.send(Err(error));
            }
            SinkCommand::Apply(_)
            | SinkCommand::ExchangeLogTier { .. }
            | SinkCommand::Flush { .. }
            | SinkCommand::SelectedSourceOffsets { .. }
            | SinkCommand::RetainObjectTier { .. } => {
                unreachable!("writes never carry read admissions");
            }
        }
    }
}

struct ReservedSender(Arc<ReservedCommands>);

impl Drop for ReservedSender {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.state.lock() {
            state.closed = true;
        }
        self.0.ready.notify_one();
    }
}

struct ReservedReceiver(Arc<ReservedCommands>);

impl Drop for ReservedReceiver {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.state.lock() {
            state.closed = true;
            // Drop response senders so callers waiting for execution also wake.
            state.writes.clear();
            state.read = None;
        }
        self.0.write_slot_available.notify_all();
    }
}

#[derive(Default)]
struct ReservedState {
    writes: VecDeque<SinkCommand>,
    // Every entry holds a global permit. A reply must never compete with
    // ordinary commands for a full write queue, including during shutdown.
    completed: VecDeque<Finished>,
    read: Option<OwnerCommand>,
    closed: bool,
}

impl ReservedState {
    // Leave a blocked apply in its original slot. Only independent applies
    // may pass it. Flush, retention and offset snapshots fence both sides.
    fn ready_write(&self, active: Option<&ActivePublications>) -> Option<usize> {
        let Some(active) = active.filter(|active| !active.is_empty()) else {
            return (!self.writes.is_empty()).then_some(0);
        };
        for (index, command) in self.writes.iter().enumerate() {
            let SinkCommand::Apply(apply) = command else {
                return (index == 0).then_some(0);
            };
            if !active.contains_key(&apply.next.topic_partition) {
                return Some(index);
            }
        }
        None
    }
}

struct ReservedCommands {
    state: Mutex<ReservedState>,
    ready: Condvar,
    write_slot_available: Condvar,
    write_slots: usize,
}

impl ReservedCommands {
    fn send(&self, command: SinkCommand) -> Result<(), SinkCommandSendError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| SinkCommandSendError::Closed)?;
        if state.closed {
            return Err(SinkCommandSendError::Closed);
        }
        // Publish and snapshot catalog progress on the same owner as apply.
        if matches!(
            command,
            SinkCommand::Apply(_)
                | SinkCommand::ExchangeLogTier { .. }
                | SinkCommand::Flush { .. }
                | SinkCommand::SelectedSourceOffsets { .. }
                | SinkCommand::RetainObjectTier { .. }
        ) {
            let mut state = self
                .write_slot_available
                .wait_while(state, |state| {
                    !state.closed && state.writes.len() == self.write_slots
                })
                .map_err(|_| SinkCommandSendError::Closed)?;
            if state.closed {
                return Err(SinkCommandSendError::Closed);
            }
            state.writes.push_back(command);
        } else {
            if state.read.is_some() {
                return Err(SinkCommandSendError::ReadBusy);
            }
            state.read = Some(OwnerCommand {
                command,
                read_admission: ReadAdmission::current(),
            });
        }
        self.ready.notify_one();
        Ok(())
    }

    fn take_write(&self, state: &mut ReservedState, index: usize) -> OwnerCommand {
        let command = state
            .writes
            .remove(index)
            .expect("selected under the queue lock");
        self.write_slot_available.notify_one();
        OwnerCommand::unbudgeted(command)
    }

    // Only called when a timer is due. Never jump a fence or detach an
    // apply behind its own outstanding publication.
    fn take_ready_apply(&self, active: &ActivePublications) -> Option<OwnerCommand> {
        let mut state = self.state.lock().ok()?;
        if !state.completed.is_empty()
            || state
                .read
                .as_ref()
                .and_then(OwnerCommand::read_rejection)
                .is_some()
        {
            return None;
        }
        let index = state.ready_write(Some(active))?;
        if !matches!(state.writes.get(index), Some(SinkCommand::Apply(_))) {
            return None;
        }
        Some(self.take_write(&mut state, index))
    }

    fn recv(
        &self,
        timeout: Option<std::time::Duration>,
        active: Option<&ActivePublications>,
    ) -> Result<OwnerCommand, RecvTimeoutError> {
        let closed = RecvTimeoutError::Disconnected;
        let state = self.state.lock().map_err(|_| closed)?;
        // Only the owner changes active, and finished uploads wake this same
        // condition variable. A closed sender still owes every queued reply.
        let mut selected = None;
        let mut idle = |state: &mut ReservedState| {
            if !state.completed.is_empty() {
                return false;
            }
            selected = state.ready_write(active);
            selected.is_none()
                && state.read.is_none()
                && (!state.closed || !state.writes.is_empty())
        };
        let mut state = if let Some(wait) = timeout {
            let (mut state, status) = self
                .ready
                .wait_timeout_while(state, wait, &mut idle)
                .map_err(|_| closed)?;
            if status.timed_out() && idle(&mut state) {
                return Err(RecvTimeoutError::Timeout);
            }
            state
        } else {
            self.ready.wait_while(state, idle).map_err(|_| closed)?
        };
        if !state.completed.is_empty() {
            return Err(RecvTimeoutError::Timeout);
        }
        // The owner finishes its active command before selecting another one.
        // Settle expired or cancelled reads even if the write queue stays busy.
        if state
            .read
            .as_ref()
            .and_then(OwnerCommand::read_rejection)
            .is_some()
        {
            return state.read.take().ok_or(closed);
        }
        if let Some(index) = selected {
            return Ok(self.take_write(&mut state, index));
        }
        state.read.take().ok_or(closed)
    }
}

#[cfg(unix)]
pub(super) fn run_owned_sink_worker(shared: Arc<owned_log::Shared>) {
    owned_log::run(shared);
}

#[derive(Clone)]
pub(super) struct CompletionQueue(Arc<ReservedCommands>);

impl CompletionQueue {
    pub(super) fn finish(&self, finished: Finished) {
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.completed.push_back(finished);
        self.0.ready.notify_one();
    }

    fn pop(&self, wait: bool) -> Option<Finished> {
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if wait {
            state = self
                .0
                .ready
                .wait_while(state, |s| s.completed.is_empty())
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state.completed.pop_front()
    }
}

type WaitingApply = (
    DurableSinkCheckpoint,
    SyncSender<EngineResult<DurableSinkApply>>,
);

type ActivePublications = HashMap<TopicPartition, Option<WaitingApply>>;

// An aged partial log group must still make progress with a permanently
// runnable hot partition. A unit here is one fully bounded apply command.
const MAX_APPLIES_BEFORE_SEAL: u8 = 4;

pub(super) struct Background {
    publisher: Arc<Publisher>,
    preferred_writes: u8,
    queue: CompletionQueue,
    // A deadline seal has no waiting apply. Both kinds of jobs fence writes
    // to their own partition, while the rest of the owner stays available.
    active: ActivePublications,
}

fn publication_error(error: TelemetryError) -> EngineError {
    match error {
        TelemetryError::ObjectStoreUnavailable(reason) => {
            EngineError::DurableSinkUnavailable(reason)
        }
        error => log_error_to_engine(error),
    }
}

impl Background {
    fn before_timer(&mut self) -> Option<OwnerCommand> {
        if self.publisher.owner_staging
            && self.preferred_writes < MAX_APPLIES_BEFORE_SEAL
            && let Some(write) = self.queue.0.take_ready_apply(&self.active)
        {
            self.preferred_writes += 1;
            return Some(write);
        }
        self.preferred_writes = 0;
        None
    }

    // A synchronous recovery flush can require every publication permit.
    // Install completions before waiting on those permits, even on a full queue.
    pub(super) fn before_flush(
        &mut self,
        stripe: &mut TelemetryStripeState,
        checkpoints: &Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>,
        journal: Option<&SinkJournal>,
    ) -> &Publisher {
        self.retire(stripe, checkpoints, journal, true);
        &self.publisher
    }

    fn retire(
        &mut self,
        stripe: &mut TelemetryStripeState,
        checkpoints: &Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>,
        journal: Option<&SinkJournal>,
        wait: bool,
    ) {
        while !self.active.is_empty() {
            let Some(finished) = self.queue.pop(wait) else {
                break;
            };
            let partition = finished.0.partition;
            let mut result = Transfer::install(stripe, finished);
            // One job holds exactly one complete group. If a single apply
            // crosses a hard limit, keep its response until all due prefixes
            // have committed. An unsealed suffix keeps its original timer.
            if result.is_ok() && partition.topic_id == crate::LOGS_TOPIC_ID {
                let next = self
                    .active
                    .get(&partition)
                    .and_then(Option::as_ref)
                    .map(|(next, _)| *next);
                match self
                    .publisher
                    .schedule(stripe, partition, next, &self.queue)
                {
                    // One follow-up group per ordinary turn. An explicit
                    // flush or a disconnect still drains the entire prefix.
                    Ok(true) if !wait && self.publisher.owner_staging => return,
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => result = Err(error),
                }
            }
            match self
                .active
                .remove(&partition)
                .expect("exactly one completion per admitted partition")
            {
                Some((next, response)) => {
                    let result = result
                        .map_err(publication_error)
                        .and_then(|count| finish_apply(stripe, checkpoints, journal, next, count));
                    let _ = response.send(result);
                }
                None => {
                    if let Err(error) = result {
                        stripe.logs.defer_log_seal(partition);
                        eprintln!("log deadline publication failed, retry scheduled: {error}");
                    } else if let Some(journal) = journal
                        && let Err(error) = release_journal_publications(stripe, journal)
                    {
                        eprintln!("log deadline journal release failed: {error}");
                    }
                }
            }
        }
    }
}

pub(super) fn run_sink_worker(
    mut stripe: TelemetryStripeState,
    checkpoints: Arc<Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>>,
    journal: Option<Arc<SinkJournal>>,
    active_log_partition_cache: Option<Arc<Mutex<ActiveLogPartitionCache>>>,
    validated_signal_cache: Arc<ValidatedSignalCache>,
    receiver: SinkCommandReceiver,
    publisher: Option<Arc<Publisher>>,
) {
    let mut background = publisher.map(|publisher| {
        let CommandReceiver::Reserved(receiver) = &receiver.0 else {
            unreachable!("background publication reserves writes");
        };
        Background {
            publisher,
            preferred_writes: 0,
            queue: CompletionQueue(Arc::clone(&receiver.0)),
            active: HashMap::new(),
        }
    });
    let mut apply_failure_reported = false;
    loop {
        if let Some(owner) = &mut background {
            owner.retire(&mut stripe, &checkpoints, journal.as_deref(), false);
        }
        let mut deadline = stripe.logs.next_log_seal();
        let due = deadline.filter(|(at, _)| *at <= Instant::now());
        let priority = due.and_then(|_| background.as_mut().and_then(Background::before_timer));
        if let Some((_, partition)) = due
            && priority.is_none()
        {
            let result = if let Some(owner) = &mut background {
                owner
                    .publisher
                    .schedule(&mut stripe, partition, None, &owner.queue)
                    .map(|scheduled| {
                        if scheduled {
                            owner.active.insert(partition, None);
                        }
                        0
                    })
            } else {
                stripe.logs.offload_log_partition(partition, true)
            };
            if let Err(error) = result {
                stripe.logs.defer_log_seal(partition);
                eprintln!("log deadline publication failed, retry scheduled: {error}");
            } else if background.is_none()
                && let Some(journal) = &journal
                && let Err(error) = release_journal_publications(&stripe, journal)
            {
                eprintln!("log deadline journal release failed: {error}");
            }
            // Give queued work and disconnects a turn between timed seals.
            deadline = stripe.logs.next_log_seal();
        }
        let pending = match priority.map(Ok).unwrap_or_else(|| {
            receiver.recv_until(
                deadline.map(|(at, _)| at),
                background.as_ref().map(|owner| &owner.active),
            )
        }) {
            Ok(command) => command,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => {
                if let Some(owner) = &mut background {
                    owner.retire(&mut stripe, &checkpoints, journal.as_deref(), true);
                }
                break;
            }
        };
        if let Some(error) = pending.read_rejection() {
            pending.reject_read(stripe.stream_shard_id, error);
            continue;
        }
        let _read_scope = pending
            .read_admission
            .as_ref()
            .map(|admission| ReadAdmission::enter(Some(admission)));
        if matches!(
            &pending.command,
            SinkCommand::Flush { .. }
                | SinkCommand::RetainObjectTier { .. }
                | SinkCommand::SelectedSourceOffsets { .. }
        ) && let Some(owner) = &mut background
        {
            owner.retire(&mut stripe, &checkpoints, journal.as_deref(), true);
        }
        match pending.command {
            #[cfg(test)]
            SinkCommand::VisitOwner(observe) => observe(),
            SinkCommand::Apply(mut command) => {
                let next = command.next;
                let partition = next.topic_partition;
                let result = (|| {
                    if let Some(result) = index_apply(
                        &mut stripe,
                        &checkpoints,
                        journal.as_deref(),
                        &validated_signal_cache,
                        &mut command,
                        background.as_mut(),
                    )? {
                        return Ok(Some(result));
                    }
                    if partition.topic_id == crate::LOGS_TOPIC_ID
                        && let Some(cache) = &active_log_partition_cache
                        && let Ok(mut cache) = cache.lock()
                    {
                        cache.invalidate();
                    }
                    let published = if let Some(owner) = &background {
                        if owner
                            .publisher
                            .schedule(&mut stripe, partition, Some(next), &owner.queue)
                            .map_err(publication_error)?
                        {
                            return Ok(None);
                        }
                        0
                    } else {
                        inline_publication(&mut stripe, next)?
                    };
                    finish_apply(
                        &mut stripe,
                        &checkpoints,
                        journal.as_deref(),
                        next,
                        published,
                    )
                    .map(Some)
                })();
                let result = match result {
                    Ok(None) => {
                        background
                            .as_mut()
                            .expect("scheduled a background job")
                            .active
                            .insert(partition, Some((next, command.response)));
                        continue;
                    }
                    Ok(Some(applied)) => Ok(applied),
                    Err(error) => Err(error),
                };
                if let Err(error) = &result {
                    if !apply_failure_reported {
                        eprintln!(
                            "shard-telemetry stripe {} durable apply failed and will be retried: {error}",
                            stripe.stream_shard_id
                        );
                    }
                    apply_failure_reported = true;
                } else {
                    apply_failure_reported = false;
                }
                let _ = command.response.send(result);
            }
            SinkCommand::Query { queries, response } => {
                let result = stripe.logs.query_partitions_checked(&queries);
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::QueryProjected {
                queries,
                include_typed_metadata,
                include_fields,
                response,
            } => {
                let result = stripe.logs.query_partitions_checked_projected_with_fields(
                    &queries,
                    include_typed_metadata,
                    include_fields,
                );
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::ScanLogs { request, response } => {
                let _ = response.send(stripe.logs.scan_window(request));
            }
            SinkCommand::ExchangeLogTier {
                partition,
                returning,
                response,
            } => {
                let _ = response.send(stripe.logs.exchange_log_tier(partition, returning));
            }
            SinkCommand::QueryProjectedSingle {
                query,
                include_typed_metadata,
                include_fields,
                response,
            } => {
                let result = stripe.logs.query_partitions_checked_projected_with_fields(
                    std::slice::from_ref(&query),
                    include_typed_metadata,
                    include_fields,
                );
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::QueryProjectedEach {
                queries,
                include_typed_metadata,
                include_fields,
                response,
            } => {
                let indexed_queries = queries
                    .iter()
                    .map(|indexed| indexed.index)
                    .collect::<Vec<_>>();
                let query_refs = queries
                    .iter()
                    .map(|indexed| &indexed.query)
                    .collect::<Vec<_>>();
                let result = stripe
                    .logs
                    .query_partition_refs_checked_projected_each_with_fields(
                        &query_refs,
                        include_typed_metadata,
                        include_fields,
                    )
                    .map(|matches| indexed_queries.into_iter().zip(matches).collect());
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::QueryMessagesTopK {
                queries,
                scorer,
                limit,
                response,
            } => {
                let result = stripe
                    .logs
                    .query_partitions_checked_messages_top_k(&queries, &scorer, limit);
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::QueryTraceIds { queries, response } => {
                let result = stripe.logs.query_partitions_checked_trace_ids(&queries);
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::CountQueries { queries, response } => {
                let result = stripe.logs.count_query_partitions_checked(&queries);
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::GroupQueries {
                queries,
                keys,
                response,
            } => {
                let result = stripe.logs.group_query_partitions_checked(&queries, &keys);
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::CountLogs {
                tenant,
                partitions,
                response,
            } => {
                let _ = response.send((
                    stripe.stream_shard_id,
                    stripe.logs.count_tenant_records(&tenant, &partitions),
                ));
            }
            SinkCommand::ActiveLogPartitions {
                tenant,
                range,
                stop,
                response,
            } => {
                let mut discover = || stripe.logs.tenant_partitions(&tenant, range);
                let result = match stop {
                    Some(stop) => ReadAdmission::with_scan_stop(stop, discover),
                    None => discover(),
                };
                let _ = response.send((stripe.stream_shard_id, result));
            }
            SinkCommand::QueryTraces { query, response } => {
                let _ = response.send(query_trace_stripe(&stripe, &query));
            }
            SinkCommand::QueryTraceProjected { query, response } => {
                let _ = response.send(query_trace_projected_stripe(&stripe, &query));
            }
            SinkCommand::QueryMetrics { query, response } => {
                let _ = response.send(query_metric_stripe(&stripe, &query));
            }
            SinkCommand::QueryMetricTimestamps { query, response } => {
                let _ = response.send(query_metric_timestamps_stripe(&stripe, &query));
            }
            SinkCommand::Correlate {
                query,
                signal_cutoffs,
                buffer,
                response,
            } => {
                let _ = response.send(query_correlation_stripe(
                    &stripe,
                    &query,
                    signal_cutoffs,
                    buffer,
                ));
            }
            SinkCommand::Flush { response } => {
                let mut result = flush_object_tiers(
                    &mut stripe,
                    background.as_ref().map(|owner| owner.publisher.as_ref()),
                    &checkpoints,
                );
                if let Some(journal) = &journal {
                    let released = release_journal_publications(&stripe, journal);
                    if result.is_ok()
                        && let Err(error) = released
                    {
                        result = Err(error);
                    }
                }
                let _ = response.send(result);
            }
            SinkCommand::SelectedSourceOffsets {
                shard_count,
                response,
            } => {
                let _ = response.send(selected_source_offsets(&stripe, shard_count));
            }
            SinkCommand::RetainObjectTier {
                signal_cutoffs,
                max_payload_bytes_per_partition,
                response,
            } => {
                let _ = response.send(retain_object_tiers(
                    &mut stripe,
                    signal_cutoffs,
                    max_payload_bytes_per_partition,
                ));
            }
            SinkCommand::RetainedPayloadBytes { response } => {
                let bytes = stripe
                    .logs
                    .retained_payload_bytes()
                    .saturating_add(stripe.traces.retained_payload_bytes())
                    .saturating_add(stripe.metrics.retained_payload_bytes());
                let _ = response.send(Ok(bytes));
            }
        }
    }
}

fn selected_source_offsets(
    stripe: &TelemetryStripeState,
    shard_count: NonZeroU32,
) -> TelemetryResult<Vec<(TopicPartition, LogicalOffset)>> {
    let mut offsets = Vec::new();
    let mut record = |partition: TopicPartition, checkpoint: TierCheckpoint| {
        if partition.partition_id.get() % shard_count.get() == stripe.stream_shard_id.get() {
            offsets.push((partition, LogicalOffset::new(checkpoint.next_offset)));
        }
    };
    stripe
        .logs
        .visit_published_checkpoints(|partition, checkpoint| {
            record(partition, checkpoint);
            Ok(())
        })?;
    for state in stripe.signal_tiers.values() {
        for (&partition, tier) in &state.tiers {
            if let Some(checkpoint) = tier.durable_checkpoint() {
                record(partition, checkpoint);
            }
        }
    }
    Ok(offsets)
}

#[cfg(test)]
mod log_replies;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::production::{ProductionRuntime, ServiceLifecycle, SingleTenantConfig};

    fn retained_payload_bytes() -> SinkCommand {
        let (response, _) = sync_channel(1);
        SinkCommand::RetainedPayloadBytes { response }
    }

    fn flush() -> SinkCommand {
        let (response, _) = sync_channel(1);
        SinkCommand::Flush { response }
    }

    fn next_command(receiver: &SinkCommandReceiver) -> Option<SinkCommand> {
        receiver.recv().map(|pending| pending.command)
    }

    fn partition(id: u32) -> TopicPartition {
        TopicPartition::new(
            crate::LOGS_TOPIC_ID,
            shard_stream_core::LogicalPartitionId::new(id),
        )
    }

    fn apply(id: u32) -> SinkCommand {
        let (response, _) = sync_channel(1);
        let checkpoint = DurableSinkCheckpoint::initial(partition(id));
        SinkCommand::Apply(SinkApplyCommand {
            expected: checkpoint,
            next: checkpoint,
            appends: vec![],
            response,
        })
    }

    #[test]
    fn placed_owner_bounds_write_priority_before_due_seals_and_respects_flush() {
        let (sender, rx) = sink_command_channel(8, true);
        let CommandReceiver::Reserved(receiver) = &rx.0 else {
            panic!("reserved owner queue required");
        };
        let mut owner = Background {
            publisher: Arc::new(
                Publisher::new(1, 4 << 20, 2 << 20, true, None).expect("publisher"),
            ),
            queue: CompletionQueue(Arc::clone(&receiver.0)),
            active: ActivePublications::from([(partition(0), None)]),
            preferred_writes: 0,
        };
        sender.send(apply(0)).expect("held");
        for _ in 0..5 {
            sender.send(apply(1)).expect("hot partition");
        }
        sender.send(flush()).expect("barrier");
        sender.send(apply(2)).expect("after flush");
        for _ in 0..4 {
            assert!(matches!(owner.before_timer().map(|c| c.command),
                Some(SinkCommand::Apply(c)) if c.next.topic_partition == partition(1)));
        }
        assert!(owner.before_timer().is_none());
        assert_eq!(sender.queued_writes(), 4);
        assert!(matches!(owner.before_timer().map(|c| c.command),
            Some(SinkCommand::Apply(c)) if c.next.topic_partition == partition(1)));
        assert!(owner.before_timer().is_none());
        assert_eq!(sender.queued_writes(), 3);
        eprintln!("four ready writes before a due seal, blocked partition and flush fence held");
    }

    #[test]
    fn blocked_apply_keeps_its_slot_and_fences_flush_through_disconnect() {
        let (sender, receiver) = sink_command_channel(3, true);
        sender.send(apply(0)).expect("held");
        sender.send(flush()).expect("flush barrier");
        sender.send(apply(1)).expect("after flush");
        let active = ActivePublications::from([(partition(0), None)]);
        let wait = || receiver.recv_until(Some(Instant::now()), Some(&active));
        assert!(matches!(wait(), Err(RecvTimeoutError::Timeout)));
        assert_eq!(sender.queued_writes(), 3);
        drop(sender);
        assert!(matches!(wait(), Err(RecvTimeoutError::Timeout)));
        assert!(
            matches!(next_command(&receiver), Some(SinkCommand::Apply(c)) if c.next.topic_partition == partition(0))
        );
        assert!(matches!(
            next_command(&receiver),
            Some(SinkCommand::Flush { .. })
        ));
        assert!(
            matches!(next_command(&receiver), Some(SinkCommand::Apply(c)) if c.next.topic_partition == partition(1))
        );
        assert!(receiver.recv().is_none());
    }

    #[test]
    fn bounded_owner_reserves_write_capacity_and_dispatches_writes_first() {
        let (sender, receiver) = sink_command_channel(1, true);
        sender
            .send(retained_payload_bytes())
            .expect("queue one read");
        assert_eq!(
            sender.send(retained_payload_bytes()),
            Err(SinkCommandSendError::ReadBusy)
        );
        sender
            .send(flush())
            .expect("read leaves the write slot free");
        drop(sender);

        assert!(matches!(
            next_command(&receiver),
            Some(SinkCommand::Flush { .. })
        ));
        assert!(matches!(
            next_command(&receiver),
            Some(SinkCommand::RetainedPayloadBytes { .. })
        ));
        assert!(receiver.recv().is_none());
    }

    #[test]
    fn legacy_owner_keeps_fifo_dispatch() {
        let (sender, receiver) = sink_command_channel(2, false);
        sender.send(retained_payload_bytes()).expect("queue a read");
        sender.send(flush()).expect("queue a flush");
        assert!(matches!(
            next_command(&receiver),
            Some(SinkCommand::RetainedPayloadBytes { .. })
        ));
        assert!(matches!(
            next_command(&receiver),
            Some(SinkCommand::Flush { .. })
        ));
    }

    #[test]
    fn bounded_owner_receiver_drop_releases_pending_callers() {
        let (sender, receiver) = sink_command_channel(1, true);
        let (response, waiting) = sync_channel(1);
        sender
            .send(SinkCommand::Flush { response })
            .expect("queue a flush");

        drop(receiver);

        assert!(waiting.recv().is_err());
        assert_eq!(sender.send(flush()), Err(SinkCommandSendError::Closed));
    }

    fn bounded_read_runtime(query_timeout: Duration) -> ProductionRuntime {
        let lifecycle = Arc::new(ServiceLifecycle::new());
        let runtime = ProductionRuntime::new(
            SingleTenantConfig {
                tenant: Arc::from("production"),
                bearer_token: Arc::from("0123456789abcdef"),
                max_http_in_flight: 2,
                max_ingest_in_flight: 1,
                max_query_in_flight: 1,
                ingest_bytes_per_second: 0,
                ingest_burst_bytes: 0,
                max_tail_subscribers: 1,
                max_native_connections: 1,
                query_timeout,
                native_auth_timeout: Duration::from_secs(5),
            },
            Arc::clone(&lifecycle),
        )
        .expect("runtime")
        .with_read_memory_budget(64, 64)
        .expect("bounded read allowance");
        lifecycle.mark_ready();
        runtime
    }

    #[test]
    fn queued_and_active_owner_reads_keep_the_physical_admission() {
        let runtime = bounded_read_runtime(Duration::from_secs(30));
        let (sender, receiver) = sink_command_channel(1, true);
        let admission = runtime.try_budgeted_read().expect("read memory");
        ReadAdmission::with_current(Some(&admission), || {
            sender.send(retained_payload_bytes()).expect("queue a read");
        });
        drop(admission);
        assert!(runtime.try_budgeted_read().is_none());

        let active_read = receiver.recv().expect("owner selects the read");
        assert!(runtime.try_budgeted_read().is_none());
        drop(active_read);
        assert!(runtime.try_budgeted_read().is_some());
    }

    #[test]
    fn cancelled_owner_read_settles_before_releasing_its_budget() {
        let runtime = bounded_read_runtime(Duration::from_secs(30));
        let admission = runtime.try_budgeted_read().expect("read memory");
        let (sender, receiver) = sink_command_channel(1, true);
        let (response, reply) = sync_channel(1);
        ReadAdmission::with_current(Some(&admission), || {
            sender
                .send(SinkCommand::RetainedPayloadBytes { response })
                .expect("queued");
        });
        sender.send(flush()).expect("queue a write");
        admission.cancel();
        drop(admission);
        assert!(runtime.try_budgeted_read().is_none());

        let queued = receiver.recv().expect("pending read");
        let reason = queued.read_rejection().expect("caller has gone");
        queued.reject_read(ShardId::new(0), reason);
        assert!(matches!(
            reply.recv().expect("owner replied"),
            Err(TelemetryError::QueryWorkerUnavailable(message)) if message == "scan consumer stopped"
        ));
        assert!(runtime.try_budgeted_read().is_some());
        assert!(matches!(
            next_command(&receiver),
            Some(SinkCommand::Flush { .. })
        ));
    }

    #[test]
    fn bounded_owner_settles_expired_reads_with_writes_pending() {
        let runtime = bounded_read_runtime(Duration::from_nanos(1));
        let admission = runtime.try_budgeted_read().expect("read memory");
        let (sender, receiver) = sink_command_channel(1, true);
        let (response, reply) = sync_channel(1);
        ReadAdmission::with_current(Some(&admission), || {
            sender
                .send(SinkCommand::RetainedPayloadBytes { response })
                .expect("queue a read");
        });
        sender.send(flush()).expect("queue a write");
        thread::sleep(
            admission
                .deadline()
                .saturating_duration_since(Instant::now()),
        );
        drop(admission);

        let expired = receiver.recv().expect("settle the expired read");
        let error = expired.read_rejection().expect("expired read");
        expired.reject_read(ShardId::new(0), error);
        assert!(matches!(
            reply.recv().expect("read response"),
            Err(TelemetryError::QueryWorkerUnavailable(message)) if message == "stripe read deadline exceeded"
        ));
        assert!(runtime.try_budgeted_read().is_some());
        assert!(matches!(
            next_command(&receiver),
            Some(SinkCommand::Flush { .. })
        ));
    }
}
