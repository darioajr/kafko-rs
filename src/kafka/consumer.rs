//! Fetch-based consumer: partition discovery or pinning, group membership,
//! offset resolution and concurrent per-leader fetches.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use futures::future::join_all;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::{
    BrokerId, FetchRequest, FetchResponse, ListOffsetsRequest, ListOffsetsResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;

use super::client::{Client, Target};
use super::conn::error_text;
use super::group::{GroupMember, TopicPartitionKey};
use super::records::{Record, decode_partition_with};
use super::{ClientOptions, Event};

const FETCH_MAX_WAIT_MS: i32 = 500;
const FETCH_MAX_BYTES: i32 = 50 * 1024 * 1024;
const PARTITION_MAX_BYTES: i32 = 1024 * 1024;
const METADATA_REFRESH: Duration = Duration::from_secs(30);
const MISSING_TOPIC_RETRY: Duration = Duration::from_secs(1);
const ERROR_BACKOFF: Duration = Duration::from_millis(500);

const EARLIEST: i64 = -2;
const LATEST: i64 = -1;

// Partition-level fetch errors that mean "refresh metadata and retry".
const OFFSET_OUT_OF_RANGE: i16 = 1;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const LEADER_NOT_AVAILABLE: i16 = 5;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const REPLICA_NOT_AVAILABLE: i16 = 9;
const KAFKA_STORAGE_ERROR: i16 = 56;
const FENCED_LEADER_EPOCH: i16 = 74;
const UNKNOWN_LEADER_EPOCH: i16 = 75;
const OFFSET_NOT_AVAILABLE: i16 = 78;

/// How the consumer picks its partitions and starting offsets.
///
/// * `partition` set: pins to that partition of the first topic, starting at
///   `offset` when given, otherwise at the reset position. No group is used.
/// * otherwise: every partition of every topic (or the group's share of them
///   when `group` is set), starting at the committed offset or the reset
///   position.
#[derive(Debug, Clone, Default)]
pub struct ConsumeOptions {
    pub topics: Vec<String>,
    pub group: Option<String>,
    /// Commit offsets explicitly stored by the caller before the next poll and on close.
    pub auto_commit: bool,
    pub from_beginning: bool,
    pub partition: Option<i32>,
    pub offset: Option<i64>,
}

pub struct Consumer {
    client: Arc<Client>,
    opts: ConsumeOptions,
    reset: i64,
    group: Option<GroupMember>,
    /// Only acknowledged records are eligible for commit.
    pending: BTreeMap<TopicPartitionKey, i64>,
    /// Earliest fetched offset in the current poll, for store_offset validation.
    fetched: HashMap<TopicPartitionKey, i64>,
    /// Assigned partitions and their next fetch offset (None = to resolve).
    positions: BTreeMap<TopicPartitionKey, Option<i64>>,
    leaders: HashMap<TopicPartitionKey, i32>,
    last_metadata: Option<Instant>,
    metadata_stale: bool,
    warned_missing: BTreeSet<String>,
}

impl Consumer {
    /// Builds the consumer and checks that the cluster is reachable.
    pub async fn connect(client_opts: &ClientOptions, opts: ConsumeOptions) -> Result<Self> {
        if opts.topics.is_empty() {
            bail!("no topics specified");
        }
        if opts.offset.is_some() && opts.partition.is_none() {
            bail!("--offset requires --partition");
        }
        if opts.auto_commit
            && (opts.group.as_deref().is_none_or(str::is_empty) || opts.partition.is_some())
        {
            bail!("auto commit requires a group without a pinned partition");
        }
        let client = Arc::new(Client::new(client_opts)?);
        let md = client.metadata(Some(&opts.topics)).await?;
        if let Some(p) = opts.partition {
            let topic = &opts.topics[0];
            if let Some(t) = md.topics.get(topic).filter(|t| t.error_code == 0)
                && !t.partitions.contains_key(&p)
            {
                bail!("partition {p} does not exist in topic {topic:?}");
            }
        }

        // Explicit offsets reset to the start when out of range (franz-go's
        // default); otherwise --from-beginning picks the reset position.
        let reset = if opts.from_beginning || opts.offset.is_some() {
            EARLIEST
        } else {
            LATEST
        };
        let group = match (&opts.group, opts.partition) {
            (Some(g), None) if !g.is_empty() => Some(GroupMember::new(g, &opts.topics)),
            _ => None,
        };
        let mut positions = BTreeMap::new();
        if let Some(p) = opts.partition {
            positions.insert((opts.topics[0].clone(), p), opts.offset);
        }
        Ok(Consumer {
            client,
            opts,
            reset,
            group,
            pending: BTreeMap::new(),
            fetched: HashMap::new(),
            positions,
            leaders: HashMap::new(),
            last_metadata: None,
            metadata_stale: true,
            warned_missing: BTreeSet::new(),
        })
    }

    /// Runs one poll cycle and returns records and non-fatal errors.
    /// Never returns an empty vector without having waited a little.
    pub async fn poll(&mut self) -> Vec<Event> {
        let mut events = Vec::new();
        self.poll_into(&mut events).await;
        events
    }

    /// Like [`poll`](Self::poll), but appends to `events`. Reusing one buffer
    /// across polls keeps the allocation (several MB per full fetch) instead
    /// of allocating and growing a new vector every cycle, which the system
    /// allocator may not hand back promptly.
    pub async fn poll_into(&mut self, events: &mut Vec<Event>) {
        self.fetched.clear();
        if self.opts.auto_commit
            && !self.pending.is_empty()
            && self.group.as_ref().is_some_and(|g| !g.needs_join())
            && let Err(e) = self.commit().await
        {
            events.push(Event::Error(e.context("auto commit")));
            tokio::time::sleep(ERROR_BACKOFF).await;
            return;
        }
        if let Err(e) = self.prepare(events).await {
            events.push(Event::Error(e));
            tokio::time::sleep(ERROR_BACKOFF).await;
            return;
        }

        // Group partitions with a known position by leader.
        let mut by_leader: BTreeMap<i32, Vec<(TopicPartitionKey, i64)>> = BTreeMap::new();
        for (tp, pos) in &self.positions {
            if let (Some(pos), Some(&leader)) = (pos, self.leaders.get(tp))
                && leader >= 0
            {
                by_leader
                    .entry(leader)
                    .or_default()
                    .push((tp.clone(), *pos));
            }
        }
        if by_leader.is_empty() {
            tokio::time::sleep(MISSING_TOPIC_RETRY).await;
            self.metadata_stale = true;
            return;
        }

        let client = &self.client;
        let results = join_all(by_leader.into_iter().map(|(leader, parts)| async move {
            let resp = fetch(client, leader, &parts).await;
            (leader, parts, resp)
        }))
        .await;

        let mut had_error = false;
        for (leader, parts, resp) in results {
            match resp {
                Ok(resp) => self.handle_fetch(resp, &parts, events),
                Err(e) => {
                    had_error = true;
                    self.metadata_stale = true;
                    events.push(Event::Error(
                        e.context(format!("fetch from broker {leader}")),
                    ));
                }
            }
        }
        if had_error {
            tokio::time::sleep(ERROR_BACKOFF).await;
        }
    }

    /// Group membership, partition discovery, leader lookup and offset
    /// resolution, as needed.
    async fn prepare(&mut self, events: &mut Vec<Event>) -> Result<()> {
        if let Some(group) = self.group.as_mut()
            && group.heartbeat_if_due(&self.client).await?
        {
            // A previous generation cannot authorize writes after a rebalance.
            if !self.pending.is_empty() {
                self.pending.clear();
                events.push(Event::Error(anyhow!(
                    "rebalance discarded uncommitted offsets"
                )));
            }
            let assigned = group.join(&self.client).await?;
            let fresh: Vec<TopicPartitionKey> = assigned
                .iter()
                .filter(|tp| !self.positions.contains_key(*tp))
                .cloned()
                .collect();
            let committed = if fresh.is_empty() {
                HashMap::new()
            } else {
                match group.committed_offsets(&self.client, &fresh).await {
                    Ok(offsets) => offsets,
                    Err(e) => {
                        group.leave(&self.client).await;
                        return Err(e);
                    }
                }
            };
            let keep: BTreeSet<&TopicPartitionKey> = assigned.iter().collect();
            self.positions.retain(|tp, _| keep.contains(tp));
            for tp in fresh {
                let off = committed.get(&tp).copied().filter(|o| *o >= 0);
                self.positions.insert(tp, off);
            }
            self.metadata_stale = true;
        }

        let refresh_due = self
            .last_metadata
            .is_none_or(|t| t.elapsed() >= METADATA_REFRESH);
        if self.metadata_stale || refresh_due {
            self.refresh_metadata(events).await?;
        }

        let unresolved: Vec<TopicPartitionKey> = self
            .positions
            .iter()
            .filter(|(tp, p)| p.is_none() && self.leaders.get(*tp).is_some_and(|l| *l >= 0))
            .map(|(tp, _)| tp.clone())
            .collect();
        if !unresolved.is_empty() {
            self.resolve_offsets(&unresolved).await?;
        }
        Ok(())
    }

    async fn refresh_metadata(&mut self, events: &mut Vec<Event>) -> Result<()> {
        let md = self.client.metadata(Some(&self.opts.topics)).await?;
        self.last_metadata = Some(Instant::now());
        self.metadata_stale = false;
        self.leaders.clear();

        let discover = self.group.is_none() && self.opts.partition.is_none();
        for topic in &self.opts.topics {
            let meta = md.topics.get(topic).filter(|t| t.error_code == 0);
            let Some(meta) = meta else {
                if self.warned_missing.insert(topic.clone()) {
                    let code = md
                        .topics
                        .get(topic)
                        .map_or(UNKNOWN_TOPIC_OR_PARTITION, |t| t.error_code);
                    events.push(Event::Error(anyhow!(
                        "topic {topic:?} unavailable ({}); waiting for it",
                        error_text(code)
                    )));
                }
                continue;
            };
            self.warned_missing.remove(topic);
            for (p, pm) in &meta.partitions {
                let tp = (topic.clone(), *p);
                self.leaders.insert(tp.clone(), pm.leader);
                if discover {
                    self.positions.entry(tp).or_insert(None);
                }
            }
        }
        Ok(())
    }

    /// Resolves the reset position (earliest/latest) via ListOffsets.
    async fn resolve_offsets(&mut self, parts: &[TopicPartitionKey]) -> Result<()> {
        let mut by_leader: BTreeMap<i32, Vec<&TopicPartitionKey>> = BTreeMap::new();
        for tp in parts {
            if let Some(&l) = self.leaders.get(tp) {
                by_leader.entry(l).or_default().push(tp);
            }
        }
        let reset = self.reset;
        for (leader, tps) in by_leader {
            let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
            for (t, p) in &tps {
                topics.entry(t.as_str()).or_default().push(*p);
            }
            let resp = list_offsets(&self.client, leader, &topics, reset).await?;
            for t in resp.topics {
                for p in t.partitions {
                    let tp = (t.name.0.to_string(), p.partition_index);
                    match p.error_code {
                        0 => {
                            if let Some(slot) = self.positions.get_mut(&tp) {
                                *slot = Some(p.offset);
                            }
                        }
                        NOT_LEADER_OR_FOLLOWER
                        | LEADER_NOT_AVAILABLE
                        | UNKNOWN_TOPIC_OR_PARTITION
                        | FENCED_LEADER_EPOCH
                        | UNKNOWN_LEADER_EPOCH
                        | OFFSET_NOT_AVAILABLE => {
                            self.metadata_stale = true;
                        }
                        code => bail!("list offsets {}/{}: {}", tp.0, tp.1, error_text(code)),
                    }
                }
            }
        }
        Ok(())
    }

    fn handle_fetch(
        &mut self,
        resp: FetchResponse,
        requested: &[(TopicPartitionKey, i64)],
        events: &mut Vec<Event>,
    ) {
        if resp.error_code != 0 {
            events.push(Event::Error(anyhow!(
                "fetch: {}",
                error_text(resp.error_code)
            )));
            self.metadata_stale = true;
            return;
        }
        let offsets: HashMap<&TopicPartitionKey, i64> =
            requested.iter().map(|(tp, o)| (tp, *o)).collect();
        for t in resp.responses {
            let topic = t.topic.0.to_string();
            for p in t.partitions {
                let tp = (topic.clone(), p.partition_index);
                let Some(&fetch_offset) = offsets.get(&tp) else {
                    continue;
                };
                match p.error_code {
                    0 => {}
                    OFFSET_OUT_OF_RANGE => {
                        if let Some(slot) = self.positions.get_mut(&tp) {
                            *slot = None;
                        }
                        continue;
                    }
                    UNKNOWN_TOPIC_OR_PARTITION
                    | LEADER_NOT_AVAILABLE
                    | NOT_LEADER_OR_FOLLOWER
                    | REPLICA_NOT_AVAILABLE
                    | KAFKA_STORAGE_ERROR
                    | FENCED_LEADER_EPOCH
                    | UNKNOWN_LEADER_EPOCH => {
                        self.metadata_stale = true;
                        continue;
                    }
                    code => {
                        events.push(Event::Error(anyhow!(
                            "fetch {topic}/{}: {}",
                            p.partition_index,
                            error_text(code)
                        )));
                        continue;
                    }
                }
                let Some(data) = p.records else { continue };
                let start = events.len();
                let decoded =
                    decode_partition_with(&topic, p.partition_index, data, fetch_offset, |r| {
                        events.push(Event::Record(r))
                    });
                match decoded {
                    Ok(next) => {
                        // Only advance if the partition is still ours.
                        if let Some(slot) = self.positions.get_mut(&tp)
                            && *slot == Some(fetch_offset)
                        {
                            *slot = Some(next);
                            if self.group.is_some() && events.len() > start {
                                self.fetched.insert(tp, fetch_offset);
                            }
                        }
                    }
                    Err(e) => {
                        // Drop the partial partition: it is fetched again.
                        events.truncate(start);
                        events.push(Event::Error(e));
                    }
                }
            }
        }
    }

    /// Mark a processed record and all earlier records on its partition.
    /// Call before polling again. Fetching alone never advances committed offsets.
    pub fn store_offset(&mut self, record: &Record) -> Result<()> {
        if self.group.as_ref().is_none_or(|g| g.needs_join()) {
            bail!("offsets require an active consumer group")
        }
        let tp = (record.topic.clone(), record.partition);
        if record.offset < 0
            || self
                .fetched
                .get(&tp)
                .is_none_or(|first| record.offset < *first)
            || self
                .positions
                .get(&tp)
                .copied()
                .flatten()
                .is_none_or(|next| record.offset >= next)
        {
            bail!("record is outside the fetched assignment");
        }
        let next = record.offset + 1;
        self.pending
            .entry(tp)
            .and_modify(|v| *v = (*v).max(next))
            .or_insert(next);
        Ok(())
    }

    /// Synchronously commit stored offsets. On failure callers can retry while still assigned.
    pub async fn commit(&mut self) -> Result<()> {
        let Some(group) = self.group.as_mut() else {
            bail!("commit requires a consumer group")
        };
        if !self.pending.is_empty() {
            group.commit(&self.client, &self.pending).await?;
            self.pending.clear();
        }
        Ok(())
    }

    /// Commit acknowledged records if requested, then leave even if the commit failed.
    pub async fn close(&mut self) -> Result<()> {
        let result = if self.opts.auto_commit {
            self.commit().await
        } else {
            Ok(())
        };
        if let Some(g) = self.group.as_mut() {
            g.leave(&self.client).await;
        }
        self.pending.clear();
        self.fetched.clear();
        if self.group.is_some() {
            self.positions.clear();
        }
        result
    }
}

pub(crate) async fn list_offsets(
    client: &Client,
    leader: i32,
    topics: &BTreeMap<&str, Vec<i32>>,
    reset: i64,
) -> Result<ListOffsetsResponse> {
    client
        .call(Target::Node(leader), |_| {
            Ok(ListOffsetsRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_topics(
                    topics
                        .iter()
                        .map(|(t, ps)| {
                            ListOffsetsTopic::default()
                                .with_name(TopicName(StrBytes::from_string(t.to_string())))
                                .with_partitions(
                                    ps.iter()
                                        .map(|p| {
                                            ListOffsetsPartition::default()
                                                .with_partition_index(*p)
                                                .with_timestamp(reset)
                                        })
                                        .collect(),
                                )
                        })
                        .collect(),
                ))
        })
        .await
}

async fn fetch(
    client: &Client,
    leader: i32,
    parts: &[(TopicPartitionKey, i64)],
) -> Result<FetchResponse> {
    let mut topics: BTreeMap<&str, Vec<FetchPartition>> = BTreeMap::new();
    for ((t, p), off) in parts {
        topics.entry(t.as_str()).or_default().push(
            FetchPartition::default()
                .with_partition(*p)
                .with_fetch_offset(*off)
                .with_partition_max_bytes(PARTITION_MAX_BYTES),
        );
    }
    let topics: Vec<FetchTopic> = topics
        .into_iter()
        .map(|(t, ps)| {
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_string(t.to_string())))
                .with_partitions(ps)
        })
        .collect();
    client
        .call(Target::Node(leader), |_| {
            Ok(FetchRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_max_wait_ms(FETCH_MAX_WAIT_MS)
                .with_min_bytes(1)
                .with_max_bytes(FETCH_MAX_BYTES)
                .with_isolation_level(0)
                .with_topics(topics.clone()))
        })
        .await
}

/// Convenience used by the TUI and tests: the records only, errors dropped.
pub fn records_only(events: Vec<Event>) -> Vec<Record> {
    events
        .into_iter()
        .filter_map(|e| match e {
            Event::Record(r) => Some(r),
            Event::Error(_) => None,
        })
        .collect()
}
