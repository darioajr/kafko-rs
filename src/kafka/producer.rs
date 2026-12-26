//! Batching producer with Java-compatible key partitioning.
//!
//! Records are grouped per partition into v2 record batches of up to
//! `batch_bytes`. A batch is sealed when it is full or when `linger` has
//! passed since its first record, and sent at once on a free connection to
//! its leader: up to [`LANES`] produce requests per broker are in flight,
//! each on its own connection and carrying one batch for every partition that
//! has one ready. Meanwhile new records keep being accumulated, so reading
//! input, encoding and the network overlap.
//!
//! A partition never has more than one batch in flight, and a batch that
//! fails with a retriable error goes back to the front of its partition's
//! queue. The order of records within a partition is therefore preserved,
//! retries included. Delivery is at least once: a request that timed out may
//! have been written and is sent again.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{ProduceRequest, TopicName};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use super::ClientOptions;
use super::client::{Client, Target};
use super::conn::{KafkaError, error_text};
use super::records::{encode_records, new_record, partition_for_key};

const PRODUCE_TIMEOUT_MS: i32 = 10_000;
const MAX_ATTEMPTS: u32 = 6;

/// Default time a batch waits for more records before it is sent.
pub const DEFAULT_LINGER: Duration = Duration::from_millis(5);
/// Default batch size. Brokers reject batches over `message.max.bytes`
/// (1 MiB + 12 by default), and the size estimate below errs on the large
/// side, so this stays under it.
pub const DEFAULT_BATCH_BYTES: usize = 1_000_000;
/// Concurrent produce requests (and connections) per broker.
pub const LANES: usize = 5;
/// Upper bound for one produce request (brokers accept 100 MiB by default).
const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Records buffered but not yet acknowledged; `send` waits above this.
const MAX_BUFFERED_BYTES: usize = 64 * 1024 * 1024;
/// Minimum interval between metadata refreshes after errors.
const REFRESH_INTERVAL: Duration = Duration::from_millis(100);

// Retriable produce errors.
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const LEADER_NOT_AVAILABLE: i16 = 5;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const REQUEST_TIMED_OUT: i16 = 7;
const NOT_ENOUGH_REPLICAS: i16 = 19;
const NOT_ENOUGH_REPLICAS_AFTER_APPEND: i16 = 20;
const KAFKA_STORAGE_ERROR: i16 = 56;

#[derive(Debug, Clone, Default)]
pub struct ProducerOptions {
    /// all | leader | none (default: all)
    pub required_acks: String,
    /// none | gzip | snappy | lz4 | zstd (default: none)
    pub compression: String,
    /// How long a batch waits for more records (default: [`DEFAULT_LINGER`]).
    pub linger: Option<Duration>,
    /// Target batch size in bytes (default: [`DEFAULT_BATCH_BYTES`]).
    pub batch_bytes: Option<usize>,
}

#[derive(Debug, Clone, Default)]
pub struct ProduceRecord {
    /// Unix milliseconds. None selects the current time, Some(0) is the epoch.
    pub timestamp_ms: Option<i64>,
    pub topic: String,
    /// Explicit partition; `None` hashes the key (murmur2) or, for unkeyed
    /// records, uses a sticky partition that changes with every batch.
    pub partition: Option<i32>,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Bytes)>,
}

pub fn parse_acks(s: &str) -> Result<i16> {
    match s {
        "" | "all" => Ok(-1),
        "leader" => Ok(1),
        "none" => Ok(0),
        other => bail!("invalid acks {other:?} (use all|leader|none)"),
    }
}

pub fn parse_compression(s: &str) -> Result<Compression> {
    match s {
        "" | "none" => Ok(Compression::None),
        "gzip" => Ok(Compression::Gzip),
        "snappy" => Ok(Compression::Snappy),
        "lz4" => Ok(Compression::Lz4),
        "zstd" => Ok(Compression::Zstd),
        other => bail!("invalid compression {other:?} (use none|gzip|snappy|lz4|zstd)"),
    }
}

struct Route {
    /// partition id → leader
    leaders: HashMap<i32, i32>,
    /// sorted partition ids
    partitions: Vec<i32>,
}

/// Per-partition accumulator.
#[derive(Default)]
struct PartState {
    open: Vec<super::Record>,
    open_bytes: usize,
    open_since: Option<Instant>,
    sealed: VecDeque<Sealed>,
    in_flight: bool,
}

/// An encoded batch waiting for (or in) a produce request.
struct Sealed {
    data: Bytes,
    records: u64,
    /// Estimated size, as counted in `buffered`.
    bytes: usize,
    attempts: u32,
    not_before: Instant,
}

enum Outcome {
    Acked,
    Retry(anyhow::Error),
    Fail(anyhow::Error),
}

/// A batch on its way to a broker: topic, partition, batch.
type Outgoing = (String, i32, Sealed);
/// Result of refreshing one topic's metadata.
type Refreshed = (String, Result<Route>);

struct Completion {
    leader: i32,
    lane: usize,
    results: Vec<(String, i32, Sealed, Outcome)>,
}

pub struct Producer {
    client: Arc<Client>,
    acks: i16,
    compression: Compression,
    linger: Duration,
    batch_bytes: usize,
    routes: HashMap<String, Route>,
    sticky: HashMap<String, i32>,
    parts: BTreeMap<String, BTreeMap<i32, PartState>>,
    /// (broker, lane) pairs with a request in flight.
    busy: HashSet<(i32, usize)>,
    inflight: JoinSet<Completion>,
    buffered: usize,
    sent: u64,
    acked: u64,
    failed: Option<String>,
    stale: HashSet<String>,
    next_refresh: Instant,
    /// Metadata refresh for `stale` topics, run as a task so that dropping a
    /// `tick` future cannot cancel it halfway.
    refreshing: Option<JoinHandle<Vec<Refreshed>>>,
}

impl Producer {
    pub fn new(client_opts: &ClientOptions, opts: &ProducerOptions) -> Result<Self> {
        let acks = parse_acks(&opts.required_acks)?;
        let compression = parse_compression(&opts.compression)?;
        let batch_bytes = opts.batch_bytes.unwrap_or(DEFAULT_BATCH_BYTES);
        if batch_bytes == 0 {
            bail!("batch size must be greater than 0");
        }
        Ok(Producer {
            client: Arc::new(Client::new(client_opts)?),
            acks,
            compression,
            linger: opts.linger.unwrap_or(DEFAULT_LINGER),
            batch_bytes,
            routes: HashMap::new(),
            sticky: HashMap::new(),
            parts: BTreeMap::new(),
            busy: HashSet::new(),
            inflight: JoinSet::new(),
            buffered: 0,
            sent: 0,
            acked: 0,
            failed: None,
            stale: HashSet::new(),
            next_refresh: Instant::now(),
            refreshing: None,
        })
    }

    /// Records accepted by [`send`](Self::send).
    pub fn sent(&self) -> u64 {
        self.sent
    }

    /// Records acknowledged by the brokers (with acks=none: written to the
    /// socket).
    pub fn acked(&self) -> u64 {
        self.acked
    }

    /// Whether records are buffered or requests are in flight, i.e. whether
    /// [`tick`](Self::tick) has something to do.
    pub fn has_work(&self) -> bool {
        !self.inflight.is_empty()
            || self
                .parts
                .values()
                .flat_map(|ps| ps.values())
                .any(|st| !st.open.is_empty() || !st.sealed.is_empty())
    }

    /// Queues one record. Returns quickly unless the buffer is full, in which
    /// case it waits for acknowledgements. Fails if an earlier batch failed.
    pub async fn send(&mut self, rec: ProduceRecord) -> Result<()> {
        self.check()?;
        self.ensure_route(&rec.topic).await?;
        let route = &self.routes[&rec.topic];
        let partition = pick_partition(&mut self.sticky, route, &rec)?;
        let size = estimate_size(&rec);
        let timestamp = rec.timestamp_ms.unwrap_or_else(now_ms);
        if timestamp < 0 {
            bail!("timestamp must be non-negative");
        }

        if !self.parts.contains_key(&rec.topic) {
            self.parts.insert(rec.topic.clone(), BTreeMap::new());
        }
        let st = self
            .parts
            .get_mut(&rec.topic)
            .unwrap()
            .entry(partition)
            .or_default();

        let mut sealed = false;
        if !st.open.is_empty() && st.open_bytes + size > self.batch_bytes {
            seal(st, self.compression)?;
            sealed = true;
        }
        let offset = st.open.len() as i64;
        st.open.push(new_record(
            rec.key,
            rec.value,
            &rec.headers,
            timestamp,
            offset,
        ));
        st.open_bytes += size;
        st.open_since.get_or_insert_with(Instant::now);
        if st.open_bytes >= self.batch_bytes {
            seal(st, self.compression)?;
            sealed = true;
        }
        self.buffered += size;
        self.sent += 1;

        if sealed {
            self.rotate_sticky(&rec.topic, partition)?;
            self.dispatch();
        }
        while self.buffered > MAX_BUFFERED_BYTES {
            self.tick().await?;
        }
        Ok(())
    }

    /// Waits for the next event (an acknowledgement, a batch's linger expiring,
    /// a retry becoming due) and acts on it. Cancel-safe: dropping the future
    /// loses nothing, so it can sit in a `select!` next to an input source.
    pub async fn tick(&mut self) -> Result<()> {
        self.check()?;
        self.start_refresh();
        let deadline = self.next_deadline();
        tokio::select! {
            Some(joined) = self.inflight.join_next(), if !self.inflight.is_empty() => {
                match joined {
                    Ok(c) => self.complete(c),
                    Err(e) => self.fail(anyhow!("produce task: {e}")),
                }
            }
            refreshed = async { self.refreshing.as_mut().unwrap().await }, if self.refreshing.is_some() => {
                self.refreshing = None;
                for (topic, route) in refreshed.unwrap_or_default() {
                    if let Ok(route) = route {
                        self.routes.insert(topic.clone(), route);
                        self.stale.remove(&topic);
                    }
                }
            }
            () = sleep_until(deadline), if deadline.is_some() => {}
            else => {}
        }
        self.seal_expired()?;
        self.dispatch();
        self.check()
    }

    /// Sends everything buffered and waits until all of it is acknowledged.
    pub async fn flush(&mut self) -> Result<()> {
        loop {
            self.check()?;
            self.seal_all()?;
            self.dispatch();
            if !self.has_work() {
                return Ok(());
            }
            self.tick().await?;
        }
    }

    /// Produces one record and waits for it (and anything buffered before it)
    /// to be acknowledged.
    pub async fn produce(&mut self, rec: ProduceRecord) -> Result<()> {
        self.send(rec).await?;
        self.flush().await
    }

    /// The first fatal error, if any. It stays set: every later call fails.
    fn check(&self) -> Result<()> {
        match &self.failed {
            Some(msg) => Err(anyhow!("{msg}")),
            None => Ok(()),
        }
    }

    fn fail(&mut self, e: anyhow::Error) {
        if self.failed.is_none() {
            self.failed = Some(format!("{e:#}"));
        }
    }

    /// Loads the topic's partitions and leaders on first use, retrying while
    /// the topic is not (yet) available.
    async fn ensure_route(&mut self, topic: &str) -> Result<()> {
        if self.routes.contains_key(topic) {
            return Ok(());
        }
        let mut attempt = 0;
        loop {
            match fetch_route(&self.client, topic).await {
                Ok(route) => {
                    self.routes.insert(topic.to_string(), route);
                    return Ok(());
                }
                Err(e) => {
                    let retriable = e
                        .downcast_ref::<KafkaError>()
                        .is_some_and(|k| is_retriable(k.0));
                    attempt += 1;
                    if !retriable || attempt >= MAX_ATTEMPTS {
                        return Err(e);
                    }
                    tokio::time::sleep(backoff(attempt)).await;
                }
            }
        }
    }

    /// Starts a metadata refresh for the stale topics, at most every
    /// [`REFRESH_INTERVAL`].
    fn start_refresh(&mut self) {
        if self.stale.is_empty() || self.refreshing.is_some() || Instant::now() < self.next_refresh
        {
            return;
        }
        self.next_refresh = Instant::now() + REFRESH_INTERVAL;
        let client = self.client.clone();
        let topics: Vec<String> = self.stale.iter().cloned().collect();
        self.refreshing = Some(tokio::spawn(async move {
            let mut out = Vec::with_capacity(topics.len());
            for topic in topics {
                let route = fetch_route(&client, &topic).await;
                out.push((topic, route));
            }
            out
        }));
    }

    /// After a batch of the sticky partition is sealed, unkeyed records move
    /// on to another partition, so a bulk load spreads over all of them.
    fn rotate_sticky(&mut self, topic: &str, sealed_partition: i32) -> Result<()> {
        if self.sticky.get(topic) != Some(&sealed_partition) {
            return Ok(());
        }
        let partitions = &self.routes[topic].partitions;
        if partitions.len() > 1 {
            let others: Vec<i32> = partitions
                .iter()
                .copied()
                .filter(|&p| p != sealed_partition)
                .collect();
            self.sticky
                .insert(topic.to_string(), others[random_index(others.len())?]);
        }
        Ok(())
    }

    fn seal_all(&mut self) -> Result<()> {
        for ps in self.parts.values_mut() {
            for st in ps.values_mut() {
                if !st.open.is_empty() {
                    seal(st, self.compression)?;
                }
            }
        }
        Ok(())
    }

    fn seal_expired(&mut self) -> Result<()> {
        let now = Instant::now();
        let mut rotated = Vec::new();
        for (topic, ps) in &mut self.parts {
            for (&p, st) in ps.iter_mut() {
                if st.open_since.is_some_and(|t| t + self.linger <= now) {
                    seal(st, self.compression)?;
                    rotated.push((topic.clone(), p));
                }
            }
        }
        for (topic, p) in rotated {
            self.rotate_sticky(&topic, p)?;
        }
        Ok(())
    }

    /// The next moment `tick` must wake up without an event: a batch's linger
    /// expiring, a retry backoff ending, the next metadata refresh. Batches
    /// that are ready but wait for a free lane are woken by completions, so
    /// they are not deadlines (that would spin).
    fn next_deadline(&self) -> Option<Instant> {
        let now = Instant::now();
        let mut next: Option<Instant> = None;
        let mut consider = |t: Instant| next = Some(next.map_or(t, |n| n.min(t)));
        for ps in self.parts.values() {
            for st in ps.values() {
                if let Some(since) = st.open_since {
                    consider(since + self.linger);
                }
                if !st.in_flight
                    && let Some(front) = st.sealed.front()
                    && front.not_before > now
                {
                    consider(front.not_before);
                }
            }
        }
        if !self.stale.is_empty() && self.refreshing.is_none() {
            consider(self.next_refresh.max(now));
        }
        next
    }

    /// Sends every ready batch whose leader has a free lane: one request per
    /// broker, holding at most one batch per partition.
    fn dispatch(&mut self) {
        let now = Instant::now();
        // leader → (lane, request bytes, batches)
        let mut requests: BTreeMap<i32, (usize, usize, Vec<Outgoing>)> = BTreeMap::new();
        for (topic, ps) in &mut self.parts {
            let Some(route) = self.routes.get(topic) else {
                continue;
            };
            for (&p, st) in ps.iter_mut() {
                if st.in_flight {
                    continue;
                }
                let Some(front) = st.sealed.front() else {
                    continue;
                };
                if front.not_before > now {
                    continue;
                }
                let leader = route.leaders.get(&p).copied().unwrap_or(-1);
                if leader < 0 {
                    // No leader right now: wait for a metadata refresh.
                    self.stale.insert(topic.clone());
                    if let Some(front) = st.sealed.front_mut() {
                        front.not_before = now + REFRESH_INTERVAL;
                    }
                    continue;
                }
                let (_, bytes, batches) = match requests.entry(leader) {
                    std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::btree_map::Entry::Vacant(e) => {
                        let busy = &self.busy;
                        let Some(lane) = (0..LANES).find(|l| !busy.contains(&(leader, *l))) else {
                            continue;
                        };
                        e.insert((lane, 0, Vec::new()))
                    }
                };
                if !batches.is_empty() && *bytes + front.data.len() > MAX_REQUEST_BYTES {
                    continue;
                }
                *bytes += front.data.len();
                st.in_flight = true;
                batches.push((topic.clone(), p, st.sealed.pop_front().unwrap()));
            }
        }
        for (leader, (lane, _, batches)) in requests {
            self.busy.insert((leader, lane));
            let client = self.client.clone();
            let acks = self.acks;
            self.inflight
                .spawn(send_request(client, leader, lane, acks, batches));
        }
    }

    fn complete(&mut self, c: Completion) {
        self.busy.remove(&(c.leader, c.lane));
        let now = Instant::now();
        for (topic, p, mut batch, outcome) in c.results {
            let Some(st) = self.parts.get_mut(&topic).and_then(|ps| ps.get_mut(&p)) else {
                continue;
            };
            st.in_flight = false;
            match outcome {
                Outcome::Acked => {
                    self.acked += batch.records;
                    self.buffered -= batch.bytes;
                }
                Outcome::Retry(e) => {
                    batch.attempts += 1;
                    if batch.attempts >= MAX_ATTEMPTS {
                        let attempts = batch.attempts;
                        self.fail(
                            e.context(format!("{topic}/{p}: gave up after {attempts} attempts")),
                        );
                    } else {
                        batch.not_before = now + backoff(batch.attempts);
                        st.sealed.push_front(batch);
                        self.stale.insert(topic);
                    }
                }
                Outcome::Fail(e) => self.fail(e.context(format!("{topic}/{p}"))),
            }
        }
    }
}

async fn fetch_route(client: &Client, topic: &str) -> Result<Route> {
    let md = client.metadata(Some(&[topic.to_string()])).await?;
    let t = md
        .topics
        .get(topic)
        .ok_or_else(|| anyhow!("topic {topic:?} missing from metadata"))?;
    if t.error_code != 0 {
        return Err(KafkaError(t.error_code).into());
    }
    let mut partitions: Vec<i32> = t.partitions.keys().copied().collect();
    partitions.sort_unstable();
    Ok(Route {
        leaders: t.partitions.iter().map(|(p, m)| (*p, m.leader)).collect(),
        partitions,
    })
}

/// Encodes the open records of a partition into a sealed batch.
fn seal(st: &mut PartState, compression: Compression) -> Result<()> {
    let data = encode_records(&st.open, compression)?;
    st.sealed.push_back(Sealed {
        data,
        records: st.open.len() as u64,
        bytes: st.open_bytes,
        attempts: 0,
        not_before: Instant::now(),
    });
    st.open.clear();
    st.open_bytes = 0;
    st.open_since = None;
    Ok(())
}

async fn send_request(
    client: Arc<Client>,
    leader: i32,
    lane: usize,
    acks: i16,
    batches: Vec<Outgoing>,
) -> Completion {
    let mut by_topic: BTreeMap<&str, Vec<PartitionProduceData>> = BTreeMap::new();
    for (topic, p, b) in &batches {
        by_topic.entry(topic.as_str()).or_default().push(
            PartitionProduceData::default()
                .with_index(*p)
                .with_records(Some(b.data.clone())),
        );
    }
    let topic_data: Vec<TopicProduceData> = by_topic
        .into_iter()
        .map(|(t, ps)| {
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_string(t.to_string())))
                .with_partition_data(ps)
        })
        .collect();
    let build = |_: i16| {
        Ok(ProduceRequest::default()
            .with_acks(acks)
            .with_timeout_ms(PRODUCE_TIMEOUT_MS)
            .with_topic_data(topic_data.clone()))
    };
    let all = |batches: Vec<Outgoing>, outcome: &dyn Fn() -> Outcome| Completion {
        leader,
        lane,
        results: batches
            .into_iter()
            .map(|(t, p, b)| (t, p, b, outcome()))
            .collect(),
    };

    if acks == 0 {
        return match client
            .call_oneway_on(Target::Node(leader), lane, build)
            .await
        {
            Ok(()) => all(batches, &|| Outcome::Acked),
            Err(e) => {
                let msg = format!("produce to broker {leader}: {e:#}");
                all(batches, &|| Outcome::Retry(anyhow!("{msg}")))
            }
        };
    }

    let resp = match client.call_on(Target::Node(leader), lane, build).await {
        Ok(r) => r,
        Err(e) => {
            let msg = format!("produce to broker {leader}: {e:#}");
            return all(batches, &|| Outcome::Retry(anyhow!("{msg}")));
        }
    };
    let results = batches
        .into_iter()
        .map(|(topic, p, b)| {
            let pr = resp
                .responses
                .iter()
                .filter(|t| t.name.0.as_str() == topic)
                .flat_map(|t| t.partition_responses.iter())
                .find(|r| r.index == p);
            let outcome = match pr {
                None => Outcome::Retry(anyhow!("no produce response for {topic}/{p}")),
                Some(r) if r.error_code == 0 => Outcome::Acked,
                Some(r) if is_retriable(r.error_code) => {
                    Outcome::Retry(anyhow!("{}", error_text(r.error_code)))
                }
                Some(r) => {
                    let msg = r
                        .error_message
                        .as_ref()
                        .map(|m| format!(" ({m})"))
                        .unwrap_or_default();
                    Outcome::Fail(anyhow!("{}{msg}", error_text(r.error_code)))
                }
            };
            (topic, p, b, outcome)
        })
        .collect();
    Completion {
        leader,
        lane,
        results,
    }
}

fn pick_partition(
    sticky: &mut HashMap<String, i32>,
    route: &Route,
    rec: &ProduceRecord,
) -> Result<i32> {
    let partitions = &route.partitions;
    if let Some(p) = rec.partition {
        if !partitions.contains(&p) {
            bail!("partition {p} does not exist in topic {:?}", rec.topic);
        }
        return Ok(p);
    }
    if partitions.is_empty() {
        bail!("topic {:?} has no partitions", rec.topic);
    }
    if let Some(key) = rec.key.as_deref() {
        return Ok(partition_for_key(key, partitions.len()));
    }
    if let Some(&p) = sticky.get(&rec.topic)
        && partitions.contains(&p)
    {
        return Ok(p);
    }
    let p = partitions[random_index(partitions.len())?];
    sticky.insert(rec.topic.clone(), p);
    Ok(p)
}

/// Upper bound of a record's encoded size inside a batch: the data plus the
/// worst case of its varint fields (length, attributes, timestamp and offset
/// deltas, key and value lengths, header count) and of each header's.
fn estimate_size(rec: &ProduceRecord) -> usize {
    let key = rec.key.as_ref().map_or(0, Bytes::len);
    let value = rec.value.as_ref().map_or(0, Bytes::len);
    let headers: usize = rec
        .headers
        .iter()
        .map(|(k, v)| k.len() + v.len() + 10)
        .sum();
    key + value + headers + 40
}

fn random_index(len: usize) -> Result<usize> {
    let mut b = [0u8; 4];
    getrandom::fill(&mut b).map_err(|e| anyhow!("random: {e}"))?;
    Ok(u32::from_le_bytes(b) as usize % len)
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(100 * u64::from(attempt * attempt))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(t) => tokio::time::sleep_until(t).await,
        None => std::future::pending().await,
    }
}

fn is_retriable(code: i16) -> bool {
    matches!(
        code,
        UNKNOWN_TOPIC_OR_PARTITION
            | LEADER_NOT_AVAILABLE
            | NOT_LEADER_OR_FOLLOWER
            | REQUEST_TIMED_OUT
            | NOT_ENOUGH_REPLICAS
            | NOT_ENOUGH_REPLICAS_AFTER_APPEND
            | KAFKA_STORAGE_ERROR
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acks() {
        assert_eq!(parse_acks("").unwrap(), -1);
        assert_eq!(parse_acks("all").unwrap(), -1);
        assert_eq!(parse_acks("leader").unwrap(), 1);
        assert_eq!(parse_acks("none").unwrap(), 0);
        assert_eq!(
            parse_acks("two").unwrap_err().to_string(),
            r#"invalid acks "two" (use all|leader|none)"#
        );
    }

    #[test]
    fn compression() {
        assert_eq!(parse_compression("").unwrap(), Compression::None);
        assert_eq!(parse_compression("zstd").unwrap(), Compression::Zstd);
        assert!(parse_compression("brotli").is_err());
    }

    fn route(n: i32) -> Route {
        Route {
            leaders: (0..n).map(|p| (p, 1)).collect(),
            partitions: (0..n).collect(),
        }
    }

    fn rec(key: Option<&'static str>, partition: Option<i32>) -> ProduceRecord {
        ProduceRecord {
            topic: "t".into(),
            partition,
            key: key.map(|k| Bytes::from_static(k.as_bytes())),
            value: Some(Bytes::from_static(b"v")),
            headers: vec![],
            timestamp_ms: None,
        }
    }

    #[test]
    fn partition_choice() {
        let r = route(3);
        let mut sticky = HashMap::new();
        assert_eq!(
            pick_partition(&mut sticky, &r, &rec(None, Some(2))).unwrap(),
            2
        );
        assert!(pick_partition(&mut sticky, &r, &rec(None, Some(7))).is_err());
        let k = pick_partition(&mut sticky, &r, &rec(Some("u1"), None)).unwrap();
        assert_eq!(k, partition_for_key(b"u1", 3));
        // unkeyed records stick to one partition until it is rotated
        let first = pick_partition(&mut sticky, &r, &rec(None, None)).unwrap();
        for _ in 0..10 {
            assert_eq!(
                pick_partition(&mut sticky, &r, &rec(None, None)).unwrap(),
                first
            );
        }
    }

    #[test]
    fn size_estimate_covers_encoding() {
        let mut st = PartState::default();
        let mut estimated = 0;
        for i in 0..1000 {
            let r = ProduceRecord {
                topic: "t".into(),
                key: Some(Bytes::from(format!("key-{i}"))),
                value: Some(Bytes::from(vec![b'x'; i % 300])),
                headers: vec![("trace".into(), Bytes::from_static(b"abc"))],
                ..Default::default()
            };
            estimated += estimate_size(&r);
            let offset = st.open.len() as i64;
            st.open
                .push(new_record(r.key, r.value, &r.headers, now_ms(), offset));
        }
        st.open_bytes = estimated;
        seal(&mut st, Compression::None).unwrap();
        let encoded = st.sealed[0].data.len();
        // the estimate must never be below the encoded size (batch header: 61 B)
        assert!(
            estimated + 61 >= encoded,
            "estimated {estimated}, encoded {encoded}"
        );
    }
}
