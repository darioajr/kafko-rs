//! Classic consumer-group membership (JoinGroup/SyncGroup/Heartbeat) with
//! the "range" assignor, compatible with Java and franz-go members.
//!
//! Fetch offsets without joining for admin operations. Commits require a live generation.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::OffsetCommitRequest;
use kafka_protocol::messages::consumer_protocol_assignment::TopicPartition as AssignedTopic;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    ConsumerProtocolAssignment, ConsumerProtocolSubscription, GroupId, HeartbeatRequest,
    JoinGroupRequest, LeaveGroupRequest, OffsetFetchRequest, SyncGroupRequest, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};

use super::admin::{COORDINATOR_LOAD_IN_PROGRESS, COORDINATOR_NOT_AVAILABLE, NOT_COORDINATOR};
use super::client::{Client, Target};
use super::conn::{KafkaError, error_text};

const ILLEGAL_GENERATION: i16 = 22;
const UNKNOWN_MEMBER_ID: i16 = 25;
const REBALANCE_IN_PROGRESS: i16 = 27;
const MEMBER_ID_REQUIRED: i16 = 79;

const SESSION_TIMEOUT_MS: i32 = 45_000;
const REBALANCE_TIMEOUT_MS: i32 = 60_000;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
const PROTOCOL_TYPE: &str = "consumer";
const ASSIGNOR: &str = "range";

pub type TopicPartitionKey = (String, i32);

pub struct GroupMember {
    group: String,
    topics: Vec<String>,
    member_id: String,
    generation: i32,
    coordinator: Option<i32>,
    joined: bool,
    last_heartbeat: Instant,
}

fn s(v: &str) -> StrBytes {
    StrBytes::from_string(v.to_string())
}

impl GroupMember {
    pub fn new(group: &str, topics: &[String]) -> Self {
        GroupMember {
            group: group.to_string(),
            topics: topics.to_vec(),
            member_id: String::new(),
            generation: -1,
            coordinator: None,
            joined: false,
            last_heartbeat: Instant::now(),
        }
    }

    pub fn needs_join(&self) -> bool {
        !self.joined
    }

    async fn coordinator(&mut self, client: &Client) -> Result<i32> {
        if let Some(c) = self.coordinator {
            return Ok(c);
        }
        let c = client.find_coordinator(&self.group).await?;
        self.coordinator = Some(c);
        Ok(c)
    }

    /// Joins (or rejoins) the group and returns this member's assignment.
    pub async fn join(&mut self, client: &Client) -> Result<Vec<TopicPartitionKey>> {
        let mut last_err = None;
        for attempt in 0..20u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(250 * u64::from(attempt.min(8)))).await;
            }
            match self.try_join(client).await {
                Ok(Some(assignment)) => {
                    self.joined = true;
                    self.last_heartbeat = Instant::now();
                    return Ok(assignment);
                }
                Ok(None) => continue, // retriable state change, go again
                Err(e) => {
                    if e.downcast_ref::<KafkaError>().is_some() {
                        return Err(e);
                    }
                    // transport problem: rediscover the coordinator
                    self.coordinator = None;
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("too many rebalances")))
            .with_context(|| format!("join group {:?}", self.group))
    }

    async fn try_join(&mut self, client: &Client) -> Result<Option<Vec<TopicPartitionKey>>> {
        let coordinator = self.coordinator(client).await?;
        let metadata = encode_subscription(&self.topics)?;
        let group = self.group.clone();
        let member_id = self.member_id.clone();
        let join = client
            .call(Target::Node(coordinator), |v| {
                let mut req = JoinGroupRequest::default()
                    .with_group_id(GroupId(s(&group)))
                    .with_session_timeout_ms(SESSION_TIMEOUT_MS)
                    .with_member_id(s(&member_id))
                    .with_protocol_type(s(PROTOCOL_TYPE))
                    .with_protocols(vec![
                        JoinGroupRequestProtocol::default()
                            .with_name(s(ASSIGNOR))
                            .with_metadata(metadata.clone()),
                    ]);
                if v >= 1 {
                    req = req.with_rebalance_timeout_ms(REBALANCE_TIMEOUT_MS);
                }
                Ok(req)
            })
            .await?;

        match join.error_code {
            0 => {}
            MEMBER_ID_REQUIRED => {
                self.member_id = join.member_id.to_string();
                return Ok(None);
            }
            UNKNOWN_MEMBER_ID | ILLEGAL_GENERATION => {
                self.member_id.clear();
                return Ok(None);
            }
            NOT_COORDINATOR | COORDINATOR_NOT_AVAILABLE => {
                self.coordinator = None;
                return Ok(None);
            }
            COORDINATOR_LOAD_IN_PROGRESS | REBALANCE_IN_PROGRESS => return Ok(None),
            code => return Err(KafkaError(code).into()),
        }

        self.member_id = join.member_id.to_string();
        self.generation = join.generation_id;

        let assignments = if join.leader == join.member_id {
            let mut subs = BTreeMap::new();
            for m in &join.members {
                subs.insert(m.member_id.to_string(), decode_subscription(&m.metadata)?);
            }
            let wanted: BTreeSet<String> = subs.values().flatten().cloned().collect();
            let wanted: Vec<String> = wanted.into_iter().collect();
            let md = client.metadata(Some(&wanted)).await?;
            let counts: HashMap<String, Vec<i32>> = md
                .topics
                .values()
                .filter(|t| t.error_code == 0)
                .map(|t| (t.name.clone(), t.partitions.keys().copied().collect()))
                .collect();
            range_assign(&subs, &counts)
                .into_iter()
                .map(|(member, parts)| {
                    Ok(SyncGroupRequestAssignment::default()
                        .with_member_id(s(&member))
                        .with_assignment(encode_assignment(&parts)?))
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };

        let generation = self.generation;
        let member_id = self.member_id.clone();
        let sync = client
            .call(Target::Node(coordinator), |_| {
                Ok(SyncGroupRequest::default()
                    .with_group_id(GroupId(s(&group)))
                    .with_generation_id(generation)
                    .with_member_id(s(&member_id))
                    .with_assignments(assignments.clone()))
            })
            .await?;
        match sync.error_code {
            0 => Ok(Some(decode_assignment(&sync.assignment)?)),
            UNKNOWN_MEMBER_ID => {
                self.member_id.clear();
                Ok(None)
            }
            NOT_COORDINATOR | COORDINATOR_NOT_AVAILABLE => {
                self.coordinator = None;
                Ok(None)
            }
            REBALANCE_IN_PROGRESS | ILLEGAL_GENERATION | COORDINATOR_LOAD_IN_PROGRESS => Ok(None),
            code => Err(KafkaError(code).into()),
        }
    }

    /// Heartbeats when due. Returns `true` when the member must rejoin.
    pub async fn heartbeat_if_due(&mut self, client: &Client) -> Result<bool> {
        if !self.joined || self.last_heartbeat.elapsed() < HEARTBEAT_INTERVAL {
            return Ok(!self.joined);
        }
        let coordinator = self.coordinator(client).await?;
        let (group, member_id, generation) =
            (self.group.clone(), self.member_id.clone(), self.generation);
        let resp = client
            .call(Target::Node(coordinator), |_| {
                Ok(HeartbeatRequest::default()
                    .with_group_id(GroupId(s(&group)))
                    .with_generation_id(generation)
                    .with_member_id(s(&member_id)))
            })
            .await;
        self.last_heartbeat = Instant::now();
        let resp = match resp {
            Ok(r) => r,
            Err(e) => {
                self.coordinator = None;
                self.joined = false;
                return Err(e.context("heartbeat"));
            }
        };
        match resp.error_code {
            0 => Ok(false),
            REBALANCE_IN_PROGRESS => {
                self.joined = false;
                Ok(true)
            }
            UNKNOWN_MEMBER_ID | ILLEGAL_GENERATION => {
                self.member_id.clear();
                self.joined = false;
                Ok(true)
            }
            NOT_COORDINATOR | COORDINATOR_NOT_AVAILABLE => {
                self.coordinator = None;
                self.joined = false;
                Ok(true)
            }
            code => {
                self.joined = false;
                Err(anyhow!("heartbeat: {}", error_text(code)))
            }
        }
    }

    /// Committed offsets for `parts` (-1 when none).
    pub async fn committed_offsets(
        &mut self,
        client: &Client,
        parts: &[TopicPartitionKey],
    ) -> Result<HashMap<TopicPartitionKey, i64>> {
        let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
        for (t, p) in parts {
            by_topic.entry(t.as_str()).or_default().push(*p);
        }
        let topics: Vec<OffsetFetchRequestTopic> = by_topic
            .iter()
            .map(|(t, ps)| {
                OffsetFetchRequestTopic::default()
                    .with_name(TopicName(s(t)))
                    .with_partition_indexes(ps.clone())
            })
            .collect();

        self.fetch_offsets(client, Some(topics)).await
    }

    pub(crate) async fn fetch_offsets(
        &mut self,
        client: &Client,
        topics: Option<Vec<OffsetFetchRequestTopic>>,
    ) -> Result<HashMap<TopicPartitionKey, i64>> {
        for attempt in 0..10u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            let coordinator = self.coordinator(client).await?;
            let group = self.group.clone();
            let resp = client
                .call(Target::Node(coordinator), |_| {
                    Ok(OffsetFetchRequest::default()
                        .with_group_id(GroupId(s(&group)))
                        .with_topics(topics.clone()))
                })
                .await
                .context("offset fetch")?;
            match resp.error_code {
                0 => {}
                COORDINATOR_LOAD_IN_PROGRESS => continue,
                NOT_COORDINATOR | COORDINATOR_NOT_AVAILABLE => {
                    self.coordinator = None;
                    continue;
                }
                code => bail!("offset fetch: {}", error_text(code)),
            }
            let mut out = HashMap::new();
            for t in resp.topics {
                for p in t.partitions {
                    if p.error_code != 0 {
                        bail!(
                            "offset fetch {}/{}: {}",
                            t.name.0,
                            p.partition_index,
                            error_text(p.error_code)
                        );
                    }
                    out.insert(
                        (t.name.0.to_string(), p.partition_index),
                        p.committed_offset,
                    );
                }
            }
            return Ok(out);
        }
        bail!("offset fetch: coordinator unavailable")
    }

    /// Commit the next offsets under the generation that delivered the records.
    pub(crate) async fn commit(
        &mut self,
        client: &Client,
        offsets: &BTreeMap<TopicPartitionKey, i64>,
    ) -> Result<()> {
        if !self.joined {
            bail!("cannot commit outside a live group generation")
        }
        let coordinator = self.coordinator(client).await?;
        let mut by_topic: BTreeMap<&str, Vec<_>> = BTreeMap::new();
        for ((t, p), next) in offsets {
            by_topic.entry(t).or_default().push(
                OffsetCommitRequestPartition::default()
                    .with_partition_index(*p)
                    .with_committed_offset(*next),
            );
        }
        let req = OffsetCommitRequest::default()
            .with_group_id(GroupId(s(&self.group)))
            .with_generation_id_or_member_epoch(self.generation)
            .with_member_id(s(&self.member_id))
            .with_topics(
                by_topic
                    .into_iter()
                    .map(|(t, ps)| {
                        OffsetCommitRequestTopic::default()
                            .with_name(TopicName(s(t)))
                            .with_partitions(ps)
                    })
                    .collect(),
            );
        let resp = client
            .call(Target::Node(coordinator), |_| Ok(req.clone()))
            .await
            .context("offset commit")?;
        let mut confirmed = BTreeSet::new();
        for t in resp.topics {
            for p in t.partitions {
                let code = p.error_code;
                match code {
                    0 => {
                        confirmed.insert((t.name.0.to_string(), p.partition_index));
                        continue;
                    }
                    NOT_COORDINATOR | COORDINATOR_NOT_AVAILABLE => self.coordinator = None,
                    REBALANCE_IN_PROGRESS | ILLEGAL_GENERATION | UNKNOWN_MEMBER_ID => {
                        self.joined = false
                    }
                    _ => {}
                }
                bail!(
                    "offset commit {}/{}: {}",
                    t.name.0,
                    p.partition_index,
                    error_text(code)
                );
            }
        }
        if offsets.keys().any(|tp| !confirmed.contains(tp)) {
            bail!("incomplete offset commit response")
        }
        Ok(())
    }

    /// Leaves the group (best effort).
    pub async fn leave(&mut self, client: &Client) {
        if self.member_id.is_empty() {
            return;
        }
        self.joined = false;
        let Some(coordinator) = self.coordinator else {
            self.member_id.clear();
            return;
        };
        let (group, member_id) = (self.group.clone(), self.member_id.clone());
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            client.call(Target::Node(coordinator), |v| {
                let req = LeaveGroupRequest::default().with_group_id(GroupId(s(&group)));
                Ok(if v >= 3 {
                    req.with_members(vec![
                        MemberIdentity::default().with_member_id(s(&member_id)),
                    ])
                } else {
                    req.with_member_id(s(&member_id))
                })
            }),
        )
        .await;
        self.member_id.clear();
    }
}

const SUBSCRIPTION_VERSION: i16 = 0;
const ASSIGNMENT_VERSION: i16 = 0;

fn encode_subscription(topics: &[String]) -> Result<Bytes> {
    let sub =
        ConsumerProtocolSubscription::default().with_topics(topics.iter().map(|t| s(t)).collect());
    let mut buf = BytesMut::new();
    buf.put_i16(SUBSCRIPTION_VERSION);
    sub.encode(&mut buf, SUBSCRIPTION_VERSION)?;
    Ok(buf.freeze())
}

fn decode_subscription(raw: &Bytes) -> Result<Vec<String>> {
    let mut buf = raw.clone();
    if buf.remaining() < 2 {
        bail!("member subscription metadata is truncated");
    }
    let version = buf.get_i16().clamp(0, 3);
    let sub = ConsumerProtocolSubscription::decode(&mut buf, version)
        .context("decode member subscription")?;
    Ok(sub.topics.iter().map(|t| t.to_string()).collect())
}

fn encode_assignment(parts: &[TopicPartitionKey]) -> Result<Bytes> {
    let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for (t, p) in parts {
        by_topic.entry(t.as_str()).or_default().push(*p);
    }
    let a = ConsumerProtocolAssignment::default().with_assigned_partitions(
        by_topic
            .into_iter()
            .map(|(t, ps)| {
                AssignedTopic::default()
                    .with_topic(TopicName(s(t)))
                    .with_partitions(ps)
            })
            .collect(),
    );
    let mut buf = BytesMut::new();
    buf.put_i16(ASSIGNMENT_VERSION);
    a.encode(&mut buf, ASSIGNMENT_VERSION)?;
    Ok(buf.freeze())
}

pub(crate) fn decode_assignment(raw: &Bytes) -> Result<Vec<TopicPartitionKey>> {
    let mut buf = raw.clone();
    if buf.remaining() < 2 {
        return Ok(Vec::new()); // no partitions for this member
    }
    let version = buf.get_i16().clamp(0, 3);
    let a = ConsumerProtocolAssignment::decode(&mut buf, version).context("decode assignment")?;
    let mut out = Vec::new();
    for t in a.assigned_partitions {
        for p in t.partitions {
            out.push((t.topic.0.to_string(), p));
        }
    }
    Ok(out)
}

/// Kafka's RangeAssignor: per topic, sorted members subscribed to it each
/// get a contiguous range; the first `n % members` get one extra.
pub fn range_assign(
    subscriptions: &BTreeMap<String, Vec<String>>,
    partitions: &HashMap<String, Vec<i32>>,
) -> BTreeMap<String, Vec<TopicPartitionKey>> {
    let mut out: BTreeMap<String, Vec<TopicPartitionKey>> = subscriptions
        .keys()
        .map(|m| (m.clone(), Vec::new()))
        .collect();
    let mut topics: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (member, ts) in subscriptions {
        for t in ts {
            topics.entry(t.as_str()).or_default().push(member.as_str());
        }
    }
    for (topic, mut members) in topics {
        let Some(parts) = partitions.get(topic) else {
            continue;
        };
        let mut parts = parts.clone();
        parts.sort_unstable();
        members.sort_unstable();
        members.dedup();
        let per = parts.len() / members.len();
        let extra = parts.len() % members.len();
        for (i, m) in members.iter().enumerate() {
            let start = i * per + i.min(extra);
            let len = per + usize::from(i < extra);
            let assigned = out.get_mut(*m).unwrap();
            for p in &parts[start..start + len] {
                assigned.push((topic.to_string(), *p));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_roundtrip() {
        let raw = encode_subscription(&["a".into(), "b".into()]).unwrap();
        assert_eq!(decode_subscription(&raw).unwrap(), vec!["a", "b"]);
    }

    #[test]
    fn assignment_roundtrip() {
        let parts = vec![
            ("a".to_string(), 0),
            ("a".to_string(), 2),
            ("b".to_string(), 1),
        ];
        let raw = encode_assignment(&parts).unwrap();
        assert_eq!(decode_assignment(&raw).unwrap(), parts);
        assert!(decode_assignment(&Bytes::new()).unwrap().is_empty());
    }

    #[test]
    fn range_assignor() {
        let subs: BTreeMap<String, Vec<String>> = [
            ("m1".to_string(), vec!["t".to_string()]),
            ("m2".to_string(), vec!["t".to_string(), "u".to_string()]),
        ]
        .into();
        let parts: HashMap<String, Vec<i32>> =
            [("t".to_string(), vec![0, 1, 2]), ("u".to_string(), vec![0])].into();
        let a = range_assign(&subs, &parts);
        assert_eq!(a["m1"], vec![("t".to_string(), 0), ("t".to_string(), 1)]);
        assert_eq!(a["m2"], vec![("t".to_string(), 2), ("u".to_string(), 0)]);
    }
}
