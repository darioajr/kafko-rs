//! Synchronous single-record producer with Java-compatible key partitioning.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{ProduceRequest, TopicName};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;

use super::ClientOptions;
use super::client::{Client, Target};
use super::conn::error_text;
use super::records::{encode_batch, partition_for_key};

const PRODUCE_TIMEOUT_MS: i32 = 10_000;
const MAX_ATTEMPTS: u32 = 6;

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
}

#[derive(Debug, Clone, Default)]
pub struct ProduceRecord {
    pub topic: String,
    /// Explicit partition; `None` hashes the key (murmur2) or sticks to one
    /// random partition for unkeyed records.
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
    partitions: Vec<i32>,
}

pub struct Producer {
    client: Arc<Client>,
    acks: i16,
    compression: Compression,
    routes: HashMap<String, Route>,
    sticky: HashMap<String, i32>,
}

impl Producer {
    pub fn new(client_opts: &ClientOptions, opts: &ProducerOptions) -> Result<Self> {
        let acks = parse_acks(&opts.required_acks)?;
        let compression = parse_compression(&opts.compression)?;
        Ok(Producer {
            client: Arc::new(Client::new(client_opts)?),
            acks,
            compression,
            routes: HashMap::new(),
            sticky: HashMap::new(),
        })
    }

    async fn route(&mut self, topic: &str, refresh: bool) -> Result<&Route> {
        if refresh || !self.routes.contains_key(topic) {
            let md = self.client.metadata(Some(&[topic.to_string()])).await?;
            let t = md
                .topics
                .get(topic)
                .ok_or_else(|| anyhow!("topic {topic:?} missing from metadata"))?;
            if t.error_code != 0 {
                return Err(super::conn::KafkaError(t.error_code).into());
            }
            let route = Route {
                leaders: t.partitions.iter().map(|(p, m)| (*p, m.leader)).collect(),
                partitions: t.partitions.keys().copied().collect(),
            };
            self.routes.insert(topic.to_string(), route);
        }
        Ok(&self.routes[topic])
    }

    fn pick_partition(&mut self, rec: &ProduceRecord, route_partitions: &[i32]) -> Result<i32> {
        if let Some(p) = rec.partition {
            if !route_partitions.contains(&p) {
                bail!("partition {p} does not exist in topic {:?}", rec.topic);
            }
            return Ok(p);
        }
        if route_partitions.is_empty() {
            bail!("topic {:?} has no partitions", rec.topic);
        }
        if let Some(key) = rec.key.as_deref() {
            return Ok(partition_for_key(key, route_partitions.len()));
        }
        if let Some(p) = self
            .sticky
            .get(&rec.topic)
            .filter(|p| route_partitions.contains(p))
        {
            return Ok(*p);
        }
        let mut b = [0u8; 4];
        getrandom::fill(&mut b).map_err(|e| anyhow!("random: {e}"))?;
        let p = route_partitions[u32::from_le_bytes(b) as usize % route_partitions.len()];
        self.sticky.insert(rec.topic.clone(), p);
        Ok(p)
    }

    /// Produces one record and waits for the broker ack (unless acks=none).
    /// Returns (partition, offset); offset is -1 with acks=none.
    pub async fn produce(&mut self, rec: &ProduceRecord) -> Result<(i32, i64)> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let batch = encode_batch(
            rec.key.clone(),
            rec.value.clone(),
            &rec.headers,
            timestamp,
            self.compression,
        )?;

        let mut last_err = None;
        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(100 * u64::from(attempt * attempt))).await;
            }
            let (partitions, leaders) = match self.route(&rec.topic, attempt > 0).await {
                Ok(r) => (r.partitions.clone(), r.leaders.clone()),
                Err(e) => {
                    let retriable = e
                        .downcast_ref::<super::conn::KafkaError>()
                        .is_some_and(|k| is_retriable(k.0));
                    if retriable {
                        last_err = Some(e);
                        continue;
                    }
                    return Err(e);
                }
            };
            let partition = self.pick_partition(rec, &partitions)?;
            let leader = leaders.get(&partition).copied().unwrap_or(-1);
            if leader < 0 {
                last_err = Some(anyhow!("{}", error_text(LEADER_NOT_AVAILABLE)));
                continue;
            }

            let topic = rec.topic.clone();
            let acks = self.acks;
            let build = |_: i16| {
                Ok(ProduceRequest::default()
                    .with_acks(acks)
                    .with_timeout_ms(PRODUCE_TIMEOUT_MS)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_string(topic.clone())))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(partition)
                                    .with_records(Some(batch.clone())),
                            ]),
                    ]))
            };

            if acks == 0 {
                self.client.call_oneway(Target::Node(leader), build).await?;
                return Ok((partition, -1));
            }

            let resp = match self.client.call(Target::Node(leader), build).await {
                Ok(r) => r,
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };
            let pr = resp
                .responses
                .iter()
                .filter(|t| t.name.0.as_str() == rec.topic)
                .flat_map(|t| t.partition_responses.iter())
                .find(|p| p.index == partition)
                .ok_or_else(|| anyhow!("no produce response for {}/{partition}", rec.topic))?;
            match pr.error_code {
                0 => return Ok((partition, pr.base_offset)),
                code if is_retriable(code) => {
                    last_err = Some(anyhow!("{}", error_text(code)));
                }
                code => {
                    let msg = pr
                        .error_message
                        .as_ref()
                        .map(|m| format!(": {m}"))
                        .unwrap_or_default();
                    bail!("{}{msg}", error_text(code));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("produce failed")))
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
}
