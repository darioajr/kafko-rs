//! Admin operations: topics, consumer groups, coordinator lookup.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use futures::future::join_all;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::{
    CreateTopicsRequest, DeleteTopicsRequest, DescribeGroupsRequest, FindCoordinatorRequest,
    GroupId, ListGroupsRequest, TopicName,
};
use kafka_protocol::protocol::StrBytes;

use super::client::{Client, Metadata, Target};
use super::conn::{KafkaError, error_text};
use super::consumer::list_offsets;
use super::group::{GroupMember, TopicPartitionKey, decode_assignment};

// Error codes used for retry decisions.
pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
pub const NOT_COORDINATOR: i16 = 16;

#[derive(Debug, Clone, Default)]
pub struct GroupListing {
    pub group: String,
    pub state: String,
    pub protocol_type: String,
}

#[derive(Debug, Clone, Default)]
pub struct GroupMemberInfo {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
}

#[derive(Debug, Clone, Default)]
pub struct GroupDescription {
    pub group: String,
    pub state: String,
    pub protocol_type: String,
    pub protocol: String,
    pub members: Vec<GroupMemberInfo>,
    pub offsets: BTreeMap<TopicPartitionKey, GroupOffset>,
}

#[derive(Debug, Clone, Default)]
pub struct GroupOffset {
    pub committed: Option<i64>,
    pub log_end: Option<i64>,
}

impl GroupOffset {
    pub fn lag(&self) -> Option<i64> {
        Some(self.log_end? - self.committed?)
    }
}

fn topic_name(s: &str) -> TopicName {
    TopicName(StrBytes::from_string(s.to_string()))
}

fn error_with_message(code: i16, msg: Option<&StrBytes>) -> anyhow::Error {
    let base = error_text(code);
    match msg
        .map(|m| m.as_str())
        .filter(|m| !m.is_empty() && !base.ends_with(*m))
    {
        Some(m) => anyhow!("{base} ({m})"),
        None => KafkaError(code).into(),
    }
}

impl Client {
    /// Lists topics (all non-internal ones, or exactly the named ones).
    pub async fn list_topics(&self, names: Option<&[String]>) -> Result<Metadata> {
        let mut md = self.metadata(names).await?;
        if names.is_none() {
            md.topics.retain(|_, t| !t.internal);
        }
        Ok(md)
    }

    pub async fn create_topic(
        &self,
        name: &str,
        partitions: i32,
        replication: i16,
        timeout: Duration,
    ) -> Result<()> {
        let md = self.metadata(Some(&[])).await?;
        let target = controller_target(&md);
        let timeout_ms = timeout.as_millis().min(i32::MAX as u128) as i32;
        let resp = self
            .call(target, |_| {
                Ok(CreateTopicsRequest::default()
                    .with_timeout_ms(timeout_ms)
                    .with_topics(vec![
                        CreatableTopic::default()
                            .with_name(topic_name(name))
                            .with_num_partitions(partitions)
                            .with_replication_factor(replication),
                    ]))
            })
            .await
            .context("create topics")?;
        let t = resp
            .topics
            .iter()
            .find(|t| t.name.as_str() == name)
            .ok_or_else(|| anyhow!("create topics: no result for {name:?}"))?;
        if t.error_code != 0 {
            return Err(error_with_message(t.error_code, t.error_message.as_ref()));
        }
        Ok(())
    }

    /// Deletes topics; returns one result per requested name, in order.
    pub async fn delete_topics(
        &self,
        names: &[String],
        timeout: Duration,
    ) -> Result<Vec<(String, Result<()>)>> {
        let md = self.metadata(Some(&[])).await?;
        let target = controller_target(&md);
        let timeout_ms = timeout.as_millis().min(i32::MAX as u128) as i32;
        let resp = self
            .call(target, |_| {
                Ok(DeleteTopicsRequest::default()
                    .with_timeout_ms(timeout_ms)
                    .with_topic_names(names.iter().map(|n| topic_name(n)).collect()))
            })
            .await
            .context("delete topics")?;
        let mut by_name = BTreeMap::new();
        for r in &resp.responses {
            if let Some(n) = &r.name {
                by_name.insert(
                    n.as_str().to_string(),
                    (r.error_code, r.error_message.clone()),
                );
            }
        }
        Ok(names
            .iter()
            .map(|n| {
                let res = match by_name.get(n) {
                    Some((0, _)) => Ok(()),
                    Some((code, msg)) => Err(error_with_message(*code, msg.as_ref())),
                    None => Err(anyhow!("no result returned")),
                };
                (n.clone(), res)
            })
            .collect())
    }

    /// Lists consumer groups across every broker (each broker only reports
    /// the groups it coordinates).
    pub async fn list_groups(&self) -> Result<Vec<GroupListing>> {
        self.metadata(Some(&[])).await?;
        let brokers = self.known_brokers();
        let results = join_all(brokers.iter().map(|&id| async move {
            let resp = self
                .call(Target::Node(id), |_| Ok(ListGroupsRequest::default()))
                .await?;
            if resp.error_code != 0 {
                return Err(anyhow!("broker {id}: {}", error_text(resp.error_code)));
            }
            Ok(resp.groups)
        }))
        .await;

        let mut out = BTreeMap::new();
        for r in results {
            for g in r.context("list groups")? {
                let name = g.group_id.0.to_string();
                out.insert(
                    name.clone(),
                    GroupListing {
                        group: name,
                        state: g.group_state.to_string(),
                        protocol_type: g.protocol_type.to_string(),
                    },
                );
            }
        }
        Ok(out.into_values().collect())
    }

    /// Finds the coordinator broker for `group`, retrying while it loads.
    pub async fn find_coordinator(&self, group: &str) -> Result<i32> {
        let mut last = None;
        for attempt in 0..10u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt.min(5)))).await;
            }
            let resp = self
                .call(Target::Any, |_| {
                    Ok(FindCoordinatorRequest::default()
                        .with_key(StrBytes::from_string(group.to_string())))
                })
                .await
                .context("find coordinator")?;
            match resp.error_code {
                0 => {
                    self.learn_broker(resp.node_id.0, resp.host.as_str(), resp.port);
                    return Ok(resp.node_id.0);
                }
                COORDINATOR_LOAD_IN_PROGRESS | COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR => {
                    last = Some(error_with_message(
                        resp.error_code,
                        resp.error_message.as_ref(),
                    ));
                }
                code => {
                    return Err(error_with_message(code, resp.error_message.as_ref())
                        .context("find coordinator"));
                }
            }
        }
        Err(last
            .unwrap_or_else(|| anyhow!("unknown error"))
            .context("find coordinator"))
    }

    pub async fn describe_group(&self, group: &str) -> Result<GroupDescription> {
        let mut last = None;
        for _ in 0..5 {
            let coordinator = self.find_coordinator(group).await?;
            let resp = self
                .call(Target::Node(coordinator), |_| {
                    Ok(DescribeGroupsRequest::default()
                        .with_groups(vec![GroupId(StrBytes::from_string(group.to_string()))]))
                })
                .await
                .context("describe groups")?;
            let g = resp
                .groups
                .into_iter()
                .find(|g| g.group_id.0.as_str() == group)
                .ok_or_else(|| anyhow!("group {group:?} not found"))?;
            match g.error_code {
                0 => {
                    let mut offsets = BTreeMap::new();
                    if g.protocol_type.as_str() == "consumer" {
                        for m in &g.members {
                            for tp in decode_assignment(&m.member_assignment)? {
                                offsets.insert(tp, GroupOffset::default());
                            }
                        }
                    }
                    // Null topics means all committed partitions, even after the last member left.
                    for (tp, off) in GroupMember::new(group, &[])
                        .fetch_offsets(self, None)
                        .await?
                    {
                        offsets.entry(tp).or_default().committed = (off >= 0).then_some(off);
                    }
                    self.fill_log_ends(&mut offsets).await?;
                    return Ok(GroupDescription {
                        offsets,
                        group: g.group_id.0.to_string(),
                        state: g.group_state.to_string(),
                        protocol_type: g.protocol_type.to_string(),
                        protocol: g.protocol_data.to_string(),
                        members: g
                            .members
                            .into_iter()
                            .map(|m| GroupMemberInfo {
                                member_id: m.member_id.to_string(),
                                client_id: m.client_id.to_string(),
                                client_host: m.client_host.to_string(),
                            })
                            .collect(),
                    });
                }
                COORDINATOR_LOAD_IN_PROGRESS | COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR => {
                    last = Some(error_with_message(g.error_code, g.error_message.as_ref()));
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                code => bail!("{}", error_with_message(code, g.error_message.as_ref())),
            }
        }
        Err(last.unwrap_or_else(|| anyhow!("unknown error")))
    }

    async fn fill_log_ends(
        &self,
        offsets: &mut BTreeMap<TopicPartitionKey, GroupOffset>,
    ) -> Result<()> {
        if offsets.is_empty() {
            return Ok(());
        }
        let mut names: Vec<_> = offsets.keys().map(|(t, _)| t.clone()).collect();
        names.dedup();
        let md = self.metadata(Some(&names)).await?;
        let mut leaders: BTreeMap<i32, BTreeMap<&str, Vec<i32>>> = BTreeMap::new();
        for (t, p) in offsets.keys() {
            if let Some(part) = md.topics.get(t).and_then(|topic| topic.partitions.get(p))
                && part.leader >= 0
            {
                leaders
                    .entry(part.leader)
                    .or_default()
                    .entry(t)
                    .or_default()
                    .push(*p);
            }
        }
        let responses = join_all(
            leaders
                .iter()
                .map(|(&leader, topics)| list_offsets(self, leader, topics, -1)),
        )
        .await;
        for resp in responses {
            for t in resp?.topics {
                for p in t.partitions {
                    if p.error_code == 0
                        && p.offset >= 0
                        && let Some(row) =
                            offsets.get_mut(&(t.name.0.to_string(), p.partition_index))
                    {
                        row.log_end = Some(p.offset);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Topic admin requests go to the controller (forwarded by any broker on
/// KRaft clusters, but required on older ZooKeeper ones).
fn controller_target(md: &Metadata) -> Target {
    if md.controller >= 0 && md.brokers.iter().any(|b| b.node_id == md.controller) {
        Target::Node(md.controller)
    } else {
        Target::Any
    }
}
