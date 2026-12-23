//! Cluster-level client: bootstrap, broker address book, one pooled
//! connection per broker, metadata.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, anyhow, bail};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{MetadataRequest, MetadataResponse, TopicName};
use kafka_protocol::protocol::{Request, StrBytes};
use tokio::sync::Mutex as AsyncMutex;

use super::conn::{BrokerConn, Connector};
use super::{ClientOptions, auth};

/// Where to send a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// Any reachable broker (bootstrap or a known one).
    Any,
    /// A specific broker by node id.
    Node(i32),
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Target::Any => f.write_str("bootstrap broker"),
            Target::Node(id) => write!(f, "broker {id}"),
        }
    }
}

type Shared = Arc<AsyncMutex<Option<BrokerConn>>>;

#[derive(Default)]
struct State {
    /// node id → "host:port"
    addrs: HashMap<i32, String>,
    /// (node id, lane) → pooled connection. Lane 0 is the default; other
    /// lanes are extra connections for requests that run concurrently.
    conns: HashMap<(i32, usize), Shared>,
    /// connection opened to a seed address
    bootstrap: Option<Shared>,
}

pub struct Client {
    connector: Connector,
    seeds: Vec<String>,
    state: Mutex<State>,
}

#[derive(Debug, Clone, Default)]
pub struct BrokerMeta {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct PartitionMeta {
    pub partition: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub error_code: i16,
}

#[derive(Debug, Clone, Default)]
pub struct TopicMeta {
    pub name: String,
    pub internal: bool,
    pub error_code: i16,
    pub partitions: BTreeMap<i32, PartitionMeta>,
}

#[derive(Debug, Clone, Default)]
pub struct Metadata {
    pub cluster_id: Option<String>,
    pub controller: i32,
    pub brokers: Vec<BrokerMeta>,
    pub topics: BTreeMap<String, TopicMeta>,
}

impl Client {
    /// Validates options and builds the client. No connection is made yet.
    pub fn new(opts: &ClientOptions) -> Result<Self> {
        let seeds: Vec<String> = opts
            .brokers
            .iter()
            .map(|b| b.trim().to_string())
            .filter(|b| !b.is_empty())
            .collect();
        if seeds.is_empty() {
            bail!("no brokers configured (use --brokers or a profile)");
        }
        let tls = auth::build_tls(&opts.auth).context("tls")?;
        let sasl = auth::build_sasl(&opts.auth).context("sasl")?;
        let client_id = if opts.client_id.is_empty() {
            "kafko-rs"
        } else {
            &opts.client_id
        };
        Ok(Client {
            connector: Connector::new(client_id, tls, sasl),
            seeds,
            state: Mutex::new(State::default()),
        })
    }

    /// Records a broker address learned outside metadata (e.g. FindCoordinator).
    pub fn learn_broker(&self, node_id: i32, host: &str, port: i32) {
        let addr = join_host_port(host, port);
        let mut st = self.state.lock().unwrap();
        if st.addrs.get(&node_id) != Some(&addr) {
            st.addrs.insert(node_id, addr);
            st.conns.retain(|(id, _), _| *id != node_id);
        }
    }

    pub fn known_brokers(&self) -> Vec<i32> {
        let mut ids: Vec<i32> = self.state.lock().unwrap().addrs.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    fn slot(&self, target: Target, lane: usize) -> Shared {
        let mut st = self.state.lock().unwrap();
        match target {
            Target::Any => {
                if let Some(s) = &st.bootstrap {
                    return s.clone();
                }
                let s: Shared = Arc::new(AsyncMutex::new(None));
                st.bootstrap = Some(s.clone());
                s
            }
            Target::Node(id) => st
                .conns
                .entry((id, lane))
                .or_insert_with(|| Arc::new(AsyncMutex::new(None)))
                .clone(),
        }
    }

    async fn dial(&self, target: Target) -> Result<BrokerConn> {
        match target {
            Target::Node(id) => {
                let addr = self.addr_of(id);
                let addr = match addr {
                    Some(a) => a,
                    None => {
                        // Boxed: metadata -> call -> dial -> metadata.
                        Box::pin(self.metadata(Some(&[]))).await?;
                        self.addr_of(id)
                            .ok_or_else(|| anyhow!("broker {id} is not in cluster metadata"))?
                    }
                };
                self.connector.connect(&addr).await
            }
            Target::Any => {
                let mut errors = Vec::new();
                let mut candidates = self.seeds.clone();
                candidates.extend(self.state.lock().unwrap().addrs.values().cloned());
                for addr in candidates {
                    match self.connector.connect(&addr).await {
                        Ok(c) => return Ok(c),
                        Err(e) => errors.push(format!("{e:#}")),
                    }
                }
                bail!("unable to reach any broker: {}", errors.join("; "))
            }
        }
    }

    fn addr_of(&self, id: i32) -> Option<String> {
        self.state.lock().unwrap().addrs.get(&id).cloned()
    }

    /// Sends a request built for the negotiated version and returns the
    /// response. A broken or stale connection is redialed and the request
    /// retried once.
    pub async fn call<R, F>(&self, target: Target, build: F) -> Result<R::Response>
    where
        R: Request,
        F: Fn(i16) -> Result<R>,
    {
        self.call_on(target, 0, build).await
    }

    /// Like [`Client::call`], on connection `lane` to the target. Requests on
    /// different lanes to the same broker run concurrently, each on its own
    /// connection (opened on first use).
    pub async fn call_on<R, F>(&self, target: Target, lane: usize, build: F) -> Result<R::Response>
    where
        R: Request,
        F: Fn(i16) -> Result<R>,
    {
        let slot = self.slot(target, lane);
        let mut guard = slot.lock().await;
        let mut attempt = 0;
        loop {
            attempt += 1;
            if guard.as_ref().is_none_or(|c| c.is_poisoned()) {
                *guard = Some(self.dial(target).await?);
            }
            let conn = guard.as_mut().unwrap();
            let version = conn.version::<R>()?;
            let req = build(version)?;
            match conn.send(&req, version).await {
                Ok(resp) => return Ok(resp),
                Err(e) if attempt == 1 && is_io(&e) => {
                    *guard = None;
                    continue;
                }
                Err(e) => {
                    if is_io(&e) {
                        *guard = None;
                    }
                    return Err(e.context(format!("{target}")));
                }
            }
        }
    }

    /// Like [`Client::call`] for requests the broker does not answer.
    pub async fn call_oneway<R, F>(&self, target: Target, build: F) -> Result<()>
    where
        R: Request,
        F: Fn(i16) -> Result<R>,
    {
        self.call_oneway_on(target, 0, build).await
    }

    /// Like [`Client::call_oneway`], on connection `lane` to the target.
    pub async fn call_oneway_on<R, F>(&self, target: Target, lane: usize, build: F) -> Result<()>
    where
        R: Request,
        F: Fn(i16) -> Result<R>,
    {
        let slot = self.slot(target, lane);
        let mut guard = slot.lock().await;
        if guard.as_ref().is_none_or(|c| c.is_poisoned()) {
            *guard = Some(self.dial(target).await?);
        }
        let conn = guard.as_mut().unwrap();
        let version = conn.version::<R>()?;
        let req = build(version)?;
        let res = conn.send_oneway(&req, version).await;
        if res.is_err() {
            *guard = None;
        }
        res.with_context(|| format!("{target}"))
    }

    /// Fetches cluster metadata. `None` asks for every topic, `Some(&[])`
    /// for brokers only. Topics are never auto-created.
    pub async fn metadata(&self, topics: Option<&[String]>) -> Result<Metadata> {
        let resp: MetadataResponse = self
            .call(Target::Any, |v| {
                let topics = match topics {
                    None if v == 0 => Some(Vec::new()),
                    None => None,
                    Some(ts) => Some(
                        ts.iter()
                            .map(|t| {
                                MetadataRequestTopic::default()
                                    .with_name(Some(TopicName(StrBytes::from_string(t.clone()))))
                            })
                            .collect(),
                    ),
                };
                // Note: on v0 an empty list means "all topics"; harmless here.
                Ok(MetadataRequest::default()
                    .with_topics(topics)
                    .with_allow_auto_topic_creation(v < 4))
            })
            .await
            .context("metadata")?;

        let md = convert_metadata(resp);
        {
            let mut st = self.state.lock().unwrap();
            for b in &md.brokers {
                let addr = join_host_port(&b.host, b.port);
                if st.addrs.get(&b.node_id) != Some(&addr) {
                    st.addrs.insert(b.node_id, addr);
                    st.conns.retain(|(id, _), _| *id != b.node_id);
                }
            }
        }
        Ok(md)
    }
}

fn is_io(e: &anyhow::Error) -> bool {
    e.chain()
        .any(|c| c.downcast_ref::<std::io::Error>().is_some())
}

fn join_host_port(host: &str, port: i32) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn convert_metadata(resp: MetadataResponse) -> Metadata {
    let brokers = resp
        .brokers
        .into_iter()
        .map(|b| BrokerMeta {
            node_id: b.node_id.0,
            host: b.host.to_string(),
            port: b.port,
            rack: b.rack.map(|r| r.to_string()),
        })
        .collect();
    let topics = resp
        .topics
        .into_iter()
        .filter_map(|t| {
            let name = t.name?.0.to_string();
            let partitions = t
                .partitions
                .into_iter()
                .map(|p| {
                    (
                        p.partition_index,
                        PartitionMeta {
                            partition: p.partition_index,
                            leader: p.leader_id.0,
                            replicas: p.replica_nodes.iter().map(|b| b.0).collect(),
                            isr: p.isr_nodes.iter().map(|b| b.0).collect(),
                            error_code: p.error_code,
                        },
                    )
                })
                .collect();
            Some((
                name.clone(),
                TopicMeta {
                    name,
                    internal: t.is_internal,
                    error_code: t.error_code,
                    partitions,
                },
            ))
        })
        .collect();
    Metadata {
        cluster_id: resp.cluster_id.map(|c| c.to_string()),
        controller: resp.controller_id.0,
        brokers,
        topics,
    }
}
