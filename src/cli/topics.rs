use std::io::Write;
use std::time::Duration;

use anyhow::{Result, bail};
use clap::{Args, Subcommand};

use super::{GlobalArgs, go_slice, resolve_client_options, table, with_timeout};
use crate::kafka::Client;
use crate::kafka::conn::KafkaError;

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;

#[derive(Debug, Subcommand)]
pub enum TopicsCommand {
    /// List topics
    #[command(visible_alias = "ls")]
    List,
    /// Describe a topic (partitions, leader, ISR)
    Describe { topic: String },
    /// Create a topic
    Create(CreateArgs),
    /// Delete one or more topics
    #[command(visible_alias = "rm")]
    Delete {
        #[arg(required = true, value_name = "TOPIC")]
        topics: Vec<String>,
    },
}

#[derive(Debug, Args)]
pub struct CreateArgs {
    pub topic: String,
    /// Number of partitions
    #[arg(short = 'p', long, default_value_t = 1)]
    pub partitions: i32,
    /// Replication factor
    #[arg(short = 'r', long, default_value_t = 1)]
    pub replication: i16,
}

pub async fn run(g: &GlobalArgs, cmd: TopicsCommand) -> Result<()> {
    let client = Client::new(&resolve_client_options(g)?)?;
    let mut out = std::io::stdout().lock();
    match cmd {
        TopicsCommand::List => list(g, &client, &mut out).await,
        TopicsCommand::Describe { topic } => describe(g, &client, &topic, &mut out).await,
        TopicsCommand::Create(a) => {
            let timeout = Duration::from_secs(g.timeout.max(1));
            with_timeout(
                g,
                client.create_topic(&a.topic, a.partitions, a.replication, timeout),
            )
            .await?;
            writeln!(
                out,
                "topic {:?} created (partitions={}, replication={})",
                a.topic, a.partitions, a.replication
            )?;
            Ok(())
        }
        TopicsCommand::Delete { topics } => {
            let timeout = Duration::from_secs(g.timeout.max(1));
            let results = with_timeout(g, client.delete_topics(&topics, timeout)).await?;
            let mut failed = false;
            for (name, res) in results {
                match res {
                    Ok(()) => writeln!(out, "topic {name:?} deleted")?,
                    Err(e) => {
                        eprintln!("kafko-rs: failed to delete {name:?}: {e:#}");
                        failed = true;
                    }
                }
            }
            if failed {
                bail!("one or more deletes failed");
            }
            Ok(())
        }
    }
}

async fn list(g: &GlobalArgs, client: &Client, out: &mut dyn Write) -> Result<()> {
    let md = with_timeout(g, client.list_topics(None)).await?;
    let mut tw = table(out);
    writeln!(tw, "TOPIC\tPARTITIONS\tREPLICATION")?;
    for (name, t) in &md.topics {
        let rf = t.partitions.values().next().map_or(0, |p| p.replicas.len());
        writeln!(tw, "{name}\t{}\t{rf}", t.partitions.len())?;
    }
    tw.flush()?;
    Ok(())
}

async fn describe(g: &GlobalArgs, client: &Client, topic: &str, out: &mut dyn Write) -> Result<()> {
    let md = with_timeout(g, client.list_topics(Some(&[topic.to_string()]))).await?;
    let Some(t) = md.topics.get(topic) else {
        bail!("topic {topic:?} not found");
    };
    match t.error_code {
        0 => {}
        UNKNOWN_TOPIC_OR_PARTITION => bail!("topic {topic:?} not found"),
        code => return Err(KafkaError(code).into()),
    }
    writeln!(out, "Topic:      {}", t.name)?;
    writeln!(out, "Partitions: {}\n", t.partitions.len())?;
    let mut tw = table(out);
    writeln!(tw, "PARTITION\tLEADER\tREPLICAS\tISR")?;
    for (p, pm) in &t.partitions {
        writeln!(
            tw,
            "{p}\t{}\t{}\t{}",
            pm.leader,
            go_slice(&pm.replicas),
            go_slice(&pm.isr)
        )?;
    }
    tw.flush()?;
    Ok(())
}
