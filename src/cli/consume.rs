use std::io::{BufWriter, IsTerminal, Write};

use anyhow::{Result, bail};
use clap::Args;

use super::{GlobalArgs, is_broken_pipe, resolve_client_options, shutdown_signal};
use crate::format;
use crate::kafka::{ConsumeOptions, Consumer, Event};

pub const EXAMPLES: &str = "Examples:
  kafko-rs consume -t orders --from-beginning
  kafko-rs consume -t orders -t payments -G my-app
  kafko-rs consume -t orders -p 0 -o 1234 -n 10
  kafko-rs consume -t orders -f json --pretty
  kafko-rs consume -t binary -f hex
  kafko-rs consume -t events -f msgpack --pretty
  kafko-rs consume -t orders -f proto --proto-file=order.desc --proto-message=Order";

#[derive(Debug, Clone, Args)]
pub struct ConsumeArgs {
    /// Topic(s) to consume from (repeatable or comma-separated)
    #[arg(
        short = 't',
        long = "topic",
        value_delimiter = ',',
        value_name = "TOPIC"
    )]
    pub topics: Vec<String>,

    /// Consumer group ID
    #[arg(short = 'G', long, default_value = "", hide_default_value = true)]
    pub group: String,

    /// Commit emitted offsets on normal exit (requires -G)
    #[arg(long, conflicts_with = "auto_commit")]
    pub commit: bool,

    /// Commit after each successful output flush (requires -G)
    #[arg(long)]
    pub auto_commit: bool,

    /// Start at the earliest offset
    #[arg(long)]
    pub from_beginning: bool,

    /// Partition to pin to (first topic only; combine with --offset)
    #[arg(short = 'p', long, default_value_t = -1, allow_negative_numbers = true, hide_default_value = true)]
    pub partition: i32,

    /// Explicit starting offset (requires --partition)
    #[arg(short = 'o', long, default_value_t = -1, allow_negative_numbers = true, hide_default_value = true)]
    pub offset: i64,

    /// Output format: raw|json|hex|base64|msgpack|proto
    #[arg(short = 'f', long, default_value = "raw")]
    pub format: String,

    /// Pretty-print + colorize JSON output (json/msgpack/proto)
    #[arg(long)]
    pub pretty: bool,

    /// Include record key in output
    #[arg(short = 'K', long = "key")]
    pub include_key: bool,

    /// Separator between key and value
    #[arg(long, default_value = "\t", hide_default_value = true)]
    pub key_separator: String,

    /// Include record headers
    #[arg(short = 'H', long)]
    pub headers: bool,

    /// Prefix each line with topic/partition@offset
    #[arg(short = 'M', long)]
    pub metadata: bool,

    /// Stop after N messages (0 = unlimited)
    #[arg(short = 'n', long, default_value_t = 0)]
    pub limit: u64,

    /// Path to a .proto descriptor set (for -f proto)
    #[arg(
        long,
        default_value = "",
        hide_default_value = true,
        value_name = "FILE"
    )]
    pub proto_file: String,

    /// Fully-qualified protobuf message name (for -f proto)
    #[arg(
        long,
        default_value = "",
        hide_default_value = true,
        value_name = "NAME"
    )]
    pub proto_message: String,
}

pub async fn run(g: &GlobalArgs, a: ConsumeArgs) -> Result<()> {
    let topics: Vec<String> = a.topics.iter().filter(|t| !t.is_empty()).cloned().collect();
    if topics.is_empty() {
        bail!("at least one --topic is required");
    }

    if (a.commit || a.auto_commit) && (a.group.is_empty() || a.partition >= 0) {
        bail!("committing offsets requires --group without --partition");
    }
    let stdout = std::io::stdout();
    let formatter = format::new(format::Options {
        format: a.format.clone(),
        pretty: a.pretty,
        color: a.pretty && format::should_colorize(stdout.is_terminal()),
        include_key: a.include_key,
        key_separator: a.key_separator.clone(),
        headers: a.headers,
        metadata: a.metadata,
        proto_file: a.proto_file.clone(),
        proto_message: a.proto_message.clone(),
    })?;

    let client_opts = resolve_client_options(g)?;
    let mut consumer = Consumer::connect(
        &client_opts,
        ConsumeOptions {
            topics,
            // The CLI must flush stdout before committing and propagate commit errors.
            auto_commit: false,
            group: (!a.group.is_empty()).then(|| a.group.clone()),
            from_beginning: a.from_beginning,
            partition: (a.partition >= 0).then_some(a.partition),
            offset: (a.offset >= 0).then_some(a.offset),
        },
    )
    .await?;

    let mut out = BufWriter::new(stdout.lock());
    let result = pump(&mut consumer, formatter.as_ref(), &mut out, &a).await;
    let flushed = out.flush().map_err(anyhow::Error::from);
    let mut result = result.and(flushed);
    if result.is_ok() && (a.commit || a.auto_commit) {
        result = consumer.commit().await;
    }
    consumer.close().await?;

    match result {
        Err(e) if !a.commit && !a.auto_commit && is_broken_pipe(&e) => Ok(()),
        other => other,
    }
}

async fn pump(
    consumer: &mut Consumer,
    formatter: &dyn format::Formatter,
    out: &mut dyn Write,
    args: &ConsumeArgs,
) -> Result<()> {
    let stop = shutdown_signal();
    tokio::pin!(stop);
    let mut count = 0u64;
    let mut events = Vec::new();
    loop {
        tokio::select! {
            _ = &mut stop => return Ok(()),
            () = consumer.poll_into(&mut events) => {}
        }
        for ev in events.drain(..) {
            match ev {
                Event::Error(e) => eprintln!("kafko-rs: {e:#}"),
                Event::Record(r) => {
                    formatter.write_record(out, &r)?;
                    if args.commit || args.auto_commit {
                        consumer.store_offset(&r)?;
                    }
                    count += 1;
                    if args.limit > 0 && count >= args.limit {
                        return Ok(());
                    }
                }
            }
        }
        out.flush()?;
        if args.auto_commit {
            consumer.commit().await?;
        }
    }
}
