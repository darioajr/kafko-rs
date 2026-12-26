use std::io::{BufRead, BufReader, Read};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use clap::Args;
use tokio::sync::mpsc;

use super::{GlobalArgs, resolve_client_options};
use crate::kafka::{ProduceRecord, Producer, ProducerOptions};

pub const EXAMPLES: &str = r#"Examples:
  echo "hello" | kafko-rs produce -t orders
  cat events.jsonl | kafko-rs produce -t events --acks=all
  kafko-rs produce -t users -K --key-separator=":" <<< "u1:{\"name\":\"alice\"}"
  kafko-rs produce -t logs -H trace-id=abc -H source=web < lines.txt"#;

/// Longest accepted input line (same limit as the Go version's scanner).
const MAX_LINE: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Args)]
pub struct ProduceArgs {
    /// Creation time in Unix milliseconds (including 0), defaults to now
    #[arg(long, alias="timestamp", value_parser=clap::value_parser!(i64).range(0..))]
    pub timestamp_ms: Option<i64>,

    /// Topic to produce to (required)
    #[arg(short = 't', long, default_value = "", hide_default_value = true)]
    pub topic: String,

    /// Extract key from each line using --key-separator
    #[arg(short = 'K', long = "key")]
    pub include_key: bool,

    /// Separator splitting key and value in input
    #[arg(long, default_value = "\t", hide_default_value = true)]
    pub key_separator: String,

    /// Header in key=value form (repeatable)
    #[arg(short = 'H', long = "header", value_name = "KEY=VALUE")]
    pub headers: Vec<String>,

    /// Required acks: all|leader|none
    #[arg(long, default_value = "all")]
    pub acks: String,

    /// Compression: none|gzip|snappy|lz4|zstd
    #[arg(long, default_value = "", hide_default_value = true)]
    pub compression: String,

    /// Force partition (default: hash by key)
    #[arg(short = 'p', long, default_value_t = -1, allow_negative_numbers = true, hide_default_value = true)]
    pub partition: i32,

    /// Max time a batch waits for more records before it is sent
    #[arg(long, default_value_t = 5, value_name = "MS")]
    pub linger_ms: u64,

    /// Max batch size per partition, in bytes
    #[arg(long, default_value_t = 1_000_000, value_name = "BYTES")]
    pub batch_size: usize,
}

/// Records handed from the stdin thread to the producer at once, at most.
const CHUNK: usize = 1024;

pub async fn run(g: &GlobalArgs, a: ProduceArgs) -> Result<()> {
    if a.topic.is_empty() {
        bail!("--topic is required");
    }
    if a.batch_size == 0 {
        bail!("--batch-size must be greater than 0");
    }
    let client_opts = resolve_client_options(g)?;
    let mut producer = Producer::new(
        &client_opts,
        &ProducerOptions {
            required_acks: a.acks.clone(),
            compression: a.compression.clone(),
            linger: Some(Duration::from_millis(a.linger_ms)),
            batch_bytes: Some(a.batch_size),
        },
    )?;
    let headers = parse_headers(&a.headers)?;

    // stdin is read on its own thread, so reading and parsing overlap with
    // encoding and the network.
    let (tx, rx) = mpsc::channel(64);
    {
        let a = a.clone();
        std::thread::spawn(move || {
            read_input(
                BufReader::with_capacity(1 << 20, std::io::stdin()),
                &a,
                &headers,
                &tx,
            )
        });
    }

    match pump(&mut producer, rx).await {
        Ok(()) => {
            eprintln!(
                "kafko-rs: produced {} messages to {}",
                producer.acked(),
                a.topic
            );
            Ok(())
        }
        Err(e) if producer.sent() == 0 => Err(e),
        Err(e) => Err(anyhow!(
            "{e:#} ({} of {} messages acknowledged)",
            producer.acked(),
            producer.sent()
        )),
    }
}

/// Feeds records to the producer as they arrive and sends what is left at
/// end of input. A read error stops the input, but what was read before it
/// is still delivered.
async fn pump(
    producer: &mut Producer,
    mut rx: mpsc::Receiver<Result<Vec<ProduceRecord>>>,
) -> Result<()> {
    let mut read_error = None;
    loop {
        tokio::select! {
            biased;
            r = producer.tick(), if producer.has_work() => r.context("produce")?,
            msg = rx.recv() => match msg {
                Some(Ok(chunk)) => {
                    for rec in chunk {
                        producer.send(rec).await.context("produce")?;
                    }
                }
                Some(Err(e)) => {
                    read_error = Some(e);
                    break;
                }
                None => break,
            },
        }
    }
    producer.flush().await.context("produce")?;
    match read_error {
        Some(e) => Err(e.context("read stdin")),
        None => Ok(()),
    }
}

/// Reads lines into records and sends them in chunks. A chunk is sent as soon
/// as no complete line is left in the buffer, so a line typed interactively
/// goes out at once while piped input travels in chunks of up to [`CHUNK`].
fn read_input<R: Read>(
    mut input: BufReader<R>,
    a: &ProduceArgs,
    headers: &[(String, Bytes)],
    tx: &mpsc::Sender<Result<Vec<ProduceRecord>>>,
) {
    let mut line = Vec::new();
    let mut chunk = Vec::with_capacity(CHUNK);
    loop {
        match read_line(&mut input, &mut line) {
            Ok(true) => chunk.push(build_record(&line, a, headers)),
            Ok(false) => break,
            Err(e) => {
                if !chunk.is_empty() {
                    let _ = tx.blocking_send(Ok(std::mem::take(&mut chunk)));
                }
                let _ = tx.blocking_send(Err(e));
                return;
            }
        }
        if chunk.len() >= CHUNK || !input.buffer().contains(&b'\n') {
            let full = std::mem::replace(&mut chunk, Vec::with_capacity(CHUNK));
            if tx.blocking_send(Ok(full)).is_err() {
                return; // producer gave up
            }
        }
    }
    if !chunk.is_empty() {
        let _ = tx.blocking_send(Ok(chunk));
    }
}

/// Reads one line without its trailing "\n" / "\r\n" (bufio.ScanLines
/// semantics). Returns false at EOF.
fn read_line(r: &mut impl BufRead, line: &mut Vec<u8>) -> Result<bool> {
    line.clear();
    loop {
        let buf = r.fill_buf()?;
        if buf.is_empty() {
            return Ok(!line.is_empty());
        }
        match buf.iter().position(|&b| b == b'\n') {
            Some(i) => {
                line.extend_from_slice(&buf[..i]);
                r.consume(i + 1);
                break;
            }
            None => {
                let n = buf.len();
                line.extend_from_slice(buf);
                r.consume(n);
            }
        }
        if line.len() > MAX_LINE {
            bail!("line too long (limit {MAX_LINE} bytes)");
        }
    }
    if line.len() > MAX_LINE {
        bail!("line too long (limit {MAX_LINE} bytes)");
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    Ok(true)
}

fn build_record(line: &[u8], a: &ProduceArgs, headers: &[(String, Bytes)]) -> ProduceRecord {
    let mut rec = ProduceRecord {
        topic: a.topic.clone(),
        timestamp_ms: a.timestamp_ms,
        partition: (a.partition >= 0).then_some(a.partition),
        headers: headers.to_vec(),
        ..Default::default()
    };
    let sep = if a.key_separator.is_empty() {
        "\t"
    } else {
        a.key_separator.as_str()
    };
    let split = a.include_key.then(|| find(line, sep.as_bytes())).flatten();
    match split {
        Some(i) => {
            rec.key = Some(Bytes::copy_from_slice(&line[..i]));
            rec.value = Some(Bytes::copy_from_slice(&line[i + sep.len()..]));
        }
        None => rec.value = Some(Bytes::copy_from_slice(line)),
    }
    rec
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_headers(raw: &[String]) -> Result<Vec<(String, Bytes)>> {
    raw.iter()
        .map(|s| match s.split_once('=') {
            Some((k, v)) => Ok((k.to_string(), Bytes::copy_from_slice(v.as_bytes()))),
            None => bail!("invalid header {s:?} (expected key=value)"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(include_key: bool, sep: &str) -> ProduceArgs {
        ProduceArgs {
            timestamp_ms: None,
            topic: "t".into(),
            include_key,
            key_separator: sep.into(),
            headers: vec![],
            acks: "all".into(),
            compression: String::new(),
            partition: -1,
            linger_ms: 5,
            batch_size: 1_000_000,
        }
    }

    #[test]
    fn record_without_key() {
        let r = build_record(b"a:b", &args(false, ":"), &[]);
        assert_eq!(r.key, None);
        assert_eq!(r.value.as_deref(), Some(&b"a:b"[..]));
        assert_eq!(r.partition, None);
    }

    #[test]
    fn record_with_key() {
        let r = build_record(b"u1:{\"a\":1}", &args(true, ":"), &[]);
        assert_eq!(r.key.as_deref(), Some(&b"u1"[..]));
        assert_eq!(r.value.as_deref(), Some(&b"{\"a\":1}"[..]));

        let r = build_record(b"k\tv\tw", &args(true, ""), &[]);
        assert_eq!(r.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(r.value.as_deref(), Some(&b"v\tw"[..]));

        // separator missing: whole line is the value
        let r = build_record(b"novalue", &args(true, ":"), &[]);
        assert_eq!(r.key, None);
        assert_eq!(r.value.as_deref(), Some(&b"novalue"[..]));

        // multi-byte separator
        let r = build_record(b"k::v", &args(true, "::"), &[]);
        assert_eq!(r.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(r.value.as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn headers() {
        let h = parse_headers(&["a=1".into(), "b=x=y".into(), "c=".into()]).unwrap();
        assert_eq!(h[0], ("a".into(), Bytes::from_static(b"1")));
        assert_eq!(h[1], ("b".into(), Bytes::from_static(b"x=y")));
        assert_eq!(h[2], ("c".into(), Bytes::new()));
        assert_eq!(
            parse_headers(&["nope".into()]).unwrap_err().to_string(),
            r#"invalid header "nope" (expected key=value)"#
        );
    }

    #[test]
    fn line_reader() {
        let mut input: &[u8] = b"one\r\ntwo\n\nthree";
        let mut line = Vec::new();
        let mut got = Vec::new();
        while read_line(&mut input, &mut line).unwrap() {
            got.push(String::from_utf8(line.clone()).unwrap());
        }
        assert_eq!(got, vec!["one", "two", "", "three"]);
    }
}
