use std::io::BufRead;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::Args;

use super::{GlobalArgs, resolve_client_options};
use crate::kafka::{ProduceRecord, Producer, ProducerOptions};

pub const EXAMPLES: &str = r#"Examples:
  echo "hello" | kafko produce -t orders
  cat events.jsonl | kafko produce -t events --acks=all
  kafko produce -t users -K --key-separator=":" <<< "u1:{\"name\":\"alice\"}"
  kafko produce -t logs -H trace-id=abc -H source=web < lines.txt"#;

/// Longest accepted input line (same limit as the Go version's scanner).
const MAX_LINE: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Args)]
pub struct ProduceArgs {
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
}

pub async fn run(g: &GlobalArgs, a: ProduceArgs) -> Result<()> {
    if a.topic.is_empty() {
        bail!("--topic is required");
    }
    let client_opts = resolve_client_options(g)?;
    let mut producer = Producer::new(
        &client_opts,
        &ProducerOptions {
            required_acks: a.acks.clone(),
            compression: a.compression.clone(),
        },
    )?;
    let headers = parse_headers(&a.headers)?;

    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    let mut line = Vec::new();
    let mut count = 0u64;
    while read_line(&mut input, &mut line).context("read stdin")? {
        let rec = build_record(&line, &a, &headers);
        producer.produce(&rec).await.context("produce")?;
        count += 1;
    }
    eprintln!("kafko-rs: produced {count} messages to {}", a.topic);
    Ok(())
}

/// Reads one line without its trailing "\n" / "\r\n" (bufio.ScanLines
/// semantics). Returns false at EOF.
fn read_line(r: &mut dyn BufRead, line: &mut Vec<u8>) -> Result<bool> {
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
            topic: "t".into(),
            include_key,
            key_separator: sep.into(),
            headers: vec![],
            acks: "all".into(),
            compression: String::new(),
            partition: -1,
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
