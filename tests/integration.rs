//! End-to-end tests against a real broker. Skipped unless KAFKO_TEST_BROKERS
//! is set, e.g.:
//!
//! ```sh
//! make kafka-up
//! KAFKO_TEST_BROKERS=localhost:19092 cargo test --test integration
//! ```

use std::io::Write;
use std::process::{Command, Output, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

fn brokers() -> Option<String> {
    std::env::var("KAFKO_TEST_BROKERS")
        .ok()
        .filter(|b| !b.is_empty())
}

fn kafko(brokers: &str, args: &[&str], stdin: Option<&str>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_kafko-rs"));
    cmd.arg("-b")
        .arg(brokers)
        .args(args)
        .env(
            "KAFKO_CONFIG_DIR",
            std::env::temp_dir().join("kafko-it-no-config"),
        )
        .env("NO_COLOR", "1")
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn kafko");
    if let Some(input) = stdin {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    child.wait_with_output().expect("wait kafko")
}

fn ok(out: &Output) -> String {
    assert!(
        out.status.success(),
        "kafko failed: {}\nstdout: {}",
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout)
    );
    String::from_utf8(out.stdout.clone()).unwrap()
}

fn unique(prefix: &str) -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{n}")
}

#[test]
fn topic_lifecycle_produce_consume() {
    let Some(b) = brokers() else {
        eprintln!("skipping: KAFKO_TEST_BROKERS not set");
        return;
    };
    let topic = unique("kafko-it");

    let out = ok(&kafko(&b, &["topics", "create", &topic, "-p", "3"], None));
    assert!(
        out.contains("created (partitions=3, replication=1)"),
        "{out}"
    );

    // A new topic can take a moment to show up in every broker's metadata.
    let mut out = String::new();
    for _ in 0..20 {
        out = ok(&kafko(&b, &["topics", "list"], None));
        if out.lines().any(|l| l.starts_with(&topic)) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    assert!(
        out.lines()
            .any(|l| l.starts_with(&topic) && l.contains(" 3 ")),
        "{out}"
    );

    let out = ok(&kafko(&b, &["topics", "describe", &topic], None));
    assert!(out.contains("Partitions: 3"), "{out}");

    let input = "k1:{\"n\":1}\nk2:{\"n\":2}\nk1:{\"n\":3}\n";
    let out = kafko(
        &b,
        &[
            "produce",
            "-t",
            &topic,
            "-K",
            "--key-separator",
            ":",
            "-H",
            "src=it",
        ],
        Some(input),
    );
    ok(&out);
    assert!(String::from_utf8_lossy(&out.stderr).contains("produced 3 messages"));

    let out = ok(&kafko(
        &b,
        &[
            "consume",
            "-t",
            &topic,
            "--from-beginning",
            "-n",
            "3",
            "-f",
            "json",
            "-H",
        ],
        None,
    ));
    let lines: Vec<serde_json::Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    for l in &lines {
        assert_eq!(l["topic"], topic.as_str());
        assert_eq!(l["headers"]["src"], "it");
    }
    // Same key, same partition, in order.
    let k1: Vec<&serde_json::Value> = lines.iter().filter(|l| l["key"] == "k1").collect();
    assert_eq!(k1.len(), 2);
    assert_eq!(k1[0]["partition"], k1[1]["partition"]);
    assert!(k1[0]["offset"].as_i64() < k1[1]["offset"].as_i64());

    // Pinned partition + offset.
    let p = k1[1]["partition"].as_i64().unwrap().to_string();
    let o = k1[1]["offset"].as_i64().unwrap().to_string();
    let out = ok(&kafko(
        &b,
        &["consume", "-t", &topic, "-p", &p, "-o", &o, "-n", "1"],
        None,
    ));
    assert_eq!(out, "{\"n\":3}\n");

    let out = ok(&kafko(&b, &["topics", "delete", &topic], None));
    assert!(out.contains("deleted"), "{out}");
}

#[test]
fn bulk_produce_keeps_every_record_in_order() {
    let Some(b) = brokers() else { return };
    let topic = unique("kafko-it-bulk");
    ok(&kafko(&b, &["topics", "create", &topic, "-p", "3"], None));

    // 50k keyed records, small batches so several requests and partitions
    // are in play.
    let n = 50_000;
    let input: String = (0..n).map(|i| format!("k{}:{i}\n", i % 17)).collect();
    let out = kafko(
        &b,
        &[
            "produce",
            "-t",
            &topic,
            "-K",
            "--key-separator",
            ":",
            "--batch-size",
            "16384",
        ],
        Some(&input),
    );
    ok(&out);
    assert!(String::from_utf8_lossy(&out.stderr).contains(&format!("produced {n} messages")));

    let n_arg = n.to_string();
    let out = ok(&kafko(
        &b,
        &[
            "consume",
            "-t",
            &topic,
            "--from-beginning",
            "-n",
            &n_arg,
            "-K",
            "--key-separator",
            ":",
        ],
        None,
    ));
    let mut last: std::collections::HashMap<&str, i64> = Default::default();
    let mut seen = std::collections::HashSet::new();
    for line in out.lines() {
        let (k, v) = line.split_once(':').unwrap();
        let v: i64 = v.parse().unwrap();
        assert!(seen.insert(v), "duplicate record {v}");
        if let Some(prev) = last.insert(k, v) {
            assert!(v > prev, "key {k}: {v} after {prev}");
        }
    }
    assert_eq!(seen.len(), n);
    ok(&kafko(&b, &["topics", "delete", &topic], None));
}

#[test]
fn compression_codecs_roundtrip() {
    let Some(b) = brokers() else { return };
    let topic = unique("kafko-it-codec");
    ok(&kafko(&b, &["topics", "create", &topic], None));
    for codec in ["none", "gzip", "snappy", "lz4", "zstd"] {
        ok(&kafko(
            &b,
            &["produce", "-t", &topic, "--compression", codec],
            Some(codec),
        ));
    }
    let out = ok(&kafko(
        &b,
        &["consume", "-t", &topic, "--from-beginning", "-n", "5"],
        None,
    ));
    assert_eq!(out, "none\ngzip\nsnappy\nlz4\nzstd\n");
    ok(&kafko(&b, &["topics", "delete", &topic], None));
}

#[test]
fn consumer_group_shows_up() {
    let Some(b) = brokers() else { return };
    let topic = unique("kafko-it-group");
    let group = unique("kafko-it-g");
    ok(&kafko(&b, &["topics", "create", &topic, "-p", "2"], None));
    ok(&kafko(&b, &["produce", "-t", &topic], Some("a\nb\n")));
    let out = ok(&kafko(
        &b,
        &[
            "consume",
            "-t",
            &topic,
            "-G",
            &group,
            "--from-beginning",
            "-n",
            "2",
        ],
        None,
    ));
    assert_eq!(out.lines().count(), 2);
    let out = ok(&kafko(&b, &["groups", "list"], None));
    assert!(out.contains(&group), "{out}");
    let out = ok(&kafko(&b, &["groups", "describe", &group], None));
    assert!(out.contains(&format!("Group:    {group}")), "{out}");
    ok(&kafko(&b, &["topics", "delete", &topic], None));
}

#[test]
fn metadata_lists_brokers() {
    let Some(b) = brokers() else { return };
    let out = ok(&kafko(&b, &["metadata"], None));
    assert!(out.contains("BROKER  HOST"), "{out}");
}

#[test]
fn describe_missing_topic_fails() {
    let Some(b) = brokers() else { return };
    let out = kafko(&b, &["topics", "describe", &unique("kafko-missing")], None);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not found"));
}
