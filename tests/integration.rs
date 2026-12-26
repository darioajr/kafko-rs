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

#[test]
fn commits_only_emitted_records_and_describes_inactive_group() {
    let Some(b) = brokers() else { return };
    let topic = unique("kafko-commit");
    let group = unique("kafko-progress");
    ok(&kafko(&b, &["topics", "create", &topic, "-p", "1"], None));
    ok(&kafko(
        &b,
        &[
            "produce",
            "-t",
            &topic,
            "-H",
            "a=1",
            "-H",
            "b=x",
            "-H",
            "a=2",
            "--timestamp-ms",
            "0",
            "--compression",
            "lz4",
        ],
        Some("first\nsecond\nthird\n"),
    ));
    for (mode, expected, next, lag) in [
        ("", "first", "0", "3"),
        ("--commit", "first", "1", "2"),
        ("--auto-commit", "second", "2", "1"),
    ] {
        let mut args = vec![
            "consume",
            "-G",
            &group,
            "-t",
            &topic,
            "--from-beginning",
            "-n",
            "1",
            "-H",
            "-f",
            "json",
        ];
        if !mode.is_empty() {
            args.push(mode);
        }
        let line = ok(&kafko(&b, &args, None));
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["value"], expected);
        assert_eq!(v["timestamp_ms"], 0);
        assert_eq!(v["headers"]["a"], serde_json::json!(["1", "2"]));
        assert_eq!(v["header_entries"][1]["key"], "b");
        let desc = ok(&kafko(&b, &["groups", "describe", &group], None));
        let row = desc.lines().find(|l| l.starts_with(&topic));
        if mode.is_empty() {
            assert!(row.is_none(), "{desc}");
        } else {
            assert_eq!(
                row.unwrap_or_default()
                    .split_whitespace()
                    .collect::<Vec<_>>(),
                [topic.as_str(), "0", next, "3", lag],
                "{desc}"
            );
        }
    }
    ok(&kafko(&b, &["topics", "delete", &topic], None));
}

#[tokio::test]
async fn auto_commit_tracks_acknowledged_offsets_across_polls_and_close() {
    use kafko_rs::kafka::{Client, ClientOptions, ConsumeOptions, Consumer, Event};
    let Some(b) = brokers() else { return };
    let topic = unique("kafko-ack");
    let group = unique("kafko-auto");
    let opts = ClientOptions {
        brokers: vec![b.clone()],
        ..Default::default()
    };
    ok(&kafko(&b, &["topics", "create", &topic, "-p", "1"], None));
    ok(&kafko(&b, &["produce", "-t", &topic], Some("one\ntwo\n")));
    let admin = Client::new(&opts).unwrap();
    let mut c = Consumer::connect(
        &opts,
        ConsumeOptions {
            group: Some(group.clone()),
            topics: vec![topic.clone()],
            from_beginning: true,
            auto_commit: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let key = (topic.clone(), 0);
    let records = c.poll().await;
    let Event::Record(first) = &records[0] else {
        panic!("no record: {records:?}")
    };
    assert_eq!(first.offset, 0);
    c.store_offset(first).unwrap();
    let mut bad = first.clone();
    bad.offset = 100;
    assert!(c.store_offset(&bad).is_err());
    let desc = admin.describe_group(&group).await.unwrap();
    assert_eq!(desc.offsets[&key].committed, None);
    assert_eq!(desc.offsets[&key].lag(), None);
    ok(&kafko(&b, &["produce", "-t", &topic], Some("three\n")));
    let events = c.poll().await;
    let Event::Record(last) = &events[0] else {
        panic!("no record: {events:?}")
    };
    assert_eq!(last.offset, 2);
    assert!(c.store_offset(first).is_err());
    assert_eq!(
        admin.describe_group(&group).await.unwrap().offsets[&key].committed,
        Some(1)
    );
    c.store_offset(last).unwrap();
    c.close().await.unwrap();
    let desc = admin.describe_group(&group).await.unwrap();
    assert_eq!(desc.offsets[&key].committed, Some(3));
    assert_eq!(desc.offsets[&key].lag(), Some(0));
    ok(&kafko(&b, &["topics", "delete", &topic], None));
}

#[test]
fn failed_output_does_not_commit() {
    let Some(b) = brokers() else { return };
    let topic = unique("kafko-closed-pipe");
    let group = unique("kafko-no-progress");
    ok(&kafko(&b, &["topics", "create", &topic, "-p", "1"], None));
    ok(&kafko(
        &b,
        &["produce", "-t", &topic],
        Some("must-replay\n"),
    ));
    for mode in ["--auto-commit", "--commit"] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let status = Command::new(env!("CARGO_BIN_EXE_kafko-rs"))
            .args([
                "-b",
                &b,
                "consume",
                "-t",
                &topic,
                "-G",
                &group,
                "--from-beginning",
                mode,
                "-n",
                "1",
            ])
            .env(
                "KAFKO_CONFIG_DIR",
                std::env::temp_dir().join("kafko-it-no-config"),
            )
            .stdout(writer)
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(!status.success());
        let desc = ok(&kafko(&b, &["groups", "describe", &group], None));
        assert!(desc.contains("Empty") && !desc.contains(&topic), "{desc}");
    }
    ok(&kafko(&b, &["topics", "delete", &topic], None));
}
