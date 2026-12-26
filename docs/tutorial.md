# Tutorial: kafko-rs against a local broker

This walkthrough starts a throwaway single-node Kafka on your machine and goes through every kafko-rs command: topics, producing, consuming, formats, consumer groups and the TUI. It takes about ten minutes.

The code blocks contain only commands, no `#` comments, so you can paste them straight into any shell (zsh does not treat `#` as a comment in interactive mode unless `setopt interactive_comments` is set).

## 1. Prerequisites

- kafko-rs installed. The quickest ways:

  macOS or Linux with Homebrew:

  ```sh
  brew trust darioajr/tap
  brew install darioajr/tap/kafko-rs
  ```

  Any platform with a Rust toolchain:

  ```sh
  cargo install --git https://github.com/darioajr/kafko-rs --locked
  ```

  Debian/Ubuntu, Fedora/RHEL, Alpine and Arch packages, Windows binaries and container images are covered in [Install](../README.md#install).

  Check the installation:

  ```sh
  kafko-rs version
  ```

- Docker or Podman. With Podman on macOS, start the VM first with `podman machine start`. Replace `docker` with `podman` below if that is what you use; the flags are identical.

## 2. Start Kafka

A single KRaft node (no ZooKeeper) listening on `localhost:19092`:

```sh
docker run -d --rm --name kafko-dev-kafka -p 19092:19092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:19092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:19092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  apache/kafka:latest
```

If you have the repository cloned, `make kafka-up` does the same and waits for the broker to answer.

The broker needs a few seconds to boot. To avoid repeating `-b localhost:19092` on every command, define an alias:

```sh
alias k='kafko-rs -b localhost:19092'
```

Then check the cluster. Repeat after a few seconds if it reports a connection error:

```sh
k metadata
```

```text
Cluster:    5L6g3nShT-eMCtK--X86sw
Controller: 1

BROKER  HOST       PORT   RACK
1       localhost  19092
```

> Prefer profiles over aliases for real clusters: see [Profiles](../README.md#profiles). The alias keeps this tutorial self-contained.

## 3. Topics

Create one topic with three partitions and one with the default single partition, then list and inspect them:

```sh
k topics create orders -p 3
k topics create events
k topics list
k topics describe orders
```

`describe` shows the leader, replicas and in-sync replicas of each partition.

## 4. Produce

kafko-rs reads stdin and sends **one record per line**.

Records with a key: `-K` splits each line on `--key-separator`. Records with the same key always land on the same partition (murmur2 hashing, compatible with the Java client):

```sh
printf 'u1:order A\nu2:order B\nu1:order C\n' | k produce -t orders -K --key-separator :
```

A JSON value with headers:

```sh
echo '{"id":1,"user":"ana","total":42.5}' | k produce -t events -H source=cli -H env=dev
```

Ten thousand records, compressed with zstd (`gzip`, `snappy` and `lz4` also work):

```sh
seq 1 10000 | k produce -t events --compression zstd
```

Durability is set with `--acks all|leader|none` (default `all`), and `-p N` forces a partition.

Records are sent in batches: kafko-rs waits up to 5 ms (`--linger-ms`) for more lines before sending, so piped input goes out in large requests while a line typed by hand still shows up right away.

## 5. Consume

Without `--from-beginning` a consumer starts at the end of the topic and waits for new records. Stop it with Ctrl-C, or let `-n N` stop it after N records.

Keys (`-K`) and the `topic/partition@offset` prefix (`-M`):

```sh
k consume -t orders --from-beginning -K -M -n 3
```

The record as a JSON envelope, pretty-printed and colorized:

```sh
k consume -t events --from-beginning -f json --pretty -n 1
```

```json
{
  "topic": "events",
  "partition": 0,
  "offset": 0,
  "timestamp_ms": 1797977048918,
  "value": {
    "id": 1,
    "user": "ana",
    "total": 42.5
  }
}
```

A value that is valid JSON is embedded as-is; anything else becomes a JSON string. `"key"` appears whenever the record has one; add `-H` to include `"headers"` too.

Headers (`-H`) in raw output:

```sh
k consume -t events --from-beginning -H -n 1
```

A fixed partition and offset, values shown as hex:

```sh
k consume -t orders -p 0 -o 0 -f hex
```

Pipe into other tools. `events` now holds 10001 records (one JSON plus ten thousand numbers), so `-n 10001` reads them all and exits:

```sh
k consume -t events --from-beginning -n 10001 | wc -l
```

Other formats: `base64`, `msgpack` and `proto` (with `--proto-file` and `--proto-message`). See [Output formats](../README.md#output-formats).

## 6. Live tail

Open two terminals, both with the `k` alias defined.

Terminal A, waiting for records:

```sh
k consume -t orders -K -M
```

Terminal B, interactive producer. Each line you type and confirm with Enter is one record; Ctrl-D ends it:

```sh
k produce -t orders
```

## 7. Consumer groups

Members of the same group share the partitions of a topic. Open two terminals and start one member in each:

```sh
k consume -t orders -G group1 -M
```

In a third terminal, see the group and who owns which partition:

```sh
k groups list
k groups describe group1
```

With two members and three partitions, one member gets two partitions and the other gets one (range assignor). Produce a few keyed records from the third terminal and watch each one show up on exactly one member:

```sh
printf 'u1:x\nu2:y\nu3:z\nu4:w\n' | k produce -t orders -K --key-separator :
```

Stop both members with Ctrl-C and describe again: the group is `Empty`, because members leave the group on exit.

By default `-G` resumes at committed offsets and leaves them unchanged. Try a fresh group to save the next position on exit, then inspect the committed offset and lag.

```sh
k consume -t orders -G checkpoint-demo --from-beginning -n 1 --commit
k groups describe checkpoint-demo
```

For continuous consumption, `--auto-commit` commits after each successful output flush. A downstream process can still fail after that flush. See [consumer group offsets](../README.md#consumer-group-offsets).

## 8. TUI

```sh
k tui
```

Topic list:

- Up/Down or `j`/`k` move; PgUp/PgDn, `g`/`G` jump.
- `/` filters topics by name; Enter confirms, Esc clears.
- Enter opens a live tail of the selected topic.
- `q` or Ctrl-C quits.

Message view:

- Up/Down or `j`/`k` scroll; `g` jumps to the top, `G` (or End) follows new records again.
- `/` filters messages.
- `c` clears the screen.
- Esc or `q` goes back to the topic list.

Produce from another terminal while a topic is open to see records arrive.

## 9. Error handling

Each of these fails fast with a readable message instead of hanging:

```sh
k topics describe does-not-exist
k consume -t orders -o 5
kafko-rs -b localhost:9999 metadata
```

The first describes a topic that does not exist, the second uses `--offset` without `--partition`, and the third talks to a broker that is not running.

## 10. Clean up

```sh
k topics delete orders events
docker stop kafko-dev-kafka
```

The container was started with `--rm`, so stopping it also deletes its data. On macOS with Podman you can also run `podman machine stop`.

## Next steps

- [Profiles](../README.md#profiles): save brokers, TLS and SASL settings per cluster.
- [Authentication](../README.md#authentication): TLS, mTLS, PLAIN, SCRAM, OAuth, Kerberos and OpenSSL.
- `kafko-rs <command> --help` lists every flag.
