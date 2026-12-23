# Benchmarks

[`bench.sh`](bench.sh) measures kafko-rs against other Kafka command-line clients on the same broker, with the same data and the same semantics. It uses [hyperfine](https://github.com/sharkdp/hyperfine) for timing.

## What is measured

| Scenario | What runs | Measures |
|---|---|---|
| `metadata` | one metadata request (`kcat -L` for kcat) | startup and connection cost |
| `consume` | read `CONSUME_N` records from the beginning of a topic, then exit | fetch, decode and output throughput |
| `produce` | write `PRODUCE_N` lines from a file, `acks=all`, no compression | producer throughput |
| `produce-lz4` | the same with lz4 compression | producer throughput when the network is not the limit |
| `resources` | size of the binary plus the shared libraries it loads that are not part of the OS; peak RSS of one consume run | footprint |

Every tool gets identical input: one record per line, `VALUE_SIZE` bytes each, no keys, spread over `PARTITIONS` partitions. Output goes to `/dev/null`. Each scenario runs once as warm-up and then `RUNS` times. The script creates two fresh topics per run and deletes them at the end.

Tools included, when found on `PATH`:

- `kafko-rs` (this project)
- `kafko`, the Go version
- `kcat` (librdkafka)
- `jvm-console`: the official `kafka-console-consumer.sh` and `kafka-console-producer.sh`, opt-in, run inside the broker container (see below)

## Running it

You need hyperfine and a broker. kafko-rs must be on `PATH`, because it creates the benchmark topics. Install the other tools if you want them compared:

```sh
brew install hyperfine kcat
brew install darioajr/tap/kafko
```

On Debian/Ubuntu, install them with `apt install hyperfine kcat`.

Start the local broker and run the benchmark:

```sh
make kafka-up
make bench
```

Results are written to `bench/results/`, which is not committed: `summary.md` has everything, and there is one `.md` and one `.json` per scenario (hyperfine exports).

### Options

All settings are environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `BROKERS` | `localhost:19092` | bootstrap broker |
| `CONSUME_N` | `200000` | records read per consume run |
| `PRODUCE_N` | `20000` | records written per produce run (kafko Go needs ~0.2 ms per record) |
| `VALUE_SIZE` | `100` | bytes per record |
| `PARTITIONS` | `3` | partitions of the benchmark topics |
| `RUNS` | `5` | measured runs per scenario |
| `TOOLS` | `kafko-rs kafko kcat` | tools to compare: names on `PATH` or paths to binaries |
| `JVM_CONTAINER` | (unset) | broker container name; enables `jvm-console` |
| `ENGINE` | `docker`, else `podman` | container engine for `jvm-console` |
| `OUT` | `bench/results` | output directory |

Compare a local build against the released kafko-rs:

```sh
cargo build --release
TOOLS="./target/release/kafko-rs kafko-rs" bench/bench.sh
```

A larger run, with the Java console clients included:

```sh
CONSUME_N=1000000 JVM_CONTAINER=kafko-dev-kafka bench/bench.sh
```

### Adding a tool

Add a branch for it to `cmd_metadata`, `cmd_consume` and `cmd_produce` in `bench.sh`. Each one prints the command line for that tool, or an empty string to skip that scenario. Keep the same semantics: read from the beginning, stop after exactly N records, `acks=all`, no compression.

## Reading the results

- **Producer design.** kafko (Go) sends one record per request and waits for its acknowledgement before sending the next, so its produce time is round-trip latency × N. kafko-rs, kcat and the Java producer batch records per partition and keep several requests in flight.
- **Uncompressed produce is limited by the network path, not the client.** On macOS, Docker and Podman forward the broker port from the host into a VM, which caps throughput at roughly 150 MB/s. kafko-rs and kcat both reach that cap (kafko-rs using about half of kcat's CPU time), so they tie within the noise. With compression less data crosses the link, and the difference between clients shows: that is what `produce-lz4` measures.
- **`jvm-console`** runs inside the broker container. It skips the host-to-VM port forwarding the other tools go through, but it pays JVM startup (around 1 s) on every run. hyperfine's memory figure for it is that of the `docker exec` client, not of the JVM, so the resources table shows n/a.
- **Binary size** counts what you have to install: the executable plus every shared library it loads that does not ship with the OS, found recursively with `otool -L` (macOS) or `ldd` (Linux, everything but the C runtime). kafko-rs and kafko are self-contained, so it is just the binary. kcat is a small executable on top of librdkafka and its dependencies (OpenSSL, zstd, lz4, Avro and others).
- **Small N is noisy.** With few records, fixed delays dominate: connection setup, and librdkafka's `fetch.wait.max.ms` of 500 ms. Use `CONSUME_N` of 1M or more to compare throughput.
- **Docker/Podman on macOS** adds a VM network hop. On Linux with a native broker, absolute numbers are lower; the ratios between tools are what matters.
- Close other heavy programs and repeat a run before drawing conclusions. hyperfine reports ±σ, min and max for a reason.

## Reference results

Apple Silicon (arm64) MacBook, macOS. Broker: `apache/kafka` 4.3.1 in Podman, single node. 1M records consumed, 200k produced, 100 B values, 3 partitions, 5 runs (+1 warm-up) each.

| | kafko-rs main (after 0.1.0) | kafko (Go) 0.4.0 | kcat 1.7.0 (librdkafka 2.16.0) | Java console 4.3.1 |
|---|--:|--:|--:|--:|
| metadata | **7 ms** | 16 ms | 84 ms | n/a |
| consume 1M | **394 ms** | 2055 ms | 518 ms | 3325 ms |
| produce 200k | 178 ms | 37.1 s | **167 ms** | 1449 ms |
| produce 200k, lz4 | **74 ms** | 37.4 s | 86 ms | 1429 ms |
| peak RSS, consume 1M | **18 MB** | 58 MB | 26 MB | n/a |
| binary + libraries | 3.2 MB | 18.9 MB | 9.7 MB (0.1 MB binary + 12 libraries) | JVM + Kafka jars |

Uncompressed produce: kafko-rs and kcat are within one standard deviation of each other (178 ± 21 ms and 167 ± 7 ms; best runs 156 ms and 158 ms in a separate 15-run comparison), both at the limit of the port forwarding. With lz4, kafko-rs is 14% faster.

kcat's 12 libraries on macOS (Homebrew): libcrypto 4.7 MB and libssl 0.9 MB (OpenSSL), librdkafka 2.3 MB, librdkafka++ 0.1 MB, libzstd 0.6 MB, libavro 0.2 MB, liblzma 0.2 MB, liblz4 0.2 MB, libjansson 0.1 MB, libserdes 0.1 MB, libsnappy 0.1 MB, libyajl 0.05 MB. System libraries (libSystem, libsasl2, libcurl, libz) are not counted.

In short: kafko-rs has the fastest startup, consume and compressed produce, ties kcat on uncompressed produce, and has the lowest memory and the smallest install.
