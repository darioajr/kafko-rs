<h1 align="center">kafko-rs</h1>

<p align="center"><em>speak Kafka from your terminal — now in Rust</em></p>

A Rust reimplementation of [kafko](https://github.com/darioajr/kafko): a modern, container-friendly Kafka CLI. Produce, consume, and inspect Kafka topics with a Unix pipe philosophy. **No JVM. No librdkafka.** The Kafka client is written in pure Rust on top of the [`kafka-protocol`](https://crates.io/crates/kafka-protocol) wire types, so the default Linux build produces a single static binary (~3.5 MB, ~1.6 MB UPX-packed on Linux) and a ~2 MB `FROM scratch` image.

| | kcat | kafko (Go) | kafko-rs |
|---|---|---|---|
| Language | C | Go | Rust |
| Kafka client | librdkafka (C) | franz-go | built-in, on `kafka-protocol` |
| Static binary | hard | `CGO_ENABLED=0` | musl (`cargo zigbuild`) |
| Docker image | ~80 MB | ~5 MB | ~2 MB (`FROM scratch`) |
| Config profiles | `-F` file | TOML profiles | same TOML profiles |
| Output formats | raw, JSON | raw, JSON, hex, base64, MessagePack, Protobuf | same |
| Interactive mode | — | TUI (bubbletea) | TUI (ratatui) |
| Auth | SASL, TLS | SASL (PLAIN / SCRAM 256/512), TLS, mTLS | TLS, mTLS, PLAIN, SCRAM, OAUTHBEARER, optional OIDC, OpenSSL and Kerberos |

---

## Install

kafko-rs installs side by side with the Go kafko: every artifact is named `kafko-rs` (binary, formula, packages, images). Both read the same profiles (`~/.config/kafko/config.toml`) and `KAFKO_*` env vars.

### Homebrew (macOS / Linux)

```sh
brew trust darioajr/tap
brew install darioajr/tap/kafko-rs
```

Homebrew 7 refuses formulae from third-party taps until you trust them; `brew trust` is needed once per tap.

### Linux packages (.deb / .rpm / .apk / Arch)

Static musl binaries for `amd64` and `arm64` are packaged on every [release](https://github.com/darioajr/kafko-rs/releases). Replace `<ver>` (e.g. `0.1.0`) and `<arch>` (`amd64` or `arm64`).

```sh
# Debian / Ubuntu
curl -LO https://github.com/darioajr/kafko-rs/releases/latest/download/kafko-rs_<ver>_linux_<arch>.deb
sudo dpkg -i kafko-rs_*.deb

# Fedora / RHEL / Rocky / Alma (packages are unsigned: use dnf, or rpm --nosignature on Fedora)
sudo dnf install https://github.com/darioajr/kafko-rs/releases/latest/download/kafko-rs_<ver>_linux_<arch>.rpm

# Alpine
curl -LO https://github.com/darioajr/kafko-rs/releases/latest/download/kafko-rs_<ver>_linux_<arch>.apk
sudo apk add --allow-untrusted kafko-rs_*.apk

# Arch / Manjaro
curl -LO https://github.com/darioajr/kafko-rs/releases/latest/download/kafko-rs_<ver>_linux_<arch>.pkg.tar.zst
sudo pacman -U kafko-rs_*.pkg.tar.zst
```

The binary lands at `/usr/bin/kafko-rs`; docs and an example config at `/usr/share/doc/kafko-rs/`.

### Docker

Multi-arch images (`linux/amd64`, `linux/arm64`, `FROM scratch`, ~2 MB) on three registries:

```sh
docker run --rm -it ghcr.io/darioajr/kafko-rs:latest   --help   # GitHub Container Registry
docker run --rm -it docker.io/darioajr/kafko-rs:latest --help   # Docker Hub
docker run --rm -it quay.io/darioajr/kafko-rs:latest   --help   # Quay.io
```

### Pre-built binaries

Archives for every OS/arch are on the [releases page](https://github.com/darioajr/kafko-rs/releases), with `checksums.txt`:

| OS      | amd64 | arm64 |
|---------|:-----:|:-----:|
| Linux (static musl) | ✓ | ✓ |
| macOS   |   ✓   |   ✓   |
| Windows |   ✓   |   ✓   |

### From source

```sh
cargo install --git https://github.com/darioajr/kafko-rs --locked
```

---

## Quick start

```sh
# tail a topic from the latest offset
kafko-rs consume -b localhost:9092 -t orders

# from the beginning, JSON pretty-printed and colorized
kafko-rs consume -b localhost:9092 -t orders --from-beginning -f json --pretty

# pipe-friendly: 100 messages then quit, key + value separated by tab
kafko-rs consume -b localhost:9092 -t orders -K -n 100 | head

# produce from stdin (one record per line)
echo '{"id":1,"total":42.0}' | kafko-rs produce -b localhost:9092 -t orders

# produce with key extracted by separator and a header
echo "user-1:hello" | kafko-rs produce -b localhost:9092 -t greetings -K --key-separator=":" -H source=cli
```

New to Kafka or to kafko-rs? The **[tutorial](docs/tutorial.md)** starts a local broker and walks through every command: topics, produce, consume, formats, consumer groups and the TUI.

---

## Profiles

Drop a TOML file at `$XDG_CONFIG_HOME/kafko/config.toml` (default `~/.config/kafko/config.toml`, override with `$KAFKO_CONFIG_DIR` or `--config-dir`). The format is identical to the Go version, so existing files keep working:

```toml
default_profile = "local"

[profiles.local]
brokers = ["localhost:9092"]

[profiles.staging]
brokers = ["kafka.staging.internal:9093"]
tls = true
sasl_mechanism = "SCRAM-SHA-512"
sasl_username  = "kafko"
# password via env: KAFKO_SASL_PASSWORD
```

```sh
kafko-rs -c staging consume -t orders
KAFKO_SASL_PASSWORD=… kafko-rs -c staging topics list
```

CLI flags always win over profile values. See [examples/config.toml](examples/config.toml).

---

## Commands

```text
kafko-rs consume    # tail topics                      (alias: c)
kafko-rs produce    # publish from stdin               (alias: p)
kafko-rs topics     # list / describe / create / delete
kafko-rs groups     # list / describe consumer groups
kafko-rs metadata   # cluster + broker info            (alias: meta)
kafko-rs tui        # interactive browser
kafko-rs version
```

Run `kafko-rs <cmd> --help` for the full flag set.

## Output formats

| Format | Description |
|---|---|
| `raw` (default) | Value bytes, optional key + tab + value, headers in `[k=v,…]` |
| `json` | Newline-delimited JSON. Add `--pretty` for indent + ANSI colors (respects `NO_COLOR`) |
| `hex` | Hex-encoded value (and key with `-K`) |
| `base64` | Base64-encoded value (and key with `-K`) |
| `msgpack` | Decode MessagePack and render as JSON |
| `proto` | Decode Protobuf via descriptor set (`--proto-file`, `--proto-message`) |

```sh
protoc --include_imports --descriptor_set_out=order.desc order.proto
kafko-rs consume -t orders -f proto --proto-file=order.desc --proto-message=com.example.Order --pretty
```

## TUI mode

```sh
kafko-rs tui
```

* Lists topics with partition counts; `/` filters, `enter` tails the selected topic.
* In the tail view: `/` filters messages by substring (key or value), `c` clears the buffer, arrows / PgUp / PgDn / mouse wheel scroll, `End` resumes following, `esc` returns to the topic list.
* `q` / `ctrl+c` quits.

## Message headers and timestamps

`produce --timestamp-ms 0` sends the Unix epoch. Omitting the flag uses the current time. A broker configured for log append time may replace timestamps, and topic timestamp policies can reject old records.

```sh
echo hello | kafko-rs produce -t orders --timestamp-ms 0 -H a=1 -H b=x -H a=2
kafko-rs consume -t orders --from-beginning -n 1 -H -f json
```

The JSON envelope keeps unique text headers as strings. Repeated names become arrays of values in arrival order. For repeated names or non-UTF-8 bytes, `header_entries` also carries every header in wire order. Decode `value_base64` to recover the bytes. A null value stays null, an empty byte string becomes `""`, and binary values appear as null in the text view.

```json
{
  "headers": {"a": ["1", "2"], "b": "x"},
  "header_entries": [
    {"key": "a", "value_base64": "MQ=="},
    {"key": "b", "value_base64": "eA=="},
    {"key": "a", "value_base64": "Mg=="}
  ]
}
```

## Consumer group offsets

`-G` joins a classic group and resumes at existing commits. With no commit the default is latest, or earliest with `--from-beginning`. By default kafko-rs leaves stored offsets unchanged.

```sh
kafko-rs consume -t orders -G reports --from-beginning -n 10 --commit
kafko-rs groups describe reports
kafko-rs consume -t orders -G reports --auto-commit
```

* `--commit` saves the next offset per partition on a clean stop, including `-n`, Ctrl-C or SIGTERM.
* `--auto-commit` also saves offsets after each nonempty poll has been flushed to stdout. The flags are mutually exclusive and require `-G` without `-p`.
* A flush confirms local output only. A downstream program may still fail. Use the library to acknowledge application processing. A rebalance can invalidate pending offsets and cause redelivery. Commit failures are reported.
* `groups describe` lists the assigned and committed partitions, including commits for inactive groups. `CURRENT-OFFSET` is the next offset to read. `LAG` is the log end minus this offset. A dash means the value is unavailable.

Rust callers can set `ProduceRecord::timestamp_ms` to `Some(0)`. Call `consumer.store_offset(&record)?` after processing in partition order, before polling again. Call `consumer.commit().await?` explicitly or set `ConsumeOptions::auto_commit` to commit stored progress before the next poll and on `consumer.close().await?`. Polling alone never acknowledges a record. Check errors returned by close and poll. Existing struct literals may need the new fields or `..Default::default()`.

## Authentication

```sh
# TLS (CA only)
kafko-rs consume --tls --tls-ca=ca.pem -t orders

# mTLS
kafko-rs consume --tls --tls-ca=ca.pem --tls-cert=client.pem --tls-key=client.key -t orders

# SASL/PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
KAFKO_SASL_PASSWORD=secret kafko-rs consume --tls --sasl-mechanism=SCRAM-SHA-512 --sasl-username=app -t orders
```

Without `--tls-ca`, the system trust store is used (`SSL_CERT_FILE` is honoured; the Docker image ships `/etc/ssl/certs/ca-certificates.crt`).

### OAUTHBEARER

The default build supports `KAFKO_OAUTH_TOKEN` or a token file. Verified TLS is required. An explicit file takes precedence over the environment.

```sh
kafko-rs --tls --sasl-mechanism OAUTHBEARER --oauth-token-file /run/secrets/token metadata
```

With the `oidc` feature, set `KAFKO_OAUTH_CLIENT_SECRET` through your secret manager. Supply the client ID using `--sasl-username`. The HTTPS token endpoint must accept the client credentials grant with HTTP Basic authentication. Redirects are disabled. Use `--oauth-ca-file` for a private authorization server CA.

```sh
kafko-rs --tls --sasl-mechanism OAUTHBEARER --sasl-username reports \
  --oauth-token-url https://id.example.org/oauth/token --oauth-scope kafka topics list
```

The client reads a fresh token on each new broker connection. If Kafka announces a positive SASL session lifetime, a pooled connection is replaced before expiration when next used. Rotate a mounted token file externally. For long-running sessions, environment tokens stay fixed until the process restarts.

### OpenSSL and Kerberos builds

| Cargo feature | Capability |
|---|---|
| `openssl-tls` | System OpenSSL 3 for TLS, mTLS and SCRAM when selected |
| `kerberos` | SASL GSSAPI with the system Kerberos credential cache |
| `oidc` | HTTPS client credentials using the native TLS stack |
| `enterprise` | All three features |

The static release and scratch image keep rustls and omit the optional native libraries. Linux enterprise builds need OpenSSL 3 development headers, MIT Kerberos development headers, libclang and pkg-config. The UBI 9 image selects `--tls-openssl` by default.

```sh
cargo build --release --locked --features enterprise
podman build -f Dockerfile.ubi -t kafko-rs:ubi .
kafko-rs --tls-openssl --tls-ca ca.pem --sasl-mechanism GSSAPI metadata
kafko-rs --tls-fips --tls-ca ca.pem metadata
```

Obtain a ticket with `kinit` or provide a managed cache via `KRB5CCNAME`. GSSAPI uses the service `kafka` and each advertised broker hostname. Set `--kerberos-service` to override the service. Use TLS for confidentiality. Renew tickets outside the CLI.

`--tls-fips` requires certificate verification and an OpenSSL 3 default context with FIPS properties enabled and a working FIPS provider. It fails closed on an unconfigured system. The option does not enable FIPS on the host or certify the deployment. Verify the OS, provider version, cryptographic policy and other services separately. See [OpenSSL FIPS module guidance](https://docs.openssl.org/3.0/man7/fips_module/).

---

## Performance

Local single-node broker (Podman), Apple Silicon, 100 B records, 3 partitions, 5 runs:

| | kafko-rs main | kafko (Go) 0.4.0 | kcat 1.7.0 | Java console 4.3.1 |
|---|--:|--:|--:|--:|
| consume 1M | **394 ms** | 2055 ms | 518 ms | 3325 ms |
| produce 200k | 178 ms | 37.1 s | **167 ms** | 1449 ms |
| produce 200k, lz4 | **74 ms** | 37.4 s | 86 ms | 1429 ms |
| peak RSS | **18 MB** | 58 MB | 26 MB | n/a |
| metadata (startup) | **7 ms** | 16 ms | 84 ms | n/a |

Uncompressed produce is limited by the host-to-VM port forwarding here: kafko-rs and kcat both hit it and tie within the noise. Methodology, all numbers and how to run the comparison yourself (`make bench`) are in [bench/README.md](bench/README.md).

---

## Differences from the Go version

Command names, flags, profile format and output are kept compatible. Deliberate changes:

* `-p/--partition` on `produce` is honoured (franz-go's default partitioner ignored it). Keyed records use murmur2, so they land on the same partition as with the Java client.
* `consume -p N` without `-o` consumes that partition from the reset position (`--from-beginning` or latest); `-o` without `-p` is rejected instead of being silently ignored.
* `-n N` stops after exactly N records.
* `produce` batches records instead of sending and acknowledging them one at a time: up to `--batch-size` bytes per partition (default 1 MB), waiting at most `--linger-ms` for more (default 5 ms), with up to 5 requests in flight per broker. The order within a partition is preserved, retries included. Unkeyed records go to a sticky partition that changes with every batch, so bulk loads spread over all partitions. If a batch fails, the command stops and reports how many records were acknowledged.
* A pinned partition that does not exist, an unreachable cluster or bad credentials fail fast with a clear error; a missing topic produces one warning and the consumer waits for it.
* The binary is `kafko-rs`, so both versions can be installed at once; `version` prints the `rustc` version instead of the Go version.
* [Offset commits](#consumer-group-offsets) are opt-in. The JSON envelope preserves repeated headers.

---

## Development

```sh
make build      # release binary in ./target/release/kafko-rs
make test       # unit tests
make lint       # rustfmt + clippy -D warnings
make kafka-up   # single-node KRaft broker on localhost:19092 (docker or podman)
make it         # integration tests against it
ENGINE=podman bash tests/java-interop.sh kafko-dev-kafka  # Apache CLI checks
make bench      # compare with kafko (Go), kcat and the Java console clients
make docker     # FROM-scratch image, built from source
make snapshot   # goreleaser dry run: every target, archives, packages, formula
make musl       # static linux binaries (needs cargo-zigbuild)
```

Layout:

```text
src/kafka/   pure-Rust client: connections, SASL/TLS, metadata, admin, consumer, groups, producer
src/format/  raw | json | hex | base64 | msgpack | proto
src/cli/     clap command tree
src/tui/     ratatui UI
src/config.rs TOML profiles
```

## License

[MIT](LICENSE) © Dario Alves Junior

*Inspired by [`kcat`](https://github.com/edenhill/kcat) and the original Go [kafko](https://github.com/darioajr/kafko).*
