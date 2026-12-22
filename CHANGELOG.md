# Changelog

## 0.1.0 — 2026-12-22

First release: Rust reimplementation of [kafko](https://github.com/darioajr/kafko).

- Pure-Rust Kafka client on `kafka-protocol` (no librdkafka): metadata, fetch, produce,
  list offsets, topic admin, classic consumer groups (range assignor).
- TLS / mTLS via rustls; SASL PLAIN, SCRAM-SHA-256, SCRAM-SHA-512.
- Commands: `consume`, `produce`, `topics`, `groups`, `metadata`, `tui`, `version`.
- Output formats: raw, json (pretty + colour), hex, base64, msgpack, proto.
- TOML profiles compatible with the Go version.
- Static `FROM scratch` image (~4 MB).
