//! Record types, fetch-response batch decoding and the Kafka partitioner hash.

use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};

/// A consumed record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// Milliseconds since the Unix epoch.
    pub timestamp: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Option<Bytes>)>,
}

impl Record {
    pub fn key_bytes(&self) -> &[u8] {
        self.key.as_deref().unwrap_or_default()
    }

    pub fn value_bytes(&self) -> &[u8] {
        self.value.as_deref().unwrap_or_default()
    }
}

// Record batch v2 header layout (KIP-98).
const BATCH_LENGTH_OFFSET: usize = 8;
const MAGIC_OFFSET: usize = 16;
const ATTRIBUTES_OFFSET: usize = 21;
const LAST_OFFSET_DELTA_OFFSET: usize = 23;
const MIN_BATCH_HEADER: usize = 27;
const CONTROL_FLAG: i16 = 0x20;

/// Decodes the record batches of one fetched partition.
///
/// * a truncated trailing batch (normal at the end of a fetch) is ignored;
/// * control batches (transaction markers) are skipped;
/// * records below `fetch_offset` (compressed batches start before it) are dropped.
///
/// Returns the records and the offset to fetch next. The next offset always
/// advances past every complete batch, even an empty (compacted) one.
pub fn decode_partition(
    topic: &str,
    partition: i32,
    data: Bytes,
    fetch_offset: i64,
) -> Result<(Vec<Record>, i64)> {
    let mut out = Vec::new();
    let next = decode_partition_with(topic, partition, data, fetch_offset, |r| out.push(r))?;
    Ok((out, next))
}

/// Like [`decode_partition`], but hands each record to `emit` instead of
/// collecting them, so the caller can append to a buffer it reuses.
pub fn decode_partition_with(
    topic: &str,
    partition: i32,
    mut data: Bytes,
    fetch_offset: i64,
    mut emit: impl FnMut(Record),
) -> Result<i64> {
    let mut next = fetch_offset;
    while data.len() >= BATCH_LENGTH_OFFSET + 4 {
        let base_offset = i64::from_be_bytes(data[0..8].try_into().unwrap());
        let batch_len = i32::from_be_bytes(
            data[BATCH_LENGTH_OFFSET..BATCH_LENGTH_OFFSET + 4]
                .try_into()
                .unwrap(),
        );
        let total = BATCH_LENGTH_OFFSET + 4 + usize::try_from(batch_len).unwrap_or(0);
        if total < MIN_BATCH_HEADER {
            bail!("corrupt record batch at offset {base_offset} (length {batch_len})");
        }
        if data.len() < total {
            break; // partial batch
        }
        let magic = data[MAGIC_OFFSET] as i8;
        if magic != 2 {
            bail!("unsupported message format v{magic} at offset {base_offset}");
        }
        let attributes = i16::from_be_bytes(
            data[ATTRIBUTES_OFFSET..ATTRIBUTES_OFFSET + 2]
                .try_into()
                .unwrap(),
        );
        let last_delta = i32::from_be_bytes(
            data[LAST_OFFSET_DELTA_OFFSET..LAST_OFFSET_DELTA_OFFSET + 4]
                .try_into()
                .unwrap(),
        );
        let mut batch = data.split_to(total);
        let batch_end = base_offset + i64::from(last_delta) + 1;

        if attributes & CONTROL_FLAG == 0 && batch_end > next {
            let set = RecordBatchDecoder::decode(&mut batch)
                .with_context(|| format!("decode batch at {topic}/{partition}@{base_offset}"))?;
            for r in set.records {
                if r.offset < next || r.control {
                    continue;
                }
                emit(Record {
                    topic: topic.to_string(),
                    partition,
                    offset: r.offset,
                    timestamp: r.timestamp,
                    key: r.key,
                    value: r.value,
                    headers: r
                        .headers
                        .into_iter()
                        .map(|(k, v)| (k.to_string(), v))
                        .collect(),
                });
            }
        }
        next = next.max(batch_end);
    }
    Ok(next)
}

/// Builds one record for [`encode_records`]. `offset` is its position in the
/// batch (0, 1, 2…); the broker assigns the real offsets.
pub fn new_record(
    key: Option<Bytes>,
    value: Option<Bytes>,
    headers: &[(String, Bytes)],
    timestamp_ms: i64,
    offset: i64,
) -> kafka_protocol::records::Record {
    let mut hdrs = IndexMap::with_capacity(headers.len());
    for (k, v) in headers {
        hdrs.insert(StrBytes::from_string(k.clone()), Some(v.clone()));
    }
    kafka_protocol::records::Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: TimestampType::Creation,
        offset,
        // No idempotence: the batch's base sequence must be -1. The encoder
        // starts a new batch whenever `offset - sequence` changes, so the
        // sequence has to move with the offset for records to share a batch.
        sequence: (offset as i32).wrapping_sub(1),
        timestamp: timestamp_ms,
        key,
        value,
        headers: hdrs,
    }
}

/// Encodes records into one v2 record batch.
pub fn encode_records(
    records: &[kafka_protocol::records::Record],
    compression: Compression,
) -> Result<Bytes> {
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        records.iter(),
        &RecordEncodeOptions {
            version: 2,
            compression,
        },
    )?;
    Ok(buf.freeze())
}

/// Encodes one record into a v2 record batch.
pub fn encode_batch(
    key: Option<Bytes>,
    value: Option<Bytes>,
    headers: &[(String, Bytes)],
    timestamp_ms: i64,
    compression: Compression,
) -> Result<Bytes> {
    encode_records(
        &[new_record(key, value, headers, timestamp_ms, 0)],
        compression,
    )
}

/// Kafka's murmur2 (the Java client's default key partitioner hash).
pub fn murmur2(data: &[u8]) -> i32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;

    let len = data.len();
    let mut h: u32 = SEED ^ (len as u32);
    let (chunks, tail) = data.as_chunks::<4>();
    for c in chunks {
        let mut k = u32::from_le_bytes(*c);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if tail.len() == 3 {
        h ^= u32::from(tail[2]) << 16;
    }
    if tail.len() >= 2 {
        h ^= u32::from(tail[1]) << 8;
    }
    if !tail.is_empty() {
        h ^= u32::from(tail[0]);
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h as i32
}

/// Partition for `key` among `num_partitions`, compatible with the Java client.
pub fn partition_for_key(key: &[u8], num_partitions: usize) -> i32 {
    ((murmur2(key) & 0x7fff_ffff) as usize % num_partitions.max(1)) as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_records_share_one_batch() {
        let records: Vec<_> = (0..500)
            .map(|i| {
                new_record(
                    Some(Bytes::from(format!("k{i}"))),
                    Some(Bytes::from(format!("value {i}"))),
                    &[],
                    1_700_000_000_000 + i,
                    i,
                )
            })
            .collect();
        let data = encode_records(&records, Compression::None).unwrap();
        // one batch: its length field covers the whole buffer
        let batch_len = i32::from_be_bytes(
            data[BATCH_LENGTH_OFFSET..BATCH_LENGTH_OFFSET + 4]
                .try_into()
                .unwrap(),
        );
        assert_eq!(BATCH_LENGTH_OFFSET + 4 + batch_len as usize, data.len());
        // base sequence -1 (not idempotent)
        assert_eq!(i32::from_be_bytes(data[53..57].try_into().unwrap()), -1);
        let last_delta = i32::from_be_bytes(
            data[LAST_OFFSET_DELTA_OFFSET..LAST_OFFSET_DELTA_OFFSET + 4]
                .try_into()
                .unwrap(),
        );
        assert_eq!(last_delta, 499);

        let (decoded, next) = decode_partition("t", 0, data, 0).unwrap();
        assert_eq!(next, 500);
        assert_eq!(decoded.len(), 500);
        assert_eq!(decoded[499].offset, 499);
        assert_eq!(decoded[499].value_bytes(), b"value 499");
        assert_eq!(decoded[7].key_bytes(), b"k7");
    }

    /// Vectors from Apache Kafka's UtilsTest#testMurmur2.
    #[test]
    fn murmur2_matches_java() {
        let cases: &[(&[u8], i32)] = &[
            (b"21", -973_932_308),
            (b"foobar", -790_332_482),
            (b"a-little-bit-long-string", -985_981_536),
            (b"a-little-bit-longer-string", -1_486_304_829),
            (
                b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58_897_971,
            ),
            (b"abc", 479_470_107),
        ];
        for (input, want) in cases {
            assert_eq!(murmur2(input), *want, "{}", String::from_utf8_lossy(input));
        }
    }

    #[test]
    fn roundtrip_batch() {
        for compression in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let b = encode_batch(
                Some(Bytes::from_static(b"k")),
                Some(Bytes::from_static(b"v")),
                &[("h".into(), Bytes::from_static(b"1"))],
                1234,
                compression,
            )
            .unwrap();
            let (recs, next) = decode_partition("t", 0, b, 0).unwrap();
            assert_eq!(next, 1, "{compression:?}");
            assert_eq!(recs.len(), 1);
            assert_eq!(recs[0].key_bytes(), b"k");
            assert_eq!(recs[0].value_bytes(), b"v");
            assert_eq!(recs[0].timestamp, 1234);
            assert_eq!(
                recs[0].headers,
                vec![("h".into(), Some(Bytes::from_static(b"1")))]
            );
        }
    }

    #[test]
    fn partial_trailing_batch_is_ignored() {
        let one = encode_batch(
            None,
            Some(Bytes::from_static(b"a")),
            &[],
            0,
            Compression::None,
        )
        .unwrap();
        let mut data = BytesMut::from(&one[..]);
        data.extend_from_slice(&one[..one.len() / 2]);
        let (recs, next) = decode_partition("t", 0, data.freeze(), 0).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(next, 1);
    }

    #[test]
    fn records_below_fetch_offset_are_skipped() {
        let one = encode_batch(
            None,
            Some(Bytes::from_static(b"a")),
            &[],
            0,
            Compression::None,
        )
        .unwrap();
        let (recs, next) = decode_partition("t", 0, one, 1).unwrap();
        assert!(recs.is_empty());
        assert_eq!(next, 1);
    }
}
