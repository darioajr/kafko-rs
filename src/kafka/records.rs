//! Record types, fetch-response batch decoding and the Kafka partitioner hash.

use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::compression::{self as cmpr, Compressor, Decompressor};
use kafka_protocol::records::{Compression, RecordBatchDecoder, TimestampType};
use prost::encoding::{decode_varint, encode_varint};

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
const HEADER_SIZE: usize = 61;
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
        if total < HEADER_SIZE {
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
        ensure!(last_delta >= 0, "negative last offset delta");
        let batch = data.split_to(total);
        let batch_end = base_offset
            .checked_add(i64::from(last_delta) + 1)
            .context("batch offset overflow")?;
        if attributes & CONTROL_FLAG == 0 && batch_end > next {
            decode_batch(batch, topic, partition, next, &mut emit)
                .with_context(|| format!("decode batch at {topic}/{partition}@{base_offset}"))?;
        }
        next = next.max(batch_end);
    }
    Ok(next)
}

/// Kafka v2 records use an ordered list of headers. kafka-protocol's
/// Record maps names to a single value, so use its batch validation and
/// compression, but read and write the record bodies as lists.
fn read_long(buf: &mut Bytes) -> Result<i64> {
    let v = decode_varint(buf)?;
    Ok((v >> 1) as i64 ^ -((v & 1) as i64))
}

fn read_int(buf: &mut Bytes) -> Result<i32> {
    i32::try_from(read_long(buf)?).context("invalid record varint")
}

fn read_bytes(buf: &mut Bytes) -> Result<Option<Bytes>> {
    match read_int(buf)? {
        -1 => Ok(None),
        n if n >= 0 && n as usize <= buf.len() => Ok(Some(buf.split_to(n as usize))),
        _ => bail!("invalid record field length"),
    }
}

fn decode_batch(
    mut batch: Bytes,
    topic: &str,
    partition: i32,
    next: i64,
    emit: &mut impl FnMut(Record),
) -> Result<()> {
    let info = RecordBatchDecoder::decode_batch_info(&mut batch.clone())?
        .pop()
        .context("missing batch header")?;
    let append_time = i64::from_be_bytes(batch[35..43].try_into().unwrap());
    batch.advance(HEADER_SIZE);
    let decode = |data: &mut Bytes| -> Result<()> {
        for _ in 0..info.record_count {
            let mut body = read_bytes(data)?.context("null record")?;
            body.try_get_u8()?; // reserved attributes
            let ts_delta = read_long(&mut body)?;
            let timestamp = match info.timestamp_type {
                TimestampType::Creation => info
                    .min_timestamp
                    .checked_add(ts_delta)
                    .context("timestamp overflow")?,
                TimestampType::LogAppend => append_time,
            };
            let offset = info
                .min_offset
                .checked_add(i64::from(read_int(&mut body)?))
                .context("offset overflow")?;
            let key = read_bytes(&mut body)?;
            let value = read_bytes(&mut body)?;
            let count = usize::try_from(read_int(&mut body)?)?;
            ensure!(count <= body.len() / 2, "invalid header count");
            let mut headers = Vec::with_capacity(count.min(64));
            for _ in 0..count {
                let name = read_bytes(&mut body)?.context("null header name")?;
                headers.push((
                    std::str::from_utf8(&name)?.to_owned(),
                    read_bytes(&mut body)?,
                ));
            }
            ensure!(body.is_empty(), "invalid record length");
            if offset >= next {
                emit(Record {
                    topic: topic.to_owned(),
                    partition,
                    offset,
                    timestamp,
                    key,
                    value,
                    headers,
                });
            }
        }
        ensure!(data.is_empty(), "trailing bytes in record batch");
        Ok(())
    };
    match info.compression {
        Compression::None => cmpr::None::decompress(&mut batch, decode),
        Compression::Gzip => cmpr::Gzip::decompress(&mut batch, decode),
        Compression::Snappy => cmpr::Snappy::decompress(&mut batch, decode),
        Compression::Lz4 => cmpr::Lz4::decompress(&mut batch, decode),
        Compression::Zstd => cmpr::Zstd::decompress(&mut batch, decode),
    }
}

/// Builds one record for encode_records. Offsets are relative to the batch.
pub fn new_record(
    key: Option<Bytes>,
    value: Option<Bytes>,
    headers: &[(String, Bytes)],
    timestamp_ms: i64,
    offset: i64,
) -> Record {
    Record {
        offset,
        timestamp: timestamp_ms,
        key,
        value,
        headers: headers
            .iter()
            .map(|(k, v)| (k.clone(), Some(v.clone())))
            .collect(),
        ..Default::default()
    }
}

fn put_long(buf: &mut BytesMut, n: i64) {
    encode_varint(((n << 1) ^ (n >> 63)) as u64, buf);
}

fn put_len(buf: &mut BytesMut, n: usize) -> Result<()> {
    put_long(buf, i32::try_from(n)?.into());
    Ok(())
}

fn put_bytes(buf: &mut BytesMut, bytes: Option<&[u8]>) -> Result<()> {
    if let Some(b) = bytes {
        put_len(buf, b.len())?;
        buf.extend_from_slice(b);
    } else {
        put_long(buf, -1);
    }
    Ok(())
}

/// One non-idempotent magic-v2 batch. Kafka assigns the base offset.
pub fn encode_records(records: &[Record], compression: Compression) -> Result<Bytes> {
    let Some(first) = records.first() else {
        return Ok(Bytes::new());
    };
    let mut buf = BytesMut::with_capacity(HEADER_SIZE);
    buf.put_i64(first.offset);
    buf.put_i32(0); // length
    buf.put_i32(-1); // leader epoch
    buf.put_i8(2);
    buf.put_u32(0); // CRC
    buf.put_i16(compression as i16);
    buf.put_i32(i32::try_from(records.len() - 1)?);
    buf.put_i64(first.timestamp);
    buf.put_i64(records.iter().map(|r| r.timestamp).max().unwrap());
    buf.put_i64(-1); // producer ID
    buf.put_i16(-1); // producer epoch
    buf.put_i32(-1); // sequence
    buf.put_i32(i32::try_from(records.len())?);
    let encode = |out: &mut BytesMut| -> Result<()> {
        let mut body = BytesMut::new();
        for (i, r) in records.iter().enumerate() {
            ensure!(
                first.offset.checked_add(i as i64) == Some(r.offset),
                "non-contiguous batch offsets"
            );
            body.clear();
            body.put_u8(0);
            put_long(
                &mut body,
                r.timestamp
                    .checked_sub(first.timestamp)
                    .context("timestamp delta overflow")?,
            );
            put_len(&mut body, i)?;
            put_bytes(&mut body, r.key.as_deref())?;
            put_bytes(&mut body, r.value.as_deref())?;
            put_len(&mut body, r.headers.len())?;
            for (k, v) in &r.headers {
                put_bytes(&mut body, Some(k.as_bytes()))?;
                put_bytes(&mut body, v.as_deref())?;
            }
            put_len(out, body.len())?;
            out.extend_from_slice(&body);
        }
        Ok(())
    };
    match compression {
        Compression::None => cmpr::None::compress(&mut buf, encode),
        Compression::Gzip => cmpr::Gzip::compress(&mut buf, encode),
        Compression::Snappy => cmpr::Snappy::compress(&mut buf, encode),
        Compression::Lz4 => cmpr::Lz4::compress(&mut buf, encode),
        Compression::Zstd => cmpr::Zstd::compress(&mut buf, encode),
    }?;
    let len = i32::try_from(buf.len() - 12)?;
    let crc = crc_fast::crc32_iscsi(&buf[ATTRIBUTES_OFFSET..]);
    buf[8..12].copy_from_slice(&len.to_be_bytes());
    buf[17..21].copy_from_slice(&crc.to_be_bytes());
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
    fn duplicate_null_and_binary_headers_and_non_monotone_times() {
        let headers = vec![
            ("a".into(), Some(Bytes::from_static(b"1"))),
            ("b".into(), None),
            ("a".into(), Some(Bytes::from_static(b"\xff"))),
            ("a".into(), Some(Bytes::new())),
        ];
        let records: Vec<_> = [200, 0, 300]
            .into_iter()
            .enumerate()
            .map(|(i, t)| Record {
                offset: i as i64,
                timestamp: t,
                headers: headers.clone(),
                ..Default::default()
            })
            .collect();
        for codec in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let data = encode_records(&records, codec).unwrap();
            let (read, next) = decode_partition("", 0, data, 0).unwrap();
            assert_eq!(next, 3);
            assert_eq!(read, records);
        }
    }

    #[test]
    fn rejects_corrupt_batches_and_truncated_fields() {
        let mut data = encode_batch(None, None, &[], 0, Compression::None)
            .unwrap()
            .to_vec();
        *data.last_mut().unwrap() ^= 1;
        assert!(decode_partition("t", 0, data.into(), 0).is_err());
        for bad in [vec![0x80], vec![0x03], vec![0x04, 0]] {
            assert!(read_bytes(&mut Bytes::from(bad)).is_err());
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
