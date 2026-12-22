//! raw, hex and base64 output.

use std::io::Write;

use anyhow::Result;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;

use super::{Formatter, Options};
use crate::kafka::Record;

fn write_metadata(w: &mut dyn Write, opts: &Options, r: &Record) -> Result<()> {
    if opts.metadata {
        write!(w, "{}/{}@{} ", r.topic, r.partition, r.offset)?;
    }
    Ok(())
}

/// Value bytes as-is; optional key + separator, headers as `\t[k=v,…]`.
pub struct RawFormatter {
    pub opts: Options,
}

impl Formatter for RawFormatter {
    fn write_record(&self, w: &mut dyn Write, r: &Record) -> Result<()> {
        write_metadata(w, &self.opts, r)?;
        if self.opts.include_key {
            w.write_all(r.key_bytes())?;
            w.write_all(self.opts.key_separator.as_bytes())?;
        }
        w.write_all(r.value_bytes())?;
        if self.opts.headers && !r.headers.is_empty() {
            w.write_all(b"\t[")?;
            for (i, (k, v)) in r.headers.iter().enumerate() {
                if i > 0 {
                    w.write_all(b",")?;
                }
                w.write_all(k.as_bytes())?;
                w.write_all(b"=")?;
                w.write_all(v.as_deref().unwrap_or_default())?;
            }
            w.write_all(b"]")?;
        }
        w.write_all(b"\n")?;
        Ok(())
    }
}

/// Hex- or base64-encoded value (and key with `-K`).
pub struct EncodedFormatter {
    opts: Options,
    encode: fn(&[u8]) -> String,
}

impl EncodedFormatter {
    pub fn hex(opts: Options) -> Self {
        EncodedFormatter {
            opts,
            encode: |b| hex::encode(b),
        }
    }

    pub fn base64(opts: Options) -> Self {
        EncodedFormatter {
            opts,
            encode: |b| B64.encode(b),
        }
    }
}

impl Formatter for EncodedFormatter {
    fn write_record(&self, w: &mut dyn Write, r: &Record) -> Result<()> {
        write_metadata(w, &self.opts, r)?;
        if self.opts.include_key {
            w.write_all((self.encode)(r.key_bytes()).as_bytes())?;
            w.write_all(self.opts.key_separator.as_bytes())?;
        }
        w.write_all((self.encode)(r.value_bytes()).as_bytes())?;
        w.write_all(b"\n")?;
        Ok(())
    }
}
