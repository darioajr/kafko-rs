//! Decodes MessagePack record values and renders them as JSON.

use std::io::Write;

use anyhow::{Result, anyhow};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use rmpv::Value as Mp;
use serde_json::{Map, Number, Value as Js};

use super::json::write_envelope;
use super::{Formatter, Options};
use crate::kafka::Record;

pub struct MsgpackFormatter {
    pub opts: Options,
}

impl Formatter for MsgpackFormatter {
    fn write_record(&self, w: &mut dyn Write, r: &Record) -> Result<()> {
        let mut input = r.value_bytes();
        let decoded = rmpv::decode::read_value(&mut input)
            .map_err(|e| anyhow!("msgpack decode (offset {}): {e}", r.offset))?;
        let value = serde_json::to_string(&to_json(decoded))?;
        write_envelope(w, r, &value, &self.opts)
    }
}

/// MessagePack → JSON. Maps get sorted string keys, binary becomes base64
/// (both as Go's encoding/json renders them); NaN/Inf become null.
fn to_json(v: Mp) -> Js {
    match v {
        Mp::Nil => Js::Null,
        Mp::Boolean(b) => Js::Bool(b),
        Mp::Integer(i) => match (i.as_i64(), i.as_u64()) {
            (Some(n), _) => Js::Number(n.into()),
            (None, Some(n)) => Js::Number(n.into()),
            _ => Js::Null,
        },
        Mp::F32(f) => Number::from_f64(f64::from(f)).map_or(Js::Null, Js::Number),
        Mp::F64(f) => Number::from_f64(f).map_or(Js::Null, Js::Number),
        Mp::String(s) => Js::String(s.into_str().unwrap_or_default()),
        Mp::Binary(b) => Js::String(B64.encode(b)),
        Mp::Array(a) => Js::Array(a.into_iter().map(to_json).collect()),
        Mp::Map(m) => {
            let mut out = Map::new();
            for (k, v) in m {
                let key = match k {
                    Mp::String(s) => s.into_str().unwrap_or_default(),
                    other => other.to_string(),
                };
                out.insert(key, to_json(v));
            }
            Js::Object(out)
        }
        Mp::Ext(_, data) => Js::String(B64.encode(data)),
    }
}
