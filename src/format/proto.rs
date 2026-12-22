//! Decodes record values with a Protobuf FileDescriptorSet.
//!
//! Generate the descriptor with:
//!
//! ```sh
//! protoc --include_imports --descriptor_set_out=order.desc order.proto
//! ```

use std::io::Write;

use anyhow::{Context, Result, anyhow, bail};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, SerializeOptions};

use super::json::write_envelope;
use super::{Formatter, Options};
use crate::kafka::Record;

pub struct ProtoFormatter {
    opts: Options,
    desc: MessageDescriptor,
}

impl ProtoFormatter {
    pub fn new(opts: Options) -> Result<Self> {
        if opts.proto_file.is_empty() {
            bail!("--proto-file is required for -f proto");
        }
        if opts.proto_message.is_empty() {
            bail!("--proto-message is required for -f proto (e.g. com.example.Order)");
        }
        let desc = load_message(&opts.proto_file, &opts.proto_message)?;
        Ok(ProtoFormatter { opts, desc })
    }
}

fn load_message(path: &str, fqn: &str) -> Result<MessageDescriptor> {
    let raw = std::fs::read(path).context("read descriptor")?;
    let pool = DescriptorPool::decode(raw.as_slice()).context("parse descriptor")?;
    if let Some(m) = pool.get_message_by_name(fqn) {
        return Ok(m);
    }
    if pool.get_enum_by_name(fqn).is_some() || pool.get_service_by_name(fqn).is_some() {
        bail!("{fqn:?} is not a message");
    }
    Err(anyhow!("find message {fqn:?}: not found in {path}"))
}

impl Formatter for ProtoFormatter {
    fn write_record(&self, w: &mut dyn Write, r: &Record) -> Result<()> {
        let msg = DynamicMessage::decode(self.desc.clone(), r.value_bytes())
            .map_err(|e| anyhow!("proto decode (offset {}): {e}", r.offset))?;
        // protojson-style: proto field names, defaults omitted.
        let opts = SerializeOptions::new()
            .use_proto_field_name(true)
            .skip_default_fields(true);
        let mut buf = Vec::new();
        let mut ser = serde_json::Serializer::new(&mut buf);
        msg.serialize_with_options(&mut ser, &opts)?;
        let value = String::from_utf8(buf)?;
        write_envelope(w, r, &value, &self.opts)
    }
}
