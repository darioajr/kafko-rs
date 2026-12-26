//! Renders Kafka records into the output shapes kafko supports.

mod json;
mod msgpack;
mod plain;
mod proto;

use std::io::Write;

use anyhow::{Result, bail};

use crate::kafka::Record;

pub use json::{colorize, compact, indent};

/// Selects an output format and tunes how each record is rendered.
/// An empty `key_separator` defaults to "\t".
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// raw | json | hex | base64 | msgpack | proto
    pub format: String,
    /// indent JSON output (json/msgpack/proto)
    pub pretty: bool,
    /// colourise pretty JSON (callers enable it only for terminals)
    pub color: bool,
    pub include_key: bool,
    pub key_separator: String,
    pub headers: bool,
    /// prefix with topic/partition@offset (raw/hex/base64)
    pub metadata: bool,
    /// path to a FileDescriptorSet (.desc / .pb)
    pub proto_file: String,
    /// fully-qualified message name
    pub proto_message: String,
}

/// Writes a single record in the chosen output shape.
pub trait Formatter: Send {
    fn write_record(&self, w: &mut dyn Write, r: &Record) -> Result<()>;
}

/// Returns the formatter for `opts.format`. Errors on unknown formats and on
/// `proto` when the descriptor or message name is missing or invalid.
pub fn new(mut opts: Options) -> Result<Box<dyn Formatter>> {
    if opts.key_separator.is_empty() {
        opts.key_separator = "\t".into();
    }
    Ok(match opts.format.as_str() {
        "" | "raw" => Box::new(plain::RawFormatter { opts }),
        "json" => Box::new(json::JsonFormatter { opts }),
        "hex" => Box::new(plain::EncodedFormatter::hex(opts)),
        "base64" => Box::new(plain::EncodedFormatter::base64(opts)),
        "msgpack" => Box::new(msgpack::MsgpackFormatter { opts }),
        "proto" => Box::new(proto::ProtoFormatter::new(opts)?),
        other => bail!("unsupported format {other:?} (use raw|json|hex|base64|msgpack|proto)"),
    })
}

/// Should pretty output be coloured? Only on a terminal and without NO_COLOR.
pub fn should_colorize(is_terminal: bool) -> bool {
    is_terminal && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn rec() -> Record {
        Record {
            topic: "orders".into(),
            partition: 2,
            offset: 42,
            timestamp: 1_700_000_000_000,
            key: Some(Bytes::from_static(b"k1")),
            value: Some(Bytes::from_static(br#"{"id":1}"#)),
            headers: vec![
                ("trace".into(), Some(Bytes::from_static(b"abc"))),
                ("a".into(), Some(Bytes::from_static(b"z"))),
            ],
        }
    }

    fn render(opts: Options, r: &Record) -> String {
        let f = new(opts).unwrap();
        let mut out = Vec::new();
        f.write_record(&mut out, r).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn json_preserves_header_multiplicity_and_bytes() {
        let mut r = rec();
        r.headers
            .push(("trace".into(), Some(Bytes::from_static(b"def"))));
        r.headers.push(("null".into(), None));
        r.headers
            .push(("binary".into(), Some(Bytes::from_static(b"\xff"))));
        let text = render(
            Options {
                format: "json".into(),
                headers: true,
                ..Default::default()
            },
            &r,
        );
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["headers"]["trace"], serde_json::json!(["abc", "def"]));
        assert_eq!(v["headers"]["a"], "z");
        assert_eq!(v["header_entries"][1]["key"], "a");
        assert!(v["header_entries"][3]["value_base64"].is_null());
        assert_eq!(v["header_entries"][4]["value_base64"], "/w==");
    }

    #[test]
    fn raw() {
        assert_eq!(render(Options::default(), &rec()), "{\"id\":1}\n");
        let o = Options {
            include_key: true,
            headers: true,
            metadata: true,
            ..Default::default()
        };
        assert_eq!(
            render(o, &rec()),
            "orders/2@42 k1\t{\"id\":1}\t[trace=abc,a=z]\n"
        );
        let o = Options {
            include_key: true,
            key_separator: ":".into(),
            ..Default::default()
        };
        assert_eq!(render(o, &rec()), "k1:{\"id\":1}\n");
    }

    #[test]
    fn json_compact() {
        let o = Options {
            format: "json".into(),
            headers: true,
            ..Default::default()
        };
        assert_eq!(
            render(o, &rec()),
            r#"{"topic":"orders","partition":2,"offset":42,"timestamp_ms":1700000000000,"key":"k1","value":{"id":1},"headers":{"a":"z","trace":"abc"}}"#
                .to_string()
                + "\n"
        );
    }

    #[test]
    fn json_non_json_value_and_no_key() {
        let mut r = rec();
        r.key = None;
        r.value = Some(Bytes::from_static(b"plain text"));
        let o = Options {
            format: "json".into(),
            ..Default::default()
        };
        assert_eq!(
            render(o, &r),
            "{\"topic\":\"orders\",\"partition\":2,\"offset\":42,\"timestamp_ms\":1700000000000,\"value\":\"plain text\"}\n"
        );
    }

    #[test]
    fn json_pretty_without_color() {
        let o = Options {
            format: "json".into(),
            pretty: true,
            ..Default::default()
        };
        let out = render(o, &rec());
        assert!(out.starts_with("{\n  \"topic\": \"orders\",\n"), "{out}");
        assert!(
            out.contains("  \"value\": {\n    \"id\": 1\n  }\n}\n"),
            "{out}"
        );
        assert!(!out.contains('\x1b'));
    }

    #[test]
    fn hex_and_base64() {
        let o = Options {
            format: "hex".into(),
            include_key: true,
            ..Default::default()
        };
        assert_eq!(render(o, &rec()), "6b31\t7b226964223a317d\n");
        let o = Options {
            format: "base64".into(),
            metadata: true,
            ..Default::default()
        };
        assert_eq!(render(o, &rec()), "orders/2@42 eyJpZCI6MX0=\n");
    }

    #[test]
    fn msgpack() {
        // {"a": 1, "b": [true, nil], "c": bin(0x01)} in MessagePack
        let mut buf = Vec::new();
        rmpv::encode::write_value(
            &mut buf,
            &rmpv::Value::Map(vec![
                (
                    "b".into(),
                    rmpv::Value::Array(vec![true.into(), rmpv::Value::Nil]),
                ),
                ("a".into(), 1.into()),
                ("c".into(), rmpv::Value::Binary(vec![1])),
            ]),
        )
        .unwrap();
        let mut r = rec();
        r.value = Some(buf.into());
        let o = Options {
            format: "msgpack".into(),
            ..Default::default()
        };
        let out = render(o, &r);
        assert!(
            out.contains(r#""value":{"a":1,"b":[true,null],"c":"AQ=="}"#),
            "{out}"
        );
    }

    #[test]
    fn msgpack_invalid_is_error() {
        let mut r = rec();
        r.value = Some(Bytes::from_static(b"\x92\x01")); // array(2) with one element
        let f = new(Options {
            format: "msgpack".into(),
            ..Default::default()
        })
        .unwrap();
        let err = f.write_record(&mut Vec::new(), &r).unwrap_err();
        assert!(
            err.to_string().starts_with("msgpack decode (offset 42)"),
            "{err}"
        );
    }

    #[test]
    fn unknown_format() {
        let err = new(Options {
            format: "xml".into(),
            ..Default::default()
        })
        .err()
        .unwrap();
        assert_eq!(
            err.to_string(),
            r#"unsupported format "xml" (use raw|json|hex|base64|msgpack|proto)"#
        );
    }

    #[test]
    fn proto_requires_flags() {
        let err = new(Options {
            format: "proto".into(),
            ..Default::default()
        })
        .err()
        .unwrap();
        assert_eq!(err.to_string(), "--proto-file is required for -f proto");
        let err = new(Options {
            format: "proto".into(),
            proto_file: "x.desc".into(),
            ..Default::default()
        })
        .err()
        .unwrap();
        assert!(err.to_string().starts_with("--proto-message is required"));
    }

    #[test]
    fn proto_decodes_with_descriptor() {
        use prost::Message;
        use prost_reflect::prost_types::{
            DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
            field_descriptor_proto::{Label, Type},
        };
        let field = |name: &str, number: i32, ty: Type| FieldDescriptorProto {
            name: Some(name.into()),
            number: Some(number),
            label: Some(Label::Optional as i32),
            r#type: Some(ty as i32),
            json_name: None,
            ..Default::default()
        };
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("order.proto".into()),
                package: Some("com.example".into()),
                syntax: Some("proto3".into()),
                message_type: vec![DescriptorProto {
                    name: Some("Order".into()),
                    field: vec![
                        field("order_id", 1, Type::String),
                        field("total_cents", 2, Type::Int64),
                        field("qty", 3, Type::Int32),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let dir = std::env::temp_dir().join(format!("kafko-proto-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("order.desc");
        std::fs::write(&path, fds.encode_to_vec()).unwrap();

        // order_id = "A1", total_cents = 4200, qty = 0 (default, omitted)
        let mut value = vec![0x0a, 0x02, b'A', b'1', 0x10];
        prost::encoding::encode_varint(4200, &mut value);
        let mut r = rec();
        r.value = Some(value.into());

        let o = Options {
            format: "proto".into(),
            proto_file: path.to_string_lossy().into(),
            proto_message: "com.example.Order".into(),
            ..Default::default()
        };
        let out = render(o.clone(), &r);
        assert!(
            out.contains(r#""value":{"order_id":"A1","total_cents":"4200"}"#),
            "{out}"
        );

        let bad = Options {
            proto_message: "com.example.Nope".into(),
            ..o
        };
        let err = new(bad).err().unwrap();
        assert!(err.to_string().contains("com.example.Nope"), "{err}");
    }
}
