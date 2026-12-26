//! JSON envelope output, plus the Go-compatible helpers shared by the
//! msgpack and proto formatters: raw-JSON compaction, indentation and
//! terminal colouring.

use std::collections::BTreeMap;
use std::io::Write;

use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD as B64};

use super::{Formatter, Options};
use crate::kafka::Record;

pub struct JsonFormatter {
    pub opts: Options,
}

impl Formatter for JsonFormatter {
    fn write_record(&self, w: &mut dyn Write, r: &Record) -> Result<()> {
        let value = value_as_json(r.value_bytes());
        write_envelope(w, r, &value, &self.opts)
    }
}

/// The record value as JSON text: compacted verbatim if it is valid JSON,
/// otherwise a JSON string of its (lossy UTF-8) bytes.
pub fn value_as_json(v: &[u8]) -> String {
    if is_valid_json(v) {
        // Valid JSON from serde_json is valid UTF-8.
        compact(std::str::from_utf8(v).unwrap_or_default())
    } else {
        json_string(&String::from_utf8_lossy(v))
    }
}

pub fn is_valid_json(v: &[u8]) -> bool {
    !v.is_empty() && serde_json::from_slice::<serde::de::IgnoredAny>(v).is_ok()
}

pub fn json_string(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

/// Writes `{"topic":…,"partition":…,"offset":…,"timestamp_ms":…,"key":…,"value":…,"headers":{…}}`
/// followed by a newline. `value_json` must be compact, valid JSON.
pub fn write_envelope(
    w: &mut dyn Write,
    r: &Record,
    value_json: &str,
    opts: &Options,
) -> Result<()> {
    let mut s = String::with_capacity(96 + value_json.len());
    s.push_str("{\"topic\":");
    s.push_str(&json_string(&r.topic));
    s.push_str(&format!(
        ",\"partition\":{},\"offset\":{},\"timestamp_ms\":{}",
        r.partition, r.offset, r.timestamp
    ));
    let key = r.key_bytes();
    if !key.is_empty() {
        s.push_str(",\"key\":");
        s.push_str(&json_string(&String::from_utf8_lossy(key)));
    }
    s.push_str(",\"value\":");
    s.push_str(value_json);
    if opts.headers && !r.headers.is_empty() {
        // Keep the original scalar shape for unique UTF-8 headers. When
        // grouping would lose order or bytes, also emit an exact ordered list.
        let mut grouped: BTreeMap<&str, Vec<Option<&str>>> = BTreeMap::new();
        let mut exact = false;
        for (k, v) in &r.headers {
            let values = grouped.entry(k).or_default();
            let value = v.as_deref().and_then(|v| std::str::from_utf8(v).ok());
            exact |= !values.is_empty() || (v.is_some() && value.is_none());
            values.push(value);
        }
        s.push_str(",\"headers\":{");
        for (i, (k, vs)) in grouped.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&json_string(k));
            s.push(':');
            if vs.len() == 1 {
                s.push_str(&serde_json::to_string(&vs[0])?);
            } else {
                s.push_str(&serde_json::to_string(vs)?);
            }
        }
        s.push('}');
        if exact {
            s.push_str(",\"header_entries\":[");
            for (i, (key, value)) in r.headers.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let encoded = value.as_deref().map(|v| B64.encode(v));
                s.push_str(&serde_json::json!({"key":key,"value_base64":encoded}).to_string());
            }
            s.push(']');
        }
    }
    s.push('}');

    if opts.pretty {
        s = indent(&s);
        if opts.color {
            s = colorize(&s);
        }
    }
    s.push('\n');
    w.write_all(s.as_bytes())?;
    Ok(())
}

fn is_ws(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

/// Removes insignificant whitespace (like Go's `json.Compact`).
pub fn compact(src: &str) -> String {
    let mut out = Vec::with_capacity(src.len());
    let mut in_str = false;
    let mut esc = false;
    for &c in src.as_bytes() {
        if in_str {
            out.push(c);
            if esc {
                esc = false;
            } else if c == b'\\' {
                esc = true;
            } else if c == b'"' {
                in_str = false;
            }
        } else if c == b'"' {
            in_str = true;
            out.push(c);
        } else if !is_ws(c) {
            out.push(c);
        }
    }
    String::from_utf8(out).unwrap_or_default()
}

/// Indents compact JSON with two spaces (like Go's `json.Indent`):
/// empty objects/arrays stay `{}` / `[]`, `:` is followed by one space.
pub fn indent(src: &str) -> String {
    let b = src.as_bytes();
    let mut out = Vec::with_capacity(b.len() * 2);
    let mut depth = 0usize;
    let mut in_str = false;
    let mut esc = false;
    let newline = |out: &mut Vec<u8>, depth: usize| {
        out.push(b'\n');
        for _ in 0..depth {
            out.extend_from_slice(b"  ");
        }
    };
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        i += 1;
        if in_str {
            out.push(c);
            if esc {
                esc = false;
            } else if c == b'\\' {
                esc = true;
            } else if c == b'"' {
                in_str = false;
            }
            continue;
        }
        match c {
            b'"' => {
                in_str = true;
                out.push(c);
            }
            b'{' | b'[' => {
                let close = if c == b'{' { b'}' } else { b']' };
                let mut j = i;
                while j < b.len() && is_ws(b[j]) {
                    j += 1;
                }
                if j < b.len() && b[j] == close {
                    out.push(c);
                    out.push(close);
                    i = j + 1;
                } else {
                    out.push(c);
                    depth += 1;
                    newline(&mut out, depth);
                }
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                newline(&mut out, depth);
                out.push(c);
            }
            b',' => {
                out.push(c);
                newline(&mut out, depth);
            }
            b':' => {
                out.extend_from_slice(b": ");
            }
            c if is_ws(c) => {}
            c => out.push(c),
        }
    }
    String::from_utf8(out).unwrap_or_default()
}

// Monokai, 24-bit (what the Go version renders through chroma).
const KEY: &str = "\x1b[38;2;249;38;114m";
const STRING: &str = "\x1b[38;2;230;219;116m";
const NUMBER: &str = "\x1b[38;2;174;129;255m";
const LITERAL: &str = "\x1b[38;2;102;217;239m";
const PUNCT: &str = "\x1b[38;2;248;248;242m";
const RESET: &str = "\x1b[0m";

/// ANSI-colours already-indented JSON.
pub fn colorize(src: &str) -> String {
    let b = src.as_bytes();
    let mut out = String::with_capacity(src.len() * 2);
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b'"' => {
                let start = i;
                i += 1;
                let mut esc = false;
                while i < b.len() {
                    let d = b[i];
                    i += 1;
                    if esc {
                        esc = false;
                    } else if d == b'\\' {
                        esc = true;
                    } else if d == b'"' {
                        break;
                    }
                }
                let mut j = i;
                while j < b.len() && is_ws(b[j]) {
                    j += 1;
                }
                let color = if j < b.len() && b[j] == b':' {
                    KEY
                } else {
                    STRING
                };
                out.push_str(color);
                out.push_str(&src[start..i]);
                out.push_str(RESET);
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < b.len() && matches!(b[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                out.push_str(NUMBER);
                out.push_str(&src[start..i]);
                out.push_str(RESET);
            }
            b't' | b'f' | b'n' => {
                let start = i;
                while i < b.len() && b[i].is_ascii_alphabetic() {
                    i += 1;
                }
                out.push_str(LITERAL);
                out.push_str(&src[start..i]);
                out.push_str(RESET);
            }
            b'{' | b'}' | b'[' | b']' | b',' | b':' => {
                out.push_str(PUNCT);
                out.push(c as char);
                out.push_str(RESET);
                i += 1;
            }
            _ => {
                // whitespace (ASCII) — copy the char boundary safely
                let ch = src[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_keeps_strings() {
        assert_eq!(compact("{ \"a b\" : [ 1, 2 ] }"), r#"{"a b":[1,2]}"#);
        assert_eq!(compact(r#"{"q":"x \" y"}"#), r#"{"q":"x \" y"}"#);
    }

    #[test]
    fn indent_like_go() {
        assert_eq!(
            indent(r#"{"a":1,"b":[],"c":{},"d":[1,{"e":"x,y"}]}"#),
            "{\n  \"a\": 1,\n  \"b\": [],\n  \"c\": {},\n  \"d\": [\n    1,\n    {\n      \"e\": \"x,y\"\n    }\n  ]\n}"
        );
    }

    #[test]
    fn value_detection() {
        assert_eq!(value_as_json(br#"{ "id": 1 }"#), r#"{"id":1}"#);
        assert_eq!(value_as_json(b"123"), "123");
        assert_eq!(value_as_json(b"hello"), r#""hello""#);
        assert_eq!(value_as_json(b""), r#""""#);
        // big numbers keep their exact text
        assert_eq!(
            value_as_json(b"12345678901234567890123"),
            "12345678901234567890123"
        );
    }

    #[test]
    fn colorize_tokens() {
        let c = colorize("{\n  \"k\": \"v\",\n  \"n\": 1,\n  \"b\": true\n}");
        assert!(c.contains(&format!("{KEY}\"k\"{RESET}")));
        assert!(c.contains(&format!("{STRING}\"v\"{RESET}")));
        assert!(c.contains(&format!("{NUMBER}1{RESET}")));
        assert!(c.contains(&format!("{LITERAL}true{RESET}")));
    }
}
