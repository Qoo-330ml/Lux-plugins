//! Minimal deterministic RFC 8949 CBOR encoder/decoder for `ff-cache-v2` envelopes.

use std::fmt;

use serde_json::{Map as JsonMap, Number as JsonNumber, Value as JsonValue};

const MAX_CBOR_DEPTH: usize = 32;
const MAX_CBOR_ITEMS: usize = 10_000;
const MAX_CBOR_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CborValue {
    Null,
    Bool(bool),
    Int(i128),
    Bytes(Vec<u8>),
    Text(String),
    Array(Vec<CborValue>),
    Map(Vec<(CborValue, CborValue)>),
}

impl CborValue {
    pub fn as_map(&self) -> Option<&[(CborValue, CborValue)]> {
        match self {
            Self::Map(entries) => Some(entries),
            _ => None,
        }
    }

    pub fn map_get(&self, key: &str) -> Option<&CborValue> {
        self.as_map()?.iter().find_map(|(k, v)| match k {
            CborValue::Text(name) if name == key => Some(v),
            _ => None,
        })
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(flag) => Some(*flag),
            _ => None,
        }
    }

    pub fn to_json_value(&self) -> Result<JsonValue, CborError> {
        match self {
            Self::Null => Ok(JsonValue::Null),
            Self::Bool(flag) => Ok(JsonValue::Bool(*flag)),
            Self::Int(value) => {
                if *value >= 0 {
                    u64::try_from(*value)
                        .map(|n| JsonValue::Number(JsonNumber::from(n)))
                        .map_err(|_| CborError::Unsupported("integer out of JSON u64 range"))
                } else {
                    i64::try_from(*value)
                        .map(|n| JsonValue::Number(JsonNumber::from(n)))
                        .map_err(|_| CborError::Unsupported("integer out of JSON i64 range"))
                }
            }
            Self::Bytes(bytes) => {
                use base64::{Engine as _, engine::general_purpose::STANDARD};
                Ok(JsonValue::String(STANDARD.encode(bytes)))
            }
            Self::Text(text) => Ok(JsonValue::String(text.clone())),
            Self::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.to_json_value()?);
                }
                Ok(JsonValue::Array(out))
            }
            Self::Map(entries) => {
                let mut out = JsonMap::with_capacity(entries.len());
                for (key, value) in entries {
                    let key_str = match key {
                        CborValue::Text(text) => text.clone(),
                        CborValue::Int(n) => n.to_string(),
                        _ => {
                            return Err(CborError::Unsupported(
                                "non-string CBOR map key in JSON conversion",
                            ));
                        }
                    };
                    out.insert(key_str, value.to_json_value()?);
                }
                Ok(JsonValue::Object(out))
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CborError {
    Truncated,
    TrailingBytes,
    DepthLimit,
    SizeLimit,
    InvalidUtf8,
    Unsupported(&'static str),
}

impl fmt::Display for CborError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => formatter.write_str("unexpected end of CBOR payload"),
            Self::TrailingBytes => formatter.write_str("trailing bytes after CBOR item"),
            Self::DepthLimit => formatter.write_str("CBOR nesting depth exceeded"),
            Self::SizeLimit => formatter.write_str("CBOR item exceeds size limit"),
            Self::InvalidUtf8 => formatter.write_str("invalid UTF-8 in CBOR text string"),
            Self::Unsupported(reason) => write!(formatter, "unsupported CBOR construct: {reason}"),
        }
    }
}

impl std::error::Error for CborError {}

pub fn encode(value: &CborValue) -> Result<Vec<u8>, CborError> {
    let mut out = Vec::new();
    encode_into(value, &mut out, 0)?;
    Ok(out)
}

fn encode_head(major: u8, arg: u64, out: &mut Vec<u8>) {
    let prefix = major << 5;
    if arg < 24 {
        out.push(prefix | (arg as u8));
    } else if arg <= u8::MAX as u64 {
        out.push(prefix | 24);
        out.push(arg as u8);
    } else if arg <= u16::MAX as u64 {
        out.push(prefix | 25);
        out.extend_from_slice(&(arg as u16).to_be_bytes());
    } else if arg <= u32::MAX as u64 {
        out.push(prefix | 26);
        out.extend_from_slice(&(arg as u32).to_be_bytes());
    } else {
        out.push(prefix | 27);
        out.extend_from_slice(&arg.to_be_bytes());
    }
}

fn encode_into(value: &CborValue, out: &mut Vec<u8>, depth: usize) -> Result<(), CborError> {
    if depth > MAX_CBOR_DEPTH {
        return Err(CborError::DepthLimit);
    }
    match value {
        CborValue::Null => out.push(0xF6),
        CborValue::Bool(false) => out.push(0xF4),
        CborValue::Bool(true) => out.push(0xF5),
        CborValue::Int(n) => {
            if *n >= 0 {
                let raw = u64::try_from(*n)
                    .map_err(|_| CborError::Unsupported("unsigned integer > u64::MAX"))?;
                encode_head(0, raw, out);
            } else {
                let encoded = (-1_i128)
                    .checked_sub(*n)
                    .ok_or(CborError::Unsupported("negative integer overflow"))?;
                let raw = u64::try_from(encoded)
                    .map_err(|_| CborError::Unsupported("negative integer < -2^64"))?;
                encode_head(1, raw, out);
            }
        }
        CborValue::Bytes(bytes) => {
            encode_head(2, bytes.len() as u64, out);
            out.extend_from_slice(bytes);
        }
        CborValue::Text(text) => {
            encode_head(3, text.len() as u64, out);
            out.extend_from_slice(text.as_bytes());
        }
        CborValue::Array(items) => {
            encode_head(4, items.len() as u64, out);
            for item in items {
                encode_into(item, out, depth + 1)?;
            }
        }
        CborValue::Map(entries) => {
            // Deterministic RFC 8949 map ordering: sort by encoded key bytes (length, then lexicographic).
            let mut encoded_pairs = Vec::with_capacity(entries.len());
            for (key, val) in entries {
                let mut key_bytes = Vec::new();
                encode_into(key, &mut key_bytes, depth + 1)?;
                let mut val_bytes = Vec::new();
                encode_into(val, &mut val_bytes, depth + 1)?;
                encoded_pairs.push((key_bytes, val_bytes));
            }
            encoded_pairs.sort_by(|(a, _), (b, _)| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
            encode_head(5, encoded_pairs.len() as u64, out);
            for (key_bytes, val_bytes) in encoded_pairs {
                out.extend_from_slice(&key_bytes);
                out.extend_from_slice(&val_bytes);
            }
        }
    }
    Ok(())
}

pub fn decode(input: &[u8]) -> Result<CborValue, CborError> {
    if input.len() > MAX_CBOR_BYTES {
        return Err(CborError::SizeLimit);
    }
    let mut cursor = 0usize;
    let value = decode_item(input, &mut cursor, 0)?;
    if cursor != input.len() {
        return Err(CborError::TrailingBytes);
    }
    Ok(value)
}

fn read_bytes<'a>(
    input: &'a [u8],
    cursor: &mut usize,
    count: usize,
) -> Result<&'a [u8], CborError> {
    let end = cursor.checked_add(count).ok_or(CborError::Truncated)?;
    let slice = input.get(*cursor..end).ok_or(CborError::Truncated)?;
    *cursor = end;
    Ok(slice)
}

fn decode_arg(input: &[u8], cursor: &mut usize, ai: u8) -> Result<u64, CborError> {
    match ai {
        0..=23 => Ok(u64::from(ai)),
        24 => Ok(u64::from(read_bytes(input, cursor, 1)?[0])),
        25 => {
            let b = read_bytes(input, cursor, 2)?;
            Ok(u64::from(u16::from_be_bytes([b[0], b[1]])))
        }
        26 => {
            let b = read_bytes(input, cursor, 4)?;
            Ok(u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]])))
        }
        27 => {
            let b = read_bytes(input, cursor, 8)?;
            Ok(u64::from_be_bytes([
                b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
            ]))
        }
        31 => Err(CborError::Unsupported("indefinite-length CBOR items")),
        _ => Err(CborError::Unsupported("reserved additional info")),
    }
}

fn decode_item(input: &[u8], cursor: &mut usize, depth: usize) -> Result<CborValue, CborError> {
    if depth > MAX_CBOR_DEPTH {
        return Err(CborError::DepthLimit);
    }
    let head = read_bytes(input, cursor, 1)?[0];
    let major = head >> 5;
    let ai = head & 0x1F;
    match major {
        0 => {
            let arg = decode_arg(input, cursor, ai)?;
            Ok(CborValue::Int(i128::from(arg)))
        }
        1 => {
            let arg = decode_arg(input, cursor, ai)?;
            Ok(CborValue::Int(-1_i128 - i128::from(arg)))
        }
        2 => {
            let len = usize::try_from(decode_arg(input, cursor, ai)?)
                .map_err(|_| CborError::SizeLimit)?;
            if len > MAX_CBOR_BYTES {
                return Err(CborError::SizeLimit);
            }
            let data = read_bytes(input, cursor, len)?;
            Ok(CborValue::Bytes(data.to_vec()))
        }
        3 => {
            let len = usize::try_from(decode_arg(input, cursor, ai)?)
                .map_err(|_| CborError::SizeLimit)?;
            if len > MAX_CBOR_BYTES {
                return Err(CborError::SizeLimit);
            }
            let data = read_bytes(input, cursor, len)?;
            let text = std::str::from_utf8(data)
                .map_err(|_| CborError::InvalidUtf8)?
                .to_owned();
            Ok(CborValue::Text(text))
        }
        4 => {
            let len = usize::try_from(decode_arg(input, cursor, ai)?)
                .map_err(|_| CborError::SizeLimit)?;
            if len > MAX_CBOR_ITEMS {
                return Err(CborError::SizeLimit);
            }
            let mut items = Vec::with_capacity(len);
            for _ in 0..len {
                items.push(decode_item(input, cursor, depth + 1)?);
            }
            Ok(CborValue::Array(items))
        }
        5 => {
            let len = usize::try_from(decode_arg(input, cursor, ai)?)
                .map_err(|_| CborError::SizeLimit)?;
            if len > MAX_CBOR_ITEMS {
                return Err(CborError::SizeLimit);
            }
            let mut entries = Vec::with_capacity(len);
            for _ in 0..len {
                let k = decode_item(input, cursor, depth + 1)?;
                let v = decode_item(input, cursor, depth + 1)?;
                entries.push((k, v));
            }
            Ok(CborValue::Map(entries))
        }
        6 => {
            let _tag = decode_arg(input, cursor, ai)?;
            decode_item(input, cursor, depth + 1)
        }
        7 => match ai {
            20 => Ok(CborValue::Bool(false)),
            21 => Ok(CborValue::Bool(true)),
            22 | 23 => Ok(CborValue::Null),
            _ => Err(CborError::Unsupported("simple value or float")),
        },
        _ => Err(CborError::Unsupported("unknown major type")),
    }
}
