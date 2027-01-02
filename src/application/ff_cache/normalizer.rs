//! Normalizes FF cloud cache responses (`ffprobe` JSON, Emby/StrmAssistant `MediaSourceInfo`
//! JSON, or native Lux `MediaProbeRpcResult`) into Lux's `MediaProbeRpcResult`.

use std::{
    collections::{BTreeMap, HashSet},
    fmt,
};

use serde_json::{Map, Value};

use crate::application::{
    plugin_protocol::{MediaProbeRpcResult, MediaProbeRpcStream, MediaProbeRpcStreamType},
    probe::{StreamType, parse_probe_json},
};

const MAX_STREAMS: usize = 128;
const MAX_CONTAINER_LEN: usize = 128;
const MAX_SHORT_TEXT_LEN: usize = 256;
const MAX_TITLE_LEN: usize = 512;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NormalizeError(pub String);

impl fmt::Display for NormalizeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for NormalizeError {}

fn unwrap_payload(raw: &Value) -> Result<Value, NormalizeError> {
    let mut current = raw.clone();
    for _ in 0..4 {
        if let Value::String(text) = &current {
            let trimmed = text.trim();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                current = serde_json::from_str(trimmed)
                    .map_err(|_| NormalizeError("embedded JSON payload is malformed".to_owned()))?;
                continue;
            }
        }
        if let Value::Array(items) = &current
            && !items.is_empty()
            && items[0].is_object()
        {
            current = items[0].clone();
            continue;
        }
        if let Value::Object(map) = &current {
            if map.contains_key("streams")
                || map.contains_key("MediaStreams")
                || map.contains_key("format")
            {
                break;
            }
            let mut next = None;
            for key in [
                "data",
                "payload",
                "result",
                "mediaInfo",
                "media_info",
                "ffprobe",
                "mediaSource",
                "MediaSource",
                "MediaSourceInfo",
            ] {
                if let Some(candidate) = map.get(key)
                    && !candidate.is_null()
                {
                    next = Some(candidate.clone());
                    break;
                }
            }
            if let Some(candidate) = next {
                current = candidate;
                continue;
            }
            if let Some(Value::Array(sources)) = map.get("MediaSources")
                && let Some(first) = sources.first()
            {
                current = first.clone();
                continue;
            }
        }
        break;
    }
    if !current.is_object() {
        return Err(NormalizeError(
            "cache payload does not contain a JSON object".to_owned(),
        ));
    }
    Ok(current)
}

pub fn normalize_cache_payload(raw: &Value) -> Result<MediaProbeRpcResult, NormalizeError> {
    let payload = unwrap_payload(raw)?;
    let obj = payload
        .as_object()
        .ok_or_else(|| NormalizeError("cache payload is not an object".to_owned()))?;

    // 1. Native Lux MediaProbeRpcResult shape.
    if let Some(Value::Array(streams)) = obj.get("streams")
        && streams.iter().any(|item| item.get("streamType").is_some())
    {
        let parsed: MediaProbeRpcResult = serde_json::from_value(payload)
            .map_err(|_| NormalizeError("invalid native MediaProbeRpcResult".to_owned()))?;
        return validate_lux_result(parsed);
    }

    // 2. Standard ffprobe JSON (`format` + `streams` with `codec_type`).
    if obj.contains_key("format")
        || obj
            .get("streams")
            .and_then(Value::as_array)
            .is_some_and(|streams| streams.iter().any(|item| item.get("codec_type").is_some()))
    {
        let bytes = serde_json::to_vec(&payload)
            .map_err(|_| NormalizeError("failed to re-encode ffprobe JSON".to_owned()))?;
        let parsed = parse_probe_json(&bytes)
            .map_err(|err| NormalizeError(format!("ffprobe parse failed: {err}")))?;
        return validate_lux_result(MediaProbeRpcResult {
            container: parsed.container.map(|c| clamp_str(&c, MAX_CONTAINER_LEN)),
            source_size: parsed.source_size,
            duration_ticks: parsed.duration_ticks,
            bitrate: parsed.bitrate,
            streams: parsed
                .streams
                .into_iter()
                .map(|stream| MediaProbeRpcStream {
                    stream_index: stream.stream_index,
                    stream_type: match stream.stream_type {
                        StreamType::Video => MediaProbeRpcStreamType::Video,
                        StreamType::Audio => MediaProbeRpcStreamType::Audio,
                        StreamType::Subtitle => MediaProbeRpcStreamType::Subtitle,
                    },
                    codec: stream.codec.map(|c| clamp_str(&c, MAX_SHORT_TEXT_LEN)),
                    language: stream.language.map(|l| clamp_str(&l, MAX_SHORT_TEXT_LEN)),
                    title: stream.title.map(|t| clamp_str(&t, MAX_TITLE_LEN)),
                    is_default: stream.is_default,
                    is_forced: stream.is_forced,
                    details: stream.details,
                })
                .collect(),
            thumbnail_jpeg_base64: None,
        });
    }

    // 3. Emby / StrmAssistant `MediaSourceInfo` JSON (`MediaStreams` / `RunTimeTicks`).
    if obj.contains_key("MediaStreams")
        || obj.contains_key("Container")
        || obj.contains_key("RunTimeTicks")
    {
        return normalize_emby_media_source(obj);
    }

    Err(NormalizeError(
        "unrecognized FF cache payload shape".to_owned(),
    ))
}

fn normalize_emby_media_source(
    obj: &Map<String, Value>,
) -> Result<MediaProbeRpcResult, NormalizeError> {
    let container = opt_str(obj, "Container")
        .or_else(|| opt_str(obj, "container"))
        .map(|s| clamp_str(&s, MAX_CONTAINER_LEN));
    let source_size = opt_nonneg_i64(obj, "Size").or_else(|| opt_nonneg_i64(obj, "size"));
    let duration_ticks =
        opt_nonneg_i64(obj, "RunTimeTicks").or_else(|| opt_nonneg_i64(obj, "durationTicks"));
    let bitrate = opt_nonneg_i64(obj, "Bitrate").or_else(|| opt_nonneg_i64(obj, "bitrate"));

    let raw_streams = obj
        .get("MediaStreams")
        .and_then(Value::as_array)
        .ok_or_else(|| NormalizeError("Emby MediaSourceInfo missing MediaStreams".to_owned()))?;

    let mut streams = Vec::new();
    let mut seen_indices = HashSet::new();

    for (ordinal, raw_stream) in raw_streams.iter().enumerate() {
        let Some(stream) = raw_stream.as_object() else {
            continue;
        };
        let Some(raw_type) = opt_str(stream, "Type") else {
            continue;
        };
        let stream_type = match raw_type.to_ascii_lowercase().as_str() {
            "video" => MediaProbeRpcStreamType::Video,
            "audio" => MediaProbeRpcStreamType::Audio,
            "subtitle" => MediaProbeRpcStreamType::Subtitle,
            _ => continue,
        };

        let mut idx = opt_nonneg_i64(stream, "Index").unwrap_or(ordinal as i64);
        while seen_indices.contains(&idx) {
            idx += 1;
        }
        seen_indices.insert(idx);

        let codec = opt_str(stream, "Codec")
            .map(|s| clamp_str(&s.to_ascii_lowercase(), MAX_SHORT_TEXT_LEN));
        let language = opt_str(stream, "Language").map(|s| clamp_str(&s, MAX_SHORT_TEXT_LEN));
        let title = opt_str(stream, "Title")
            .or_else(|| opt_str(stream, "DisplayTitle"))
            .map(|s| clamp_str(&s, MAX_TITLE_LEN));
        let is_default = opt_bool(stream, "IsDefault").unwrap_or(false);
        let is_forced = opt_bool(stream, "IsForced").unwrap_or(false);

        let mut details = BTreeMap::new();
        match stream_type {
            MediaProbeRpcStreamType::Video => {
                insert_i64(&mut details, "width", opt_pos_i64(stream, "Width"));
                insert_i64(&mut details, "height", opt_pos_i64(stream, "Height"));
                insert_str(&mut details, "aspectRatio", opt_str(stream, "AspectRatio"));
                insert_str(&mut details, "profile", opt_str(stream, "Profile"));
                insert_i64(&mut details, "level", opt_nonneg_i64(stream, "Level"));
                insert_str(&mut details, "pixelFormat", opt_str(stream, "PixelFormat"));
                insert_i64(&mut details, "bitDepth", opt_pos_i64(stream, "BitDepth"));
                insert_i64(&mut details, "bitrate", opt_pos_i64(stream, "BitRate"));
                insert_f64(
                    &mut details,
                    "frameRate",
                    opt_pos_f64(stream, "AverageFrameRate")
                        .or_else(|| opt_pos_f64(stream, "RealFrameRate")),
                );
                insert_str(&mut details, "colorSpace", opt_str(stream, "ColorSpace"));
                insert_str(
                    &mut details,
                    "colorTransfer",
                    opt_str(stream, "ColorTransfer"),
                );
                insert_str(
                    &mut details,
                    "colorPrimaries",
                    opt_str(stream, "ColorPrimaries"),
                );
                insert_str(&mut details, "videoRange", opt_str(stream, "VideoRange"));
                if let Some(is_interlaced) = opt_bool(stream, "IsInterlaced") {
                    details.insert("isInterlaced".to_owned(), Value::Bool(is_interlaced));
                }
                if let Some(dv_profile) = opt_nonneg_i64(stream, "DvProfile") {
                    details.insert("dolbyVision".to_owned(), Value::Bool(true));
                    details.insert("dvProfile".to_owned(), Value::from(dv_profile));
                }
            }
            MediaProbeRpcStreamType::Audio => {
                insert_i64(&mut details, "channels", opt_pos_i64(stream, "Channels"));
                insert_str(
                    &mut details,
                    "channelLayout",
                    opt_str(stream, "ChannelLayout"),
                );
                insert_i64(
                    &mut details,
                    "sampleRate",
                    opt_pos_i64(stream, "SampleRate"),
                );
                insert_i64(&mut details, "bitrate", opt_pos_i64(stream, "BitRate"));
                insert_str(&mut details, "profile", opt_str(stream, "Profile"));
            }
            MediaProbeRpcStreamType::Subtitle => {
                if let Some(is_text) = opt_bool(stream, "IsTextSubtitleStream") {
                    details.insert("isText".to_owned(), Value::Bool(is_text));
                }
                if let Some(is_hi) = opt_bool(stream, "IsHearingImpaired") {
                    details.insert("hearingImpaired".to_owned(), Value::Bool(is_hi));
                }
            }
        }

        streams.push(MediaProbeRpcStream {
            stream_index: idx,
            stream_type,
            codec,
            language,
            title,
            is_default,
            is_forced,
            details,
        });
        if streams.len() >= MAX_STREAMS {
            break;
        }
    }

    validate_lux_result(MediaProbeRpcResult {
        container,
        source_size,
        duration_ticks,
        bitrate,
        streams,
        thumbnail_jpeg_base64: None,
    })
}

fn validate_lux_result(result: MediaProbeRpcResult) -> Result<MediaProbeRpcResult, NormalizeError> {
    if result.streams.is_empty() && result.container.is_none() && result.duration_ticks.is_none() {
        return Err(NormalizeError(
            "normalized probe result contains no streams or container metadata".to_owned(),
        ));
    }
    if result.streams.len() > MAX_STREAMS {
        return Err(NormalizeError("too many media streams".to_owned()));
    }
    let mut seen = HashSet::new();
    for stream in &result.streams {
        if stream.stream_index < 0 || !seen.insert(stream.stream_index) {
            return Err(NormalizeError(
                "duplicate or negative stream index".to_owned(),
            ));
        }
    }
    Ok(result)
}

fn clamp_str(raw: &str, max_chars: usize) -> String {
    raw.trim().chars().take(max_chars).collect()
}

fn opt_str(obj: &Map<String, Value>, key: &str) -> Option<String> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn opt_bool(obj: &Map<String, Value>, key: &str) -> Option<bool> {
    obj.get(key).and_then(Value::as_bool)
}

fn opt_nonneg_i64(obj: &Map<String, Value>, key: &str) -> Option<i64> {
    let value = obj.get(key)?;
    let parsed = value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|n| i64::try_from(n).ok()))
        .or_else(|| value.as_str().and_then(|s| s.trim().parse::<i64>().ok()))?;
    (parsed >= 0).then_some(parsed)
}

fn opt_pos_i64(obj: &Map<String, Value>, key: &str) -> Option<i64> {
    opt_nonneg_i64(obj, key).filter(|&value| value > 0)
}

fn opt_pos_f64(obj: &Map<String, Value>, key: &str) -> Option<f64> {
    let value = obj.get(key)?;
    let parsed = value
        .as_f64()
        .or_else(|| value.as_str().and_then(|s| s.trim().parse::<f64>().ok()))?;
    (parsed.is_finite() && parsed > 0.0).then_some(parsed)
}

fn insert_i64(map: &mut BTreeMap<String, Value>, key: &str, value: Option<i64>) {
    if let Some(val) = value {
        map.insert(key.to_owned(), Value::from(val));
    }
}

fn insert_f64(map: &mut BTreeMap<String, Value>, key: &str, value: Option<f64>) {
    if let Some(val) = value
        && let Some(num) = serde_json::Number::from_f64(val)
    {
        map.insert(key.to_owned(), Value::Number(num));
    }
}

fn insert_str(map: &mut BTreeMap<String, Value>, key: &str, value: Option<String>) {
    if let Some(val) = value {
        map.insert(
            key.to_owned(),
            Value::String(clamp_str(&val, MAX_SHORT_TEXT_LEN)),
        );
    }
}
