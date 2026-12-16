use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    time::Duration,
};

use serde_json::Value;

const MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MediaProbeResult {
    pub container: Option<String>,
    pub source_size: Option<i64>,
    pub duration_ticks: Option<i64>,
    pub bitrate: Option<i64>,
    pub streams: Vec<MediaStreamResult>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MediaStreamResult {
    pub stream_index: i64,
    pub stream_type: StreamType,
    pub codec: Option<String>,
    pub language: Option<String>,
    pub title: Option<String>,
    pub is_default: bool,
    pub is_forced: bool,
    pub details: BTreeMap<String, Value>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamType {
    Video,
    Audio,
    Subtitle,
}

impl StreamType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Video => "VIDEO",
            Self::Audio => "AUDIO",
            Self::Subtitle => "SUBTITLE",
        }
    }
}

pub fn parse_probe_json(bytes: &[u8]) -> Result<MediaProbeResult, ProbeError> {
    if bytes.len() > MAX_OUTPUT_BYTES {
        return Err(ProbeError::OutputTooLarge);
    }
    let document: Value = serde_json::from_slice(bytes)
        .map_err(|error| ProbeError::InvalidOutput(error.to_string()))?;
    let object = document.as_object().ok_or_else(|| {
        ProbeError::InvalidOutput("ffprobe JSON root is not an object".to_owned())
    })?;

    let format = object.get("format").and_then(Value::as_object);
    let container = format.and_then(|value| string_field(value, "format_name"));
    let source_size = match format.and_then(|value| value.get("size")) {
        Some(value) => parse_optional_integer(value, "format.size")?,
        None => None,
    };
    let mut duration_ticks = match format.and_then(|value| value.get("duration")) {
        Some(value) => parse_optional_duration(value, "format.duration")?,
        None => None,
    };
    let bitrate = match format.and_then(|value| value.get("bit_rate")) {
        Some(value) => parse_optional_integer(value, "format.bit_rate")?,
        None => None,
    };

    let mut streams = Vec::new();
    let mut stream_indices = HashSet::new();
    let mut fallback_stream_duration_ticks: Option<i64> = None;
    if let Some(values) = object.get("streams") {
        let values = values.as_array().ok_or_else(|| {
            ProbeError::InvalidOutput("ffprobe streams is not an array".to_owned())
        })?;
        for (ordinal, value) in values.iter().enumerate() {
            let Some(stream) = value.as_object() else {
                return Err(ProbeError::InvalidOutput(
                    "ffprobe stream is not an object".to_owned(),
                ));
            };
            let Some(stream_type) = stream
                .get("codec_type")
                .and_then(Value::as_str)
                .and_then(parse_stream_type)
            else {
                continue;
            };
            let disposition = stream.get("disposition").and_then(Value::as_object);
            if disposition
                .and_then(|value| integer_field(value, "attached_pic"))
                .is_some_and(|value| value != 0)
            {
                continue;
            }
            let stream_index = stream
                .get("index")
                .map(|value| parse_integer(value, "stream.index"))
                .transpose()?
                .unwrap_or(i64::try_from(ordinal).map_err(|_| {
                    ProbeError::InvalidOutput("stream index overflows i64".to_owned())
                })?);
            if !stream_indices.insert(stream_index) {
                return Err(ProbeError::InvalidOutput(
                    "ffprobe stream indexes are duplicated".to_owned(),
                ));
            }
            let tags = stream.get("tags").and_then(Value::as_object);
            if duration_ticks.is_none()
                && matches!(stream_type, StreamType::Video | StreamType::Audio)
            {
                if let Some(ticks) = extract_stream_duration_ticks(stream, tags) {
                    fallback_stream_duration_ticks = Some(
                        fallback_stream_duration_ticks.map_or(ticks, |current| current.max(ticks)),
                    );
                }
            }
            let mut details = ffprobe_stream_details(stream, disposition);
            if matches!(stream_type, StreamType::Video) {
                derive_video_range(stream, &mut details);
                derive_bit_depth_fallback(stream, &mut details);
                derive_rotation(stream, tags, &mut details);
            }
            streams.push(MediaStreamResult {
                stream_index,
                stream_type,
                codec: string_field(stream, "codec_name"),
                language: tags.and_then(|value| string_field_ignore_ascii_case(value, "language")),
                title: tags.and_then(|value| string_field_ignore_ascii_case(value, "title")),
                is_default: disposition
                    .and_then(|value| integer_field(value, "default"))
                    .is_some_and(|value| value != 0),
                is_forced: disposition
                    .and_then(|value| integer_field(value, "forced"))
                    .is_some_and(|value| value != 0),
                details,
            });
        }
    }
    if duration_ticks.is_none() {
        duration_ticks = fallback_stream_duration_ticks;
    }

    Ok(MediaProbeResult {
        container,
        source_size,
        duration_ticks,
        bitrate,
        streams,
    })
}

fn parse_stream_type(value: &str) -> Option<StreamType> {
    match value {
        "video" => Some(StreamType::Video),
        "audio" => Some(StreamType::Audio),
        "subtitle" => Some(StreamType::Subtitle),
        _ => None,
    }
}

fn string_field(object: &serde_json::Map<String, Value>, key: &str) -> Option<String> {
    object.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn string_field_ignore_ascii_case(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Option<String> {
    object
        .get(key)
        .or_else(|| {
            object
                .iter()
                .find(|(candidate, _)| candidate.eq_ignore_ascii_case(key))
                .map(|(_, value)| value)
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn extract_stream_duration_ticks(
    stream: &serde_json::Map<String, Value>,
    tags: Option<&serde_json::Map<String, Value>>,
) -> Option<i64> {
    if let Some(value) = stream.get("duration")
        && let Ok(Some(ticks)) = parse_optional_duration(value, "stream.duration")
        && ticks > 0
    {
        return Some(ticks);
    }
    let tag = tags.and_then(|value| string_field_ignore_ascii_case(value, "duration"))?;
    parse_hms_duration_ticks(&tag)
}

fn parse_hms_duration_ticks(value: &str) -> Option<i64> {
    let mut parts = value.trim().split(':');
    let hours = parts.next()?.parse::<f64>().ok()?;
    let minutes = parts.next()?.parse::<f64>().ok()?;
    let seconds = parts.next()?.parse::<f64>().ok()?;
    if parts.next().is_some()
        || !hours.is_finite()
        || !minutes.is_finite()
        || !seconds.is_finite()
        || hours < 0.0
        || minutes < 0.0
        || seconds < 0.0
    {
        return None;
    }
    let total_seconds = hours * 3600.0 + minutes * 60.0 + seconds;
    let duration = Duration::try_from_secs_f64(total_seconds).ok()?;
    duration_to_ticks(duration).ok().filter(|ticks| *ticks > 0)
}

fn integer_field(object: &serde_json::Map<String, Value>, key: &str) -> Option<i64> {
    object.get(key).and_then(|value| match value {
        Value::Number(value) => value.as_i64(),
        Value::String(value) => value.parse().ok(),
        _ => None,
    })
}

/// `color_transfer` values that describe an SDR signal. Other values (including missing ones) are
/// not guessed into a dynamic range.
const SDR_COLOR_TRANSFERS: [&str; 5] = [
    "bt709",
    "smpte170m",
    "iec61966-2-1",
    "bt2020-10",
    "bt2020-12",
];

/// Derives Emby-style `VideoRange` / `VideoRangeType` from stream-level ffprobe data only.
///
/// A Dolby Vision configuration record takes precedence over the transfer function. PQ is reported
/// as HDR10 without inspecting static metadata, because ffprobe's stream-level `side_data_list`
/// usually omits it (it appears per frame). HDR10+ is intentionally not detected here.
fn derive_video_range(
    stream: &serde_json::Map<String, Value>,
    details: &mut BTreeMap<String, Value>,
) {
    let (range, range_type) = match dolby_vision_record(stream) {
        Some(record) => {
            if let Some(profile) = integer_field(record, "dv_profile") {
                details
                    .entry("DvProfile".to_owned())
                    .or_insert_with(|| Value::from(profile));
            }
            ("Dolby Vision", dolby_vision_range_type(record))
        }
        None if has_hdr10_plus_side_data(stream) => ("HDR10+", "HDR10Plus"),
        None => match stream.get("color_transfer").and_then(Value::as_str) {
            Some("smpte2084") => ("HDR10", "HDR10"),
            Some("arib-std-b67") => ("HLG", "HLG"),
            Some(transfer) if SDR_COLOR_TRANSFERS.contains(&transfer) => ("SDR", "SDR"),
            _ => return,
        },
    };
    details
        .entry("VideoRange".to_owned())
        .or_insert_with(|| Value::from(range));
    details
        .entry("VideoRangeType".to_owned())
        .or_insert_with(|| Value::from(range_type));
}

fn has_hdr10_plus_side_data(stream: &serde_json::Map<String, Value>) -> bool {
    stream
        .get("side_data_list")
        .and_then(Value::as_array)
        .is_some_and(|entries| {
            entries.iter().filter_map(Value::as_object).any(|entry| {
                entry
                    .get("side_data_type")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| {
                        let lower = kind.to_ascii_lowercase();
                        lower.contains("smpte2094-40") || lower.contains("hdr dynamic metadata")
                    })
            })
        })
}

fn derive_bit_depth_fallback(
    stream: &serde_json::Map<String, Value>,
    details: &mut BTreeMap<String, Value>,
) {
    if details.contains_key("BitDepth") {
        return;
    }
    let Some(pix_fmt) = stream.get("pix_fmt").and_then(Value::as_str) else {
        return;
    };
    let lower = pix_fmt.to_ascii_lowercase();
    let depth = if lower.contains("16le") || lower.contains("16be") || lower.contains("p16") {
        Some(16)
    } else if lower.contains("12le") || lower.contains("12be") || lower.contains("p12") {
        Some(12)
    } else if lower.contains("10le")
        || lower.contains("10be")
        || lower.contains("p010")
        || lower.contains("p210")
        || lower.contains("p410")
    {
        Some(10)
    } else if lower.starts_with("yuv") || lower.starts_with("nv12") || lower.starts_with("rgb24") {
        Some(8)
    } else {
        None
    };
    if let Some(depth) = depth {
        details.insert("BitDepth".to_owned(), Value::from(depth));
    }
}

fn derive_rotation(
    stream: &serde_json::Map<String, Value>,
    tags: Option<&serde_json::Map<String, Value>>,
    details: &mut BTreeMap<String, Value>,
) {
    let rotation = stream
        .get("side_data_list")
        .and_then(Value::as_array)
        .and_then(|entries| {
            entries
                .iter()
                .filter_map(Value::as_object)
                .find(|entry| {
                    entry
                        .get("side_data_type")
                        .and_then(Value::as_str)
                        .is_some_and(|kind| kind.eq_ignore_ascii_case("Display Matrix"))
                })
                .and_then(|entry| integer_field(entry, "rotation"))
        })
        .or_else(|| {
            tags.and_then(|tags| string_field_ignore_ascii_case(tags, "rotate"))
                .and_then(|raw| raw.parse::<i64>().ok())
        });
    if let Some(rotation) = rotation
        && rotation % 360 != 0
    {
        details.insert("Rotation".to_owned(), Value::from(rotation));
    }
}

fn dolby_vision_record(
    stream: &serde_json::Map<String, Value>,
) -> Option<&serde_json::Map<String, Value>> {
    stream
        .get("side_data_list")?
        .as_array()?
        .iter()
        .filter_map(Value::as_object)
        .find(|entry| {
            entry.get("side_data_type").and_then(Value::as_str) == Some("DOVI configuration record")
        })
}

fn dolby_vision_range_type(record: &serde_json::Map<String, Value>) -> &'static str {
    match integer_field(record, "dv_bl_signal_compatibility_id") {
        Some(1) => "DOVIWithHDR10",
        Some(2) => "DOVIWithSDR",
        Some(4) => "DOVIWithHLG",
        _ => "DOVI",
    }
}

fn ffprobe_stream_details(
    stream: &serde_json::Map<String, Value>,
    disposition: Option<&serde_json::Map<String, Value>>,
) -> BTreeMap<String, Value> {
    const FIELDS: [(&str, &str); 17] = [
        ("width", "Width"),
        ("height", "Height"),
        ("display_aspect_ratio", "AspectRatio"),
        ("profile", "Profile"),
        ("level", "Level"),
        ("pix_fmt", "PixelFormat"),
        ("bit_rate", "BitRate"),
        ("bits_per_raw_sample", "BitDepth"),
        ("field_order", "ScanType"),
        ("channels", "Channels"),
        ("channel_layout", "ChannelLayout"),
        ("sample_rate", "SampleRate"),
        ("r_frame_rate", "RealFrameRate"),
        ("avg_frame_rate", "AverageFrameRate"),
        ("color_space", "ColorSpace"),
        ("color_transfer", "ColorTransfer"),
        ("color_primaries", "ColorPrimaries"),
    ];
    let mut details = copy_detail_fields(stream, &FIELDS);
    if disposition
        .and_then(|value| integer_field(value, "hearing_impaired"))
        .is_some_and(|value| value != 0)
    {
        details.insert("IsHearingImpaired".to_owned(), Value::Bool(true));
    }
    details
}

fn copy_detail_fields(
    object: &serde_json::Map<String, Value>,
    fields: &[(&str, &str)],
) -> BTreeMap<String, Value> {
    fields
        .iter()
        .filter_map(|(source, target)| {
            let value = object.get(*source)?;
            if value.is_null() {
                return None;
            }
            if let Some(text) = value.as_str() {
                let trimmed = text.trim();
                if trimmed.is_empty()
                    || trimmed.eq_ignore_ascii_case("N/A")
                    || ((*target == "RealFrameRate" || *target == "AverageFrameRate")
                        && trimmed == "0/0")
                {
                    return None;
                }
            }
            Some(((*target).to_owned(), value.clone()))
        })
        .collect()
}

fn parse_integer(value: &Value, field: &str) -> Result<i64, ProbeError> {
    let text = scalar_text(value)
        .ok_or_else(|| ProbeError::InvalidOutput(format!("{field} is not an integer")))?;
    if text == "N/A" {
        return Err(ProbeError::InvalidOutput(format!("{field} is unavailable")));
    }
    text.parse::<i64>()
        .map_err(|_| ProbeError::InvalidOutput(format!("{field} is not an integer")))
}

fn parse_optional_integer(value: &Value, field: &str) -> Result<Option<i64>, ProbeError> {
    let text = scalar_text(value)
        .ok_or_else(|| ProbeError::InvalidOutput(format!("{field} is not an integer")))?;
    if text == "N/A" {
        return Ok(None);
    }
    text.parse::<i64>()
        .map(Some)
        .map_err(|_| ProbeError::InvalidOutput(format!("{field} is not an integer")))
}

fn parse_optional_duration(value: &Value, field: &str) -> Result<Option<i64>, ProbeError> {
    let text = scalar_text(value)
        .ok_or_else(|| ProbeError::InvalidOutput(format!("{field} is not a duration")))?;
    if text == "N/A" {
        return Ok(None);
    }
    let seconds = text
        .parse::<f64>()
        .map_err(|_| ProbeError::InvalidOutput(format!("{field} is not a duration")))?;
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(ProbeError::InvalidOutput(format!(
            "{field} is outside the supported range"
        )));
    }
    let duration = Duration::try_from_secs_f64(seconds).map_err(|_| {
        ProbeError::InvalidOutput(format!("{field} is outside the supported range"))
    })?;
    duration_to_ticks(duration)
        .map(Some)
        .map_err(ProbeError::InvalidOutput)
}

fn scalar_text(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

#[derive(Debug)]
pub enum ProbeError {
    Io(std::io::Error),
    Timeout,
    Exit { code: Option<i32>, stderr: String },
    OutputTooLarge,
    InvalidOutput(String),
}

impl ProbeError {
    pub fn failure_status(&self) -> &'static str {
        match self {
            Self::Timeout => "TIMEOUT",
            Self::Exit { .. } => "FAILED",
            Self::Io(_) => "FAILED",
            Self::OutputTooLarge | Self::InvalidOutput(_) => "FAILED",
        }
    }
}

impl fmt::Display for ProbeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "ffprobe process failed: {error}"),
            Self::Timeout => formatter.write_str("ffprobe timed out"),
            Self::Exit { code, stderr } => {
                write!(formatter, "ffprobe exited with {:?}: {}", code, stderr)
            }
            Self::OutputTooLarge => formatter.write_str("ffprobe output exceeds size limit"),
            Self::InvalidOutput(error) => write!(formatter, "invalid ffprobe output: {error}"),
        }
    }
}

impl std::error::Error for ProbeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Timeout | Self::Exit { .. } | Self::OutputTooLarge | Self::InvalidOutput(_) => {
                None
            }
        }
    }
}

fn duration_to_ticks(duration: Duration) -> Result<i64, String> {
    let ticks = duration.as_nanos() / 100_u128;
    i64::try_from(ticks).map_err(|_| "duration exceeds supported range".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_hdr10_plus_bit_depth_rotation_case_insensitive_tags_and_stream_duration() {
        let payload = json!({
            "format": {
                "format_name": "matroska,webm"
            },
            "streams": [
                {
                    "index": 0,
                    "codec_type": "video",
                    "codec_name": "hevc",
                    "pix_fmt": "yuv420p10le",
                    "field_order": "progressive",
                    "r_frame_rate": "24000/1001",
                    "avg_frame_rate": "0/0",
                    "bit_rate": "N/A",
                    "color_transfer": "smpte2084",
                    "tags": {
                        "LANGUAGE": "zho",
                        "TITLE": "Main",
                        "DURATION": "00:02:30.500"
                    },
                    "disposition": {
                        "default": 1,
                        "forced": 0,
                        "hearing_impaired": 0
                    },
                    "side_data_list": [
                        {"side_data_type": "HDR Dynamic Metadata SMPTE2094-40"},
                        {"side_data_type": "Display Matrix", "rotation": -90}
                    ]
                },
                {
                    "index": 1,
                    "codec_type": "subtitle",
                    "codec_name": "subrip",
                    "disposition": {
                        "default": 0,
                        "forced": 0,
                        "hearing_impaired": 1
                    },
                    "tags": {"language": "eng"}
                }
            ]
        });
        let parsed =
            parse_probe_json(&serde_json::to_vec(&payload).expect("json")).expect("parse ok");
        assert_eq!(parsed.duration_ticks, Some(150_500_000_0));
        assert_eq!(parsed.streams.len(), 2);
        let video = &parsed.streams[0];
        assert_eq!(video.language.as_deref(), Some("zho"));
        assert_eq!(video.title.as_deref(), Some("Main"));
        assert_eq!(
            video.details.get("VideoRange").and_then(Value::as_str),
            Some("HDR10+")
        );
        assert_eq!(
            video.details.get("VideoRangeType").and_then(Value::as_str),
            Some("HDR10Plus")
        );
        assert_eq!(
            video.details.get("BitDepth").and_then(Value::as_i64),
            Some(10)
        );
        assert_eq!(
            video.details.get("Rotation").and_then(Value::as_i64),
            Some(-90)
        );
        assert_eq!(
            video.details.get("ScanType").and_then(Value::as_str),
            Some("progressive")
        );
        assert!(!video.details.contains_key("AverageFrameRate"));
        assert!(!video.details.contains_key("BitRate"));

        let subtitle = &parsed.streams[1];
        assert_eq!(
            subtitle
                .details
                .get("IsHearingImpaired")
                .and_then(Value::as_bool),
            Some(true)
        );
    }
}
