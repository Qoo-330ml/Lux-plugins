//! Media filename & directory parser for organizing 115 share files into Lux STRM libraries.

use std::sync::OnceLock;

use regex::Regex;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MediaKind {
    Movie,
    Series,
    Special,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedMediaFile {
    pub raw_stem: String,
    pub extension: String,
    pub is_video: bool,
    pub skip_reason: Option<String>,
    pub media_kind: MediaKind,
    pub title: String,
    pub year: Option<i32>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub resolution: Option<String>,
    pub edition: Option<String>,
}

pub fn default_video_extensions() -> Vec<String> {
    [
        "mkv", "mp4", "avi", "mov", "wmv", "flv", "webm", "m4v", "ts", "m2ts", "rmvb", "iso",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

/// Parses a file's name and relative parent directory within a share into structured media fields.
pub fn parse_share_media_file(
    file_name: &str,
    rel_dir: &str,
    share_title: &str,
    size_bytes: u64,
    library_type: &str,
    video_extensions: &[String],
    min_size_mb: u64,
) -> ParsedMediaFile {
    let (raw_stem, extension) = split_stem_and_ext(file_name);
    let ext_lower = extension.to_ascii_lowercase();
    let is_video = !ext_lower.is_empty()
        && video_extensions
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(&ext_lower));

    let min_bytes = min_size_mb.saturating_mul(1024 * 1024);
    let lower_stem = raw_stem.to_ascii_lowercase();

    let mut skip_reason = None;
    if !is_video {
        skip_reason = Some(format!("非视频扩展名 (.{ext_lower})"));
    } else if min_bytes > 0 && size_bytes > 0 && size_bytes < min_bytes {
        skip_reason = Some(format!(
            "文件体积小于阈值 ({:.1} MB < {} MB)",
            size_bytes as f64 / (1024.0 * 1024.0),
            min_size_mb
        ));
    } else if is_sample_or_trailer(&lower_stem) {
        skip_reason = Some("疑似预告片/样本/片头片尾".to_owned());
    }

    let resolution = detect_resolution(&raw_stem).or_else(|| detect_resolution(rel_dir));
    let edition = detect_edition(&raw_stem);

    let is_series_lib = library_type.eq_ignore_ascii_case("SERIES")
        || library_type.eq_ignore_ascii_case("TV")
        || library_type.eq_ignore_ascii_case("TVSHOWS");

    let (special_ep, is_special) = detect_special(&raw_stem, rel_dir);
    let (mut season, mut episode) = detect_season_episode(&raw_stem);
    if season.is_none() {
        season = detect_season_from_dir(rel_dir);
    }

    let media_kind = if is_special || season == Some(0) {
        season = Some(0);
        if episode.is_none() {
            episode = special_ep.or(Some(1));
        }
        MediaKind::Special
    } else if is_series_lib || episode.is_some() {
        if season.is_none() && episode.is_some() {
            season = Some(1);
        }
        MediaKind::Series
    } else {
        MediaKind::Movie
    };

    let year = extract_year(&raw_stem)
        .or_else(|| extract_year(rel_dir))
        .or_else(|| extract_year(share_title));

    let title = extract_clean_title(&raw_stem, rel_dir, share_title, media_kind);

    ParsedMediaFile {
        raw_stem,
        extension: ext_lower,
        is_video,
        skip_reason,
        media_kind,
        title,
        year,
        season,
        episode,
        resolution,
        edition,
    }
}

fn split_stem_and_ext(file_name: &str) -> (String, String) {
    match file_name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() && ext.len() <= 8 => {
            (stem.to_owned(), ext.to_owned())
        }
        _ => (file_name.to_owned(), String::new()),
    }
}

fn is_sample_or_trailer(lower_stem: &str) -> bool {
    static SAMPLE_RE: OnceLock<Regex> = OnceLock::new();
    let re = SAMPLE_RE.get_or_init(|| {
        Regex::new(r"(?:^|[\s._\-\[\(])(sample|trailer|teaser|ncop|nced|pv\d*|cm\d*|menu)(?:$|[\s._\-\]\)])")
            .unwrap_or_else(|_| unreachable!())
    });
    re.is_match(lower_stem)
}

fn detect_resolution(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    if lower.contains("2160p") || lower.contains("4k") || lower.contains("uhd") {
        Some("2160p".to_owned())
    } else if lower.contains("1080p") || lower.contains("1080i") {
        Some("1080p".to_owned())
    } else if lower.contains("720p") {
        Some("720p".to_owned())
    } else if lower.contains("480p") {
        Some("480p".to_owned())
    } else {
        None
    }
}

fn detect_edition(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    let mut tags = Vec::new();
    if lower.contains("remux") {
        tags.push("Remux");
    }
    if lower.contains("imax") {
        tags.push("IMAX");
    }
    if lower.contains("director") && lower.contains("cut") {
        tags.push("Director's Cut");
    } else if lower.contains("extended") {
        tags.push("Extended");
    }
    if lower.contains("dovi")
        || lower.contains("dolby.vision")
        || lower.contains("dolby vision")
        || contains_token(&lower, "dv")
    {
        tags.push("DV");
    } else if lower.contains("hdr10+") {
        tags.push("HDR10+");
    } else if lower.contains("hdr") {
        tags.push("HDR");
    }
    if lower.contains("60fps") {
        tags.push("60fps");
    }
    if tags.is_empty() {
        None
    } else {
        Some(tags.join(" "))
    }
}

fn contains_token(lower: &str, token: &str) -> bool {
    lower
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|part| part == token)
}

fn detect_special(stem: &str, rel_dir: &str) -> (Option<u32>, bool) {
    static SP_RE: OnceLock<Regex> = OnceLock::new();
    let re = SP_RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[\s._\-\[\(])(?:S00E(\d{1,3})|(?:OVA|OAD|SP|Special)\s*[-._]?\s*(\d{1,3})?)(?:$|[\s._\-\]\)])")
            .unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = re.captures(stem) {
        let ep = caps
            .get(1)
            .or_else(|| caps.get(2))
            .and_then(|m| m.as_str().parse::<u32>().ok());
        return (ep, true);
    }
    static SP_DIR_RE: OnceLock<Regex> = OnceLock::new();
    let dir_re = SP_DIR_RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[/\\\s._-])(?:season\s*0+|specials)(?:$|[/\\\s._-])")
            .unwrap_or_else(|_| unreachable!())
    });
    if dir_re.is_match(rel_dir) || rel_dir.contains("特典") || rel_dir.contains("特别篇") {
        let (_, ep) = detect_season_episode(stem);
        return (ep, true);
    }
    (None, false)
}

fn detect_season_episode(stem: &str) -> (Option<u32>, Option<u32>) {
    static S_E_RE: OnceLock<Regex> = OnceLock::new();
    static X_RE: OnceLock<Regex> = OnceLock::new();
    static CN_EP_RE: OnceLock<Regex> = OnceLock::new();
    static EP_RE: OnceLock<Regex> = OnceLock::new();
    static BRACKET_EP_RE: OnceLock<Regex> = OnceLock::new();

    // S01E02 / S1E2 / S01.E02
    let s_e_re = S_E_RE.get_or_init(|| {
        Regex::new(r"(?i)\bS(\d{1,2})\s*[-._]?\s*E(\d{1,4})\b").unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = s_e_re.captures(stem) {
        let s = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok());
        let e = caps.get(2).and_then(|m| m.as_str().parse::<u32>().ok());
        return (s, e);
    }

    // 1x02
    let x_re = X_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(\d{1,2})x(\d{1,3})\b").unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = x_re.captures(stem) {
        let s = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok());
        let e = caps.get(2).and_then(|m| m.as_str().parse::<u32>().ok());
        return (s, e);
    }

    // 第02集 / 第2话
    let cn_re = CN_EP_RE.get_or_init(|| {
        Regex::new(r"第\s*(\d{1,4})\s*[集话話期回]").unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = cn_re.captures(stem) {
        let e = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok());
        return (None, e);
    }

    // EP02 / E02
    let ep_re = EP_RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[\s._\-\[\(])(?:EP|E)(\d{1,4})(?:$|[\s._\-\]\)])")
            .unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = ep_re.captures(stem) {
        let e = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok());
        return (None, e);
    }

    // Anime-style `[02]` or ` - 02 ` (avoid years 1900..=2099 and resolutions like 720/1080/2160)
    let bracket_re = BRACKET_EP_RE.get_or_init(|| {
        Regex::new(r"(?:\[|\s-\s)(\d{2,3})(?:v\d)?(?:\]|\s|\(|$)")
            .unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = bracket_re.captures(stem) {
        if let Some(num) = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok())
            && !matches!(num, 480 | 720 | 1080 | 2160)
            && !(1900..=2099).contains(&num)
        {
            return (None, Some(num));
        }
    }

    (None, None)
}

fn detect_season_from_dir(rel_dir: &str) -> Option<u32> {
    static DIR_S_RE: OnceLock<Regex> = OnceLock::new();
    static DIR_CN_S_RE: OnceLock<Regex> = OnceLock::new();
    let re = DIR_S_RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[/\s._\-\[\(])(?:season\s*|S)(\d{1,2})(?:$|[/\s._\-\]\)])")
            .unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = re.captures(rel_dir) {
        return caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok());
    }
    let cn_re = DIR_CN_S_RE.get_or_init(|| {
        Regex::new(r"第\s*(\d{1,2}|[一二三四五六七八九十])\s*季").unwrap_or_else(|_| unreachable!())
    });
    if let Some(caps) = cn_re.captures(rel_dir) {
        let token = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        return token.parse::<u32>().ok().or_else(|| chinese_digit(token));
    }
    None
}

fn chinese_digit(s: &str) -> Option<u32> {
    match s {
        "一" => Some(1),
        "二" => Some(2),
        "三" => Some(3),
        "四" => Some(4),
        "五" => Some(5),
        "六" => Some(6),
        "七" => Some(7),
        "八" => Some(8),
        "九" => Some(9),
        "十" => Some(10),
        _ => None,
    }
}

fn extract_year(text: &str) -> Option<i32> {
    static YEAR_RE: OnceLock<Regex> = OnceLock::new();
    let re = YEAR_RE.get_or_init(|| {
        Regex::new(r"(?:^|[\s._\-\[\(（])((?:19|20)\d{2})(?:$|[\s._\-\]\)）])")
            .unwrap_or_else(|_| unreachable!())
    });
    let mut best = None;
    for caps in re.captures_iter(text) {
        if let Some(y) = caps.get(1).and_then(|m| m.as_str().parse::<i32>().ok())
            && (1900..=2099).contains(&y)
        {
            best = Some(y);
        }
    }
    best
}

fn extract_clean_title(
    stem: &str,
    rel_dir: &str,
    share_title: &str,
    media_kind: MediaKind,
) -> String {
    // For series/specials, a meaningful non-Season parent folder often holds the cleanest show title.
    let dir_candidate = pick_meaningful_dir_segment(rel_dir).map(clean_title_string);
    let stem_candidate = clean_title_string(stem);
    let share_candidate = clean_title_string(share_title);

    if matches!(media_kind, MediaKind::Series | MediaKind::Special) {
        if stem_candidate.len() <= 2 || is_generic_episode_stem(&stem_candidate) {
            if let Some(dir) = dir_candidate.as_deref().filter(|d| !d.is_empty()) {
                return dir.to_owned();
            }
            if !share_candidate.is_empty() {
                return share_candidate;
            }
        }
        if let Some(dir) = dir_candidate
            .as_deref()
            .filter(|d| !d.is_empty() && d.chars().count() >= 2 && !is_generic_container_dir(d))
        {
            // Prefer directory title if stem is very noisy/empty.
            if stem_candidate.is_empty() {
                return dir.to_owned();
            }
        }
    }

    if !stem_candidate.is_empty() && !is_generic_episode_stem(&stem_candidate) {
        return stem_candidate;
    }
    if let Some(dir) = dir_candidate.as_deref().filter(|d| !d.is_empty()) {
        return dir.to_owned();
    }
    if !share_candidate.is_empty() {
        return share_candidate;
    }
    stem.trim().to_owned()
}

fn pick_meaningful_dir_segment(rel_dir: &str) -> Option<&str> {
    static SEASON_ONLY_RE: OnceLock<Regex> = OnceLock::new();
    let season_re = SEASON_ONLY_RE.get_or_init(|| {
        Regex::new(r"(?i)^(?:season\s*\d+|s\d{1,2}|第\s*(?:\d{1,2}|[一二三四五六七八九十])\s*季|specials?|ova|sp|特典|特别篇)$")
            .unwrap_or_else(|_| unreachable!())
    });
    for seg in rel_dir.split('/').rev() {
        let trimmed = seg.trim();
        if trimmed.is_empty() || season_re.is_match(trimmed) || is_generic_container_dir(trimmed) {
            continue;
        }
        return Some(trimmed);
    }
    None
}

fn is_generic_container_dir(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "video"
            | "videos"
            | "movies"
            | "movie"
            | "tv"
            | "series"
            | "bdmv"
            | "stream"
            | "4k"
            | "1080p"
    )
}

fn is_generic_episode_stem(stem: &str) -> bool {
    static GENERIC_RE: OnceLock<Regex> = OnceLock::new();
    let re = GENERIC_RE.get_or_init(|| {
        Regex::new(r"(?i)^(?:s\d{1,2}e\d{1,4}|ep?\d{1,4}|\d{1,4}|第\d+集)$")
            .unwrap_or_else(|_| unreachable!())
    });
    re.is_match(stem.trim())
}

fn clean_title_string(raw: &str) -> String {
    static CUT_RE: OnceLock<Regex> = OnceLock::new();
    static BRACKET_TAG_RE: OnceLock<Regex> = OnceLock::new();

    // Strip leading fansub/release group brackets like `[SubGroup]`
    let mut s = raw.trim().to_owned();
    let bracket_re = BRACKET_TAG_RE.get_or_init(|| {
        Regex::new(r"^(?:\[[^\]]{1,40}\]\s*|【[^】]{1,40}】\s*)+")
            .unwrap_or_else(|_| unreachable!())
    });
    s = bracket_re.replace(&s, "").into_owned();

    // Truncate at season/episode marker, year, or release technical tags.
    let cut_re = CUT_RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:[\s._\-\[\(（]+(?:S\d{1,2}E\d{1,4}|S\d{1,2}|EP?\d{1,4}|(?:19|20)\d{2}|2160p|1080[pi]|720p|480p|4K|UHD|BluRay|BDRip|WEB-?DL|WEBRip|HDTV|Remux|x264|x265|H\.?264|H\.?265|HEVC|AVC|AAC|DTS|Atmos|TrueHD|FLAC|DV|HDR10?\+?|IMAX|第\s*\d+\s*[集话話季]).*)$",
        )
        .unwrap_or_else(|_| unreachable!())
    });
    s = cut_re.replace(&s, "").into_owned();

    // Replace dots/underscores with spaces and collapse whitespace.
    let normalized = s
        .replace(['.', '_'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    normalized
        .trim_matches(|c: char| {
            matches!(
                c,
                '-' | '—' | '–' | ' ' | '[' | ']' | '(' | ')' | '（' | '）'
            )
        })
        .trim()
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_movie_filename_with_year_resolution_and_edition() {
        let exts = default_video_extensions();
        let parsed = parse_share_media_file(
            "Dune.Part.Two.2024.2160p.WEB-DL.DV.HDR.Remux.mkv",
            "",
            "沙丘2 4K",
            45_000_000_000,
            "MOVIE",
            &exts,
            50,
        );
        assert!(parsed.is_video);
        assert!(parsed.skip_reason.is_none());
        assert_eq!(parsed.media_kind, MediaKind::Movie);
        assert_eq!(parsed.title, "Dune Part Two");
        assert_eq!(parsed.year, Some(2024));
        assert_eq!(parsed.resolution.as_deref(), Some("2160p"));
        assert_eq!(parsed.edition.as_deref(), Some("Remux DV"));
    }

    #[test]
    fn parses_series_episode_with_chinese_and_parent_dir_fallback() {
        let exts = default_video_extensions();
        let parsed = parse_share_media_file(
            "E03.1080p.WEB-DL.mkv",
            "三体 (2023)/Season 01",
            "三体全集",
            2_000_000_000,
            "SERIES",
            &exts,
            50,
        );
        assert_eq!(parsed.media_kind, MediaKind::Series);
        assert_eq!(parsed.title, "三体");
        assert_eq!(parsed.year, Some(2023));
        assert_eq!(parsed.season, Some(1));
        assert_eq!(parsed.episode, Some(3));
    }

    #[test]
    fn skips_non_video_small_files_and_samples() {
        let exts = default_video_extensions();
        let sub = parse_share_media_file("movie.ass", "", "", 50_000, "MOVIE", &exts, 50);
        assert!(!sub.is_video);
        assert!(sub.skip_reason.is_some());

        let small = parse_share_media_file("clip.mp4", "", "", 5_000_000, "MOVIE", &exts, 50);
        assert!(small.is_video);
        assert!(small.skip_reason.is_some());

        let sample = parse_share_media_file(
            "Movie.2024.Sample.1080p.mkv",
            "",
            "",
            200_000_000,
            "MOVIE",
            &exts,
            50,
        );
        assert!(sample.skip_reason.is_some());
    }

    #[test]
    fn parses_special_ova_as_season_zero() {
        let exts = default_video_extensions();
        let sp = parse_share_media_file(
            "[Sub] Frieren - OVA 02 [1080p].mkv",
            "葬送的芙莉莲 (2023)/Specials",
            "",
            1_200_000_000,
            "SERIES",
            &exts,
            50,
        );
        assert_eq!(sp.media_kind, MediaKind::Special);
        assert_eq!(sp.season, Some(0));
        assert_eq!(sp.episode, Some(2));
    }
}
