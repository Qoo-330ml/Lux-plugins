//! Naming template renderer and path sanitizer for Lux STRM relative paths.

use serde::{Deserialize, Serialize};

use super::{
    host_client::HostOrganizerNamingConfigResult,
    parser::{MediaKind, default_video_extensions},
};

pub const DEFAULT_MOVIE_TEMPLATE: &str =
    "{title} ({year}) [tmdbid={tmdb_id}]/{title} ({year}){edition_tag}.strm";
pub const DEFAULT_SERIES_TEMPLATE: &str = "{title} ({year}) [tmdbid={tmdb_id}]/Season {season:02}/{title} - S{season:02}E{episode:02}{edition_tag}.strm";
pub const DEFAULT_SPECIAL_TEMPLATE: &str =
    "{title} ({year}) [tmdbid={tmdb_id}]/Season 00/{title} - S00E{episode:02}{edition_tag}.strm";
pub const DEFAULT_FALLBACK_TEMPLATE: &str = "待整理/{share_title}/{rel_dir}/{raw_stem}.strm";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NamingTemplates {
    #[serde(default = "default_movie_template")]
    pub movie: String,
    #[serde(default = "default_series_template")]
    pub series: String,
    #[serde(default = "default_special_template")]
    pub special: String,
    #[serde(default = "default_fallback_template")]
    pub fallback: String,
    #[serde(default = "default_video_extensions")]
    pub video_extensions: Vec<String>,
    #[serde(default = "default_min_size_mb")]
    pub min_size_mb: u64,
    #[serde(default = "default_language")]
    pub language: String,
}

impl Default for NamingTemplates {
    fn default() -> Self {
        Self {
            movie: default_movie_template(),
            series: default_series_template(),
            special: default_special_template(),
            fallback: default_fallback_template(),
            video_extensions: default_video_extensions(),
            min_size_mb: default_min_size_mb(),
            language: default_language(),
        }
    }
}

impl NamingTemplates {
    /// Overlays Hexgate's host organizer movie/tv templates and language on top of this plugin's
    /// special/fallback/filter settings (ADR-060).
    pub fn merge_with_host(&self, host: &HostOrganizerNamingConfigResult) -> Self {
        let mut merged = self.clone();
        if !host.movie_template.trim().is_empty() {
            merged.movie = adapt_host_template_to_strm(&host.movie_template);
        }
        if !host.tv_template.trim().is_empty() {
            merged.series = adapt_host_template_to_strm(&host.tv_template);
        }
        if !host.language.trim().is_empty() {
            merged.language = host.language.trim().to_owned();
        }
        merged
    }
}

/// Adapts a Hexgate organizer media template (e.g. `{title} ({year})/{title} ({year}){ext}`)
/// into a `.strm` template compatible with `render_pattern`.
pub fn adapt_host_template_to_strm(raw: &str) -> String {
    let mut s = raw.trim().to_owned();
    if s.is_empty() {
        return s;
    }
    s = s
        .replace(".{ext}", ".strm")
        .replace("{ext}", ".strm")
        .replace("{quality}", "{resolution}");
    for unsupported in [
        "{episode_end:02}",
        "{episode_end}",
        "{audio_codec}",
        "{video_codec}",
        "{codec}",
        "{source}",
        "{release_type}",
        "{hdr}",
        "{effect}",
        "{audio_channels}",
        "{audio_language}",
        "{subtitle}",
        "{release_group}",
        "{color_depth}",
        "{frame_rate}",
        "{part}",
        "{custom}",
    ] {
        s = s.replace(unsupported, "");
    }
    // Collapse redundant spaces/empty wrappers left behind by stripped Hexgate-only tokens.
    let collapsed_segments: Vec<String> = s
        .replace('\\', "/")
        .split('/')
        .map(|seg| {
            let cleaned = seg
                .replace("[]", "")
                .replace("()", "")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .replace(" ]", "]")
                .replace("[ ", "[")
                .replace(" )", ")")
                .replace("( ", "(");
            cleaned.trim().to_owned()
        })
        .filter(|seg| !seg.is_empty())
        .collect();
    let mut out = collapsed_segments.join("/");
    if !out.to_ascii_lowercase().ends_with(".strm") {
        out.push_str(".strm");
    }
    out
}

fn default_movie_template() -> String {
    DEFAULT_MOVIE_TEMPLATE.to_owned()
}
fn default_series_template() -> String {
    DEFAULT_SERIES_TEMPLATE.to_owned()
}
fn default_special_template() -> String {
    DEFAULT_SPECIAL_TEMPLATE.to_owned()
}
fn default_fallback_template() -> String {
    DEFAULT_FALLBACK_TEMPLATE.to_owned()
}
fn default_min_size_mb() -> u64 {
    50
}
fn default_language() -> String {
    "zh-CN".to_owned()
}

#[derive(Clone, Debug, Default)]
pub struct TemplateContext {
    pub media_kind: Option<MediaKind>,
    pub title: String,
    pub original_title: Option<String>,
    pub year: Option<i32>,
    pub tmdb_id: Option<String>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub resolution: Option<String>,
    pub edition: Option<String>,
    pub raw_stem: String,
    pub share_title: String,
    pub rel_dir: String,
    pub use_fallback: bool,
}

/// Renders a safe Lux library-relative `.strm` path using the configured naming templates.
pub fn render_strm_relative_path(
    templates: &NamingTemplates,
    ctx: &TemplateContext,
) -> Result<String, String> {
    let pattern = if ctx.use_fallback {
        templates.fallback.as_str()
    } else {
        match ctx.media_kind.unwrap_or(MediaKind::Movie) {
            MediaKind::Movie => templates.movie.as_str(),
            MediaKind::Series => templates.series.as_str(),
            MediaKind::Special => templates.special.as_str(),
        }
    };
    render_pattern(pattern, ctx)
}

pub fn render_pattern(pattern: &str, ctx: &TemplateContext) -> Result<String, String> {
    let title = sanitize_segment(&ctx.title);
    let original_title = ctx
        .original_title
        .as_deref()
        .map(sanitize_segment)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| title.clone());
    let year = ctx.year.map(|y| y.to_string()).unwrap_or_default();
    let tmdb_id = ctx
        .tmdb_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'))
        .unwrap_or("")
        .to_owned();
    let season_num = ctx.season.unwrap_or(1);
    let episode_num = ctx.episode.unwrap_or(1);
    let season = season_num.to_string();
    let season_02 = format!("{season_num:02}");
    let episode = episode_num.to_string();
    let episode_02 = format!("{episode_num:02}");
    let resolution = ctx
        .resolution
        .as_deref()
        .map(sanitize_segment)
        .unwrap_or_default();
    let edition_text = build_edition_text(ctx.resolution.as_deref(), ctx.edition.as_deref());
    let edition_tag = if edition_text.is_empty() {
        String::new()
    } else {
        format!(" - [{edition_text}]")
    };
    let raw_stem = sanitize_segment(&ctx.raw_stem);
    let share_title = {
        let s = sanitize_segment(&ctx.share_title);
        if s.is_empty() {
            "未命名分享".to_owned()
        } else {
            s
        }
    };
    let rel_dir = sanitize_rel_dir(&ctx.rel_dir);

    let mut rendered = pattern
        .replace("{title}", &title)
        .replace("{original_title}", &original_title)
        .replace("{year}", &year)
        .replace("{tmdb_id}", &tmdb_id)
        .replace("{season:02}", &season_02)
        .replace("{season}", &season)
        .replace("{episode:02}", &episode_02)
        .replace("{episode}", &episode)
        .replace("{resolution}", &resolution)
        .replace("{edition_tag}", &edition_tag)
        .replace("{edition}", &edition_text)
        .replace("{raw_stem}", &raw_stem)
        .replace("{share_title}", &share_title)
        .replace("{rel_dir}", &rel_dir);

    // Clean up empty optional metadata brackets (e.g. ` ()` or ` [tmdbid=]`).
    rendered = rendered
        .replace(" [tmdbid=]", "")
        .replace("[tmdbid=]", "")
        .replace(" ()", "")
        .replace("()", "")
        .replace(" []", "")
        .replace("[]", "");

    normalize_relative_strm_path(&rendered)
}

fn build_edition_text(resolution: Option<&str>, edition: Option<&str>) -> String {
    let mut parts = Vec::new();
    if let Some(res) = resolution.map(sanitize_segment).filter(|s| !s.is_empty()) {
        parts.push(res);
    }
    if let Some(ed) = edition.map(sanitize_segment).filter(|s| !s.is_empty()) {
        for word in ed.split_whitespace() {
            if !parts.iter().any(|p| p.eq_ignore_ascii_case(word)) {
                parts.push(word.to_owned());
            }
        }
    }
    parts.join(" ")
}

/// Sanitizes a single path segment (no slashes, illegal Windows/POSIX chars, or control chars).
pub fn sanitize_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_control() || matches!(ch, '/' | '\\' | '<' | '>' | ':' | '"' | '|' | '?' | '*') {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    let collapsed = out.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.trim_matches(['.', ' ']).to_owned()
}

fn sanitize_rel_dir(rel_dir: &str) -> String {
    rel_dir
        .split(['/', '\\'])
        .map(sanitize_segment)
        .filter(|seg| !seg.is_empty() && seg != "." && seg != "..")
        .collect::<Vec<_>>()
        .join("/")
}

/// Normalizes and validates a library-relative `.strm` path, blocking traversal and ensuring `.strm`.
pub fn normalize_relative_strm_path(raw: &str) -> Result<String, String> {
    let mut segments = Vec::new();
    for part in raw.replace('\\', "/").split('/') {
        let trimmed = part.trim();
        if trimmed.is_empty() || trimmed == "." {
            continue;
        }
        if trimmed == ".." {
            return Err("路径不允许包含上级目录跳转 (..)".to_owned());
        }
        let cleaned = sanitize_segment(trimmed);
        if cleaned.is_empty() {
            continue;
        }
        segments.push(cleaned);
    }
    if segments.is_empty() {
        return Err("生成的 STRM 路径为空".to_owned());
    }
    let last_idx = segments.len() - 1;
    let last = &mut segments[last_idx];
    if !last.to_ascii_lowercase().ends_with(".strm") {
        last.push_str(".strm");
    } else if last.len() == 5 {
        return Err("生成的 STRM 文件名为空".to_owned());
    }
    // Strip trailing space/dot before `.strm`
    if let Some(stem) = last.strip_suffix(".strm") {
        let clean_stem = stem.trim_end_matches([' ', '.', '-']).trim();
        if clean_stem.is_empty() {
            return Err("生成的 STRM 文件名为空".to_owned());
        }
        *last = format!("{clean_stem}.strm");
    }
    Ok(segments.join("/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_default_movie_and_series_templates() {
        let templates = NamingTemplates::default();
        let movie = render_strm_relative_path(
            &templates,
            &TemplateContext {
                media_kind: Some(MediaKind::Movie),
                title: "沙丘2".to_owned(),
                year: Some(2024),
                tmdb_id: Some("693134".to_owned()),
                resolution: Some("2160p".to_owned()),
                edition: Some("DV".to_owned()),
                raw_stem: "Dune.2".to_owned(),
                ..Default::default()
            },
        )
        .expect("movie render");
        assert_eq!(
            movie,
            "沙丘2 (2024) [tmdbid=693134]/沙丘2 (2024) - [2160p DV].strm"
        );

        let ep = render_strm_relative_path(
            &templates,
            &TemplateContext {
                media_kind: Some(MediaKind::Series),
                title: "三体".to_owned(),
                year: Some(2023),
                tmdb_id: Some("108296".to_owned()),
                season: Some(1),
                episode: Some(3),
                resolution: Some("1080p".to_owned()),
                ..Default::default()
            },
        )
        .expect("series render");
        assert_eq!(
            ep,
            "三体 (2023) [tmdbid=108296]/Season 01/三体 - S01E03 - [1080p].strm"
        );
    }

    #[test]
    fn cleans_empty_brackets_and_sanitizes_illegal_chars() {
        let templates = NamingTemplates::default();
        let movie = render_strm_relative_path(
            &templates,
            &TemplateContext {
                media_kind: Some(MediaKind::Movie),
                title: "Mission: Impossible / Reckoning?".to_owned(),
                year: None,
                tmdb_id: None,
                ..Default::default()
            },
        )
        .expect("movie render without year/tmdb");
        assert_eq!(
            movie,
            "Mission Impossible Reckoning/Mission Impossible Reckoning.strm"
        );
    }

    #[test]
    fn rejects_path_traversal_and_renders_fallback_cleanly() {
        let templates = NamingTemplates::default();
        assert!(normalize_relative_strm_path("../evil/a.strm").is_err());

        let fb = render_strm_relative_path(
            &templates,
            &TemplateContext {
                use_fallback: true,
                share_title: "合集分享".to_owned(),
                rel_dir: "DirA/SubB".to_owned(),
                raw_stem: "RawVideo01".to_owned(),
                ..Default::default()
            },
        )
        .expect("fallback render");
        assert_eq!(fb, "待整理/合集分享/DirA/SubB/RawVideo01.strm");
    }

    #[test]
    fn adapts_host_hexgate_templates_to_strm_and_merges() {
        let host = HostOrganizerNamingConfigResult {
            available: true,
            movie_template: "{title} ({year})/{title} ({year}) [{quality} {codec}]{ext}".to_owned(),
            tv_template:
                "{title} ({year})/Season {season}/{title} - S{season:02}E{episode:02}{ext}"
                    .to_owned(),
            language: "zh-CN".to_owned(),
            region: "CN".to_owned(),
        };
        let merged = NamingTemplates::default().merge_with_host(&host);
        assert_eq!(
            merged.movie,
            "{title} ({year})/{title} ({year}) [{resolution}].strm"
        );
        assert_eq!(
            merged.series,
            "{title} ({year})/Season {season}/{title} - S{season:02}E{episode:02}.strm"
        );
        let rendered_tv = render_strm_relative_path(
            &merged,
            &TemplateContext {
                media_kind: Some(MediaKind::Series),
                title: "三体".to_owned(),
                year: Some(2023),
                season: Some(1),
                episode: Some(2),
                ..Default::default()
            },
        )
        .expect("render host tv");
        assert_eq!(rendered_tv, "三体 (2023)/Season 1/三体 - S01E02.strm");
    }
}
