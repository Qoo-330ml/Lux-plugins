use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Declarative crop hint wire-compatible with Lux `ImageCropSpec`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum CropSpec {
    RightHalf,
    LeftHalf,
    Rect {
        x: f64,
        y: f64,
        width: f64,
        height: f64,
    },
}

impl CropSpec {
    /// Computes the `(x, y, width, height)` pixel crop region for an image of size
    /// `(width, height)`, returning `None` when the image already fits or the region
    /// is degenerate. Matches `lux_plugin_protocol::ImageCropSpec::compute_region`.
    pub fn compute_region(&self, width: u32, height: u32) -> Option<(u32, u32, u32, u32)> {
        if width == 0 || height == 0 {
            return None;
        }
        match self {
            Self::RightHalf => {
                if width <= height {
                    return None;
                }
                let crop_w = ((width as f64) * 0.472).round() as u32;
                let crop_w = crop_w.clamp(1, width);
                if crop_w < 16 {
                    return None;
                }
                let x = width.saturating_sub(crop_w);
                Some((x, 0, crop_w, height))
            }
            Self::LeftHalf => {
                if width <= height {
                    return None;
                }
                let crop_w = ((width as f64) * 0.472).round() as u32;
                let crop_w = crop_w.clamp(1, width);
                if crop_w < 16 {
                    return None;
                }
                Some((0, 0, crop_w, height))
            }
            Self::Rect {
                x,
                y,
                width: rw,
                height: rh,
            } => {
                if !x.is_finite()
                    || !y.is_finite()
                    || !rw.is_finite()
                    || !rh.is_finite()
                    || *x < 0.0
                    || *y < 0.0
                    || *rw <= 0.0
                    || *rh <= 0.0
                    || *x + *rw > 1.0001
                    || *y + *rh > 1.0001
                {
                    return None;
                }
                let px = ((*x) * (width as f64)).round() as u32;
                let py = ((*y) * (height as f64)).round() as u32;
                let pw = ((*rw) * (width as f64)).round() as u32;
                let ph = ((*rh) * (height as f64)).round() as u32;
                let px = px.min(width.saturating_sub(1));
                let py = py.min(height.saturating_sub(1));
                let pw = pw.min(width.saturating_sub(px));
                let ph = ph.min(height.saturating_sub(py));
                if pw < 16 || ph < 16 {
                    return None;
                }
                Some((px, py, pw, ph))
            }
        }
    }
}

use crate::application::jav::{
    code_parser::ParsedCode,
    config::PluginConfig,
    genres::{normalize_actor_name, normalize_genres},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceTier {
    TierA,
    TierB,
    TierC,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceId {
    // Tier A: Official APIs & non-Cloudflare official/lightweight sources
    JavBus,
    Dmm,
    AvBase,
    Jav321,
    MgStage,
    Fc2Official,
    OnePondo,
    TenMusume,
    Pacopacomama,
    Caribbeancom,
    CaribbeancomPr,
    Heyzo,
    Tpdb,
    StashDb,
    // Tier B: Optional cookie-gated / domestic enhancement sources
    Fc2Cmadb,
    Madouqu,
    XChina,
    // Tier C: Strong anti-bot/Cloudflare sources (disabled by default; standard HTTP only)
    JavDb,
    MissAv,
    JavLibrary,
    SevenMmTv,
    Fc2Hub,
}

impl SourceId {
    pub const fn as_key(self) -> &'static str {
        match self {
            Self::JavBus => "javbus",
            Self::Dmm => "dmm",
            Self::AvBase => "avbase",
            Self::Jav321 => "jav321",
            Self::MgStage => "mgstage",
            Self::Fc2Official => "fc2",
            Self::OnePondo => "1pondo",
            Self::TenMusume => "10musume",
            Self::Pacopacomama => "pacopacomama",
            Self::Caribbeancom => "caribbeancom",
            Self::CaribbeancomPr => "caribbeancompr",
            Self::Heyzo => "heyzo",
            Self::Tpdb => "tpdb",
            Self::StashDb => "stashdb",
            Self::Fc2Cmadb => "fc2cmadb",
            Self::Madouqu => "madouqu",
            Self::XChina => "xchina",
            Self::JavDb => "javdb",
            Self::MissAv => "missav",
            Self::JavLibrary => "javlibrary",
            Self::SevenMmTv => "7mmtv",
            Self::Fc2Hub => "fc2hub",
        }
    }

    pub fn parse_key(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "javbus" => Some(Self::JavBus),
            "dmm" | "dmm_api" | "fanza" => Some(Self::Dmm),
            "avbase" => Some(Self::AvBase),
            "jav321" => Some(Self::Jav321),
            "mgstage" | "mgs" => Some(Self::MgStage),
            "fc2" | "fc2_official" => Some(Self::Fc2Official),
            "1pondo" | "onepondo" => Some(Self::OnePondo),
            "10musume" | "tenmusume" => Some(Self::TenMusume),
            "pacopacomama" | "paco" => Some(Self::Pacopacomama),
            "caribbeancom" | "carib" => Some(Self::Caribbeancom),
            "caribbeancompr" | "caribpr" => Some(Self::CaribbeancomPr),
            "heyzo" => Some(Self::Heyzo),
            "tpdb" | "theporndb" => Some(Self::Tpdb),
            "stashdb" => Some(Self::StashDb),
            "fc2cmadb" => Some(Self::Fc2Cmadb),
            "madouqu" | "madou" => Some(Self::Madouqu),
            "xchina" => Some(Self::XChina),
            "javdb" => Some(Self::JavDb),
            "missav" => Some(Self::MissAv),
            "javlibrary" | "javlib" => Some(Self::JavLibrary),
            "7mmtv" | "sevenmmtv" => Some(Self::SevenMmTv),
            "fc2hub" => Some(Self::Fc2Hub),
            _ => None,
        }
    }

    pub const fn tier(self) -> SourceTier {
        match self {
            Self::JavBus
            | Self::Dmm
            | Self::AvBase
            | Self::Jav321
            | Self::MgStage
            | Self::Fc2Official
            | Self::OnePondo
            | Self::TenMusume
            | Self::Pacopacomama
            | Self::Caribbeancom
            | Self::CaribbeancomPr
            | Self::Heyzo
            | Self::Tpdb
            | Self::StashDb => SourceTier::TierA,
            Self::Fc2Cmadb | Self::Madouqu | Self::XChina => SourceTier::TierB,
            Self::JavDb | Self::MissAv | Self::JavLibrary | Self::SevenMmTv | Self::Fc2Hub => {
                SourceTier::TierC
            }
        }
    }

    pub const fn is_tier_c(self) -> bool {
        matches!(self.tier(), SourceTier::TierC)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct JavActor {
    pub id: String,
    pub name: String,
    pub profile_url: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct JavRecord {
    pub code: String,
    pub source: Option<SourceId>,
    pub sources_used: Vec<SourceId>,
    pub title: Option<String>,
    pub original_title: Option<String>,
    pub overview: Option<String>,
    pub premiere_date: Option<String>,
    pub production_year: Option<i32>,
    pub runtime_minutes: Option<i32>,
    pub rating: Option<f64>,
    pub votes: Option<i64>,
    pub director: Option<String>,
    pub studio: Option<String>,
    pub label: Option<String>,
    pub series: Option<String>,
    pub original_language: Option<String>,
    pub country: Option<String>,
    pub genres: Vec<String>,
    pub actors: Vec<JavActor>,
    /// Full landscape cover / jacket URL (used for Backdrop and right-half cropped Primary).
    pub cover_url: Option<String>,
    /// Explicit portrait poster URL (e.g. verified Amazon JP HD poster, MGStage portrait, TPDB poster).
    pub poster_url: Option<String>,
    /// Whether `poster_url` is already a vertical portrait image (no host crop needed).
    pub poster_is_portrait: bool,
    /// Sample screenshots / extra fanart stills.
    pub sample_images: Vec<String>,
    pub trailer_url: Option<String>,
    pub website: Option<String>,
    pub external_ids: BTreeMap<String, String>,
}

impl JavRecord {
    pub fn has_core_fields(&self) -> bool {
        self.title.as_deref().is_some_and(|s| !s.trim().is_empty())
            && self.premiere_date.is_some()
            && !self.actors.is_empty()
            && self.cover_url.is_some()
            && self.studio.is_some()
            && !self.genres.is_empty()
    }

    pub fn is_meaningful(&self) -> bool {
        self.title.as_deref().is_some_and(|s| !s.trim().is_empty())
            || self.cover_url.is_some()
            || self.poster_url.is_some()
    }

    pub fn has_any_metadata(&self) -> bool {
        self.is_meaningful()
            || self.overview.is_some()
            || !self.actors.is_empty()
            || !self.genres.is_empty()
            || self.premiere_date.is_some()
            || self.studio.is_some()
    }
}

/// Merges multiple source records in priority order (first non-empty wins for scalar fields,
/// union/dedup for genres, actors, images, and external IDs).
pub fn merge_records(canonical_code: &str, records: &[JavRecord]) -> Option<JavRecord> {
    if records.is_empty() {
        return None;
    }
    let mut merged = JavRecord {
        code: canonical_code.to_owned(),
        ..JavRecord::default()
    };
    let mut genre_set = BTreeSet::new();
    let mut sample_set = BTreeSet::new();
    let mut actor_index: BTreeMap<String, usize> = BTreeMap::new();

    for rec in records {
        if let Some(src) = rec.source
            && !merged.sources_used.contains(&src)
        {
            merged.sources_used.push(src);
        }
        if merged.source.is_none() {
            merged.source = rec.source;
        }
        fill_opt(&mut merged.title, &rec.title);
        fill_opt(&mut merged.original_title, &rec.original_title);
        // Prefer longer non-empty overview when merging
        if let Some(ov) = clean_text(rec.overview.as_deref())
            && merged
                .overview
                .as_deref()
                .is_none_or(|cur| ov.chars().count() > cur.chars().count() + 12)
        {
            merged.overview = Some(ov);
        }
        fill_opt(&mut merged.premiere_date, &rec.premiere_date);
        if merged.production_year.is_none() {
            merged.production_year = rec.production_year.or_else(|| {
                rec.premiere_date
                    .as_deref()
                    .and_then(|d| d.get(0..4))
                    .and_then(|y| y.parse::<i32>().ok())
            });
        }
        if merged.runtime_minutes.is_none() {
            merged.runtime_minutes = rec.runtime_minutes.filter(|m| *m > 0);
        }
        if merged.rating.is_none() {
            merged.rating = rec.rating.filter(|r| r.is_finite() && *r > 0.0);
        }
        if merged.votes.is_none() {
            merged.votes = rec.votes.filter(|v| *v > 0);
        }
        fill_opt(&mut merged.director, &rec.director);
        fill_opt(&mut merged.studio, &rec.studio);
        fill_opt(&mut merged.label, &rec.label);
        fill_opt(&mut merged.series, &rec.series);
        fill_opt(&mut merged.original_language, &rec.original_language);
        fill_opt(&mut merged.country, &rec.country);
        fill_opt(&mut merged.cover_url, &rec.cover_url);
        if let Some(poster) = clean_url(rec.poster_url.as_deref())
            && (merged.poster_url.is_none()
                || (rec.poster_is_portrait && !merged.poster_is_portrait))
        {
            merged.poster_url = Some(poster);
            merged.poster_is_portrait = rec.poster_is_portrait;
        }
        fill_opt(&mut merged.trailer_url, &rec.trailer_url);
        fill_opt(&mut merged.website, &rec.website);

        for genre in &rec.genres {
            let trimmed = genre.trim();
            if !trimmed.is_empty() && genre_set.insert(trimmed.to_ascii_lowercase()) {
                merged.genres.push(trimmed.to_owned());
            }
        }
        for sample in &rec.sample_images {
            if let Some(url) = clean_url(Some(sample.as_str()))
                && sample_set.insert(url.clone())
            {
                merged.sample_images.push(url);
            }
        }
        for actor in &rec.actors {
            let name = normalize_actor_name(&actor.name);
            if name.is_empty() {
                continue;
            }
            let key = name.to_ascii_lowercase();
            if let Some(&idx) = actor_index.get(&key) {
                if merged.actors[idx].profile_url.is_none()
                    && let Some(profile) = clean_url(actor.profile_url.as_deref())
                {
                    merged.actors[idx].profile_url = Some(profile);
                }
            } else {
                let id = if actor.id.trim().is_empty() {
                    format!("jav-actor-{}", stable_slug(&name))
                } else {
                    actor.id.trim().to_owned()
                };
                actor_index.insert(key, merged.actors.len());
                merged.actors.push(JavActor {
                    id,
                    name,
                    profile_url: clean_url(actor.profile_url.as_deref()),
                });
            }
        }
        for (k, v) in &rec.external_ids {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            if !key.is_empty() && !val.is_empty() {
                merged
                    .external_ids
                    .entry(key)
                    .or_insert_with(|| val.to_owned());
            }
        }
    }

    if merged.production_year.is_none() {
        merged.production_year = merged
            .premiere_date
            .as_deref()
            .and_then(|d| d.get(0..4))
            .and_then(|y| y.parse::<i32>().ok());
    }
    if merged.original_title.is_none() {
        merged.original_title = merged.title.clone();
    }
    merged
        .external_ids
        .insert("jav".to_owned(), merged.code.clone());
    if merged.is_meaningful() {
        Some(merged)
    } else {
        None
    }
}

pub fn format_display_title(record: &JavRecord, config: &PluginConfig) -> String {
    let raw_title = record
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&record.code);
    // Avoid duplicating the catalog code if the source title already starts with it.
    let stripped_title = strip_leading_code(raw_title, &record.code);
    match config.title_format.as_str() {
        "title_only" => {
            if stripped_title.is_empty() {
                record.code.clone()
            } else {
                stripped_title.to_owned()
            }
        }
        "code_actor_title" => {
            let actors = record
                .actors
                .iter()
                .take(2)
                .map(|a| a.name.as_str())
                .collect::<Vec<_>>()
                .join(" ");
            match (actors.is_empty(), stripped_title.is_empty()) {
                (true, true) => record.code.clone(),
                (true, false) => format!("{} {stripped_title}", record.code),
                (false, true) => format!("{} {actors}", record.code),
                (false, false) => format!("{} {actors} {stripped_title}", record.code),
            }
        }
        _ => {
            if stripped_title.is_empty() {
                record.code.clone()
            } else {
                format!("{} {stripped_title}", record.code)
            }
        }
    }
}

pub fn record_to_search_result(
    record: &JavRecord,
    parsed: Option<&ParsedCode>,
    config: &PluginConfig,
) -> Value {
    let exact_match = parsed.is_some_and(|p| p.canonical.eq_ignore_ascii_case(&record.code));
    let poster = record.poster_url.as_deref().or(record.cover_url.as_deref());
    let backdrop = record.cover_url.as_deref().or(record.poster_url.as_deref());
    json!({
        "Type": "Movie",
        "Name": format_display_title(record, config),
        "OriginalTitle": record.original_title.as_deref().or(record.title.as_deref()).unwrap_or(&record.code),
        "ProductionYear": record.production_year,
        "PremiereDate": record.premiere_date,
        "OriginalLanguage": record.original_language.as_deref().unwrap_or("ja"),
        "Overview": record.overview,
        "SearchProviderName": "jav",
        "ImageUrl": poster,
        "BackdropImageUrl": backdrop,
        "ProviderIds": record.external_ids,
        "ExactMatch": exact_match,
    })
}

pub fn record_to_metadata_json(
    record: &JavRecord,
    config: &PluginConfig,
    request_lang: Option<&str>,
) -> Value {
    let zh_cn = config.prefer_zh_cn(request_lang);
    let genres = normalize_genres(&record.genres, zh_cn);
    let mut studios = Vec::new();
    if let Some(studio) = clean_text(record.studio.as_deref()) {
        studios.push(studio);
    }
    if let Some(label) = clean_text(record.label.as_deref())
        && !studios.iter().any(|s| s.eq_ignore_ascii_case(&label))
    {
        studios.push(label);
    }
    let countries = vec![record.country.clone().unwrap_or_else(|| "JP".to_owned())];
    let poster = record.poster_url.as_deref().or(record.cover_url.as_deref());
    let backdrop = record.cover_url.as_deref().or(record.poster_url.as_deref());

    json!({
        "Type": "Movie",
        "Name": format_display_title(record, config),
        "OriginalTitle": record.original_title.as_deref().or(record.title.as_deref()).unwrap_or(&record.code),
        "Overview": record.overview,
        "ProductionYear": record.production_year,
        "PremiereDate": record.premiere_date,
        "Runtime": record.runtime_minutes,
        "Rating": record.rating,
        "Votes": record.votes,
        "OfficialRating": "NC-17",
        "OriginalLanguage": record.original_language.as_deref().unwrap_or("ja"),
        "SetName": record.series,
        "Website": record.website,
        "PosterUrl": poster,
        "BackdropUrl": backdrop,
        "Genres": genres,
        "Countries": countries,
        "Studios": studios,
        "ProviderIds": record.external_ids,
    })
}

pub fn record_to_images_json(record: &JavRecord) -> Value {
    let mut images = Vec::new();
    let lang = record.original_language.as_deref().unwrap_or("ja");

    // 1. Primary portrait poster:
    //    - If we have an explicit verified portrait poster (e.g. Amazon JP HD or portrait source), use it uncropped.
    //    - Otherwise use the full jacket cover URL with declarative `right_half` crop handled safely by Lux host.
    if let Some(poster) = record.poster_url.as_deref() {
        let crop = (!record.poster_is_portrait).then_some(CropSpec::RightHalf);
        images.push(image_entry("Primary", poster, lang, crop));
    } else if let Some(cover) = record.cover_url.as_deref() {
        images.push(image_entry(
            "Primary",
            cover,
            lang,
            Some(CropSpec::RightHalf),
        ));
    }

    // Also include cropped jacket as fallback Primary if we had an explicit portrait poster
    // and cover_url is different.
    if record.poster_url.is_some()
        && let Some(cover) = record.cover_url.as_deref()
        && record.poster_url.as_deref() != Some(cover)
    {
        images.push(image_entry(
            "Primary",
            cover,
            lang,
            Some(CropSpec::RightHalf),
        ));
    }

    // 2. Backdrop (uncropped full landscape jacket)
    if let Some(cover) = record.cover_url.as_deref() {
        images.push(image_entry("Backdrop", cover, lang, None));
        images.push(image_entry("Thumb", cover, lang, None));
    }

    // 3. Extra sample screenshots as additional Backdrops
    for sample in record.sample_images.iter().take(12) {
        if record.cover_url.as_deref() != Some(sample.as_str()) {
            images.push(image_entry("Backdrop", sample, lang, None));
        }
    }

    json!({
        "images": images,
        "originalLanguageMode": false,
    })
}

pub fn record_to_credits_json(record: &JavRecord) -> Value {
    let cast = record
        .actors
        .iter()
        .enumerate()
        .map(|(idx, actor)| {
            json!({
                "Id": actor.id,
                "Name": actor.name,
                "Order": idx as i32,
                "ProfileUrl": actor.profile_url,
            })
        })
        .collect::<Vec<_>>();
    let mut crew = Vec::new();
    if let Some(director) = clean_text(record.director.as_deref()) {
        crew.push(json!({
            "Id": format!("jav-director-{}", stable_slug(&director)),
            "Name": director,
            "Job": "Director",
            "Department": "Directing",
        }));
    }
    json!({
        "cast": cast,
        "crew": crew,
    })
}

pub fn record_to_external_ids_json(record: &JavRecord) -> Value {
    json!({
        "ProviderIds": record.external_ids,
    })
}

pub fn record_to_trailers_json(record: &JavRecord) -> Value {
    let trailers = match record.trailer_url.as_deref() {
        Some(url) if !url.trim().is_empty() => vec![json!({
            "Name": format!("{} Trailer", record.code),
            "Url": url,
            "Type": "Trailer",
            "Official": true,
        })],
        _ => Vec::new(),
    };
    json!({ "trailers": trailers })
}

pub fn record_to_bundle_json(
    record: &JavRecord,
    config: &PluginConfig,
    request_lang: Option<&str>,
) -> Value {
    json!({
        "metadata": record_to_metadata_json(record, config, request_lang),
        "images": record_to_images_json(record),
        "credits": record_to_credits_json(record),
        "externalIds": record_to_external_ids_json(record),
        "trailers": record_to_trailers_json(record),
    })
}

fn image_entry(image_type: &str, url: &str, lang: &str, crop: Option<CropSpec>) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("Type".to_owned(), json!(image_type));
    map.insert("Url".to_owned(), json!(url));
    map.insert("Language".to_owned(), json!(lang));
    map.insert("ProviderName".to_owned(), json!("jav"));
    if let Some(crop) = crop
        && let Ok(val) = serde_json::to_value(crop)
    {
        map.insert("Crop".to_owned(), val);
    }
    Value::Object(map)
}

fn fill_opt(target: &mut Option<String>, candidate: &Option<String>) {
    if target.is_none()
        && let Some(clean) = clean_text(candidate.as_deref())
    {
        *target = Some(clean);
    }
}

pub fn clean_text(value: Option<&str>) -> Option<String> {
    let trimmed = value?.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.split_whitespace().collect::<Vec<_>>().join(" "))
    }
}

pub fn clean_url(value: Option<&str>) -> Option<String> {
    let trimmed = value?.trim();
    if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        Some(trimmed.to_owned())
    } else {
        trimmed
            .strip_prefix("//")
            .map(|rest| format!("https://{rest}"))
    }
}

fn strip_leading_code<'a>(title: &'a str, code: &str) -> &'a str {
    let trimmed = title.trim();
    if trimmed.len() >= code.len() && trimmed[..code.len()].eq_ignore_ascii_case(code) {
        trimmed[code.len()..].trim_start_matches([' ', '-', ':', '：', '|', '　'])
    } else {
        trimmed
    }
}

pub fn stable_slug(text: &str) -> String {
    // Simple FNV-1a 64-bit hex slug so Unicode actor names get stable deterministic IDs.
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_multiple_sources_by_priority_and_builds_crop_metadata() {
        let javbus = JavRecord {
            code: "SSIS-001".to_owned(),
            source: Some(SourceId::JavBus),
            title: Some("SSIS-001 サンプル作品".to_owned()),
            premiere_date: Some("2024-03-12".to_owned()),
            studio: Some("S1 NO.1 STYLE".to_owned()),
            cover_url: Some(
                "https://pics.dmm.co.jp/digital/video/ssis00001/ssis00001pl.jpg".to_owned(),
            ),
            genres: vec!["単体作品".to_owned(), "巨乳".to_owned()],
            actors: vec![JavActor {
                id: "jb-1".to_owned(),
                name: "三上悠亜".to_owned(),
                profile_url: None,
            }],
            ..JavRecord::default()
        };
        let dmm = JavRecord {
            code: "SSIS-001".to_owned(),
            source: Some(SourceId::Dmm),
            overview: Some("A detailed plot description from DMM official API.".to_owned()),
            runtime_minutes: Some(120),
            director: Some("Director Name".to_owned()),
            genres: vec!["ドラマ".to_owned(), "巨乳".to_owned()],
            actors: vec![JavActor {
                id: "dmm-1".to_owned(),
                name: "三上悠亜（alias）".to_owned(),
                profile_url: Some("https://pics.example.invalid/yua.jpg".to_owned()),
            }],
            external_ids: BTreeMap::from([("dmm".to_owned(), "ssis00001".to_owned())]),
            ..JavRecord::default()
        };

        let merged = merge_records("SSIS-001", &[javbus, dmm]).expect("merged");
        assert_eq!(merged.sources_used, vec![SourceId::JavBus, SourceId::Dmm]);
        assert_eq!(merged.production_year, Some(2024));
        assert_eq!(merged.runtime_minutes, Some(120));
        assert_eq!(merged.director.as_deref(), Some("Director Name"));
        assert_eq!(merged.actors.len(), 1);
        assert_eq!(
            merged.actors[0].profile_url.as_deref(),
            Some("https://pics.example.invalid/yua.jpg")
        );
        assert_eq!(
            merged.external_ids.get("dmm").map(String::as_str),
            Some("ssis00001")
        );
        assert_eq!(
            merged.external_ids.get("jav").map(String::as_str),
            Some("SSIS-001")
        );

        let images = record_to_images_json(&merged);
        let list = images["images"].as_array().expect("images array");
        assert_eq!(list[0]["Type"], "Primary");
        assert_eq!(list[0]["Crop"]["mode"], "right_half");
        assert_eq!(list[1]["Type"], "Backdrop");
        assert!(list[1].get("Crop").is_none());
    }
}
