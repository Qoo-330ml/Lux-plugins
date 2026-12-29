use std::{collections::HashMap, io::Cursor, sync::Arc};

use image::{DynamicImage, GenericImageView, ImageReader, Limits, imageops::FilterType};
use scraper::{Html, Selector};
use serde_json::Value;
use tokio::sync::RwLock;

use crate::application::jav::{
    config::PluginConfig,
    genres::normalize_actor_name,
    http::HttpClient,
    model::{CropSpec, JavRecord},
};

const MAX_IMAGE_DIM: u32 = 16_384;
const MAX_IMAGE_ALLOC_BYTES: u64 = 64 * 1024 * 1024;
const GFRIENDS_RAW_BASE: &str =
    "https://raw.githubusercontent.com/gfriends/gfriends/master/Content";

/// In-memory cache of the Gfriends actress avatar mapping (`normalized_name -> raw URL`).
#[derive(Clone, Default)]
pub struct GfriendsIndex {
    entries: Arc<RwLock<Option<HashMap<String, String>>>>,
}

impl GfriendsIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn is_loaded(&self) -> bool {
        self.entries.read().await.is_some()
    }

    pub async fn load_from_json_value(&self, value: &Value) -> usize {
        let parsed = parse_gfriends_filetree(value);
        let count = parsed.len();
        *self.entries.write().await = Some(parsed);
        count
    }

    pub async fn fetch_if_needed(&self, http: &HttpClient, index_url: &str) -> Option<Value> {
        if self.is_loaded().await {
            return None;
        }
        let Ok(raw) = http.get_aux_text(index_url, "en-US,en;q=0.9").await else {
            return None;
        };
        let Ok(value) = serde_json::from_str::<Value>(&raw) else {
            return None;
        };
        let _ = self.load_from_json_value(&value).await;
        Some(value)
    }

    pub async fn enrich_record_avatars(&self, record: &mut JavRecord) {
        let guard = self.entries.read().await;
        let Some(map) = guard.as_ref() else {
            return;
        };
        for actor in &mut record.actors {
            if actor.profile_url.is_some() {
                continue;
            }
            let key = normalize_actor_name(&actor.name).to_ascii_lowercase();
            if let Some(url) = map.get(&key) {
                actor.profile_url = Some(url.clone());
            }
        }
    }
}

/// Parses Gfriends `Filetree.json`:
/// `{ "Content": { "StudioDir": { "ActressName.jpg": "AI-Fix-ActressName.jpg?t=123" } } }`
pub fn parse_gfriends_filetree(root: &Value) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Some(content) = root.get("Content").and_then(Value::as_object) else {
        return map;
    };
    for (studio_dir, files_val) in content {
        let Some(files) = files_val.as_object() else {
            continue;
        };
        let is_ai_fix = studio_dir.to_ascii_lowercase().contains("ai-fix");
        for (display_file, actual_val) in files {
            let Some(actual_file) = actual_val.as_str() else {
                continue;
            };
            let clean_name = strip_gfriends_filename(display_file);
            if clean_name.is_empty() {
                continue;
            }
            let key = normalize_actor_name(&clean_name).to_ascii_lowercase();
            // Strip query cache-buster before encoding path, re-append if present.
            let (file_path_part, query_part) = match actual_file.split_once('?') {
                Some((p, q)) => (p, Some(q)),
                None => (actual_file, None),
            };
            let encoded_dir = urlencoding::encode(studio_dir);
            let encoded_file = urlencoding::encode(file_path_part);
            let url = match query_part {
                Some(q) => format!("{GFRIENDS_RAW_BASE}/{encoded_dir}/{encoded_file}?{q}"),
                None => format!("{GFRIENDS_RAW_BASE}/{encoded_dir}/{encoded_file}"),
            };
            // Prefer AI-Fix enhanced portraits over raw duplicates.
            if is_ai_fix || !map.contains_key(&key) {
                map.insert(key, url);
            }
        }
    }
    map
}

fn strip_gfriends_filename(file_name: &str) -> String {
    let stem = file_name
        .rsplit_once('.')
        .map(|(s, _)| s)
        .unwrap_or(file_name);
    let stem = stem
        .strip_prefix("AI-Fix-")
        .or_else(|| stem.strip_prefix("ai-fix-"))
        .unwrap_or(stem);
    stem.trim().to_owned()
}

/// Attempts to upgrade a landscape jacket cover to a verified high-resolution portrait poster
/// from Amazon.co.jp using perceptual dHash comparison against the jacket's right half.
///
/// Any network failure, anti-bot block, or hash mismatch silently keeps the original jacket
/// (which Lux host crops cleanly via `ImageCropSpec::RightHalf`).
pub async fn try_upgrade_poster_from_amazon_jp(
    http: &HttpClient,
    config: &PluginConfig,
    record: &mut JavRecord,
) {
    if !config.enable_amazon_jp_poster || record.poster_is_portrait {
        return;
    }
    let Some(ref_cover_url) = record.cover_url.clone() else {
        return;
    };
    let query = match record.title.as_deref() {
        Some(title) if !title.trim().is_empty() => format!("{} {}", record.code, title),
        _ => record.code.clone(),
    };
    let search_url = format!(
        "https://www.amazon.co.jp/s?k={}&i=dvd",
        urlencoding::encode(&query)
    );
    let Ok(html) = http.get_aux_text(&search_url, "ja-JP,ja;q=0.9").await else {
        return;
    };
    let candidates = parse_amazon_jp_search_images(&html);
    if candidates.is_empty() {
        return;
    }
    let Ok(ref_bytes) = http.get_image_bytes(&ref_cover_url).await else {
        return;
    };
    let Some(ref_hash) = compute_reference_right_half_hash(&ref_bytes) else {
        return;
    };

    for candidate_url in candidates.into_iter().take(4) {
        let Ok(cand_bytes) = http.get_image_bytes(&candidate_url).await else {
            continue;
        };
        if verify_amazon_candidate_against_hash(
            ref_hash,
            &cand_bytes,
            config.amazon_hash_max_distance,
        ) {
            record.poster_url = Some(candidate_url);
            record.poster_is_portrait = true;
            return;
        }
    }
}

/// Extracts high-resolution product image URLs from an Amazon.co.jp search HTML page.
pub fn parse_amazon_jp_search_images(html: &str) -> Vec<String> {
    let document = Html::parse_document(html);
    let Ok(selector) = Selector::parse("img.s-image") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for elem in document.select(&selector) {
        let Some(src) = elem.value().attr("src") else {
            continue;
        };
        let upgraded = upgrade_amazon_image_url(src);
        if upgraded.starts_with("https://") && !out.contains(&upgraded) {
            out.push(upgraded);
        }
    }
    out
}

/// Upgrades an Amazon thumbnail URL (`._AC_UY218_.jpg`) to high resolution (`._AC_SL1500_.jpg`).
pub fn upgrade_amazon_image_url(url: &str) -> String {
    let trimmed = url.trim();
    if let Some((prefix, ext)) = trimmed.rsplit_once('.')
        && let Some((base, _modifier)) = prefix.rsplit_once("._")
    {
        return format!("{base}._AC_SL1500_.{ext}");
    }
    trimmed.to_owned()
}

fn decode_bounded_image(bytes: &[u8]) -> Option<DynamicImage> {
    let mut reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .ok()?;
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_DIM);
    limits.max_image_height = Some(MAX_IMAGE_DIM);
    limits.max_alloc = Some(MAX_IMAGE_ALLOC_BYTES);
    reader.limits(limits);
    reader.decode().ok()
}

/// Computes the 64-bit difference hash (dHash) of an image (9x8 grayscale horizontal gradient).
pub fn compute_dhash_64(img: &DynamicImage) -> u64 {
    let small = img
        .grayscale()
        .resize_exact(9, 8, FilterType::Triangle)
        .to_luma8();
    let mut hash = 0_u64;
    let mut bit = 0_u32;
    for y in 0..8 {
        for x in 0..8 {
            let left = small.get_pixel(x, y)[0];
            let right = small.get_pixel(x + 1, y)[0];
            if left > right {
                hash |= 1_u64 << bit;
            }
            bit += 1;
        }
    }
    hash
}

pub fn compute_reference_right_half_hash(ref_bytes: &[u8]) -> Option<u64> {
    let img = decode_bounded_image(ref_bytes)?;
    let (w, h) = img.dimensions();
    let target = if let Some((x, y, cw, ch)) = CropSpec::RightHalf.compute_region(w, h) {
        img.crop_imm(x, y, cw, ch)
    } else {
        img
    };
    Some(compute_dhash_64(&target))
}

pub fn verify_amazon_candidate_against_hash(
    ref_hash: u64,
    candidate_bytes: &[u8],
    max_distance: u32,
) -> bool {
    let Some(img) = decode_bounded_image(candidate_bytes) else {
        return false;
    };
    let (w, h) = img.dimensions();
    // Candidate must be a vertical portrait poster with decent resolution.
    if h <= w || h < 300 {
        return false;
    }
    let cand_hash = compute_dhash_64(&img);
    hamming_distance(ref_hash, cand_hash) <= max_distance
}

pub fn hamming_distance(a: u64, b: u64) -> u32 {
    (a ^ b).count_ones()
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{ImageFormat, Rgb, RgbImage};
    use serde_json::json;

    #[test]
    fn parses_gfriends_filetree_and_prefers_ai_fix() {
        let tree = json!({
            "Content": {
                "S1": {
                    "三上悠亜.jpg": "三上悠亜.jpg?t=100"
                },
                "AI-Fix-S1": {
                    "AI-Fix-三上悠亜.jpg": "AI-Fix-三上悠亜.jpg?t=200"
                }
            }
        });
        let map = parse_gfriends_filetree(&tree);
        let url = map.get("三上悠亜").expect("gfriends entry");
        assert!(url.contains("AI-Fix-S1"));
        assert!(url.ends_with("?t=200"));
    }

    #[test]
    fn upgrades_amazon_jp_search_thumbnails() {
        let html = r#"
            <html><body>
                <img class="s-image" src="https://m.media-amazon.com/images/I/71abcDEF12L._AC_UY218_.jpg" />
            </body></html>
        "#;
        let urls = parse_amazon_jp_search_images(html);
        assert_eq!(
            urls,
            vec!["https://m.media-amazon.com/images/I/71abcDEF12L._AC_SL1500_.jpg"]
        );
    }

    #[test]
    fn dhash_accepts_matching_portrait_and_rejects_different_image() {
        // Build a synthetic 800x538 jacket whose right half has a distinct gradient + block pattern.
        let mut jacket = RgbImage::new(800, 538);
        for (x, y, px) in jacket.enumerate_pixels_mut() {
            if x < 421 {
                *px = Rgb([20, 20, 20]);
            } else {
                let rx = x - 421;
                let band = if (rx / 60 + y / 90) % 2 == 0 { 220 } else { 40 };
                let grad = ((rx * 255) / 379) as u8;
                *px = Rgb([band, grad, ((y * 255) / 538) as u8]);
            }
        }
        let mut jacket_bytes = Vec::new();
        DynamicImage::ImageRgb8(jacket.clone())
            .write_to(&mut Cursor::new(&mut jacket_bytes), ImageFormat::Png)
            .expect("encode jacket");

        // Matching HD portrait (scaled-up version of right half: 500x710)
        let right_half = DynamicImage::ImageRgb8(jacket).crop_imm(421, 0, 379, 538);
        let hd_matching = right_half.resize_exact(500, 710, FilterType::Triangle);
        let mut matching_bytes = Vec::new();
        hd_matching
            .write_to(&mut Cursor::new(&mut matching_bytes), ImageFormat::Png)
            .expect("encode matching");

        // Completely different portrait image (inverted horizontal pattern)
        let mut different = RgbImage::new(500, 710);
        for (x, y, px) in different.enumerate_pixels_mut() {
            let band = if ((500 - x) / 60 + y / 90) % 2 == 0 {
                40
            } else {
                220
            };
            let grad = (((500 - x) * 255) / 500) as u8;
            *px = Rgb([band, grad, 180]);
        }
        let mut different_bytes = Vec::new();
        DynamicImage::ImageRgb8(different)
            .write_to(&mut Cursor::new(&mut different_bytes), ImageFormat::Png)
            .expect("encode different");

        let ref_hash = compute_reference_right_half_hash(&jacket_bytes).expect("ref hash");
        assert!(verify_amazon_candidate_against_hash(
            ref_hash,
            &matching_bytes,
            12
        ));
        assert!(!verify_amazon_candidate_against_hash(
            ref_hash,
            &different_bytes,
            12
        ));
    }
}
