use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::application::jav::{
    code_parser::{CodeFamily, ParsedCode},
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, normalize_date},
};

const TPDB_API_BASE: &str = "https://api.theporndb.net";

/// ThePornDB REST API source (covers Western scenes + JAV + high-quality performer avatars).
pub struct TpdbSource;

#[async_trait]
impl JavSource for TpdbSource {
    fn id(&self) -> SourceId {
        SourceId::Tpdb
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let Some(token) = config.tpdb_api_token.as_deref() else {
            return Ok(None);
        };
        let endpoint = if code.family == CodeFamily::Western {
            "scenes"
        } else {
            "jav"
        };
        let url = format!(
            "{TPDB_API_BASE}/{endpoint}?parse={}",
            urlencoding::encode(&code.canonical)
        );
        let auth = format!("Bearer {token}");
        let raw = http
            .get_text(
                SourceId::Tpdb,
                &url,
                None,
                None,
                &[
                    ("Authorization", auth.as_str()),
                    ("Accept", "application/json"),
                ],
            )
            .await?;
        let val: Value = serde_json::from_str(&raw).map_err(|_| FetchError::InvalidFormat {
            source_id: SourceId::Tpdb,
            reason: "invalid JSON from ThePornDB".to_owned(),
        })?;
        Ok(parse_tpdb_response(
            &code.canonical,
            code.family == CodeFamily::Western,
            &val,
        ))
    }
}

pub fn parse_tpdb_response(code: &str, is_western: bool, val: &Value) -> Option<JavRecord> {
    let item = val.get("data")?.as_array()?.first()?;
    let title = clean_text(item.get("title").and_then(Value::as_str));
    let poster_url = clean_url(item.get("poster").and_then(Value::as_str));
    let cover_url = clean_url(
        item.get("background")
            .and_then(|bg| bg.get("full").or_else(|| bg.get("large")))
            .and_then(Value::as_str)
            .or_else(|| item.get("image").and_then(Value::as_str)),
    );
    if title.is_none() && poster_url.is_none() && cover_url.is_none() {
        return None;
    }

    let tpdb_id = item
        .get("id")
        .and_then(|v| {
            v.as_str()
                .map(str::to_owned)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .unwrap_or_default();

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Tpdb),
        title: title.clone(),
        original_title: title,
        overview: clean_text(item.get("description").and_then(Value::as_str)),
        premiere_date: item
            .get("date")
            .and_then(Value::as_str)
            .and_then(normalize_date),
        runtime_minutes: item.get("duration").and_then(Value::as_i64).map(|d| {
            if d > 300 {
                ((d + 30) / 60) as i32
            } else {
                d as i32
            }
        }),
        director: clean_text(item.pointer("/director/name").and_then(Value::as_str)),
        studio: clean_text(item.pointer("/site/name").and_then(Value::as_str)),
        cover_url,
        poster_is_portrait: poster_url.is_some(),
        poster_url,
        original_language: Some(if is_western { "en" } else { "ja" }.to_owned()),
        country: Some(if is_western { "US" } else { "JP" }.to_owned()),
        website: clean_url(item.get("url").and_then(Value::as_str)),
        external_ids: if tpdb_id.is_empty() {
            BTreeMap::new()
        } else {
            BTreeMap::from([("tpdb".to_owned(), tpdb_id)])
        },
        ..JavRecord::default()
    };

    if let Some(performers) = item.get("performers").and_then(Value::as_array) {
        for p in performers {
            if let Some(name) = clean_text(p.get("name").and_then(Value::as_str)) {
                let id = p
                    .get("id")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_owned)
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                    .map(|id| format!("tpdb-{id}"))
                    .unwrap_or_else(|| format!("jav-actor-{}", stable_slug(&name)));
                let profile_url = clean_url(
                    p.get("image")
                        .or_else(|| p.pointer("/parent/image"))
                        .and_then(Value::as_str),
                );
                rec.actors.push(JavActor {
                    id,
                    name,
                    profile_url,
                });
            }
        }
    }

    if let Some(tags) = item.get("tags").and_then(Value::as_array) {
        for t in tags {
            if let Some(name) = clean_text(t.get("name").and_then(Value::as_str)) {
                rec.genres.push(name);
            }
        }
    }

    Some(rec)
}

/// StashDB GraphQL source (requires user-configured API Key, ideal for Western scenes).
pub struct StashDbSource;

#[async_trait]
impl JavSource for StashDbSource {
    fn id(&self) -> SourceId {
        SourceId::StashDb
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let Some(api_key) = config.stashdb_api_key.as_deref() else {
            return Ok(None);
        };
        let query = r#"
        query SearchScene($term: String!) {
          searchScene(term: $term, limit: 3) {
            id
            title
            details
            date
            duration
            director
            studio { name }
            tags { name }
            images { url width height }
            performers {
              performer {
                id
                name
                images { url }
              }
            }
          }
        }
        "#;
        let body = json!({
            "query": query,
            "variables": { "term": code.canonical }
        });
        let raw = http
            .post_json_text(
                SourceId::StashDb,
                &config.stashdb_endpoint,
                &body,
                &[("ApiKey", api_key)],
            )
            .await?;
        let val: Value = serde_json::from_str(&raw).map_err(|_| FetchError::InvalidFormat {
            source_id: SourceId::StashDb,
            reason: "invalid JSON from StashDB".to_owned(),
        })?;
        Ok(parse_stashdb_response(&code.canonical, &val))
    }
}

pub fn parse_stashdb_response(code: &str, val: &Value) -> Option<JavRecord> {
    let scene = val.pointer("/data/searchScene")?.as_array()?.first()?;
    let title = clean_text(scene.get("title").and_then(Value::as_str));
    let stash_id = scene.get("id").and_then(Value::as_str).unwrap_or_default();

    let mut cover_url = None;
    let mut poster_url = None;
    let mut samples = Vec::new();
    if let Some(images) = scene.get("images").and_then(Value::as_array) {
        for img in images {
            let Some(url) = clean_url(img.get("url").and_then(Value::as_str)) else {
                continue;
            };
            let w = img.get("width").and_then(Value::as_i64).unwrap_or(0);
            let h = img.get("height").and_then(Value::as_i64).unwrap_or(0);
            if h > w && poster_url.is_none() {
                poster_url = Some(url.clone());
            } else if cover_url.is_none() {
                cover_url = Some(url.clone());
            } else {
                samples.push(url);
            }
        }
    }

    if title.is_none() && cover_url.is_none() && poster_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::StashDb),
        title: title.clone(),
        original_title: title,
        overview: clean_text(scene.get("details").and_then(Value::as_str)),
        premiere_date: scene
            .get("date")
            .and_then(Value::as_str)
            .and_then(normalize_date),
        runtime_minutes: scene
            .get("duration")
            .and_then(Value::as_i64)
            .map(|d| ((d + 30) / 60) as i32),
        director: clean_text(scene.get("director").and_then(Value::as_str)),
        studio: clean_text(scene.pointer("/studio/name").and_then(Value::as_str)),
        cover_url,
        poster_is_portrait: poster_url.is_some(),
        poster_url,
        sample_images: samples,
        original_language: Some("en".to_owned()),
        country: Some("US".to_owned()),
        external_ids: if stash_id.is_empty() {
            BTreeMap::new()
        } else {
            BTreeMap::from([("stashdb".to_owned(), stash_id.to_owned())])
        },
        ..JavRecord::default()
    };

    if let Some(performers) = scene.get("performers").and_then(Value::as_array) {
        for entry in performers {
            let p = entry.get("performer").unwrap_or(entry);
            if let Some(name) = clean_text(p.get("name").and_then(Value::as_str)) {
                let id = p
                    .get("id")
                    .and_then(Value::as_str)
                    .map(|id| format!("stashdb-{id}"))
                    .unwrap_or_else(|| format!("jav-actor-{}", stable_slug(&name)));
                let profile_url = p
                    .get("images")
                    .and_then(Value::as_array)
                    .and_then(|imgs| imgs.first())
                    .and_then(|img| img.get("url"))
                    .and_then(Value::as_str)
                    .and_then(|s| clean_url(Some(s)));
                rec.actors.push(JavActor {
                    id,
                    name,
                    profile_url,
                });
            }
        }
    }

    if let Some(tags) = scene.get("tags").and_then(Value::as_array) {
        for t in tags {
            if let Some(name) = clean_text(t.get("name").and_then(Value::as_str)) {
                rec.genres.push(name);
            }
        }
    }

    Some(rec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_tpdb_and_stashdb_fixtures() {
        let tpdb = json!({
            "data": [{
                "id": "tpdb-999",
                "title": "Sample Western Scene",
                "description": "Scene overview text",
                "date": "2024-01-15",
                "duration": 2400,
                "poster": "https://cdn.theporndb.net/poster.jpg",
                "background": { "full": "https://cdn.theporndb.net/bg.jpg" },
                "site": { "name": "Vixen" },
                "performers": [{ "id": 12, "name": "Jane Doe", "image": "https://cdn.theporndb.net/jane.jpg" }],
                "tags": [{ "name": "Glamour" }]
            }]
        });
        let rec = parse_tpdb_response("Vixen 2024-01-15 Sample", true, &tpdb).expect("tpdb");
        assert_eq!(rec.studio.as_deref(), Some("Vixen"));
        assert_eq!(rec.runtime_minutes, Some(40));
        assert!(rec.poster_is_portrait);
        assert_eq!(
            rec.actors[0].profile_url.as_deref(),
            Some("https://cdn.theporndb.net/jane.jpg")
        );

        let stash = json!({
            "data": {
                "searchScene": [{
                    "id": "uuid-1",
                    "title": "Stash Scene",
                    "details": "Detailed description",
                    "date": "2024-02-20",
                    "duration": 1800,
                    "studio": { "name": "Blacked" },
                    "tags": [{ "name": "POV" }],
                    "images": [
                        { "url": "https://cdn.stashdb.org/landscape.jpg", "width": 1920, "height": 1080 },
                        { "url": "https://cdn.stashdb.org/portrait.jpg", "width": 600, "height": 900 }
                    ],
                    "performers": [{
                        "performer": {
                            "id": "p-1",
                            "name": "Performer One",
                            "images": [{ "url": "https://cdn.stashdb.org/p1.jpg" }]
                        }
                    }]
                }]
            }
        });
        let srec = parse_stashdb_response("Blacked 2024-02-20 Stash", &stash).expect("stashdb");
        assert_eq!(srec.studio.as_deref(), Some("Blacked"));
        assert!(srec.poster_is_portrait);
        assert_eq!(
            srec.poster_url.as_deref(),
            Some("https://cdn.stashdb.org/portrait.jpg")
        );
        assert_eq!(
            srec.cover_url.as_deref(),
            Some("https://cdn.stashdb.org/landscape.jpg")
        );
    }
}
