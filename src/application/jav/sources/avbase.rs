use std::collections::BTreeMap;

use async_trait::async_trait;
use scraper::{Html, Selector};
use serde_json::Value;

use crate::application::jav::{
    code_parser::ParsedCode,
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, normalize_date},
};

const AVBASE_BASE: &str = "https://www.avbase.net";

pub struct AvBaseSource;

#[async_trait]
impl JavSource for AvBaseSource {
    fn id(&self) -> SourceId {
        SourceId::AvBase
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let url = format!(
            "{AVBASE_BASE}/works/{}",
            urlencoding::encode(&code.canonical)
        );
        let html = http
            .get_text(SourceId::AvBase, &url, None, Some(AVBASE_BASE), &[])
            .await?;
        Ok(parse_avbase_html(&code.canonical, &html))
    }
}

/// Parses AvBase work pages via embedded Next.js `__NEXT_DATA__` JSON (preferred)
/// with an HTML metadata fallback.
pub fn parse_avbase_html(code: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    if let Ok(next_sel) = Selector::parse("script#__NEXT_DATA__")
        && let Some(script) = doc.select(&next_sel).next()
    {
        let raw_json = script.text().collect::<String>();
        if let Ok(val) = serde_json::from_str::<Value>(&raw_json)
            && let Some(work) = val.pointer("/props/pageProps/work")
            && let Some(rec) = parse_avbase_work_json(code, work)
        {
            return Some(rec);
        }
    }

    // Fallback to OpenGraph / standard HTML tags.
    let title = Selector::parse("h1")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    let cover_url = Selector::parse("meta[property='og:image']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| e.value().attr("content"))
        .and_then(|s| clean_url(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }
    Some(JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::AvBase),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("{AVBASE_BASE}/works/{code}")),
        external_ids: BTreeMap::from([("avbase".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    })
}

fn parse_avbase_work_json(code: &str, work: &Value) -> Option<JavRecord> {
    let title = clean_text(work.get("title").and_then(Value::as_str));
    let product = work
        .get("products")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first());
    let cover_url = clean_url(
        product
            .and_then(|p| p.get("image_url"))
            .and_then(Value::as_str)
            .or_else(|| work.get("image_url").and_then(Value::as_str)),
    );
    if title.is_none() && cover_url.is_none() {
        return None;
    }
    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::AvBase),
        title: title.clone(),
        original_title: title,
        premiere_date: work
            .get("min_date")
            .and_then(Value::as_str)
            .and_then(normalize_date),
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("{AVBASE_BASE}/works/{code}")),
        external_ids: BTreeMap::from([("avbase".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    if let Some(p) = product {
        rec.studio = clean_text(p.pointer("/maker/name").and_then(Value::as_str));
        rec.label = clean_text(p.pointer("/label/name").and_then(Value::as_str));
        rec.series = clean_text(p.pointer("/series/name").and_then(Value::as_str));
        if let Some(samples) = p.get("sample_image_urls").and_then(Value::as_array) {
            for s in samples {
                let url = s
                    .as_str()
                    .or_else(|| s.get("l").and_then(Value::as_str))
                    .or_else(|| s.get("s").and_then(Value::as_str));
                if let Some(clean) = clean_url(url) {
                    rec.sample_images.push(clean);
                }
            }
        }
    }

    if let Some(casts) = work.get("casts").and_then(Value::as_array) {
        for cast in casts {
            let actor = cast.get("actor").unwrap_or(cast);
            if let Some(name) = clean_text(actor.get("name").and_then(Value::as_str)) {
                let id = actor
                    .get("id")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_owned)
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                    .map(|id| format!("avbase-{id}"))
                    .unwrap_or_else(|| format!("jav-actor-{}", stable_slug(&name)));
                let profile_url = clean_url(actor.get("image_url").and_then(Value::as_str));
                rec.actors.push(JavActor {
                    id,
                    name,
                    profile_url,
                });
            }
        }
    }

    if let Some(genres) = work.get("genres").and_then(Value::as_array) {
        for g in genres {
            if let Some(name) = clean_text(g.get("name").and_then(Value::as_str)) {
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
    fn parses_avbase_next_data_fixture() {
        let html = r#"
        <html><head></head><body>
        <script id="__NEXT_DATA__" type="application/json">{
          "props": {
            "pageProps": {
              "work": {
                "title": "200GANA-2810 素人サンプル",
                "min_date": "2023-11-20",
                "products": [{
                  "image_url": "https://image.mgstage.com/images/nanpatv/200gana/2810/pb_e_200gana-2810.jpg",
                  "maker": { "name": "ナンパTV" },
                  "label": { "name": "ナンパTV" },
                  "sample_image_urls": [{ "l": "https://image.mgstage.com/sample1.jpg" }]
                }],
                "casts": [{ "actor": { "id": 77, "name": "みお", "image_url": "https://pics.avbase.net/mio.jpg" } }],
                "genres": [{ "name": "素人" }, { "name": "ナンパ" }]
              }
            }
          }
        }</script>
        </body></html>
        "#;
        let rec = parse_avbase_html("200GANA-2810", html).expect("avbase");
        assert_eq!(rec.title.as_deref(), Some("200GANA-2810 素人サンプル"));
        assert_eq!(rec.studio.as_deref(), Some("ナンパTV"));
        assert_eq!(rec.actors[0].name, "みお");
        assert_eq!(rec.genres, vec!["素人", "ナンパ"]);
        assert_eq!(
            rec.sample_images,
            vec!["https://image.mgstage.com/sample1.jpg"]
        );
    }
}
