use std::collections::BTreeMap;

use async_trait::async_trait;
use scraper::{Html, Selector};
use serde_json::Value;

use crate::application::jav::{
    code_parser::{CodeFamily, ParsedCode},
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, extract_minutes, normalize_date},
};

pub struct DmmSource;

#[async_trait]
impl JavSource for DmmSource {
    fn id(&self) -> SourceId {
        SourceId::Dmm
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        // 1. Prefer official DMM / FANZA Affiliate API v3 when credentials are configured.
        if let (Some(api_id), Some(aff_id)) = (
            config.dmm_api_id.as_deref(),
            config.dmm_affiliate_id.as_deref(),
        ) {
            let floor = if code.family == CodeFamily::Amateur {
                "videoc"
            } else {
                "videoa"
            };
            for cid in &code.dmm_cid_candidates {
                let url = format!(
                    "https://api.dmm.com/affiliate/v3/ItemList?api_id={}&affiliate_id={}&site=FANZA&service=digital&floor={}&cid={}&output=json",
                    urlencoding::encode(api_id),
                    urlencoding::encode(aff_id),
                    floor,
                    urlencoding::encode(cid)
                );
                if let Ok(body) = http.get_text(SourceId::Dmm, &url, None, None, &[]).await
                    && let Ok(val) = serde_json::from_str::<Value>(&body)
                    && let Some(rec) = parse_dmm_api_response(&code.canonical, &val)
                {
                    return Ok(Some(rec));
                }
            }
            // Fallback to keyword search via Affiliate API v3.
            let kw_url = format!(
                "https://api.dmm.com/affiliate/v3/ItemList?api_id={}&affiliate_id={}&site=FANZA&service=digital&floor={}&keyword={}&hits=5&output=json",
                urlencoding::encode(api_id),
                urlencoding::encode(aff_id),
                floor,
                urlencoding::encode(&code.canonical)
            );
            if let Ok(body) = http.get_text(SourceId::Dmm, &kw_url, None, None, &[]).await
                && let Ok(val) = serde_json::from_str::<Value>(&body)
                && let Some(rec) = parse_dmm_api_response(&code.canonical, &val)
            {
                return Ok(Some(rec));
            }
        }

        // 2. Fallback to DMM / FANZA official detail HTML page using candidate CIDs.
        let floor_path = if code.family == CodeFamily::Amateur {
            "videoc"
        } else {
            "videoa"
        };
        for cid in &code.dmm_cid_candidates {
            let url = format!("https://www.dmm.co.jp/digital/{floor_path}/-/detail/=/cid={cid}/");
            match http
                .get_text(
                    SourceId::Dmm,
                    &url,
                    Some("age_check_done=1"),
                    Some("https://www.dmm.co.jp/"),
                    &[],
                )
                .await
            {
                Ok(html) => {
                    if let Some(rec) = parse_dmm_detail_html(&code.canonical, cid, &html) {
                        return Ok(Some(rec));
                    }
                }
                Err(FetchError::NotFound(_)) => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(None)
    }
}

/// Parses a DMM / FANZA Affiliate API v3 `ItemList` JSON response.
pub fn parse_dmm_api_response(code: &str, json_val: &Value) -> Option<JavRecord> {
    let items = json_val.pointer("/result/items")?.as_array()?;
    let item = items.first()?;
    let cid = item
        .get("content_id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let title = clean_text(item.get("title").and_then(Value::as_str));
    let cover_url = clean_url(
        item.pointer("/imageURL/large")
            .and_then(Value::as_str)
            .or_else(|| item.pointer("/imageURL/list").and_then(Value::as_str)),
    );
    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Dmm),
        title: title.clone(),
        original_title: title,
        premiere_date: item
            .get("date")
            .and_then(Value::as_str)
            .and_then(normalize_date),
        runtime_minutes: item.get("volume").and_then(|v| {
            v.as_str()
                .and_then(extract_minutes)
                .or_else(|| v.as_i64().map(|n| n as i32))
        }),
        rating: item
            .pointer("/review/average")
            .and_then(|v| {
                v.as_str()
                    .and_then(|s| s.parse::<f64>().ok())
                    .or_else(|| v.as_f64())
            })
            .map(|r| {
                if r <= 5.0 {
                    (r * 2.0 * 10.0).round() / 10.0
                } else {
                    r
                }
            }),
        votes: item.pointer("/review/count").and_then(Value::as_i64),
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: clean_url(item.get("URL").and_then(Value::as_str)),
        external_ids: if cid.is_empty() {
            BTreeMap::new()
        } else {
            BTreeMap::from([("dmm".to_owned(), cid.to_owned())])
        },
        ..JavRecord::default()
    };

    if let Some(info) = item.get("iteminfo") {
        rec.studio = first_iteminfo_name(info, "maker");
        rec.label = first_iteminfo_name(info, "label");
        rec.series = first_iteminfo_name(info, "series");
        rec.director = first_iteminfo_name(info, "director");
        if let Some(genres) = info.get("genre").and_then(Value::as_array) {
            for g in genres {
                if let Some(name) = clean_text(g.get("name").and_then(Value::as_str)) {
                    rec.genres.push(name);
                }
            }
        }
        if let Some(actresses) = info.get("actress").and_then(Value::as_array) {
            for a in actresses {
                if let Some(name) = clean_text(a.get("name").and_then(Value::as_str)) {
                    let id = a
                        .get("id")
                        .and_then(|v| {
                            v.as_str()
                                .map(str::to_owned)
                                .or_else(|| v.as_i64().map(|n| n.to_string()))
                        })
                        .map(|id| format!("dmm-{id}"))
                        .unwrap_or_else(|| format!("jav-actor-{}", stable_slug(&name)));
                    rec.actors.push(JavActor {
                        id,
                        name,
                        profile_url: None,
                    });
                }
            }
        }
    }

    if let Some(samples) = item
        .pointer("/sampleImageURL/sample_l/image")
        .or_else(|| item.pointer("/sampleImageURL/sample_s/image"))
        .and_then(Value::as_array)
    {
        for s in samples {
            if let Some(url) = clean_url(s.as_str()) {
                rec.sample_images.push(url);
            }
        }
    }

    rec.trailer_url = clean_url(
        item.pointer("/sampleMovieURL/size_720_480")
            .or_else(|| item.pointer("/sampleMovieURL/size_644_414"))
            .and_then(Value::as_str),
    );

    if rec.is_meaningful() { Some(rec) } else { None }
}

/// Parses a DMM / FANZA detail HTML page (`www.dmm.co.jp/digital/videoa/-/detail/=/cid=.../`).
pub fn parse_dmm_detail_html(code: &str, cid: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title_sel = Selector::parse("h1#title, h1.item.fn").ok()?;
    let title = doc
        .select(&title_sel)
        .next()
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    let cover_sel = Selector::parse("a[name=package-image], #sample-video a").ok()?;
    let cover_url = doc
        .select(&cover_sel)
        .next()
        .and_then(|e| e.value().attr("href"))
        .and_then(|href| clean_url(Some(href)));

    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let overview = Selector::parse("div.mg-b20.lh4 p.mg-b20, div.mg-b20.lh4")
        .ok()
        .and_then(|sel| doc.select(&sel).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Dmm),
        title: title.clone(),
        original_title: title,
        overview,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        external_ids: BTreeMap::from([("dmm".to_owned(), cid.to_owned())]),
        ..JavRecord::default()
    };

    if let (Ok(tr_sel), Ok(td_sel), Ok(a_sel)) = (
        Selector::parse("table.mg-b20 tr"),
        Selector::parse("td"),
        Selector::parse("a"),
    ) {
        for tr in doc.select(&tr_sel) {
            let tds: Vec<_> = tr.select(&td_sel).collect();
            if tds.len() < 2 {
                continue;
            }
            let key = tds[0].text().collect::<String>();
            let val_text = tds[1].text().collect::<String>();
            if key.contains("発売日") || key.contains("配信開始日") {
                if rec.premiere_date.is_none() {
                    rec.premiere_date = normalize_date(&val_text);
                }
            } else if key.contains("収録時間") {
                rec.runtime_minutes = extract_minutes(&val_text);
            } else if key.contains("出演者") {
                for a in tds[1].select(&a_sel) {
                    if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                        rec.actors.push(JavActor {
                            id: format!("dmm-actor-{}", stable_slug(&name)),
                            name,
                            profile_url: None,
                        });
                    }
                }
            } else if key.contains("監督") {
                rec.director = tds[1]
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if key.contains("シリーズ") {
                rec.series = tds[1]
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if key.contains("メーカー") {
                rec.studio = tds[1]
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if key.contains("レーベル") {
                rec.label = tds[1]
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if key.contains("ジャンル") {
                for a in tds[1].select(&a_sel) {
                    if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                        rec.genres.push(g);
                    }
                }
            }
        }
    }

    if let Ok(sample_sel) = Selector::parse("#sample-image-block img") {
        for img in doc.select(&sample_sel) {
            if let Some(src) = img
                .value()
                .attr("data-lazy")
                .or_else(|| img.value().attr("src"))
            {
                // Upgrade DMM thumbnail `-1.jpg` -> `jp-1.jpg`
                let upgraded = if src.contains("jp-") {
                    src.to_owned()
                } else if let Some((head, tail)) = src.rsplit_once('-') {
                    format!("{head}jp-{tail}")
                } else {
                    src.to_owned()
                };
                if let Some(url) = clean_url(Some(&upgraded)) {
                    rec.sample_images.push(url);
                }
            }
        }
    }

    Some(rec)
}

fn first_iteminfo_name(info: &Value, key: &str) -> Option<String> {
    info.get(key)?
        .as_array()?
        .first()?
        .get("name")
        .and_then(Value::as_str)
        .and_then(|s| clean_text(Some(s)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_dmm_affiliate_api_v3_fixture() {
        let payload = json!({
            "result": {
                "items": [{
                    "content_id": "ssis00001",
                    "title": "新人NO.1STYLE デビュー作品",
                    "URL": "https://www.dmm.co.jp/digital/videoa/-/detail/=/cid=ssis00001/",
                    "date": "2024-02-14 10:00:00",
                    "volume": "120",
                    "review": { "count": 42, "average": "4.5" },
                    "imageURL": {
                        "large": "https://pics.dmm.co.jp/digital/video/ssis00001/ssis00001pl.jpg"
                    },
                    "sampleImageURL": {
                        "sample_l": {
                            "image": ["https://pics.dmm.co.jp/digital/video/ssis00001/ssis00001jp-1.jpg"]
                        }
                    },
                    "iteminfo": {
                        "maker": [{ "name": "S1 NO.1 STYLE" }],
                        "label": [{ "name": "S1" }],
                        "series": [{ "name": "新人NO.1STYLE" }],
                        "director": [{ "name": "紋℃" }],
                        "actress": [{ "id": 1001, "name": "河北彩花" }],
                        "genre": [{ "name": "単体作品" }, { "name": "美少女" }]
                    }
                }]
            }
        });
        let rec = parse_dmm_api_response("SSIS-001", &payload).expect("dmm api");
        assert_eq!(rec.title.as_deref(), Some("新人NO.1STYLE デビュー作品"));
        assert_eq!(rec.premiere_date.as_deref(), Some("2024-02-14"));
        assert_eq!(rec.runtime_minutes, Some(120));
        assert_eq!(rec.rating, Some(9.0));
        assert_eq!(rec.votes, Some(42));
        assert_eq!(rec.studio.as_deref(), Some("S1 NO.1 STYLE"));
        assert_eq!(rec.actors[0].name, "河北彩花");
        assert_eq!(
            rec.external_ids.get("dmm").map(String::as_str),
            Some("ssis00001")
        );
    }

    #[test]
    fn parses_dmm_html_fixture() {
        let html = r#"
        <html><body>
          <h1 id="title">テストタイトル</h1>
          <a name="package-image" href="https://pics.dmm.co.jp/digital/video/ssis00001/ssis00001pl.jpg"></a>
          <div class="mg-b20 lh4"><p class="mg-b20">詳しいあらすじ説明文</p></div>
          <table class="mg-b20">
            <tr><td>発売日：</td><td>2024/03/01</td></tr>
            <tr><td>収録時間：</td><td>135分</td></tr>
            <tr><td>出演者：</td><td><a href="/a">河北彩花</a></td></tr>
            <tr><td>メーカー：</td><td><a href="/m">S1</a></td></tr>
            <tr><td>ジャンル：</td><td><a href="/g">美少女</a></td></tr>
          </table>
          <div id="sample-image-block"><img src="https://pics.dmm.co.jp/digital/video/ssis00001/ssis00001-1.jpg" /></div>
        </body></html>
        "#;
        let rec = parse_dmm_detail_html("SSIS-001", "ssis00001", html).expect("dmm html");
        assert_eq!(rec.overview.as_deref(), Some("詳しいあらすじ説明文"));
        assert_eq!(rec.premiere_date.as_deref(), Some("2024-03-01"));
        assert_eq!(rec.runtime_minutes, Some(135));
        assert_eq!(
            rec.sample_images,
            vec!["https://pics.dmm.co.jp/digital/video/ssis00001/ssis00001jp-1.jpg"]
        );
    }
}
