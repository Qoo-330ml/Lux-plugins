use std::collections::BTreeMap;

use async_trait::async_trait;
use scraper::{Html, Selector};
use serde_json::Value;

use crate::application::jav::{
    code_parser::ParsedCode,
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, extract_minutes, normalize_date, resolve_url},
};

/// Official JSON API source shared by 1Pondo, 10Musume, and Pacopacomama.
pub struct DateJsonStudioSource {
    pub source_id: SourceId,
    pub host: &'static str,
    pub studio_name: &'static str,
}

#[async_trait]
impl JavSource for DateJsonStudioSource {
    fn id(&self) -> SourceId {
        self.source_id
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let movie_id = format!("{}_{}", code.prefix, code.number);
        let url = format!(
            "https://{}/dyn/phpauto/movie_details/movie_id/{}.json",
            self.host,
            urlencoding::encode(&movie_id)
        );
        let raw = http
            .get_text(
                self.source_id,
                &url,
                None,
                Some(&format!("https://{}/", self.host)),
                &[],
            )
            .await?;
        let val: Value = serde_json::from_str(&raw).map_err(|_| FetchError::InvalidFormat {
            source_id: self.source_id,
            reason: "invalid JSON response".to_owned(),
        })?;
        Ok(parse_date_studio_json(
            self.source_id,
            self.host,
            self.studio_name,
            &code.canonical,
            &movie_id,
            &val,
        ))
    }
}

pub fn parse_date_studio_json(
    source_id: SourceId,
    host: &str,
    studio_name: &str,
    code: &str,
    movie_id: &str,
    val: &Value,
) -> Option<JavRecord> {
    let title = clean_text(
        val.get("Title")
            .or_else(|| val.get("TitleEn"))
            .and_then(Value::as_str),
    );
    let cover_url = clean_url(
        val.get("MovieThumb")
            .or_else(|| val.get("ThumbHigh"))
            .or_else(|| val.get("ThumbUltra"))
            .and_then(Value::as_str),
    )
    .or_else(|| Some(format!("https://{host}/assets/sample/{movie_id}/str.jpg")));
    title.as_ref()?;

    let duration_secs = val.get("Duration").and_then(Value::as_i64);
    let runtime_minutes = duration_secs.map(|s| ((s + 30) / 60) as i32);

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(source_id),
        title: title.clone(),
        original_title: title,
        overview: clean_text(val.get("Desc").and_then(Value::as_str)),
        premiere_date: val
            .get("Release")
            .and_then(Value::as_str)
            .and_then(normalize_date),
        runtime_minutes,
        rating: val.get("AvgRating").and_then(Value::as_f64).map(|r| {
            if r <= 5.0 {
                (r * 2.0 * 10.0).round() / 10.0
            } else {
                r
            }
        }),
        studio: Some(studio_name.to_owned()),
        series: clean_text(val.get("Series").and_then(Value::as_str)),
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("https://{host}/movies/{movie_id}/")),
        external_ids: BTreeMap::from([(source_id.as_key().to_owned(), movie_id.to_owned())]),
        ..JavRecord::default()
    };

    if let Some(actresses) = val.get("ActressesJa").and_then(Value::as_array) {
        for a in actresses {
            if let Some(name) = clean_text(a.as_str()) {
                rec.actors.push(JavActor {
                    id: format!("{}-{}", source_id.as_key(), stable_slug(&name)),
                    name,
                    profile_url: None,
                });
            }
        }
    }
    if rec.actors.is_empty()
        && let Some(actor_str) = clean_text(val.get("Actor").and_then(Value::as_str))
    {
        for part in actor_str.split([',', '、']) {
            if let Some(name) = clean_text(Some(part)) {
                rec.actors.push(JavActor {
                    id: format!("{}-{}", source_id.as_key(), stable_slug(&name)),
                    name,
                    profile_url: None,
                });
            }
        }
    }

    if let Some(tags) = val.get("UCNAME").and_then(Value::as_array) {
        for t in tags {
            if let Some(g) = clean_text(t.as_str()) {
                rec.genres.push(g);
            }
        }
    }
    rec.genres.push("無修正".to_owned());

    Some(rec)
}

/// Official Caribbeancom & CaribbeancomPR HTML source.
pub struct CaribbeanSource {
    pub pr_variant: bool,
}

#[async_trait]
impl JavSource for CaribbeanSource {
    fn id(&self) -> SourceId {
        if self.pr_variant {
            SourceId::CaribbeancomPr
        } else {
            SourceId::Caribbeancom
        }
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let (host, movie_id) = if self.pr_variant {
            (
                "https://www.caribbeancompr.com",
                format!("{}_{}", code.prefix, code.number),
            )
        } else {
            (
                "https://www.caribbeancom.com",
                format!("{}-{}", code.prefix, code.number),
            )
        };
        let url = format!("{host}/moviepages/{movie_id}/index.html");
        let html = http
            .get_text(self.id(), &url, None, Some(host), &[])
            .await?;
        Ok(parse_caribbean_html(
            self.id(),
            host,
            &code.canonical,
            &movie_id,
            &html,
        ))
    }
}

pub fn parse_caribbean_html(
    source_id: SourceId,
    host: &str,
    code: &str,
    movie_id: &str,
    html: &str,
) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("div.heading h1, h1[itemprop='name']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    title.as_ref()?;

    let overview = Selector::parse("p[itemprop='description']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));

    let cover_url = Some(format!("{host}/moviepages/{movie_id}/images/l_l.jpg"));
    let studio_name = if source_id == SourceId::CaribbeancomPr {
        "カリビアンコムプレミアム"
    } else {
        "カリビアンコム"
    };

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(source_id),
        title: title.clone(),
        original_title: title,
        overview,
        studio: Some(studio_name.to_owned()),
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("{host}/moviepages/{movie_id}/index.html")),
        external_ids: BTreeMap::from([(source_id.as_key().to_owned(), movie_id.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(sel) = Selector::parse("span[itemprop='uploadDate']")
        && let Some(e) = doc.select(&sel).next()
    {
        rec.premiere_date = normalize_date(&e.text().collect::<String>());
    }
    if let Ok(sel) = Selector::parse("span[itemprop='duration']")
        && let Some(e) = doc.select(&sel).next()
    {
        rec.runtime_minutes = extract_minutes(&e.text().collect::<String>());
    }
    if let Ok(sel) = Selector::parse("a.spec__tag, span[itemprop='actor'] span[itemprop='name']") {
        for e in doc.select(&sel) {
            if let Some(name) = clean_text(Some(&e.text().collect::<String>())) {
                rec.actors.push(JavActor {
                    id: format!("{}-{}", source_id.as_key(), stable_slug(&name)),
                    name,
                    profile_url: None,
                });
            }
        }
    }
    if let Ok(sel) = Selector::parse("a.spec-item[itemprop='genre']") {
        for e in doc.select(&sel) {
            if let Some(g) = clean_text(Some(&e.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }
    rec.genres.push("無修正".to_owned());

    Some(rec)
}

/// Official HEYZO HTML source (`https://www.heyzo.com/moviepages/{num}/index.html`).
pub struct HeyzoSource;

#[async_trait]
impl JavSource for HeyzoSource {
    fn id(&self) -> SourceId {
        SourceId::Heyzo
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        if !code.prefix.eq_ignore_ascii_case("HEYZO") {
            return Ok(None);
        }
        let num = &code.number;
        let url = format!("https://www.heyzo.com/moviepages/{num}/index.html");
        let html = http
            .get_text(
                SourceId::Heyzo,
                &url,
                None,
                Some("https://www.heyzo.com/"),
                &[],
            )
            .await?;
        Ok(parse_heyzo_html(&code.canonical, num, &html))
    }
}

pub fn parse_heyzo_html(code: &str, num: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("div#movie h1")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    title.as_ref()?;

    let overview = Selector::parse("p.memo")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Heyzo),
        title: title.clone(),
        original_title: title,
        overview,
        studio: Some("HEYZO".to_owned()),
        cover_url: Some(format!(
            "https://www.heyzo.com/contents/3000/{num}/images/player_thumbnail.jpg"
        )),
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("https://www.heyzo.com/moviepages/{num}/index.html")),
        external_ids: BTreeMap::from([("heyzo".to_owned(), num.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(sel) = Selector::parse("tr.table-release-day td:nth-child(2)")
        && let Some(e) = doc.select(&sel).next()
    {
        rec.premiere_date = normalize_date(&e.text().collect::<String>());
    }
    if let Ok(sel) = Selector::parse("tr.table-actor td a") {
        for a in doc.select(&sel) {
            if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                rec.actors.push(JavActor {
                    id: format!("heyzo-{}", stable_slug(&name)),
                    name,
                    profile_url: None,
                });
            }
        }
    }
    if let Ok(sel) = Selector::parse("tr.table-series td:nth-child(2)")
        && let Some(e) = doc.select(&sel).next()
    {
        rec.series = clean_text(Some(&e.text().collect::<String>())).filter(|s| s != "-----");
    }
    if let Ok(sel) = Selector::parse("ul.tag-keyword-list li a") {
        for a in doc.select(&sel) {
            if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }
    if let Ok(sel) = Selector::parse("div.sample-images img") {
        for img in doc.select(&sel) {
            if let Some(src) = img.value().attr("src")
                && let Some(url) = resolve_url("https://www.heyzo.com", src)
            {
                rec.sample_images.push(url);
            }
        }
    }
    rec.genres.push("無修正".to_owned());

    Some(rec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_1pondo_json_caribbean_and_heyzo_fixtures() {
        let pondo_json = json!({
            "Title": "一本道サンプル",
            "Desc": "無修正サンプル説明",
            "Release": "2020-01-01",
            "Duration": 3600,
            "AvgRating": 4.2,
            "ActressesJa": ["テスト女優A"],
            "UCNAME": ["美乳", "中出し"],
            "MovieThumb": "https://www.1pondo.tv/assets/sample/010120_001/str.jpg"
        });
        let pondo = parse_date_studio_json(
            SourceId::OnePondo,
            "www.1pondo.tv",
            "一本道",
            "010120_001",
            "010120_001",
            &pondo_json,
        )
        .expect("1pondo");
        assert_eq!(pondo.runtime_minutes, Some(60));
        assert_eq!(pondo.actors[0].name, "テスト女優A");
        assert!(pondo.genres.contains(&"無修正".to_owned()));

        let carib_html = r#"
        <html><body>
          <div class="heading"><h1>カリビアンサンプル</h1></div>
          <p itemprop="description">カリビアン詳細説明</p>
          <span itemprop="uploadDate">2020/01/01</span>
          <span itemprop="duration">00:55:00</span>
          <span itemprop="actor"><span itemprop="name">テスト女優B</span></span>
          <a class="spec-item" itemprop="genre">美少女</a>
        </body></html>
        "#;
        let carib = parse_caribbean_html(
            SourceId::Caribbeancom,
            "https://www.caribbeancom.com",
            "010120-001",
            "010120-001",
            carib_html,
        )
        .expect("carib");
        assert_eq!(carib.title.as_deref(), Some("カリビアンサンプル"));
        assert_eq!(carib.premiere_date.as_deref(), Some("2020-01-01"));
        assert_eq!(carib.actors[0].name, "テスト女優B");

        let heyzo_html = r#"
        <html><body>
          <div id="movie"><h1>HEYZOテストタイトル</h1></div>
          <p class="memo">HEYZOあらすじ</p>
          <table>
            <tr class="table-release-day"><td>公開日</td><td>2021-06-15</td></tr>
            <tr class="table-actor"><td>出演</td><td><a href="/a">テスト女優C</a></td></tr>
            <tr class="table-series"><td>シリーズ</td><td>美少女シリーズ</td></tr>
          </table>
          <ul class="tag-keyword-list"><li><a href="/t">巨乳</a></li></ul>
        </body></html>
        "#;
        let heyzo = parse_heyzo_html("HEYZO-1234", "1234", heyzo_html).expect("heyzo");
        assert_eq!(heyzo.title.as_deref(), Some("HEYZOテストタイトル"));
        assert_eq!(heyzo.series.as_deref(), Some("美少女シリーズ"));
        assert_eq!(heyzo.actors[0].name, "テスト女優C");
    }
}
