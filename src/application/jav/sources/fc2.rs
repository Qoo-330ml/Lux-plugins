use std::collections::BTreeMap;

use async_trait::async_trait;
use scraper::{Html, Selector};

use crate::application::jav::{
    code_parser::ParsedCode,
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, normalize_date},
};

pub struct Fc2OfficialSource;

#[async_trait]
impl JavSource for Fc2OfficialSource {
    fn id(&self) -> SourceId {
        SourceId::Fc2Official
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let num = &code.number;
        let url = format!("https://adult.contents.fc2.com/article/{num}/");
        let html = http
            .get_text(
                SourceId::Fc2Official,
                &url,
                Some("wei6H=1"),
                Some("https://adult.contents.fc2.com/"),
                &[],
            )
            .await?;
        Ok(parse_fc2_official_html(&code.canonical, num, &html))
    }
}

pub fn parse_fc2_official_html(code: &str, num: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("div.items_article_headerInfo h3, meta[property='og:title']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| {
            if e.value().name() == "meta" {
                e.value().attr("content").map(str::to_owned)
            } else {
                Some(e.text().collect::<String>())
            }
        })
        .and_then(|s| clean_text(Some(&s)));

    let cover_url =
        Selector::parse("div.items_article_MainitemThumb img, meta[property='og:image']")
            .ok()
            .and_then(|s| doc.select(&s).next())
            .and_then(|e| e.value().attr("src").or_else(|| e.value().attr("content")))
            .and_then(|s| clean_url(Some(s)));

    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let seller = Selector::parse("div.items_article_headerInfo ul li a")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));

    let premiere_date = Selector::parse("div.items_article_Releasedate p")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| normalize_date(&s));

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Fc2Official),
        title: title.clone(),
        original_title: title,
        premiere_date,
        studio: seller.clone(),
        label: seller,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("https://adult.contents.fc2.com/article/{num}/")),
        external_ids: BTreeMap::from([("fc2".to_owned(), num.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(tag_sel) = Selector::parse("section.items_article_TagArea a.tag") {
        for a in doc.select(&tag_sel) {
            if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }

    if let Ok(sample_sel) = Selector::parse("ul.items_article_SampleImagesArea a") {
        for a in doc.select(&sample_sel) {
            if let Some(href) = a.value().attr("href").and_then(|s| clean_url(Some(s))) {
                rec.sample_images.push(href);
            }
        }
    }

    Some(rec)
}

/// Optional FC2CMADB / FC2PPVDB metadata source (requires user-configured Cookie).
pub struct Fc2CmadbSource;

#[async_trait]
impl JavSource for Fc2CmadbSource {
    fn id(&self) -> SourceId {
        SourceId::Fc2Cmadb
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let Some(cookie) = config.fc2cmadb_cookie.as_deref() else {
            return Ok(None);
        };
        let num = &code.number;
        let url = format!("https://fc2ppvdb.com/articles/{num}");
        let html = http
            .get_text(
                SourceId::Fc2Cmadb,
                &url,
                Some(cookie),
                Some("https://fc2ppvdb.com/"),
                &[],
            )
            .await?;
        Ok(parse_fc2cmadb_html(&code.canonical, num, &html))
    }
}

pub fn parse_fc2cmadb_html(code: &str, num: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h2, h1")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    let cover_url = Selector::parse("img.w-full, meta[property='og:image']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| e.value().attr("src").or_else(|| e.value().attr("content")))
        .and_then(|s| clean_url(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Fc2Cmadb),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        external_ids: BTreeMap::from([("fc2".to_owned(), num.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(a_sel) = Selector::parse("a[href*='/actresses/']") {
        for a in doc.select(&a_sel) {
            if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                rec.actors.push(JavActor {
                    id: format!("fc2cmadb-{}", stable_slug(&name)),
                    name,
                    profile_url: None,
                });
            }
        }
    }
    if let Ok(a_sel) = Selector::parse("a[href*='/writers/']")
        && let Some(a) = doc.select(&a_sel).next()
    {
        rec.studio = clean_text(Some(&a.text().collect::<String>()));
    }
    if let Ok(a_sel) = Selector::parse("a[href*='/tags/']") {
        for a in doc.select(&a_sel) {
            if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }
    Some(rec)
}

/// Optional Tier C FC2Hub standard HTTP source (disabled by default).
pub struct Fc2HubSource;

#[async_trait]
impl JavSource for Fc2HubSource {
    fn id(&self) -> SourceId {
        SourceId::Fc2Hub
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let base = config.fc2hub_base_url.trim_end_matches('/');
        let url = format!("{base}/search?kw={}", urlencoding::encode(&code.number));
        let html = http
            .get_text(SourceId::Fc2Hub, &url, None, Some(base), &[])
            .await?;
        Ok(parse_fc2hub_html(&code.canonical, &code.number, &html))
    }
}

pub fn parse_fc2hub_html(code: &str, num: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h1, h5.card-title, meta[property='og:title']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| {
            if e.value().name() == "meta" {
                e.value().attr("content").map(str::to_owned)
            } else {
                Some(e.text().collect::<String>())
            }
        })
        .and_then(|s| clean_text(Some(&s)));
    let cover_url = Selector::parse("meta[property='og:image'], img.card-img-top")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| e.value().attr("content").or_else(|| e.value().attr("src")))
        .and_then(|s| clean_url(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }
    Some(JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Fc2Hub),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        external_ids: BTreeMap::from([("fc2".to_owned(), num.to_owned())]),
        ..JavRecord::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_fc2_official_and_fc2cmadb_fixtures() {
        let html = r#"
        <html><body>
          <div class="items_article_headerInfo">
            <h3>個人撮影サンプル動画</h3>
            <ul><li>by <a href="/seller/1">テスト出品者</a></li></ul>
          </div>
          <div class="items_article_MainitemThumb"><img src="//contents-thumbnail2.fc2.com/thumb.jpg" /></div>
          <div class="items_article_Releasedate"><p>販売日 : 2024/05/10</p></div>
          <section class="items_article_TagArea"><a class="tag">素人</a><a class="tag">美少女</a></section>
          <ul class="items_article_SampleImagesArea"><a href="https://contents-thumbnail2.fc2.com/s1.jpg"></a></ul>
        </body></html>
        "#;
        let rec = parse_fc2_official_html("FC2-PPV-1234567", "1234567", html).expect("fc2");
        assert_eq!(rec.title.as_deref(), Some("個人撮影サンプル動画"));
        assert_eq!(rec.studio.as_deref(), Some("テスト出品者"));
        assert_eq!(rec.premiere_date.as_deref(), Some("2024-05-10"));
        assert_eq!(
            rec.cover_url.as_deref(),
            Some("https://contents-thumbnail2.fc2.com/thumb.jpg")
        );

        let cmadb_html = r#"
        <html><body>
          <h2>FC2-PPV-1234567 补充演员标题</h2>
          <img class="w-full" src="https://fc2ppvdb.com/cover.jpg" />
          <a href="/actresses/1">テスト女優</a>
          <a href="/writers/1">テスト出品者</a>
          <a href="/tags/1">美乳</a>
        </body></html>
        "#;
        let cmadb = parse_fc2cmadb_html("FC2-PPV-1234567", "1234567", cmadb_html).expect("cmadb");
        assert_eq!(cmadb.actors[0].name, "テスト女優");
        assert_eq!(cmadb.genres, vec!["美乳"]);
    }
}
