//! Optional Tier C adapters (JavDB, MissAV, JAVLibrary, 7MMTV).
//!
//! These sources are disabled by default (`enableTierCSources = false`). When explicitly enabled
//! by the administrator, they perform plain standard HTTP requests using configured mirror URLs
//! and optional user cookies. Any Cloudflare Turnstile / CAPTCHA / 403 / 429 response is detected
//! by `HttpClient` and immediately triggers a cooldown + graceful fallback to the next source;
//! no anti-bot or CAPTCHA bypass is ever performed.

use std::collections::BTreeMap;

use async_trait::async_trait;
use scraper::{Html, Selector};

use crate::application::jav::{
    code_parser::ParsedCode,
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, extract_minutes, normalize_date, resolve_url},
};

pub struct JavDbSource;

#[async_trait]
impl JavSource for JavDbSource {
    fn id(&self) -> SourceId {
        SourceId::JavDb
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let base = config.javdb_base_url.trim_end_matches('/');
        let search_url = format!(
            "{base}/search?q={}&f=all",
            urlencoding::encode(&code.canonical)
        );
        let cookie = config.javdb_cookie.as_deref();
        let search_html = http
            .get_text(SourceId::JavDb, &search_url, cookie, Some(base), &[])
            .await?;
        let Some(detail_url) = extract_javdb_detail_url(&search_html, base, &code.canonical) else {
            return Ok(None);
        };
        let detail_html = http
            .get_text(SourceId::JavDb, &detail_url, cookie, Some(&search_url), &[])
            .await?;
        Ok(parse_javdb_detail_html(
            &code.canonical,
            &detail_url,
            &detail_html,
        ))
    }
}

fn extract_javdb_detail_url(html: &str, base: &str, code: &str) -> Option<String> {
    let doc = Html::parse_document(html);
    let sel = Selector::parse("div.movie-list a.box").ok()?;
    let target = code.to_ascii_lowercase();
    for a in doc.select(&sel) {
        let text = a.text().collect::<String>().to_ascii_lowercase();
        if text.contains(&target)
            && let Some(href) = a.value().attr("href")
        {
            return resolve_url(base, href);
        }
    }
    None
}

pub fn parse_javdb_detail_html(code: &str, detail_url: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h2.title strong.current-title, h2.title")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    let cover_url = Selector::parse("img.video-cover")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|img| img.value().attr("src"))
        .and_then(|s| clean_url(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::JavDb),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(detail_url.to_owned()),
        external_ids: BTreeMap::from([("javdb".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    if let (Ok(block_sel), Ok(a_sel)) = (Selector::parse("div.panel-block"), Selector::parse("a")) {
        for block in doc.select(&block_sel) {
            let text = block.text().collect::<String>();
            if text.contains("日期:") || text.contains("日期：") {
                rec.premiere_date = normalize_date(&text);
            } else if text.contains("時長:") || text.contains("时长:") {
                rec.runtime_minutes = extract_minutes(&text);
            } else if text.contains("導演:") || text.contains("导演:") {
                rec.director = block
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if text.contains("片商:") {
                rec.studio = block
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if text.contains("發行:") || text.contains("发行:") {
                rec.label = block
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if text.contains("系列:") {
                rec.series = block
                    .select(&a_sel)
                    .next()
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if text.contains("類別:") || text.contains("类别:") {
                for a in block.select(&a_sel) {
                    if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                        rec.genres.push(g);
                    }
                }
            } else if text.contains("演員:") || text.contains("演员:") {
                for a in block.select(&a_sel) {
                    if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                        rec.actors.push(JavActor {
                            id: format!("javdb-{}", stable_slug(&name)),
                            name,
                            profile_url: None,
                        });
                    }
                }
            }
        }
    }

    Some(rec)
}

pub struct MissAvSource;

#[async_trait]
impl JavSource for MissAvSource {
    fn id(&self) -> SourceId {
        SourceId::MissAv
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let base = config.missav_base_url.trim_end_matches('/');
        let slug = code.canonical.to_ascii_lowercase();
        let url = format!("{base}/cn/{}", urlencoding::encode(&slug));
        let html = http
            .get_text(SourceId::MissAv, &url, None, Some(base), &[])
            .await?;
        Ok(parse_generic_og_detail(
            SourceId::MissAv,
            &code.canonical,
            &url,
            &html,
        ))
    }
}

pub struct JavLibrarySource;

#[async_trait]
impl JavSource for JavLibrarySource {
    fn id(&self) -> SourceId {
        SourceId::JavLibrary
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let base = config.javlibrary_base_url.trim_end_matches('/');
        let url = format!(
            "{base}/cn/vl_searchbyid.php?keyword={}",
            urlencoding::encode(&code.canonical)
        );
        let html = http
            .get_text(SourceId::JavLibrary, &url, None, Some(base), &[])
            .await?;
        Ok(parse_javlibrary_html(&code.canonical, &url, &html))
    }
}

pub fn parse_javlibrary_html(code: &str, url: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h3.post-title a, div#video_title h3")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    let cover_url = Selector::parse("img#video_jacket_img")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|img| img.value().attr("src"))
        .and_then(|s| clean_url(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::JavLibrary),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(url.to_owned()),
        external_ids: BTreeMap::from([("javlibrary".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(sel) = Selector::parse("div#video_date td.text")
        && let Some(e) = doc.select(&sel).next()
    {
        rec.premiere_date = normalize_date(&e.text().collect::<String>());
    }
    if let Ok(sel) = Selector::parse("div#video_length span.text")
        && let Some(e) = doc.select(&sel).next()
    {
        rec.runtime_minutes = extract_minutes(&e.text().collect::<String>());
    }
    if let Ok(sel) = Selector::parse("div#video_maker span.maker a")
        && let Some(e) = doc.select(&sel).next()
    {
        rec.studio = clean_text(Some(&e.text().collect::<String>()));
    }
    if let Ok(sel) = Selector::parse("div#video_genres span.genre a") {
        for a in doc.select(&sel) {
            if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }
    if let Ok(sel) = Selector::parse("div#video_cast span.star a") {
        for a in doc.select(&sel) {
            if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                rec.actors.push(JavActor {
                    id: format!("javlib-{}", stable_slug(&name)),
                    name,
                    profile_url: None,
                });
            }
        }
    }

    Some(rec)
}

pub struct SevenMmTvSource;

#[async_trait]
impl JavSource for SevenMmTvSource {
    fn id(&self) -> SourceId {
        SourceId::SevenMmTv
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let base = config.seven_mm_tv_base_url.trim_end_matches('/');
        let url = format!(
            "{base}/zh/searchall_search/all/{}/1.html",
            urlencoding::encode(&code.canonical)
        );
        let html = http
            .get_text(SourceId::SevenMmTv, &url, None, Some(base), &[])
            .await?;
        Ok(parse_generic_og_detail(
            SourceId::SevenMmTv,
            &code.canonical,
            &url,
            &html,
        ))
    }
}

pub fn parse_generic_og_detail(
    source: SourceId,
    code: &str,
    url: &str,
    html: &str,
) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h1, meta[property='og:title']")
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
    let cover_url = Selector::parse("meta[property='og:image']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| e.value().attr("content"))
        .and_then(|s| clean_url(Some(s)));
    let overview = Selector::parse("meta[property='og:description'], meta[name='description']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| e.value().attr("content"))
        .and_then(|s| clean_text(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }

    Some(JavRecord {
        code: code.to_owned(),
        source: Some(source),
        title: title.clone(),
        original_title: title,
        overview,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(url.to_owned()),
        external_ids: BTreeMap::from([(source.as_key().to_owned(), code.to_owned())]),
        ..JavRecord::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_javdb_and_javlibrary_fixtures() {
        let javdb_html = r#"
        <html><body>
          <h2 class="title"><strong class="current-title">SSIS-001 JavDB 标题</strong></h2>
          <img class="video-cover" src="https://c0.jdbstatic.com/covers/ssis001.jpg" />
          <div class="panel-block"><strong>日期:</strong><span>2024-02-14</span></div>
          <div class="panel-block"><strong>時長:</strong><span>120 分鍾</span></div>
          <div class="panel-block"><strong>片商:</strong><a href="/m/1">S1</a></div>
          <div class="panel-block"><strong>類別:</strong><a href="/t/1">單體作品</a></div>
          <div class="panel-block"><strong>演員:</strong><a href="/a/1">河北彩花</a></div>
        </body></html>
        "#;
        let rec = parse_javdb_detail_html("SSIS-001", "https://javdb.com/v/abc", javdb_html)
            .expect("javdb");
        assert_eq!(rec.studio.as_deref(), Some("S1"));
        assert_eq!(rec.actors[0].name, "河北彩花");

        let javlib_html = r##"
        <html><body>
          <h3 class="post-title"><a href="#">SSIS-001 JAVLibrary 标题</a></h3>
          <img id="video_jacket_img" src="https://pics.dmm.co.jp/ssis00001pl.jpg" />
          <div id="video_date"><table><tr><td class="text">2024-02-14</td></tr></table></div>
          <div id="video_length"><span class="text">120</span></div>
          <div id="video_maker"><span class="maker"><a href="#">S1</a></span></div>
          <div id="video_genres"><span class="genre"><a href="#">美少女</a></span></div>
          <div id="video_cast"><span class="star"><a href="#">河北彩花</a></span></div>
        </body></html>
        "##;
        let lib = parse_javlibrary_html(
            "SSIS-001",
            "https://www.javlibrary.com/cn/?v=1",
            javlib_html,
        )
        .expect("javlibrary");
        assert_eq!(lib.premiere_date.as_deref(), Some("2024-02-14"));
        assert_eq!(lib.actors[0].name, "河北彩花");
    }
}
