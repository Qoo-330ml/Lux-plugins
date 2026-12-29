use std::collections::BTreeMap;

use async_trait::async_trait;
use scraper::{Html, Selector};

use crate::application::jav::{
    code_parser::ParsedCode,
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, normalize_date, resolve_url},
};

const MADOUQU_BASE: &str = "https://madouqu.com";
const XCHINA_BASE: &str = "https://xchina.co";

pub struct MadouquSource;

#[async_trait]
impl JavSource for MadouquSource {
    fn id(&self) -> SourceId {
        SourceId::Madouqu
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let search_url = format!("{MADOUQU_BASE}/?s={}", urlencoding::encode(&code.canonical));
        let search_html = http
            .get_text(
                SourceId::Madouqu,
                &search_url,
                None,
                Some(MADOUQU_BASE),
                &[],
            )
            .await?;
        let Some(detail_url) =
            extract_first_matching_link(&search_html, MADOUQU_BASE, &code.canonical)
        else {
            return Ok(None);
        };
        let detail_html = http
            .get_text(SourceId::Madouqu, &detail_url, None, Some(&search_url), &[])
            .await?;
        Ok(parse_madouqu_html(
            &code.canonical,
            &detail_url,
            &detail_html,
        ))
    }
}

pub fn parse_madouqu_html(code: &str, detail_url: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h1.entry-title, h1")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    let cover_url = Selector::parse("div.entry-content img, meta[property='og:image']")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| {
            e.value()
                .attr("data-src")
                .or_else(|| e.value().attr("src"))
                .or_else(|| e.value().attr("content"))
        })
        .and_then(|s| clean_url(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Madouqu),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("zh".to_owned()),
        country: Some("CN".to_owned()),
        website: Some(detail_url.to_owned()),
        external_ids: BTreeMap::from([("madouqu".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(p_sel) = Selector::parse("div.entry-content p") {
        for p in doc.select(&p_sel) {
            let text = p.text().collect::<String>();
            if text.contains("麻豆女郎") || text.contains("女优") || text.contains("主演") {
                if let Some((_, rhs)) = text.split_once([':', '：']) {
                    for part in rhs.split([',', '、', '/', ' ']) {
                        if let Some(name) = clean_text(Some(part)) {
                            rec.actors.push(JavActor {
                                id: format!("madouqu-{}", stable_slug(&name)),
                                name,
                                profile_url: None,
                            });
                        }
                    }
                }
            } else if text.contains("厂商") || text.contains("出品") {
                if let Some((_, rhs)) = text.split_once([':', '：']) {
                    rec.studio = clean_text(Some(rhs));
                }
            } else if text.contains("发行日期") || text.contains("发布日期") {
                rec.premiere_date = normalize_date(&text);
            }
        }
    }
    if let Ok(tag_sel) = Selector::parse("a[rel='tag'], div.entry-tags a") {
        for a in doc.select(&tag_sel) {
            if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }

    Some(rec)
}

pub struct XChinaSource;

#[async_trait]
impl JavSource for XChinaSource {
    fn id(&self) -> SourceId {
        SourceId::XChina
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let search_url = format!(
            "{XCHINA_BASE}/videos/keyword-{}.html",
            urlencoding::encode(&code.canonical)
        );
        let search_html = http
            .get_text(SourceId::XChina, &search_url, None, Some(XCHINA_BASE), &[])
            .await?;
        let Some(detail_url) =
            extract_first_matching_link(&search_html, XCHINA_BASE, &code.canonical)
        else {
            return Ok(None);
        };
        let detail_html = http
            .get_text(SourceId::XChina, &detail_url, None, Some(&search_url), &[])
            .await?;
        Ok(parse_xchina_html(
            &code.canonical,
            &detail_url,
            &detail_html,
        ))
    }
}

pub fn parse_xchina_html(code: &str, detail_url: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h1, div.video-title, meta[property='og:title']")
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
    let cover_url = Selector::parse("meta[property='og:image'], div.video-cover img")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| e.value().attr("content").or_else(|| e.value().attr("src")))
        .and_then(|s| clean_url(Some(s)));
    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::XChina),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("zh".to_owned()),
        country: Some("CN".to_owned()),
        website: Some(detail_url.to_owned()),
        external_ids: BTreeMap::from([("xchina".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(a_sel) = Selector::parse("a[href*='/model/'], a[href*='/actress/']") {
        for a in doc.select(&a_sel) {
            if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                rec.actors.push(JavActor {
                    id: format!("xchina-{}", stable_slug(&name)),
                    name,
                    profile_url: None,
                });
            }
        }
    }
    if let Ok(a_sel) = Selector::parse("a[href*='/series/']")
        && let Some(a) = doc.select(&a_sel).next()
    {
        rec.studio = clean_text(Some(&a.text().collect::<String>()));
    }
    if let Ok(a_sel) = Selector::parse("a[href*='/tag/']") {
        for a in doc.select(&a_sel) {
            if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }

    Some(rec)
}

fn extract_first_matching_link(html: &str, base: &str, code: &str) -> Option<String> {
    let doc = Html::parse_document(html);
    let sel = Selector::parse("a[href]").ok()?;
    let code_lower = code.to_ascii_lowercase();
    let code_compact = code_lower.replace('-', "");
    for a in doc.select(&sel) {
        let Some(href) = a.value().attr("href") else {
            continue;
        };
        let text = a.text().collect::<String>().to_ascii_lowercase();
        let href_lower = href.to_ascii_lowercase();
        if (text.contains(&code_lower)
            || text.contains(&code_compact)
            || href_lower.contains(&code_lower)
            || href_lower.contains(&code_compact))
            && let Some(resolved) = resolve_url(base, href)
        {
            return Some(resolved);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_madouqu_and_xchina_fixtures() {
        let mdq_html = r#"
        <html><body>
          <h1 class="entry-title">MD-0123 国产测试标题</h1>
          <div class="entry-content">
            <img src="https://madouqu.com/cover/md0123.jpg" />
            <p>麻豆女郎：林思妤、沈娜娜</p>
            <p>厂商：麻豆传媒</p>
            <p>发行日期：2023-08-19</p>
          </div>
          <div class="entry-tags"><a rel="tag">剧情</a></div>
        </body></html>
        "#;
        let rec = parse_madouqu_html("MD-0123", "https://madouqu.com/video/md-0123/", mdq_html)
            .expect("madouqu");
        assert_eq!(rec.studio.as_deref(), Some("麻豆传媒"));
        assert_eq!(rec.actors.len(), 2);
        assert_eq!(rec.premiere_date.as_deref(), Some("2023-08-19"));

        let xc_html = r#"
        <html><head><meta property="og:image" content="https://xchina.co/img/91cm215.jpg" /></head>
        <body>
          <h1>91CM-215 测试影片</h1>
          <a href="/series/91">91制片厂</a>
          <a href="/model/1">吴梦梦</a>
          <a href="/tag/1">剧情</a>
        </body></html>
        "#;
        let xc = parse_xchina_html("91CM-215", "https://xchina.co/video/id-1.html", xc_html)
            .expect("xchina");
        assert_eq!(xc.studio.as_deref(), Some("91制片厂"));
        assert_eq!(xc.actors[0].name, "吴梦梦");
    }
}
