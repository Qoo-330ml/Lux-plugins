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

pub struct JavBusSource;

#[async_trait]
impl JavSource for JavBusSource {
    fn id(&self) -> SourceId {
        SourceId::JavBus
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let base = config.javbus_base_url.trim_end_matches('/');
        let url = format!("{base}/{}", urlencoding::encode(&code.canonical));
        let html = http
            .get_text(
                SourceId::JavBus,
                &url,
                Some("existmag=all; age=verified; dv=1"),
                Some(base),
                &[],
            )
            .await?;
        Ok(parse_javbus_html(&code.canonical, base, &html))
    }
}

pub fn parse_javbus_html(code: &str, base_url: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let h3_sel = Selector::parse("h3").ok()?;
    let raw_title = doc
        .select(&h3_sel)
        .next()
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));
    let cover_sel = Selector::parse("a.bigImage").ok()?;
    let cover_url = doc
        .select(&cover_sel)
        .next()
        .and_then(|e| e.value().attr("href"))
        .and_then(|href| resolve_url(base_url, href));

    if raw_title.is_none() && cover_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::JavBus),
        title: raw_title.clone(),
        original_title: raw_title,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("{}/{}", base_url.trim_end_matches('/'), code)),
        external_ids: BTreeMap::from([("javbus".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    if let Ok(p_sel) = Selector::parse("div.info p") {
        for p in doc.select(&p_sel) {
            let text = p.text().collect::<String>();
            let text = text.trim();
            if text.contains("發行日期:")
                || text.contains("发行日期:")
                || text.contains("Release Date:")
            {
                if let Some(val) = text.split(':').nth(1) {
                    rec.premiere_date = normalize_date(val);
                }
            } else if text.contains("長度:") || text.contains("长度:") || text.contains("Length:")
            {
                rec.runtime_minutes = extract_minutes(text);
            } else if text.contains("導演:") || text.contains("导演:") || text.contains("Director:")
            {
                rec.director = first_link_text(&p);
            } else if text.contains("製作商:")
                || text.contains("制作商:")
                || text.contains("Studio:")
            {
                rec.studio = first_link_text(&p);
            } else if text.contains("發行商:")
                || text.contains("发行商:")
                || text.contains("Label:")
            {
                rec.label = first_link_text(&p);
            } else if text.contains("系列:") || text.contains("Series:") {
                rec.series = first_link_text(&p);
            }
        }
    }

    if let Ok(genre_sel) = Selector::parse("span.genre a") {
        for a in doc.select(&genre_sel) {
            let href = a.value().attr("href").unwrap_or_default();
            if !href.contains("/genre/") {
                continue;
            }
            if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                rec.genres.push(g);
            }
        }
    }

    if let Ok(star_sel) = Selector::parse("div.star-box a, a.avatar-box") {
        let img_sel = Selector::parse("img").ok();
        let span_sel = Selector::parse("span").ok();
        for a in doc.select(&star_sel) {
            let name = span_sel
                .as_ref()
                .and_then(|s| a.select(s).next())
                .map(|e| e.text().collect::<String>())
                .or_else(|| {
                    img_sel
                        .as_ref()
                        .and_then(|s| a.select(s).next())
                        .and_then(|img| img.value().attr("title").map(str::to_owned))
                })
                .and_then(|s| clean_text(Some(&s)));
            let Some(name) = name else { continue };
            let profile_url = img_sel
                .as_ref()
                .and_then(|s| a.select(s).next())
                .and_then(|img| img.value().attr("src"))
                .filter(|src| !src.contains("nowprinting"))
                .and_then(|src| resolve_url(base_url, src));
            let id = a
                .value()
                .attr("href")
                .and_then(|h| h.rsplit('/').next())
                .filter(|s| !s.is_empty())
                .map(|s| format!("javbus-{s}"))
                .unwrap_or_else(|| format!("jav-actor-{}", stable_slug(&name)));
            rec.actors.push(JavActor {
                id,
                name,
                profile_url,
            });
        }
    }

    if let Ok(sample_sel) = Selector::parse("a.sample-box") {
        for a in doc.select(&sample_sel) {
            if let Some(href) = a.value().attr("href")
                && let Some(url) = resolve_url(base_url, href).and_then(|u| clean_url(Some(&u)))
            {
                rec.sample_images.push(url);
            }
        }
    }

    Some(rec)
}

fn first_link_text(element: &scraper::ElementRef<'_>) -> Option<String> {
    let a_sel = Selector::parse("a").ok()?;
    element
        .select(&a_sel)
        .next()
        .map(|a| a.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_javbus_detail_fixture() {
        let html = r#"
        <html><body>
          <h3>SSIS-001 デビュー作品テスト</h3>
          <a class="bigImage" href="/pics/cover/ssis001_b.jpg"><img /></a>
          <div class="info">
            <p><span class="header">發行日期:</span> 2024-02-14</p>
            <p><span class="header">長度:</span> 120分鐘</p>
            <p><span class="header">導演:</span> <a href="/director/1">テスト監督</a></p>
            <p><span class="header">製作商:</span> <a href="/studio/2">S1 NO.1 STYLE</a></p>
            <p><span class="header">發行商:</span> <a href="/label/3">S1</a></p>
            <p><span class="header">系列:</span> <a href="/series/4">新人シリーズ</a></p>
            <p><span class="genre"><a href="/genre/1">単体作品</a></span><span class="genre"><a href="/genre/2">巨乳</a></span><span class="genre"><a href="/star/abc">三上悠亜</a></span></p>
          </div>
          <a class="avatar-box" href="https://www.javbus.com/star/abc">
            <img src="/pics/actress/abc_a.jpg" title="三上悠亜" />
            <span>三上悠亜</span>
          </a>
          <a class="sample-box" href="https://pics.dmm.co.jp/sample1.jpg"></a>
        </body></html>
        "#;
        let rec = parse_javbus_html("SSIS-001", "https://www.javbus.com", html).expect("javbus");
        assert_eq!(rec.title.as_deref(), Some("SSIS-001 デビュー作品テスト"));
        assert_eq!(rec.premiere_date.as_deref(), Some("2024-02-14"));
        assert_eq!(rec.runtime_minutes, Some(120));
        assert_eq!(rec.director.as_deref(), Some("テスト監督"));
        assert_eq!(rec.studio.as_deref(), Some("S1 NO.1 STYLE"));
        assert_eq!(rec.series.as_deref(), Some("新人シリーズ"));
        assert_eq!(rec.genres, vec!["単体作品", "巨乳"]);
        assert_eq!(rec.actors.len(), 1);
        assert_eq!(rec.actors[0].name, "三上悠亜");
        assert_eq!(
            rec.cover_url.as_deref(),
            Some("https://www.javbus.com/pics/cover/ssis001_b.jpg")
        );
        assert_eq!(
            rec.sample_images,
            vec!["https://pics.dmm.co.jp/sample1.jpg"]
        );
    }
}
