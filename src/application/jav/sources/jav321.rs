use std::collections::BTreeMap;

use async_trait::async_trait;
use scraper::{Html, Selector};

use crate::application::jav::{
    code_parser::ParsedCode,
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavActor, JavRecord, SourceId, clean_text, clean_url, stable_slug},
    sources::{JavSource, extract_minutes, normalize_date},
};

const JAV321_BASE: &str = "https://www.jav321.com";

pub struct Jav321Source;

#[async_trait]
impl JavSource for Jav321Source {
    fn id(&self) -> SourceId {
        SourceId::Jav321
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let search_url = format!("{JAV321_BASE}/search");
        let html = http
            .post_form_text(
                SourceId::Jav321,
                &search_url,
                &[("sn", code.canonical.as_str())],
                None,
                Some(JAV321_BASE),
            )
            .await?;
        Ok(parse_jav321_html(&code.canonical, &html))
    }
}

pub fn parse_jav321_html(code: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("div.panel-heading h3")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|h3| {
            // JAV321 appends `<small>code</small>` inside h3; keep full text trimmed.
            h3.text().collect::<String>()
        })
        .and_then(|s| clean_text(Some(&s)));

    let cover_url = Selector::parse("div.col-md-3 img.img-responsive, img.img-responsive")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|img| img.value().attr("src"))
        .and_then(|src| clean_url(Some(src)));

    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::Jav321),
        title: title.clone(),
        original_title: title,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        external_ids: BTreeMap::from([("jav321".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    // Parse `<b>Label</b>: value` style rows inside `div.col-md-9`.
    if let Ok(info_sel) = Selector::parse("div.col-md-9")
        && let Some(info) = doc.select(&info_sel).next()
    {
        let raw_html = info.inner_html();
        for segment in raw_html.split("<br") {
            let frag = Html::parse_fragment(segment);
            let text = frag.root_element().text().collect::<String>();
            let text = text.trim();
            let a_sel = Selector::parse("a").ok();
            if text.contains("女优") || text.contains("女優") || text.contains("出演者") {
                if let Some(sel) = a_sel.as_ref() {
                    for a in frag.select(sel) {
                        if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                            rec.actors.push(JavActor {
                                id: format!("jav321-{}", stable_slug(&name)),
                                name,
                                profile_url: None,
                            });
                        }
                    }
                }
            } else if text.contains("标签") || text.contains("ジャンル") {
                if let Some(sel) = a_sel.as_ref() {
                    for a in frag.select(sel) {
                        if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                            rec.genres.push(g);
                        }
                    }
                }
            } else if text.contains("片商") || text.contains("メーカー") {
                rec.studio = a_sel
                    .as_ref()
                    .and_then(|s| frag.select(s).next())
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            } else if text.contains("发行日期") || text.contains("発売日") {
                rec.premiere_date = normalize_date(text);
            } else if text.contains("播放时长") || text.contains("収録時間") {
                rec.runtime_minutes = extract_minutes(text);
            } else if text.contains("系列") || text.contains("シリーズ") {
                rec.series = a_sel
                    .as_ref()
                    .and_then(|s| frag.select(s).next())
                    .map(|a| a.text().collect::<String>())
                    .and_then(|s| clean_text(Some(&s)));
            }
        }
    }

    if let Ok(ov_sel) = Selector::parse("div.panel-body div.row div.col-md-12") {
        for div in doc.select(&ov_sel) {
            let text = div.text().collect::<String>();
            if let Some(clean) = clean_text(Some(&text))
                && clean.chars().count() >= 15
                && !clean.contains("女优")
            {
                rec.overview = Some(clean);
                break;
            }
        }
    }

    if let Ok(sample_sel) = Selector::parse("div.col-xs-12.col-md-12 img.img-responsive") {
        for img in doc.select(&sample_sel) {
            if let Some(src) = img.value().attr("src").and_then(|s| clean_url(Some(s))) {
                rec.sample_images.push(src);
            }
        }
    }

    Some(rec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_jav321_fixture() {
        let html = r#"
        <html><body>
          <div class="panel-heading"><h3>SSIS-001 样本标题</h3></div>
          <div class="panel-body">
            <div class="row">
              <div class="col-md-3"><img class="img-responsive" src="https://pics.dmm.co.jp/ssis00001pl.jpg" /></div>
              <div class="col-md-9">
                <b>女优</b>: <a href="/star/1">河北彩花</a><br />
                <b>标签</b>: <a href="/genre/1">单体作品</a> <a href="/genre/2">美少女</a><br />
                <b>片商</b>: <a href="/company/1">S1</a><br />
                <b>发行日期</b>: 2024-02-14<br />
                <b>播放时长</b>: 120 分钟<br />
              </div>
            </div>
            <div class="row"><div class="col-md-12">这是一段来自 JAV321 的详细介绍文本，用来测试简介提取逻辑。</div></div>
          </div>
        </body></html>
        "#;
        let rec = parse_jav321_html("SSIS-001", html).expect("jav321");
        assert_eq!(rec.actors[0].name, "河北彩花");
        assert_eq!(rec.studio.as_deref(), Some("S1"));
        assert_eq!(rec.premiere_date.as_deref(), Some("2024-02-14"));
        assert_eq!(rec.runtime_minutes, Some(120));
        assert!(
            rec.overview
                .as_deref()
                .unwrap_or_default()
                .contains("JAV321")
        );
    }
}
