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

const MGS_BASE: &str = "https://www.mgstage.com";

pub struct MgStageSource;

#[async_trait]
impl JavSource for MgStageSource {
    fn id(&self) -> SourceId {
        SourceId::MgStage
    }

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        _config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError> {
        let url = format!(
            "{MGS_BASE}/product/product_detail/{}/",
            urlencoding::encode(&code.canonical)
        );
        let html = http
            .get_text(SourceId::MgStage, &url, Some("adc=1"), Some(MGS_BASE), &[])
            .await?;
        Ok(parse_mgs_html(&code.canonical, &html))
    }
}

pub fn parse_mgs_html(code: &str, html: &str) -> Option<JavRecord> {
    let doc = Html::parse_document(html);
    let title = Selector::parse("h1.tag")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));

    let cover_url = Selector::parse("a#EnlargeImage, a.link_magnify")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .and_then(|e| e.value().attr("href"))
        .and_then(|s| clean_url(Some(s)))
        .or_else(|| {
            Selector::parse("div.detail_photo img")
                .ok()
                .and_then(|s| doc.select(&s).next())
                .and_then(|img| img.value().attr("src"))
                .and_then(|s| clean_url(Some(s)))
        });

    if title.is_none() && cover_url.is_none() {
        return None;
    }

    let overview = Selector::parse("p.txt.introduction")
        .ok()
        .and_then(|s| doc.select(&s).next())
        .map(|e| e.text().collect::<String>())
        .and_then(|s| clean_text(Some(&s)));

    let mut rec = JavRecord {
        code: code.to_owned(),
        source: Some(SourceId::MgStage),
        title: title.clone(),
        original_title: title,
        overview,
        cover_url,
        original_language: Some("ja".to_owned()),
        country: Some("JP".to_owned()),
        website: Some(format!("{MGS_BASE}/product/product_detail/{code}/")),
        external_ids: BTreeMap::from([("mgstage".to_owned(), code.to_owned())]),
        ..JavRecord::default()
    };

    if let (Ok(tr_sel), Ok(th_sel), Ok(td_sel), Ok(a_sel)) = (
        Selector::parse("table.detail_data tr"),
        Selector::parse("th"),
        Selector::parse("td"),
        Selector::parse("a"),
    ) {
        for tr in doc.select(&tr_sel) {
            let Some(th) = tr.select(&th_sel).next() else {
                continue;
            };
            let Some(td) = tr.select(&td_sel).next() else {
                continue;
            };
            let label = th.text().collect::<String>();
            let val = td.text().collect::<String>();
            if label.contains("出演") {
                let mut found_links = false;
                for a in td.select(&a_sel) {
                    if let Some(name) = clean_text(Some(&a.text().collect::<String>())) {
                        found_links = true;
                        rec.actors.push(JavActor {
                            id: format!("mgs-{}", stable_slug(&name)),
                            name,
                            profile_url: None,
                        });
                    }
                }
                if !found_links && let Some(name) = clean_text(Some(&val)) {
                    rec.actors.push(JavActor {
                        id: format!("mgs-{}", stable_slug(&name)),
                        name,
                        profile_url: None,
                    });
                }
            } else if label.contains("メーカー") {
                rec.studio = clean_text(Some(&val));
            } else if label.contains("収録時間") {
                rec.runtime_minutes = extract_minutes(&val);
            } else if label.contains("配信開始日") || label.contains("商品発売日") {
                if rec.premiere_date.is_none() {
                    rec.premiere_date = normalize_date(&val);
                }
            } else if label.contains("シリーズ") {
                rec.series = clean_text(Some(&val));
            } else if label.contains("レーベル") {
                rec.label = clean_text(Some(&val));
            } else if label.contains("ジャンル") {
                for a in td.select(&a_sel) {
                    if let Some(g) = clean_text(Some(&a.text().collect::<String>())) {
                        rec.genres.push(g);
                    }
                }
            }
        }
    }

    if let Ok(sample_sel) = Selector::parse("a.sample_image") {
        for a in doc.select(&sample_sel) {
            if let Some(href) = a.value().attr("href").and_then(|s| clean_url(Some(s))) {
                rec.sample_images.push(href);
            }
        }
    }

    Some(rec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_mgstage_detail_fixture() {
        let html = r#"
        <html><body>
          <h1 class="tag">マジ軟派、初撮。 2810</h1>
          <a id="EnlargeImage" href="https://image.mgstage.com/images/nanpatv/200gana/2810/pb_e_200gana-2810.jpg"></a>
          <p class="txt introduction">素人ナンパのサンプル紹介文</p>
          <table class="detail_data">
            <tr><th>出演：</th><td><a href="/a">みお</a></td></tr>
            <tr><th>メーカー：</th><td>ナンパTV</td></tr>
            <tr><th>収録時間：</th><td>68min</td></tr>
            <tr><th>配信開始日：</th><td>2023/11/20</td></tr>
            <tr><th>シリーズ：</th><td>マジ軟派、初撮。</td></tr>
            <tr><th>ジャンル：</th><td><a href="/g1">素人</a><a href="/g2">ナンパ</a></td></tr>
          </table>
          <a class="sample_image" href="https://image.mgstage.com/sample_1.jpg"></a>
        </body></html>
        "#;
        let rec = parse_mgs_html("200GANA-2810", html).expect("mgs");
        assert_eq!(rec.title.as_deref(), Some("マジ軟派、初撮。 2810"));
        assert_eq!(rec.premiere_date.as_deref(), Some("2023-11-20"));
        assert_eq!(rec.runtime_minutes, Some(68));
        assert_eq!(rec.studio.as_deref(), Some("ナンパTV"));
        assert_eq!(rec.actors[0].name, "みお");
        assert_eq!(rec.genres, vec!["素人", "ナンパ"]);
    }
}
