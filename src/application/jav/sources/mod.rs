pub mod avbase;
pub mod dmm_api;
pub mod domestic;
pub mod fc2;
pub mod jav321;
pub mod javbus;
pub mod mgs;
pub mod tier_c;
pub mod uncensored;
pub mod western;

use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use url::Url;

use crate::application::jav::{
    code_parser::{CodeFamily, ParsedCode, UncensoredDateSite},
    config::PluginConfig,
    http::{FetchError, HttpClient},
    model::{JavRecord, SourceId, merge_records},
};

#[async_trait]
pub trait JavSource: Send + Sync {
    fn id(&self) -> SourceId;

    async fn fetch(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Result<Option<JavRecord>, FetchError>;
}

pub struct SourceRegistry {
    sources: HashMap<SourceId, Arc<dyn JavSource>>,
}

impl Default for SourceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SourceRegistry {
    pub fn new() -> Self {
        let mut registry = Self {
            sources: HashMap::new(),
        };
        // Tier A
        registry.register(Arc::new(javbus::JavBusSource));
        registry.register(Arc::new(dmm_api::DmmSource));
        registry.register(Arc::new(avbase::AvBaseSource));
        registry.register(Arc::new(jav321::Jav321Source));
        registry.register(Arc::new(mgs::MgStageSource));
        registry.register(Arc::new(fc2::Fc2OfficialSource));
        registry.register(Arc::new(uncensored::DateJsonStudioSource {
            source_id: SourceId::OnePondo,
            host: "www.1pondo.tv",
            studio_name: "一本道",
        }));
        registry.register(Arc::new(uncensored::DateJsonStudioSource {
            source_id: SourceId::TenMusume,
            host: "www.10musume.com",
            studio_name: "天然むすめ",
        }));
        registry.register(Arc::new(uncensored::DateJsonStudioSource {
            source_id: SourceId::Pacopacomama,
            host: "www.pacopacomama.com",
            studio_name: "パコパコママ",
        }));
        registry.register(Arc::new(uncensored::CaribbeanSource { pr_variant: false }));
        registry.register(Arc::new(uncensored::CaribbeanSource { pr_variant: true }));
        registry.register(Arc::new(uncensored::HeyzoSource));
        registry.register(Arc::new(western::TpdbSource));
        registry.register(Arc::new(western::StashDbSource));
        // Tier B
        registry.register(Arc::new(fc2::Fc2CmadbSource));
        registry.register(Arc::new(domestic::MadouquSource));
        registry.register(Arc::new(domestic::XChinaSource));
        // Tier C (disabled by default via PluginConfig::enable_tier_c_sources)
        registry.register(Arc::new(tier_c::JavDbSource));
        registry.register(Arc::new(tier_c::MissAvSource));
        registry.register(Arc::new(tier_c::JavLibrarySource));
        registry.register(Arc::new(tier_c::SevenMmTvSource));
        registry.register(Arc::new(fc2::Fc2HubSource));
        registry
    }

    pub fn register(&mut self, source: Arc<dyn JavSource>) {
        self.sources.insert(source.id(), source);
    }

    pub fn source_count(&self) -> usize {
        self.sources.len()
    }

    /// Executes the category priority chain for `code`, gracefully skipping not-found or
    /// anti-bot-blocked sources, and field-merges up to 2 hits to maximize metadata completeness.
    pub async fn scrape(
        &self,
        code: &ParsedCode,
        http: &HttpClient,
        config: &PluginConfig,
    ) -> Option<JavRecord> {
        let mut chain = config.source_chain_for(code.family);
        prioritize_date_site_hint(&mut chain, code);

        let mut collected: Vec<JavRecord> = Vec::new();
        for source_id in chain {
            let Some(adapter) = self.sources.get(&source_id) else {
                continue;
            };
            match adapter.fetch(code, http, config).await {
                Ok(Some(rec)) if rec.has_any_metadata() => {
                    collected.push(rec);
                    if let Some(merged) = merge_records(&code.canonical, &collected) {
                        // Stop early once core fields + overview are complete, or after 3 hits.
                        if merged.is_meaningful()
                            && ((merged.has_core_fields() && merged.overview.is_some())
                                || collected.len() >= 3)
                        {
                            return Some(merged);
                        }
                    }
                }
                Ok(_) | Err(FetchError::NotFound(_)) => {}
                Err(FetchError::AntiBotBlocked {
                    source_id,
                    retry_after_secs,
                }) => {
                    eprintln!(
                        "[org.lux.jav] source {} blocked by anti-bot/rate-limit, cooling down {}s and falling back",
                        source_id.as_key(),
                        retry_after_secs
                    );
                }
                Err(FetchError::Cooldown { source_id, .. }) => {
                    eprintln!(
                        "[org.lux.jav] source {} skipped (cooldown active)",
                        source_id.as_key()
                    );
                }
                Err(err) => {
                    eprintln!("[org.lux.jav] source warning: {err}");
                }
            }
        }
        merge_records(&code.canonical, &collected).filter(JavRecord::is_meaningful)
    }
}

fn prioritize_date_site_hint(chain: &mut Vec<SourceId>, code: &ParsedCode) {
    if code.family != CodeFamily::UncensoredDate {
        return;
    }
    let Some(hint) = code.date_site_hint else {
        return;
    };
    let preferred = match hint {
        UncensoredDateSite::OnePondo => SourceId::OnePondo,
        UncensoredDateSite::TenMusume => SourceId::TenMusume,
        UncensoredDateSite::Pacopacomama => SourceId::Pacopacomama,
        UncensoredDateSite::Caribbeancom => SourceId::Caribbeancom,
        UncensoredDateSite::CaribbeancomPr => SourceId::CaribbeancomPr,
    };
    if let Some(pos) = chain.iter().position(|s| *s == preferred)
        && pos > 0
    {
        let item = chain.remove(pos);
        chain.insert(0, item);
    }
}

/// Extracts `YYYY-MM-DD` from common date strings (`2024/02/14`, `2024-02-14 10:00:00`, etc.).
pub fn normalize_date(raw: &str) -> Option<String> {
    let digits: Vec<char> = raw.chars().collect();
    for i in 0..digits.len() {
        if i + 10 <= digits.len()
            && digits[i..i + 4].iter().all(|c| c.is_ascii_digit())
            && matches!(digits[i + 4], '-' | '/' | '.')
            && digits[i + 5..i + 7].iter().all(|c| c.is_ascii_digit())
            && matches!(digits[i + 7], '-' | '/' | '.')
            && digits[i + 8..i + 10].iter().all(|c| c.is_ascii_digit())
        {
            let year: String = digits[i..i + 4].iter().collect();
            let month: String = digits[i + 5..i + 7].iter().collect();
            let day: String = digits[i + 8..i + 10].iter().collect();
            if let (Ok(y), Ok(m), Ok(d)) = (
                year.parse::<u32>(),
                month.parse::<u32>(),
                day.parse::<u32>(),
            ) && (1980..=2099).contains(&y)
                && (1..=12).contains(&m)
                && (1..=31).contains(&d)
            {
                return Some(format!("{y:04}-{m:02}-{d:02}"));
            }
        }
    }
    None
}

/// Extracts integer minutes from runtime strings (`120分`, `120分鐘`, `68min`, `01:30:00`).
pub fn extract_minutes(raw: &str) -> Option<i32> {
    let trimmed = raw.trim();
    // Handle HH:MM:SS format
    let parts: Vec<&str> = trimmed.split(':').collect();
    if parts.len() == 3
        && let (Ok(h), Ok(m)) = (
            parts[0].trim().parse::<i32>(),
            parts[1].trim().parse::<i32>(),
        )
    {
        let total = h.saturating_mul(60).saturating_add(m);
        if total > 0 && total < 2000 {
            return Some(total);
        }
    }
    let mut num = String::new();
    for ch in trimmed.chars() {
        if ch.is_ascii_digit() {
            num.push(ch);
        } else if !num.is_empty() {
            break;
        }
    }
    let mins = num.parse::<i32>().ok()?;
    (mins > 0 && mins < 2000).then_some(mins)
}

/// Resolves relative or protocol-relative URLs against a base URL.
pub fn resolve_url(base: &str, href: &str) -> Option<String> {
    let trimmed = href.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        return Some(trimmed.to_owned());
    }
    if let Some(rest) = trimmed.strip_prefix("//") {
        return Some(format!("https://{rest}"));
    }
    let base_url = Url::parse(base).ok()?;
    base_url.join(trimmed).ok().map(String::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::jav::code_parser::parse_code;

    struct StubSource {
        id: SourceId,
        result: Result<Option<JavRecord>, &'static str>,
    }

    #[async_trait]
    impl JavSource for StubSource {
        fn id(&self) -> SourceId {
            self.id
        }

        async fn fetch(
            &self,
            _code: &ParsedCode,
            _http: &HttpClient,
            _config: &PluginConfig,
        ) -> Result<Option<JavRecord>, FetchError> {
            match &self.result {
                Ok(rec) => Ok(rec.clone()),
                Err("antibot") => Err(FetchError::AntiBotBlocked {
                    source_id: self.id,
                    retry_after_secs: 180,
                }),
                Err(_) => Err(FetchError::NotFound(self.id)),
            }
        }
    }

    #[tokio::test]
    async fn registry_registers_all_22_sources_and_falls_back_past_antibot_block() {
        let default_registry = SourceRegistry::new();
        assert_eq!(default_registry.source_count(), 22);

        let mut registry = SourceRegistry {
            sources: HashMap::new(),
        };
        registry.register(Arc::new(StubSource {
            id: SourceId::JavBus,
            result: Err("antibot"),
        }));
        registry.register(Arc::new(StubSource {
            id: SourceId::Dmm,
            result: Ok(Some(JavRecord {
                code: "SSIS-001".to_owned(),
                source: Some(SourceId::Dmm),
                title: Some("DMM Fallback Title".to_owned()),
                premiere_date: Some("2024-02-14".to_owned()),
                studio: Some("S1".to_owned()),
                cover_url: Some("https://pics.dmm.co.jp/ssis00001pl.jpg".to_owned()),
                genres: vec!["美少女".to_owned()],
                ..JavRecord::default()
            })),
        }));
        registry.register(Arc::new(StubSource {
            id: SourceId::AvBase,
            result: Ok(Some(JavRecord {
                code: "SSIS-001".to_owned(),
                source: Some(SourceId::AvBase),
                overview: Some("Merged overview from AvBase".to_owned()),
                actors: vec![crate::application::jav::model::JavActor {
                    id: "avb-1".to_owned(),
                    name: "河北彩花".to_owned(),
                    profile_url: None,
                }],
                ..JavRecord::default()
            })),
        }));

        let config = PluginConfig::default();
        let http = HttpClient::from_config(&config).expect("http");
        let parsed = parse_code("SSIS-001.mp4", None, None).expect("parsed");
        let merged = registry
            .scrape(&parsed, &http, &config)
            .await
            .expect("merged result");

        assert_eq!(merged.sources_used, vec![SourceId::Dmm, SourceId::AvBase]);
        assert_eq!(merged.title.as_deref(), Some("DMM Fallback Title"));
        assert_eq!(
            merged.overview.as_deref(),
            Some("Merged overview from AvBase")
        );
        assert_eq!(merged.actors[0].name, "河北彩花");
    }
}
