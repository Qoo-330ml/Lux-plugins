use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::application::jav::{code_parser::CodeFamily, model::SourceId};

pub const DEFAULT_STASHDB_ENDPOINT: &str = "https://stashdb.org/graphql";
pub const DEFAULT_JAVBUS_BASE_URL: &str = "https://www.javbus.com";
pub const DEFAULT_GFRIENDS_INDEX_URL: &str =
    "https://raw.githubusercontent.com/gfriends/gfriends/master/Filetree.json";
pub const DEFAULT_JAVDB_BASE_URL: &str = "https://javdb.com";
pub const DEFAULT_MISSAV_BASE_URL: &str = "https://missav.ws";
pub const DEFAULT_JAVLIBRARY_BASE_URL: &str = "https://www.javlibrary.com";
pub const DEFAULT_SEVEN_MM_TV_BASE_URL: &str = "https://7mmtv.sx";
pub const DEFAULT_FC2HUB_BASE_URL: &str = "https://javten.com";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginConfig {
    #[serde(default = "default_preferred_language")]
    pub preferred_language: String,
    #[serde(default = "default_title_format")]
    pub title_format: String,
    #[serde(default)]
    pub proxy_url: Option<String>,
    #[serde(default = "default_request_timeout_sec")]
    pub request_timeout_sec: u64,
    #[serde(default = "default_min_request_interval_ms")]
    pub min_request_interval_ms: u64,
    #[serde(default)]
    pub dmm_api_id: Option<String>,
    #[serde(default)]
    pub dmm_affiliate_id: Option<String>,
    #[serde(default)]
    pub tpdb_api_token: Option<String>,
    #[serde(default)]
    pub stashdb_api_key: Option<String>,
    #[serde(default = "default_stashdb_endpoint")]
    pub stashdb_endpoint: String,
    #[serde(default = "default_javbus_base_url")]
    pub javbus_base_url: String,
    #[serde(default)]
    pub fc2cmadb_cookie: Option<String>,
    #[serde(default = "default_true")]
    pub enable_gfriends_avatars: bool,
    #[serde(default = "default_gfriends_index_url")]
    pub gfriends_index_url: String,
    #[serde(default = "default_true")]
    pub enable_amazon_jp_poster: bool,
    #[serde(default = "default_amazon_hash_max_distance")]
    pub amazon_hash_max_distance: u32,
    #[serde(default)]
    pub enable_tier_c_sources: bool,
    #[serde(default = "default_javdb_base_url")]
    pub javdb_base_url: String,
    #[serde(default)]
    pub javdb_cookie: Option<String>,
    #[serde(default = "default_missav_base_url")]
    pub missav_base_url: String,
    #[serde(default = "default_javlibrary_base_url")]
    pub javlibrary_base_url: String,
    #[serde(default = "default_seven_mm_tv_base_url")]
    pub seven_mm_tv_base_url: String,
    #[serde(default = "default_fc2hub_base_url")]
    pub fc2hub_base_url: String,
    #[serde(default)]
    pub custom_source_chains: Option<String>,
    #[serde(default = "default_cache_ttl_hours")]
    pub cache_ttl_hours: u64,
    #[serde(default = "default_negative_cache_ttl_hours")]
    pub negative_cache_ttl_hours: u64,
}

impl Default for PluginConfig {
    fn default() -> Self {
        Self {
            preferred_language: default_preferred_language(),
            title_format: default_title_format(),
            proxy_url: None,
            request_timeout_sec: default_request_timeout_sec(),
            min_request_interval_ms: default_min_request_interval_ms(),
            dmm_api_id: None,
            dmm_affiliate_id: None,
            tpdb_api_token: None,
            stashdb_api_key: None,
            stashdb_endpoint: default_stashdb_endpoint(),
            javbus_base_url: default_javbus_base_url(),
            fc2cmadb_cookie: None,
            enable_gfriends_avatars: true,
            gfriends_index_url: default_gfriends_index_url(),
            enable_amazon_jp_poster: true,
            amazon_hash_max_distance: default_amazon_hash_max_distance(),
            enable_tier_c_sources: false,
            javdb_base_url: default_javdb_base_url(),
            javdb_cookie: None,
            missav_base_url: default_missav_base_url(),
            javlibrary_base_url: default_javlibrary_base_url(),
            seven_mm_tv_base_url: default_seven_mm_tv_base_url(),
            fc2hub_base_url: default_fc2hub_base_url(),
            custom_source_chains: None,
            cache_ttl_hours: default_cache_ttl_hours(),
            negative_cache_ttl_hours: default_negative_cache_ttl_hours(),
        }
    }
}

impl PluginConfig {
    pub fn load_from_env() -> Self {
        let Some(path) = std::env::var_os("LUX_PLUGIN_CONFIG_PATH")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
        else {
            return Self::default();
        };
        Self::load_from_path(&path)
    }

    pub fn load_from_path(path: &Path) -> Self {
        let Ok(raw) = fs::read_to_string(path) else {
            return Self::default();
        };
        let mut parsed: Self = serde_json::from_str(&raw).unwrap_or_default();
        parsed.sanitize();
        parsed
    }

    pub fn sanitize(&mut self) {
        self.request_timeout_sec = self.request_timeout_sec.clamp(3, 60);
        self.min_request_interval_ms = self.min_request_interval_ms.clamp(0, 5_000);
        self.amazon_hash_max_distance = self.amazon_hash_max_distance.clamp(0, 24);
        self.cache_ttl_hours = self.cache_ttl_hours.clamp(1, 720);
        self.negative_cache_ttl_hours = self.negative_cache_ttl_hours.clamp(1, 72);
        self.proxy_url = clean_optional_str(self.proxy_url.take());
        self.dmm_api_id = clean_optional_str(self.dmm_api_id.take());
        self.dmm_affiliate_id = clean_optional_str(self.dmm_affiliate_id.take());
        self.tpdb_api_token = clean_optional_str(self.tpdb_api_token.take());
        self.stashdb_api_key = clean_optional_str(self.stashdb_api_key.take());
        self.fc2cmadb_cookie = clean_optional_str(self.fc2cmadb_cookie.take());
        self.javdb_cookie = clean_optional_str(self.javdb_cookie.take());
        self.custom_source_chains = clean_optional_str(self.custom_source_chains.take());
        self.stashdb_endpoint = clean_base_url(&self.stashdb_endpoint, DEFAULT_STASHDB_ENDPOINT);
        self.javbus_base_url = clean_base_url(&self.javbus_base_url, DEFAULT_JAVBUS_BASE_URL);
        self.gfriends_index_url =
            clean_base_url(&self.gfriends_index_url, DEFAULT_GFRIENDS_INDEX_URL);
        self.javdb_base_url = clean_base_url(&self.javdb_base_url, DEFAULT_JAVDB_BASE_URL);
        self.missav_base_url = clean_base_url(&self.missav_base_url, DEFAULT_MISSAV_BASE_URL);
        self.javlibrary_base_url =
            clean_base_url(&self.javlibrary_base_url, DEFAULT_JAVLIBRARY_BASE_URL);
        self.seven_mm_tv_base_url =
            clean_base_url(&self.seven_mm_tv_base_url, DEFAULT_SEVEN_MM_TV_BASE_URL);
        self.fc2hub_base_url = clean_base_url(&self.fc2hub_base_url, DEFAULT_FC2HUB_BASE_URL);
    }

    pub fn prefer_zh_cn(&self, request_lang: Option<&str>) -> bool {
        let lang = request_lang
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or(&self.preferred_language);
        lang.to_ascii_lowercase().starts_with("zh")
    }

    pub fn has_dmm_api(&self) -> bool {
        self.dmm_api_id.is_some() && self.dmm_affiliate_id.is_some()
    }

    pub fn has_tpdb(&self) -> bool {
        self.tpdb_api_token.is_some()
    }

    pub fn has_stashdb(&self) -> bool {
        self.stashdb_api_key.is_some()
    }

    pub fn has_fc2cmadb(&self) -> bool {
        self.fc2cmadb_cookie.is_some()
    }

    /// Returns the effective ordered source chain for a given catalog code family,
    /// applying optional user overrides and filtering out disabled Tier C or unconfigured
    /// credential-gated sources.
    pub fn source_chain_for(&self, family: CodeFamily) -> Vec<SourceId> {
        let overrides = self.parse_custom_chains();
        let raw_chain = overrides
            .get(family.as_key())
            .cloned()
            .unwrap_or_else(|| default_source_chain(family));

        raw_chain
            .into_iter()
            .filter(|source| self.is_source_enabled(*source))
            .collect()
    }

    pub fn is_source_enabled(&self, source: SourceId) -> bool {
        if source.is_tier_c() && !self.enable_tier_c_sources {
            return false;
        }
        match source {
            SourceId::Tpdb => self.has_tpdb(),
            SourceId::StashDb => self.has_stashdb(),
            SourceId::Fc2Cmadb => self.has_fc2cmadb(),
            _ => true,
        }
    }

    /// Returns a redacted configuration summary safe for `plugin.health` / stderr logs.
    pub fn health_summary(&self) -> String {
        format!(
            "lang={}, proxy={}, dmmApi={}, tpdb={}, stashdb={}, fc2cmadb={}, gfriends={}, amazonJp={}, tierC={}",
            self.preferred_language,
            self.proxy_url.is_some(),
            self.has_dmm_api(),
            self.has_tpdb(),
            self.has_stashdb(),
            self.has_fc2cmadb(),
            self.enable_gfriends_avatars,
            self.enable_amazon_jp_poster,
            self.enable_tier_c_sources
        )
    }

    fn parse_custom_chains(&self) -> BTreeMap<String, Vec<SourceId>> {
        let Some(raw) = self.custom_source_chains.as_deref() else {
            return BTreeMap::new();
        };
        let Ok(map) = serde_json::from_str::<BTreeMap<String, Vec<String>>>(raw) else {
            return BTreeMap::new();
        };
        let mut parsed = BTreeMap::new();
        for (family_key, names) in map {
            let sources: Vec<SourceId> = names
                .iter()
                .filter_map(|name| SourceId::parse_key(name))
                .collect();
            if !sources.is_empty() {
                parsed.insert(family_key.trim().to_ascii_lowercase(), sources);
            }
        }
        parsed
    }
}

/// Default source chains aligned with the multi-source priority strategy.
pub fn default_source_chain(family: CodeFamily) -> Vec<SourceId> {
    match family {
        CodeFamily::Censored => vec![
            SourceId::JavBus,
            SourceId::Dmm,
            SourceId::AvBase,
            SourceId::Jav321,
            SourceId::Tpdb,
            SourceId::MissAv,
            SourceId::SevenMmTv,
            SourceId::JavLibrary,
            SourceId::JavDb,
        ],
        CodeFamily::UncensoredDate => vec![
            SourceId::OnePondo,
            SourceId::TenMusume,
            SourceId::Pacopacomama,
            SourceId::Caribbeancom,
            SourceId::CaribbeancomPr,
            SourceId::JavBus,
            SourceId::SevenMmTv,
            SourceId::JavDb,
        ],
        CodeFamily::UncensoredStudio => vec![
            SourceId::Heyzo,
            SourceId::JavBus,
            SourceId::SevenMmTv,
            SourceId::JavDb,
            SourceId::AvBase,
            SourceId::Dmm,
        ],
        CodeFamily::Amateur => vec![
            SourceId::MgStage,
            SourceId::AvBase,
            SourceId::Jav321,
            SourceId::MissAv,
            SourceId::SevenMmTv,
            SourceId::JavDb,
            SourceId::Dmm,
        ],
        CodeFamily::Vr => vec![SourceId::Dmm, SourceId::JavBus, SourceId::JavDb],
        CodeFamily::Fc2 => vec![
            SourceId::Fc2Official,
            SourceId::Fc2Cmadb,
            SourceId::MissAv,
            SourceId::Fc2Hub,
        ],
        CodeFamily::Western => vec![SourceId::Tpdb, SourceId::StashDb],
        CodeFamily::Domestic => vec![SourceId::Madouqu, SourceId::XChina],
    }
}

fn clean_optional_str(value: Option<String>) -> Option<String> {
    value.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
}

fn clean_base_url(value: &str, fallback: &str) -> String {
    let trimmed = value.trim().trim_end_matches('/');
    if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        trimmed.to_owned()
    } else {
        fallback.to_owned()
    }
}

fn default_preferred_language() -> String {
    "zh-CN".to_owned()
}
fn default_title_format() -> String {
    "code_title".to_owned()
}
fn default_request_timeout_sec() -> u64 {
    15
}
fn default_min_request_interval_ms() -> u64 {
    500
}
fn default_stashdb_endpoint() -> String {
    DEFAULT_STASHDB_ENDPOINT.to_owned()
}
fn default_javbus_base_url() -> String {
    DEFAULT_JAVBUS_BASE_URL.to_owned()
}
fn default_gfriends_index_url() -> String {
    DEFAULT_GFRIENDS_INDEX_URL.to_owned()
}
fn default_amazon_hash_max_distance() -> u32 {
    12
}
fn default_javdb_base_url() -> String {
    DEFAULT_JAVDB_BASE_URL.to_owned()
}
fn default_missav_base_url() -> String {
    DEFAULT_MISSAV_BASE_URL.to_owned()
}
fn default_javlibrary_base_url() -> String {
    DEFAULT_JAVLIBRARY_BASE_URL.to_owned()
}
fn default_seven_mm_tv_base_url() -> String {
    DEFAULT_SEVEN_MM_TV_BASE_URL.to_owned()
}
fn default_fc2hub_base_url() -> String {
    DEFAULT_FC2HUB_BASE_URL.to_owned()
}
fn default_cache_ttl_hours() -> u64 {
    168
}
fn default_negative_cache_ttl_hours() -> u64 {
    6
}
fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_chains_exclude_tier_c_until_explicitly_enabled() {
        let mut cfg = PluginConfig::default();
        let censored_default = cfg.source_chain_for(CodeFamily::Censored);
        assert_eq!(
            censored_default,
            vec![
                SourceId::JavBus,
                SourceId::Dmm,
                SourceId::AvBase,
                SourceId::Jav321
            ]
        );
        assert!(!censored_default.contains(&SourceId::JavDb));
        assert!(!censored_default.contains(&SourceId::MissAv));

        cfg.enable_tier_c_sources = true;
        let censored_all = cfg.source_chain_for(CodeFamily::Censored);
        assert!(censored_all.contains(&SourceId::JavDb));
        assert!(censored_all.contains(&SourceId::MissAv));
        assert!(censored_all.contains(&SourceId::SevenMmTv));
        assert!(censored_all.contains(&SourceId::JavLibrary));
    }

    #[test]
    fn custom_source_chain_override_respects_tier_c_gate() {
        let mut cfg = PluginConfig {
            custom_source_chains: Some(r#"{"censored":["dmm","javdb","javbus"]}"#.to_owned()),
            enable_tier_c_sources: false,
            ..PluginConfig::default()
        };
        assert_eq!(
            cfg.source_chain_for(CodeFamily::Censored),
            vec![SourceId::Dmm, SourceId::JavBus]
        );
        cfg.enable_tier_c_sources = true;
        assert_eq!(
            cfg.source_chain_for(CodeFamily::Censored),
            vec![SourceId::Dmm, SourceId::JavDb, SourceId::JavBus]
        );
    }
}
