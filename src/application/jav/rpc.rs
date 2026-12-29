use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::{
    application::{
        jav::{
            code_parser::parse_code,
            config::PluginConfig,
            enhancers::{GfriendsIndex, try_upgrade_poster_from_amazon_jp},
            http::HttpClient,
            model::{
                JavRecord, record_to_bundle_json, record_to_credits_json,
                record_to_external_ids_json, record_to_images_json, record_to_metadata_json,
                record_to_search_result, record_to_trailers_json,
            },
            sources::SourceRegistry,
        },
        plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError},
    },
    plugin_sdk::HostRpcClient,
};

pub const PLUGIN_ID: &str = "org.lux.jav";
pub const PLUGIN_NAME: &str = "JAV 多源元数据插件";
pub const PLUGIN_VERSION: &str = "0.1.1";

const PLUGIN_HELLO_METHOD: &str = "plugin.hello";
const PLUGIN_HEALTH_METHOD: &str = "plugin.health";
const PLUGIN_CONFIG_CHANGED_METHOD: &str = "plugin.config_changed";
const PLUGIN_SHUTDOWN_METHOD: &str = "plugin.shutdown";

const GFRIENDS_KV_KEY: &str = "gfriends:index:v1";
const GFRIENDS_CACHE_TTL_SECS: u64 = 7 * 24 * 3600;
const MEMORY_CACHE_CAPACITY: usize = 512;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CachedRecordEntry {
    expires_at: u64,
    record: Option<JavRecord>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CachedGfriendsEntry {
    expires_at: u64,
    tree: Value,
}

#[async_trait]
pub trait CacheStore: Send + Sync {
    async fn get(&self, key: &str) -> Option<Value>;
    async fn set(&self, key: &str, value: Value);
}

/// Bounded in-memory cache store used in standalone/v1 mode and as L1 cache in UDS mode.
#[derive(Default)]
pub struct MemoryCacheStore {
    entries: RwLock<HashMap<String, Value>>,
}

impl MemoryCacheStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl CacheStore for MemoryCacheStore {
    async fn get(&self, key: &str) -> Option<Value> {
        self.entries.read().await.get(key).cloned()
    }

    async fn set(&self, key: &str, value: Value) {
        let mut guard = self.entries.write().await;
        if guard.len() >= MEMORY_CACHE_CAPACITY && !guard.contains_key(key) {
            if let Some(evict_key) = guard
                .keys()
                .find(|k| k.as_str() != GFRIENDS_KV_KEY)
                .cloned()
            {
                guard.remove(&evict_key);
            }
        }
        guard.insert(key.to_owned(), value);
    }
}

/// Hybrid cache backed by local memory plus optional Lux `host.kv.get` / `host.kv.set`
/// reverse RPC over UDS when the host exposes `--host-socket`.
pub struct HybridCacheStore {
    memory: MemoryCacheStore,
    host_rpc: Option<HostRpcClient>,
}

impl HybridCacheStore {
    pub fn new(host_rpc: Option<HostRpcClient>) -> Self {
        Self {
            memory: MemoryCacheStore::new(),
            host_rpc,
        }
    }
}

#[async_trait]
impl CacheStore for HybridCacheStore {
    async fn get(&self, key: &str) -> Option<Value> {
        if let Some(val) = self.memory.get(key).await {
            return Some(val);
        }
        let host = self.host_rpc.as_ref()?;
        let res = host
            .call("host.kv.get", json!({ "key": key }), Duration::from_secs(3))
            .await
            .ok()?;
        if res.get("found").and_then(Value::as_bool) == Some(true) {
            let val = res.get("value")?.clone();
            self.memory.set(key, val.clone()).await;
            return Some(val);
        }
        None
    }

    async fn set(&self, key: &str, value: Value) {
        self.memory.set(key, value.clone()).await;
        if let Some(host) = self.host_rpc.as_ref() {
            let _ = host
                .call(
                    "host.kv.set",
                    json!({ "key": key, "value": value }),
                    Duration::from_secs(3),
                )
                .await;
        }
    }
}

struct RuntimeState {
    config: PluginConfig,
    http: HttpClient,
}

pub struct JavPluginService {
    state: RwLock<RuntimeState>,
    registry: SourceRegistry,
    gfriends: GfriendsIndex,
    cache: Arc<dyn CacheStore>,
}

impl JavPluginService {
    pub fn new(
        config: PluginConfig,
        registry: SourceRegistry,
        cache: Arc<dyn CacheStore>,
    ) -> Result<Self, String> {
        let http = HttpClient::from_config(&config)?;
        Ok(Self {
            state: RwLock::new(RuntimeState { config, http }),
            registry,
            gfriends: GfriendsIndex::new(),
            cache,
        })
    }

    pub async fn reload_config(&self, new_config: PluginConfig) -> Result<(), String> {
        let new_http = HttpClient::from_config(&new_config)?;
        let mut guard = self.state.write().await;
        guard.config = new_config;
        guard.http = new_http;
        Ok(())
    }

    /// Handles a single incoming JSON-RPC request and returns `(response, should_exit)`.
    pub async fn handle_request(&self, req: PluginRequest) -> (PluginResponse, bool) {
        let id = req.id;
        let params = req.params;
        match req.method.as_str() {
            PLUGIN_HELLO_METHOD => {
                let result = json!({
                    "id": PLUGIN_ID,
                    "name": PLUGIN_NAME,
                    "version": PLUGIN_VERSION,
                    "apiVersion": 1,
                    "supportsConfigReload": true,
                    "capabilities": [
                        "metadata.search",
                        "metadata.get",
                        "metadata.bundle",
                        "metadata.images",
                        "metadata.credits",
                        "metadata.externalIds",
                        "metadata.trailers"
                    ]
                });
                (ok_response(id, result), false)
            }
            PLUGIN_HEALTH_METHOD => {
                let summary = self.state.read().await.config.health_summary();
                (
                    ok_response(
                        id,
                        json!({
                            "status": "ok",
                            "message": format!(
                                "ready (sources={}, {})",
                                self.registry.source_count(),
                                summary
                            )
                        }),
                    ),
                    false,
                )
            }
            PLUGIN_CONFIG_CHANGED_METHOD => {
                let reloaded = PluginConfig::load_from_env();
                match self.reload_config(reloaded).await {
                    Ok(()) => (ok_response(id, json!({ "reloaded": true })), false),
                    Err(err) => (err_response(id, "PLUGIN_CONFIG_INVALID", err), false),
                }
            }
            PLUGIN_SHUTDOWN_METHOD => (ok_response(id, json!({ "accepted": true })), true),
            "metadata.search" => (self.handle_search(id, &params).await, false),
            "metadata.get" => (self.handle_get(id, &params).await, false),
            "metadata.bundle" => (self.handle_bundle(id, &params).await, false),
            "metadata.images" => (self.handle_images(id, &params).await, false),
            "metadata.credits" => (self.handle_credits(id, &params).await, false),
            "metadata.externalIds" => (self.handle_external_ids(id, &params).await, false),
            "metadata.trailers" => (self.handle_trailers(id, &params).await, false),
            other => (
                err_response(
                    id,
                    "METHOD_NOT_FOUND",
                    format!("unsupported method: {other}"),
                ),
                false,
            ),
        }
    }

    async fn snapshot_runtime(&self) -> (PluginConfig, HttpClient) {
        let guard = self.state.read().await;
        (guard.config.clone(), guard.http.clone())
    }

    async fn handle_search(&self, id: String, params: &Value) -> PluginResponse {
        let item_type = params
            .get("itemType")
            .and_then(Value::as_str)
            .unwrap_or("Movie");
        if !item_type.eq_ignore_ascii_case("Movie") {
            return ok_response(id, json!({ "items": [] }));
        }
        let query = params
            .get("query")
            .or_else(|| params.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let raw_name = params
            .get("rawName")
            .and_then(Value::as_str)
            .unwrap_or(query);
        let year = params
            .get("year")
            .and_then(Value::as_i64)
            .and_then(|y| i32::try_from(y).ok());

        let Some(parsed) = parse_code(raw_name, Some(query), year) else {
            return ok_response(id, json!({ "items": [] }));
        };

        let (config, http) = self.snapshot_runtime().await;
        let Some(record) = self.resolve_record(&parsed, false, &config, &http).await else {
            return ok_response(id, json!({ "items": [] }));
        };
        let item = record_to_search_result(&record, Some(&parsed), &config);
        ok_response(id, json!({ "items": [item] }))
    }

    async fn handle_get(&self, id: String, params: &Value) -> PluginResponse {
        let Some(provider_id) = extract_provider_id(params) else {
            return err_response(id, "PLUGIN_INVALID_REQUEST", "providerId is required");
        };
        let request_lang = params.get("language").and_then(Value::as_str);
        let Some(parsed) = parse_code(provider_id, None, None) else {
            return err_response(id, "PLUGIN_PROVIDER_NOT_FOUND", "unrecognized JAV code");
        };
        let (config, http) = self.snapshot_runtime().await;
        match self.resolve_record(&parsed, true, &config, &http).await {
            Some(record) => ok_response(
                id,
                json!({
                    "metadata": record_to_metadata_json(&record, &config, request_lang)
                }),
            ),
            None => err_response(
                id,
                "PLUGIN_PROVIDER_NOT_FOUND",
                format!("no metadata found for {}", parsed.canonical),
            ),
        }
    }

    async fn handle_bundle(&self, id: String, params: &Value) -> PluginResponse {
        let Some(provider_id) = extract_provider_id(params) else {
            return err_response(id, "PLUGIN_INVALID_REQUEST", "providerId is required");
        };
        let request_lang = params.get("language").and_then(Value::as_str);
        let Some(parsed) = parse_code(provider_id, None, None) else {
            return err_response(id, "PLUGIN_PROVIDER_NOT_FOUND", "unrecognized JAV code");
        };
        let (config, http) = self.snapshot_runtime().await;
        match self.resolve_record(&parsed, true, &config, &http).await {
            Some(record) => ok_response(id, record_to_bundle_json(&record, &config, request_lang)),
            None => err_response(
                id,
                "PLUGIN_PROVIDER_NOT_FOUND",
                format!("no metadata found for {}", parsed.canonical),
            ),
        }
    }

    async fn handle_images(&self, id: String, params: &Value) -> PluginResponse {
        let Some(provider_id) = extract_provider_id(params) else {
            return err_response(id, "PLUGIN_INVALID_REQUEST", "providerId is required");
        };
        let Some(parsed) = parse_code(provider_id, None, None) else {
            return ok_response(id, json!({ "images": [], "originalLanguageMode": false }));
        };
        let (config, http) = self.snapshot_runtime().await;
        match self.resolve_record(&parsed, true, &config, &http).await {
            Some(record) => ok_response(id, record_to_images_json(&record)),
            None => ok_response(id, json!({ "images": [], "originalLanguageMode": false })),
        }
    }

    async fn handle_credits(&self, id: String, params: &Value) -> PluginResponse {
        let Some(provider_id) = extract_provider_id(params) else {
            return err_response(id, "PLUGIN_INVALID_REQUEST", "providerId is required");
        };
        let Some(parsed) = parse_code(provider_id, None, None) else {
            return ok_response(id, json!({ "cast": [], "crew": [] }));
        };
        let (config, http) = self.snapshot_runtime().await;
        match self.resolve_record(&parsed, true, &config, &http).await {
            Some(record) => ok_response(id, record_to_credits_json(&record)),
            None => ok_response(id, json!({ "cast": [], "crew": [] })),
        }
    }

    async fn handle_external_ids(&self, id: String, params: &Value) -> PluginResponse {
        let Some(provider_id) = extract_provider_id(params) else {
            return err_response(id, "PLUGIN_INVALID_REQUEST", "providerId is required");
        };
        let Some(parsed) = parse_code(provider_id, None, None) else {
            return ok_response(id, json!({ "ProviderIds": {} }));
        };
        let (config, http) = self.snapshot_runtime().await;
        match self.resolve_record(&parsed, false, &config, &http).await {
            Some(record) => ok_response(id, record_to_external_ids_json(&record)),
            None => ok_response(id, json!({ "ProviderIds": {} })),
        }
    }

    async fn handle_trailers(&self, id: String, params: &Value) -> PluginResponse {
        let Some(provider_id) = extract_provider_id(params) else {
            return err_response(id, "PLUGIN_INVALID_REQUEST", "providerId is required");
        };
        let Some(parsed) = parse_code(provider_id, None, None) else {
            return ok_response(id, json!({ "trailers": [] }));
        };
        let (config, http) = self.snapshot_runtime().await;
        match self.resolve_record(&parsed, false, &config, &http).await {
            Some(record) => ok_response(id, record_to_trailers_json(&record)),
            None => ok_response(id, json!({ "trailers": [] })),
        }
    }

    async fn resolve_record(
        &self,
        parsed: &crate::application::jav::code_parser::ParsedCode,
        run_enhancers: bool,
        config: &PluginConfig,
        http: &HttpClient,
    ) -> Option<JavRecord> {
        let cache_key = format!("jav:v1:{}", parsed.canonical.to_ascii_uppercase());
        let now = unix_now_secs();
        if let Some(cached_val) = self.cache.get(&cache_key).await
            && let Ok(entry) = serde_json::from_value::<CachedRecordEntry>(cached_val)
            && entry.expires_at > now
        {
            return entry.record;
        }

        let mut record = self.registry.scrape(parsed, http, config).await;
        if let Some(ref mut rec) = record
            && run_enhancers
        {
            if config.enable_gfriends_avatars {
                self.ensure_gfriends_loaded(now, config, http).await;
                self.gfriends.enrich_record_avatars(rec).await;
            }
            if config.enable_amazon_jp_poster {
                try_upgrade_poster_from_amazon_jp(http, config, rec).await;
            }
        }

        let ttl_secs = if record.is_some() {
            config.cache_ttl_hours.saturating_mul(3600)
        } else {
            config.negative_cache_ttl_hours.saturating_mul(3600)
        };
        let entry = CachedRecordEntry {
            expires_at: now.saturating_add(ttl_secs),
            record: record.clone(),
        };
        if let Ok(val) = serde_json::to_value(entry) {
            self.cache.set(&cache_key, val).await;
        }
        record
    }

    async fn ensure_gfriends_loaded(&self, now: u64, config: &PluginConfig, http: &HttpClient) {
        if self.gfriends.is_loaded().await {
            return;
        }
        if let Some(cached) = self.cache.get(GFRIENDS_KV_KEY).await
            && let Ok(entry) = serde_json::from_value::<CachedGfriendsEntry>(cached)
            && entry.expires_at > now
        {
            let _ = self.gfriends.load_from_json_value(&entry.tree).await;
            return;
        }
        if let Some(tree) = self
            .gfriends
            .fetch_if_needed(http, &config.gfriends_index_url)
            .await
        {
            let entry = CachedGfriendsEntry {
                expires_at: now.saturating_add(GFRIENDS_CACHE_TTL_SECS),
                tree,
            };
            if let Ok(val) = serde_json::to_value(entry) {
                self.cache.set(GFRIENDS_KV_KEY, val).await;
            }
        }
    }
}

fn ok_response(id: String, result: Value) -> PluginResponse {
    PluginResponse {
        id,
        result: Some(result),
        error: None,
    }
}

fn err_response(id: String, code: impl Into<String>, message: impl Into<String>) -> PluginResponse {
    PluginResponse {
        id,
        result: None,
        error: Some(PluginRpcError {
            code: code.into(),
            message: message.into(),
        }),
    }
}

fn extract_provider_id(params: &Value) -> Option<&str> {
    params
        .get("providerId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::jav::{
        code_parser::ParsedCode,
        http::FetchError,
        model::{JavActor, SourceId},
        sources::JavSource,
    };

    struct MockJavBus;

    #[async_trait]
    impl JavSource for MockJavBus {
        fn id(&self) -> SourceId {
            SourceId::JavBus
        }
        async fn fetch(
            &self,
            code: &ParsedCode,
            _http: &HttpClient,
            _config: &PluginConfig,
        ) -> Result<Option<JavRecord>, FetchError> {
            if code.canonical == "SSIS-001" {
                Ok(Some(JavRecord {
                    code: "SSIS-001".to_owned(),
                    source: Some(SourceId::JavBus),
                    title: Some("新人NO.1STYLE テスト".to_owned()),
                    overview: Some("详细作品简介文本。".to_owned()),
                    premiere_date: Some("2024-02-14".to_owned()),
                    runtime_minutes: Some(120),
                    studio: Some("S1".to_owned()),
                    cover_url: Some("https://pics.dmm.co.jp/ssis00001pl.jpg".to_owned()),
                    genres: vec!["単体作品".to_owned(), "美少女".to_owned()],
                    actors: vec![JavActor {
                        id: "jb-1".to_owned(),
                        name: "河北彩花".to_owned(),
                        profile_url: None,
                    }],
                    ..JavRecord::default()
                }))
            } else {
                Ok(None)
            }
        }
    }

    #[tokio::test]
    async fn end_to_end_rpc_search_bundle_and_cache() {
        let config = PluginConfig {
            enable_gfriends_avatars: false,
            enable_amazon_jp_poster: false,
            ..PluginConfig::default()
        };

        let mut registry = SourceRegistry::new();
        registry.register(Arc::new(MockJavBus));
        let cache = Arc::new(MemoryCacheStore::new());
        let service = JavPluginService::new(config, registry, cache.clone()).expect("service");

        // 1. Hello returns apiVersion 1 and capabilities
        let (hello_resp, exit) = service
            .handle_request(PluginRequest::new("1", PLUGIN_HELLO_METHOD, json!({})))
            .await;
        assert!(!exit);
        assert_eq!(hello_resp.result.expect("hello")["apiVersion"], 1);

        // 2. metadata.search returns ExactMatch = true
        let (search_resp, _) = service
            .handle_request(PluginRequest::new(
                "2",
                "metadata.search",
                json!({
                    "itemType": "Movie",
                    "query": "SSIS-001",
                    "rawName": "hhd800.com@SSIS-001-C.mp4",
                    "language": "zh-CN"
                }),
            ))
            .await;
        let items = search_resp.result.expect("search")["items"]
            .as_array()
            .expect("items")
            .clone();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["ExactMatch"], true);
        assert_eq!(items[0]["ProviderIds"]["jav"], "SSIS-001");

        // 3. Verify record was cached
        assert!(cache.get("jav:v1:SSIS-001").await.is_some());

        // 4. metadata.bundle returns zh-CN mapped genres + right_half crop on Primary
        let (bundle_resp, _) = service
            .handle_request(PluginRequest::new(
                "3",
                "metadata.bundle",
                json!({
                    "itemType": "Movie",
                    "providerId": "SSIS-001",
                    "language": "zh-CN"
                }),
            ))
            .await;
        let bundle = bundle_resp.result.expect("bundle");
        assert_eq!(bundle["metadata"]["Genres"][0], "单体作品");
        assert_eq!(bundle["images"]["images"][0]["Type"], "Primary");
        assert_eq!(bundle["images"]["images"][0]["Crop"]["mode"], "right_half");
        assert_eq!(bundle["images"]["images"][1]["Type"], "Backdrop");
        assert!(bundle["images"]["images"][1].get("Crop").is_none());
        assert_eq!(bundle["credits"]["cast"][0]["Name"], "河北彩花");

        // 5. Non-JAV movie title cleanly returns empty items (falls through to TMDB in Lux)
        let (movie_resp, _) = service
            .handle_request(PluginRequest::new(
                "4",
                "metadata.search",
                json!({
                    "itemType": "Movie",
                    "query": "Dune",
                    "year": 2021,
                    "language": "zh-CN"
                }),
            ))
            .await;
        assert_eq!(
            movie_resp.result.expect("movie")["items"]
                .as_array()
                .expect("items")
                .len(),
            0
        );
    }
}
