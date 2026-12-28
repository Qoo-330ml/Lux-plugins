use std::{
    collections::{HashMap, HashSet},
    env, fs,
    path::PathBuf,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use luxd::application::{
    douban::{
        DoubanClient, DoubanClientConfig, DoubanCredit, DoubanError, DoubanSearchResponse,
        DoubanSubject, DoubanSuggestItem, first_release_date, parse_year, search_target_matches,
    },
    media_matching::{MediaKind, parse_media_name, title_candidates},
    plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError},
};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::{Mutex, Notify, OnceCell, Semaphore},
    task::JoinSet,
};

const PLUGIN_ID: &str = "org.lux.douban";
const PLUGIN_NAME: &str = "豆瓣元数据插件";
// Public WeChat client credential used by the upstream Jellyfin Douban plugin.
// Administrators may override it through plugin configuration or the environment.
const EMBEDDED_DOUBAN_API_KEY: &str = "054022eaeae0b00e0fc068c0c0a2102a";
const CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const CACHE_CAPACITY: usize = 256;
const MAX_SEARCH_RESULTS: usize = 20;
const MAX_RPC_CONCURRENCY: usize = 8;

static CLIENT: OnceCell<Result<DoubanClient, String>> = OnceCell::const_new();
static RESPONSE_CACHE: OnceCell<Mutex<HashMap<String, CachedResponse>>> = OnceCell::const_new();
static SUBJECT_CACHE: OnceCell<Mutex<HashMap<String, CachedSubject>>> = OnceCell::const_new();
static SUBJECT_INFLIGHT: OnceCell<StdMutex<HashMap<String, Arc<Notify>>>> = OnceCell::const_new();

#[derive(Clone)]
struct CachedResponse {
    created_at: Instant,
    value: Value,
}

#[derive(Clone)]
struct CachedSubject {
    created_at: Instant,
    subject: DoubanSubject,
}

struct InflightGuard<'a> {
    map: &'a StdMutex<HashMap<String, Arc<Notify>>>,
    key: String,
    notify: Arc<Notify>,
    finished: bool,
}

impl<'a> InflightGuard<'a> {
    fn new(
        map: &'a StdMutex<HashMap<String, Arc<Notify>>>,
        key: String,
        notify: Arc<Notify>,
    ) -> Self {
        Self {
            map,
            key,
            notify,
            finished: false,
        }
    }

    fn finish(mut self) {
        self.release();
        self.finished = true;
    }

    fn release(&self) {
        let mut guard = self
            .map
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.remove(&self.key);
        drop(guard);
        self.notify.notify_waiters();
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.release();
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
enum ScalarU64 {
    Number(u64),
    Text(String),
}

impl ScalarU64 {
    fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::Text(text) => text.trim().parse().ok(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DoubanPluginConfig {
    #[serde(default)]
    request_interval_ms: Option<ScalarU64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetadataRequest {
    #[serde(default)]
    item_type: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    year: Option<i32>,
    #[serde(default)]
    provider_id: Option<String>,
    #[serde(default)]
    season_number: Option<i32>,
}

async fn write_response(
    output: &Arc<Mutex<BufWriter<tokio::io::Stdout>>>,
    response: &PluginResponse,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut serialized = serde_json::to_vec(response)?;
    serialized.push(b'\n');
    let mut out = output.lock().await;
    out.write_all(&serialized).await?;
    out.flush().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    #[cfg(unix)]
    if let Some(uds_args) =
        luxd::plugin_sdk::UdsCliArgs::from_env().map_err(std::io::Error::other)?
    {
        let permits = Arc::new(Semaphore::new(MAX_RPC_CONCURRENCY));
        luxd::plugin_sdk::serve_uds_rpc(uds_args, move |request| {
            let permits = Arc::clone(&permits);
            async move {
                let _permit = if matches!(
                    request.method.as_str(),
                    "plugin.hello" | "plugin.health" | "plugin.shutdown"
                ) {
                    None
                } else {
                    permits.acquire_owned().await.ok()
                };
                handle_request(request).await
            }
        })
        .await?;
        return Ok(());
    }

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let output = Arc::new(Mutex::new(BufWriter::new(tokio::io::stdout())));
    let permits = Arc::new(Semaphore::new(MAX_RPC_CONCURRENCY));
    let mut tasks: JoinSet<Result<(), Box<dyn std::error::Error + Send + Sync>>> = JoinSet::new();
    let mut stdin_closed = false;

    loop {
        if stdin_closed && tasks.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                result??;
            }
            line = lines.next_line(), if !stdin_closed => {
                let Some(line) = line? else {
                    stdin_closed = true;
                    continue;
                };
                let parsed = serde_json::from_str::<PluginRequest>(&line);
                if let Ok(ref request) = parsed {
                    if request.method == "plugin.shutdown" {
                        let response = PluginResponse {
                            id: request.id.clone(),
                            result: Some(json!({"accepted": true})),
                            error: None,
                        };
                        write_response(&output, &response).await?;
                        break;
                    }
                    if matches!(request.method.as_str(), "plugin.hello" | "plugin.health") {
                        let response = handle_request(request.clone()).await;
                        write_response(&output, &response).await?;
                        continue;
                    }
                }
                let permit = permits.clone().acquire_owned().await?;
                let output = output.clone();
                tasks.spawn(async move {
                    let _permit = permit;
                    let response = match parsed {
                        Ok(request) => handle_request(request).await,
                        Err(error) => invalid_response("invalid-request", &error.to_string()),
                    };
                    write_response(&output, &response).await
                });
            }
        }
    }
    Ok(())
}

async fn handle_request(request: PluginRequest) -> PluginResponse {
    let id = request.id.clone();
    match handle_method(&request.method, request.params).await {
        Ok(result) => PluginResponse {
            id,
            result: Some(result),
            error: None,
        },
        Err(error) => PluginResponse {
            id,
            result: None,
            error: Some(error),
        },
    }
}

async fn handle_method(method: &str, params: Value) -> Result<Value, PluginRpcError> {
    match method {
        "plugin.hello" => Ok(json!({
            "id": PLUGIN_ID,
            "name": PLUGIN_NAME,
            "version": env!("CARGO_PKG_VERSION"),
            "apiVersion": 1,
            "capabilities": [
                "metadata.search",
                "metadata.get",
                "metadata.bundle",
                "metadata.images",
                "metadata.credits",
                "metadata.externalIds",
                "metadata.trailers"
            ],
            "supportedItemTypes": ["Movie", "Series", "Season"]
        })),
        "plugin.health" => match client().await {
            Ok(client) => Ok(json!({
                "available": true,
                "configured": client.has_api_credentials(),
                "rateLimited": client.is_rate_limited()
            })),
            Err(error) => Ok(json!({
                "available": false,
                "configured": false,
                "message": error.message
            })),
        },
        "metadata.search"
        | "metadata.get"
        | "metadata.bundle"
        | "metadata.images"
        | "metadata.credits"
        | "metadata.externalIds"
        | "metadata.trailers" => cached_metadata_call(method, params).await,
        "plugin.shutdown" => Ok(json!({"accepted": true})),
        _ => Err(PluginRpcError {
            code: "PLUGIN_UNSUPPORTED_METHOD".to_owned(),
            message: format!("unsupported plugin method: {method}"),
        }),
    }
}

async fn cached_metadata_call(method: &str, params: Value) -> Result<Value, PluginRpcError> {
    let key =
        serde_json::to_string(&(method, &params)).map_err(|error| invalid(&error.to_string()))?;
    let cache = RESPONSE_CACHE
        .get_or_init(|| async { Mutex::new(HashMap::new()) })
        .await;
    {
        let mut entries = cache.lock().await;
        if let Some(entry) = entries.get(&key) {
            if entry.created_at.elapsed() < CACHE_TTL {
                return Ok(entry.value.clone());
            }
            entries.remove(&key);
        }
    }
    let value = match method {
        "metadata.search" => search(params).await?,
        "metadata.get" => metadata(params).await?,
        "metadata.bundle" => metadata_bundle(params).await?,
        "metadata.images" => images(params).await?,
        "metadata.credits" => credits(params).await?,
        "metadata.externalIds" => external_ids(params).await?,
        "metadata.trailers" => trailers(params).await?,
        _ => return Err(invalid("unsupported metadata method")),
    };
    let mut entries = cache.lock().await;
    if entries.len() >= CACHE_CAPACITY {
        if let Some(oldest_key) = entries
            .iter()
            .min_by_key(|(_, entry)| entry.created_at)
            .map(|(key, _)| key.clone())
        {
            entries.remove(&oldest_key);
        }
    }
    entries.insert(
        key,
        CachedResponse {
            created_at: Instant::now(),
            value: value.clone(),
        },
    );
    Ok(value)
}

/// 按 `(item_type, provider_id)` 缓存并合并并发 in-flight `subject` 请求，
/// 避免非 bundle 路径同时调用 get/images/credits/trailers 时重复请求 4 次豆瓣接口。
async fn cached_subject(
    item_type: &str,
    provider_id: &str,
) -> Result<DoubanSubject, PluginRpcError> {
    validate_provider_id(provider_id)?;
    let key = format!("{item_type}:{provider_id}");
    let cache = SUBJECT_CACHE
        .get_or_init(|| async { Mutex::new(HashMap::new()) })
        .await;
    let inflight = SUBJECT_INFLIGHT
        .get_or_init(|| async { StdMutex::new(HashMap::new()) })
        .await;

    let owner = loop {
        {
            let mut entries = cache.lock().await;
            if let Some(entry) = entries.get(&key) {
                if entry.created_at.elapsed() < CACHE_TTL {
                    return Ok(entry.subject.clone());
                }
                entries.remove(&key);
            }
        }
        let (waiter, owner_notify) = {
            let mut active = inflight
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(notify) = active.get(&key) {
                let mut waiter = Box::pin(notify.clone().notified_owned());
                waiter.as_mut().enable();
                (Some(waiter), None)
            } else {
                let notify = Arc::new(Notify::new());
                active.insert(key.clone(), notify.clone());
                (None, Some(notify))
            }
        };
        if let Some(waiter) = waiter {
            waiter.await;
            continue;
        }
        if let Some(notify) = owner_notify {
            break InflightGuard::new(inflight, key.clone(), notify);
        }
    };

    let result = client()
        .await?
        .subject(item_type, provider_id)
        .await
        .map_err(provider_error);
    if let Ok(ref subject) = result {
        let mut entries = cache.lock().await;
        if entries.len() >= CACHE_CAPACITY {
            if let Some(oldest_key) = entries
                .iter()
                .min_by_key(|(_, entry)| entry.created_at)
                .map(|(key, _)| key.clone())
            {
                entries.remove(&oldest_key);
            }
        }
        entries.insert(
            key,
            CachedSubject {
                created_at: Instant::now(),
                subject: subject.clone(),
            },
        );
    }
    owner.finish();
    result
}

async fn search(params: Value) -> Result<Value, PluginRpcError> {
    let request = parse_request(params)?;
    let item_type = item_type(&request);
    if !matches!(item_type, "Movie" | "Series") {
        return Err(unsupported(item_type));
    }
    let kind = if item_type == "Movie" {
        MediaKind::Movie
    } else {
        MediaKind::Series
    };
    let raw_name = request.name.as_deref().unwrap_or_default();
    let parsed = parse_media_name(raw_name, kind);
    let query = parsed
        .as_ref()
        .map(|value| value.title.as_str())
        .unwrap_or(raw_name.trim());
    let year = request
        .year
        .or_else(|| parsed.as_ref().and_then(|value| value.production_year));
    let candidates = title_candidates(query);
    if candidates.is_empty() {
        return Ok(json!({"items": []}));
    }
    let client = client().await?;
    let mut results = Vec::new();
    let mut any_success = false;
    let mut last_error: Option<DoubanError> = None;

    for candidate in candidates {
        if client.has_api_credentials() {
            match client
                .api_search(&candidate, item_type, MAX_SEARCH_RESULTS)
                .await
            {
                Ok(response) => {
                    any_success = true;
                    results = api_search_results(response, item_type, year);
                }
                Err(DoubanError::RateLimited) => {
                    return Err(provider_error(DoubanError::RateLimited));
                }
                Err(error) => {
                    last_error = Some(error);
                }
            }
        }
        if results.is_empty() {
            match client.suggest_search(&candidate).await {
                Ok(response) => {
                    any_success = true;
                    results = suggest_results(response, item_type, year);
                }
                Err(DoubanError::RateLimited) => {
                    return Err(provider_error(DoubanError::RateLimited));
                }
                Err(error) => {
                    last_error = Some(error);
                }
            }
        }
        if !results.is_empty() {
            break;
        }
    }
    if results.is_empty() && !any_success {
        if let Some(error) = last_error {
            return Err(provider_error(error));
        }
    }
    Ok(json!({"items": results}))
}

async fn metadata(params: Value) -> Result<Value, PluginRpcError> {
    let request = parse_request(params)?;
    let item_type = item_type(&request);
    let provider_id = request
        .provider_id
        .as_deref()
        .ok_or_else(|| invalid("providerId is required"))?;
    let subject = cached_subject(item_type, provider_id).await?;
    let metadata = subject_metadata(&subject, item_type, request.season_number)?;
    Ok(json!({"metadata": metadata}))
}

async fn metadata_bundle(params: Value) -> Result<Value, PluginRpcError> {
    let request = parse_request(params)?;
    let item_type = item_type(&request);
    if !matches!(item_type, "Movie" | "Series" | "Season") {
        return Err(unsupported(item_type));
    }
    let provider_id = request
        .provider_id
        .as_deref()
        .ok_or_else(|| invalid("providerId is required"))?;
    let subject = cached_subject(item_type, provider_id).await?;
    bundle_payload(&subject, item_type, request.season_number)
}

async fn images(params: Value) -> Result<Value, PluginRpcError> {
    let request = parse_request(params)?;
    let item_type = item_type(&request);
    if !matches!(item_type, "Movie" | "Series" | "Season") {
        return Err(unsupported(item_type));
    }
    let provider_id = request
        .provider_id
        .as_deref()
        .ok_or_else(|| invalid("providerId is required"))?;
    let subject = cached_subject(item_type, provider_id).await?;
    Ok(image_payload(&subject))
}

async fn credits(params: Value) -> Result<Value, PluginRpcError> {
    let request = parse_request(params)?;
    let item_type = item_type(&request);
    if !matches!(item_type, "Movie" | "Series") {
        return Err(unsupported(item_type));
    }
    let provider_id = request
        .provider_id
        .as_deref()
        .ok_or_else(|| invalid("providerId is required"))?;
    let subject = cached_subject(item_type, provider_id).await?;
    Ok(credits_payload(&subject))
}

async fn external_ids(params: Value) -> Result<Value, PluginRpcError> {
    let request = parse_request(params)?;
    let item_type = item_type(&request);
    if !matches!(item_type, "Movie" | "Series" | "Season") {
        return Err(unsupported(item_type));
    }
    let provider_id = request
        .provider_id
        .as_deref()
        .ok_or_else(|| invalid("providerId is required"))?;
    validate_provider_id(provider_id)?;
    let mut ids = serde_json::Map::new();
    ids.insert("Douban".to_owned(), Value::String(provider_id.to_owned()));
    if let Ok(subject) = cached_subject(item_type, provider_id).await {
        if let Some(imdb) = normalize_imdb_id(subject.imdb.as_deref()) {
            ids.insert("Imdb".to_owned(), Value::String(imdb));
        }
    }
    Ok(json!({"providerIds": ids}))
}

async fn trailers(params: Value) -> Result<Value, PluginRpcError> {
    let request = parse_request(params)?;
    let item_type = item_type(&request);
    if !matches!(item_type, "Movie" | "Series") {
        return Err(unsupported(item_type));
    }
    let provider_id = request
        .provider_id
        .as_deref()
        .ok_or_else(|| invalid("providerId is required"))?;
    let subject = cached_subject(item_type, provider_id).await?;
    Ok(trailers_payload(&subject))
}

fn provider_ids_for_subject(subject: &DoubanSubject) -> Value {
    let mut ids = serde_json::Map::new();
    ids.insert(
        "Douban".to_owned(),
        Value::String(subject.id.trim().to_owned()),
    );
    if let Some(imdb) = normalize_imdb_id(subject.imdb.as_deref()) {
        ids.insert("Imdb".to_owned(), Value::String(imdb));
    }
    Value::Object(ids)
}

fn normalize_imdb_id(value: Option<&str>) -> Option<String> {
    let trimmed = value?.trim().to_ascii_lowercase();
    let digits = trimmed.strip_prefix("tt")?;
    (!digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())).then_some(trimmed)
}

fn parse_runtime_minutes(durations: &[String]) -> Option<i32> {
    durations.iter().find_map(|raw| {
        let digits: String = raw
            .chars()
            .skip_while(|c| !c.is_ascii_digit())
            .take_while(|c| c.is_ascii_digit())
            .collect();
        let minutes = digits.parse::<i32>().ok()?;
        (1..=1_500).contains(&minutes).then_some(minutes)
    })
}

fn bundle_payload(
    subject: &DoubanSubject,
    item_type: &str,
    season_number: Option<i32>,
) -> Result<Value, PluginRpcError> {
    Ok(json!({
        "metadata": subject_metadata(subject, item_type, season_number)?,
        "images": image_payload(subject),
        "credits": credits_payload(subject),
        "externalIds": {"providerIds": provider_ids_for_subject(subject)},
        "trailers": trailers_payload(subject)
    }))
}

fn image_payload(subject: &DoubanSubject) -> Value {
    let Some(image) = subject.pic.as_ref() else {
        return json!({"images": []});
    };
    let Some(url) = safe_image_url(image.large.as_deref().or(image.normal.as_deref())) else {
        return json!({"images": []});
    };
    let thumbnail_url = safe_image_url(image.normal.as_deref()).unwrap_or_else(|| url.clone());
    json!({"images": [{
        "Type": "Primary",
        "Url": url,
        "ThumbnailUrl": thumbnail_url,
        "Language": "zh",
        "ProviderName": "Douban"
    }]})
}

fn credits_payload(subject: &DoubanSubject) -> Value {
    let cast = subject
        .actors
        .iter()
        .cloned()
        .enumerate()
        .filter_map(|(index, credit)| actor_credit_with_order(credit, Some(index as i32)))
        .collect::<Vec<_>>();
    let mut crew = subject
        .directors
        .iter()
        .cloned()
        .filter_map(director_credit)
        .collect::<Vec<_>>();
    crew.extend(subject.writers.iter().cloned().filter_map(writer_credit));
    json!({
        "cast": cast,
        "crew": crew
    })
}

fn trailers_payload(subject: &DoubanSubject) -> Value {
    let mut seen_urls = HashSet::new();
    let trailers = subject
        .trailer
        .iter()
        .chain(subject.trailers.iter())
        .filter_map(|trailer| {
            let url = trailer.video_url.as_deref()?.trim();
            if !url.starts_with("https://") || !seen_urls.insert(url.to_owned()) {
                return None;
            }
            Some(json!({
                "Name": trailer.title,
                "Url": url,
                "Type": "Trailer",
                "ProviderName": "Douban"
            }))
        })
        .collect::<Vec<_>>();
    json!({"trailers": trailers})
}

fn subject_metadata(
    subject: &DoubanSubject,
    item_type: &str,
    season_number: Option<i32>,
) -> Result<Value, PluginRpcError> {
    let provider_id = subject.id.trim();
    validate_provider_id(provider_id)?;
    let overview = subject
        .intro
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            subject
                .summary
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .map(str::to_owned);
    let original_title = subject
        .original_title
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let premiere_date = first_release_date(&subject.pubdate);
    let rating = subject.rating.as_ref().and_then(|rating| rating.value);
    let votes = subject
        .rating
        .as_ref()
        .and_then(|rating| rating.vote_count)
        .filter(|value| value.is_finite() && *value >= 0.0)
        .map(|value| value.round() as i64);
    let runtime = parse_runtime_minutes(&subject.durations);
    let poster = subject
        .pic
        .as_ref()
        .and_then(|image| image.large.clone().or_else(|| image.normal.clone()));
    let provider_ids = provider_ids_for_subject(subject);
    let common = json!({
        "Name": subject.title,
        "OriginalTitle": original_title,
        "Overview": overview,
        "Website": subject.url,
        "ProductionYear": parse_year(subject.year.as_deref()),
        "PremiereDate": premiere_date,
        "Rating": rating,
        "Votes": votes,
        "Runtime": runtime,
        "Genres": subject.genres,
        "Countries": subject.countries,
        "PosterUrl": poster.and_then(|url| safe_image_url(Some(&url))),
        "ProviderIds": provider_ids
    });
    match item_type {
        "Movie" | "Series" => Ok(json!({
            "Type": item_type,
            "Name": common["Name"],
            "OriginalTitle": common["OriginalTitle"],
            "Overview": common["Overview"],
            "Website": common["Website"],
            "ProductionYear": common["ProductionYear"],
            "PremiereDate": common["PremiereDate"],
            "Rating": common["Rating"],
            "Votes": common["Votes"],
            "Runtime": common["Runtime"],
            "Genres": common["Genres"],
            "Countries": common["Countries"],
            "PosterUrl": common["PosterUrl"],
            "ProviderIds": common["ProviderIds"],
            "OriginalLanguage": Value::Null
        })),
        "Season" => {
            let season_number = season_number.ok_or_else(|| invalid("seasonNumber is required"))?;
            if !(-1..=1000).contains(&season_number) {
                return Err(invalid("seasonNumber is out of range"));
            }
            Ok(json!({
                "Type": "Season",
                "Name": common["Name"],
                "Overview": common["Overview"],
                "ProductionYear": common["ProductionYear"],
                "PremiereDate": common["PremiereDate"],
                "IndexNumber": season_number,
                "PosterUrl": common["PosterUrl"],
                "ProviderIds": common["ProviderIds"]
            }))
        }
        _ => Err(unsupported(item_type)),
    }
}

fn year_matches_relaxed(item_year: Option<i32>, wanted_year: Option<i32>) -> bool {
    let Some(wanted) = wanted_year else {
        return true;
    };
    item_year.is_some_and(|candidate| (candidate - wanted).abs() <= 1)
}

fn api_search_results(
    response: DoubanSearchResponse,
    item_type: &str,
    year: Option<i32>,
) -> Vec<Value> {
    response
        .subjects
        .items
        .into_iter()
        .filter(|item| search_target_matches(item_type, &item.target_type))
        .filter_map(|item| {
            let target = item.target;
            validate_provider_id(&target.id).ok()?;
            let production_year = parse_year(target.year.as_deref());
            if !year_matches_relaxed(production_year, year) {
                return None;
            }
            let original_title = target
                .original_title
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty());
            Some(json!({
                "Type": item_type,
                "Name": target.title,
                "OriginalTitle": original_title,
                "ProductionYear": production_year,
                "ProviderIds": {"Douban": target.id},
                "SearchProviderName": "Douban",
                "ImageUrl": safe_image_url(target.cover_url.as_deref())
            }))
        })
        .take(MAX_SEARCH_RESULTS)
        .collect()
}

fn suggest_results(
    items: Vec<DoubanSuggestItem>,
    item_type: &str,
    year: Option<i32>,
) -> Vec<Value> {
    items
        .into_iter()
        .filter(|item| {
            let season_like = item
                .episode
                .as_deref()
                .is_some_and(|episode| !episode.trim().is_empty());
            if item_type == "Series" {
                item.item_type.eq_ignore_ascii_case("tv") || season_like
            } else {
                item.item_type.eq_ignore_ascii_case("movie") && !season_like
            }
        })
        .filter_map(|item| {
            validate_provider_id(&item.id).ok()?;
            let production_year = parse_year(item.year.as_deref());
            if !year_matches_relaxed(production_year, year) {
                return None;
            }
            let original_title = item
                .original_title
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty());
            Some(json!({
                "Type": item_type,
                "Name": item.title,
                "OriginalTitle": original_title,
                "ProductionYear": production_year,
                "ProviderIds": {"Douban": item.id},
                "SearchProviderName": "Douban",
                "ImageUrl": safe_image_url(item.img.as_deref())
            }))
        })
        .take(MAX_SEARCH_RESULTS)
        .collect()
}

#[cfg(test)]
fn actor_credit(credit: DoubanCredit) -> Option<Value> {
    actor_credit_with_order(credit, None)
}

fn actor_credit_with_order(credit: DoubanCredit, order: Option<i32>) -> Option<Value> {
    let id = credit.id.trim();
    let name = credit.name?.trim().to_owned();
    if id.is_empty() || name.is_empty() {
        return None;
    }
    Some(json!({
        "Id": id,
        "Name": name,
        "Character": credit.roles.first(),
        "Order": order,
        "ProfileUrl": credit.avatar.and_then(|avatar| {
            safe_image_url(avatar.large.as_deref().or(avatar.normal.as_deref()))
        })
    }))
}

fn director_credit(credit: DoubanCredit) -> Option<Value> {
    let id = credit.id.trim();
    let name = credit.name?.trim().to_owned();
    if id.is_empty() || name.is_empty() {
        return None;
    }
    Some(json!({
        "Id": id,
        "Name": name,
        "Job": "Director",
        "Department": "Directing"
    }))
}

fn writer_credit(credit: DoubanCredit) -> Option<Value> {
    let id = credit.id.trim();
    let name = credit.name?.trim().to_owned();
    if id.is_empty() || name.is_empty() {
        return None;
    }
    Some(json!({
        "Id": id,
        "Name": name,
        "Job": "Writer",
        "Department": "Writing"
    }))
}

async fn client() -> Result<&'static DoubanClient, PluginRpcError> {
    let client = CLIENT
        .get_or_init(|| async { build_client().map_err(|error| error.to_string()) })
        .await;
    client.as_ref().map_err(|error| PluginRpcError {
        code: "PLUGIN_INVALID_CONFIG".to_owned(),
        message: error.clone(),
    })
}

fn build_client() -> Result<DoubanClient, DoubanError> {
    let config = read_plugin_config();
    let proxy_url = luxd::network::proxy_url_from_env()
        .map_err(|error| DoubanError::InvalidConfig(error.to_string()))?;
    let api_key = Some(
        env::var("LUX_DOUBAN_API_KEY")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| EMBEDDED_DOUBAN_API_KEY.to_owned()),
    );
    let api_secret = env::var("LUX_DOUBAN_API_SECRET")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let request_interval_ms = env::var("LUX_DOUBAN_REQUEST_INTERVAL_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .or_else(|| {
            config
                .request_interval_ms
                .as_ref()
                .and_then(ScalarU64::as_u64)
        })
        .unwrap_or(1_500)
        .min(60_000);
    DoubanClient::new(DoubanClientConfig {
        api_base_url: env::var("LUX_DOUBAN_API_BASE_URL")
            .unwrap_or_else(|_| "https://frodo.douban.com/".to_owned()),
        suggest_base_url: env::var("LUX_DOUBAN_SUGGEST_BASE_URL")
            .unwrap_or_else(|_| "https://movie.douban.com/".to_owned()),
        api_key,
        api_secret,
        request_interval: Duration::from_millis(request_interval_ms),
        timeout: Duration::from_secs(8),
        max_retries: 2,
        proxy_url,
    })
}

fn read_plugin_config() -> DoubanPluginConfig {
    let Some(path) = plugin_config_path(env::var_os("LUX_PLUGIN_CONFIG_PATH").map(PathBuf::from))
    else {
        return DoubanPluginConfig::default();
    };
    fs::read_to_string(path)
        .ok()
        .and_then(|contents| serde_json::from_str(&contents).ok())
        .unwrap_or_default()
}

fn plugin_config_path(explicit_path: Option<PathBuf>) -> Option<PathBuf> {
    explicit_path.filter(|path| !path.as_os_str().is_empty())
}

fn parse_request(params: Value) -> Result<MetadataRequest, PluginRpcError> {
    serde_json::from_value(params).map_err(|error| invalid(&error.to_string()))
}

fn item_type(request: &MetadataRequest) -> &str {
    request.item_type.as_deref().unwrap_or("Movie")
}

fn validate_provider_id(value: &str) -> Result<(), PluginRpcError> {
    if value.is_empty() || value.len() > 32 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid("providerId is invalid"));
    }
    Ok(())
}

fn safe_image_url(value: Option<&str>) -> Option<String> {
    let value = value?.trim();
    let url = Url::parse(value).ok()?;
    let host = url.host_str()?;
    let image_host = host.strip_suffix(".doubanio.com")?;
    let digits = image_host.strip_prefix("img")?;
    if url.scheme() != "https"
        || url.username() != ""
        || url.password().is_some()
        || url.port().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || digits.is_empty()
        || !digits.chars().all(|value| value.is_ascii_digit())
    {
        return None;
    }
    Some(value.to_owned())
}

fn invalid(message: &str) -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_INVALID_REQUEST".to_owned(),
        message: message.to_owned(),
    }
}

fn unsupported(item_type: &str) -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_PROVIDER_NOT_FOUND".to_owned(),
        message: format!("Douban does not support item type: {item_type}"),
    }
}

fn provider_error(error: DoubanError) -> PluginRpcError {
    let code = match &error {
        DoubanError::MissingCredentials | DoubanError::Upstream { status: 401 | 403 } => {
            "PLUGIN_AUTH_FAILED"
        }
        DoubanError::RateLimited => "PLUGIN_RATE_LIMITED",
        DoubanError::Timeout => "PLUGIN_TIMEOUT",
        DoubanError::UnsupportedItemType(_) | DoubanError::Upstream { status: 404 } => {
            "PLUGIN_PROVIDER_NOT_FOUND"
        }
        DoubanError::InvalidRequest(_) => "PLUGIN_INVALID_REQUEST",
        DoubanError::InvalidResponse(_) => "PLUGIN_INVALID_RESPONSE",
        DoubanError::InvalidConfig(_) => "PLUGIN_INVALID_CONFIG",
        DoubanError::Transport(_)
        | DoubanError::ClientBuild(_)
        | DoubanError::Upstream { status: 500..=599 } => "PLUGIN_UNAVAILABLE",
        DoubanError::Upstream { .. } => "PLUGIN_PROVIDER_ERROR",
    };
    PluginRpcError {
        code: code.to_owned(),
        message: error.to_string(),
    }
}

fn invalid_response(id: &str, message: &str) -> PluginResponse {
    PluginResponse {
        id: id.to_owned(),
        result: None,
        error: Some(invalid(message)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subject() -> DoubanSubject {
        serde_json::from_value(json!({
            "id": "1291561",
            "title": "千与千寻",
            "original_title": "千と千尋の神隠し",
            "intro": "一段奇幻旅程",
            "year": "2001",
            "pubdate": ["2001-07-20(日本)"],
            "rating": {"value": 9.4, "count": 100000, "star_count": 4.5},
            "pic": {"large": "https://img1.doubanio.com/large.jpg", "normal": "https://img1.doubanio.com/normal.jpg"},
            "countries": ["日本"],
            "genres": ["剧情", "动画"],
            "durations": ["125分钟"],
            "imdb": "tt0245429"
        }))
        .unwrap_or_default()
    }

    #[test]
    fn maps_subject_fields_to_lux_metadata() {
        let metadata = subject_metadata(&subject(), "Movie", None).unwrap_or(Value::Null);
        assert_eq!(metadata["Type"], "Movie");
        assert_eq!(metadata["ProviderIds"]["Douban"], "1291561");
        assert_eq!(metadata["ProviderIds"]["Imdb"], "tt0245429");
        assert_eq!(metadata["ProductionYear"], 2001);
        assert_eq!(metadata["PremiereDate"], "2001-07-20");
        assert_eq!(metadata["Votes"], 100000);
        assert_eq!(metadata["Runtime"], 125);
    }

    #[test]
    fn bundles_metadata_and_provider_neutral_sections() {
        let bundle = bundle_payload(&subject(), "Movie", None).unwrap_or(Value::Null);

        assert_eq!(bundle["metadata"]["ProviderIds"]["Douban"], "1291561");
        assert_eq!(bundle["images"]["images"].as_array().map(Vec::len), Some(1));
        assert_eq!(bundle["images"]["images"][0]["Language"], "zh");
        assert!(bundle["credits"].is_object());
        assert_eq!(bundle["externalIds"]["providerIds"]["Douban"], "1291561");
        assert_eq!(bundle["externalIds"]["providerIds"]["Imdb"], "tt0245429");
        assert!(bundle["trailers"]["trailers"].is_array());
    }

    #[test]
    fn maps_cast_director_and_writer_credits_with_order() {
        let mut item = subject();
        item.actors = vec![DoubanCredit {
            id: "123".to_owned(),
            name: Some("演员".to_owned()),
            roles: vec!["千寻".to_owned()],
            ..DoubanCredit::default()
        }];
        item.directors = vec![DoubanCredit {
            id: "456".to_owned(),
            name: Some("导演".to_owned()),
            ..DoubanCredit::default()
        }];
        item.writers = vec![DoubanCredit {
            id: "789".to_owned(),
            name: Some("编剧".to_owned()),
            ..DoubanCredit::default()
        }];
        let credits = credits_payload(&item);
        assert_eq!(credits["cast"][0]["Character"], json!("千寻"));
        assert_eq!(credits["cast"][0]["Order"], json!(0));
        assert_eq!(credits["crew"][0]["Job"], json!("Director"));
        assert_eq!(credits["crew"][1]["Job"], json!("Writer"));

        let cast = actor_credit(item.actors.remove(0));
        assert_eq!(
            cast.as_ref().map(|value| &value["Character"]),
            Some(&json!("千寻"))
        );
    }

    #[test]
    fn treats_suggest_items_with_episode_counts_as_series_seasons() {
        let item = DoubanSuggestItem {
            id: "1393859".to_owned(),
            title: Some("老友记 第一季".to_owned()),
            year: Some("1994".to_owned()),
            item_type: "movie".to_owned(),
            episode: Some("24".to_owned()),
            ..DoubanSuggestItem::default()
        };
        assert_eq!(
            suggest_results(vec![item.clone()], "Series", Some(1994)).len(),
            1
        );
        assert_eq!(
            suggest_results(vec![item.clone()], "Series", Some(1995)).len(),
            1
        );
        assert!(suggest_results(vec![item.clone()], "Series", Some(1999)).is_empty());
        assert!(suggest_results(vec![item], "Movie", Some(1994)).is_empty());
    }

    #[test]
    fn only_returns_images_from_douban_cdn_hosts() {
        assert!(safe_image_url(Some("https://img1.doubanio.com/view/photo/p.jpg")).is_some());
        assert!(safe_image_url(Some("https://img.doubanio.com/view/photo/p.jpg")).is_none());
        assert!(safe_image_url(Some("https://img1.doubanio.com/p.jpg?x=1")).is_none());
        assert!(safe_image_url(Some("https://evil.example/image.jpg")).is_none());
        assert!(safe_image_url(Some("http://img1.doubanio.com/image.jpg")).is_none());
        assert!(safe_image_url(Some("https://img1.doubanio.com@evil.example/image.jpg")).is_none());
    }

    #[test]
    fn maps_douban_errors_to_canonical_plugin_error_codes() {
        assert_eq!(
            provider_error(DoubanError::RateLimited).code,
            "PLUGIN_RATE_LIMITED"
        );
        assert_eq!(provider_error(DoubanError::Timeout).code, "PLUGIN_TIMEOUT");
        assert_eq!(
            provider_error(DoubanError::Upstream { status: 404 }).code,
            "PLUGIN_PROVIDER_NOT_FOUND"
        );
        assert_eq!(
            provider_error(DoubanError::Upstream { status: 503 }).code,
            "PLUGIN_UNAVAILABLE"
        );
    }

    #[test]
    fn always_has_a_default_public_key_without_configuration() {
        let client = build_client().expect("client");
        assert!(client.has_api_credentials());
    }

    #[test]
    fn plugin_config_path_prefers_the_host_supplied_file() {
        assert_eq!(
            plugin_config_path(Some(PathBuf::from(
                "/config/plugin-config/org.lux.douban.json",
            ))),
            Some(PathBuf::from("/config/plugin-config/org.lux.douban.json"))
        );
        assert_eq!(plugin_config_path(None), None);
    }
}
