use std::{
    fmt,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use hmac::{Hmac, Mac};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::{
    sync::{Mutex, Semaphore},
    time::sleep,
};

use crate::network::apply_proxy;

const DEFAULT_API_BASE_URL: &str = "https://frodo.douban.com/";
const DEFAULT_SUGGEST_BASE_URL: &str = "https://movie.douban.com/";
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const MAX_QUERY_LENGTH: usize = 128;
const MAX_ID_LENGTH: usize = 32;
const MAX_RESULTS: usize = 20;
const DEFAULT_REQUEST_INTERVAL: Duration = Duration::from_millis(1_500);
const MAX_CONCURRENT_REQUESTS: usize = 4;
const DEFAULT_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(60);
const FORBIDDEN_COOLDOWN: Duration = Duration::from_secs(120);
const CAPTCHA_COOLDOWN: Duration = Duration::from_secs(180);
const MAX_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(600);
const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const WECHAT_USER_AGENT: &str = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 MicroMessenger/8.0.45(0x18002d2c) NetType/WIFI Language/zh_CN";
const FRODO_USER_AGENT: &str = "api-client/1 com.douban.frodo/7.22.0.beta9(231) Android/23 product/Mate 40 vendor/HUAWEI model/NOH-AN00 rom/android network/wifi platform/AndroidPad";
type HmacSha1 = Hmac<sha1::Sha1>;

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanSearchResponse {
    pub subjects: DoubanSearchSubjects,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanSearchSubjects {
    #[serde(default)]
    pub items: Vec<DoubanSearchItem>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanSearchItem {
    #[serde(default)]
    pub target: DoubanSearchTarget,
    #[serde(rename = "target_type", default)]
    pub target_type: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanSearchTarget {
    #[serde(default)]
    pub id: String,
    #[serde(rename = "cover_url", default)]
    pub cover_url: Option<String>,
    #[serde(default)]
    pub year: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default, alias = "sub_title", alias = "original_title")]
    pub original_title: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanSuggestItem {
    #[serde(default)]
    pub episode: Option<String>,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(rename = "sub_title", default)]
    pub original_title: Option<String>,
    #[serde(default)]
    pub year: Option<String>,
    #[serde(default)]
    pub img: Option<String>,
    #[serde(rename = "type", default)]
    pub item_type: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanSubject {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(rename = "original_title", default)]
    pub original_title: Option<String>,
    #[serde(default)]
    pub intro: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub year: Option<String>,
    #[serde(default)]
    pub pubdate: Vec<String>,
    #[serde(default)]
    pub rating: Option<DoubanRating>,
    #[serde(default)]
    pub pic: Option<DoubanImage>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub countries: Vec<String>,
    #[serde(default)]
    pub trailer: Option<DoubanTrailer>,
    #[serde(default)]
    pub trailers: Vec<DoubanTrailer>,
    #[serde(default)]
    pub directors: Vec<DoubanCredit>,
    #[serde(default)]
    pub writers: Vec<DoubanCredit>,
    #[serde(default)]
    pub actors: Vec<DoubanCredit>,
    #[serde(default)]
    pub genres: Vec<String>,
    #[serde(default)]
    pub durations: Vec<String>,
    #[serde(default)]
    pub aka: Vec<String>,
    #[serde(default, alias = "imdb_id")]
    pub imdb: Option<String>,
    #[serde(default)]
    pub subtype: Option<String>,
    #[serde(rename = "is_tv", default)]
    pub is_tv: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanRating {
    #[serde(default)]
    pub value: Option<f64>,
    #[serde(rename = "count", default)]
    pub vote_count: Option<f64>,
    #[serde(rename = "star_count", default)]
    pub star_count: Option<f64>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanCredit {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub avatar: Option<DoubanImage>,
    #[serde(default)]
    pub roles: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanImage {
    #[serde(default)]
    pub large: Option<String>,
    #[serde(default)]
    pub normal: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DoubanTrailer {
    #[serde(rename = "video_url", default)]
    pub video_url: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
}

#[derive(Clone, Debug)]
pub struct DoubanClientConfig {
    pub api_base_url: String,
    pub suggest_base_url: String,
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
    pub request_interval: Duration,
    pub timeout: Duration,
    pub max_retries: u32,
    pub proxy_url: Option<String>,
}

impl Default for DoubanClientConfig {
    fn default() -> Self {
        Self {
            api_base_url: DEFAULT_API_BASE_URL.to_owned(),
            suggest_base_url: DEFAULT_SUGGEST_BASE_URL.to_owned(),
            api_key: None,
            api_secret: None,
            request_interval: DEFAULT_REQUEST_INTERVAL,
            timeout: Duration::from_secs(8),
            max_retries: 2,
            proxy_url: None,
        }
    }
}

#[derive(Clone)]
pub struct DoubanClient {
    http: Client,
    api_base_url: Url,
    suggest_base_url: Url,
    api_key: Option<String>,
    api_secret: Option<String>,
    request_interval: Duration,
    next_request: Arc<Mutex<tokio::time::Instant>>,
    rate_limited_until: Arc<Mutex<Option<tokio::time::Instant>>>,
    request_concurrency: Arc<Semaphore>,
    max_retries: u32,
}

impl DoubanClient {
    pub fn new(config: DoubanClientConfig) -> Result<Self, DoubanError> {
        let api_base_url = parse_base_url(&config.api_base_url, "Douban API")?;
        let suggest_base_url = parse_base_url(&config.suggest_base_url, "Douban search")?;
        let api_key = config
            .api_key
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        let api_secret = config
            .api_secret
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if api_key.is_none() && api_secret.is_some() {
            return Err(DoubanError::InvalidConfig(
                "api secret requires an api key".to_owned(),
            ));
        }
        let http = apply_proxy(
            Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .timeout(config.timeout)
                .user_agent(BROWSER_USER_AGENT),
            config.proxy_url.as_deref(),
        )
        .map_err(|error| DoubanError::InvalidConfig(error.to_string()))?
        .build()
        .map_err(|error| DoubanError::ClientBuild(error.to_string()))?;
        Ok(Self {
            http,
            api_base_url,
            suggest_base_url,
            api_key,
            api_secret,
            request_interval: config.request_interval,
            next_request: Arc::new(Mutex::new(tokio::time::Instant::now())),
            rate_limited_until: Arc::new(Mutex::new(None)),
            request_concurrency: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
            max_retries: config.max_retries.min(5),
        })
    }

    pub fn has_api_credentials(&self) -> bool {
        self.api_key.is_some()
    }

    pub fn is_rate_limited(&self) -> bool {
        self.rate_limited_until
            .try_lock()
            .ok()
            .and_then(|guard| *guard)
            .is_some_and(|until| until > tokio::time::Instant::now())
    }

    pub async fn suggest_search(&self, query: &str) -> Result<Vec<DoubanSuggestItem>, DoubanError> {
        let query = validate_query(query)?;
        self.get_json(
            &self.suggest_base_url,
            "j/subject_suggest",
            &[("q", query.to_owned())],
            RequestKind::Suggest,
        )
        .await
    }

    pub async fn api_search(
        &self,
        query: &str,
        _item_type: &str,
        count: usize,
    ) -> Result<DoubanSearchResponse, DoubanError> {
        let query = validate_query(query)?;
        let count = count.clamp(1, MAX_RESULTS);
        let (path, kind) = if self.uses_legacy_v2_api() {
            ("movie/search", RequestKind::Legacy)
        } else if self.api_secret.is_some() {
            ("api/v2/search/movie", RequestKind::Frodo)
        } else {
            ("api/v2/search", RequestKind::Wechat)
        };
        self.get_json(
            &self.api_base_url,
            path,
            &[("q", query.to_owned()), ("count", count.to_string())],
            kind,
        )
        .await
    }

    pub async fn subject(&self, item_type: &str, id: &str) -> Result<DoubanSubject, DoubanError> {
        let id = validate_id(id)?;
        let (primary_path_type, fallback_path_type) = match item_type {
            "Movie" => ("movie", "tv"),
            "Series" | "Season" => ("tv", "movie"),
            _ => {
                return Err(DoubanError::UnsupportedItemType(item_type.to_owned()));
            }
        };
        if self.api_key.is_none() {
            return Err(DoubanError::MissingCredentials);
        }
        let request_kind = if self.uses_legacy_v2_api() {
            RequestKind::Legacy
        } else if self.api_secret.is_some() {
            RequestKind::Frodo
        } else {
            RequestKind::Wechat
        };
        let path = subject_path(request_kind, primary_path_type, id);
        match self
            .get_json(&self.api_base_url, &path, &[], request_kind)
            .await
        {
            Ok(subject) => Ok(subject),
            Err(DoubanError::Upstream { status: 404 }) => {
                let fallback = subject_path(request_kind, fallback_path_type, id);
                self.get_json(&self.api_base_url, &fallback, &[], request_kind)
                    .await
            }
            Err(error) => Err(error),
        }
    }

    fn uses_legacy_v2_api(&self) -> bool {
        self.api_base_url.host_str() == Some("api.douban.com")
            || self
                .api_base_url
                .path()
                .trim_end_matches('/')
                .ends_with("/v2")
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        base_url: &Url,
        path: &str,
        params: &[(&str, String)],
        kind: RequestKind,
    ) -> Result<T, DoubanError> {
        let mut url = base_url
            .join(path)
            .map_err(|error| DoubanError::InvalidConfig(error.to_string()))?;
        let timestamp = if kind == RequestKind::Frodo {
            Some(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|_| DoubanError::InvalidConfig("system clock is invalid".to_owned()))?
                    .as_secs()
                    .to_string(),
            )
        } else {
            None
        };
        {
            let mut query = url.query_pairs_mut();
            for (key, value) in params {
                query.append_pair(key, value);
            }
            if let Some(timestamp) = timestamp.as_deref() {
                query.append_pair("_ts", timestamp);
                query.append_pair(
                    "_sig",
                    &sign_path(path, timestamp, self.api_secret.as_deref())?,
                );
            }
            if kind != RequestKind::Suggest {
                if let Some(api_key) = self.api_key.as_deref() {
                    query.append_pair("apikey", api_key);
                }
            }
        }

        let mut retries = 0;
        loop {
            self.check_cooldown().await?;
            let permit = self
                .request_concurrency
                .acquire()
                .await
                .map_err(|_| DoubanError::Transport("request limiter closed".to_owned()))?;
            self.wait_for_rate_limit().await;
            let mut request = self.http.get(url.clone());
            request = match kind {
                RequestKind::Wechat => request.header("User-Agent", WECHAT_USER_AGENT).header(
                    "Referer",
                    "https://servicewechat.com/wx2f9b06c1de1ccfca/91/page-frame.html",
                ),
                RequestKind::Frodo => request.header("User-Agent", FRODO_USER_AGENT),
                RequestKind::Suggest => request
                    .header("User-Agent", BROWSER_USER_AGENT)
                    .header("Referer", "https://movie.douban.com/"),
                RequestKind::Legacy => request.header("User-Agent", BROWSER_USER_AGENT),
            };
            let response = match request.send().await {
                Ok(response) => response,
                Err(error)
                    if (error.is_timeout() || error.is_connect()) && retries < self.max_retries =>
                {
                    drop(permit);
                    retries += 1;
                    sleep(backoff(retries)).await;
                    continue;
                }
                Err(error) if error.is_timeout() => return Err(DoubanError::Timeout),
                Err(error) => {
                    return Err(DoubanError::Transport(error.without_url().to_string()));
                }
            };
            let status = response.status();
            let final_host = response.url().host_str().map(str::to_owned);
            let retry_after = parse_retry_after(response.headers());
            if final_host
                .as_deref()
                .is_some_and(|host| host.eq_ignore_ascii_case("sec.douban.com"))
            {
                self.record_cooldown(CAPTCHA_COOLDOWN).await;
                return Err(DoubanError::RateLimited);
            }
            if status == StatusCode::TOO_MANY_REQUESTS {
                let cooldown = retry_after.unwrap_or(DEFAULT_RATE_LIMIT_COOLDOWN);
                self.record_cooldown(cooldown).await;
                return Err(DoubanError::RateLimited);
            }
            if status == StatusCode::FORBIDDEN {
                self.record_cooldown(FORBIDDEN_COOLDOWN).await;
                return Err(DoubanError::RateLimited);
            }
            if status.is_server_error() {
                if retries < self.max_retries {
                    drop(permit);
                    retries += 1;
                    sleep(backoff(retries)).await;
                    continue;
                }
                return Err(DoubanError::Upstream {
                    status: status.as_u16(),
                });
            }
            if status == StatusCode::BAD_REQUEST {
                if let Ok(bytes) = read_limited_body(response).await {
                    if is_douban_rate_limit_payload(&bytes) {
                        self.record_cooldown(DEFAULT_RATE_LIMIT_COOLDOWN).await;
                        return Err(DoubanError::RateLimited);
                    }
                }
                return Err(DoubanError::Upstream { status: 400 });
            }
            if !status.is_success() {
                return Err(DoubanError::Upstream {
                    status: status.as_u16(),
                });
            }
            if response
                .content_length()
                .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
            {
                return Err(DoubanError::InvalidResponse(
                    "response is too large".to_owned(),
                ));
            }
            let bytes = match read_limited_body(response).await {
                Ok(bytes) => bytes,
                Err(DoubanError::Transport(_)) if retries < self.max_retries => {
                    drop(permit);
                    retries += 1;
                    sleep(backoff(retries)).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if is_html_captcha_page(&bytes) {
                self.record_cooldown(CAPTCHA_COOLDOWN).await;
                return Err(DoubanError::RateLimited);
            }
            return serde_json::from_slice(&bytes)
                .map_err(|error| DoubanError::InvalidResponse(error.to_string()));
        }
    }

    async fn check_cooldown(&self) -> Result<(), DoubanError> {
        let mut guard = self.rate_limited_until.lock().await;
        if let Some(until) = *guard {
            if until > tokio::time::Instant::now() {
                return Err(DoubanError::RateLimited);
            }
            *guard = None;
        }
        Ok(())
    }

    async fn record_cooldown(&self, duration: Duration) {
        let clamped = duration.clamp(Duration::from_secs(5), MAX_RATE_LIMIT_COOLDOWN);
        let until = tokio::time::Instant::now() + clamped;
        let mut guard = self.rate_limited_until.lock().await;
        *guard = Some(match *guard {
            Some(existing) if existing > until => existing,
            _ => until,
        });
    }

    async fn wait_for_rate_limit(&self) {
        if self.request_interval.is_zero() {
            return;
        }
        let jitter_ms = jitter_millis(self.request_interval);
        let step = self.request_interval + Duration::from_millis(jitter_ms);
        let scheduled = {
            let mut next_request = self.next_request.lock().await;
            let now = tokio::time::Instant::now();
            let slot = if *next_request > now {
                *next_request
            } else {
                now
            };
            *next_request = slot + step;
            slot
        };
        let now = tokio::time::Instant::now();
        if scheduled > now {
            sleep(scheduled - now).await;
        }
    }
}

fn subject_path(kind: RequestKind, path_type: &str, id: &str) -> String {
    if kind == RequestKind::Legacy {
        format!("{path_type}/{id}")
    } else {
        format!("api/v2/{path_type}/{id}")
    }
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<u64>().ok())
        .map(|seconds| Duration::from_secs(seconds.clamp(5, MAX_RATE_LIMIT_COOLDOWN.as_secs())))
}

fn is_douban_rate_limit_payload(bytes: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()
        .is_some_and(|value| {
            value.get("code").and_then(serde_json::Value::as_i64) == Some(112)
                || value
                    .get("msg")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|msg| msg.to_ascii_lowercase().contains("rate_limit"))
        })
}

fn is_html_captcha_page(bytes: &[u8]) -> bool {
    let trimmed = bytes
        .iter()
        .skip_while(|byte| byte.is_ascii_whitespace())
        .take(512)
        .copied()
        .collect::<Vec<_>>();
    if !trimmed.starts_with(b"<") {
        return false;
    }
    let lowered = String::from_utf8_lossy(&trimmed).to_ascii_lowercase();
    lowered.contains("sec.douban.com")
        || lowered.contains("<html")
        || lowered.contains("<!doctype html")
}

fn jitter_millis(interval: Duration) -> u64 {
    let max_jitter = (interval.as_millis() as u64 / 6).min(300);
    if max_jitter == 0 {
        return 0;
    }
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.subsec_nanos() as u64)
        .unwrap_or(0);
    seed % (max_jitter + 1)
}

async fn read_limited_body(mut response: reqwest::Response) -> Result<Vec<u8>, DoubanError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| DoubanError::Transport("response body could not be read".to_owned()))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(DoubanError::InvalidResponse(
                "response is too large".to_owned(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RequestKind {
    Suggest,
    Wechat,
    Frodo,
    Legacy,
}

#[derive(Debug)]
pub enum DoubanError {
    InvalidConfig(String),
    ClientBuild(String),
    InvalidRequest(String),
    InvalidResponse(String),
    MissingCredentials,
    UnsupportedItemType(String),
    Transport(String),
    Timeout,
    RateLimited,
    Upstream { status: u16 },
}

impl fmt::Display for DoubanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => {
                write!(formatter, "invalid Douban configuration: {message}")
            }
            Self::ClientBuild(message) => {
                write!(formatter, "Douban client setup failed: {message}")
            }
            Self::InvalidRequest(message) => write!(formatter, "invalid Douban request: {message}"),
            Self::InvalidResponse(message) => {
                write!(formatter, "invalid Douban response: {message}")
            }
            Self::MissingCredentials => {
                formatter.write_str("Douban API credentials are not configured")
            }
            Self::UnsupportedItemType(item_type) => {
                write!(formatter, "Douban does not support item type: {item_type}")
            }
            Self::Transport(message) => write!(formatter, "Douban request failed: {message}"),
            Self::Timeout => formatter.write_str("Douban request timed out"),
            Self::RateLimited => formatter.write_str("Douban rate limit exceeded"),
            Self::Upstream { status } => {
                write!(formatter, "Douban upstream returned HTTP {status}")
            }
        }
    }
}

impl std::error::Error for DoubanError {}

fn parse_base_url(value: &str, label: &str) -> Result<Url, DoubanError> {
    let url =
        Url::parse(value.trim()).map_err(|error| DoubanError::InvalidConfig(error.to_string()))?;
    if url.scheme() != "https" && !is_local_test_url(&url) {
        return Err(DoubanError::InvalidConfig(format!(
            "{label} URL must use HTTPS"
        )));
    }
    if url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(DoubanError::InvalidConfig(format!(
            "{label} URL is invalid"
        )));
    }
    Ok(url)
}

fn is_local_test_url(url: &Url) -> bool {
    matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
}

fn validate_query(query: &str) -> Result<&str, DoubanError> {
    let query = query.trim();
    if query.is_empty() || query.chars().count() > MAX_QUERY_LENGTH {
        return Err(DoubanError::InvalidRequest(
            "query is empty or too long".to_owned(),
        ));
    }
    Ok(query)
}

fn validate_id(id: &str) -> Result<&str, DoubanError> {
    let id = id.trim();
    if id.is_empty() || id.len() > MAX_ID_LENGTH || !id.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(DoubanError::InvalidRequest(
            "provider ID is invalid".to_owned(),
        ));
    }
    Ok(id)
}

fn sign_path(path: &str, timestamp: &str, secret: Option<&str>) -> Result<String, DoubanError> {
    let secret = secret.ok_or(DoubanError::MissingCredentials)?;
    let canonical = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    let message = format!("GET&{}&{timestamp}", canonical.replace('/', "%2F"));
    let mut mac = HmacSha1::new_from_slice(secret.as_bytes())
        .map_err(|_| DoubanError::InvalidConfig("API secret is invalid".to_owned()))?;
    mac.update(message.as_bytes());
    Ok(base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        mac.finalize().into_bytes(),
    ))
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(250_u64.saturating_mul(2_u64.saturating_pow(attempt.saturating_sub(1))))
        .min(Duration::from_secs(4))
}

pub fn parse_year(value: Option<&str>) -> Option<i32> {
    let value = value?.trim();
    let year = value.get(..4)?.parse().ok()?;
    (1800..=2200).contains(&year).then_some(year)
}

pub fn first_release_date(pubdates: &[String]) -> Option<String> {
    pubdates.iter().find_map(|value| {
        let date = value.split('(').next()?.trim();
        parse_year(Some(date))?;
        let valid_shape = date.len() == 4
            || (date.len() == 7 && date.as_bytes().get(4) == Some(&b'-'))
            || (date.len() == 10
                && date.as_bytes().get(4) == Some(&b'-')
                && date.as_bytes().get(7) == Some(&b'-'));
        valid_shape.then(|| date.to_owned())
    })
}

pub fn search_target_matches(item_type: &str, target_type: &str) -> bool {
    match item_type {
        "Movie" => target_type.eq_ignore_ascii_case("movie"),
        "Series" => target_type.eq_ignore_ascii_case("tv"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn parses_valid_years_and_rejects_malformed_values() {
        assert_eq!(parse_year(Some("2001")), Some(2001));
        assert_eq!(parse_year(Some("2001-07-20")), Some(2001));
        assert_eq!(parse_year(Some("unknown")), None);
        assert_eq!(parse_year(Some("0999")), None);
    }

    #[test]
    fn extracts_the_first_clean_release_date() {
        assert_eq!(
            first_release_date(&["2001-07-20(日本)".to_owned()]),
            Some("2001-07-20".to_owned())
        );
        assert_eq!(first_release_date(&["".to_owned()]), None);
    }

    #[test]
    fn filters_search_results_by_requested_media_type() {
        assert!(search_target_matches("Movie", "movie"));
        assert!(search_target_matches("Series", "tv"));
        assert!(!search_target_matches("Movie", "tv"));
    }

    #[test]
    fn signs_frodo_requests_without_exposing_the_secret() {
        assert_eq!(
            sign_path("/api/v2/search/movie", "123", Some("key")).unwrap_or_default(),
            "a0mjUma4dfkmqt9PL2Z6o8Wo+us="
        );
        assert_eq!(
            sign_path("api/v2/search/movie", "123", Some("key")).unwrap_or_default(),
            "a0mjUma4dfkmqt9PL2Z6o8Wo+us="
        );
        assert!(sign_path("/api/v2/search/movie", "123", None).is_err());
    }

    #[test]
    fn detects_douban_rate_limit_json_and_html_captcha_pages() {
        assert!(is_douban_rate_limit_payload(
            br#"{"code":112,"msg":"rate_limit_exceeded2"}"#
        ));
        assert!(!is_douban_rate_limit_payload(br#"{"code":100,"msg":"ok"}"#));
        assert!(is_html_captcha_page(
            b"<html><head><title>sec.douban.com</title></head></html>"
        ));
        assert!(!is_html_captcha_page(br#"{"id":"1291561"}"#));
    }

    #[test]
    fn rejects_non_https_remote_endpoints() {
        assert!(parse_base_url("http://douban.example/", "Douban API").is_err());
        assert!(parse_base_url("http://127.0.0.1:8080/", "Douban API").is_ok());
        assert!(parse_base_url("https://user:secret@douban.example/", "Douban API").is_err());
        assert!(parse_base_url("https://douban.example/?token=secret", "Douban API").is_err());
    }

    #[test]
    fn validates_numeric_provider_ids() {
        assert!(validate_id("1291561").is_ok());
        assert!(validate_id("../1291561").is_err());
        assert!(validate_id("1291561?secret").is_err());
    }

    #[test]
    fn deserializes_the_mobile_search_shape() {
        let response: DoubanSearchResponse = serde_json::from_value(serde_json::json!({
            "subjects": {"items": [{
                "target_type": "movie",
                "target": {"id": "1291561", "title": "千与千寻", "year": "2001"}
            }]}
        }))
        .unwrap_or_default();
        assert_eq!(response.subjects.items[0].target.id, "1291561");
        assert_eq!(response.subjects.items[0].target_type, "movie");
        assert!(serde_json::from_value::<DoubanSearchResponse>(serde_json::json!({})).is_err());
    }

    #[tokio::test]
    async fn decodes_public_suggest_search_over_http() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request");
            let mut request = [0_u8; 4096];
            let size = stream.read(&mut request).await.expect("request bytes");
            let request = String::from_utf8_lossy(&request[..size]);
            assert!(request.starts_with("GET /j/subject_suggest?q="));
            let body = r#"[{"id":"1291561","title":"千与千寻","type":"movie","year":"2001"}]"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("response");
        });
        let client = DoubanClient::new(DoubanClientConfig {
            api_base_url: format!("http://{address}/"),
            suggest_base_url: format!("http://{address}/"),
            request_interval: Duration::ZERO,
            timeout: Duration::from_secs(2),
            ..DoubanClientConfig::default()
        })
        .expect("client");
        let result = client.suggest_search("千与千寻").await.expect("search");
        server.await.expect("server");
        assert_eq!(result[0].id, "1291561");
    }

    #[tokio::test]
    async fn sends_signed_frodo_requests_without_logging_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request");
            let mut request = [0_u8; 4096];
            let size = stream.read(&mut request).await.expect("request bytes");
            let request = String::from_utf8_lossy(&request[..size]);
            assert!(request.starts_with("GET /api/v2/search/movie?"));
            assert!(request.contains("apikey=key"));
            assert!(request.contains("_sig="));
            assert!(!request.contains("secret"));
            let body = r#"{"subjects":{"items":[{"target_type":"movie","target":{"id":"1291561","title":"千与千寻","year":"2001"}}]}}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("response");
        });
        let client = DoubanClient::new(DoubanClientConfig {
            api_base_url: format!("http://{address}/"),
            suggest_base_url: format!("http://{address}/"),
            api_key: Some("key".to_owned()),
            api_secret: Some("secret".to_owned()),
            request_interval: Duration::ZERO,
            timeout: Duration::from_secs(2),
            ..DoubanClientConfig::default()
        })
        .expect("client");
        let result = client
            .api_search("千与千寻", "Movie", 1)
            .await
            .expect("search");
        server.await.expect("server");
        assert_eq!(result.subjects.items[0].target.id, "1291561");
    }

    #[tokio::test]
    async fn sends_legacy_v2_requests_with_the_dll_api_shape() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request");
            let mut request = [0_u8; 4096];
            let size = stream.read(&mut request).await.expect("request bytes");
            let request = String::from_utf8_lossy(&request[..size]);
            assert!(request.starts_with("GET /v2/movie/search?"));
            assert!(request.contains("apikey=key"));
            assert!(!request.contains("_sig="));
            let body = r#"{"subjects":{"items":[{"target_type":"movie","target":{"id":"1291561","title":"千与千寻","year":"2001"}}]}}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("response");
        });
        let client = DoubanClient::new(DoubanClientConfig {
            api_base_url: format!("http://{address}/v2/"),
            suggest_base_url: format!("http://{address}/"),
            api_key: Some("key".to_owned()),
            request_interval: Duration::ZERO,
            timeout: Duration::from_secs(2),
            ..DoubanClientConfig::default()
        })
        .expect("client");
        let result = client
            .api_search("千与千寻", "Movie", 1)
            .await
            .expect("search");
        server.await.expect("server");
        assert_eq!(result.subjects.items[0].target.id, "1291561");
    }

    #[tokio::test]
    async fn sends_legacy_v2_subject_requests_with_the_dll_api_shape() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request");
            let mut request = [0_u8; 4096];
            let size = stream.read(&mut request).await.expect("request bytes");
            let request = String::from_utf8_lossy(&request[..size]);
            assert!(request.starts_with("GET /v2/movie/1291561?"));
            assert!(request.contains("apikey=key"));
            assert!(!request.contains("_sig="));
            let body = r#"{"id":"1291561","title":"千与千寻","year":"2001"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("response");
        });
        let client = DoubanClient::new(DoubanClientConfig {
            api_base_url: format!("http://{address}/v2/"),
            suggest_base_url: format!("http://{address}/"),
            api_key: Some("key".to_owned()),
            request_interval: Duration::ZERO,
            timeout: Duration::from_secs(2),
            ..DoubanClientConfig::default()
        })
        .expect("client");
        let result = client.subject("Movie", "1291561").await.expect("subject");
        server.await.expect("server");
        assert_eq!(result.id, "1291561");
        assert_eq!(result.title.as_deref(), Some("千与千寻"));
    }
}
