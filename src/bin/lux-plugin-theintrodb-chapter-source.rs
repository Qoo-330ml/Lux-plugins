use std::{collections::HashMap, env, io, path::PathBuf, time::Duration};

use luxd::{
    application::plugin_protocol::{
        CHAPTER_LOOKUP_CAPABILITY, CHAPTER_LOOKUP_METHOD, ChapterDetectMarkerType,
        ChapterDetectRpcMarker, ChapterLookupRpcEpisode, ChapterLookupRpcRequest,
        ChapterLookupRpcResult, PluginRequest, PluginResponse, PluginRpcError,
    },
    network::client_builder_from_env,
};
use reqwest::{Client, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    time::sleep,
};

const PLUGIN_ID: &str = "org.lux.theintrodb-chapter-source";
const PLUGIN_NAME: &str = "TheIntroDB 片头片尾章节源";
const API_BASE: &str = "https://api.theintrodb.org/v3/media";
const MAX_EPISODES: usize = 64;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_MEDIA_MILLISECONDS: i64 = 3_600_000_000;
const MAX_CONFIG_BYTES: usize = 32 * 1024;
const MIN_REQUEST_INTERVAL: Duration = Duration::from_millis(350);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RETRIES: usize = 2;
/// Overall wall-clock budget per `chapters.lookup` RPC, strictly below the host's 60s timeout so
/// slow upstreams return a structured result/error instead of killing the persistent process.
const MAX_RPC_BUDGET: Duration = Duration::from_secs(45);
const MAX_REQUEST_LINE_BYTES: usize = 1024 * 1024;
const MAX_CONSECUTIVE_UPSTREAM_FAILURES: usize = 3;
const LONG_RATE_LIMIT_THRESHOLD_SECS: u64 = 30;
const MIN_RATE_LIMIT_COOLDOWN_SECS: u64 = 60;
const DEFAULT_RATE_LIMIT_COOLDOWN_SECS: u64 = 60 * 60;
const MAX_RATE_LIMIT_COOLDOWN_SECS: u64 = 7 * 24 * 60 * 60;
const TICKS_PER_MILLISECOND: i64 = 10_000;

struct RuntimeState {
    client: Option<Client>,
    rate_limiter: RequestRateLimiter,
    api_base: String,
    base_retry_delay: Duration,
    rate_limited_until: Option<tokio::time::Instant>,
}

impl Default for RuntimeState {
    fn default() -> Self {
        Self {
            client: None,
            rate_limiter: RequestRateLimiter::new(MIN_REQUEST_INTERVAL),
            api_base: API_BASE.to_owned(),
            base_retry_delay: Duration::from_secs(1),
            rate_limited_until: None,
        }
    }
}

impl RuntimeState {
    fn remaining_rate_limit_secs(&mut self) -> Option<u64> {
        let until = self.rate_limited_until?;
        let now = tokio::time::Instant::now();
        if now >= until {
            self.rate_limited_until = None;
            return None;
        }
        Some(until.saturating_duration_since(now).as_secs().max(1))
    }

    fn mark_rate_limited(&mut self, retry_after_secs: Option<u64>) -> u64 {
        let cooldown = retry_after_secs
            .unwrap_or(DEFAULT_RATE_LIMIT_COOLDOWN_SECS)
            .clamp(MIN_RATE_LIMIT_COOLDOWN_SECS, MAX_RATE_LIMIT_COOLDOWN_SECS);
        self.rate_limited_until = Some(tokio::time::Instant::now() + Duration::from_secs(cooldown));
        cooldown
    }

    fn client(&mut self) -> Result<Client, PluginRpcError> {
        if let Some(client) = self.client.as_ref() {
            return Ok(client.clone());
        }
        let client = client_builder_from_env()
            .map_err(|_| upstream_error())?
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("lux-theintrodb-chapter-source/0.2")
            .build()
            .map_err(|_| upstream_error())?;
        self.client = Some(client.clone());
        Ok(client)
    }
}

enum FetchOutcome {
    Found(MediaResponse),
    NotFound,
    AuthError,
    RateLimited(u64),
    TransientError,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct RateLimitBody {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    retry_after_seconds: Option<u64>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PluginConfig {
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default = "default_true")]
    enable_intro: bool,
    #[serde(default = "default_true")]
    enable_credits: bool,
    #[serde(default)]
    fallback_provider_ids: bool,
}

impl Default for PluginConfig {
    fn default() -> Self {
        Self {
            api_key: None,
            enable_intro: true,
            enable_credits: true,
            fallback_provider_ids: false,
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
struct MediaResponse {
    #[serde(default)]
    intro: Vec<SegmentTimestamp>,
    #[serde(default)]
    credits: Vec<SegmentTimestamp>,
}

#[derive(Clone, Debug, Deserialize)]
struct SegmentTimestamp {
    start_ms: Option<i64>,
    end_ms: Option<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LookupProvider<'a> {
    Tmdb(i64),
    Tvdb(i64),
    Imdb(&'a str),
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let mut output = stdout;
    let mut state = RuntimeState::default();
    let mut line_buf = Vec::with_capacity(4096);
    loop {
        let bytes_read =
            match read_bounded_line(&mut reader, &mut line_buf, MAX_REQUEST_LINE_BYTES).await {
                Ok(0) => break,
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    let response = PluginResponse {
                        id: "invalid-request".to_owned(),
                        result: None,
                        error: Some(invalid_request()),
                    };
                    let mut serialized = serde_json::to_vec(&response)?;
                    serialized.push(b'\n');
                    output.write_all(&serialized).await?;
                    output.flush().await?;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
        if bytes_read == 0 {
            break;
        }
        let line = match std::str::from_utf8(&line_buf) {
            Ok(text) => text.trim_end_matches(['\r', '\n']),
            Err(_) => {
                let response = PluginResponse {
                    id: "invalid-request".to_owned(),
                    result: None,
                    error: Some(invalid_request()),
                };
                let mut serialized = serde_json::to_vec(&response)?;
                serialized.push(b'\n');
                output.write_all(&serialized).await?;
                output.flush().await?;
                continue;
            }
        };
        let (should_shutdown, response) = match serde_json::from_str::<PluginRequest>(line) {
            Ok(request) => {
                let should_shutdown = request.method == "plugin.shutdown";
                (should_shutdown, handle_request(request, &mut state).await)
            }
            Err(_) => (
                false,
                PluginResponse {
                    id: "invalid-request".to_owned(),
                    result: None,
                    error: Some(invalid_request()),
                },
            ),
        };
        let mut serialized = serde_json::to_vec(&response)?;
        serialized.push(b'\n');
        output.write_all(&serialized).await?;
        output.flush().await?;
        if should_shutdown {
            break;
        }
    }
    Ok(())
}

async fn read_bounded_line<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    output: &mut Vec<u8>,
    max_bytes: usize,
) -> io::Result<usize> {
    output.clear();
    let mut total = 0usize;
    let mut exceeded = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            break;
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let consume = newline.map_or(available.len(), |pos| pos + 1);
        total = total.saturating_add(consume);
        if total > max_bytes {
            exceeded = true;
        } else {
            output.extend_from_slice(&available[..consume]);
        }
        reader.consume(consume);
        if newline.is_some() {
            break;
        }
    }
    if exceeded {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "request line exceeded maximum length",
        ));
    }
    Ok(total)
}

async fn handle_request(request: PluginRequest, state: &mut RuntimeState) -> PluginResponse {
    let id = request.id.clone();
    match handle_method(&request.method, request.params, state).await {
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

async fn handle_method(
    method: &str,
    params: Value,
    state: &mut RuntimeState,
) -> Result<Value, PluginRpcError> {
    match method {
        "plugin.hello" => Ok(json!({
            "id": PLUGIN_ID,
            "name": PLUGIN_NAME,
            "apiVersion": 1,
            "capabilities": [CHAPTER_LOOKUP_CAPABILITY],
            "supportedItemTypes": ["Episode"]
        })),
        "plugin.health" => Ok(json!({
            "status": "ok",
            "available": true,
            "configured": true
        })),
        CHAPTER_LOOKUP_METHOD => lookup(params, state).await,
        "plugin.shutdown" => Ok(json!({"accepted": true})),
        _ => Err(unsupported_method()),
    }
}

async fn lookup(params: Value, state: &mut RuntimeState) -> Result<Value, PluginRpcError> {
    let config = read_config().await.map_err(|_| config_error())?;
    lookup_with_config(params, &config, state).await
}

async fn lookup_with_config(
    params: Value,
    config: &PluginConfig,
    state: &mut RuntimeState,
) -> Result<Value, PluginRpcError> {
    let request: ChapterLookupRpcRequest =
        serde_json::from_value(params).map_err(|_| invalid_lookup_request())?;
    validate_request(&request)?;
    if let Some(remaining_secs) = state.remaining_rate_limit_secs() {
        return Err(rate_limited_error(remaining_secs));
    }
    let client = state.client()?;
    let mut markers = Vec::new();
    let mut succeeded_episodes = 0_usize;
    let mut consecutive_failures = 0_usize;
    let deadline = tokio::time::Instant::now() + MAX_RPC_BUDGET;

    for episode in request.episodes {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            if succeeded_episodes == 0 {
                return Err(upstream_error());
            }
            break;
        }
        let outcome =
            match tokio::time::timeout(remaining, lookup_episode(&client, config, state, &episode))
                .await
            {
                Ok(result) => result?,
                Err(_) => {
                    if succeeded_episodes == 0 {
                        return Err(upstream_error());
                    }
                    break;
                }
            };
        match outcome {
            EpisodeLookupResult::Markers(episode_markers) => {
                succeeded_episodes += 1;
                consecutive_failures = 0;
                markers.extend(episode_markers);
            }
            EpisodeLookupResult::NotFound => {
                succeeded_episodes += 1;
                consecutive_failures = 0;
            }
            EpisodeLookupResult::TransientFailure => {
                consecutive_failures += 1;
                if consecutive_failures >= MAX_CONSECUTIVE_UPSTREAM_FAILURES {
                    return Err(upstream_error());
                }
            }
        }
    }
    if succeeded_episodes == 0 {
        return Err(upstream_error());
    }
    serde_json::to_value(ChapterLookupRpcResult { markers }).map_err(|_| invalid_output())
}

enum EpisodeLookupResult {
    Markers(Vec<ChapterDetectRpcMarker>),
    NotFound,
    TransientFailure,
}

async fn lookup_episode(
    client: &Client,
    config: &PluginConfig,
    state: &mut RuntimeState,
    episode: &ChapterLookupRpcEpisode,
) -> Result<EpisodeLookupResult, PluginRpcError> {
    let all_providers = providers_for(episode);
    if all_providers.is_empty() {
        return Err(invalid_lookup_request());
    }
    let providers = if config.fallback_provider_ids {
        all_providers.as_slice()
    } else {
        &all_providers[..1]
    };
    let mut saw_not_found = false;
    let mut saw_transient_failure = false;

    for &provider in providers {
        match fetch_media_for_provider(client, config, state, episode, provider).await? {
            FetchOutcome::Found(response) => {
                let episode_markers = markers_for_episode(episode, &response, config);
                if !episode_markers.is_empty() {
                    return Ok(EpisodeLookupResult::Markers(episode_markers));
                }
                // Upstream already matched this episode and confirmed there are no markers;
                // querying secondary external IDs only burns quota.
                return Ok(EpisodeLookupResult::NotFound);
            }
            FetchOutcome::NotFound => {
                saw_not_found = true;
            }
            FetchOutcome::AuthError => return Err(upstream_error()),
            FetchOutcome::RateLimited(retry_after_secs) => {
                return Err(rate_limited_error(retry_after_secs));
            }
            FetchOutcome::TransientError => {
                saw_transient_failure = true;
            }
        }
    }

    if saw_not_found {
        Ok(EpisodeLookupResult::NotFound)
    } else if saw_transient_failure {
        Ok(EpisodeLookupResult::TransientFailure)
    } else {
        Ok(EpisodeLookupResult::NotFound)
    }
}

async fn fetch_media_for_provider(
    client: &Client,
    config: &PluginConfig,
    state: &mut RuntimeState,
    episode: &ChapterLookupRpcEpisode,
    provider: LookupProvider<'_>,
) -> Result<FetchOutcome, PluginRpcError> {
    let mut url = Url::parse(&state.api_base).map_err(|_| upstream_error())?;
    {
        let mut query = url.query_pairs_mut();
        match provider {
            LookupProvider::Tmdb(id) => {
                query.append_pair("tmdb_id", &id.to_string());
            }
            LookupProvider::Tvdb(id) => {
                query.append_pair("tvdb_id", &id.to_string());
            }
            LookupProvider::Imdb(id) => {
                query.append_pair("imdb_id", id);
            }
        }
        query.append_pair("season", &episode.season_number.to_string());
        query.append_pair("episode", &episode.episode_number.to_string());
        if let Some(duration_ms) = duration_ms(episode.duration_ticks) {
            query.append_pair("duration_ms", &duration_ms.to_string());
        }
    }
    for attempt in 0..MAX_RETRIES {
        state.rate_limiter.wait().await;
        let mut request = client.get(url.clone()).header("Accept", "application/json");
        if let Some(api_key) = config
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            request = request.bearer_auth(api_key);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(_) => {
                if attempt + 1 == MAX_RETRIES {
                    return Ok(FetchOutcome::TransientError);
                }
                sleep(retry_delay(None, attempt, state.base_retry_delay)).await;
                continue;
            }
        };
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(FetchOutcome::NotFound);
        }
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            return Ok(FetchOutcome::AuthError);
        }
        if status == StatusCode::TOO_MANY_REQUESTS {
            let header_secs = retry_after_header_seconds(&response);
            let body = read_response_body(response)
                .await
                .ok()
                .and_then(|bytes| serde_json::from_slice::<RateLimitBody>(&bytes).ok())
                .unwrap_or_default();
            let retry_after_secs = body.retry_after_seconds.or(header_secs);
            let is_quota_exhausted = body.code.as_deref() == Some("usage_limit_exceeded")
                || retry_after_secs.is_some_and(|seconds| seconds > LONG_RATE_LIMIT_THRESHOLD_SECS);
            if is_quota_exhausted {
                let cooldown = state.mark_rate_limited(retry_after_secs);
                return Ok(FetchOutcome::RateLimited(cooldown));
            }
            if attempt + 1 == MAX_RETRIES {
                let cooldown = state
                    .mark_rate_limited(retry_after_secs.or(Some(MIN_RATE_LIMIT_COOLDOWN_SECS)));
                return Ok(FetchOutcome::RateLimited(cooldown));
            }
            let delay = retry_after_secs
                .map(|seconds| Duration::from_secs(seconds.min(10)))
                .unwrap_or_else(|| retry_delay(None, attempt, state.base_retry_delay));
            sleep(delay).await;
            continue;
        }
        if status.is_server_error() {
            if attempt + 1 == MAX_RETRIES {
                return Ok(FetchOutcome::TransientError);
            }
            sleep(retry_delay(
                Some(&response),
                attempt,
                state.base_retry_delay,
            ))
            .await;
            continue;
        }
        if !status.is_success() {
            return Ok(FetchOutcome::TransientError);
        }
        let bytes = match read_response_body(response).await {
            Ok(bytes) => bytes,
            Err(_) if attempt + 1 < MAX_RETRIES => {
                sleep(retry_delay(None, attempt, state.base_retry_delay)).await;
                continue;
            }
            Err(_) => return Ok(FetchOutcome::TransientError),
        };
        return serde_json::from_slice(&bytes)
            .map(FetchOutcome::Found)
            .map_err(|_| invalid_output());
    }
    Ok(FetchOutcome::TransientError)
}

async fn read_response_body(mut response: reqwest::Response) -> Result<Vec<u8>, PluginRpcError> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
    {
        return Err(upstream_error());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| upstream_error())? {
        if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(upstream_error());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn retry_after_header_seconds(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
}

fn retry_delay(
    response: Option<&reqwest::Response>,
    attempt: usize,
    base_delay: Duration,
) -> Duration {
    if let Some(seconds) = response.and_then(retry_after_header_seconds) {
        return Duration::from_secs(seconds.min(10));
    }
    let multiplier = 1_u32.checked_shl(attempt.min(3) as u32).unwrap_or(8);
    base_delay
        .saturating_mul(multiplier)
        .min(Duration::from_secs(10))
}

fn markers_for_episode(
    episode: &ChapterLookupRpcEpisode,
    response: &MediaResponse,
    config: &PluginConfig,
) -> Vec<ChapterDetectRpcMarker> {
    let mut markers = Vec::new();
    let mut intro_end_ms = None;
    if config.enable_intro {
        if let Some((start, end)) = response
            .intro
            .iter()
            .find_map(|segment| intro_range(segment, episode.duration_ticks))
        {
            intro_end_ms = Some(end);
            markers.push(marker(
                episode,
                ChapterDetectMarkerType::IntroStart,
                start,
                "Intro",
            ));
            markers.push(marker(
                episode,
                ChapterDetectMarkerType::IntroEnd,
                end,
                "Intro",
            ));
        }
    }
    if config.enable_credits {
        if let Some(start) = response
            .credits
            .iter()
            .filter_map(|segment| credits_start(segment, episode.duration_ticks))
            .find(|start| intro_end_ms.is_none_or(|end| *start >= end))
        {
            markers.push(marker(
                episode,
                ChapterDetectMarkerType::CreditsStart,
                start,
                "Credits",
            ));
        }
    }
    markers
}

fn marker(
    episode: &ChapterLookupRpcEpisode,
    marker_type: ChapterDetectMarkerType,
    start_ms: i64,
    name: &str,
) -> ChapterDetectRpcMarker {
    ChapterDetectRpcMarker {
        key: episode.key.clone(),
        marker_type,
        start_position_ticks: start_ms.saturating_mul(TICKS_PER_MILLISECOND),
        name: Some(name.to_owned()),
        confidence: 1.0,
    }
}

fn intro_range(segment: &SegmentTimestamp, duration_ticks: Option<i64>) -> Option<(i64, i64)> {
    let maximum = duration_ms(duration_ticks).unwrap_or(MAX_MEDIA_MILLISECONDS);
    let start = segment.start_ms.unwrap_or(0).clamp(0, maximum);
    let end = segment.end_ms.or_else(|| duration_ms(duration_ticks))?;
    let end = end.clamp(0, maximum);
    (end > start).then_some((start, end))
}

fn credits_start(segment: &SegmentTimestamp, duration_ticks: Option<i64>) -> Option<i64> {
    let maximum = duration_ms(duration_ticks).unwrap_or(MAX_MEDIA_MILLISECONDS);
    segment.start_ms.map(|start| start.clamp(0, maximum))
}

fn providers_for(episode: &ChapterLookupRpcEpisode) -> Vec<LookupProvider<'_>> {
    let mut providers = Vec::with_capacity(3);
    if let Some(id) = episode.tmdb_id.filter(|id| *id > 0) {
        providers.push(LookupProvider::Tmdb(id));
    }
    if let Some(id) = episode.tvdb_id.filter(|id| *id > 0) {
        providers.push(LookupProvider::Tvdb(id));
    }
    if let Some(id) = episode.imdb_id.as_deref().filter(|id| !id.is_empty()) {
        providers.push(LookupProvider::Imdb(id));
    }
    providers
}

#[cfg(test)]
fn provider_for(episode: &ChapterLookupRpcEpisode) -> Option<LookupProvider<'_>> {
    providers_for(episode).into_iter().next()
}

fn duration_ms(duration_ticks: Option<i64>) -> Option<i64> {
    duration_ticks
        .filter(|duration| *duration > 0)
        .map(|duration| duration / TICKS_PER_MILLISECOND)
        .filter(|duration| *duration > 0)
}

fn validate_request(request: &ChapterLookupRpcRequest) -> Result<(), PluginRpcError> {
    if request.episodes.is_empty() || request.episodes.len() > MAX_EPISODES {
        return Err(invalid_lookup_request());
    }
    let mut keys = HashMap::new();
    for episode in &request.episodes {
        let valid_imdb = episode.imdb_id.as_deref().is_none_or(|value| {
            value.len() > 2
                && value.len() <= 32
                && value.starts_with("tt")
                && value[2..]
                    .chars()
                    .all(|character| character.is_ascii_digit())
        });
        if episode.key.is_empty()
            || episode.key.len() > 128
            || keys.insert(episode.key.clone(), ()).is_some()
            || !(0..=1000).contains(&episode.season_number)
            || !(0..=10000).contains(&episode.episode_number)
            || !valid_imdb
            || providers_for(episode).is_empty()
            || episode
                .duration_ticks
                .is_some_and(|duration| !(1..=3_600_000_000_000).contains(&duration))
        {
            return Err(invalid_lookup_request());
        }
    }
    Ok(())
}

async fn read_config() -> io::Result<PluginConfig> {
    let Some(path) = env::var_os("LUX_PLUGIN_CONFIG_PATH")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            env::var_os("LUX_CONFIG_DIR")
                .filter(|value| !value.is_empty())
                .map(|dir| {
                    PathBuf::from(dir)
                        .join("plugin-config")
                        .join(format!("{PLUGIN_ID}.json"))
                })
        })
    else {
        return Ok(PluginConfig::default());
    };
    let bytes = match fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(PluginConfig::default());
        }
        Err(error) => return Err(error),
    };
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "config too large",
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))
}

struct RequestRateLimiter {
    min_interval: Duration,
    last_request: Option<tokio::time::Instant>,
}

impl RequestRateLimiter {
    fn new(min_interval: Duration) -> Self {
        Self {
            min_interval,
            last_request: None,
        }
    }

    async fn wait(&mut self) {
        if !self.min_interval.is_zero()
            && let Some(last_request) = self.last_request
        {
            let elapsed = last_request.elapsed();
            if elapsed < self.min_interval {
                sleep(self.min_interval - elapsed).await;
            }
        }
        self.last_request = Some(tokio::time::Instant::now());
    }
}

fn invalid_request() -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_INVALID_REQUEST".to_owned(),
        message: "invalid plugin request".to_owned(),
    }
}

fn unsupported_method() -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_UNSUPPORTED_METHOD".to_owned(),
        message: "unsupported plugin method".to_owned(),
    }
}

fn invalid_lookup_request() -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_INVALID_REQUEST".to_owned(),
        message: "invalid chapter lookup request".to_owned(),
    }
}

fn invalid_output() -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_INVALID_OUTPUT".to_owned(),
        message: "invalid chapter lookup output".to_owned(),
    }
}

fn config_error() -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_CONFIG_ERROR".to_owned(),
        message: "chapter lookup configuration is invalid".to_owned(),
    }
}

fn upstream_error() -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_UPSTREAM_ERROR".to_owned(),
        message: "TheIntroDB request failed".to_owned(),
    }
}

fn rate_limited_error(retry_after_secs: u64) -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_RATE_LIMITED".to_owned(),
        message: format!("TheIntroDB usage limit exceeded; retry_after_seconds={retry_after_secs}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn episode() -> ChapterLookupRpcEpisode {
        ChapterLookupRpcEpisode {
            key: "episode".to_owned(),
            tmdb_id: Some(123),
            tvdb_id: Some(456),
            imdb_id: Some("tt1234567".to_owned()),
            season_number: 1,
            episode_number: 2,
            duration_ticks: Some(1_800_000_000),
        }
    }

    #[test]
    fn provider_lookup_prefers_tmdb_then_tvdb_then_imdb() {
        let mut value = episode();
        assert_eq!(provider_for(&value), Some(LookupProvider::Tmdb(123)));
        value.tmdb_id = None;
        assert_eq!(provider_for(&value), Some(LookupProvider::Tvdb(456)));
        value.tvdb_id = None;
        assert_eq!(
            provider_for(&value),
            Some(LookupProvider::Imdb("tt1234567"))
        );
    }

    #[test]
    fn converts_ranges_to_ticks_and_requires_a_real_credits_start() {
        let value = episode();
        let response = MediaResponse {
            intro: vec![SegmentTimestamp {
                start_ms: None,
                end_ms: Some(90_000),
            }],
            credits: vec![SegmentTimestamp {
                start_ms: Some(165_000),
                end_ms: None,
            }],
        };
        let markers = markers_for_episode(&value, &response, &PluginConfig::default());
        assert_eq!(markers.len(), 3);
        assert_eq!(markers[0].start_position_ticks, 0);
        assert_eq!(markers[1].start_position_ticks, 900_000_000);
        assert_eq!(markers[2].start_position_ticks, 1_650_000_000);
    }

    #[test]
    fn ignores_unbounded_intro_and_credits_without_a_start() {
        let value = episode();
        let response = MediaResponse {
            intro: vec![SegmentTimestamp {
                start_ms: Some(10),
                end_ms: Some(5),
            }],
            credits: vec![SegmentTimestamp {
                start_ms: None,
                end_ms: Some(1_700_000),
            }],
        };
        assert!(markers_for_episode(&value, &response, &PluginConfig::default()).is_empty());
    }

    #[test]
    fn duration_is_sent_in_milliseconds() {
        assert_eq!(duration_ms(Some(1_800_000_000)), Some(180_000));
        assert_eq!(duration_ms(None), None);
    }

    #[test]
    fn skips_overlapping_credits_before_intro_end() {
        let value = episode();
        let response = MediaResponse {
            intro: vec![SegmentTimestamp {
                start_ms: Some(10_000),
                end_ms: Some(90_000),
            }],
            credits: vec![
                SegmentTimestamp {
                    start_ms: Some(60_000),
                    end_ms: None,
                },
                SegmentTimestamp {
                    start_ms: Some(165_000),
                    end_ms: None,
                },
            ],
        };
        let markers = markers_for_episode(&value, &response, &PluginConfig::default());
        assert_eq!(markers.len(), 3);
        assert_eq!(markers[2].start_position_ticks, 1_650_000_000);
    }

    #[tokio::test]
    async fn falls_back_across_provider_ids_and_preserves_batch_on_isolated_failure() {
        use axum::{Router, extract::Query, routing::get};

        let app = Router::new().route(
            "/v3/media",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                if params.get("episode").map(String::as_str) == Some("1") {
                    if params.contains_key("tmdb_id") {
                        return (StatusCode::NOT_FOUND, String::new());
                    }
                    if params.get("tvdb_id").map(String::as_str) == Some("456") {
                        return (
                            StatusCode::OK,
                            json!({
                                "intro": [{"start_ms": 5000, "end_ms": 85000}],
                                "credits": [{"start_ms": 170000}]
                            })
                            .to_string(),
                        );
                    }
                }
                if params.get("episode").map(String::as_str) == Some("2") {
                    return (StatusCode::INTERNAL_SERVER_ERROR, String::new());
                }
                (StatusCode::NOT_FOUND, String::new())
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        let mut state = RuntimeState {
            client: None,
            rate_limiter: RequestRateLimiter::new(Duration::ZERO),
            api_base: format!("http://{addr}/v3/media"),
            base_retry_delay: Duration::from_millis(5),
            rate_limited_until: None,
        };
        let fallback_config = PluginConfig {
            fallback_provider_ids: true,
            ..PluginConfig::default()
        };
        let result_val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1.clone(), ep2.clone()],
            })
            .expect("request json"),
            &fallback_config,
            &mut state,
        )
        .await
        .expect("isolated failure should preserve ep-1 results");
        let result: ChapterLookupRpcResult =
            serde_json::from_value(result_val).expect("valid lookup result");
        assert_eq!(result.markers.len(), 3);
        assert!(result.markers.iter().all(|m| m.key == "ep-1"));
        assert_eq!(result.markers[0].start_position_ticks, 50_000_000);

        // Default config queries only the primary provider ID (tmdb_id) on 404 to prevent
        // 2-3x quota burn and 429 rate-limit exhaustion.
        let default_val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1],
            })
            .expect("request json"),
            &PluginConfig::default(),
            &mut state,
        )
        .await
        .expect("primary-id 404 should return empty markers without fallback queries");
        let default_result: ChapterLookupRpcResult =
            serde_json::from_value(default_val).expect("valid default lookup result");
        assert!(default_result.markers.is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn aborts_immediately_on_usage_limit_exceeded_and_skips_subsequent_batches() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        use axum::{Router, routing::get};

        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_route = Arc::clone(&hits);
        let app = Router::new().route(
            "/v3/media",
            get(move || {
                let hits = Arc::clone(&hits_for_route);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        json!({
                            "code": "usage_limit_exceeded",
                            "error": "Usage limit exceeded",
                            "retry_after": "14.0 hours",
                            "retry_after_seconds": 50536
                        })
                        .to_string(),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        let mut state = RuntimeState {
            client: None,
            rate_limiter: RequestRateLimiter::new(Duration::ZERO),
            api_base: format!("http://{addr}/v3/media"),
            base_retry_delay: Duration::from_millis(5),
            rate_limited_until: None,
        };
        let err = lookup(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1.clone(), ep2.clone()],
            })
            .expect("request json"),
            &mut state,
        )
        .await
        .expect_err("quota exhaustion must abort immediately");
        assert_eq!(err.code, "CHAPTER_LOOKUP_RATE_LIMITED");
        assert!(
            err.message.contains("retry_after_seconds=50536"),
            "{}",
            err.message
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        let second_err = lookup(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1],
            })
            .expect("request json"),
            &mut state,
        )
        .await
        .expect_err("subsequent batch during cooldown must fail fast without network call");
        assert_eq!(second_err.code, "CHAPTER_LOOKUP_RATE_LIMITED");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        server.abort();
    }
}
