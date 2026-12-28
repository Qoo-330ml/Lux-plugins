use std::{
    fmt,
    future::Future,
    io,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use luxd::application::{
    danmaku::{validate_danmaku_xml, validate_provider_base_url},
    media_matching::{MediaKind, normalize_title, parse_media_name},
    plugin_protocol::{
        DANMAKU_FETCH_METHOD, DANMAKU_MATCH_METHOD, DANMAKU_SEARCH_METHOD, DanmakuFetchResult,
        DanmakuFetchRpcRequest, DanmakuMatchRpcRequest, DanmakuMatchRpcResult, DanmakuMatchStatus,
        DanmakuSearchCandidate, DanmakuSearchEpisode, DanmakuSearchResult, DanmakuSearchRpcRequest,
        MAX_DANMAKU_IDENTIFIER_CHARS, MAX_DANMAKU_SEARCH_EPISODES, MAX_DANMAKU_TITLE_CHARS,
        PluginRequest, PluginResponse, PluginRpcError, normalized_danmaku_identifier,
    },
};
use reqwest::{Client, StatusCode, Url};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::Mutex,
    time::{sleep, timeout},
};

const PLUGIN_ID: &str = "org.lux.danmaku";
const PLUGIN_NAME: &str = "弹幕匹配";
/// Maximum raw XML bytes carried in one RPC response. Base64 expands 2.5 MiB to ~3.33 MiB,
/// keeping the complete JSON response line strictly below the host's 4 MiB transport frame cap.
const MAX_RPC_XML_BYTES: usize = 2_560 * 1024;
/// Budget for one serialized search answer, kept below the host's 4 MiB plugin response line.
const MAX_SEARCH_RESPONSE_BYTES: usize = 2_560 * 1024;
/// The only provider label this plugin serves; it is echoed on search candidates.
const PROVIDER_LABEL: &str = "dandanplay";
const MAX_PROVIDER_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const PROVIDER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PROVIDER_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_PROVIDER_ATTEMPTS: usize = 2;
/// Overall wall-clock budget per RPC, strictly below the host's 60s default danmaku call timeout
/// so slow upstreams return a structured `PROVIDER_UNAVAILABLE` error instead of getting killed.
const MAX_RPC_BUDGET: Duration = Duration::from_secs(45);
const MAX_RETRY_AFTER_SECS: u64 = 5;
const MAX_INFLIGHT_REQUESTS: usize = 16;
const MAX_REQUEST_LINE_BYTES: usize = 1024 * 1024;

#[derive(Default)]
struct ProviderCache {
    cached: Option<CachedProvider>,
}

struct CachedProvider {
    provider_url: String,
    proxy_url: Option<String>,
    client: DanmakuProviderClient,
}

impl ProviderCache {
    async fn get_or_build(
        cache: &Arc<Mutex<Self>>,
    ) -> Result<DanmakuProviderClient, DanmakuProviderError> {
        let provider_url = provider_url()
            .await
            .ok_or(DanmakuProviderError::InvalidRequest)?;
        let proxy_url = std::env::var("LUX_PROXY_URL").ok();
        let mut guard = cache.lock().await;
        if let Some(cached) = guard.cached.as_ref()
            && cached.provider_url == provider_url
            && cached.proxy_url == proxy_url
        {
            return Ok(cached.client.clone());
        }
        let client = DanmakuProviderClient::new(&provider_url, proxy_url.as_deref())?;
        guard.cached = Some(CachedProvider {
            provider_url,
            proxy_url,
            client: client.clone(),
        });
        Ok(client)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum MatchAttempt {
    Matched(DanmakuMatch),
    NoMatch,
    EndpointUnsupported,
}

#[derive(Clone)]
struct DanmakuProviderClient {
    client: Client,
    base: String,
}

impl DanmakuProviderClient {
    fn new(base_url: &str, proxy_url: Option<&str>) -> Result<Self, DanmakuProviderError> {
        let base = validate_provider_base_url(base_url)
            .map_err(|_| DanmakuProviderError::InvalidProviderUrl)?
            .normalized()
            .to_owned();
        let builder = luxd::network::client_builder_from_env_or(proxy_url)
            .map_err(|_| DanmakuProviderError::InvalidProxy)?;
        let client = builder
            .connect_timeout(PROVIDER_CONNECT_TIMEOUT)
            .timeout(PROVIDER_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| DanmakuProviderError::Client)?;
        Ok(Self { client, base })
    }

    async fn match_filename_direct(
        &self,
        file_name: &str,
    ) -> Result<MatchAttempt, DanmakuProviderError> {
        if file_name.trim().is_empty() || file_name.chars().count() > 1024 {
            return Err(DanmakuProviderError::InvalidRequest);
        }
        let url = self.api_url("match")?;
        let payload = json!({ "fileName": file_name });
        let response = self
            .send_with_retry(|| self.client.post(url.clone()).json(&payload))
            .await?;
        if matches!(
            response.status(),
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
        ) {
            return Ok(MatchAttempt::EndpointUnsupported);
        }
        let body = self.read_response(response).await?;
        let value: Value =
            serde_json::from_slice(&body).map_err(|_| DanmakuProviderError::InvalidResponse)?;
        let Some(first) = value
            .get("matches")
            .and_then(Value::as_array)
            .and_then(|matches| matches.first())
        else {
            return Ok(MatchAttempt::NoMatch);
        };
        let episode_id = json_string(first.get("episodeId"))
            .filter(|value| !value.is_empty())
            .ok_or(DanmakuProviderError::InvalidResponse)?;
        Ok(MatchAttempt::Matched(DanmakuMatch {
            anime_id: json_string(first.get("animeId")),
            episode_id,
        }))
    }

    async fn fallback_match(
        &self,
        file_name: &str,
    ) -> Result<Option<DanmakuMatch>, DanmakuProviderError> {
        if file_name.trim().is_empty() || file_name.chars().count() > 1024 {
            return Err(DanmakuProviderError::InvalidRequest);
        }
        if let Some(parsed) = parse_media_name(file_name, MediaKind::Episode)
            && let Some(episode_number) = parsed.episode
        {
            let mut url = self.api_url("search/episodes")?;
            {
                let mut query = url.query_pairs_mut();
                query.append_pair("anime", &parsed.title);
                query.append_pair("episode", &episode_number.to_string());
                if let Some(season) = parsed.season {
                    query.append_pair("season", &season.to_string());
                }
            }
            let response = self
                .send_with_retry(|| self.client.get(url.clone()))
                .await?;
            let body = match self.read_response(response).await {
                Ok(body) => body,
                Err(DanmakuProviderError::Unsupported) => return Ok(None),
                Err(error) => return Err(error),
            };
            let value: Value =
                serde_json::from_slice(&body).map_err(|_| DanmakuProviderError::InvalidResponse)?;
            let normalized_title = normalize_title(&parsed.title);
            let Some((episode_id, anime_id)) =
                find_episode_match(&value, episode_number, &normalized_title, None)
            else {
                return Ok(None);
            };
            return Ok(Some(DanmakuMatch {
                anime_id,
                episode_id,
            }));
        }

        let Some(parsed) = parse_media_name(file_name, MediaKind::Movie) else {
            return Ok(None);
        };
        let mut url = self.api_url("search/episodes")?;
        url.query_pairs_mut().append_pair("anime", &parsed.title);
        let response = self
            .send_with_retry(|| self.client.get(url.clone()))
            .await?;
        let body = match self.read_response(response).await {
            Ok(body) => body,
            Err(DanmakuProviderError::Unsupported) => return Ok(None),
            Err(error) => return Err(error),
        };
        let value: Value =
            serde_json::from_slice(&body).map_err(|_| DanmakuProviderError::InvalidResponse)?;
        let normalized_title = normalize_title(&parsed.title);
        let Some((episode_id, anime_id)) = find_movie_match(&value, &normalized_title) else {
            return Ok(None);
        };
        Ok(Some(DanmakuMatch {
            anime_id,
            episode_id,
        }))
    }

    /// Dandanplay-compatible episode search used by the manual match picker.
    ///
    /// A missing endpoint is an empty answer, not an error, so the picker can say "no results".
    /// Anime or episodes that do not fit the host contract are dropped one by one instead of
    /// failing the whole answer.
    async fn search_episodes(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<DanmakuSearchResult, DanmakuProviderError> {
        let mut url = self.api_url("search/episodes")?;
        url.query_pairs_mut().append_pair("anime", query);
        let response = self
            .send_with_retry(|| self.client.get(url.clone()))
            .await?;
        let body = match self.read_response(response).await {
            Ok(body) => body,
            Err(DanmakuProviderError::Unsupported) => {
                return Ok(DanmakuSearchResult {
                    candidates: Vec::new(),
                });
            }
            Err(error) => return Err(error),
        };
        let value: Value =
            serde_json::from_slice(&body).map_err(|_| DanmakuProviderError::InvalidResponse)?;
        let animes = value
            .get("animes")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let mut candidates = Vec::new();
        for anime in animes {
            if candidates.len() >= limit {
                break;
            }
            if let Some(candidate) = search_candidate(anime) {
                candidates.push(candidate);
            }
        }
        let mut result = DanmakuSearchResult { candidates };
        // Stay inside the host's response line even for a very wide answer.
        while serde_json::to_vec(&result)
            .map_err(|_| DanmakuProviderError::InvalidResponse)?
            .len()
            > MAX_SEARCH_RESPONSE_BYTES
        {
            if result.candidates.pop().is_none() {
                break;
            }
        }
        Ok(result)
    }

    async fn fetch_episode_xml(&self, episode_id: &str) -> Result<Vec<u8>, DanmakuProviderError> {
        if episode_id.trim().is_empty() || episode_id.chars().count() > 256 {
            return Err(DanmakuProviderError::InvalidRequest);
        }
        let mut url = self.api_url("comment")?;
        url.path_segments_mut()
            .map_err(|_| DanmakuProviderError::InvalidProviderUrl)?
            .push(episode_id);
        url.query_pairs_mut().append_pair("format", "xml");
        let response = self
            .send_with_retry(|| self.client.get(url.clone()))
            .await?;
        let body = self.read_response(response).await?;
        normalize_danmaku_payload(body)
    }

    async fn send_with_retry<F>(
        &self,
        mut build_request: F,
    ) -> Result<reqwest::Response, DanmakuProviderError>
    where
        F: FnMut() -> reqwest::RequestBuilder,
    {
        for attempt in 0..MAX_PROVIDER_ATTEMPTS {
            match build_request().send().await {
                Ok(response) => {
                    let status = response.status();
                    if (status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error())
                        && attempt + 1 < MAX_PROVIDER_ATTEMPTS
                    {
                        sleep(retry_delay(Some(&response), attempt)).await;
                        continue;
                    }
                    return Ok(response);
                }
                Err(_) if attempt + 1 < MAX_PROVIDER_ATTEMPTS => {
                    sleep(retry_delay(None, attempt)).await;
                }
                Err(_) => return Err(DanmakuProviderError::Unavailable),
            }
        }
        Err(DanmakuProviderError::Unavailable)
    }

    fn api_url(&self, operation: &str) -> Result<Url, DanmakuProviderError> {
        let mut url =
            Url::parse(&self.base).map_err(|_| DanmakuProviderError::InvalidProviderUrl)?;
        let base_path = url.path().trim_end_matches('/');
        let path = if base_path.ends_with("/api/v2") {
            format!("{base_path}/{operation}")
        } else {
            format!("{base_path}/api/v2/{operation}")
        };
        url.set_path(&path);
        url.set_query(None);
        Ok(url)
    }

    async fn read_response(
        &self,
        mut response: reqwest::Response,
    ) -> Result<Vec<u8>, DanmakuProviderError> {
        let status = response.status();
        if !status.is_success() {
            return Err(
                if status == StatusCode::NOT_FOUND || status == StatusCode::METHOD_NOT_ALLOWED {
                    DanmakuProviderError::Unsupported
                } else {
                    DanmakuProviderError::HttpStatus(status.as_u16())
                },
            );
        }
        if response
            .content_length()
            .is_some_and(|length| length > MAX_PROVIDER_RESPONSE_BYTES as u64)
        {
            return Err(DanmakuProviderError::ResponseTooLarge);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| DanmakuProviderError::Unavailable)?
        {
            if body.len().saturating_add(chunk.len()) > MAX_PROVIDER_RESPONSE_BYTES {
                return Err(DanmakuProviderError::ResponseTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DanmakuMatch {
    anime_id: Option<String>,
    episode_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum DanmakuProviderError {
    InvalidProviderUrl,
    InvalidProxy,
    InvalidRequest,
    Client,
    Unavailable,
    Unsupported,
    HttpStatus(u16),
    ResponseTooLarge,
    InvalidResponse,
    InvalidXml,
}

fn retry_delay(response: Option<&reqwest::Response>, attempt: usize) -> Duration {
    if let Some(seconds) = response
        .and_then(|resp| resp.headers().get("retry-after"))
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
    {
        return Duration::from_secs(seconds.min(MAX_RETRY_AFTER_SECS));
    }
    match attempt {
        0 => Duration::from_millis(200),
        _ => Duration::from_millis(500),
    }
}

fn normalize_danmaku_payload(body: Vec<u8>) -> Result<Vec<u8>, DanmakuProviderError> {
    if validate_danmaku_xml(&body).is_ok() {
        return enforce_rpc_xml_budget(body, MAX_RPC_XML_BYTES);
    }
    let trimmed = body
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .map(|index| &body[index..])
        .unwrap_or_default();
    if trimmed.starts_with(b"{")
        && let Some(xml) = convert_dandanplay_json_to_xml(trimmed, MAX_RPC_XML_BYTES)?
        && validate_danmaku_xml(&xml).is_ok()
    {
        return Ok(xml);
    }
    Err(DanmakuProviderError::InvalidXml)
}

fn enforce_rpc_xml_budget(xml: Vec<u8>, max_bytes: usize) -> Result<Vec<u8>, DanmakuProviderError> {
    if xml.len() <= max_bytes {
        return Ok(xml);
    }
    if let Some(trimmed) = trim_danmaku_xml_to_budget(&xml, max_bytes)
        && validate_danmaku_xml(&trimmed).is_ok()
    {
        return Ok(trimmed);
    }
    Err(DanmakuProviderError::ResponseTooLarge)
}

/// Safely trims trailing `<d ...>...</d>` nodes from an oversized Bilibili XML document so the
/// result stays within `max_bytes` while remaining valid XML. Returns `None` if no complete `<d>`
/// node fits (for example a single malformed or multi-megabyte comment node).
fn trim_danmaku_xml_to_budget(xml: &[u8], max_bytes: usize) -> Option<Vec<u8>> {
    const CLOSING_ROOT: &str = "</i>";
    const CLOSING_COMMENT: &str = "</d>";
    let text = std::str::from_utf8(xml).ok()?;
    let budget = max_bytes.checked_sub(CLOSING_ROOT.len())?;
    let mut end = budget.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = &text[..end];
    let last_close = prefix.rfind(CLOSING_COMMENT)?;
    let cut_end = last_close + CLOSING_COMMENT.len();
    let kept = &text[..cut_end];
    if !kept.contains("<d ") && !kept.contains("<d>") {
        return None;
    }
    let mut out = String::with_capacity(cut_end + CLOSING_ROOT.len());
    out.push_str(kept);
    out.push_str(CLOSING_ROOT);
    let bytes = out.into_bytes();
    (bytes.len() <= max_bytes).then_some(bytes)
}

fn convert_dandanplay_json_to_xml(
    bytes: &[u8],
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, DanmakuProviderError> {
    const CLOSING_ROOT: &str = "</i>";
    let value: Value = match serde_json::from_slice(bytes) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    let Some(comments) = value.get("comments").and_then(Value::as_array) else {
        return Ok(None);
    };
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><i>");
    let mut entry = String::new();
    let mut written = 0_usize;
    let mut truncated_by_budget = false;
    for comment in comments {
        let Some(raw_p) = comment.get("p").and_then(Value::as_str).map(str::trim) else {
            continue;
        };
        let Some(raw_m) = comment.get("m").and_then(Value::as_str) else {
            continue;
        };
        if raw_p.is_empty() {
            continue;
        }
        let normalized_p = normalize_dandanplay_p_attribute(raw_p);
        entry.clear();
        entry.push_str("<d p=\"");
        push_xml_escaped(&mut entry, &normalized_p);
        entry.push_str("\">");
        push_xml_escaped(&mut entry, raw_m);
        entry.push_str("</d>");
        if xml
            .len()
            .saturating_add(entry.len())
            .saturating_add(CLOSING_ROOT.len())
            > max_bytes
        {
            truncated_by_budget = true;
            break;
        }
        xml.push_str(&entry);
        written += 1;
    }
    if written == 0 {
        return if truncated_by_budget {
            Err(DanmakuProviderError::ResponseTooLarge)
        } else {
            Ok(None)
        };
    }
    xml.push_str(CLOSING_ROOT);
    Ok(Some(xml.into_bytes()))
}

fn normalize_dandanplay_p_attribute(raw: &str) -> String {
    let parts: Vec<&str> = raw.split(',').map(str::trim).collect();
    if parts.len() == 4 {
        // Dandanplay JSON uses "time,mode,color,userId"; Bilibili XML expects 8 fields.
        format!(
            "{},{},25,{},0,0,{},0",
            parts[0], parts[1], parts[2], parts[3]
        )
    } else {
        raw.to_owned()
    }
}

fn push_xml_escaped(output: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '&' => output.push_str("&amp;"),
            '<' => output.push_str("&lt;"),
            '>' => output.push_str("&gt;"),
            '"' => output.push_str("&quot;"),
            '\'' => output.push_str("&apos;"),
            c if c.is_control() && !matches!(c, '\t' | '\n' | '\r') => {}
            c => output.push(c),
        }
    }
}

fn json_string(value: Option<&Value>) -> Option<String> {
    value
        .and_then(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .or_else(|| value.as_i64().map(|value| value.to_string()))
        })
        .filter(|value| !value.trim().is_empty())
}

fn search_candidate(anime: &Value) -> Option<DanmakuSearchCandidate> {
    let anime_id = normalized_danmaku_identifier(
        &json_string(anime.get("animeId"))?,
        MAX_DANMAKU_IDENTIFIER_CHARS,
    )?;
    let anime_title = normalized_danmaku_identifier(
        &json_string(anime.get("animeTitle"))?,
        MAX_DANMAKU_TITLE_CHARS,
    )?;
    let episodes: Vec<DanmakuSearchEpisode> = anime
        .get("episodes")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .filter_map(|episode| {
            Some(DanmakuSearchEpisode {
                episode_id: normalized_danmaku_identifier(
                    &json_string(episode.get("episodeId"))?,
                    MAX_DANMAKU_IDENTIFIER_CHARS,
                )?,
                title: normalized_danmaku_identifier(
                    &json_string(episode.get("episodeTitle"))?,
                    MAX_DANMAKU_TITLE_CHARS,
                )?,
            })
        })
        .take(MAX_DANMAKU_SEARCH_EPISODES)
        .collect();
    // A candidate without a pickable episode is useless to the manual picker.
    if episodes.is_empty() {
        return None;
    }
    Some(DanmakuSearchCandidate {
        provider: Some(PROVIDER_LABEL.to_owned()),
        anime_id,
        anime_title,
        episodes,
    })
}

fn title_match_rank(anime_title: &str, normalized_target: &str) -> Option<(u8, usize)> {
    if normalized_target.is_empty() {
        return Some((2, anime_title.len()));
    }
    let normalized_anime = normalize_title(anime_title);
    if normalized_anime.is_empty() {
        return None;
    }
    if normalized_anime == normalized_target {
        Some((0, 0))
    } else if normalized_anime.contains(normalized_target)
        || normalized_target.contains(&normalized_anime)
    {
        let diff = normalized_anime.len().abs_diff(normalized_target.len());
        Some((1, diff))
    } else {
        None
    }
}

fn find_episode_match(
    value: &Value,
    expected_episode: u32,
    normalized_title: &str,
    inherited_anime_id: Option<String>,
) -> Option<(String, Option<String>)> {
    if let Some(animes) = value.get("animes").and_then(Value::as_array) {
        let mut best: Option<((u8, usize), String, Option<String>)> = None;
        for anime in animes {
            let Some(object) = anime.as_object() else {
                continue;
            };
            let rank = match json_string(object.get("animeTitle")) {
                Some(title) => match title_match_rank(&title, normalized_title) {
                    Some(rank) => rank,
                    None => continue,
                },
                None => (2, usize::MAX),
            };
            let anime_id =
                json_string(object.get("animeId")).or_else(|| inherited_anime_id.clone());
            let matched = object
                .get("episodes")
                .and_then(Value::as_array)
                .and_then(|episodes| {
                    episodes.iter().find_map(|episode| {
                        let ep_obj = episode.as_object()?;
                        let episode_id = json_string(ep_obj.get("episodeId"))?;
                        object_episode_number(ep_obj)
                            .filter(|number| *number == expected_episode)
                            .map(|_| (episode_id, anime_id.clone()))
                    })
                });
            if let Some((episode_id, anime_id)) = matched {
                if best
                    .as_ref()
                    .is_none_or(|(best_rank, _, _)| rank < *best_rank)
                {
                    best = Some((rank, episode_id, anime_id));
                }
            }
        }
        if let Some((_, episode_id, anime_id)) = best {
            return Some((episode_id, anime_id));
        }
        return None;
    }

    match value {
        Value::Array(values) => values.iter().find_map(|value| {
            find_episode_match(
                value,
                expected_episode,
                normalized_title,
                inherited_anime_id.clone(),
            )
        }),
        Value::Object(object) => {
            let anime_id = json_string(object.get("animeId")).or(inherited_anime_id);
            if let Some(anime_title) = json_string(object.get("animeTitle"))
                && title_match_rank(&anime_title, normalized_title).is_none()
            {
                return None;
            }
            if let Some(episode_id) = json_string(object.get("episodeId"))
                && object_episode_number(object).is_some_and(|number| number == expected_episode)
            {
                return Some((episode_id, anime_id));
            }
            object.values().find_map(|value| {
                find_episode_match(value, expected_episode, normalized_title, anime_id.clone())
            })
        }
        _ => None,
    }
}

fn find_movie_match(value: &Value, normalized_title: &str) -> Option<(String, Option<String>)> {
    if normalized_title.is_empty() {
        return None;
    }
    let animes = value.get("animes").and_then(Value::as_array)?;
    let mut best: Option<((u8, usize), String, Option<String>)> = None;
    for anime in animes {
        let Some(object) = anime.as_object() else {
            continue;
        };
        let Some(anime_title) = json_string(object.get("animeTitle")) else {
            continue;
        };
        let Some(rank) = title_match_rank(&anime_title, normalized_title) else {
            continue;
        };
        let Some(episodes) = object.get("episodes").and_then(Value::as_array) else {
            continue;
        };
        // Only match single-episode entries for movies so we never grab Ep 1 of a TV series.
        if episodes.len() != 1 {
            continue;
        }
        let Some(episode_id) = episodes[0]
            .as_object()
            .and_then(|episode| json_string(episode.get("episodeId")))
        else {
            continue;
        };
        let anime_id = json_string(object.get("animeId"));
        if best
            .as_ref()
            .is_none_or(|(best_rank, _, _)| rank < *best_rank)
        {
            best = Some((rank, episode_id, anime_id));
        }
    }
    best.map(|(_, episode_id, anime_id)| (episode_id, anime_id))
}

fn object_episode_number(object: &serde_json::Map<String, Value>) -> Option<u32> {
    object
        .get("episodeNumber")
        .or_else(|| object.get("episodeNo"))
        .and_then(|value| {
            value
                .as_u64()
                .and_then(|number| u32::try_from(number).ok())
                .or_else(|| {
                    value
                        .as_str()
                        .and_then(|text| text.trim().parse::<u32>().ok())
                })
        })
        .or_else(|| {
            json_string(object.get("episodeTitle")).and_then(|title| parse_episode_number(&title))
        })
}

fn parse_episode_number(title: &str) -> Option<u32> {
    if let Some(episode) = parse_media_name(&format!("x {title}"), MediaKind::Episode)
        .and_then(|parsed| parsed.episode)
    {
        return Some(episode);
    }
    if let Some(episode) = parse_cjk_episode_number(title) {
        return Some(episode);
    }
    let mut fallback_year = None;
    for number in title
        .split(|character: char| !character.is_ascii_digit())
        .filter(|value| !value.is_empty())
        .filter_map(|value| value.parse::<u32>().ok())
    {
        if (1900..=2099).contains(&number) {
            if fallback_year.is_none() {
                fallback_year = Some(number);
            }
            continue;
        }
        return Some(number);
    }
    fallback_year
}

fn parse_cjk_episode_number(title: &str) -> Option<u32> {
    let mut rest = title;
    while let Some(pos) = rest.find('第') {
        let after = &rest[pos + '第'.len_utf8()..];
        let trimmed = after.trim_start();
        let digit_len = trimmed
            .bytes()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        if digit_len > 0 {
            let suffix = trimmed[digit_len..].trim_start();
            if suffix.starts_with(['话', '話', '集', '期', '回'])
                && let Ok(number) = trimmed[..digit_len].parse::<u32>()
            {
                return Some(number);
            }
        }
        rest = after;
    }
    None
}

impl fmt::Display for DanmakuProviderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&error_message(self))
    }
}

impl std::error::Error for DanmakuProviderError {}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cache = Arc::new(Mutex::new(ProviderCache::default()));
    #[cfg(unix)]
    if let Some(uds_args) =
        luxd::plugin_sdk::UdsCliArgs::from_env().map_err(io::Error::other)?
    {
        let cache = Arc::clone(&cache);
        let permits = Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_REQUESTS));
        luxd::plugin_sdk::serve_uds_rpc(uds_args, move |request| {
            let cache = Arc::clone(&cache);
            let permits = Arc::clone(&permits);
            async move {
                let _permit = if matches!(
                    request.method.as_str(),
                    DANMAKU_MATCH_METHOD | DANMAKU_SEARCH_METHOD | DANMAKU_FETCH_METHOD
                ) {
                    permits.acquire_owned().await.ok()
                } else {
                    None
                };
                handle_request(request, cache).await
            }
        })
        .await?;
        return Ok(());
    }

    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let mut output = BufWriter::new(stdout);
    let mut inflight: Vec<Pin<Box<dyn Future<Output = PluginResponse> + Send>>> = Vec::new();
    let mut line_buf = Vec::with_capacity(4096);

    loop {
        if inflight.len() >= MAX_INFLIGHT_REQUESTS {
            let response = poll_next_ready(&mut inflight).await;
            write_response(&mut output, response).await?;
            continue;
        }

        tokio::select! {
            response = poll_next_ready(&mut inflight), if !inflight.is_empty() => {
                write_response(&mut output, response).await?;
            }
            read_result = read_bounded_line(&mut reader, &mut line_buf, MAX_REQUEST_LINE_BYTES) => {
                match read_result {
                    Ok(0) => {
                        while !inflight.is_empty() {
                            let response = poll_next_ready(&mut inflight).await;
                            write_response(&mut output, response).await?;
                        }
                        break;
                    }
                    Ok(_) => {
                        let line = match std::str::from_utf8(&line_buf) {
                            Ok(text) => text.trim_end_matches(['\r', '\n']),
                            Err(_) => {
                                let response = PluginResponse {
                                    id: String::new(),
                                    result: None,
                                    error: Some(PluginRpcError {
                                        code: "PLUGIN_INVALID_REQUEST".to_owned(),
                                        message: "request line is not valid UTF-8".to_owned(),
                                    }),
                                };
                                write_response(&mut output, response).await?;
                                continue;
                            }
                        };
                        let request: PluginRequest = match serde_json::from_str(line) {
                            Ok(request) => request,
                            Err(error) => {
                                let response = PluginResponse {
                                    id: String::new(),
                                    result: None,
                                    error: Some(PluginRpcError {
                                        code: "PLUGIN_INVALID_REQUEST".to_owned(),
                                        message: format!("invalid request: {error}"),
                                    }),
                                };
                                write_response(&mut output, response).await?;
                                continue;
                            }
                        };
                        if request.method == "plugin.shutdown" {
                            while !inflight.is_empty() {
                                let response = poll_next_ready(&mut inflight).await;
                                write_response(&mut output, response).await?;
                            }
                            let response = result(&request, json!({"accepted": true}));
                            write_response(&mut output, response).await?;
                            break;
                        }
                        if matches!(
                            request.method.as_str(),
                            DANMAKU_MATCH_METHOD | DANMAKU_SEARCH_METHOD | DANMAKU_FETCH_METHOD
                        ) {
                            let cache = Arc::clone(&cache);
                            inflight.push(Box::pin(async move {
                                handle_request(request, cache).await
                            }));
                        } else {
                            let response = handle_request(request, Arc::clone(&cache)).await;
                            write_response(&mut output, response).await?;
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                        let response = PluginResponse {
                            id: String::new(),
                            result: None,
                            error: Some(PluginRpcError {
                                code: "PLUGIN_INVALID_REQUEST".to_owned(),
                                message: "plugin request line exceeds maximum length".to_owned(),
                            }),
                        };
                        write_response(&mut output, response).await?;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }
    Ok(())
}

async fn poll_next_ready(
    inflight: &mut Vec<Pin<Box<dyn Future<Output = PluginResponse> + Send>>>,
) -> PluginResponse {
    std::future::poll_fn(|cx: &mut Context<'_>| {
        for index in 0..inflight.len() {
            if let Poll::Ready(response) = inflight[index].as_mut().poll(cx) {
                drop(inflight.swap_remove(index));
                return Poll::Ready(response);
            }
        }
        Poll::Pending
    })
    .await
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

async fn write_response(
    output: &mut BufWriter<tokio::io::Stdout>,
    response: PluginResponse,
) -> Result<(), std::io::Error> {
    let line = serde_json::to_vec(&response)
        .map_err(std::io::Error::other)
        .map(|mut bytes| {
            bytes.push(b'\n');
            bytes
        })?;
    output.write_all(&line).await?;
    output.flush().await
}

async fn handle_request(
    request: PluginRequest,
    cache: Arc<Mutex<ProviderCache>>,
) -> PluginResponse {
    match request.method.as_str() {
        "plugin.hello" => result(
            &request,
            json!({
                "id": PLUGIN_ID,
                "name": PLUGIN_NAME,
                "apiVersion": 1,
                "capabilities": ["danmaku.match", "danmaku.search", "danmaku.fetch"],
                "supportedItemTypes": ["Movie", "Episode"]
            }),
        ),
        "plugin.health" => {
            let configured = provider_url().await.is_some();
            result(
                &request,
                json!({
                    "status": if configured { "ok" } else { "degraded" },
                    "available": configured,
                    "configured": configured
                }),
            )
        }
        DANMAKU_MATCH_METHOD => {
            match serde_json::from_value::<DanmakuMatchRpcRequest>(request.params.clone()) {
                Ok(params) => match run_with_rpc_budget(match_danmaku(params, &cache)).await {
                    Ok(value) => result(&request, value),
                    Err(error) => error_response(
                        &request,
                        provider_error_code(&error),
                        &error_message(&error),
                    ),
                },
                Err(_) => error_response(
                    &request,
                    "PLUGIN_INVALID_REQUEST",
                    "danmaku match request is invalid",
                ),
            }
        }
        DANMAKU_SEARCH_METHOD => {
            match serde_json::from_value::<DanmakuSearchRpcRequest>(request.params.clone())
                .ok()
                .and_then(|params| params.validate().ok())
            {
                Some(params) => match run_with_rpc_budget(search_danmaku(params, &cache)).await {
                    Ok(value) => result(&request, value),
                    Err(error) => error_response(
                        &request,
                        provider_error_code(&error),
                        &error_message(&error),
                    ),
                },
                None => error_response(
                    &request,
                    "PLUGIN_INVALID_REQUEST",
                    "danmaku search request is invalid",
                ),
            }
        }
        DANMAKU_FETCH_METHOD => {
            match serde_json::from_value::<DanmakuFetchRpcRequest>(request.params.clone())
                .ok()
                .and_then(|params| params.validate().ok())
                .filter(|params| {
                    params
                        .provider
                        .as_deref()
                        .is_none_or(|provider| provider == PROVIDER_LABEL)
                }) {
                Some(params) => match run_with_rpc_budget(fetch_danmaku(params, &cache)).await {
                    Ok(value) => result(&request, value),
                    Err(error) => error_response(
                        &request,
                        provider_error_code(&error),
                        &error_message(&error),
                    ),
                },
                None => error_response(
                    &request,
                    "PLUGIN_INVALID_REQUEST",
                    "danmaku fetch request is invalid",
                ),
            }
        }
        "plugin.shutdown" => result(&request, json!({"accepted": true})),
        _ => error_response(
            &request,
            "PLUGIN_UNSUPPORTED_METHOD",
            "unsupported plugin method",
        ),
    }
}

async fn run_with_rpc_budget<F>(future: F) -> Result<Value, DanmakuProviderError>
where
    F: Future<Output = Result<Value, DanmakuProviderError>>,
{
    match timeout(MAX_RPC_BUDGET, future).await {
        Ok(result) => result,
        Err(_) => Err(DanmakuProviderError::Unavailable),
    }
}

async fn match_danmaku(
    request: DanmakuMatchRpcRequest,
    cache: &Arc<Mutex<ProviderCache>>,
) -> Result<Value, DanmakuProviderError> {
    let provider = ProviderCache::get_or_build(cache).await?;
    let mut candidate_file_names = Vec::with_capacity(1 + request.alternate_file_names.len());
    candidate_file_names.push(request.file_name);
    candidate_file_names.extend(request.alternate_file_names);

    let mut matched = None;
    for file_name in &candidate_file_names {
        match provider.match_filename_direct(file_name).await? {
            MatchAttempt::Matched(value) => {
                matched = Some(value);
                break;
            }
            MatchAttempt::NoMatch => {}
            MatchAttempt::EndpointUnsupported => break,
        }
    }
    if matched.is_none() {
        for file_name in &candidate_file_names {
            if let Some(value) = provider.fallback_match(file_name).await? {
                matched = Some(value);
                break;
            }
        }
    }

    let Some(matched) = matched else {
        let result = DanmakuMatchRpcResult {
            status: DanmakuMatchStatus::NoMatch,
            provider: None,
            anime_id: None,
            episode_id: None,
            xml_base64: None,
        };
        return serde_json::to_value(result).map_err(|_| DanmakuProviderError::InvalidResponse);
    };
    let xml = provider.fetch_episode_xml(&matched.episode_id).await?;
    let xml = enforce_rpc_xml_budget(xml, MAX_RPC_XML_BYTES)?;
    serde_json::to_value(DanmakuMatchRpcResult {
        status: DanmakuMatchStatus::Matched,
        provider: Some(PROVIDER_LABEL.to_owned()),
        anime_id: matched.anime_id,
        episode_id: Some(matched.episode_id),
        xml_base64: Some(BASE64.encode(xml)),
    })
    .map_err(|_| DanmakuProviderError::InvalidResponse)
}

async fn search_danmaku(
    request: DanmakuSearchRpcRequest,
    cache: &Arc<Mutex<ProviderCache>>,
) -> Result<Value, DanmakuProviderError> {
    let provider = ProviderCache::get_or_build(cache).await?;
    let result = provider
        .search_episodes(&request.query, request.limit as usize)
        .await?;
    serde_json::to_value(result).map_err(|_| DanmakuProviderError::InvalidResponse)
}

async fn fetch_danmaku(
    request: DanmakuFetchRpcRequest,
    cache: &Arc<Mutex<ProviderCache>>,
) -> Result<Value, DanmakuProviderError> {
    let provider = ProviderCache::get_or_build(cache).await?;
    let xml = provider.fetch_episode_xml(&request.episode_id).await?;
    let xml = enforce_rpc_xml_budget(xml, MAX_RPC_XML_BYTES)?;
    serde_json::to_value(DanmakuFetchResult {
        xml_base64: BASE64.encode(xml),
    })
    .map_err(|_| DanmakuProviderError::InvalidResponse)
}

async fn provider_url() -> Option<String> {
    let path = std::env::var_os("LUX_PLUGIN_CONFIG_PATH")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("LUX_CONFIG_DIR")
                .filter(|value| !value.is_empty())
                .map(|dir| {
                    PathBuf::from(dir)
                        .join("plugin-config")
                        .join(format!("{PLUGIN_ID}.json"))
                })
        })?;
    let contents = tokio::fs::read_to_string(path).await.ok()?;
    let value: Value = serde_json::from_str(&contents).ok()?;
    value
        .get("providerBaseUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn result(request: &PluginRequest, value: Value) -> PluginResponse {
    PluginResponse {
        id: request.id.clone(),
        result: Some(value),
        error: None,
    }
}

fn error_response(request: &PluginRequest, code: &str, message: &str) -> PluginResponse {
    PluginResponse {
        id: request.id.clone(),
        result: None,
        error: Some(PluginRpcError {
            code: code.to_owned(),
            message: message.to_owned(),
        }),
    }
}

fn provider_error_code(error: &DanmakuProviderError) -> &'static str {
    match error {
        DanmakuProviderError::InvalidProviderUrl => "INVALID_PROVIDER_URL",
        DanmakuProviderError::InvalidProxy => "INVALID_PROXY",
        DanmakuProviderError::InvalidRequest => "INVALID_REQUEST",
        DanmakuProviderError::Client => "CLIENT_UNAVAILABLE",
        DanmakuProviderError::Unavailable => "PROVIDER_UNAVAILABLE",
        DanmakuProviderError::Unsupported => "PROVIDER_UNSUPPORTED",
        DanmakuProviderError::HttpStatus(_) => "PROVIDER_HTTP_ERROR",
        DanmakuProviderError::ResponseTooLarge => "PROVIDER_RESPONSE_TOO_LARGE",
        DanmakuProviderError::InvalidResponse => "PROVIDER_INVALID_RESPONSE",
        DanmakuProviderError::InvalidXml => "PROVIDER_INVALID_XML",
    }
}

fn error_message(error: &DanmakuProviderError) -> String {
    match error {
        DanmakuProviderError::InvalidProviderUrl => "danmaku provider URL is invalid".to_owned(),
        DanmakuProviderError::InvalidProxy => "danmaku provider proxy is invalid".to_owned(),
        DanmakuProviderError::InvalidRequest => "danmaku provider request is invalid".to_owned(),
        DanmakuProviderError::Client => "danmaku provider client is unavailable".to_owned(),
        DanmakuProviderError::Unavailable => "danmaku provider is unavailable".to_owned(),
        DanmakuProviderError::Unsupported => "danmaku provider endpoint is unsupported".to_owned(),
        DanmakuProviderError::HttpStatus(status) => {
            format!("danmaku provider returned HTTP {status}")
        }
        DanmakuProviderError::ResponseTooLarge => {
            "danmaku provider response is too large".to_owned()
        }
        DanmakuProviderError::InvalidResponse => "danmaku provider response is invalid".to_owned(),
        DanmakuProviderError::InvalidXml => "danmaku provider XML is invalid".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn find_episode_match_rejects_mismatched_anime_titles_and_prefers_exact() {
        let payload = json!({
            "animes": [
                {
                    "animeId": 1,
                    "animeTitle": "Unrelated Show",
                    "episodes": [{"episodeId": 100, "episodeNumber": 3, "episodeTitle": "第3话"}]
                },
                {
                    "animeId": 2,
                    "animeTitle": "Demo Special Edition",
                    "episodes": [{"episodeId": 200, "episodeNumber": 3, "episodeTitle": "第3话"}]
                },
                {
                    "animeId": 3,
                    "animeTitle": "Demo",
                    "episodes": [{"episodeId": 300, "episodeNumber": 3, "episodeTitle": "第3话"}]
                }
            ]
        });
        assert_eq!(
            find_episode_match(&payload, 3, &normalize_title("Demo"), None),
            Some(("300".to_owned(), Some("3".to_owned())))
        );
        assert_eq!(
            find_episode_match(&payload, 3, &normalize_title("NonExistent"), None),
            None
        );
    }

    #[test]
    fn parse_episode_number_handles_season_and_year_prefixes() {
        assert_eq!(parse_episode_number("S02E03"), Some(3));
        assert_eq!(parse_episode_number("2024 特别篇 第3话"), Some(3));
        assert_eq!(parse_episode_number("第12集 完结"), Some(12));
        let obj = json!({"episodeNumber": "05", "episodeTitle": "2024"})
            .as_object()
            .cloned()
            .unwrap();
        assert_eq!(object_episode_number(&obj), Some(5));
    }

    #[test]
    fn find_movie_match_only_accepts_single_episode_entries() {
        let payload = json!({
            "animes": [
                {
                    "animeId": 10,
                    "animeTitle": "Your Name",
                    "episodes": [
                        {"episodeId": 101, "episodeTitle": "E1"},
                        {"episodeId": 102, "episodeTitle": "E2"}
                    ]
                },
                {
                    "animeId": 11,
                    "animeTitle": "Your Name",
                    "episodes": [
                        {"episodeId": 201, "episodeTitle": "Movie"}
                    ]
                }
            ]
        });
        assert_eq!(
            find_movie_match(&payload, &normalize_title("Your Name")),
            Some(("201".to_owned(), Some("11".to_owned())))
        );
    }

    #[test]
    fn converts_dandanplay_json_comments_to_valid_bilibili_xml() {
        let json_body = serde_json::to_vec(&json!({
            "count": 2,
            "comments": [
                {"p": "12.5,1,16777215,1001", "m": "hello <world> & friends"},
                {"p": "20.0,5,16711680,1002", "m": "ok\u{0007}"}
            ]
        }))
        .unwrap();
        let xml = normalize_danmaku_payload(json_body).expect("json comments should convert");
        let text = String::from_utf8(xml).unwrap();
        assert!(text.contains(r#"p="12.5,1,25,16777215,0,0,1001,0""#));
        assert!(text.contains("hello &lt;world&gt; &amp; friends"));
        assert!(text.contains(">ok<"));
    }

    #[test]
    fn enforces_2_5_mib_rpc_xml_budget_with_safe_comment_trimming() {
        let mut big = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><i>");
        let comment = "<d p=\"1,1,25,16777215,0,0,0,0\">hello danmaku comment</d>";
        while big.len() <= MAX_RPC_XML_BYTES + 10_000 {
            big.push_str(comment);
        }
        big.push_str("</i>");
        let trimmed = enforce_rpc_xml_budget(big.into_bytes(), MAX_RPC_XML_BYTES)
            .expect("oversized multi-comment XML should trim cleanly");
        assert!(trimmed.len() <= MAX_RPC_XML_BYTES);
        assert!(validate_danmaku_xml(&trimmed).is_ok());
        // Base64 + JSON envelope stays strictly below the host's 4 MiB line cap.
        let encoded_len = BASE64.encode(&trimmed).len();
        assert!(encoded_len + 1024 < 4 * 1024 * 1024);

        let single_giant = format!(
            "<i><d p=\"1,1,25,16777215,0,0,0,0\">{}</d></i>",
            "x".repeat(MAX_RPC_XML_BYTES + 1024)
        );
        assert_eq!(
            enforce_rpc_xml_budget(single_giant.into_bytes(), MAX_RPC_XML_BYTES),
            Err(DanmakuProviderError::ResponseTooLarge)
        );
    }
}
