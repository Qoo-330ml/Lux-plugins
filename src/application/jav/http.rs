use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use reqwest::{
    Client, Proxy, StatusCode,
    header::{ACCEPT, ACCEPT_LANGUAGE, COOKIE, HeaderMap, HeaderValue, REFERER, USER_AGENT},
};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::application::jav::{config::PluginConfig, model::SourceId};

const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const MAX_TEXT_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const MAX_IMAGE_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const ANTIBOT_COOLDOWN_SECS: u64 = 180;

#[derive(Debug, Error)]
pub enum FetchError {
    #[error("not found on source {0:?}")]
    NotFound(SourceId),
    #[error("source {source_id:?} blocked by anti-bot/rate-limit (cooldown {retry_after_secs}s)")]
    AntiBotBlocked {
        source_id: SourceId,
        retry_after_secs: u64,
    },
    #[error("source {source_id:?} is in cooldown for {remaining_secs}s")]
    Cooldown {
        source_id: SourceId,
        remaining_secs: u64,
    },
    #[error("HTTP {status} from source {source_id:?}")]
    HttpStatus { source_id: SourceId, status: u16 },
    #[error("response body exceeded limit on source {0:?}")]
    ResponseTooLarge(SourceId),
    #[error("request failed on source {source_id:?}: {reason}")]
    Transport { source_id: SourceId, reason: String },
    #[error("invalid response format on source {source_id:?}: {reason}")]
    InvalidFormat { source_id: SourceId, reason: String },
}

#[derive(Default)]
struct SourceGuardState {
    last_request: HashMap<SourceId, Instant>,
    cooldown_until: HashMap<SourceId, Instant>,
}

#[derive(Clone)]
pub struct HttpClient {
    client: Client,
    min_interval: Duration,
    guard: Arc<Mutex<SourceGuardState>>,
}

impl HttpClient {
    pub fn from_config(config: &PluginConfig) -> Result<Self, String> {
        let mut builder = Client::builder()
            .timeout(Duration::from_secs(config.request_timeout_sec))
            .connect_timeout(Duration::from_secs(config.request_timeout_sec.min(10)))
            .redirect(reqwest::redirect::Policy::limited(5))
            .cookie_store(true)
            .user_agent(DEFAULT_USER_AGENT);

        if let Some(proxy_url) = config.proxy_url.as_deref() {
            let proxy = Proxy::all(proxy_url)
                .map_err(|_| "invalid proxyUrl configuration (credentials redacted)".to_owned())?;
            builder = builder.proxy(proxy);
        }

        let client = builder
            .build()
            .map_err(|_| "failed to construct HTTP client".to_owned())?;

        Ok(Self {
            client,
            min_interval: Duration::from_millis(config.min_request_interval_ms),
            guard: Arc::new(Mutex::new(SourceGuardState::default())),
        })
    }

    pub async fn get_text(
        &self,
        source: SourceId,
        url: &str,
        cookie: Option<&str>,
        referer: Option<&str>,
        extra_headers: &[(&str, &str)],
    ) -> Result<String, FetchError> {
        let mut last_err = None;
        for attempt in 0..2 {
            self.acquire_slot(source).await?;
            let headers = build_headers(cookie, referer, extra_headers);
            match self.client.get(url).headers(headers).send().await {
                Ok(resp) => return self.read_checked_text(source, resp).await,
                Err(err) => {
                    let retryable = attempt == 0 && (err.is_connect() || err.is_timeout());
                    let fetch_err = FetchError::Transport {
                        source_id: source,
                        reason: redact_reqwest_error(&err),
                    };
                    if retryable {
                        last_err = Some(fetch_err);
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        continue;
                    }
                    return Err(fetch_err);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| FetchError::Transport {
            source_id: source,
            reason: "connection failed".to_owned(),
        }))
    }

    pub async fn post_form_text(
        &self,
        source: SourceId,
        url: &str,
        form: &[(&str, &str)],
        cookie: Option<&str>,
        referer: Option<&str>,
    ) -> Result<String, FetchError> {
        self.acquire_slot(source).await?;
        let headers = build_headers(cookie, referer, &[]);
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .form(form)
            .send()
            .await
            .map_err(|err| FetchError::Transport {
                source_id: source,
                reason: redact_reqwest_error(&err),
            })?;
        self.read_checked_text(source, resp).await
    }

    pub async fn post_json_text(
        &self,
        source: SourceId,
        url: &str,
        body: &serde_json::Value,
        extra_headers: &[(&str, &str)],
    ) -> Result<String, FetchError> {
        self.acquire_slot(source).await?;
        let headers = build_headers(None, None, extra_headers);
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .json(body)
            .send()
            .await
            .map_err(|err| FetchError::Transport {
                source_id: source,
                reason: redact_reqwest_error(&err),
            })?;
        self.read_checked_text(source, resp).await
    }

    /// Downloads raw image bytes (used exclusively for Amazon JP perceptual hash verification).
    pub async fn get_image_bytes(&self, url: &str) -> Result<Vec<u8>, String> {
        let resp = self
            .client
            .get(url)
            .header(ACCEPT, "image/avif,image/webp,image/apng,image/*,*/*;q=0.8")
            .send()
            .await
            .map_err(|err| redact_reqwest_error(&err))?;
        if !resp.status().is_success() {
            return Err(format!("HTTP {}", resp.status().as_u16()));
        }
        if let Some(len) = resp.content_length()
            && len > MAX_IMAGE_RESPONSE_BYTES as u64
        {
            return Err("image exceeds 8 MiB limit".to_owned());
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|err| redact_reqwest_error(&err))?;
        if bytes.len() > MAX_IMAGE_RESPONSE_BYTES {
            return Err("image exceeds 8 MiB limit".to_owned());
        }
        Ok(bytes.to_vec())
    }

    /// Downloads a small public JSON/text resource (e.g. Gfriends index, Amazon JP search).
    pub async fn get_aux_text(&self, url: &str, accept_lang: &str) -> Result<String, String> {
        let resp = self
            .client
            .get(url)
            .header(ACCEPT_LANGUAGE, accept_lang)
            .header(
                ACCEPT,
                "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
            )
            .send()
            .await
            .map_err(|err| redact_reqwest_error(&err))?;
        let status = resp.status();
        let headers = resp.headers().clone();
        if let Some(len) = resp.content_length()
            && len > MAX_TEXT_RESPONSE_BYTES as u64
        {
            return Err("response exceeds 4 MiB limit".to_owned());
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|err| redact_reqwest_error(&err))?;
        if bytes.len() > MAX_TEXT_RESPONSE_BYTES {
            return Err("response exceeds 4 MiB limit".to_owned());
        }
        let text = String::from_utf8_lossy(&bytes).into_owned();
        if detect_antibot_block(status, &headers, &text).is_some() {
            return Err("blocked by anti-bot challenge".to_owned());
        }
        if !status.is_success() {
            return Err(format!("HTTP {}", status.as_u16()));
        }
        Ok(text)
    }

    async fn acquire_slot(&self, source: SourceId) -> Result<(), FetchError> {
        let sleep_dur = {
            let mut state = self.guard.lock().await;
            let now = Instant::now();
            if let Some(until) = state.cooldown_until.get(&source).copied() {
                if now < until {
                    return Err(FetchError::Cooldown {
                        source_id: source,
                        remaining_secs: until.saturating_duration_since(now).as_secs().max(1),
                    });
                }
                state.cooldown_until.remove(&source);
            }
            let wait = state
                .last_request
                .get(&source)
                .map(|last| {
                    self.min_interval
                        .saturating_sub(now.saturating_duration_since(*last))
                })
                .unwrap_or(Duration::ZERO);
            state.last_request.insert(source, now + wait);
            wait
        };
        if !sleep_dur.is_zero() {
            tokio::time::sleep(sleep_dur).await;
        }
        Ok(())
    }

    async fn record_cooldown(&self, source: SourceId, secs: u64) {
        let mut state = self.guard.lock().await;
        state
            .cooldown_until
            .insert(source, Instant::now() + Duration::from_secs(secs.max(10)));
    }

    async fn read_checked_text(
        &self,
        source: SourceId,
        resp: reqwest::Response,
    ) -> Result<String, FetchError> {
        let status = resp.status();
        let headers = resp.headers().clone();
        if status == StatusCode::NOT_FOUND {
            return Err(FetchError::NotFound(source));
        }
        if let Some(len) = resp.content_length()
            && len > MAX_TEXT_RESPONSE_BYTES as u64
        {
            return Err(FetchError::ResponseTooLarge(source));
        }
        let bytes = resp.bytes().await.map_err(|err| FetchError::Transport {
            source_id: source,
            reason: redact_reqwest_error(&err),
        })?;
        if bytes.len() > MAX_TEXT_RESPONSE_BYTES {
            return Err(FetchError::ResponseTooLarge(source));
        }
        let text = String::from_utf8_lossy(&bytes).into_owned();
        if let Some(retry_after) = detect_antibot_block(status, &headers, &text) {
            self.record_cooldown(source, retry_after).await;
            return Err(FetchError::AntiBotBlocked {
                source_id: source,
                retry_after_secs: retry_after,
            });
        }
        if !status.is_success() {
            return Err(FetchError::HttpStatus {
                source_id: source,
                status: status.as_u16(),
            });
        }
        Ok(text)
    }
}

/// Detects Cloudflare Turnstile / 5s challenge / CAPTCHA / 429 rate-limit blocks so the
/// plugin immediately degrades to the next source without attempting any bypass.
pub fn detect_antibot_block(status: StatusCode, headers: &HeaderMap, body: &str) -> Option<u64> {
    let retry_after = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|s| s.clamp(10, 600))
        .unwrap_or(ANTIBOT_COOLDOWN_SECS);

    if status == StatusCode::TOO_MANY_REQUESTS {
        return Some(retry_after);
    }
    if headers
        .get("cf-mitigated")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("challenge"))
    {
        return Some(retry_after);
    }

    let head = &body[..body.len().min(8192)];
    let lower = head.to_ascii_lowercase();
    let has_challenge_marker = lower.contains("challenges.cloudflare.com")
        || lower.contains("cf-turnstile")
        || lower.contains("just a moment...")
        || lower.contains("attention required! | cloudflare")
        || lower.contains("checking your browser before accessing")
        || lower.contains("g-recaptcha")
        || lower.contains("hcaptcha")
        || lower.contains("verify you are human")
        || lower.contains("captcha-delivery")
        || lower.contains("errors/validatecaptcha");

    if has_challenge_marker
        || matches!(
            status,
            StatusCode::FORBIDDEN | StatusCode::SERVICE_UNAVAILABLE
        ) && (lower.contains("cloudflare")
            || lower.contains("captcha")
            || lower.contains("ddos-guard"))
    {
        return Some(retry_after);
    }
    None
}

fn build_headers(cookie: Option<&str>, referer: Option<&str>, extra: &[(&str, &str)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        ACCEPT,
        HeaderValue::from_static(
            "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
        ),
    );
    headers.insert(
        ACCEPT_LANGUAGE,
        HeaderValue::from_static("ja,zh-CN;q=0.9,en-US;q=0.8,en;q=0.7"),
    );
    headers.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_USER_AGENT));
    if let Some(cookie) = cookie.map(str::trim).filter(|c| !c.is_empty())
        && let Ok(val) = HeaderValue::from_str(cookie)
    {
        headers.insert(COOKIE, val);
    }
    if let Some(referer) = referer.map(str::trim).filter(|r| !r.is_empty())
        && let Ok(val) = HeaderValue::from_str(referer)
    {
        headers.insert(REFERER, val);
    }
    for (k, v) in extra {
        if let (Ok(name), Ok(val)) = (
            reqwest::header::HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            headers.insert(name, val);
        }
    }
    headers
}

fn redact_reqwest_error(err: &reqwest::Error) -> String {
    let kind = if err.is_timeout() {
        "request timed out"
    } else if err.is_connect() {
        "connection failed"
    } else if err.is_redirect() {
        "redirect limit exceeded"
    } else if err.is_decode() {
        "response decode error"
    } else {
        "upstream transport error"
    };
    let mut cur: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(err);
    let mut detail = None;
    while let Some(src) = cur {
        let msg = src.to_string();
        if !msg.contains("http://") && !msg.contains("https://") && !msg.contains('@') {
            detail = Some(msg);
        }
        cur = src.source();
    }
    match detail {
        Some(d) if !d.is_empty() => format!("{kind} ({d})"),
        _ => kind.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_cloudflare_and_captcha_blocks() {
        let mut headers = HeaderMap::new();
        headers.insert("cf-mitigated", HeaderValue::from_static("challenge"));
        assert!(detect_antibot_block(StatusCode::FORBIDDEN, &headers, "").is_some());

        let empty = HeaderMap::new();
        let cf_html = "<html><title>Just a moment...</title><script src=\"https://challenges.cloudflare.com/turnstile/v0/api.js\"></script></html>";
        assert!(detect_antibot_block(StatusCode::FORBIDDEN, &empty, cf_html).is_some());

        let amazon_captcha = "<html><form action=\"/errors/validateCaptcha\"></form></html>";
        assert!(detect_antibot_block(StatusCode::OK, &empty, amazon_captcha).is_some());

        let normal_html = "<html><title>SSIS-001 Sample</title><body>OK</body></html>";
        assert!(detect_antibot_block(StatusCode::OK, &empty, normal_html).is_none());
    }
}
