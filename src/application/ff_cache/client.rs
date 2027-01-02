//! HTTP client for MediaTidy `ff-cache-v2`, `v1`, and self-hosted Bearer FF cache servers.

use std::{fmt, net::IpAddr, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STD};
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use rand_core::{OsRng, RngCore};
use reqwest::{
    Client, StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, USER_AGENT},
    redirect::Policy,
};
use serde_json::{Value, json};
use sha2::Sha256;

use crate::{
    application::{
        plugin_protocol::MediaProbeRpcResult, remote_url_policy::is_private_or_reserved,
    },
    network::client_builder_from_env,
};

use super::{
    MEDIA_PROBE_CACHE_MISS_ERROR_CODE, cbor,
    crypto_v2::{open_v2_response_envelope, parse_key_32, seal_v2_envelope, sign_v2_request},
    normalizer::normalize_cache_payload,
};

const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FfCacheProtocol {
    V2,
    V1,
    HttpBearer,
}

impl FfCacheProtocol {
    pub fn parse(raw: Option<&str>) -> Result<Self, ProbeClientError> {
        match raw.unwrap_or("v2").trim().to_ascii_lowercase().as_str() {
            "" | "v2" => Ok(Self::V2),
            "v1" => Ok(Self::V1),
            "http_bearer" => Ok(Self::HttpBearer),
            _ => Err(ProbeClientError::new(
                "CONFIG_INVALID",
                "unsupported FF cache protocol (expected v2, v1, or http_bearer)",
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub struct FfCacheConfig {
    pub endpoint: String,
    pub protocol: FfCacheProtocol,
    pub server_public_key: String,
    pub shared_secret: String,
    pub client_id: String,
    pub key_id: String,
    pub hkdf_salt: String,
    pub hkdf_info: String,
    pub service_type: String,
    pub query_path: String,
    pub license_description: String,
    pub allow_private_network: bool,
    pub timeout_seconds: u64,
}

impl FfCacheConfig {
    pub fn from_json(value: &Value) -> Result<Self, ProbeClientError> {
        let obj = value.as_object().ok_or_else(|| {
            ProbeClientError::new("CONFIG_INVALID", "plugin config is not an object")
        })?;
        let str_field = |key: &str| -> String {
            obj.get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_owned()
        };
        let protocol = FfCacheProtocol::parse(obj.get("protocol").and_then(Value::as_str))?;
        let timeout_seconds = obj
            .get("timeoutSeconds")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_i64().and_then(|n| u64::try_from(n).ok()))
            })
            .unwrap_or(15)
            .clamp(2, 120);
        let allow_private_network = obj
            .get("allowPrivateNetwork")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let config = Self {
            endpoint: str_field("endpoint"),
            protocol,
            server_public_key: str_field("serverPublicKey"),
            shared_secret: str_field("sharedSecret"),
            client_id: str_field("clientId"),
            key_id: str_field("keyId"),
            hkdf_salt: str_field("hkdfSalt"),
            hkdf_info: str_field("hkdfInfo"),
            service_type: str_field("serviceType"),
            query_path: str_field("queryPath"),
            license_description: str_field("licenseDescription"),
            allow_private_network,
            timeout_seconds,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ProbeClientError> {
        validate_endpoint_url(&self.endpoint, self.allow_private_network)?;
        match self.protocol {
            FfCacheProtocol::V2 => {
                if self.server_public_key.is_empty() {
                    return Err(ProbeClientError::new(
                        "CONFIG_INVALID",
                        "protocol=v2 requires serverPublicKey (32-byte hex or base64)",
                    ));
                }
                parse_key_32(&self.server_public_key).map_err(|_| {
                    ProbeClientError::new(
                        "CONFIG_INVALID",
                        "serverPublicKey must decode to 32 bytes (hex or base64)",
                    )
                })?;
            }
            FfCacheProtocol::V1 | FfCacheProtocol::HttpBearer => {
                if self.shared_secret.is_empty() {
                    return Err(ProbeClientError::new(
                        "CONFIG_INVALID",
                        "protocol requires sharedSecret",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProbeClientError {
    pub code: String,
    pub message: String,
}

impl ProbeClientError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for ProbeClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ProbeClientError {}

pub fn normalize_sha1(raw: Option<&str>) -> Option<String> {
    let cleaned = raw?.trim();
    if cleaned.len() == 40 && cleaned.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Some(cleaned.to_ascii_lowercase())
    } else {
        None
    }
}

pub fn extract_sha1_from_params(params: &Value) -> Option<String> {
    for key in ["sha1", "contentSha1", "content_sha1"] {
        if let Some(found) = normalize_sha1(params.get(key).and_then(Value::as_str)) {
            return Some(found);
        }
    }
    let url_str = params.get("url").and_then(Value::as_str)?;
    let parsed = Url::parse(url_str).ok()?;
    for (key, value) in parsed.query_pairs() {
        if matches!(key.as_ref(), "sha1" | "content_sha1" | "contentSha1")
            && let Some(found) = normalize_sha1(Some(value.as_ref()))
        {
            return Some(found);
        }
    }
    None
}

fn validate_endpoint_url(raw: &str, allow_private_network: bool) -> Result<Url, ProbeClientError> {
    let cleaned = raw.trim().trim_end_matches('/');
    if cleaned.is_empty() || cleaned.len() > 2048 || cleaned.chars().any(char::is_control) {
        return Err(ProbeClientError::new(
            "CONFIG_INVALID",
            "endpoint is missing or malformed",
        ));
    }
    let parsed = Url::parse(cleaned).map_err(|_| {
        ProbeClientError::new("CONFIG_INVALID", "endpoint must be a valid http(s) URL")
    })?;
    if !matches!(parsed.scheme(), "http" | "https")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ProbeClientError::new(
            "CONFIG_INVALID",
            "endpoint must be an http(s) URL without embedded credentials or fragment",
        ));
    }
    let host_raw = parsed
        .host_str()
        .ok_or_else(|| ProbeClientError::new("CONFIG_INVALID", "endpoint missing host"))?;
    let host = host_raw
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(host_raw);
    let trimmed = host.trim_end_matches('.');
    if !allow_private_network
        && (trimmed.eq_ignore_ascii_case("localhost")
            || trimmed.ends_with(".localhost")
            || trimmed.eq_ignore_ascii_case("metadata.google.internal")
            || trimmed.ends_with(".metadata.google.internal")
            || host.parse::<IpAddr>().is_ok_and(is_private_or_reserved))
    {
        return Err(ProbeClientError::new(
            "CONFIG_INVALID",
            "private or loopback endpoint requires allowPrivateNetwork=true",
        ));
    }
    Ok(parsed)
}

fn safe_http_error(status: StatusCode, detail: Option<&str>) -> ProbeClientError {
    let suffix = detail
        .filter(|value| !value.is_empty())
        .map(|value| format!(": {value}"))
        .unwrap_or_default();
    match status.as_u16() {
        401 => ProbeClientError::new(
            "MEDIA_PROBE_HTTP_401",
            format!("FF cache server returned HTTP 401{suffix}"),
        ),
        403 => ProbeClientError::new(
            "MEDIA_PROBE_HTTP_403",
            format!("FF cache server returned HTTP 403{suffix}"),
        ),
        404 => ProbeClientError::new(
            MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
            format!("FF cache entry not found (HTTP 404){suffix}"),
        ),
        429 => ProbeClientError::new(
            "MEDIA_PROBE_HTTP_429",
            format!("FF cache server rate limited (HTTP 429){suffix}"),
        ),
        500..=599 => ProbeClientError::new(
            "MEDIA_PROBE_HTTP_5XX",
            format!("FF cache server error (HTTP {}){suffix}", status.as_u16()),
        ),
        code => ProbeClientError::new(
            "MEDIA_PROBE_NETWORK_ERROR",
            format!("FF cache server returned HTTP {code}{suffix}"),
        ),
    }
}

fn check_miss_or_auth_error(value: &Value) -> Result<(), ProbeClientError> {
    let Some(obj) = value.as_object() else {
        return Ok(());
    };
    if obj.get("found").and_then(Value::as_bool) == Some(false)
        || obj.get("hit").and_then(Value::as_bool) == Some(false)
    {
        return Err(ProbeClientError::new(
            MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
            "FF cache miss",
        ));
    }
    let err_msg = obj
        .get("error")
        .or_else(|| obj.get("message"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if [
        "authorization not found",
        "authorization expired",
        "missing license description",
        "unauthorized",
    ]
    .iter()
    .any(|needle| err_msg.contains(needle))
    {
        return Err(ProbeClientError::new(
            "MEDIA_PROBE_HTTP_403",
            "FF cache authorization rejected by server",
        ));
    }
    if err_msg.contains("not found") || err_msg.contains("cache miss") {
        return Err(ProbeClientError::new(
            MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
            "FF cache miss",
        ));
    }
    let non_ok_code = obj
        .get("code")
        .and_then(Value::as_i64)
        .is_some_and(|code| code != 0 && code != 200);
    if non_ok_code
        && obj.get("data").is_none_or(Value::is_null)
        && !obj.contains_key("streams")
        && !obj.contains_key("MediaStreams")
    {
        return Err(ProbeClientError::new(
            MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
            "FF cache server returned empty data",
        ));
    }
    Ok(())
}

fn header_value(raw: &str) -> Result<HeaderValue, ProbeClientError> {
    HeaderValue::from_str(raw)
        .map_err(|_| ProbeClientError::new("CONFIG_INVALID", "invalid HTTP header value"))
}

pub struct FfCacheClient {
    config: FfCacheConfig,
    http: Client,
}

impl FfCacheClient {
    pub fn new(config: FfCacheConfig) -> Result<Self, ProbeClientError> {
        config.validate()?;
        let builder = client_builder_from_env()
            .map_err(|_| ProbeClientError::new("CONFIG_INVALID", "invalid proxy configuration"))?;
        let http = builder
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(Duration::from_secs(config.timeout_seconds))
            .redirect(Policy::none())
            .build()
            .map_err(|_| {
                ProbeClientError::new("MEDIA_PROBE_NETWORK_ERROR", "failed to build HTTP client")
            })?;
        Ok(Self { config, http })
    }

    pub async fn query_by_sha1(
        &self,
        sha1: &str,
        file_size: Option<i64>,
    ) -> Result<MediaProbeRpcResult, ProbeClientError> {
        let Some(norm_sha1) = normalize_sha1(Some(sha1)) else {
            return Err(ProbeClientError::new(
                MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
                "valid 40-char SHA1 is required for FF cache lookup",
            ));
        };
        let endpoint = self.config.endpoint.trim().trim_end_matches('/');
        let service_type = if self.config.service_type.is_empty() {
            "organize_ff"
        } else {
            self.config.service_type.as_str()
        };

        let raw_obj = match self.config.protocol {
            FfCacheProtocol::V2 => {
                self.query_v2(endpoint, &norm_sha1, service_type, file_size)
                    .await?
            }
            FfCacheProtocol::V1 => {
                self.query_v1(endpoint, &norm_sha1, service_type, file_size)
                    .await?
            }
            FfCacheProtocol::HttpBearer => {
                self.query_http_bearer(endpoint, &norm_sha1, service_type, file_size)
                    .await?
            }
        };

        check_miss_or_auth_error(&raw_obj)?;
        normalize_cache_payload(&raw_obj).map_err(|err| {
            ProbeClientError::new(
                "MEDIA_PROBE_INVALID_MEDIA",
                format!("failed to normalize FF cache payload: {err}"),
            )
        })
    }

    async fn read_bounded_body(
        &self,
        mut response: reqwest::Response,
    ) -> Result<(StatusCode, String, Vec<u8>), ProbeClientError> {
        let status = response.status();
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|err| {
            if err.is_timeout() {
                ProbeClientError::new("MEDIA_PROBE_TIMEOUT", "FF cache response timed out")
            } else {
                ProbeClientError::new(
                    "MEDIA_PROBE_NETWORK_ERROR",
                    "failed reading FF cache response",
                )
            }
        })? {
            if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(ProbeClientError::new(
                    "MEDIA_PROBE_INVALID_MEDIA",
                    "FF cache response exceeded size limit",
                ));
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, content_type, body))
    }

    async fn query_v2(
        &self,
        endpoint: &str,
        sha1: &str,
        service_type: &str,
        file_size: Option<i64>,
    ) -> Result<Value, ProbeClientError> {
        let server_pub = parse_key_32(&self.config.server_public_key)
            .map_err(|_| ProbeClientError::new("CONFIG_INVALID", "invalid serverPublicKey"))?;
        let path = normalize_path(&self.config.query_path, "/api/v2/exchange");
        let client_id = if self.config.client_id.is_empty() {
            "mediatidy-default"
        } else {
            self.config.client_id.as_str()
        };
        let key_id = if self.config.key_id.is_empty() {
            "ffv2-current"
        } else {
            self.config.key_id.as_str()
        };
        let salt = if self.config.hkdf_salt.is_empty() {
            "ff-cache-v2".to_owned()
        } else {
            self.config.hkdf_salt.clone()
        };
        let info = if self.config.hkdf_info.is_empty() {
            format!("ff-cache-v2\n{key_id}\ndirectional-keys")
        } else {
            self.config.hkdf_info.clone()
        };

        let mut inner = json!({
            "action": "query",
            "service": service_type,
            "sha1": sha1,
        });
        if let Some(obj) = inner.as_object_mut() {
            if let Some(size) = file_size.filter(|&v| v > 0) {
                obj.insert("size".to_owned(), Value::from(size));
            }
            if !self.config.license_description.is_empty() {
                obj.insert(
                    "licenseDescription".to_owned(),
                    Value::String(self.config.license_description.clone()),
                );
            }
        }
        let plaintext = serde_json::to_vec(&inner).map_err(|_| {
            ProbeClientError::new("MEDIA_PROBE_INVALID_MEDIA", "failed to encode v2 request")
        })?;
        let (cbor_body, keys, _) = seal_v2_envelope(
            &plaintext,
            &server_pub,
            key_id,
            salt.as_bytes(),
            info.as_bytes(),
            true,
            &[],
            None,
            None,
        )
        .map_err(|_| {
            ProbeClientError::new("CONFIG_INVALID", "failed to seal ff-cache-v2 envelope")
        })?;

        let timestamp = Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true);
        let mut nonce_bytes = [0u8; 16];
        OsRng.fill_bytes(&mut nonce_bytes);
        let nonce_hex = hex::encode(nonce_bytes);
        let signature = sign_v2_request(
            &keys.sig_key,
            "POST",
            &path,
            &timestamp,
            &nonce_hex,
            &cbor_body,
            client_id,
            key_id,
        )
        .map_err(|_| {
            ProbeClientError::new("CONFIG_INVALID", "failed to sign ff-cache-v2 request")
        })?;

        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, header_value("MediaTidy/ff-cache-v2")?);
        headers.insert(CONTENT_TYPE, header_value("application/cbor")?);
        headers.insert(ACCEPT, header_value("application/cbor, application/json")?);
        headers.insert(
            HeaderName::from_static("x-mt-client-id"),
            header_value(client_id)?,
        );
        headers.insert(
            HeaderName::from_static("x-mt-key-id"),
            header_value(key_id)?,
        );
        headers.insert(
            HeaderName::from_static("x-mt-nonce"),
            header_value(&nonce_hex)?,
        );
        headers.insert(
            HeaderName::from_static("x-mt-protocol"),
            header_value("ff-cache-v2")?,
        );
        headers.insert(
            HeaderName::from_static("x-mt-signature-v2"),
            header_value(&signature)?,
        );
        headers.insert(
            HeaderName::from_static("x-mt-timestamp"),
            header_value(&timestamp)?,
        );

        let response = self
            .http
            .post(format!("{endpoint}{path}"))
            .headers(headers)
            .body(cbor_body)
            .send()
            .await
            .map_err(map_reqwest_error)?;
        let (status, content_type, raw) = self.read_bounded_body(response).await?;

        if status == StatusCode::UNAUTHORIZED {
            return Err(safe_http_error(
                status,
                Some("invalid encrypted exchange or signature"),
            ));
        }
        if matches!(
            status,
            StatusCode::FORBIDDEN | StatusCode::NOT_FOUND | StatusCode::TOO_MANY_REQUESTS
        ) || status.is_server_error()
        {
            return Err(safe_http_error(status, None));
        }

        let is_cbor = content_type.contains("application/cbor")
            || raw.first().is_some_and(|byte| (byte >> 5) == 5);
        let decrypted = if is_cbor {
            match open_v2_response_envelope(&raw, &keys, &[]) {
                Ok(plain) => plain,
                Err(_) if status == StatusCode::BAD_REQUEST => {
                    return Err(ProbeClientError::new(
                        "MEDIA_PROBE_HTTP_403",
                        "FF cache v2 request rejected (HTTP 400)",
                    ));
                }
                Err(_) => {
                    return Err(ProbeClientError::new(
                        "MEDIA_PROBE_INVALID_MEDIA",
                        "failed to decrypt ff-cache-v2 response",
                    ));
                }
            }
        } else {
            raw
        };

        if decrypted.is_empty() {
            if status == StatusCode::BAD_REQUEST {
                return Err(ProbeClientError::new(
                    "MEDIA_PROBE_HTTP_403",
                    "FF cache v2 authorization rejected",
                ));
            }
            return Err(ProbeClientError::new(
                MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
                "empty FF cache v2 response",
            ));
        }

        let parsed = decode_inner_payload(&decrypted)?;
        if status == StatusCode::BAD_REQUEST {
            check_miss_or_auth_error(&parsed)?;
            return Err(ProbeClientError::new(
                "MEDIA_PROBE_HTTP_403",
                "FF cache v2 authorization rejected (HTTP 400)",
            ));
        }
        if status != StatusCode::OK {
            return Err(safe_http_error(status, None));
        }
        Ok(parsed)
    }

    async fn query_v1(
        &self,
        endpoint: &str,
        sha1: &str,
        service_type: &str,
        file_size: Option<i64>,
    ) -> Result<Value, ProbeClientError> {
        let path = normalize_path(&self.config.query_path, "/api/v1/ff-probe-cache/query");
        let full_path = build_query_path(&path, sha1, service_type, file_size);
        let timestamp = Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true);
        let mut nonce_bytes = [0u8; 16];
        OsRng.fill_bytes(&mut nonce_bytes);
        let nonce_hex = hex::encode(nonce_bytes);
        let canonical = format!("GET\n{full_path}\n{timestamp}\n{nonce_hex}");
        let mut mac = HmacSha256::new_from_slice(self.config.shared_secret.as_bytes())
            .map_err(|_| ProbeClientError::new("CONFIG_INVALID", "invalid sharedSecret"))?;
        mac.update(canonical.as_bytes());
        let sig = BASE64_STD.encode(mac.finalize().into_bytes());

        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, header_value("MediaTidy/ff-cache-v1")?);
        headers.insert(ACCEPT, header_value("application/json")?);
        headers.insert(
            HeaderName::from_static("x-mt-timestamp"),
            header_value(&timestamp)?,
        );
        headers.insert(
            HeaderName::from_static("x-mt-nonce"),
            header_value(&nonce_hex)?,
        );
        headers.insert(
            HeaderName::from_static("x-mt-signature"),
            header_value(&sig)?,
        );
        if !self.config.license_description.is_empty() {
            headers.insert(
                HeaderName::from_static("x-mt-license-description"),
                header_value(&self.config.license_description)?,
            );
        }

        let response = self
            .http
            .get(format!("{endpoint}{full_path}"))
            .headers(headers)
            .send()
            .await
            .map_err(map_reqwest_error)?;
        let (status, _, raw) = self.read_bounded_body(response).await?;
        if status != StatusCode::OK {
            return Err(safe_http_error(status, None));
        }
        decode_json_body(&raw)
    }

    async fn query_http_bearer(
        &self,
        endpoint: &str,
        sha1: &str,
        service_type: &str,
        file_size: Option<i64>,
    ) -> Result<Value, ProbeClientError> {
        let path = normalize_path(&self.config.query_path, "/api/v1/ff-probe-cache/query");
        let full_path = build_query_path(&path, sha1, service_type, file_size);

        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, header_value("Lux-FF-Cache-Probe/0.1.0")?);
        headers.insert(ACCEPT, header_value("application/json")?);
        headers.insert(
            AUTHORIZATION,
            header_value(&format!("Bearer {}", self.config.shared_secret))?,
        );
        if !self.config.license_description.is_empty() {
            headers.insert(
                HeaderName::from_static("x-license-description"),
                header_value(&self.config.license_description)?,
            );
        }

        let response = self
            .http
            .get(format!("{endpoint}{full_path}"))
            .headers(headers)
            .send()
            .await
            .map_err(map_reqwest_error)?;
        let (status, _, raw) = self.read_bounded_body(response).await?;
        if status != StatusCode::OK {
            return Err(safe_http_error(status, None));
        }
        decode_json_body(&raw)
    }
}

fn normalize_path(configured: &str, default_path: &str) -> String {
    let trimmed = configured.trim();
    if trimmed.is_empty() {
        default_path.to_owned()
    } else if trimmed.starts_with('/') {
        trimmed.to_owned()
    } else {
        format!("/{trimmed}")
    }
}

fn build_query_path(path: &str, sha1: &str, service_type: &str, file_size: Option<i64>) -> String {
    let mut query = format!(
        "sha1={}&service={}",
        urlencoding::encode(sha1),
        urlencoding::encode(service_type)
    );
    if let Some(size) = file_size.filter(|&v| v > 0) {
        query.push_str(&format!("&size={size}"));
    }
    format!("{path}?{query}")
}

fn decode_json_body(raw: &[u8]) -> Result<Value, ProbeClientError> {
    serde_json::from_slice(raw).map_err(|_| {
        ProbeClientError::new(
            "MEDIA_PROBE_INVALID_MEDIA",
            "invalid JSON from FF cache server",
        )
    })
}

fn decode_inner_payload(decrypted: &[u8]) -> Result<Value, ProbeClientError> {
    if matches!(decrypted.first(), Some(b'{') | Some(b'[')) {
        return decode_json_body(decrypted);
    }
    if let Ok(cbor_val) = cbor::decode(decrypted)
        && let Ok(json_val) = cbor_val.to_json_value()
    {
        return Ok(json_val);
    }
    decode_json_body(decrypted)
}

fn map_reqwest_error(error: reqwest::Error) -> ProbeClientError {
    if error.is_timeout() {
        ProbeClientError::new("MEDIA_PROBE_TIMEOUT", "FF cache request timed out")
    } else {
        ProbeClientError::new(
            "MEDIA_PROBE_NETWORK_ERROR",
            "FF cache network request failed",
        )
    }
}
