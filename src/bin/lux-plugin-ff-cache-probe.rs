//! Lux external `media_probe` plugin backed by a MediaTidy-compatible FF cloud cache server
//! (`ff-cache-v2` X25519 + HKDF-SHA256 + XChaCha20-Poly1305 + CBOR + HMAC-SHA512, `v1` HMAC,
//! or self-hosted HTTP Bearer).
//!
//! Supports dual-mode transport (`lux-uds.v1` UDS HTTP/1.1 via `--socket` and legacy stdio
//! JSON-RPC fallback). On cache miss or missing SHA1, returns `MEDIA_PROBE_CACHE_MISS` so Lux
//! core transparently falls back to its built-in container range probe.

use std::{path::PathBuf, sync::Arc};

use luxd::application::{
    ff_cache::{
        MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
        client::{FfCacheClient, FfCacheConfig, ProbeClientError, extract_sha1_from_params},
    },
    plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{Mutex, Semaphore},
    task::JoinSet,
};

const PLUGIN_ID: &str = "org.lux.ff-cache-probe";
const PLUGIN_NAME: &str = "FF 云端媒体信息缓存";
const PLUGIN_VERSION: &str = "0.1.0";
const MAX_CONCURRENT_REQUESTS: usize = 32;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    #[cfg(unix)]
    if let Some(uds_args) =
        luxd::plugin_sdk::UdsCliArgs::from_env().map_err(std::io::Error::other)?
    {
        let limiter = Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS));
        luxd::plugin_sdk::serve_uds_rpc(uds_args, move |request| {
            let limiter = Arc::clone(&limiter);
            async move {
                if let Some((response, _)) = try_handle_lifecycle_request(&request).await {
                    return response;
                }
                let _permit = limiter.acquire_owned().await.ok();
                handle_request(request).await
            }
        })
        .await?;
        return Ok(());
    }

    let reader = BufReader::new(tokio::io::stdin());
    let writer = Arc::new(Mutex::new(tokio::io::stdout()));
    serve_stdio(reader, writer).await
}

async fn serve_stdio<R, W>(
    reader: R,
    writer: Arc<Mutex<W>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let mut lines = reader.lines();
    let limiter = Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS));
    let mut inflight = JoinSet::new();

    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let request = match serde_json::from_str::<PluginRequest>(&line) {
            Ok(request) => request,
            Err(_) => {
                let response = PluginResponse {
                    id: "invalid-request".to_owned(),
                    result: None,
                    error: Some(PluginRpcError {
                        code: "PLUGIN_INVALID_REQUEST".to_owned(),
                        message: "invalid plugin request".to_owned(),
                    }),
                };
                write_response(&writer, &response).await?;
                continue;
            }
        };

        if let Some((response, should_shutdown)) = try_handle_lifecycle_request(&request).await {
            write_response(&writer, &response).await?;
            if should_shutdown {
                inflight.abort_all();
                break;
            }
            continue;
        }

        let permit = Arc::clone(&limiter).acquire_owned().await?;
        let writer = Arc::clone(&writer);
        inflight.spawn(async move {
            let _permit = permit;
            let response = handle_request(request).await;
            let _ = write_response(&writer, &response).await;
        });

        while inflight.try_join_next().is_some() {}
    }

    while inflight.join_next().await.is_some() {}
    Ok(())
}

async fn write_response<W: AsyncWrite + Unpin>(
    writer: &Arc<Mutex<W>>,
    response: &PluginResponse,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut serialized = serde_json::to_vec(response)?;
    serialized.push(b'\n');
    let mut output = writer.lock().await;
    output.write_all(&serialized).await?;
    output.flush().await?;
    Ok(())
}

async fn try_handle_lifecycle_request(request: &PluginRequest) -> Option<(PluginResponse, bool)> {
    let (result, should_shutdown) = match request.method.as_str() {
        "plugin.hello" => (hello_payload(), false),
        "plugin.health" => (health_payload().await, false),
        "plugin.config_changed" => (json!({"reloaded": true}), false),
        "plugin.shutdown" => (json!({"accepted": true}), true),
        _ => return None,
    };
    Some((
        PluginResponse {
            id: request.id.clone(),
            result: Some(result),
            error: None,
        },
        should_shutdown,
    ))
}

fn hello_payload() -> Value {
    json!({
        "id": PLUGIN_ID,
        "name": PLUGIN_NAME,
        "version": PLUGIN_VERSION,
        "apiVersion": 1,
        "capabilities": ["media.probe"],
        "supportedItemTypes": []
    })
}

async fn health_payload() -> Value {
    match load_config().await {
        Ok(_) => json!({
            "available": true,
            "configured": true,
            "status": "ok"
        }),
        Err(error) => json!({
            "available": false,
            "configured": false,
            "status": "degraded",
            "message": error.message
        }),
    }
}

async fn handle_request(request: PluginRequest) -> PluginResponse {
    if request.method != "media.probe" {
        return PluginResponse {
            id: request.id,
            result: None,
            error: Some(PluginRpcError {
                code: "METHOD_NOT_FOUND".to_owned(),
                message: format!("unsupported method: {}", request.method),
            }),
        };
    }

    match handle_media_probe(&request.params).await {
        Ok(value) => PluginResponse {
            id: request.id,
            result: Some(value),
            error: None,
        },
        Err(error) => PluginResponse {
            id: request.id,
            result: None,
            error: Some(PluginRpcError {
                code: error.code,
                message: error.message,
            }),
        },
    }
}

async fn handle_media_probe(params: &Value) -> Result<Value, ProbeClientError> {
    let config = load_config().await?;
    let Some(sha1) = extract_sha1_from_params(params) else {
        return Err(ProbeClientError::new(
            MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
            "missing 40-char content SHA1 in media.probe request",
        ));
    };
    let file_size = params
        .get("fileSize")
        .or_else(|| params.get("size"))
        .and_then(Value::as_i64)
        .filter(|&value| value > 0);

    let client = FfCacheClient::new(config)?;
    let result = client.query_by_sha1(&sha1, file_size).await?;
    serde_json::to_value(result).map_err(|_| {
        ProbeClientError::new(
            "MEDIA_PROBE_INVALID_MEDIA",
            "failed to serialize normalized media probe result",
        )
    })
}

async fn load_config() -> Result<FfCacheConfig, ProbeClientError> {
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
        })
        .ok_or_else(|| {
            ProbeClientError::new(
                "CONFIG_INVALID",
                "plugin configuration file path is not set",
            )
        })?;
    let contents = tokio::fs::read_to_string(path).await.map_err(|_| {
        ProbeClientError::new(
            "CONFIG_INVALID",
            "plugin configuration file is not configured",
        )
    })?;
    let value: Value = serde_json::from_str(&contents).map_err(|_| {
        ProbeClientError::new("CONFIG_INVALID", "plugin configuration JSON is malformed")
    })?;
    FfCacheConfig::from_json(&value)
}
