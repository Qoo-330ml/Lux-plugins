use std::sync::Arc;

use luxd::application::{
    jav::{
        config::PluginConfig,
        rpc::{CacheStore, HybridCacheStore, JavPluginService, MemoryCacheStore},
        sources::SourceRegistry,
    },
    plugin_protocol::{PluginRequest, PluginResponse, PluginRpcError},
};
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::{Mutex, Semaphore},
    task::JoinSet,
};

const MAX_RPC_CONCURRENCY: usize = 8;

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
    let config = PluginConfig::load_from_env();

    #[cfg(unix)]
    if let Some(uds_args) =
        luxd::plugin_sdk::UdsCliArgs::from_env().map_err(std::io::Error::other)?
    {
        let host_rpc =
            luxd::plugin_sdk::HostRpcClient::from_args(&uds_args).map_err(std::io::Error::other)?;
        let cache: Arc<dyn CacheStore> = Arc::new(HybridCacheStore::new(host_rpc));
        let service = Arc::new(
            JavPluginService::new(config, SourceRegistry::new(), cache)
                .map_err(std::io::Error::other)?,
        );
        let permits = Arc::new(Semaphore::new(MAX_RPC_CONCURRENCY));
        luxd::plugin_sdk::serve_uds_rpc(uds_args, move |request| {
            let service = Arc::clone(&service);
            let permits = Arc::clone(&permits);
            async move {
                let _permit = if matches!(
                    request.method.as_str(),
                    "plugin.hello" | "plugin.health" | "plugin.config_changed" | "plugin.shutdown"
                ) {
                    None
                } else {
                    permits.acquire_owned().await.ok()
                };
                let (response, _should_exit) = service.handle_request(request).await;
                response
            }
        })
        .await?;
        return Ok(());
    }

    let cache: Arc<dyn CacheStore> = Arc::new(MemoryCacheStore::new());
    let service = Arc::new(
        JavPluginService::new(config, SourceRegistry::new(), cache)
            .map_err(std::io::Error::other)?,
    );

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
                if line.trim().is_empty() {
                    continue;
                }
                let parsed = serde_json::from_str::<PluginRequest>(&line);
                if let Ok(ref request) = parsed {
                    if request.method == "plugin.shutdown" {
                        let response = PluginResponse {
                            id: request.id.clone(),
                            result: Some(json!({ "accepted": true })),
                            error: None,
                        };
                        write_response(&output, &response).await?;
                        break;
                    }
                    if matches!(
                        request.method.as_str(),
                        "plugin.hello" | "plugin.health" | "plugin.config_changed"
                    ) {
                        let (response, _) = service.handle_request(request.clone()).await;
                        write_response(&output, &response).await?;
                        continue;
                    }
                }
                let permit = permits.clone().acquire_owned().await?;
                let output = Arc::clone(&output);
                let service = Arc::clone(&service);
                tasks.spawn(async move {
                    let _permit = permit;
                    let response = match parsed {
                        Ok(request) => service.handle_request(request).await.0,
                        Err(error) => PluginResponse {
                            id: "invalid-request".to_owned(),
                            result: None,
                            error: Some(PluginRpcError {
                                code: "PLUGIN_INVALID_REQUEST".to_owned(),
                                message: error.to_string(),
                            }),
                        },
                    };
                    write_response(&output, &response).await
                });
            }
        }
    }
    Ok(())
}
