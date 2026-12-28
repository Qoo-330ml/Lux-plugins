use std::sync::Arc;

use luxd::application::{
    emby_migration,
    plugin_protocol::{
        EMBY_MIGRATION_CAPABILITY, MIGRATION_AUTHENTICATE_USER_METHOD, MIGRATION_LIST_ITEMS_METHOD,
        MIGRATION_LIST_USERS_METHOD, MIGRATION_PERSON_FAVORITES_METHOD, MIGRATION_TEST_METHOD,
        MIGRATION_USER_STATE_METHOD, PluginRequest, PluginResponse, PluginRpcError,
    },
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{Mutex, Semaphore},
    task::JoinSet,
};

const PLUGIN_ID: &str = "org.lux.emby-migration";
const PLUGIN_NAME: &str = "Emby 迁移助手";
const MAX_CONCURRENT_REQUESTS: usize = 16;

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
                if let Some((response, _)) = try_handle_lifecycle_request(&request) {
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
                    error: Some(invalid_request()),
                };
                write_response(&writer, &response).await?;
                continue;
            }
        };

        if let Some((response, should_shutdown)) = try_handle_lifecycle_request(&request) {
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

fn try_handle_lifecycle_request(request: &PluginRequest) -> Option<(PluginResponse, bool)> {
    let (result, should_shutdown) = match request.method.as_str() {
        "plugin.hello" => (
            json!({
                "id": PLUGIN_ID,
                "name": PLUGIN_NAME,
                "version": env!("CARGO_PKG_VERSION"),
                "apiVersion": 1,
                "capabilities": [EMBY_MIGRATION_CAPABILITY],
                "supportedItemTypes": ["Movie", "Series", "Season", "Episode", "Person"],
                "historyCapability": "ITEM_STATE",
                "supportsFilteredReads": true
            }),
            false,
        ),
        "plugin.health" => (
            json!({
                "available": true,
                "configured": true,
                "historyCapability": "ITEM_STATE",
                "supportsFilteredReads": true
            }),
            false,
        ),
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
        MIGRATION_TEST_METHOD => emby_migration::test_connection(params).await,
        MIGRATION_LIST_USERS_METHOD => emby_migration::list_users(params).await,
        MIGRATION_LIST_ITEMS_METHOD => emby_migration::list_items(params).await,
        MIGRATION_USER_STATE_METHOD => emby_migration::user_state(params).await,
        MIGRATION_PERSON_FAVORITES_METHOD => emby_migration::person_favorites(params).await,
        MIGRATION_AUTHENTICATE_USER_METHOD => emby_migration::authenticate_user(params).await,
        _ => Err(unsupported_method(method)),
    }
}

fn invalid_request() -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_INVALID_REQUEST".to_owned(),
        message: "invalid migration request".to_owned(),
    }
}

fn unsupported_method(method: &str) -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_UNSUPPORTED_METHOD".to_owned(),
        message: format!("unsupported migration method: {method}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shutdown_exits_loop_and_unknown_method_returns_unsupported_error() {
        let input = concat!(
            "{\"id\":\"1\",\"method\":\"plugin.hello\",\"params\":{}}\n",
            "{\"id\":\"2\",\"method\":\"migration.unknown\",\"params\":{}}\n",
            "{\"id\":\"3\",\"method\":\"plugin.shutdown\",\"params\":{}}\n",
            "{\"id\":\"4\",\"method\":\"plugin.health\",\"params\":{}}\n"
        );
        let reader = BufReader::new(input.as_bytes());
        let writer = Arc::new(Mutex::new(Vec::<u8>::new()));
        serve_stdio(reader, Arc::clone(&writer))
            .await
            .expect("serve_stdio should exit cleanly on shutdown");

        let output = String::from_utf8(writer.lock().await.clone()).expect("UTF-8 output");
        let responses = output
            .lines()
            .map(|line| serde_json::from_str::<PluginResponse>(line).expect("valid response"))
            .collect::<Vec<_>>();
        assert!(
            responses.iter().all(|resp| resp.id != "4"),
            "requests after plugin.shutdown must not be processed"
        );
        let hello = responses
            .iter()
            .find(|resp| resp.id == "1")
            .expect("hello response");
        assert!(
            hello
                .result
                .as_ref()
                .and_then(|v| v.get("version"))
                .is_some()
        );
        let shutdown = responses
            .iter()
            .find(|resp| resp.id == "3")
            .expect("shutdown response");
        assert_eq!(
            shutdown
                .result
                .as_ref()
                .and_then(|v| v.get("accepted"))
                .and_then(Value::as_bool),
            Some(true)
        );
        // Note: unknown method runs in JoinSet and is aborted if shutdown arrives immediately,
        // so also test unsupported_method directly.
        let unknown = handle_request(PluginRequest {
            id: "u".to_owned(),
            method: "migration.unknown".to_owned(),
            params: json!({}),
        })
        .await;
        assert_eq!(
            unknown.error.as_ref().map(|e| e.code.as_str()),
            Some("PLUGIN_UNSUPPORTED_METHOD")
        );
    }
}
