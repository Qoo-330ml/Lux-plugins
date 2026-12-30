//! Typed reverse Host RPC gateway for `org.lux.p115-void` (ADR-057).
//!
//! Strictly matches Lux's `lux-plugin-protocol` JSON schemas (`deny_unknown_fields`).

use std::{future::Future, pin::Pin, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::plugin_sdk::HostRpcClient;

pub const HOST_RPC_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostLibrarySummary {
    pub id: String,
    pub name: String,
    pub library_type: String,
    pub enabled: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostLibraryListResult {
    #[serde(default)]
    pub libraries: Vec<HostLibrarySummary>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostMetadataSearchRequest {
    pub query: String,
    pub item_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub year: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostMetadataSearchItem {
    pub provider_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub year: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poster_url: Option<String>,
    pub item_type: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostMetadataSearchResult {
    #[serde(default)]
    pub provider_key: String,
    #[serde(default)]
    pub items: Vec<HostMetadataSearchItem>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStrmUpsertRequest {
    pub library_id: String,
    pub relative_path: String,
    pub content: String,
    pub overwrite: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStrmUpsertResult {
    pub ok: bool,
    pub library_id: String,
    pub relative_path: String,
    pub bytes: usize,
    pub created: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStrmDeleteRequest {
    pub library_id: String,
    pub relative_path: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStrmDeleteResult {
    pub ok: bool,
    pub deleted: bool,
    pub library_id: String,
    pub relative_path: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStrmTriggerScanRequest {
    pub library_id: String,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub deleted_paths: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStrmTriggerScanResult {
    pub ok: bool,
    pub library_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    pub queued_paths: usize,
}

pub type HostFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

pub trait HostGateway: Send + Sync + 'static {
    fn list_libraries(&self) -> HostFuture<'_, Vec<HostLibrarySummary>>;
    fn search_metadata(
        &self,
        request: HostMetadataSearchRequest,
    ) -> HostFuture<'_, HostMetadataSearchResult>;
    fn upsert_strm(&self, request: HostStrmUpsertRequest) -> HostFuture<'_, HostStrmUpsertResult>;
    fn delete_strm(&self, request: HostStrmDeleteRequest) -> HostFuture<'_, HostStrmDeleteResult>;
    fn trigger_scan(
        &self,
        request: HostStrmTriggerScanRequest,
    ) -> HostFuture<'_, HostStrmTriggerScanResult>;
}

pub struct UdsHostGateway {
    client: Option<HostRpcClient>,
}

impl UdsHostGateway {
    pub fn new(client: Option<HostRpcClient>) -> Self {
        Self { client }
    }

    fn require_client(&self) -> Result<&HostRpcClient, String> {
        self.client.as_ref().ok_or_else(|| {
            "宿主回调通道不可用：请确认插件通过 Lux v3 宿主启动并已授予所需 Host API 权限"
                .to_owned()
        })
    }
}

impl HostGateway for UdsHostGateway {
    fn list_libraries(&self) -> HostFuture<'_, Vec<HostLibrarySummary>> {
        Box::pin(async move {
            let client = self.require_client()?;
            let value = client
                .call("host.library.list", json!({}), HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            let parsed: HostLibraryListResult = serde_json::from_value(value)
                .map_err(|err| format!("解析 host.library.list 响应失败: {err}"))?;
            Ok(parsed.libraries)
        })
    }

    fn search_metadata(
        &self,
        request: HostMetadataSearchRequest,
    ) -> HostFuture<'_, HostMetadataSearchResult> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.metadata.search 参数失败: {err}"))?;
            let value = client
                .call("host.metadata.search", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            serde_json::from_value(value)
                .map_err(|err| format!("解析 host.metadata.search 响应失败: {err}"))
        })
    }

    fn upsert_strm(&self, request: HostStrmUpsertRequest) -> HostFuture<'_, HostStrmUpsertResult> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.strm.upsert 参数失败: {err}"))?;
            let value = client
                .call("host.strm.upsert", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            serde_json::from_value(value)
                .map_err(|err| format!("解析 host.strm.upsert 响应失败: {err}"))
        })
    }

    fn delete_strm(&self, request: HostStrmDeleteRequest) -> HostFuture<'_, HostStrmDeleteResult> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.strm.delete 参数失败: {err}"))?;
            let value = client
                .call("host.strm.delete", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            serde_json::from_value(value)
                .map_err(|err| format!("解析 host.strm.delete 响应失败: {err}"))
        })
    }

    fn trigger_scan(
        &self,
        request: HostStrmTriggerScanRequest,
    ) -> HostFuture<'_, HostStrmTriggerScanResult> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.strm.triggerScan 参数失败: {err}"))?;
            let value = client
                .call("host.strm.triggerScan", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            serde_json::from_value(value)
                .map_err(|err| format!("解析 host.strm.triggerScan 响应失败: {err}"))
        })
    }
}
