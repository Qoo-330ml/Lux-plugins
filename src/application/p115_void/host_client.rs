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

// ---------- ADR-060: Host Organizer Naming & 115 Proxy DTOs ----------

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostOrganizerNamingConfigResult {
    pub available: bool,
    #[serde(default)]
    pub movie_template: String,
    #[serde(default)]
    pub tv_template: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub region: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115AccountSummary {
    pub name: String,
    pub uid_masked: String,
    pub enabled: bool,
    pub is_primary: bool,
    pub is_guest: bool,
    pub vip_active: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListAccountsResult {
    #[serde(default)]
    pub accounts: Vec<HostP115AccountSummary>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115GetAccountProfileRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115AccountProfileResult {
    pub account_name: String,
    pub user_id: String,
    pub user_name: String,
    pub is_vip: bool,
    pub space_total: u64,
    pub space_used: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115CreateDirRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub parent_cid: String,
    pub name: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115CreateDirResult {
    pub cid: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListShareRecursiveRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub share_code: String,
    #[serde(default)]
    pub receive_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_depth: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ShareFileEntry {
    pub file_id: String,
    pub name: String,
    pub rel_dir: String,
    pub size: u64,
    pub sha1: String,
    pub is_dir: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListShareRecursiveResult {
    #[serde(default)]
    pub share_title: String,
    #[serde(default)]
    pub files: Vec<HostP115ShareFileEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ShareReceiveRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub share_code: String,
    #[serde(default)]
    pub receive_code: String,
    pub dst_dir_id: String,
    pub file_ids: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ShareReceiveResult {
    pub ok: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ShareSendRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub file_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receive_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_duration_days: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ShareSendResult {
    pub share_code: String,
    pub receive_code: String,
    pub share_url: String,
    pub share_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListDirFilesRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub cid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115DriveFileEntry {
    pub fid: String,
    pub pick_code: String,
    pub name: String,
    pub size: u64,
    pub sha1: String,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListDirFilesResult {
    #[serde(default)]
    pub files: Vec<HostP115DriveFileEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListDirEntriesRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub cid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115DirEntry {
    pub fid: String,
    pub cid: String,
    pub pick_code: String,
    pub name: String,
    pub size: u64,
    pub sha1: String,
    pub is_dir: bool,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListDirEntriesResult {
    #[serde(default)]
    pub entries: Vec<HostP115DirEntry>,
    #[serde(default)]
    pub total: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListDirRecursiveRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub cid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_files: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115DriveTreeFileEntry {
    pub file_id: String,
    pub parent_cid: String,
    pub pick_code: String,
    pub name: String,
    pub rel_dir: String,
    pub size: u64,
    pub sha1: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ListDirRecursiveResult {
    #[serde(default)]
    pub files: Vec<HostP115DriveTreeFileEntry>,
    #[serde(default)]
    pub truncated: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ResolveDownloadUrlRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub pick_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115ResolveDownloadUrlResult {
    pub url: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115DeleteFilesRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    pub file_ids: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115DeleteFilesResult {
    pub ok: bool,
    pub deleted_count: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115CleanRecycleBinRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rids: Option<Vec<String>>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostP115CleanRecycleBinResult {
    pub ok: bool,
    pub cleaned_count: usize,
}

/// Returns true when a Host RPC error indicates the optional Hexgate capability is unavailable
/// (pure Lux edition, older host, or permission not granted) so the plugin can gracefully fall back.
pub fn is_host_capability_unavailable(err: &str) -> bool {
    let upper = err.to_ascii_uppercase();
    upper.starts_with("HOST_UNAVAILABLE")
        || upper.starts_with("HOST_PERMISSION_DENIED")
        || upper.starts_with("HOST_UNSUPPORTED_METHOD")
        || upper.starts_with("METHOD_NOT_FOUND")
        || upper.starts_with("PLUGIN_UNSUPPORTED_METHOD")
        || err.contains("宿主回调通道不可用")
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
    fn get_organizer_naming_config(&self) -> HostFuture<'_, HostOrganizerNamingConfigResult>;
    fn p115_list_accounts(&self) -> HostFuture<'_, HostP115ListAccountsResult>;
    fn p115_get_account_profile(
        &self,
        request: HostP115GetAccountProfileRequest,
    ) -> HostFuture<'_, HostP115AccountProfileResult>;
    fn p115_create_dir(
        &self,
        request: HostP115CreateDirRequest,
    ) -> HostFuture<'_, HostP115CreateDirResult>;
    fn p115_list_share_recursive(
        &self,
        request: HostP115ListShareRecursiveRequest,
    ) -> HostFuture<'_, HostP115ListShareRecursiveResult>;
    fn p115_share_receive(
        &self,
        request: HostP115ShareReceiveRequest,
    ) -> HostFuture<'_, HostP115ShareReceiveResult>;
    fn p115_share_send(
        &self,
        request: HostP115ShareSendRequest,
    ) -> HostFuture<'_, HostP115ShareSendResult>;
    fn p115_list_dir_files(
        &self,
        request: HostP115ListDirFilesRequest,
    ) -> HostFuture<'_, HostP115ListDirFilesResult>;
    fn p115_list_dir_entries(
        &self,
        request: HostP115ListDirEntriesRequest,
    ) -> HostFuture<'_, HostP115ListDirEntriesResult>;
    fn p115_list_dir_recursive(
        &self,
        request: HostP115ListDirRecursiveRequest,
    ) -> HostFuture<'_, HostP115ListDirRecursiveResult>;
    fn p115_resolve_download_url(
        &self,
        request: HostP115ResolveDownloadUrlRequest,
    ) -> HostFuture<'_, HostP115ResolveDownloadUrlResult>;
    fn p115_delete_files(
        &self,
        request: HostP115DeleteFilesRequest,
    ) -> HostFuture<'_, HostP115DeleteFilesResult>;
    fn p115_clean_recycle_bin(
        &self,
        request: HostP115CleanRecycleBinRequest,
    ) -> HostFuture<'_, HostP115CleanRecycleBinResult>;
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

    async fn call_typed<Req, Res>(
        &self,
        method: &str,
        request: &Req,
        timeout: Duration,
    ) -> Result<Res, String>
    where
        Req: Serialize,
        Res: for<'de> Deserialize<'de>,
    {
        let client = self.require_client()?;
        let params = serde_json::to_value(request)
            .map_err(|err| format!("序列化 {method} 参数失败: {err}"))?;
        let value = client
            .call(method, params, timeout)
            .await
            .map_err(|err| format!("{}: {}", err.code, err.message))?;
        serde_json::from_value(value).map_err(|err| format!("解析 {method} 响应失败: {err}"))
    }
}

impl HostGateway for UdsHostGateway {
    fn list_libraries(&self) -> HostFuture<'_, Vec<HostLibrarySummary>> {
        Box::pin(async move {
            let parsed: HostLibraryListResult = self
                .call_typed("host.library.list", &json!({}), HOST_RPC_TIMEOUT)
                .await?;
            Ok(parsed.libraries)
        })
    }

    fn search_metadata(
        &self,
        request: HostMetadataSearchRequest,
    ) -> HostFuture<'_, HostMetadataSearchResult> {
        Box::pin(async move {
            self.call_typed("host.metadata.search", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn upsert_strm(&self, request: HostStrmUpsertRequest) -> HostFuture<'_, HostStrmUpsertResult> {
        Box::pin(async move {
            self.call_typed("host.strm.upsert", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn delete_strm(&self, request: HostStrmDeleteRequest) -> HostFuture<'_, HostStrmDeleteResult> {
        Box::pin(async move {
            self.call_typed("host.strm.delete", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn trigger_scan(
        &self,
        request: HostStrmTriggerScanRequest,
    ) -> HostFuture<'_, HostStrmTriggerScanResult> {
        Box::pin(async move {
            self.call_typed("host.strm.triggerScan", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn get_organizer_naming_config(&self) -> HostFuture<'_, HostOrganizerNamingConfigResult> {
        Box::pin(async move {
            self.call_typed(
                "host.organizer.getNamingConfig",
                &json!({}),
                HOST_RPC_TIMEOUT,
            )
            .await
        })
    }

    fn p115_list_accounts(&self) -> HostFuture<'_, HostP115ListAccountsResult> {
        Box::pin(async move {
            self.call_typed("host.p115.listAccounts", &json!({}), HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn p115_get_account_profile(
        &self,
        request: HostP115GetAccountProfileRequest,
    ) -> HostFuture<'_, HostP115AccountProfileResult> {
        Box::pin(async move {
            self.call_typed("host.p115.getAccountProfile", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn p115_create_dir(
        &self,
        request: HostP115CreateDirRequest,
    ) -> HostFuture<'_, HostP115CreateDirResult> {
        Box::pin(async move {
            self.call_typed("host.p115.createDir", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn p115_list_share_recursive(
        &self,
        request: HostP115ListShareRecursiveRequest,
    ) -> HostFuture<'_, HostP115ListShareRecursiveResult> {
        Box::pin(async move {
            self.call_typed(
                "host.p115.listShareRecursive",
                &request,
                Duration::from_secs(60),
            )
            .await
        })
    }

    fn p115_share_receive(
        &self,
        request: HostP115ShareReceiveRequest,
    ) -> HostFuture<'_, HostP115ShareReceiveResult> {
        Box::pin(async move {
            self.call_typed("host.p115.shareReceive", &request, Duration::from_secs(45))
                .await
        })
    }

    fn p115_share_send(
        &self,
        request: HostP115ShareSendRequest,
    ) -> HostFuture<'_, HostP115ShareSendResult> {
        Box::pin(async move {
            self.call_typed("host.p115.shareSend", &request, Duration::from_secs(45))
                .await
        })
    }

    fn p115_list_dir_files(
        &self,
        request: HostP115ListDirFilesRequest,
    ) -> HostFuture<'_, HostP115ListDirFilesResult> {
        Box::pin(async move {
            self.call_typed("host.p115.listDirFiles", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn p115_list_dir_entries(
        &self,
        request: HostP115ListDirEntriesRequest,
    ) -> HostFuture<'_, HostP115ListDirEntriesResult> {
        Box::pin(async move {
            self.call_typed("host.p115.listDirEntries", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn p115_list_dir_recursive(
        &self,
        request: HostP115ListDirRecursiveRequest,
    ) -> HostFuture<'_, HostP115ListDirRecursiveResult> {
        Box::pin(async move {
            self.call_typed(
                "host.p115.listDirRecursive",
                &request,
                Duration::from_secs(60),
            )
            .await
        })
    }

    fn p115_resolve_download_url(
        &self,
        request: HostP115ResolveDownloadUrlRequest,
    ) -> HostFuture<'_, HostP115ResolveDownloadUrlResult> {
        Box::pin(async move {
            self.call_typed("host.p115.resolveDownloadUrl", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn p115_delete_files(
        &self,
        request: HostP115DeleteFilesRequest,
    ) -> HostFuture<'_, HostP115DeleteFilesResult> {
        Box::pin(async move {
            self.call_typed("host.p115.deleteFiles", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }

    fn p115_clean_recycle_bin(
        &self,
        request: HostP115CleanRecycleBinRequest,
    ) -> HostFuture<'_, HostP115CleanRecycleBinResult> {
        Box::pin(async move {
            self.call_typed("host.p115.cleanRecycleBin", &request, HOST_RPC_TIMEOUT)
                .await
        })
    }
}
