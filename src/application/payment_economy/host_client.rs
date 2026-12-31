//! Typed reverse Host Callback RPC client for `org.lux.payment-economy` (ADR-059).
//!
//! Strictly mirrors Lux Phase 1's `lux-plugin-protocol` JSON schemas (`camelCase`,
//! `deny_unknown_fields`). Never transmits credentials or tokens outside the authenticated
//! `--host-socket` channel.

use std::{future::Future, pin::Pin, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::plugin_sdk::HostRpcClient;

pub const HOST_RPC_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostUserRecord {
    pub id: String,
    pub username: String,
    pub display_name: String,
    pub role: String,
    pub is_admin: bool,
    pub is_disabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<i64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostUsersListRequest {
    #[serde(default)]
    pub offset: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostUsersListResult {
    #[serde(default)]
    pub users: Vec<HostUserRecord>,
    #[serde(default)]
    pub total: u64,
    #[serde(default)]
    pub offset: u64,
    #[serde(default)]
    pub limit: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostUsersCreateRequest {
    pub username: String,
    pub password: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostUsersSetExpirationRequest {
    pub user_id: String,
    #[serde(default)]
    pub expires_at: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostUsersSetBanStateRequest {
    pub user_id: String,
    pub disabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostUsersSetGroupRequest {
    pub user_id: String,
    #[serde(default)]
    pub group_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostUserMutationResult {
    user: HostUserRecord,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostNotificationsSendRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_type: Option<String>,
    pub title: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedupe_key: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostNotificationsSendResult {
    pub dispatched: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostRuntimePublicBaseUrlResult {
    #[serde(default)]
    public_base_url: Option<String>,
}

pub type HostFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

pub trait HostGateway: Send + Sync + 'static {
    fn get_user(&self, user_id: &str) -> HostFuture<'_, Option<HostUserRecord>>;
    fn resolve_user_by_username(&self, username: &str) -> HostFuture<'_, Option<HostUserRecord>>;
    fn list_users(&self, request: HostUsersListRequest) -> HostFuture<'_, HostUsersListResult>;
    fn create_user(&self, request: HostUsersCreateRequest) -> HostFuture<'_, HostUserRecord>;
    fn set_expiration(
        &self,
        request: HostUsersSetExpirationRequest,
    ) -> HostFuture<'_, HostUserRecord>;
    fn set_ban_state(&self, request: HostUsersSetBanStateRequest)
    -> HostFuture<'_, HostUserRecord>;
    fn set_group(&self, request: HostUsersSetGroupRequest) -> HostFuture<'_, HostUserRecord>;
    fn send_notification(
        &self,
        request: HostNotificationsSendRequest,
    ) -> HostFuture<'_, HostNotificationsSendResult>;
    fn get_public_base_url(&self) -> HostFuture<'_, Option<String>>;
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
            "宿主回调通道不可用：请确认插件通过 Lux apiVersion 3 宿主启动并已授予所需 Host API 权限"
                .to_owned()
        })
    }
}

impl HostGateway for UdsHostGateway {
    fn get_user(&self, user_id: &str) -> HostFuture<'_, Option<HostUserRecord>> {
        let user_id = user_id.trim().to_owned();
        Box::pin(async move {
            let client = self.require_client()?;
            match client
                .call(
                    "host.users.get",
                    json!({ "userId": user_id }),
                    HOST_RPC_TIMEOUT,
                )
                .await
            {
                Ok(value) => {
                    if value.is_null() {
                        return Ok(None);
                    }
                    if let Some(user_val) = value.get("user") {
                        if user_val.is_null() {
                            return Ok(None);
                        }
                        let user: HostUserRecord = serde_json::from_value(user_val.clone())
                            .map_err(|err| format!("解析 host.users.get 响应失败: {err}"))?;
                        return Ok(Some(user));
                    }
                    let user: HostUserRecord = serde_json::from_value(value)
                        .map_err(|err| format!("解析 host.users.get 响应失败: {err}"))?;
                    Ok(Some(user))
                }
                Err(err) if err.code.eq_ignore_ascii_case("NOT_FOUND") => Ok(None),
                Err(err) => Err(format!("{}: {}", err.code, err.message)),
            }
        })
    }

    fn resolve_user_by_username(&self, username: &str) -> HostFuture<'_, Option<HostUserRecord>> {
        let username = username.trim().to_owned();
        Box::pin(async move {
            let client = self.require_client()?;
            match client
                .call(
                    "host.users.resolveByUsername",
                    json!({ "username": username }),
                    HOST_RPC_TIMEOUT,
                )
                .await
            {
                Ok(value) => {
                    if value.is_null() {
                        return Ok(None);
                    }
                    if let Some(user_val) = value.get("user") {
                        if user_val.is_null() {
                            return Ok(None);
                        }
                        let user: HostUserRecord = serde_json::from_value(user_val.clone())
                            .map_err(|err| {
                                format!("解析 host.users.resolveByUsername 响应失败: {err}")
                            })?;
                        return Ok(Some(user));
                    }
                    let user: HostUserRecord = serde_json::from_value(value).map_err(|err| {
                        format!("解析 host.users.resolveByUsername 响应失败: {err}")
                    })?;
                    Ok(Some(user))
                }
                Err(err) if err.code.eq_ignore_ascii_case("NOT_FOUND") => Ok(None),
                Err(err) => Err(format!("{}: {}", err.code, err.message)),
            }
        })
    }

    fn list_users(&self, request: HostUsersListRequest) -> HostFuture<'_, HostUsersListResult> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.users.list 参数失败: {err}"))?;
            let value = client
                .call("host.users.list", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            serde_json::from_value(value)
                .map_err(|err| format!("解析 host.users.list 响应失败: {err}"))
        })
    }

    fn create_user(&self, request: HostUsersCreateRequest) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.users.create 参数失败: {err}"))?;
            let value = client
                .call("host.users.create", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            let parsed: HostUserMutationResult = serde_json::from_value(value)
                .map_err(|err| format!("解析 host.users.create 响应失败: {err}"))?;
            Ok(parsed.user)
        })
    }

    fn set_expiration(
        &self,
        request: HostUsersSetExpirationRequest,
    ) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.users.setExpiration 参数失败: {err}"))?;
            let value = client
                .call("host.users.setExpiration", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            let parsed: HostUserMutationResult = serde_json::from_value(value)
                .map_err(|err| format!("解析 host.users.setExpiration 响应失败: {err}"))?;
            Ok(parsed.user)
        })
    }

    fn set_ban_state(
        &self,
        request: HostUsersSetBanStateRequest,
    ) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.users.setBanState 参数失败: {err}"))?;
            let value = client
                .call("host.users.setBanState", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            let parsed: HostUserMutationResult = serde_json::from_value(value)
                .map_err(|err| format!("解析 host.users.setBanState 响应失败: {err}"))?;
            Ok(parsed.user)
        })
    }

    fn set_group(&self, request: HostUsersSetGroupRequest) -> HostFuture<'_, HostUserRecord> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.users.setGroup 参数失败: {err}"))?;
            let value = client
                .call("host.users.setGroup", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            let parsed: HostUserMutationResult = serde_json::from_value(value)
                .map_err(|err| format!("解析 host.users.setGroup 响应失败: {err}"))?;
            Ok(parsed.user)
        })
    }

    fn send_notification(
        &self,
        request: HostNotificationsSendRequest,
    ) -> HostFuture<'_, HostNotificationsSendResult> {
        Box::pin(async move {
            let client = self.require_client()?;
            let params = serde_json::to_value(&request)
                .map_err(|err| format!("序列化 host.notifications.send 参数失败: {err}"))?;
            let value = client
                .call("host.notifications.send", params, HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            serde_json::from_value(value)
                .map_err(|err| format!("解析 host.notifications.send 响应失败: {err}"))
        })
    }

    fn get_public_base_url(&self) -> HostFuture<'_, Option<String>> {
        Box::pin(async move {
            let client = self.require_client()?;
            let value = client
                .call("host.runtime.getPublicBaseUrl", json!({}), HOST_RPC_TIMEOUT)
                .await
                .map_err(|err| format!("{}: {}", err.code, err.message))?;
            let parsed: HostRuntimePublicBaseUrlResult = serde_json::from_value(value)
                .map_err(|err| format!("解析 host.runtime.getPublicBaseUrl 响应失败: {err}"))?;
            Ok(parsed.public_base_url.filter(|s| !s.trim().is_empty()))
        })
    }
}
