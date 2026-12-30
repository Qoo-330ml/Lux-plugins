//! Shared `vfs.v1` storage driver backends for the 6 non-core Hexgate cloud storage plugins:
//! `webdav`, `openlist`, `alipan`, `123pan`, `cloud189`, and `guangyapan`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dashmap::DashMap;
use hexgate_core::config::PluginInstanceConfig;
use hexgate_core::{HexError, Result, StorageDriver};
use hexgate_drivers::{
    ALIPAN_AUTH_FLOW_ID, ALIPAN_AUTH_FLOW_KIND, AlipanConfig, AlipanDriver, AlipanQrPoll,
    AlipanQrSession, CLOUD189_AUTH_FLOW_ID, CLOUD189_AUTH_FLOW_KIND, Cloud189Config,
    Cloud189Driver, Cloud189QrPoll, Cloud189QrSession, GUANGYA_AUTH_FLOW_ID,
    GUANGYA_AUTH_FLOW_KIND, GuangyaConfig, GuangyaDeviceAuthPoll, GuangyaDeviceCode, GuangyaDriver,
    OpenListConfig, OpenListDriver, Pan123Config, Pan123Driver, WebDavConfig, WebDavDriver,
};
use hexgate_vfs_sdk::{
    HEXGATE_EDITION_TAG, PluginBackend, StorageInstanceHandle, StoragePluginBackend,
    VFS_API_VERSION, catalog_plugin_version, effective_proxy_from_instance,
    instance_not_configured, parse_instance_config,
};
use serde_json::{Value, json};
use uuid::Uuid;

const AUTH_SESSION_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_AUTH_SESSIONS: usize = 256;

#[derive(Clone, Copy)]
pub enum StorageDriverKind {
    WebDav,
    OpenList,
    Alipan,
    Pan123,
    Cloud189,
    Guangya,
}

impl StorageDriverKind {
    pub fn id(self) -> &'static str {
        match self {
            Self::WebDav => "webdav",
            Self::OpenList => "openlist",
            Self::Alipan => "alipan",
            Self::Pan123 => "123pan",
            Self::Cloud189 => "cloud189",
            Self::Guangya => "guangyapan",
        }
    }

    pub fn manifest(self) -> Value {
        let ver = catalog_plugin_version(self.id());
        match self {
            Self::WebDav => json!({
                "id": "webdav",
                "category": "storage",
                "display_name": "WebDAV",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "标准 WebDAV 存储驱动（Basic/Digest/Bearer，支持流式代理与 302）",
                "capabilities": ["vfs_read", "vfs_write", "tree_export", "upload_stream", "stream_resolve"],
                "default_policy": { "api_qps": 0, "download_qps": 0, "max_concurrent": 0 },
                "auth_flows": [],
                "actions": [
                    { "id": "space_info", "title": "查询容量信息", "description": "查询 WebDAV 存储空间信息" },
                    { "id": "list_root", "title": "列出根目录", "description": "读取 WebDAV 根目录条目" }
                ],
                "config_schema": {
                    "fields": [
                        { "key": "base_url", "label": "服务地址 Base URL", "type": "url", "required": true, "placeholder": "https://example.com/dav" },
                        { "key": "root_path", "label": "远程根路径 Root Path", "type": "text", "default": "/", "placeholder": "/" },
                        { "key": "username", "label": "用户名", "type": "text", "placeholder": "username" },
                        { "key": "password", "label": "密码", "type": "password", "secret": true, "placeholder": "••••••••" },
                        { "key": "token", "label": "Bearer Token（可选）", "type": "password", "secret": true, "placeholder": "可选静态令牌", "help": "填写后优先使用 Bearer 鉴权" },
                        { "key": "stream_mode", "label": "播放模式", "type": "select", "default": "auto", "options": ["auto", "redirect", "proxy"] },
                        { "key": "insecure_tls", "label": "跳过 TLS 证书校验", "type": "boolean", "default": false }
                    ]
                }
            }),
            Self::OpenList => json!({
                "id": "openlist",
                "category": "storage",
                "display_name": "OpenList / AList",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "OpenList / AList v3 存储驱动（JWT 鉴权、302 直链重定向、文件管理）",
                "capabilities": ["vfs_read", "vfs_write", "tree_export", "search", "upload_stream", "stream_resolve"],
                "default_policy": { "api_qps": 0, "download_qps": 0, "max_concurrent": 0 },
                "auth_flows": [],
                "actions": [
                    { "id": "space_info", "title": "查询容量信息", "description": "查询 OpenList 存储空间信息" },
                    { "id": "list_root", "title": "列出根目录", "description": "读取 OpenList 根目录条目" }
                ],
                "config_schema": {
                    "fields": [
                        { "key": "base_url", "label": "服务地址 Base URL", "type": "url", "required": true, "placeholder": "http://127.0.0.1:5244" },
                        { "key": "root_path", "label": "远程根路径 Root Path", "type": "text", "default": "/", "placeholder": "/" },
                        { "key": "token", "label": "API Token（优先于账密）", "type": "password", "secret": true, "placeholder": "可选静态令牌", "help": "推荐优先使用长期 Token；未填时使用用户名密码登录" },
                        { "key": "username", "label": "用户名（若用 Token 可留空）", "type": "text", "placeholder": "username" },
                        { "key": "password", "label": "密码", "type": "password", "secret": true, "placeholder": "••••••••" },
                        { "key": "stream_mode", "label": "播放模式", "type": "select", "default": "auto", "options": ["auto", "redirect", "proxy"] },
                        { "key": "insecure_tls", "label": "跳过 TLS 证书校验", "type": "boolean", "default": false }
                    ]
                }
            }),
            Self::Alipan => json!({
                "id": "alipan",
                "category": "storage",
                "display_name": "阿里云盘 (OpenAPI)",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "阿里云盘官方 OpenAPI 驱动（资源库/备份盘、自建 OAuth 扫码、秒传与 302 直链）",
                "capabilities": ["vfs_read", "vfs_write", "tree_export", "search", "upload_stream", "space_info", "stream_resolve"],
                "default_policy": { "api_qps": 3, "download_qps": 1, "max_concurrent": 3 },
                "auth_flows": [
                    {
                        "id": ALIPAN_AUTH_FLOW_ID,
                        "title": "阿里云盘 App 扫码授权（自有应用）",
                        "kind": ALIPAN_AUTH_FLOW_KIND,
                        "param_fields": ["client_id", "client_secret", "base_url"]
                    }
                ],
                "actions": [
                    { "id": "account_info", "title": "查询账号与空间信息", "description": "获取阿里云盘用户 ID、当前 Drive ID 与总/已用空间" }
                ],
                "settings_schema": {
                    "version": 1,
                    "sections": [
                        {
                            "id": "auth",
                            "title": "OpenAPI 鉴权",
                            "description": "兼容 OpenList aliyundrive_open 刷新方式：填写自有 ClientID/Secret 后可直接扫码拿 Token；也可启用在线刷新 API 或直接粘贴 Refresh Token。",
                            "fields": [
                                { "key": "refresh_token", "label": "Refresh Token", "type": "password", "secret": true, "placeholder": "阿里云盘 OpenAPI refresh_token（扫码可自动回填）" },
                                { "key": "use_online_api", "label": "使用在线刷新 API", "type": "boolean", "default": true },
                                { "key": "api_url_address", "label": "在线刷新 API 地址", "type": "url", "default": "https://api.oplist.org/alicloud/renewapi", "placeholder": "https://api.oplist.org/alicloud/renewapi" },
                                { "key": "alipan_type", "label": "在线刷新凭证类型", "type": "select", "default": "default", "options": ["default", "alipanTV"] },
                                { "key": "client_id", "label": "自有 Client ID（可选）", "type": "text" },
                                { "key": "client_secret", "label": "自有 Client Secret（可选）", "type": "password", "secret": true },
                                { "key": "token", "label": "静态 Access Token（可选）", "type": "password", "secret": true },
                                { "key": "base_url", "label": "自定义 OpenAPI 域名（可选）", "type": "url", "placeholder": "https://openapi.alipan.com" }
                            ]
                        },
                        {
                            "id": "storage",
                            "title": "网盘空间与播放",
                            "fields": [
                                { "key": "drive_type", "label": "空间类型", "type": "select", "default": "resource", "options": ["resource", "backup", "default"] },
                                { "key": "root_path", "label": "远程根路径", "type": "text", "default": "/", "placeholder": "/" },
                                { "key": "root_folder_id", "label": "根目录 ID（可选，默认 root）", "type": "text", "placeholder": "root" },
                                { "key": "remove_way", "label": "删除方式", "type": "select", "default": "trash", "options": ["trash", "delete"] },
                                { "key": "rapid_upload", "label": "启用秒传检测", "type": "boolean", "default": true },
                                { "key": "stream_mode", "label": "播放模式", "type": "select", "default": "redirect", "options": ["auto", "redirect", "proxy"] },
                                { "key": "insecure_tls", "label": "跳过 TLS 证书校验", "type": "boolean", "default": false }
                            ]
                        }
                    ]
                }
            }),
            Self::Pan123 => json!({
                "id": "123pan",
                "category": "storage",
                "display_name": "123云盘 (OpenAPI)",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "123 云盘官方 OpenAPI 驱动（Client Credentials、直链/302 播放、离线下载）",
                "capabilities": ["vfs_read", "vfs_write", "tree_export", "search", "upload_stream", "space_info", "stream_resolve", "offline_download"],
                "default_policy": { "api_qps": 8, "download_qps": 4, "max_concurrent": 4 },
                "auth_flows": [],
                "actions": [
                    { "id": "account_info", "title": "查询账号与空间信息", "description": "获取 123云盘 UID、昵称、会员状态、空间用量及剩余直链流量" },
                    {
                        "id": "offline_download",
                        "title": "提交离线下载任务",
                        "description": "通过 123 OpenAPI 提交 HTTP/HTTPS 离线下载任务",
                        "input_schema": {
                            "fields": [
                                { "key": "url", "label": "下载链接", "type": "url", "required": true, "placeholder": "https://example.com/video.mkv" },
                                { "key": "dir_id", "label": "目标目录 ID（可选）", "type": "text" },
                                { "key": "file_name", "label": "自定义文件名（可选）", "type": "text" }
                            ]
                        }
                    },
                    {
                        "id": "offline_status",
                        "title": "查询离线任务进度",
                        "description": "根据离线下载返回的 TaskID 查询当前下载进度与状态",
                        "input_schema": {
                            "fields": [
                                { "key": "task_id", "label": "离线任务 ID", "type": "text", "required": true }
                            ]
                        }
                    }
                ],
                "settings_schema": {
                    "version": 1,
                    "sections": [
                        {
                            "id": "auth",
                            "title": "开放平台鉴权",
                            "fields": [
                                { "key": "client_id", "label": "Client ID", "type": "text" },
                                { "key": "client_secret", "label": "Client Secret", "type": "password", "secret": true },
                                { "key": "token", "label": "Access Token（可选，优先于 ClientID）", "type": "password", "secret": true },
                                { "key": "base_url", "label": "自定义 API 地址（可选）", "type": "url", "placeholder": "https://open-api.123pan.com" }
                            ]
                        },
                        {
                            "id": "storage",
                            "title": "目录与播放",
                            "fields": [
                                { "key": "root_path", "label": "远程根路径", "type": "text", "default": "/", "placeholder": "/" },
                                { "key": "root_folder_id", "label": "根目录 ID（可选）", "type": "text", "placeholder": "0" },
                                { "key": "use_direct_link", "label": "优先使用直链空间接口", "type": "boolean", "default": false },
                                { "key": "stream_mode", "label": "播放模式", "type": "select", "default": "redirect", "options": ["auto", "redirect", "proxy"] },
                                { "key": "insecure_tls", "label": "跳过 TLS 证书校验", "type": "boolean", "default": false }
                            ]
                        }
                    ]
                }
            }),
            Self::Cloud189 => json!({
                "id": "cloud189",
                "category": "storage",
                "display_name": "天翼云盘 (PC协议)",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "天翼云盘 PC 扫码驱动（个人盘 / 家庭云、HMAC 签名直链与文件管理）",
                "capabilities": ["vfs_read", "vfs_write", "tree_export", "search", "upload_stream", "space_info", "stream_resolve"],
                "default_policy": { "api_qps": 5, "download_qps": 3, "max_concurrent": 4 },
                "auth_flows": [
                    {
                        "id": CLOUD189_AUTH_FLOW_ID,
                        "title": "天翼云盘 App 扫码登录",
                        "kind": CLOUD189_AUTH_FLOW_KIND
                    }
                ],
                "actions": [
                    { "id": "account_info", "title": "查询账号与容量信息", "description": "获取天翼云盘登录账号、个人云/家庭云容量及家庭云列表" }
                ],
                "settings_schema": {
                    "version": 1,
                    "sections": [
                        {
                            "id": "auth",
                            "title": "账号授权",
                            "fields": [
                                { "key": "refresh_token", "label": "Refresh Token（推荐，用于自动续期）", "type": "password", "secret": true },
                                { "key": "access_token", "label": "Access Token（可选）", "type": "password", "secret": true }
                            ]
                        },
                        {
                            "id": "storage",
                            "title": "个人云 / 家庭云与播放",
                            "fields": [
                                { "key": "drive_type", "label": "云盘空间", "type": "select", "default": "personal", "options": ["personal", "family"] },
                                { "key": "family_id", "label": "家庭云 ID（仅家庭云，留空自动探测）", "type": "text" },
                                { "key": "root_path", "label": "远程根路径", "type": "text", "default": "/", "placeholder": "/" },
                                { "key": "root_folder_id", "label": "根目录 ID（可选）", "type": "text" },
                                { "key": "stream_mode", "label": "播放模式", "type": "select", "default": "redirect", "options": ["auto", "redirect", "proxy"] },
                                { "key": "insecure_tls", "label": "跳过 TLS 证书校验", "type": "boolean", "default": false }
                            ]
                        }
                    ]
                }
            }),
            Self::Guangya => json!({
                "id": "guangyapan",
                "category": "storage",
                "display_name": "光鸭云盘 (迅雷)",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "光鸭云盘（GuangyaPan）OAuth 设备码驱动（302 直链、秒传、云端收藏离线任务）",
                "capabilities": ["vfs_read", "vfs_write", "tree_export", "search", "upload_stream", "space_info", "stream_resolve", "offline_download"],
                "default_policy": { "api_qps": 4, "download_qps": 3, "max_concurrent": 4 },
                "auth_flows": [
                    {
                        "id": GUANGYA_AUTH_FLOW_ID,
                        "title": "光鸭云盘扫码授权",
                        "kind": GUANGYA_AUTH_FLOW_KIND,
                        "param_fields": ["device_id"]
                    }
                ],
                "actions": [
                    { "id": "account_info", "title": "查询账号与空间资产", "description": "获取光鸭云盘用户信息、VIP 状态、总/已用空间及剩余直链流量" },
                    {
                        "id": "offline_download",
                        "title": "提交云添加离线任务",
                        "description": "支持磁力链接 (magnet)、ed2k、迅雷链与 HTTP/HTTPS 链接云添加",
                        "input_schema": {
                            "fields": [
                                { "key": "url", "label": "资源链接", "type": "text", "required": true },
                                { "key": "parent_id", "label": "目标目录 ID（可选）", "type": "text" },
                                { "key": "new_name", "label": "自定义名称（可选）", "type": "text" }
                            ]
                        }
                    },
                    {
                        "id": "offline_tasks",
                        "title": "查询离线任务列表",
                        "description": "查看最近的光鸭云添加离线任务状态，或按指定 TaskID 筛选",
                        "input_schema": {
                            "fields": [
                                { "key": "task_id", "label": "指定任务 ID（可选）", "type": "text" },
                                { "key": "limit", "label": "返回条数", "type": "number", "default": 20 }
                            ]
                        }
                    }
                ],
                "settings_schema": {
                    "version": 1,
                    "sections": [
                        {
                            "id": "auth",
                            "title": "账号凭证",
                            "fields": [
                                { "key": "refresh_token", "label": "Refresh Token（推荐，用于自动续期）", "type": "password", "secret": true },
                                { "key": "access_token", "label": "Access Token（可选）", "type": "password", "secret": true },
                                { "key": "device_id", "label": "Device ID（可选）", "type": "text" }
                            ]
                        },
                        {
                            "id": "storage",
                            "title": "目录与播放",
                            "fields": [
                                { "key": "root_path", "label": "远程根路径", "type": "text", "default": "/", "placeholder": "/" },
                                { "key": "root_folder_id", "label": "根目录 ID（可选）", "type": "text" },
                                { "key": "stream_mode", "label": "播放模式", "type": "select", "default": "redirect", "options": ["auto", "redirect", "proxy"] },
                                { "key": "insecure_tls", "label": "跳过 TLS 证书校验", "type": "boolean", "default": false }
                            ]
                        }
                    ]
                }
            }),
        }
    }
}

#[derive(Clone)]
struct StoredInstance {
    cfg: PluginInstanceConfig,
    driver: Arc<dyn StorageDriver>,
}

#[derive(Clone)]
struct AlipanAuthSessionEntry {
    cfg: AlipanConfig,
    session: AlipanQrSession,
    created_at: Instant,
}

#[derive(Clone)]
struct Cloud189AuthSessionEntry {
    cfg: Cloud189Config,
    session: Cloud189QrSession,
    created_at: Instant,
}

#[derive(Clone)]
struct GuangyaAuthSessionEntry {
    cfg: GuangyaConfig,
    code: GuangyaDeviceCode,
    created_at: Instant,
}

pub struct StorageDriverPlugin {
    kind: StorageDriverKind,
    state_dir: PathBuf,
    instances: DashMap<String, StoredInstance>,
    alipan_sessions: DashMap<String, AlipanAuthSessionEntry>,
    cloud189_sessions: DashMap<String, Cloud189AuthSessionEntry>,
    guangya_sessions: DashMap<String, GuangyaAuthSessionEntry>,
}

impl StorageDriverPlugin {
    pub fn new(kind: StorageDriverKind, state_dir: PathBuf) -> Self {
        Self {
            kind,
            state_dir,
            instances: DashMap::new(),
            alipan_sessions: DashMap::new(),
            cloud189_sessions: DashMap::new(),
            guangya_sessions: DashMap::new(),
        }
    }

    fn build_driver(&self, inst: &PluginInstanceConfig) -> Arc<dyn StorageDriver> {
        let proxy = effective_proxy_from_instance(inst);
        match self.kind {
            StorageDriverKind::WebDav => {
                let cfg =
                    WebDavConfig::from_plugin_instance(inst).with_proxy_fallback(proxy.as_deref());
                Arc::new(WebDavDriver::new_with_config(cfg))
            }
            StorageDriverKind::OpenList => {
                let cfg = OpenListConfig::from_plugin_instance(inst)
                    .with_proxy_fallback(proxy.as_deref());
                Arc::new(OpenListDriver::new_with_config(cfg))
            }
            StorageDriverKind::Alipan => {
                let cfg = AlipanConfig::from_plugin_instance(inst, Some(self.state_dir.clone()))
                    .with_proxy_fallback(proxy.as_deref());
                Arc::new(AlipanDriver::new_with_config(cfg))
            }
            StorageDriverKind::Pan123 => {
                let cfg = Pan123Config::from_plugin_instance(inst, Some(self.state_dir.clone()))
                    .with_proxy_fallback(proxy.as_deref());
                Arc::new(Pan123Driver::new_with_config(cfg))
            }
            StorageDriverKind::Cloud189 => {
                let cfg = Cloud189Config::from_plugin_instance(inst, Some(self.state_dir.clone()))
                    .with_proxy_fallback(proxy.as_deref());
                Arc::new(Cloud189Driver::new_with_config(cfg))
            }
            StorageDriverKind::Guangya => {
                let cfg = GuangyaConfig::from_plugin_instance(inst, Some(self.state_dir.clone()))
                    .with_proxy_fallback(proxy.as_deref());
                Arc::new(GuangyaDriver::new_with_config(cfg))
            }
        }
    }

    fn get_stored(&self, id: &str) -> Result<StoredInstance> {
        self.instances
            .get(id)
            .map(|e| e.value().clone())
            .ok_or_else(|| instance_not_configured(id))
    }
}

fn prune_sessions<T: Clone, F: Fn(&T) -> Instant>(map: &DashMap<String, T>, created_fn: F) {
    map.retain(|_, v| created_fn(v).elapsed() <= AUTH_SESSION_TTL);
    if map.len() >= MAX_AUTH_SESSIONS {
        let mut oldest: Vec<(String, Instant)> = map
            .iter()
            .map(|e| (e.key().clone(), created_fn(e.value())))
            .collect();
        oldest.sort_by_key(|(_, ts)| *ts);
        let remove_n = map.len().saturating_sub(MAX_AUTH_SESSIONS - 1);
        for (key, _) in oldest.into_iter().take(remove_n) {
            map.remove(&key);
        }
    }
}

#[async_trait]
impl StoragePluginBackend for StorageDriverPlugin {
    async fn get_storage_instance(&self, id: &str) -> Result<StorageInstanceHandle> {
        let stored = self.get_stored(id)?;
        Ok(StorageInstanceHandle {
            driver: stored.driver,
            stream_mode: stored.cfg.stream_mode,
            insecure_tls: stored.cfg.insecure_tls,
        })
    }
}

#[async_trait]
impl PluginBackend for StorageDriverPlugin {
    fn plugin_id(&self) -> &str {
        self.kind.id()
    }

    fn manifest(&self) -> Value {
        self.kind.manifest()
    }

    fn instance_count(&self) -> usize {
        self.instances.len()
    }

    async fn upsert_instance(&self, id: &str, cfg_json: Value) -> Result<()> {
        let cfg = parse_instance_config(id, self.kind.id(), cfg_json)?;
        let driver = self.build_driver(&cfg);
        self.instances
            .insert(id.to_owned(), StoredInstance { cfg, driver });
        Ok(())
    }

    async fn delete_instance(&self, id: &str) -> Result<()> {
        self.instances.remove(id);
        Ok(())
    }

    async fn test_instance(&self, id: &str) -> Result<()> {
        let stored = self.get_stored(id)?;
        let _ = stored.driver.list_dir("/").await?;
        Ok(())
    }

    async fn start_auth_flow(&self, flow: &str, params: Value) -> Result<Value> {
        let flow_low = flow.trim().to_ascii_lowercase();
        let proxy = params
            .get("proxy_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        match self.kind {
            StorageDriverKind::Alipan => {
                if !flow_low.is_empty() && flow_low != ALIPAN_AUTH_FLOW_ID {
                    return Err(HexError::InvalidInput(format!(
                        "unsupported alipan auth flow: {flow}"
                    )));
                }
                let cfg =
                    AlipanConfig::from_auth_start_params(&params, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy);
                let drv = AlipanDriver::new_with_config(cfg.clone());
                let session = drv.start_qr_login().await?;
                let sid = format!("ali_{}", Uuid::now_v7().simple());
                let payload = session.to_auth_start_json(&sid);
                prune_sessions(&self.alipan_sessions, |e| e.created_at);
                self.alipan_sessions.insert(
                    sid,
                    AlipanAuthSessionEntry {
                        cfg,
                        session,
                        created_at: Instant::now(),
                    },
                );
                Ok(payload)
            }
            StorageDriverKind::Cloud189 => {
                if !flow_low.is_empty() && flow_low != CLOUD189_AUTH_FLOW_ID && flow_low != "pc_qr"
                {
                    return Err(HexError::InvalidInput(format!(
                        "unsupported cloud189 auth flow: {flow}"
                    )));
                }
                let cfg =
                    Cloud189Config::from_auth_start_params(&params, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy);
                let drv = Cloud189Driver::new_with_config(cfg.clone());
                let session = drv.start_qr_login().await?;
                let sid = format!("c189_{}", Uuid::now_v7().simple());
                let payload = session.to_auth_start_json(&sid);
                prune_sessions(&self.cloud189_sessions, |e| e.created_at);
                self.cloud189_sessions.insert(
                    sid,
                    Cloud189AuthSessionEntry {
                        cfg,
                        session,
                        created_at: Instant::now(),
                    },
                );
                Ok(payload)
            }
            StorageDriverKind::Guangya => {
                if !flow_low.is_empty()
                    && flow_low != GUANGYA_AUTH_FLOW_ID
                    && flow_low != "device_code"
                    && flow_low != GUANGYA_AUTH_FLOW_KIND
                {
                    return Err(HexError::InvalidInput(format!(
                        "unsupported guangyapan auth flow: {flow}"
                    )));
                }
                let cfg =
                    GuangyaConfig::from_auth_start_params(&params, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy);
                let scope = params
                    .get("scope")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let drv = GuangyaDriver::new_with_config(cfg.clone());
                let code = drv.start_device_auth(scope).await?;
                let sid = format!("gy_{}", Uuid::now_v7().simple());
                let payload = code.to_auth_start_json(&sid);
                prune_sessions(&self.guangya_sessions, |e| e.created_at);
                self.guangya_sessions.insert(
                    sid,
                    GuangyaAuthSessionEntry {
                        cfg,
                        code,
                        created_at: Instant::now(),
                    },
                );
                Ok(payload)
            }
            _ => Err(HexError::Unsupported(format!(
                "auth flow {flow} is not supported by {}",
                self.kind.id()
            ))),
        }
    }

    async fn poll_auth_flow(&self, _flow: &str, session_id: &str) -> Result<Value> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Err(HexError::InvalidInput("session_id is required".into()));
        }
        match self.kind {
            StorageDriverKind::Alipan => {
                let entry = self
                    .alipan_sessions
                    .get(sid)
                    .map(|e| e.value().clone())
                    .ok_or_else(|| HexError::NotFound("alipan qr session not found".into()))?;
                if entry.created_at.elapsed() > AUTH_SESSION_TTL {
                    self.alipan_sessions.remove(sid);
                    return Err(HexError::NotFound("alipan qr session expired".into()));
                }
                let drv = AlipanDriver::new_with_config(entry.cfg);
                let poll = drv.poll_qr_login(&entry.session).await?;
                if matches!(
                    poll,
                    AlipanQrPoll::Expired { .. }
                        | AlipanQrPoll::Failed { .. }
                        | AlipanQrPoll::Completed { .. }
                ) {
                    self.alipan_sessions.remove(sid);
                }
                Ok(poll.to_auth_status_json(sid))
            }
            StorageDriverKind::Cloud189 => {
                let entry = self
                    .cloud189_sessions
                    .get(sid)
                    .map(|e| e.value().clone())
                    .ok_or_else(|| HexError::NotFound("cloud189 qr session not found".into()))?;
                if entry.created_at.elapsed() > AUTH_SESSION_TTL {
                    self.cloud189_sessions.remove(sid);
                    return Err(HexError::NotFound("cloud189 qr session expired".into()));
                }
                let drv = Cloud189Driver::new_with_config(entry.cfg);
                let poll = drv.poll_qr_login(&entry.session).await?;
                if matches!(
                    poll,
                    Cloud189QrPoll::Expired { .. }
                        | Cloud189QrPoll::Failed { .. }
                        | Cloud189QrPoll::Completed { .. }
                ) {
                    self.cloud189_sessions.remove(sid);
                }
                Ok(poll.to_auth_status_json(sid))
            }
            StorageDriverKind::Guangya => {
                let entry = self
                    .guangya_sessions
                    .get(sid)
                    .map(|e| e.value().clone())
                    .ok_or_else(|| {
                        HexError::NotFound("guangyapan auth session not found".into())
                    })?;
                if entry.created_at.elapsed() > AUTH_SESSION_TTL {
                    self.guangya_sessions.remove(sid);
                    return Err(HexError::NotFound("guangyapan auth session expired".into()));
                }
                let drv = GuangyaDriver::new_with_config(entry.cfg);
                let poll = drv.poll_device_auth(&entry.code.device_code).await?;
                if matches!(
                    poll,
                    GuangyaDeviceAuthPoll::Expired { .. } | GuangyaDeviceAuthPoll::Completed { .. }
                ) {
                    self.guangya_sessions.remove(sid);
                }
                Ok(poll.to_auth_status_json(sid))
            }
            _ => Err(HexError::Unsupported(format!(
                "auth flow is not supported by {}",
                self.kind.id()
            ))),
        }
    }

    async fn execute_instance_action(
        &self,
        id: &str,
        action: &str,
        params: Value,
    ) -> Result<Value> {
        let stored = self.get_stored(id)?;
        let act = action.trim().to_ascii_lowercase();
        let proxy = effective_proxy_from_instance(&stored.cfg);

        match (self.kind, act.as_str()) {
            (_, "space_info") => {
                let sp = stored.driver.space_info().await?;
                Ok(json!({ "ok": true, "data": sp }))
            }
            (_, "list_root") => {
                let list = stored.driver.list_dir("/").await?;
                Ok(json!({ "ok": true, "data": list }))
            }
            (StorageDriverKind::Alipan, "account_info") => {
                let cfg =
                    AlipanConfig::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let info = AlipanDriver::new_with_config(cfg).account_info().await?;
                Ok(json!({ "ok": true, "data": info }))
            }
            (StorageDriverKind::Pan123, "account_info") => {
                let cfg =
                    Pan123Config::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let info = Pan123Driver::new_with_config(cfg).account_info().await?;
                Ok(json!({ "ok": true, "data": info }))
            }
            (StorageDriverKind::Pan123, "offline_download") => {
                let url = params
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                if url.is_empty() {
                    return Err(HexError::InvalidInput("下载链接不能为空".into()));
                }
                let dir_id = params.get("dir_id").and_then(|v| {
                    v.as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                });
                let file_name = params
                    .get("file_name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let cfg =
                    Pan123Config::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let task_id = Pan123Driver::new_with_config(cfg)
                    .offline_download(&url, dir_id.as_deref(), file_name.as_deref())
                    .await?;
                Ok(json!({
                    "ok": true,
                    "message": format!("离线下载任务已提交 (TaskID: {task_id})"),
                    "task_id": task_id.to_string(),
                    "data": { "task_id": task_id },
                }))
            }
            (StorageDriverKind::Pan123, "offline_status") => {
                let task_id = params
                    .get("task_id")
                    .and_then(|v| {
                        v.as_i64()
                            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                    })
                    .unwrap_or(0);
                if task_id <= 0 {
                    return Err(HexError::InvalidInput("请提供有效的数字离线任务 ID".into()));
                }
                let cfg =
                    Pan123Config::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let st = Pan123Driver::new_with_config(cfg)
                    .offline_status(task_id)
                    .await?;
                let status_label = match st.status {
                    2 => "已完成",
                    1 => "失败",
                    3 => "重试中",
                    _ => "进行中",
                };
                Ok(json!({
                    "ok": true,
                    "message": format!("任务 {}：{} ({:.1}%)", st.task_id, status_label, st.process),
                    "task_id": st.task_id.to_string(),
                    "data": {
                        "task_id": st.task_id,
                        "status": st.status,
                        "status_label": status_label,
                        "progress_pct": st.process,
                        "process": st.process,
                    },
                }))
            }
            (StorageDriverKind::Cloud189, "account_info") => {
                let cfg =
                    Cloud189Config::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let info = Cloud189Driver::new_with_config(cfg).account_info().await?;
                Ok(json!({ "ok": true, "data": info }))
            }
            (StorageDriverKind::Guangya, "account_info") => {
                let cfg =
                    GuangyaConfig::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let info = GuangyaDriver::new_with_config(cfg).account_info().await?;
                Ok(json!({ "ok": true, "data": info }))
            }
            (StorageDriverKind::Guangya, "offline_download") => {
                let url = params
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                if url.is_empty() {
                    return Err(HexError::InvalidInput("资源链接不能为空".into()));
                }
                let parent_id = params
                    .get("parent_id")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_owned)
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                    .unwrap_or_default();
                let new_name = params
                    .get("new_name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                let cfg =
                    GuangyaConfig::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let task_id = GuangyaDriver::new_with_config(cfg)
                    .offline_download(&url, &parent_id, &new_name)
                    .await?;
                Ok(json!({
                    "ok": true,
                    "message": format!("光鸭离线任务已提交 (TaskID: {task_id})"),
                    "task_id": task_id,
                    "data": { "task_id": task_id },
                }))
            }
            (StorageDriverKind::Guangya, "offline_tasks" | "list_offline_tasks") => {
                let limit = params
                    .get("limit")
                    .or_else(|| params.get("page_size"))
                    .and_then(|v| {
                        v.as_u64()
                            .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
                    })
                    .unwrap_or(20)
                    .clamp(1, 100) as usize;
                let mut task_ids: Vec<String> = Vec::new();
                if let Some(tid) = params
                    .get("task_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    task_ids.push(tid.to_owned());
                }
                if let Some(arr) = params.get("task_ids").and_then(Value::as_array) {
                    for item in arr {
                        if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                            task_ids.push(s.to_owned());
                        }
                    }
                }
                let cfg =
                    GuangyaConfig::from_plugin_instance(&stored.cfg, Some(self.state_dir.clone()))
                        .with_proxy_fallback(proxy.as_deref());
                let ids_opt = (!task_ids.is_empty()).then_some(task_ids.as_slice());
                let (total, tasks) = GuangyaDriver::new_with_config(cfg)
                    .list_offline_tasks(ids_opt, limit)
                    .await?;
                Ok(json!({
                    "ok": true,
                    "message": format!("共查询到 {} 条光鸭离线任务（总计 {} 条）", tasks.len(), total),
                    "data": { "total": total, "tasks": tasks }
                }))
            }
            (_, other) => Err(HexError::InvalidInput(format!(
                "unsupported action {other} for plugin {}",
                self.kind.id()
            ))),
        }
    }

    fn as_storage(&self) -> Option<&dyn StoragePluginBackend> {
        Some(self)
    }
}

pub async fn run_driver_main(kind: StorageDriverKind) {
    if let Err(err) = hexgate_vfs_sdk::run_plugin_cli(move |state_dir| {
        Arc::new(StorageDriverPlugin::new(kind, state_dir))
    })
    .await
    {
        eprintln!("hexgate-driver-{}: {err}", kind.id());
        std::process::exit(1);
    }
}
