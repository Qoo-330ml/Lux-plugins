//! Shared `vfs.v1` resource source backends for the 4 non-core Hexgate source plugins:
//! `pansou`, `dian115`, `anime`, and `pt`.

pub mod dian115_manage;

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use hexgate_core::config::PluginInstanceConfig;
use hexgate_core::{HexError, Result};
use hexgate_sources::anime::{AnimeRssConfig, AnimeRssSource, AnimeSite};
use hexgate_sources::pansou::{PanSouConfig, PanSouSource};
use hexgate_sources::pt::{PtSource, PtSourceConfig, PtTorznabSource};
use hexgate_sources::ptcatalog::builtin_presets;
use hexgate_sources::{ResourceSource, SourceDiagnoseResult, SourceItem, SourcePayload};
use hexgate_vfs_sdk::sources_ext::{
    PluginSourceDetailRequest, PluginSourceFeedRequest, PluginSourceItemsResponse,
    PluginSourcePayloadRequest, PluginSourceSearchRequest, SourcePluginBackend,
};
use hexgate_vfs_sdk::{
    HEXGATE_EDITION_TAG, PluginBackend, VFS_API_VERSION, catalog_plugin_version,
    effective_proxy_from_instance, extra_bool, extra_str, extra_u64, extra_vec_str,
    instance_not_configured, parse_instance_config,
};
use serde_json::{Value, json};

use crate::dian115_manage::ManagedDian115Source;

const DIAN115_UI_HTML: &[u8] = include_bytes!("../assets/dian115_ui.html");

#[derive(Clone, Copy)]
pub enum SourceKind {
    PanSou,
    Dian115,
    Anime,
    Pt,
}

impl SourceKind {
    pub fn id(self) -> &'static str {
        match self {
            Self::PanSou => "pansou",
            Self::Dian115 => "dian115",
            Self::Anime => "anime",
            Self::Pt => "pt",
        }
    }

    pub fn manifest(self) -> Value {
        let ver = catalog_plugin_version(self.id());
        match self {
            Self::PanSou => json!({
                "id": "pansou",
                "category": "source",
                "display_name": "PanSou 多网盘聚合源",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "PanSou 聚合网盘搜索源（支持 115 / 夸克 / 阿里 / 天翼等云盘筛选与被动 Feed）",
                "capabilities": ["source_search", "source_feed", "source_diagnose", "source_cloud_share"],
                "default_policy": { "api_qps": 1, "min_interval_sec": 1.5, "jitter_ratio": 0.2, "max_concurrent": 2 },
                "auth_flows": [],
                "actions": [
                    { "id": "diagnose", "title": "连通性诊断", "description": "检测 PanSou 服务健康状态与搜索返回样本" }
                ],
                "config_schema": {
                    "fields": [
                        { "key": "base_url", "label": "PanSou 服务地址", "type": "url", "required": true, "placeholder": "http://127.0.0.1:8888" },
                        { "key": "token", "label": "API Token（可选）", "type": "password", "secret": true, "placeholder": "Bearer Token 或 X-API-Key" },
                        { "key": "cloud_types", "label": "网盘类型过滤（可选）", "type": "text", "placeholder": "115,quark,123,aliyun,baidu,magnet" },
                        { "key": "feed_keywords", "label": "被动 Feed 关键词（可选）", "type": "text", "placeholder": "4K,HDR,杜比视界" },
                        { "key": "proxy_url", "label": "独立代理地址（可选，留空遵循「使用系统代理」开关）", "type": "text" },
                        { "key": "timeout_sec", "label": "请求超时（秒）", "type": "number", "default": 20 }
                    ]
                }
            }),
            Self::Dian115 => json!({
                "id": "dian115",
                "category": "source",
                "display_name": "颠影（MADREEL）115 影视库",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "点115 / MADREEL 协议源（支持多账号小卡片弹窗登录、自动负载均衡、Turnstile、积分预算护栏、大包/公开合集与专属 Web UI 面板）",
                "capabilities": ["source_search", "source_payload", "source_diagnose", "source_cloud_share", "source_tmdb_indexed"],
                "default_policy": { "api_qps": 0.8, "min_interval_sec": 1.0, "jitter_ratio": 0.2, "max_concurrent": 2 },
                "scheduled_actions": [
                    {
                        "id": "daily_signin",
                        "action_id": "daily_signin",
                        "title": "自动签到",
                        "default_cron": "5 8 * * *",
                        "enable_extra_key": "auto_signin",
                        "mode_extra_key": "signin_mode",
                        "catchup_after_hour": 8
                    }
                ],
                "ui_entry": {
                    "enabled": true,
                    "title": "颠影资源与权益",
                    "description": "多账号小卡片与弹窗登录、积分与解锁额度看板、大包专区搜索与解锁投递、公开片单浏览与一键订阅",
                    "entry_path": "index.html",
                    "width": "1060px",
                    "height": 720,
                    "permissions": ["action", "dispatch_source", "read_subscriptions", "read_search_meta", "create_subscription"]
                },
                "auth_flows": [],
                "actions": [
                    { "id": "add_account", "title": "添加 / 登录颠影账号", "description": "通过弹窗填写邮箱与密码（或 portal_token）验证并保存颠影账号到多账号卡片列表" },
                    { "id": "remove_account", "title": "移除颠影账号", "description": "从账号列表移除指定颠影账号并清理其本地登录态缓存" },
                    { "id": "checkin", "title": "立即签到", "description": "调用颠影每日签到接口获取积分" },
                    { "id": "daily_signin", "title": "每日签到（兼容别名）", "description": "执行颠影每日签到获取积分" },
                    { "id": "account_info", "title": "查询账号与积分", "description": "查询所有颠影账号积分、每日解锁额度、VIP 状态与本地解锁缓存统计" },
                    { "id": "account_status", "title": "查询账号状态（兼容别名）", "description": "查询所有颠影账号积分、解锁额度与健康状态" },
                    { "id": "entitlements", "title": "刷新每日解锁额度", "description": "同步所有颠影账号的今日普通解锁与大包解锁剩余额度" },
                    { "id": "list_big_packages", "title": "浏览大包专区", "description": "检索与筛选颠影大包专区资源" },
                    { "id": "big_package_detail", "title": "查看大包详情", "description": "获取指定大包资源的详情与可解锁分享版本" },
                    { "id": "list_collections", "title": "浏览公开片单", "description": "检索与筛选颠影公开片单" },
                    { "id": "collection_detail", "title": "查看片单详情", "description": "获取片单元数据、条目列表与去重后的可订阅 TMDB 影视清单" },
                    { "id": "unlock_share", "title": "手动解锁单个分享", "description": "使用多账号负载均衡手动解锁指定 share_id" },
                    { "id": "unlock_resource", "title": "手动解锁资源（兼容别名）", "description": "使用多账号负载均衡手动解锁指定 share_id / resource_id" },
                    { "id": "relogin", "title": "刷新账号登录态", "description": "使用已保存的邮箱与密码重新登录颠影并刷新 portal_token" },
                    { "id": "test_turnstile", "title": "测试 Turnstile 求解", "description": "按当前站点策略调用 Turnstile 求解服务生成一次登录 token" },
                    { "id": "clear_unlock_cache", "title": "清理本地解锁缓存", "description": "清空本地已解锁链接缓存" },
                    { "id": "diagnose", "title": "连通性诊断", "description": "检测颠影站点与账号可用性" }
                ],
                "config_schema": {
                    "fields": [
                        { "key": "base_url", "label": "站点地址", "type": "url", "default": "https://m.dian115.com", "help": "可在上方「已登录账号」卡片区点击「+ 添加账号」弹窗登录一个或多个颠影账号，也可在「颠影资源与权益」面板中管理" },
                        { "key": "auto_unlock_paid", "label": "订阅自动消耗积分解锁", "type": "boolean", "default": false },
                        { "key": "daily_point_budget", "label": "每日自动解锁积分预算", "type": "number", "default": 30 },
                        { "key": "auto_signin", "label": "每日自动签到", "type": "boolean", "default": false },
                        { "key": "signin_mode", "label": "签到模式", "type": "select", "default": "normal", "options": ["normal", "lucky"] },
                        { "key": "turnstile_solver_url", "label": "Turnstile 求解服务地址（可选）", "type": "url", "advanced": true },
                        { "key": "turnstile_solver_key", "label": "Turnstile 求解服务 Key（可选）", "type": "password", "secret": true, "advanced": true }
                    ]
                }
            }),
            Self::Anime => json!({
                "id": "anime",
                "category": "source",
                "display_name": "动漫 / 公开 BT 源",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "蜜柑计划 / Nyaa / 动漫花园番剧 RSS 订阅与磁力检索",
                "capabilities": ["source_search", "source_feed", "source_payload", "source_diagnose", "source_torrent"],
                "default_policy": { "api_qps": 1.0, "min_interval_sec": 1.5, "jitter_ratio": 0.2, "max_concurrent": 2 },
                "auth_flows": [],
                "actions": [
                    { "id": "diagnose", "title": "连通性诊断", "description": "检测站点 RSS 与搜索可用性" }
                ],
                "config_schema": {
                    "fields": [
                        { "key": "site", "label": "站点预设", "type": "select", "required": true, "default": "mikan", "options": ["mikan", "nyaa", "dmhy"] },
                        { "key": "base_url", "label": "站点地址 / 镜像域名（可选）", "type": "url" },
                        { "key": "custom_rss_url", "label": "自定义 RSS 订阅链接（可选）", "type": "url" },
                        { "key": "subgroups", "label": "字幕组 / 发布组白名单（可选）", "type": "text" },
                        { "key": "exclude_keywords", "label": "排除关键词（可选）", "type": "text" },
                        { "key": "nyaa_category", "label": "Nyaa 分类代码（仅 Nyaa 生效）", "type": "text", "default": "1_0" },
                        { "key": "nyaa_filter", "label": "Nyaa 过滤模式（仅 Nyaa 生效）", "type": "select", "default": "0", "options": ["0", "1", "2"] },
                        { "key": "proxy_url", "label": "独立代理地址（可选，留空遵循「使用系统代理」开关）", "type": "text" }
                    ]
                }
            }),
            Self::Pt => json!({
                "id": "pt",
                "category": "source",
                "display_name": "声明式 PT 站点引擎",
                "version": ver,
                "api_version": VFS_API_VERSION,
                "compatibleEditions": [HEXGATE_EDITION_TAG],
                "description": "内置 28 个中文 PT 站点 + NexusPHP / M-Team API / Torznab / 自定义适配包",
                "capabilities": ["source_search", "source_feed", "source_detail", "source_payload", "source_diagnose", "source_torrent"],
                "default_policy": { "api_qps": 0.33, "min_interval_sec": 3.0, "jitter_ratio": 0.25, "max_concurrent": 1 },
                "auth_flows": [],
                "actions": [
                    { "id": "list_site_catalog", "title": "列出内置与自定义 PT 站点目录", "description": "返回内置站点预设与自定义适配包合并后的站点清单" },
                    { "id": "discover_rss", "title": "自动提取 Passkey 并生成 RSS 链接", "description": "使用当前站点 Cookie 从 usercp.php 自动提取 passkey 并生成标准 torrentrss.php 链接" },
                    { "id": "discover_passkey", "title": "提取 Passkey（兼容别名）", "description": "discover_rss 的兼容别名，提取 Passkey 与自动 RSS 链接" },
                    { "id": "keepalive", "title": "执行网页保活与登录态检测", "description": "Cookie 型站点低频访问首页刷新活跃时间并检测 Cookie 是否失效" },
                    { "id": "checkin", "title": "执行标准 NexusPHP 站点签到", "description": "仅对声明支持无验证码签到的站点执行每日 attendance 签到" },
                    { "id": "fetch_rss", "title": "抓取并解析站点 RSS", "description": "按配置或指定 RSS 链接实时解析最新种子" },
                    { "id": "diagnose", "title": "连通性诊断", "description": "检测 PT 站点登录态、搜索与 RSS 可用性" }
                ],
                "config_schema": {
                    "fields": [
                        { "key": "site_id", "label": "站点标识（如 hdsky / mteam）", "type": "text", "required": true, "placeholder": "hdsky" },
                        { "key": "driver", "label": "站点驱动类型", "type": "select", "default": "nexusphp", "options": ["nexusphp", "mteam_api", "torznab", "custom_script"] },
                        { "key": "base_url", "label": "站点 Web 地址（内置站可留空）", "type": "url" },
                        { "key": "api_url", "label": "API 基地址（API 站必填）", "type": "url" },
                        { "key": "token", "label": "Cookie / API Key", "type": "password", "secret": true },
                        { "key": "passkey", "label": "下载 / RSS Passkey（可选）", "type": "password", "secret": true },
                        { "key": "rss_url", "label": "自定义 RSS 订阅链接（可选）", "type": "url" },
                        { "key": "feed_mode", "label": "被动巡检（Feed）模式", "type": "select", "default": "auto", "options": ["auto", "rss_only", "web_only"] },
                        { "key": "auto_confirm_announcement", "label": "自动确认站点强制公告", "type": "boolean", "default": true },
                        { "key": "keepalive_enabled", "label": "开启低频网页保活", "type": "boolean", "default": true },
                        { "key": "auto_checkin", "label": "开启每日自动签到（仅标准 NexusPHP）", "type": "boolean", "default": false },
                        { "key": "user_agent", "label": "User-Agent", "type": "text" },
                        { "key": "site_config_yaml", "label": "自定义站点 YAML 覆盖（可选）", "type": "textarea" }
                    ]
                }
            }),
        }
    }
}

#[derive(Clone)]
enum LiveSource {
    PanSou(Arc<PanSouSource>),
    Dian115(Arc<ManagedDian115Source>),
    Anime(Arc<AnimeRssSource>),
    Pt(Arc<PtSource>),
    PtTorznab(Arc<PtTorznabSource>),
}

impl LiveSource {
    fn as_resource_source(&self) -> &dyn ResourceSource {
        match self {
            Self::PanSou(s) => s.as_ref(),
            Self::Dian115(s) => s.as_ref(),
            Self::Anime(s) => s.as_ref(),
            Self::Pt(s) => s.as_ref(),
            Self::PtTorznab(s) => s.as_ref(),
        }
    }
}

pub struct ResourceSourcePlugin {
    kind: SourceKind,
    state_dir: PathBuf,
    instances: DashMap<String, LiveSource>,
}

impl ResourceSourcePlugin {
    pub fn new(kind: SourceKind, state_dir: PathBuf) -> Self {
        Self {
            kind,
            state_dir,
            instances: DashMap::new(),
        }
    }

    fn build_source(&self, id: &str, cfg: &PluginInstanceConfig) -> Result<LiveSource> {
        let proxy_opt = effective_proxy_from_instance(cfg);
        let proxy_str = proxy_opt.clone().unwrap_or_default();

        match self.kind {
            SourceKind::PanSou => {
                if cfg.base_url.trim().is_empty() {
                    return Err(HexError::InvalidInput(
                        "pansou requires non-empty base_url".into(),
                    ));
                }
                let src = PanSouSource::from_config(PanSouConfig {
                    id: id.to_owned(),
                    base_url: cfg.base_url.clone(),
                    token: cfg.token.clone(),
                    cloud_types: extra_vec_str(cfg, "cloud_types"),
                    feed_keywords: extra_vec_str(cfg, "feed_keywords"),
                    proxy_url: proxy_str,
                    insecure_tls: cfg.insecure_tls,
                    timeout_sec: extra_u64(cfg, "timeout_sec", 20),
                })?;
                Ok(LiveSource::PanSou(Arc::new(src)))
            }
            SourceKind::Dian115 => {
                let src = ManagedDian115Source::from_plugin_instance(
                    cfg,
                    proxy_opt.as_deref(),
                    Some(self.state_dir.clone()),
                )?;
                Ok(LiveSource::Dian115(Arc::new(src)))
            }
            SourceKind::Anime => {
                let site_hint = {
                    let s = extra_str(cfg, "site");
                    if !s.is_empty() {
                        s
                    } else if cfg.base_url.to_ascii_lowercase().contains("nyaa") {
                        "nyaa".to_owned()
                    } else if cfg.base_url.to_ascii_lowercase().contains("dmhy") {
                        "dmhy".to_owned()
                    } else {
                        "mikan".to_owned()
                    }
                };
                let src = AnimeRssSource::from_config(AnimeRssConfig {
                    id: id.to_owned(),
                    site: AnimeSite::parse_str(&site_hint),
                    base_url: cfg.base_url.clone(),
                    custom_rss_url: extra_str(cfg, "custom_rss_url"),
                    subgroups: extra_vec_str(cfg, "subgroups"),
                    exclude_keywords: extra_vec_str(cfg, "exclude_keywords"),
                    nyaa_category: extra_str(cfg, "nyaa_category"),
                    nyaa_filter: extra_str(cfg, "nyaa_filter"),
                    proxy_url: proxy_str,
                    insecure_tls: cfg.insecure_tls,
                    timeout_sec: extra_u64(cfg, "timeout_sec", 20),
                })?;
                Ok(LiveSource::Anime(Arc::new(src)))
            }
            SourceKind::Pt => {
                let token = cfg.token.trim().to_owned();
                let cookie = extra_str(cfg, "cookie");
                let api_key = extra_str(cfg, "api_key");
                let auth_type = extra_str(cfg, "auth_type");
                let driver_hint = extra_str(cfg, "driver");
                let site_id = {
                    let s = extra_str(cfg, "site_id");
                    if !s.is_empty() { s } else { id.to_owned() }
                };
                let pt_cfg = PtSourceConfig {
                    id: id.to_owned(),
                    site_id,
                    driver: driver_hint,
                    auth_type,
                    base_url: cfg.base_url.clone(),
                    api_url: extra_str(cfg, "api_url"),
                    token: token.clone(),
                    cookie: cookie.clone(),
                    api_key: api_key.clone(),
                    passkey: extra_str(cfg, "passkey"),
                    rss_url: extra_str(cfg, "rss_url"),
                    feed_mode: extra_str(cfg, "feed_mode"),
                    auto_confirm_announcement: extra_bool(cfg, "auto_confirm_announcement", true),
                    user_agent: extra_str(cfg, "user_agent"),
                    proxy_url: proxy_str,
                    insecure_tls: cfg.insecure_tls,
                    state_dir: Some(self.state_dir.clone()),
                    site_config_yaml: extra_str(cfg, "site_config_yaml"),
                };
                match PtSource::from_config(pt_cfg) {
                    Ok(src) => Ok(LiveSource::Pt(Arc::new(src))),
                    Err(_e) if !cfg.base_url.trim().is_empty() => {
                        let torznab_key = if !api_key.is_empty() { api_key } else { token };
                        Ok(LiveSource::PtTorznab(Arc::new(PtTorznabSource::new(
                            id,
                            &cfg.base_url,
                            torznab_key,
                            cookie,
                        ))))
                    }
                    Err(e) => Err(e),
                }
            }
        }
    }

    fn get_instance(&self, id: &str) -> Result<LiveSource> {
        self.instances
            .get(id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| instance_not_configured(id))
    }

    fn pt_catalog_response() -> Value {
        let presets = builtin_presets();
        let sites: Vec<Value> = presets
            .into_iter()
            .map(|p| {
                json!({
                    "id": p.id,
                    "name": p.name,
                    "driver": p.driver,
                    "auth_type": p.auth_type,
                    "base_url": p.base_url,
                    "api_url": p.api_url,
                    "supports_checkin": p.supports_checkin(),
                    "keepalive_mode": p.keepalive_mode,
                    "builtin": true,
                })
            })
            .collect();
        json!({
            "ok": true,
            "message": format!("共 {} 个内置 PT 站点预设", sites.len()),
            "data": {
                "total": sites.len(),
                "sites": sites,
            }
        })
    }
}

#[async_trait]
impl PluginBackend for ResourceSourcePlugin {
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
        let live = self.build_source(id, &cfg)?;
        self.instances.insert(id.to_owned(), live);
        Ok(())
    }

    async fn delete_instance(&self, id: &str) -> Result<()> {
        self.instances.remove(id);
        Ok(())
    }

    async fn test_instance(&self, id: &str) -> Result<()> {
        let res = self.source_diagnose(id).await?;
        if res.ok {
            Ok(())
        } else {
            let msg = if res.message.trim().is_empty() {
                format!("source {} diagnose failed", self.kind.id())
            } else {
                res.message
            };
            Err(HexError::Upstream {
                code: 502,
                message: msg,
            })
        }
    }

    async fn form_options(&self, _req: Value) -> Result<Value> {
        match self.kind {
            SourceKind::Pt => {
                let options: Vec<Value> = builtin_presets()
                    .into_iter()
                    .map(|p| {
                        json!({
                            "value": p.id,
                            "label": format!("{} ({})", p.name, p.id),
                            "driver": p.driver,
                            "base_url": p.base_url,
                            "api_url": p.api_url,
                            "auth_type": p.auth_type,
                        })
                    })
                    .collect();
                Ok(json!({ "field": "site_id", "options": options }))
            }
            SourceKind::Anime => Ok(json!({
                "field": "site",
                "options": [
                    { "value": "mikan", "label": "蜜柑计划 (Mikan)" },
                    { "value": "nyaa", "label": "Nyaa" },
                    { "value": "dmhy", "label": "动漫花园 (DMHY)" }
                ]
            })),
            SourceKind::Dian115 => Ok(json!({
                "field": "signin_mode",
                "options": [
                    { "value": "normal", "label": "普通签到" },
                    { "value": "lucky", "label": "幸运签到" }
                ]
            })),
            SourceKind::PanSou => Ok(json!({ "options": [] })),
        }
    }

    async fn ui_asset(&self, path: &str) -> Result<(Vec<u8>, &'static str)> {
        let cleaned = path.trim().trim_start_matches('/');
        if (cleaned.is_empty() || cleaned == "index.html")
            && matches!(self.kind, SourceKind::Dian115)
        {
            return Ok((DIAN115_UI_HTML.to_vec(), "text/html; charset=utf-8"));
        }
        Err(HexError::NotFound(format!("ui asset not found: {path}")))
    }

    async fn start_auth_flow(&self, flow: &str, _params: Value) -> Result<Value> {
        Err(HexError::Unsupported(format!(
            "auth flow not supported: {flow}"
        )))
    }

    async fn poll_auth_flow(&self, flow: &str, _session_id: &str) -> Result<Value> {
        Err(HexError::Unsupported(format!(
            "auth flow not supported: {flow}"
        )))
    }

    async fn execute_plugin_action(&self, action: &str, _params: Value) -> Result<Value> {
        match (self.kind, action.trim().to_ascii_lowercase().as_str()) {
            (SourceKind::Pt, "list_site_catalog") => Ok(Self::pt_catalog_response()),
            (_, other) => Err(HexError::Unsupported(format!(
                "unsupported plugin action {other} for {}",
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
        let act = action.trim().to_ascii_lowercase();
        if act == "diagnose" {
            let res = self.source_diagnose(id).await?;
            return Ok(json!({
                "ok": res.ok,
                "message": res.message,
                "data": res,
            }));
        }
        if matches!(self.kind, SourceKind::Pt) && act == "list_site_catalog" {
            return Ok(Self::pt_catalog_response());
        }

        let live = self.get_instance(id)?;
        match live {
            LiveSource::Dian115(src) => {
                let normalized = match act.as_str() {
                    "unlock_resource" => "unlock_share",
                    "account_status" => "account_info",
                    other => other,
                };
                let resp = src.execute_action(normalized, &params).await?;
                Ok(serde_json::to_value(resp).unwrap_or_else(|_| json!({ "ok": true })))
            }
            LiveSource::Pt(src) => {
                let resp = src.execute_action(&act, &params).await?;
                Ok(serde_json::to_value(resp).unwrap_or_else(|_| json!({ "ok": true })))
            }
            _ => Err(HexError::InvalidInput(format!(
                "unsupported instance action {act} for {}",
                self.kind.id()
            ))),
        }
    }

    fn as_source(&self) -> Option<&dyn SourcePluginBackend> {
        Some(self)
    }
}

#[async_trait]
impl SourcePluginBackend for ResourceSourcePlugin {
    async fn source_search(
        &self,
        id: &str,
        req: PluginSourceSearchRequest,
    ) -> Result<PluginSourceItemsResponse> {
        let live = self.get_instance(id)?;
        let limit = if req.limit > 0 {
            Some(req.limit as usize)
        } else {
            None
        };
        let query = req.into_search_query();
        let mut resp = live.as_resource_source().search_rich(&query).await?;
        if let Some(max_items) = limit
            && resp.items.len() > max_items
        {
            resp.items.truncate(max_items);
        }
        Ok(PluginSourceItemsResponse {
            items: resp.items,
            next_cursor: String::new(),
            warnings: resp.warnings,
        })
    }

    async fn source_feed(
        &self,
        id: &str,
        req: PluginSourceFeedRequest,
    ) -> Result<PluginSourceItemsResponse> {
        let live = self.get_instance(id)?;
        let limit = if req.limit > 0 {
            req.limit as usize
        } else {
            50
        };
        let resp = live
            .as_resource_source()
            .fetch_feed(req.since_unix, limit)
            .await?;
        Ok(PluginSourceItemsResponse {
            items: resp.items,
            next_cursor: String::new(),
            warnings: resp.warnings,
        })
    }

    async fn source_detail(
        &self,
        id: &str,
        req: PluginSourceDetailRequest,
    ) -> Result<Option<SourceItem>> {
        let live = self.get_instance(id)?;
        match live {
            LiveSource::Pt(src) => {
                let item = src.fetch_detail(&req.external_id, &req.detail_url).await?;
                Ok(Some(item))
            }
            _ => Err(HexError::Unsupported(format!(
                "source {} does not support source/detail",
                self.kind.id()
            ))),
        }
    }

    async fn source_payload(
        &self,
        id: &str,
        req: PluginSourcePayloadRequest,
    ) -> Result<SourcePayload> {
        let live = self.get_instance(id)?;
        match live {
            LiveSource::Dian115(src) => {
                src.fetch_payload(&req.external_id, req.allow_paid_unlock)
                    .await
            }
            LiveSource::Anime(src) => src.fetch_torrent_payload(&req.download_url).await,
            LiveSource::Pt(src) => {
                src.fetch_torrent_payload(&req.download_url, &req.external_id)
                    .await
            }
            _ => Err(HexError::Unsupported(format!(
                "source {} does not support source/payload",
                self.kind.id()
            ))),
        }
    }

    async fn source_diagnose(&self, id: &str) -> Result<SourceDiagnoseResult> {
        let live = self.get_instance(id)?;
        live.as_resource_source().diagnose().await
    }
}

pub async fn run_source_main(kind: SourceKind) {
    if let Err(err) = hexgate_vfs_sdk::run_plugin_cli(move |state_dir| {
        Arc::new(ResourceSourcePlugin::new(kind, state_dir))
    })
    .await
    {
        eprintln!("hexgate-source-{}: {err}", kind.id());
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dian115_manifest_removes_inline_credential_fields_and_declares_popup_actions() {
        let plugin = ResourceSourcePlugin::new(SourceKind::Dian115, PathBuf::from("/tmp"));
        let manifest = plugin.manifest();
        assert_eq!(manifest["ui_entry"]["enabled"], json!(true));

        let fields = manifest["config_schema"]["fields"].as_array().unwrap();
        for forbidden in ["username", "password", "token", "accounts"] {
            assert!(
                !fields.iter().any(|f| f["key"] == json!(forbidden)),
                "dian115 config_schema must not expose inline field `{forbidden}`"
            );
        }

        let actions = manifest["actions"].as_array().unwrap();
        assert!(actions.iter().any(|a| a["id"] == json!("add_account")));
        assert!(actions.iter().any(|a| a["id"] == json!("remove_account")));

        let (bytes, content_type) = plugin.ui_asset("index.html").await.unwrap();
        assert_eq!(content_type, "text/html; charset=utf-8");
        let html = String::from_utf8(bytes).unwrap();
        assert!(html.contains("add_account"));
        assert!(html.contains("remove_account"));
        assert!(html.contains("acc-grid"));
    }
}
