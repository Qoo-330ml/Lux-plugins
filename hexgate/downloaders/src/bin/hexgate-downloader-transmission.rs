//! Pure-Rust `vfs.v1` Transmission downloader plugin for Hexgate-merged Lux.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use hexgate_core::{HexError, Result};
use hexgate_sources::DownloaderClient;
use hexgate_sources::downloaders::{DownloaderLimits, TransmissionClient};
use hexgate_vfs_sdk::sources_ext::{
    DownloaderPluginBackend, PluginDownloaderGetRequest, PluginDownloaderListRequest,
    PluginDownloaderListResponse, PluginDownloaderStatusResponse, PluginDownloaderSubmitRequest,
    PluginDownloaderSubmitResponse, PluginDownloaderTask, dispatch_downloader_action,
    dispatch_downloader_submit,
};
use hexgate_vfs_sdk::{
    HEXGATE_EDITION_TAG, PluginBackend, VFS_API_VERSION, catalog_plugin_version,
    effective_proxy_from_instance, extra_str, instance_not_configured, parse_instance_config,
};
use serde_json::{Value, json};

struct TransmissionPlugin {
    instances: DashMap<String, Arc<dyn DownloaderClient>>,
}

impl TransmissionPlugin {
    fn new() -> Self {
        Self {
            instances: DashMap::new(),
        }
    }

    fn get_client(&self, id: &str) -> Result<Arc<dyn DownloaderClient>> {
        self.instances
            .get(id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| instance_not_configured(id))
    }
}

#[async_trait]
impl PluginBackend for TransmissionPlugin {
    fn plugin_id(&self) -> &str {
        "transmission"
    }

    fn manifest(&self) -> Value {
        let ver = catalog_plugin_version(self.plugin_id());
        json!({
            "id": "transmission",
            "category": "downloader",
            "display_name": "Transmission 下载器",
            "version": ver,
            "api_version": VFS_API_VERSION,
            "compatibleEditions": [HEXGATE_EDITION_TAG],
            "description": "Transmission JSON-RPC 客户端（全任务控制、限速、种子上传与路径自动探测）",
            "capabilities": [
                "download_submit",
                "download_query",
                "download_delete",
                "download_file_select",
                "download_move",
                "download_limits"
            ],
            "default_policy": { "api_qps": 5.0, "max_concurrent": 4 },
            "auth_flows": [],
            "actions": [
                { "id": "status", "title": "查询下载器状态", "description": "获取 Transmission 版本与可用磁盘空间" },
                { "id": "get_limits", "title": "查询限速配置", "description": "获取当前全局上传/下载限速" }
            ],
            "config_schema": {
                "fields": [
                    { "key": "base_url", "label": "RPC 地址", "type": "url", "required": true, "placeholder": "http://127.0.0.1:9091/transmission/rpc" },
                    { "key": "username", "label": "用户名", "type": "text", "placeholder": "transmission" },
                    { "key": "password", "label": "密码", "type": "password", "secret": true },
                    { "key": "default_save_path", "label": "默认下载目录（TR 视角）", "type": "text", "placeholder": "/downloads/hexgate" },
                    { "key": "local_save_path", "label": "本机对应路径（同路径留空）", "type": "text" }
                ]
            }
        })
    }

    fn instance_count(&self) -> usize {
        self.instances.len()
    }

    async fn upsert_instance(&self, id: &str, cfg_json: Value) -> Result<()> {
        let cfg = parse_instance_config(id, "transmission", cfg_json)?;
        if cfg.base_url.trim().is_empty() {
            return Err(HexError::InvalidInput(
                "transmission requires non-empty base_url".into(),
            ));
        }
        let default_save_path = extra_str(&cfg, "default_save_path");
        let proxy = effective_proxy_from_instance(&cfg);
        let client: Arc<dyn DownloaderClient> = Arc::new(
            TransmissionClient::new(id, &cfg.base_url, &cfg.username, &cfg.password)
                .with_defaults(default_save_path, cfg.insecure_tls)
                .with_proxy(proxy.as_deref()),
        );
        self.instances.insert(id.to_owned(), client);
        Ok(())
    }

    async fn delete_instance(&self, id: &str) -> Result<()> {
        self.instances.remove(id);
        Ok(())
    }

    async fn test_instance(&self, id: &str) -> Result<()> {
        let st = self.downloader_status(id).await?;
        if st.ok {
            Ok(())
        } else {
            let msg = if st.message.trim().is_empty() {
                "transmission status check failed".to_owned()
            } else {
                st.message
            };
            Err(HexError::Upstream {
                code: 502,
                message: msg,
            })
        }
    }

    async fn execute_instance_action(
        &self,
        id: &str,
        action: &str,
        _params: Value,
    ) -> Result<Value> {
        match action.trim().to_ascii_lowercase().as_str() {
            "status" => {
                let st = self.downloader_status(id).await?;
                Ok(json!({
                    "ok": st.ok,
                    "message": st.message,
                    "data": st,
                }))
            }
            "get_limits" => {
                let limits = self.downloader_limits_get(id).await?;
                Ok(json!({
                    "ok": true,
                    "message": "已获取 Transmission 全局限速配置",
                    "data": limits,
                }))
            }
            other => Err(HexError::InvalidInput(format!(
                "unsupported action {other} for transmission"
            ))),
        }
    }

    fn as_downloader(&self) -> Option<&dyn DownloaderPluginBackend> {
        Some(self)
    }
}

#[async_trait]
impl DownloaderPluginBackend for TransmissionPlugin {
    async fn downloader_status(&self, id: &str) -> Result<PluginDownloaderStatusResponse> {
        let dl = self.get_client(id)?;
        let st = dl.get_version_and_free_space().await?;
        Ok(PluginDownloaderStatusResponse {
            ok: st.ok,
            version: st.version,
            free_space_bytes: st.free_space_bytes,
            default_save_path: st.default_save_path,
            message: st.message,
        })
    }

    async fn downloader_limits_get(&self, id: &str) -> Result<DownloaderLimits> {
        let dl = self.get_client(id)?;
        dl.get_limits().await
    }

    async fn downloader_limits_set(
        &self,
        id: &str,
        limits: DownloaderLimits,
    ) -> Result<DownloaderLimits> {
        let dl = self.get_client(id)?;
        dl.set_limits(&limits).await
    }

    async fn downloader_submit(
        &self,
        id: &str,
        req: PluginDownloaderSubmitRequest,
    ) -> Result<PluginDownloaderSubmitResponse> {
        let dl = self.get_client(id)?;
        dispatch_downloader_submit(&dl, req).await
    }

    async fn downloader_get(
        &self,
        id: &str,
        req: PluginDownloaderGetRequest,
    ) -> Result<Option<PluginDownloaderTask>> {
        let dl = self.get_client(id)?;
        let task = dl
            .get_task_detail(
                &req.info_hash,
                req.include_files,
                req.include_trackers,
                req.include_peers,
            )
            .await?;
        Ok(task.map(PluginDownloaderTask::from))
    }

    async fn downloader_list(
        &self,
        id: &str,
        req: PluginDownloaderListRequest,
    ) -> Result<PluginDownloaderListResponse> {
        let dl = self.get_client(id)?;
        let raw_tasks = dl.list_tasks().await?;
        let wanted_hashes: HashSet<String> = req
            .hashes
            .iter()
            .map(|h| h.trim().to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
        let wanted_category = req.category.trim().to_ascii_lowercase();
        let wanted_tags: Vec<String> = req
            .tags
            .iter()
            .map(|t| t.trim().to_ascii_lowercase())
            .filter(|t| !t.is_empty())
            .collect();

        let tasks: Vec<PluginDownloaderTask> = raw_tasks
            .into_iter()
            .map(PluginDownloaderTask::from)
            .filter(|t| {
                if !wanted_hashes.is_empty()
                    && !wanted_hashes.contains(&t.info_hash.to_ascii_lowercase())
                {
                    return false;
                }
                if !wanted_category.is_empty()
                    && t.category.trim().to_ascii_lowercase() != wanted_category
                {
                    return false;
                }
                if !wanted_tags.is_empty() {
                    let task_tags: HashSet<String> = t
                        .tags
                        .iter()
                        .map(|tag| tag.trim().to_ascii_lowercase())
                        .collect();
                    if !wanted_tags.iter().all(|wt| task_tags.contains(wt)) {
                        return false;
                    }
                }
                true
            })
            .collect();

        Ok(PluginDownloaderListResponse { tasks })
    }

    async fn downloader_action(&self, id: &str, endpoint: &str, payload: Value) -> Result<Value> {
        let dl = self.get_client(id)?;
        dispatch_downloader_action(&dl, endpoint, payload).await
    }
}

#[tokio::main]
async fn main() {
    if let Err(err) =
        hexgate_vfs_sdk::run_plugin_cli(move |_state_dir| Arc::new(TransmissionPlugin::new())).await
    {
        eprintln!("hexgate-downloader-transmission: {err}");
        std::process::exit(1);
    }
}
