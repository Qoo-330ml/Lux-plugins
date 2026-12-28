//! Core wire DTOs matching Hexgate's `vfs.v1` protocol (`hexgate-server/src/pluginhost/client.rs`).

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginHealth {
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub protocol: String,
    #[serde(default)]
    pub plugin_id: String,
    #[serde(default)]
    pub api_version: String,
    #[serde(default)]
    pub boot_id: String,
    #[serde(default)]
    pub instances: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginEntry {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub parent_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub is_dir: bool,
    #[serde(default)]
    pub mod_time: i64,
    #[serde(default)]
    pub create_time: i64,
    #[serde(default)]
    pub hash: String,
    #[serde(default, rename = "ref")]
    pub entry_ref: String,
    #[serde(default)]
    pub thumb_url: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginSpaceInfo {
    #[serde(default)]
    pub total_size: i64,
    #[serde(default)]
    pub used_size: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginStreamRequest {
    #[serde(default)]
    pub instance_id: String,
    #[serde(default, rename = "ref")]
    pub entry_ref: String,
    #[serde(default)]
    pub pick_code: String,
    #[serde(default)]
    pub user_agent: String,
    #[serde(default)]
    pub client_ip: String,
    #[serde(default)]
    pub user_key: String,
    #[serde(default)]
    pub force_refresh: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginStreamResolution {
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub file_name: String,
    #[serde(default)]
    pub file_size: i64,
    #[serde(default, rename = "ref")]
    pub entry_ref: String,
    #[serde(default)]
    pub header: HashMap<String, Vec<String>>,
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub insecure_tls: bool,
    #[serde(default)]
    pub cache_ttl_sec: i32,
    #[serde(default)]
    pub lease_id: String,
    #[serde(default)]
    pub account: String,
    #[serde(default)]
    pub driver_type: String,
    #[serde(default)]
    pub cache_hit: bool,
    #[serde(default)]
    pub trace: String,
    #[serde(default)]
    pub disabled_instances: Vec<String>,
}
