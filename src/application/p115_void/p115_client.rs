//! 115 cloud share & transfer HTTP client for `org.lux.p115-void`.
//!
//! Strictly handles:
//! - Parsing 115 share links (`115.com`, `115cdn.com`, `anxia.com`) and access codes
//! - Recursive share snapshot browsing (`share/snap`) with depth/page/dir guards
//! - Single-file transfer (`share/receive`) into an isolated temporary directory
//! - Listing temporary directory entries to obtain `fid` / `pick_code`
//! - Resolving UA-bound CDN direct download URLs (`proapi/app/chrome/downurl` + M115 crypto)
//! - Temporary file deletion (`rb/delete`) and optional recycle bin cleanup (`rb/clean`)
//! - Never logs cookies, tokens, or complete external download URLs.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use regex::Regex;
use reqwest::header::{COOKIE, HeaderMap, HeaderValue, REFERER, USER_AGENT};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    host_client::{
        HostGateway, HostP115CleanRecycleBinRequest, HostP115CreateDirRequest,
        HostP115DeleteFilesRequest, HostP115GetAccountProfileRequest,
        HostP115ListDirEntriesRequest, HostP115ListDirFilesRequest,
        HostP115ListDirRecursiveRequest, HostP115ListShareRecursiveRequest,
        HostP115ResolveDownloadUrlRequest, HostP115ShareReceiveRequest, HostP115ShareSendRequest,
    },
    m115,
};

pub const UA_115_DISK: &str = "Mozilla/5.0 115disk/30.5.1";
pub const UA_DEFAULT_PLAYER: &str = "Mozilla/5.0";

pub const API_USER_INFO: &str = "https://my.115.com/?ct=ajax&ac=nav";
pub const API_SHARE_SNAP: &str = "https://115cdn.com/webapi/share/snap";
pub const API_SHARE_RECEIVE: &str = "https://webapi.115.com/share/receive";
pub const API_SHARE_SEND: &str = "https://webapi.115.com/share/send";
pub const API_FILE_LIST: &str = "https://webapi.115.com/files";
pub const API_DIR_ADD: &str = "https://webapi.115.com/files/add";
pub const API_FILE_DELETE: &str = "https://webapi.115.com/rb/delete";
pub const API_RECYCLE_CLEAN: &str = "https://webapi.115.com/rb/clean";
pub const API_DOWNLOAD_GET_URL: &str = "https://proapi.115.com/app/chrome/downurl";

#[derive(Clone, Debug)]
pub struct P115Endpoints {
    pub user_info: String,
    pub share_snap: String,
    pub share_receive: String,
    pub share_send: String,
    pub file_list: String,
    pub dir_add: String,
    pub file_delete: String,
    pub recycle_clean: String,
    pub download_get_url: String,
}

impl Default for P115Endpoints {
    fn default() -> Self {
        Self {
            user_info: API_USER_INFO.to_owned(),
            share_snap: API_SHARE_SNAP.to_owned(),
            share_receive: API_SHARE_RECEIVE.to_owned(),
            share_send: API_SHARE_SEND.to_owned(),
            file_list: API_FILE_LIST.to_owned(),
            dir_add: API_DIR_ADD.to_owned(),
            file_delete: API_FILE_DELETE.to_owned(),
            recycle_clean: API_RECYCLE_CLEAN.to_owned(),
            download_get_url: API_DOWNLOAD_GET_URL.to_owned(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareSendResult {
    pub share_code: String,
    pub receive_code: String,
    pub share_url: String,
    pub share_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedShareLink {
    pub share_code: String,
    pub receive_code: String,
    pub normalized_url: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProfile {
    pub user_id: String,
    pub user_name: String,
    pub is_vip: bool,
    pub level_name: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareFileEntry {
    pub file_id: String,
    pub name: String,
    pub rel_dir: String,
    pub rel_path: String,
    pub size: u64,
    pub sha1: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareBrowseResult {
    pub share_code: String,
    pub receive_code: String,
    pub share_title: String,
    pub files: Vec<ShareFileEntry>,
    pub truncated: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveFileEntry {
    pub fid: String,
    pub cid: String,
    pub name: String,
    pub size: u64,
    pub pick_code: String,
    pub sha1: String,
    pub is_dir: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveDirPage {
    pub entries: Vec<DriveFileEntry>,
    pub total: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveTreeFileEntry {
    pub file_id: String,
    pub parent_cid: String,
    pub pick_code: String,
    pub name: String,
    pub rel_dir: String,
    pub rel_path: String,
    pub size: u64,
    pub sha1: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveTreeResult {
    pub files: Vec<DriveTreeFileEntry>,
    pub truncated: bool,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum P115Error {
    #[error("参数错误: {0}")]
    InvalidInput(String),
    #[error("115 Cookie 未配置或缺少必需字段 (UID / CID / SEID)")]
    InvalidCookie,
    #[error("115 登录态已失效或无权限: {0}")]
    AuthFailed(String),
    #[error("115 请求触发风控或限流: {0}")]
    RiskOrRateLimit(String),
    #[error("分享内容不可用或存在违规限制: {0}")]
    ShareUnavailable(String),
    #[error("未找到目标文件或目录: {0}")]
    NotFound(String),
    #[error("115 接口返回错误 (code={code}): {message}")]
    Upstream { code: i64, message: String },
    #[error("网络请求失败: {0}")]
    Network(String),
    #[error("响应解析或解密失败: {0}")]
    Decode(String),
}

impl P115Error {
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound(_))
    }

    pub fn is_auth_or_risk(&self) -> bool {
        matches!(self, Self::AuthFailed(_) | Self::RiskOrRateLimit(_))
    }
}

/// Validates and normalizes a raw 115 cookie string into `UID=...; CID=...; SEID=...[; KID=...]`.
pub fn normalize_cookie(raw: &str) -> Result<String, P115Error> {
    let uid = extract_cookie_field(raw, "UID").unwrap_or_default();
    let cid = extract_cookie_field(raw, "CID").unwrap_or_default();
    let seid = extract_cookie_field(raw, "SEID").unwrap_or_default();
    let kid = extract_cookie_field(raw, "KID").unwrap_or_default();
    if uid.is_empty() || cid.is_empty() || seid.is_empty() {
        return Err(P115Error::InvalidCookie);
    }
    if kid.is_empty() {
        Ok(format!("UID={uid}; CID={cid}; SEID={seid}"))
    } else {
        Ok(format!("UID={uid}; CID={cid}; SEID={seid}; KID={kid}"))
    }
}

/// Extracts a safe masked summary (e.g. `UID=1234***`) for UI display without leaking secrets.
pub fn mask_cookie(raw: &str) -> String {
    let Some(uid) = extract_cookie_field(raw, "UID") else {
        return String::new();
    };
    let head: String = uid.chars().take(6).collect();
    format!("UID={head}*** (已配置)")
}

pub fn extract_cookie_field(cookie: &str, name: &str) -> Option<String> {
    for part in cookie.split(';') {
        let trimmed = part.trim();
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        if k.trim().eq_ignore_ascii_case(name) {
            let value = v.trim();
            if !value.is_empty() {
                return Some(value.to_owned());
            }
        }
    }
    None
}

/// Parses one or more 115 share links (supports `115.com`, `115cdn.com`, `anxia.com`, query
/// `?password=`, `#code`, or Chinese text like `访问码：abcd` / `提取码: abcd`).
pub fn parse_share_links(raw: &str) -> Vec<ParsedShareLink> {
    static LINK_RE: OnceLock<Regex> = OnceLock::new();
    static INLINE_CODE_RE: OnceLock<Regex> = OnceLock::new();

    let link_re = LINK_RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:https?://)?(?:www\.)?(?:115\.com|115cdn\.com|anxia\.com)/s/([A-Za-z0-9_-]{6,32})(?:[?#]([^\s\u{3000}]+))?",
        )
        .unwrap_or_else(|_| unreachable!())
    });
    let inline_code_re = INLINE_CODE_RE.get_or_init(|| {
        Regex::new(r"(?i)(?:访问码|提取码|密码|password|pwd|code)\s*[:：=]?\s*([A-Za-z0-9]{4})\b")
            .unwrap_or_else(|_| unreachable!())
    });

    let mut out = Vec::new();
    let mut seen = HashSet::new();

    for line in raw.lines() {
        let trimmed_line = line.trim();
        if trimmed_line.is_empty() {
            continue;
        }
        let mut line_matches = Vec::new();
        for caps in link_re.captures_iter(trimmed_line) {
            let Some(code_match) = caps.get(1) else {
                continue;
            };
            let share_code = code_match.as_str().trim().to_owned();
            let tail = caps.get(2).map(|m| m.as_str()).unwrap_or("");
            let mut receive_code = extract_password_from_tail(tail).unwrap_or_default();
            if receive_code.is_empty()
                && let Some(full) = caps.get(0)
            {
                let after = &trimmed_line[full.end()..];
                if let Some(rc) = inline_code_re
                    .captures(after)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str().to_owned())
                {
                    receive_code = rc;
                }
            }
            line_matches.push((share_code, receive_code));
        }

        // Handle case where password appears before the URL on the same line (single link line).
        if line_matches.len() == 1 && line_matches[0].1.is_empty() {
            if let Some(rc) = inline_code_re
                .captures(trimmed_line)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().to_owned())
            {
                line_matches[0].1 = rc;
            }
        }

        for (share_code, receive_code) in line_matches {
            let key = (share_code.clone(), receive_code.clone());
            if seen.insert(key) {
                let normalized_url = if receive_code.is_empty() {
                    format!("https://115cdn.com/s/{share_code}")
                } else {
                    format!("https://115cdn.com/s/{share_code}?password={receive_code}")
                };
                out.push(ParsedShareLink {
                    share_code,
                    receive_code,
                    normalized_url,
                });
            }
        }
    }

    // Handle 2-line paste where line 1 is URL without password and line 2 is "访问码：xxxx".
    if out.len() == 1 && out[0].receive_code.is_empty() {
        if let Some(rc) = inline_code_re
            .captures(raw)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_owned())
        {
            out[0].receive_code = rc.clone();
            out[0].normalized_url =
                format!("https://115cdn.com/s/{}?password={rc}", out[0].share_code);
        }
    }

    out
}

fn extract_password_from_tail(tail: &str) -> Option<String> {
    if tail.is_empty() {
        return None;
    }
    let clean_tail = tail.trim_end_matches(['&', ',', '.', ')', ']', '）']);
    for pair in clean_tail.split(['&', '#']) {
        let trimmed = pair.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if matches!(
                k.trim().to_ascii_lowercase().as_str(),
                "password" | "receive_code" | "pwd" | "code"
            ) {
                let val = v.trim();
                if val.len() == 4 && val.chars().all(|c| c.is_ascii_alphanumeric()) {
                    return Some(val.to_owned());
                }
            }
        } else if trimmed.len() == 4 && trimmed.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Some(trimmed.to_owned());
        }
    }
    None
}

#[derive(Clone)]
pub struct P115Client {
    http: reqwest::Client,
    endpoints: P115Endpoints,
}

impl P115Client {
    pub fn new(endpoints: P115Endpoints) -> Result<Self, P115Error> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .connect_timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(8)
            .user_agent(UA_115_DISK)
            .build()
            .map_err(|err| P115Error::Network(err.to_string()))?;
        Ok(Self { http, endpoints })
    }

    pub fn with_default_endpoints() -> Result<Self, P115Error> {
        Self::new(P115Endpoints::default())
    }

    fn auth_headers(&self, cookie: &str, user_agent: Option<&str>) -> Result<HeaderMap, P115Error> {
        let normalized = normalize_cookie(cookie)?;
        let mut headers = HeaderMap::new();
        let cookie_val =
            HeaderValue::from_str(&normalized).map_err(|_| P115Error::InvalidCookie)?;
        headers.insert(COOKIE, cookie_val);
        let ua = user_agent
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(UA_115_DISK);
        if let Ok(ua_val) = HeaderValue::from_str(ua) {
            headers.insert(USER_AGENT, ua_val);
        }
        Ok(headers)
    }

    pub async fn test_connection(&self, cookie: &str) -> Result<AccountProfile, P115Error> {
        let headers = self.auth_headers(cookie, None)?;
        let resp = self
            .http
            .get(&self.endpoints.user_info)
            .query(&[("_", now_secs().to_string())])
            .headers(headers)
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let json = parse_checked_json(status.as_u16(), &body)?;
        let data = json.get("data").unwrap_or(&json);
        let user_id = json_str(data, &["user_id", "uid"]).unwrap_or_default();
        let user_name = json_str(data, &["user_name", "name"]).unwrap_or_default();
        let forever = json_bool(data, &["forever"]);
        let is_priv = json_bool(data, &["is_privilege"]);
        let vip_num = json_i64(data, &["vip", "is_vip"]).unwrap_or(0);
        let (level_name, is_vip) = if forever {
            ("永久 VIP".to_owned(), true)
        } else if is_priv {
            ("超级 VIP".to_owned(), true)
        } else if vip_num > 0 {
            ("VIP".to_owned(), true)
        } else {
            ("普通用户".to_owned(), false)
        };
        Ok(AccountProfile {
            user_id,
            user_name,
            is_vip,
            level_name,
        })
    }

    pub async fn create_dir(
        &self,
        cookie: &str,
        parent_cid: &str,
        name: &str,
    ) -> Result<String, P115Error> {
        let headers = self.auth_headers(cookie, None)?;
        let pid = if parent_cid.trim().is_empty() {
            "0"
        } else {
            parent_cid.trim()
        };
        let resp = self
            .http
            .post(&self.endpoints.dir_add)
            .headers(headers)
            .form(&[("pid", pid), ("cname", name.trim())])
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let json = parse_checked_json(status.as_u16(), &body)?;
        json_str(&json, &["cid", "file_id"]).ok_or_else(|| P115Error::Upstream {
            code: 0,
            message: "115 创建目录未返回有效 cid".to_owned(),
        })
    }

    async fn share_snap_page(
        &self,
        cookie: &str,
        share_code: &str,
        receive_code: &str,
        cid: &str,
        offset: usize,
        limit: usize,
    ) -> Result<RawShareSnapPage, P115Error> {
        let mut headers = self.auth_headers(cookie, None)?;
        let referer = format!("https://115cdn.com/s/{share_code}?password={receive_code}&");
        if let Ok(val) = HeaderValue::from_str(&referer) {
            headers.insert(REFERER, val);
        }
        let resp = self
            .http
            .get(&self.endpoints.share_snap)
            .headers(headers)
            .query(&[
                ("share_code", share_code),
                ("receive_code", receive_code),
                ("cid", cid),
                ("limit", &limit.clamp(1, 1000).to_string()),
                ("offset", &offset.to_string()),
                ("asc", "0"),
                ("format", "json"),
            ])
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let json = parse_checked_json(status.as_u16(), &body)?;
        let data = json.get("data").unwrap_or(&json);
        let shareinfo = data.get("shareinfo");
        let share_title = shareinfo
            .and_then(|s| json_str(s, &["share_title"]))
            .unwrap_or_default();
        let forbid_reason = shareinfo
            .and_then(|s| json_str(s, &["forbid_reason"]))
            .unwrap_or_default();
        let have_vio_file = shareinfo
            .and_then(|s| json_i64(s, &["have_vio_file"]))
            .unwrap_or(0);
        let list = data
            .get("list")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let count = json_i64(data, &["count"])
            .unwrap_or(list.len() as i64)
            .max(0) as usize;

        let items = list
            .iter()
            .map(|item| {
                let fid = json_str(item, &["fid", "file_id", "id"]).unwrap_or_default();
                let cid_val = json_str(item, &["cid"]).unwrap_or_default();
                let fc = json_i64(item, &["fc"]);
                let is_dir = (fid.is_empty() && !cid_val.is_empty())
                    || (fc == Some(0) && !cid_val.is_empty() && json_str(item, &["fid"]).is_none());
                RawShareSnapItem {
                    file_id: if is_dir { cid_val.clone() } else { fid },
                    name: json_str(item, &["n", "fn"]).unwrap_or_default(),
                    size: json_i64(item, &["s", "fs"]).unwrap_or(0).max(0) as u64,
                    is_dir,
                    sha1: json_str(item, &["sha"]).unwrap_or_default(),
                }
            })
            .collect();

        Ok(RawShareSnapPage {
            items,
            count,
            share_title,
            forbid_reason,
            have_vio_file,
        })
    }

    /// Recursively lists files in a 115 share link with depth, directory, and pagination guards.
    pub async fn list_share_recursive(
        &self,
        cookie: &str,
        share_code: &str,
        receive_code: &str,
        max_depth: usize,
    ) -> Result<ShareBrowseResult, P115Error> {
        let eff_max_depth = if max_depth == 0 { 4 } else { max_depth.min(8) };
        const PAGE_LIMIT: usize = 1000;
        const MAX_PAGES_PER_DIR: usize = 10;
        const MAX_DIRS_VISITED: usize = 40;

        let fetch_all_pages = |cid: String| async move {
            let mut items = Vec::new();
            let mut active_cid = cid;
            let mut meta_title = String::new();
            for page_idx in 0..MAX_PAGES_PER_DIR {
                let offset = page_idx * PAGE_LIMIT;
                let mut page = self
                    .share_snap_page(
                        cookie,
                        share_code,
                        receive_code,
                        &active_cid,
                        offset,
                        PAGE_LIMIT,
                    )
                    .await?;
                if page_idx == 0 {
                    if !page.forbid_reason.is_empty() || page.have_vio_file > 0 {
                        return Err(P115Error::ShareUnavailable(
                            if page.forbid_reason.is_empty() {
                                "分享包含违规文件".to_owned()
                            } else {
                                page.forbid_reason
                            },
                        ));
                    }
                    meta_title = page.share_title.clone();
                    if page.items.is_empty() && active_cid == "0" {
                        active_cid = String::new();
                        page = self
                            .share_snap_page(cookie, share_code, receive_code, "", 0, PAGE_LIMIT)
                            .await?;
                    }
                }
                let got = page.items.len();
                let total = page.count;
                items.extend(page.items);
                if got < PAGE_LIMIT || items.len() >= total {
                    break;
                }
            }
            Ok::<(Vec<RawShareSnapItem>, String), P115Error>((items, meta_title))
        };

        let (root_items, share_title) = fetch_all_pages("0".to_owned()).await?;
        let mut files = Vec::new();
        let mut seen = HashSet::new();
        let mut queue: VecDeque<(String, String, usize)> = VecDeque::new();
        let mut truncated = false;

        append_share_items(
            root_items,
            "",
            0,
            eff_max_depth,
            &mut seen,
            &mut queue,
            &mut files,
        );

        let mut visited_dirs = 0usize;
        while let Some((cid, prefix, depth)) = queue.pop_front() {
            if visited_dirs >= MAX_DIRS_VISITED {
                truncated = true;
                break;
            }
            visited_dirs += 1;
            match fetch_all_pages(cid).await {
                Ok((sub_items, _)) => append_share_items(
                    sub_items,
                    &prefix,
                    depth,
                    eff_max_depth,
                    &mut seen,
                    &mut queue,
                    &mut files,
                ),
                Err(err) if err.is_auth_or_risk() => return Err(err),
                Err(_) => continue,
            }
        }

        Ok(ShareBrowseResult {
            share_code: share_code.to_owned(),
            receive_code: receive_code.to_owned(),
            share_title,
            files,
            truncated,
        })
    }

    pub async fn share_receive(
        &self,
        cookie: &str,
        share_code: &str,
        receive_code: &str,
        dst_dir_id: &str,
        file_ids: &[String],
    ) -> Result<(), P115Error> {
        if file_ids.is_empty() {
            return Err(P115Error::NotFound("file_ids 不能为空".to_owned()));
        }
        let mut headers = self.auth_headers(cookie, None)?;
        let referer = format!("https://115cdn.com/s/{share_code}?password={receive_code}&");
        if let Ok(val) = HeaderValue::from_str(&referer) {
            headers.insert(REFERER, val);
        }
        let cid = if dst_dir_id.trim().is_empty() {
            "0"
        } else {
            dst_dir_id.trim()
        };
        let joined = file_ids.join(",");
        let resp = self
            .http
            .post(&self.endpoints.share_receive)
            .headers(headers)
            .form(&[
                ("share_code", share_code),
                ("receive_code", receive_code),
                ("cid", cid),
                ("file_id", joined.as_str()),
                ("is_check", "0"),
            ])
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let _ = parse_checked_json(status.as_u16(), &body)?;
        Ok(())
    }

    pub async fn list_dir_entries(
        &self,
        cookie: &str,
        cid: &str,
        offset: usize,
        limit: usize,
    ) -> Result<DriveDirPage, P115Error> {
        let headers = self.auth_headers(cookie, None)?;
        let eff_cid = if cid.trim().is_empty() {
            "0"
        } else {
            cid.trim()
        };
        let eff_limit = limit.clamp(1, 500);
        let resp = self
            .http
            .get(&self.endpoints.file_list)
            .headers(headers)
            .query(&[
                ("aid", "1"),
                ("cid", eff_cid),
                ("o", "user_ptime"),
                ("asc", "0"),
                ("fc_mix", "0"),
                ("offset", &offset.to_string()),
                ("show_dir", "1"),
                ("limit", &eff_limit.to_string()),
                ("snap", "0"),
                ("natsort", "0"),
                ("record_open_time", "1"),
                ("format", "json"),
            ])
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let json = parse_checked_json(status.as_u16(), &body)?;

        if eff_cid != "0"
            && let Some(returned_cid) = json_str(&json, &["cid"])
            && !returned_cid.is_empty()
            && returned_cid != eff_cid
        {
            return Err(P115Error::NotFound(format!("目录 CID {eff_cid} 不存在")));
        }

        let items: Vec<DriveFileEntry> = json
            .get("data")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| {
                        let fid = json_str(v, &["fid"]).unwrap_or_default();
                        let item_cid = json_str(v, &["cid"]).unwrap_or_default();
                        let is_dir = fid.is_empty();
                        let id = if is_dir { item_cid.clone() } else { fid };
                        if id.is_empty() {
                            return None;
                        }
                        Some(DriveFileEntry {
                            fid: id,
                            cid: item_cid,
                            name: json_str(v, &["n", "fn"]).unwrap_or_default(),
                            size: json_i64(v, &["s", "fs"]).unwrap_or(0).max(0) as u64,
                            pick_code: json_str(v, &["pc", "pick_code"]).unwrap_or_default(),
                            sha1: json_str(v, &["sha", "sha1"]).unwrap_or_default(),
                            is_dir,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let total = json_i64(&json, &["count"])
            .map(|c| c.max(0) as u64)
            .unwrap_or(items.len() as u64);
        Ok(DriveDirPage {
            entries: items,
            total,
        })
    }

    pub async fn list_dir_files(
        &self,
        cookie: &str,
        cid: &str,
        limit: usize,
    ) -> Result<Vec<DriveFileEntry>, P115Error> {
        let page = self.list_dir_entries(cookie, cid, 0, limit).await?;
        Ok(page.entries)
    }

    pub async fn list_dir_recursive(
        &self,
        cookie: &str,
        cid: &str,
        max_depth: usize,
        max_files: usize,
    ) -> Result<DriveTreeResult, P115Error> {
        let root_cid = cid.trim();
        if root_cid.is_empty() || root_cid == "0" {
            return Err(P115Error::InvalidInput(
                "递归扫描网盘目录禁止指定根目录 0".to_owned(),
            ));
        }
        let eff_depth = max_depth.clamp(1, 8);
        let eff_max_files = max_files.clamp(1, 5000);
        const MAX_DIRS: usize = 500;
        const PAGE_LIMIT: usize = 500;
        const MAX_PAGES_PER_DIR: usize = 40;

        let mut queue = VecDeque::new();
        let mut visited_dirs = HashSet::new();
        visited_dirs.insert(root_cid.to_owned());
        queue.push_back((root_cid.to_owned(), String::new(), 0usize));

        let mut files = Vec::new();
        let mut truncated = false;

        while let Some((cur_cid, rel_dir, depth)) = queue.pop_front() {
            let mut offset = 0usize;
            for _ in 0..MAX_PAGES_PER_DIR {
                let page = self
                    .list_dir_entries(cookie, &cur_cid, offset, PAGE_LIMIT)
                    .await?;
                let raw_len = page.entries.len();
                for entry in page.entries {
                    if entry.is_dir {
                        let sub_cid = if !entry.cid.is_empty() {
                            entry.cid
                        } else {
                            entry.fid
                        };
                        if depth < eff_depth && !sub_cid.is_empty() {
                            if visited_dirs.len() >= MAX_DIRS {
                                truncated = true;
                                continue;
                            }
                            if visited_dirs.insert(sub_cid.clone()) {
                                let next_rel = if rel_dir.is_empty() {
                                    entry.name
                                } else {
                                    format!("{rel_dir}/{}", entry.name)
                                };
                                queue.push_back((sub_cid, next_rel, depth + 1));
                            }
                        } else if depth >= eff_depth && !sub_cid.is_empty() {
                            truncated = true;
                        }
                    } else {
                        if files.len() >= eff_max_files {
                            truncated = true;
                            return Ok(DriveTreeResult { files, truncated });
                        }
                        let rel_path = if rel_dir.is_empty() {
                            entry.name.clone()
                        } else {
                            format!("{rel_dir}/{}", entry.name)
                        };
                        files.push(DriveTreeFileEntry {
                            file_id: entry.fid,
                            parent_cid: cur_cid.clone(),
                            pick_code: entry.pick_code,
                            name: entry.name,
                            rel_dir: rel_dir.clone(),
                            rel_path,
                            size: entry.size,
                            sha1: entry.sha1,
                        });
                    }
                }
                if raw_len == 0 {
                    break;
                }
                offset = offset.saturating_add(raw_len);
                if (offset as u64) >= page.total {
                    break;
                }
            }
        }

        Ok(DriveTreeResult { files, truncated })
    }

    pub async fn download_url_with_ua(
        &self,
        cookie: &str,
        pick_code: &str,
        user_agent: &str,
    ) -> Result<String, P115Error> {
        let key = m115::generate_key();
        let payload = serde_json::to_vec(&serde_json::json!({ "pickcode": pick_code }))
            .map_err(|err| P115Error::Decode(err.to_string()))?;
        let encoded = m115::encode(&payload, key);

        let ua = if user_agent.trim().is_empty() {
            UA_DEFAULT_PLAYER
        } else {
            user_agent.trim()
        };
        let headers = self.auth_headers(cookie, Some(ua))?;
        let resp = self
            .http
            .post(&self.endpoints.download_get_url)
            .query(&[("t", now_secs().to_string())])
            .headers(headers)
            .form(&[("data", encoded)])
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let json = parse_checked_json(status.as_u16(), &body)?;

        let encoded_data = json
            .get("data")
            .and_then(Value::as_str)
            .ok_or_else(|| P115Error::Decode("115 downurl 缺少加密 data 字段".to_owned()))?;
        let decoded = m115::decode(encoded_data, key).map_err(P115Error::Decode)?;
        let map: HashMap<String, Value> =
            serde_json::from_slice(&decoded).map_err(|err| P115Error::Decode(err.to_string()))?;

        for (_fid, info) in map {
            let file_size = json_i64(&info, &["file_size"]).unwrap_or(0);
            if file_size < 0 {
                return Err(P115Error::NotFound("115 目标文件已不存在".to_owned()));
            }
            let url = info
                .get("url")
                .and_then(|u| u.get("url").and_then(Value::as_str).or_else(|| u.as_str()))
                .unwrap_or_default()
                .trim()
                .to_owned();
            if url.starts_with("http://") || url.starts_with("https://") {
                return Ok(url);
            }
        }
        Err(P115Error::NotFound("115 downurl 未返回有效直链".to_owned()))
    }

    pub async fn delete_files(&self, cookie: &str, file_ids: &[String]) -> Result<(), P115Error> {
        let clean: Vec<&str> = file_ids
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if clean.is_empty() {
            return Ok(());
        }
        let headers = self.auth_headers(cookie, None)?;
        let form: Vec<(String, String)> = clean
            .into_iter()
            .enumerate()
            .map(|(idx, fid)| (format!("fid[{idx}]"), fid.to_owned()))
            .collect();
        let resp = self
            .http
            .post(&self.endpoints.file_delete)
            .headers(headers)
            .form(&form)
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let _ = parse_checked_json(status.as_u16(), &body)?;
        Ok(())
    }

    pub async fn clean_recycle_bin(&self, cookie: &str, password: &str) -> Result<(), P115Error> {
        let headers = self.auth_headers(cookie, None)?;
        let resp = self
            .http
            .post(&self.endpoints.recycle_clean)
            .headers(headers)
            .form(&[("password", password)])
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let _ = parse_checked_json(status.as_u16(), &body)?;
        Ok(())
    }

    pub async fn share_send(
        &self,
        cookie: &str,
        file_ids: &[String],
        receive_code: Option<&str>,
        share_duration_days: Option<i64>,
    ) -> Result<ShareSendResult, P115Error> {
        let clean: Vec<&str> = file_ids
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if clean.is_empty() {
            return Err(P115Error::NotFound("file_ids 不能为空".to_owned()));
        }
        let headers = self.auth_headers(cookie, None)?;
        let mut form = vec![
            ("file_ids".to_owned(), clean.join(",")),
            ("is_asc".to_owned(), "1".to_owned()),
            ("order".to_owned(), "file_name".to_owned()),
            ("ignore_warn".to_owned(), "1".to_owned()),
        ];
        if let Some(uid_raw) = extract_cookie_field(cookie, "UID")
            && let Some(numeric_uid) = uid_raw.split('_').next()
            && !numeric_uid.is_empty()
            && numeric_uid.chars().all(|c| c.is_ascii_digit())
        {
            form.push(("user_id".to_owned(), numeric_uid.to_owned()));
        }
        if let Some(rc) = receive_code.map(str::trim).filter(|s| !s.is_empty()) {
            form.push(("receive_code".to_owned(), rc.to_owned()));
        }
        if let Some(days) = share_duration_days {
            form.push(("share_duration".to_owned(), days.to_string()));
        }
        let resp = self
            .http
            .post(&self.endpoints.share_send)
            .headers(headers)
            .form(&form)
            .send()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|err| P115Error::Network(err.to_string()))?;
        let json = parse_checked_json(status.as_u16(), &body)?;
        let data = json.get("data").unwrap_or(&json);
        let share_code = json_str(data, &["share_code"]).unwrap_or_default();
        let receive_code_out = json_str(data, &["receive_code"]).unwrap_or_default();
        let share_id = json_str(data, &["share_id"]).unwrap_or_default();
        let mut share_url = json_str(data, &["share_url"]).unwrap_or_default();
        if share_url.is_empty() && !share_code.is_empty() {
            share_url = if receive_code_out.is_empty() {
                format!("https://115cdn.com/s/{share_code}")
            } else {
                format!("https://115cdn.com/s/{share_code}?password={receive_code_out}")
            };
        }
        if share_code.is_empty() && share_url.is_empty() {
            return Err(P115Error::Upstream {
                code: 0,
                message: "115 share/send 未返回有效 share_code".to_owned(),
            });
        }
        Ok(ShareSendResult {
            share_code,
            receive_code: receive_code_out,
            share_url,
            share_id,
        })
    }
}

pub type P115Future<'a, T> = Pin<Box<dyn Future<Output = Result<T, P115Error>> + Send + 'a>>;

/// Abstract 115 cloud backend implemented by [`P115Client`] (and mocks in integration tests).
pub trait P115Backend: Send + Sync + 'static {
    fn test_connection<'a>(&'a self, cookie: &'a str) -> P115Future<'a, AccountProfile>;
    fn create_dir<'a>(
        &'a self,
        cookie: &'a str,
        parent_cid: &'a str,
        name: &'a str,
    ) -> P115Future<'a, String>;
    fn list_share_recursive<'a>(
        &'a self,
        cookie: &'a str,
        share_code: &'a str,
        receive_code: &'a str,
        max_depth: usize,
    ) -> P115Future<'a, ShareBrowseResult>;
    fn share_receive<'a>(
        &'a self,
        cookie: &'a str,
        share_code: &'a str,
        receive_code: &'a str,
        dst_dir_id: &'a str,
        file_ids: &'a [String],
    ) -> P115Future<'a, ()>;
    fn share_send<'a>(
        &'a self,
        cookie: &'a str,
        file_ids: &'a [String],
        receive_code: Option<&'a str>,
        share_duration_days: Option<i64>,
    ) -> P115Future<'a, ShareSendResult>;
    fn list_dir_files<'a>(
        &'a self,
        cookie: &'a str,
        cid: &'a str,
        limit: usize,
    ) -> P115Future<'a, Vec<DriveFileEntry>>;
    fn list_dir_entries<'a>(
        &'a self,
        cookie: &'a str,
        cid: &'a str,
        offset: usize,
        limit: usize,
    ) -> P115Future<'a, DriveDirPage>;
    fn list_dir_recursive<'a>(
        &'a self,
        cookie: &'a str,
        cid: &'a str,
        max_depth: usize,
        max_files: usize,
    ) -> P115Future<'a, DriveTreeResult>;
    fn download_url_with_ua<'a>(
        &'a self,
        cookie: &'a str,
        pick_code: &'a str,
        user_agent: &'a str,
    ) -> P115Future<'a, String>;
    fn delete_files<'a>(&'a self, cookie: &'a str, file_ids: &'a [String]) -> P115Future<'a, ()>;
    fn clean_recycle_bin<'a>(&'a self, cookie: &'a str, password: &'a str) -> P115Future<'a, ()>;
}

impl P115Backend for P115Client {
    fn test_connection<'a>(&'a self, cookie: &'a str) -> P115Future<'a, AccountProfile> {
        Box::pin(P115Client::test_connection(self, cookie))
    }

    fn create_dir<'a>(
        &'a self,
        cookie: &'a str,
        parent_cid: &'a str,
        name: &'a str,
    ) -> P115Future<'a, String> {
        Box::pin(P115Client::create_dir(self, cookie, parent_cid, name))
    }

    fn list_share_recursive<'a>(
        &'a self,
        cookie: &'a str,
        share_code: &'a str,
        receive_code: &'a str,
        max_depth: usize,
    ) -> P115Future<'a, ShareBrowseResult> {
        Box::pin(P115Client::list_share_recursive(
            self,
            cookie,
            share_code,
            receive_code,
            max_depth,
        ))
    }

    fn share_receive<'a>(
        &'a self,
        cookie: &'a str,
        share_code: &'a str,
        receive_code: &'a str,
        dst_dir_id: &'a str,
        file_ids: &'a [String],
    ) -> P115Future<'a, ()> {
        Box::pin(P115Client::share_receive(
            self,
            cookie,
            share_code,
            receive_code,
            dst_dir_id,
            file_ids,
        ))
    }

    fn share_send<'a>(
        &'a self,
        cookie: &'a str,
        file_ids: &'a [String],
        receive_code: Option<&'a str>,
        share_duration_days: Option<i64>,
    ) -> P115Future<'a, ShareSendResult> {
        Box::pin(P115Client::share_send(
            self,
            cookie,
            file_ids,
            receive_code,
            share_duration_days,
        ))
    }

    fn list_dir_files<'a>(
        &'a self,
        cookie: &'a str,
        cid: &'a str,
        limit: usize,
    ) -> P115Future<'a, Vec<DriveFileEntry>> {
        Box::pin(P115Client::list_dir_files(self, cookie, cid, limit))
    }

    fn list_dir_entries<'a>(
        &'a self,
        cookie: &'a str,
        cid: &'a str,
        offset: usize,
        limit: usize,
    ) -> P115Future<'a, DriveDirPage> {
        Box::pin(P115Client::list_dir_entries(
            self, cookie, cid, offset, limit,
        ))
    }

    fn list_dir_recursive<'a>(
        &'a self,
        cookie: &'a str,
        cid: &'a str,
        max_depth: usize,
        max_files: usize,
    ) -> P115Future<'a, DriveTreeResult> {
        Box::pin(P115Client::list_dir_recursive(
            self, cookie, cid, max_depth, max_files,
        ))
    }

    fn download_url_with_ua<'a>(
        &'a self,
        cookie: &'a str,
        pick_code: &'a str,
        user_agent: &'a str,
    ) -> P115Future<'a, String> {
        Box::pin(P115Client::download_url_with_ua(
            self, cookie, pick_code, user_agent,
        ))
    }

    fn delete_files<'a>(&'a self, cookie: &'a str, file_ids: &'a [String]) -> P115Future<'a, ()> {
        Box::pin(P115Client::delete_files(self, cookie, file_ids))
    }

    fn clean_recycle_bin<'a>(&'a self, cookie: &'a str, password: &'a str) -> P115Future<'a, ()> {
        Box::pin(P115Client::clean_recycle_bin(self, cookie, password))
    }
}

/// Resolved execution target for a 115 operation: either Lux host's Hexgate `Pool115` proxy
/// (ADR-060) or the plugin's own fallback cookie.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum P115AccountTarget {
    HostAccount(Option<String>),
    PluginCookie(String),
}

/// Unified 115 executor routing operations transparently between `host.p115.*` RPCs and the
/// direct plugin HTTP client.
pub struct P115Executor {
    host: Arc<dyn HostGateway>,
    direct: Arc<dyn P115Backend>,
}

impl P115Executor {
    pub fn new(host: Arc<dyn HostGateway>, direct: Arc<dyn P115Backend>) -> Self {
        Self { host, direct }
    }

    pub async fn test_connection(
        &self,
        target: &P115AccountTarget,
    ) -> Result<AccountProfile, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let profile = self
                    .host
                    .p115_get_account_profile(HostP115GetAccountProfileRequest {
                        account_name: account_name.clone(),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                Ok(AccountProfile {
                    user_id: profile.user_id,
                    user_name: if profile.user_name.is_empty() {
                        profile.account_name
                    } else {
                        profile.user_name
                    },
                    is_vip: profile.is_vip,
                    level_name: if profile.is_vip {
                        "宿主 115 VIP".to_owned()
                    } else {
                        "宿主 115 普通用户".to_owned()
                    },
                })
            }
            P115AccountTarget::PluginCookie(cookie) => self.direct.test_connection(cookie).await,
        }
    }

    pub async fn create_dir(
        &self,
        target: &P115AccountTarget,
        parent_cid: &str,
        name: &str,
    ) -> Result<String, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let res = self
                    .host
                    .p115_create_dir(HostP115CreateDirRequest {
                        account_name: account_name.clone(),
                        parent_cid: parent_cid.to_owned(),
                        name: name.to_owned(),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                Ok(res.cid)
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct.create_dir(cookie, parent_cid, name).await
            }
        }
    }

    pub async fn list_share_recursive(
        &self,
        target: &P115AccountTarget,
        share_code: &str,
        receive_code: &str,
        max_depth: usize,
    ) -> Result<ShareBrowseResult, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let eff_depth = if max_depth == 0 {
                    4
                } else {
                    max_depth.min(8) as u32
                };
                let res = self
                    .host
                    .p115_list_share_recursive(HostP115ListShareRecursiveRequest {
                        account_name: account_name.clone(),
                        share_code: share_code.to_owned(),
                        receive_code: receive_code.to_owned(),
                        max_depth: Some(eff_depth),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                let files = res
                    .files
                    .into_iter()
                    .filter(|f| !f.is_dir && !f.file_id.is_empty())
                    .map(|f| {
                        let rel_path = if f.rel_dir.trim().is_empty() {
                            f.name.clone()
                        } else {
                            format!("{}/{}", f.rel_dir.trim_end_matches('/'), f.name)
                        };
                        ShareFileEntry {
                            file_id: f.file_id,
                            name: f.name,
                            rel_dir: f.rel_dir,
                            rel_path,
                            size: f.size,
                            sha1: f.sha1,
                        }
                    })
                    .collect();
                Ok(ShareBrowseResult {
                    share_code: share_code.to_owned(),
                    receive_code: receive_code.to_owned(),
                    share_title: res.share_title,
                    files,
                    truncated: false,
                })
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct
                    .list_share_recursive(cookie, share_code, receive_code, max_depth)
                    .await
            }
        }
    }

    pub async fn share_receive(
        &self,
        target: &P115AccountTarget,
        share_code: &str,
        receive_code: &str,
        dst_dir_id: &str,
        file_ids: &[String],
    ) -> Result<(), P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                self.host
                    .p115_share_receive(HostP115ShareReceiveRequest {
                        account_name: account_name.clone(),
                        share_code: share_code.to_owned(),
                        receive_code: receive_code.to_owned(),
                        dst_dir_id: dst_dir_id.to_owned(),
                        file_ids: file_ids.to_vec(),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                Ok(())
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct
                    .share_receive(cookie, share_code, receive_code, dst_dir_id, file_ids)
                    .await
            }
        }
    }

    pub async fn share_send(
        &self,
        target: &P115AccountTarget,
        file_ids: &[String],
        receive_code: Option<&str>,
        share_duration_days: Option<i64>,
    ) -> Result<ShareSendResult, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let res = self
                    .host
                    .p115_share_send(HostP115ShareSendRequest {
                        account_name: account_name.clone(),
                        file_ids: file_ids.to_vec(),
                        receive_code: receive_code.map(str::to_owned),
                        share_duration_days,
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                Ok(ShareSendResult {
                    share_code: res.share_code,
                    receive_code: res.receive_code,
                    share_url: res.share_url,
                    share_id: res.share_id,
                })
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct
                    .share_send(cookie, file_ids, receive_code, share_duration_days)
                    .await
            }
        }
    }

    pub async fn list_dir_files(
        &self,
        target: &P115AccountTarget,
        cid: &str,
        limit: usize,
    ) -> Result<Vec<DriveFileEntry>, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let res = self
                    .host
                    .p115_list_dir_files(HostP115ListDirFilesRequest {
                        account_name: account_name.clone(),
                        cid: cid.to_owned(),
                        limit: Some(limit.clamp(1, 500) as u32),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                Ok(res
                    .files
                    .into_iter()
                    .map(|f| DriveFileEntry {
                        fid: f.fid,
                        cid: cid.to_owned(),
                        name: f.name,
                        size: f.size,
                        pick_code: f.pick_code,
                        sha1: f.sha1,
                        is_dir: false,
                    })
                    .collect())
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct.list_dir_files(cookie, cid, limit).await
            }
        }
    }

    pub async fn list_dir_entries(
        &self,
        target: &P115AccountTarget,
        cid: &str,
        offset: usize,
        limit: usize,
    ) -> Result<DriveDirPage, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let res = self
                    .host
                    .p115_list_dir_entries(HostP115ListDirEntriesRequest {
                        account_name: account_name.clone(),
                        cid: cid.to_owned(),
                        offset: Some(offset.min(100_000) as u32),
                        limit: Some(limit.clamp(1, 500) as u32),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                let entries = res
                    .entries
                    .into_iter()
                    .map(|e| DriveFileEntry {
                        fid: if e.is_dir { e.cid.clone() } else { e.fid },
                        cid: e.cid,
                        name: e.name,
                        size: e.size,
                        pick_code: e.pick_code,
                        sha1: e.sha1,
                        is_dir: e.is_dir,
                    })
                    .collect();
                Ok(DriveDirPage {
                    entries,
                    total: res.total,
                })
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct
                    .list_dir_entries(cookie, cid, offset, limit)
                    .await
            }
        }
    }

    pub async fn list_dir_recursive(
        &self,
        target: &P115AccountTarget,
        cid: &str,
        max_depth: usize,
        max_files: usize,
    ) -> Result<DriveTreeResult, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let eff_depth = if max_depth == 0 {
                    4
                } else {
                    max_depth.clamp(1, 8) as u32
                };
                let eff_files = if max_files == 0 {
                    2000
                } else {
                    max_files.clamp(1, 5000) as u32
                };
                let res = self
                    .host
                    .p115_list_dir_recursive(HostP115ListDirRecursiveRequest {
                        account_name: account_name.clone(),
                        cid: cid.to_owned(),
                        max_depth: Some(eff_depth),
                        max_files: Some(eff_files),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                let files = res
                    .files
                    .into_iter()
                    .filter(|f| !f.file_id.is_empty())
                    .map(|f| {
                        let rel_path = if f.rel_dir.trim().is_empty() {
                            f.name.clone()
                        } else {
                            format!("{}/{}", f.rel_dir.trim_end_matches('/'), f.name)
                        };
                        DriveTreeFileEntry {
                            file_id: f.file_id,
                            parent_cid: f.parent_cid,
                            pick_code: f.pick_code,
                            name: f.name,
                            rel_dir: f.rel_dir,
                            rel_path,
                            size: f.size,
                            sha1: f.sha1,
                        }
                    })
                    .collect();
                Ok(DriveTreeResult {
                    files,
                    truncated: res.truncated,
                })
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct
                    .list_dir_recursive(cookie, cid, max_depth, max_files)
                    .await
            }
        }
    }

    pub async fn download_url_with_ua(
        &self,
        target: &P115AccountTarget,
        pick_code: &str,
        user_agent: &str,
    ) -> Result<String, P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let ua = user_agent.trim();
                let res = self
                    .host
                    .p115_resolve_download_url(HostP115ResolveDownloadUrlRequest {
                        account_name: account_name.clone(),
                        pick_code: pick_code.to_owned(),
                        user_agent: (!ua.is_empty()).then(|| ua.to_owned()),
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                Ok(res.url)
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct
                    .download_url_with_ua(cookie, pick_code, user_agent)
                    .await
            }
        }
    }

    pub async fn delete_files(
        &self,
        target: &P115AccountTarget,
        file_ids: &[String],
    ) -> Result<(), P115Error> {
        if file_ids.is_empty() {
            return Ok(());
        }
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                for chunk in file_ids.chunks(200) {
                    self.host
                        .p115_delete_files(HostP115DeleteFilesRequest {
                            account_name: account_name.clone(),
                            file_ids: chunk.to_vec(),
                        })
                        .await
                        .map_err(map_host_rpc_error)?;
                }
                Ok(())
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct.delete_files(cookie, file_ids).await
            }
        }
    }

    pub async fn clean_recycle_bin(
        &self,
        target: &P115AccountTarget,
        password: &str,
    ) -> Result<(), P115Error> {
        match target {
            P115AccountTarget::HostAccount(account_name) => {
                let trimmed = password.trim();
                self.host
                    .p115_clean_recycle_bin(HostP115CleanRecycleBinRequest {
                        account_name: account_name.clone(),
                        password: (!trimmed.is_empty()).then(|| trimmed.to_owned()),
                        rids: None,
                    })
                    .await
                    .map_err(map_host_rpc_error)?;
                Ok(())
            }
            P115AccountTarget::PluginCookie(cookie) => {
                self.direct.clean_recycle_bin(cookie, password).await
            }
        }
    }
}

fn map_host_rpc_error(err: String) -> P115Error {
    let (code, msg) = match err.split_once(':') {
        Some((c, m)) => (c.trim(), m.trim().to_owned()),
        None => ("", err),
    };
    match code {
        "INVALID_PARAMS" => P115Error::InvalidInput(msg),
        "P115_AUTH_ERROR" => P115Error::AuthFailed(msg),
        "P115_RISK_LIMITED" => P115Error::RiskOrRateLimit(msg),
        "P115_NOT_FOUND" | "HOST_NOT_FOUND" => P115Error::NotFound(msg),
        "P115_UPSTREAM_ERROR" if msg.contains("分享") || msg.contains("违规") => {
            P115Error::ShareUnavailable(msg)
        }
        _ => P115Error::Upstream {
            code: 0,
            message: if code.is_empty() {
                msg
            } else {
                format!("{code}: {msg}")
            },
        },
    }
}

struct RawShareSnapItem {
    file_id: String,
    name: String,
    size: u64,
    is_dir: bool,
    sha1: String,
}

struct RawShareSnapPage {
    items: Vec<RawShareSnapItem>,
    count: usize,
    share_title: String,
    forbid_reason: String,
    have_vio_file: i64,
}

fn append_share_items(
    items: Vec<RawShareSnapItem>,
    prefix: &str,
    depth: usize,
    max_depth: usize,
    seen: &mut HashSet<String>,
    queue: &mut VecDeque<(String, String, usize)>,
    files: &mut Vec<ShareFileEntry>,
) {
    for item in items {
        let name = item.name.trim();
        if name.is_empty() || item.file_id.is_empty() {
            continue;
        }
        let rel_path = if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}/{name}")
        };
        if item.is_dir {
            if depth < max_depth {
                queue.push_back((item.file_id, rel_path, depth + 1));
            }
            continue;
        }
        if !seen.insert(item.file_id.clone()) {
            continue;
        }
        files.push(ShareFileEntry {
            file_id: item.file_id,
            name: name.to_owned(),
            rel_dir: prefix.to_owned(),
            rel_path,
            size: item.size,
            sha1: item.sha1,
        });
    }
}

fn parse_checked_json(http_status: u16, body: &[u8]) -> Result<Value, P115Error> {
    if http_status == 401 {
        return Err(P115Error::AuthFailed("HTTP 401".to_owned()));
    }
    if http_status == 403 || http_status == 429 {
        return Err(P115Error::RiskOrRateLimit(format!("HTTP {http_status}")));
    }
    if http_status >= 400 {
        return Err(P115Error::Upstream {
            code: i64::from(http_status),
            message: format!("HTTP {http_status}"),
        });
    }
    let json: Value =
        serde_json::from_slice(body).map_err(|err| P115Error::Decode(err.to_string()))?;
    let state_false = json
        .get("state")
        .and_then(|v| match v {
            Value::Bool(b) => Some(!*b),
            Value::Number(n) => Some(n.as_i64() == Some(0)),
            _ => None,
        })
        .unwrap_or(false);
    let errno = json_i64(&json, &["errno", "errNo", "errcode", "code"]).unwrap_or(0);
    if state_false || (errno != 0 && errno != 200) {
        let msg = json_str(&json, &["error", "message", "msg"])
            .unwrap_or_else(|| "未知 115 接口错误".to_owned());
        if matches!(
            errno,
            99 | 990001 | 40101017 | 40101030 | 40101032 | 40101035 | 40101037 | 40101038
        ) {
            return Err(P115Error::AuthFailed(format!("errno={errno}: {msg}")));
        }
        if matches!(errno, 911 | 911001 | 40500001 | 40500002) {
            return Err(P115Error::RiskOrRateLimit(format!("errno={errno}: {msg}")));
        }
        if matches!(errno, 4100009 | 4100010 | 4100012 | 4100013 | 4100026) {
            return Err(P115Error::ShareUnavailable(format!("errno={errno}: {msg}")));
        }
        if matches!(errno, 50003 | 990002 | 20004) {
            return Err(P115Error::NotFound(format!("errno={errno}: {msg}")));
        }
        return Err(P115Error::Upstream {
            code: errno,
            message: msg,
        });
    }
    Ok(json)
}

fn json_str(v: &Value, keys: &[&str]) -> Option<String> {
    for &k in keys {
        if let Some(val) = v.get(k) {
            match val {
                Value::String(s) if !s.trim().is_empty() => return Some(s.trim().to_owned()),
                Value::Number(n) => return Some(n.to_string()),
                _ => {}
            }
        }
    }
    None
}

fn json_i64(v: &Value, keys: &[&str]) -> Option<i64> {
    for &k in keys {
        if let Some(val) = v.get(k) {
            match val {
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        return Some(i);
                    }
                }
                Value::String(s) => {
                    if let Ok(i) = s.trim().parse::<i64>() {
                        return Some(i);
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn json_bool(v: &Value, keys: &[&str]) -> bool {
    for &k in keys {
        if let Some(val) = v.get(k) {
            match val {
                Value::Bool(b) => return *b,
                Value::Number(n) => return n.as_i64().unwrap_or(0) != 0,
                Value::String(s) => {
                    return matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes");
                }
                _ => {}
            }
        }
    }
    false
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_share_link_formats_and_chinese_access_codes() {
        let input = "\
https://115cdn.com/s/sw3abc12345?password=a1b2&
https://115.com/s/sw3xyz98765 访问码：c3d4
anxia.com/s/sw3qwe54321#e5f6
https://115cdn.com/s/sw3abc12345?password=a1b2
";
        let links = parse_share_links(input);
        assert_eq!(links.len(), 3);
        assert_eq!(links[0].share_code, "sw3abc12345");
        assert_eq!(links[0].receive_code, "a1b2");
        assert_eq!(links[1].share_code, "sw3xyz98765");
        assert_eq!(links[1].receive_code, "c3d4");
        assert_eq!(links[2].share_code, "sw3qwe54321");
        assert_eq!(links[2].receive_code, "e5f6");
    }

    #[test]
    fn parses_two_line_url_and_password_copy() {
        let input = "https://115.com/s/sw3multiline1\n提取码: 9k8m";
        let links = parse_share_links(input);
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].share_code, "sw3multiline1");
        assert_eq!(links[0].receive_code, "9k8m");
    }

    #[test]
    fn normalizes_and_masks_cookie_without_leaking_secrets() {
        let raw = "UID=12345678_A1_1700000; CID=secretcid999; SEID=secretseid888; foo=bar";
        let normalized = normalize_cookie(raw).expect("valid cookie");
        assert!(normalized.contains("UID=12345678_A1_1700000"));
        assert!(normalized.contains("CID=secretcid999"));
        assert!(!normalized.contains("foo=bar"));

        let masked = mask_cookie(raw);
        assert!(!masked.contains("secretcid999"));
        assert!(!masked.contains("secretseid888"));
        assert!(masked.starts_with("UID=123456***"));
    }
}
