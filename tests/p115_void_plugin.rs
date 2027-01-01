#![cfg(unix)]

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use luxd::{
    application::p115_void::{
        P115VoidService,
        host_client::UdsHostGateway,
        p115_client::{
            AccountProfile, DriveFileEntry, P115Backend, P115Client, P115Endpoints, P115Error,
            P115Future, ShareBrowseResult, ShareFileEntry, ShareSendResult,
        },
        ui::build_ui_router,
    },
    plugin_sdk::{HostRpcClient, UdsCliArgs, serve_uds_rpc_with_ui},
};
use serde_json::{Value, json};
use tokio::sync::Mutex;

type ScanCall = (String, Vec<String>, Vec<String>);
type ShareSendCall = (Option<String>, Vec<String>, Option<i64>);
type DownloadCall = (Option<String>, String, String);

#[derive(Default)]
struct MockHostState {
    written_strms: Mutex<BTreeMap<(String, String), String>>,
    deleted_strms: Mutex<Vec<(String, String)>>,
    scan_calls: Mutex<Vec<ScanCall>>,
    hexgate_enabled: bool,
    host_temp_dir: Mutex<Vec<DriveFileEntry>>,
    host_share_send_calls: Mutex<Vec<ShareSendCall>>,
    host_delete_calls: Mutex<Vec<Vec<String>>>,
    host_download_calls: Mutex<Vec<DownloadCall>>,
    host_self_shares: Mutex<BTreeMap<String, Vec<ShareFileEntry>>>,
    host_next_seq: AtomicU64,
}

async fn spawn_mock_host_uds(
    socket_path: std::path::PathBuf,
    expected_token: String,
    state: Arc<MockHostState>,
) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::UnixListener::bind(&socket_path).expect("bind mock host uds");
    let app = Router::new()
        .route(
            "/v1/host/{method}",
            post(
                move |axum::extract::Path(method): axum::extract::Path<String>,
                      headers: HeaderMap,
                      State((token, host)): State<(String, Arc<MockHostState>)>,
                      Json(params): Json<Value>| async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != format!("Bearer {token}") {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({ "error": { "code": "UNAUTHORIZED", "message": "bad token" } })),
                        );
                    }
                    match method.as_str() {
                        "host.library.list" => (
                            StatusCode::OK,
                            Json(json!({
                                "result": {
                                    "libraries": [
                                        {
                                            "id": "lib-tv",
                                            "name": "剧集虚空库",
                                            "libraryType": "SERIES",
                                            "enabled": true
                                        },
                                        {
                                            "id": "lib-movies",
                                            "name": "电影虚空库",
                                            "libraryType": "MOVIE",
                                            "enabled": true
                                        }
                                    ]
                                }
                            })),
                        ),
                        "host.metadata.search" => {
                            let query = params
                                .get("query")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_ascii_lowercase();
                            let items = if query.contains("three") || query.contains("三体") {
                                vec![json!({
                                    "providerId": "201834",
                                    "title": "三体",
                                    "originalTitle": "Three-Body",
                                    "year": 2023,
                                    "overview": "纳米科学家汪淼...",
                                    "posterUrl": "https://image.tmdb.org/t/p/w500/threebody.jpg",
                                    "itemType": "SERIES"
                                })]
                            } else {
                                vec![]
                            };
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "providerKey": "tmdb",
                                        "items": items
                                    }
                                })),
                            )
                        }
                        "host.strm.upsert" => {
                            let library_id = params["libraryId"].as_str().unwrap_or("").to_owned();
                            let relative_path =
                                params["relativePath"].as_str().unwrap_or("").to_owned();
                            let content = params["content"].as_str().unwrap_or("").to_owned();
                            let bytes = content.len();
                            let mut map = host.written_strms.lock().await;
                            let created = map
                                .insert((library_id.clone(), relative_path.clone()), content)
                                .is_none();
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "ok": true,
                                        "libraryId": library_id,
                                        "relativePath": relative_path,
                                        "bytes": bytes,
                                        "created": created
                                    }
                                })),
                            )
                        }
                        "host.strm.delete" => {
                            let library_id = params["libraryId"].as_str().unwrap_or("").to_owned();
                            let relative_path =
                                params["relativePath"].as_str().unwrap_or("").to_owned();
                            let mut map = host.written_strms.lock().await;
                            let deleted = map
                                .remove(&(library_id.clone(), relative_path.clone()))
                                .is_some();
                            host.deleted_strms
                                .lock()
                                .await
                                .push((library_id.clone(), relative_path.clone()));
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "ok": true,
                                        "deleted": deleted,
                                        "libraryId": library_id,
                                        "relativePath": relative_path
                                    }
                                })),
                            )
                        }
                        "host.strm.triggerScan" => {
                            let library_id = params["libraryId"].as_str().unwrap_or("").to_owned();
                            let paths: Vec<String> = params["paths"]
                                .as_array()
                                .map(|a| {
                                    a.iter()
                                        .filter_map(|v| v.as_str().map(str::to_owned))
                                        .collect()
                                })
                                .unwrap_or_default();
                            let deleted_paths: Vec<String> = params["deletedPaths"]
                                .as_array()
                                .map(|a| {
                                    a.iter()
                                        .filter_map(|v| v.as_str().map(str::to_owned))
                                        .collect()
                                })
                                .unwrap_or_default();
                            let queued = paths.len() + deleted_paths.len();
                            host.scan_calls
                                .lock()
                                .await
                                .push((library_id.clone(), paths, deleted_paths));
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "ok": true,
                                        "libraryId": library_id,
                                        "jobId": "scan-job-1",
                                        "queuedPaths": queued
                                    }
                                })),
                            )
                        }
                        "host.organizer.getNamingConfig" => {
                            if !host.hexgate_enabled {
                                return (
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    Json(json!({ "error": { "code": "HOST_UNAVAILABLE", "message": "hexgate unavailable" } })),
                                );
                            }
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "available": true,
                                        "movieTemplate": "{title} ({year})/{title} ({year}) [{quality}]{ext}",
                                        "tvTemplate": "{title} ({year})/Season {season}/{title} - S{season:02}E{episode:02}{ext}",
                                        "language": "zh-CN",
                                        "region": "CN"
                                    }
                                })),
                            )
                        }
                        "host.p115.listAccounts" => {
                            if !host.hexgate_enabled {
                                return (
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    Json(json!({ "error": { "code": "HOST_UNAVAILABLE", "message": "hexgate unavailable" } })),
                                );
                            }
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "accounts": [
                                            {
                                                "name": "primary",
                                                "uidMasked": "1234****78",
                                                "enabled": true,
                                                "isPrimary": true,
                                                "isGuest": false,
                                                "vipActive": true
                                            },
                                            {
                                                "name": "share-owner",
                                                "uidMasked": "9876****12",
                                                "enabled": true,
                                                "isPrimary": false,
                                                "isGuest": false,
                                                "vipActive": true
                                            }
                                        ]
                                    }
                                })),
                            )
                        }
                        "host.p115.getAccountProfile" => {
                            let acc = params
                                .get("accountName")
                                .and_then(Value::as_str)
                                .unwrap_or("primary");
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "accountName": acc,
                                        "userId": "12345678",
                                        "userName": format!("HostUser-{acc}"),
                                        "isVip": true,
                                        "spaceTotal": 1000000,
                                        "spaceUsed": 200000
                                    }
                                })),
                            )
                        }
                        "host.p115.createDir" => (
                            StatusCode::OK,
                            Json(json!({ "result": { "cid": "77665544" } })),
                        ),
                        "host.p115.listShareRecursive" => {
                            let share_code = params["shareCode"].as_str().unwrap_or("");
                            let self_shares = host.host_self_shares.lock().await;
                            let files = if let Some(list) = self_shares.get(share_code) {
                                list.iter()
                                    .map(|f| {
                                        json!({
                                            "fileId": f.file_id,
                                            "name": f.name,
                                            "relDir": f.rel_dir,
                                            "size": f.size,
                                            "sha1": f.sha1,
                                            "isDir": false
                                        })
                                    })
                                    .collect::<Vec<_>>()
                            } else {
                                vec![
                                    json!({
                                        "fileId": "ext-f1",
                                        "name": "Three.Body.S01E01.2160p.DV.mkv",
                                        "relDir": "Three.Body.2023",
                                        "size": 4_000_000_000u64,
                                        "sha1": "SHA1_HOST_EP01",
                                        "isDir": false
                                    }),
                                    json!({
                                        "fileId": "ext-f2",
                                        "name": "Three.Body.S01E02.2160p.DV.mkv",
                                        "relDir": "Three.Body.2023",
                                        "size": 4_100_000_000u64,
                                        "sha1": "SHA1_HOST_EP02",
                                        "isDir": false
                                    }),
                                ]
                            };
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "shareTitle": "Three.Body.2023.4K",
                                        "files": files
                                    }
                                })),
                            )
                        }
                        "host.p115.shareReceive" => {
                            let share_code = params["shareCode"].as_str().unwrap_or("");
                            let dst = params["dstDirId"].as_str().unwrap_or("");
                            let file_ids: Vec<String> = params["fileIds"]
                                .as_array()
                                .map(|a| {
                                    a.iter()
                                        .filter_map(|v| v.as_str().map(str::to_owned))
                                        .collect()
                                })
                                .unwrap_or_default();
                            let self_shares = host.host_self_shares.lock().await;
                            let mut temp_dir = host.host_temp_dir.lock().await;
                            for fid in file_ids {
                                let seq = host.host_next_seq.fetch_add(1, Ordering::Relaxed) + 1;
                                let (name, size, sha1) = if let Some(entry) = self_shares
                                    .get(share_code)
                                    .and_then(|list| list.iter().find(|f| f.file_id == fid))
                                {
                                    (entry.name.clone(), entry.size, entry.sha1.clone())
                                } else if fid == "ext-f1" {
                                    (
                                        "Three.Body.S01E01.2160p.DV.mkv".to_owned(),
                                        4_000_000_000u64,
                                        "SHA1_HOST_EP01".to_owned(),
                                    )
                                } else {
                                    (
                                        "Three.Body.S01E02.2160p.DV.mkv".to_owned(),
                                        4_100_000_000u64,
                                        "SHA1_HOST_EP02".to_owned(),
                                    )
                                };
                                temp_dir.insert(
                                    0,
                                    DriveFileEntry {
                                        fid: format!("host-temp-{seq}"),
                                        cid: dst.to_owned(),
                                        name,
                                        size,
                                        pick_code: format!("host-pc-{fid}"),
                                        sha1,
                                        is_dir: false,
                                    },
                                );
                            }
                            (StatusCode::OK, Json(json!({ "result": { "ok": true } })))
                        }
                        "host.p115.listDirFiles" => {
                            let files: Vec<Value> = host
                                .host_temp_dir
                                .lock()
                                .await
                                .iter()
                                .map(|f| {
                                    json!({
                                        "fid": f.fid,
                                        "pickCode": f.pick_code,
                                        "name": f.name,
                                        "size": f.size,
                                        "sha1": f.sha1,
                                        "updatedAt": 1_700_000_000i64
                                    })
                                })
                                .collect();
                            (
                                StatusCode::OK,
                                Json(json!({ "result": { "files": files } })),
                            )
                        }
                        "host.p115.shareSend" => {
                            let acc = params
                                .get("accountName")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            let file_ids: Vec<String> = params["fileIds"]
                                .as_array()
                                .map(|a| {
                                    a.iter()
                                        .filter_map(|v| v.as_str().map(str::to_owned))
                                        .collect()
                                })
                                .unwrap_or_default();
                            let duration = params.get("shareDurationDays").and_then(Value::as_i64);
                            host.host_share_send_calls
                                .lock()
                                .await
                                .push((acc, file_ids.clone(), duration));
                            let seq = host.host_next_seq.fetch_add(1, Ordering::Relaxed) + 1;
                            let new_code = format!("swself{seq:04}");
                            let new_rc = "s9k2".to_owned();
                            let temp_snapshot = host.host_temp_dir.lock().await.clone();
                            let mut share_entries = Vec::new();
                            for (i, tfid) in file_ids.iter().enumerate() {
                                if let Some(entry) = temp_snapshot.iter().find(|e| e.fid == *tfid) {
                                    share_entries.push(ShareFileEntry {
                                        file_id: format!("self-fid-{seq}-{i}"),
                                        name: entry.name.clone(),
                                        rel_dir: String::new(),
                                        rel_path: entry.name.clone(),
                                        size: entry.size,
                                        sha1: entry.sha1.clone(),
                                    });
                                }
                            }
                            host.host_self_shares
                                .lock()
                                .await
                                .insert(new_code.clone(), share_entries);
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "shareCode": new_code,
                                        "receiveCode": new_rc,
                                        "shareUrl": format!("https://115cdn.com/s/{new_code}?password={new_rc}"),
                                        "shareId": format!("sid-{seq}")
                                    }
                                })),
                            )
                        }
                        "host.p115.resolveDownloadUrl" => {
                            let acc = params
                                .get("accountName")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            let pc = params["pickCode"].as_str().unwrap_or("").to_owned();
                            let ua = params["userAgent"].as_str().unwrap_or("").to_owned();
                            host.host_download_calls
                                .lock()
                                .await
                                .push((acc, pc.clone(), ua.clone()));
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "url": format!("https://cdn.host.invalid/stream/{pc}?ua={ua}")
                                    }
                                })),
                            )
                        }
                        "host.p115.deleteFiles" => {
                            let file_ids: Vec<String> = params["fileIds"]
                                .as_array()
                                .map(|a| {
                                    a.iter()
                                        .filter_map(|v| v.as_str().map(str::to_owned))
                                        .collect()
                                })
                                .unwrap_or_default();
                            host.host_delete_calls.lock().await.push(file_ids.clone());
                            host.host_temp_dir
                                .lock()
                                .await
                                .retain(|e| !file_ids.iter().any(|id| id == &e.fid));
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "result": {
                                        "ok": true,
                                        "deletedCount": file_ids.len()
                                    }
                                })),
                            )
                        }
                        "host.p115.cleanRecycleBin" => (
                            StatusCode::OK,
                            Json(json!({ "result": { "ok": true, "cleanedCount": 0 } })),
                        ),
                        other => (
                            StatusCode::NOT_FOUND,
                            Json(json!({ "error": { "code": "METHOD_NOT_FOUND", "message": other } })),
                        ),
                    }
                },
            ),
        )
        .with_state((expected_token, state));

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    })
}

struct MockP115Backend {
    share_files: Vec<ShareFileEntry>,
    temp_dir: Mutex<Vec<DriveFileEntry>>,
    receive_calls: Mutex<Vec<String>>,
    download_calls: Mutex<Vec<(String, String)>>,
    delete_calls: Mutex<Vec<Vec<String>>>,
    next_fid: AtomicU64,
}

impl MockP115Backend {
    fn new() -> Self {
        Self {
            share_files: vec![
                ShareFileEntry {
                    file_id: "sf-1".to_owned(),
                    name: "Three.Body.S01E01.2160p.DV.mkv".to_owned(),
                    rel_dir: "Three.Body.2023".to_owned(),
                    rel_path: "Three.Body.2023/Three.Body.S01E01.2160p.DV.mkv".to_owned(),
                    size: 4_000_000_000,
                    sha1: "SHA1_EP01".to_owned(),
                },
                ShareFileEntry {
                    file_id: "sf-2".to_owned(),
                    name: "Three.Body.S01E02.2160p.DV.mkv".to_owned(),
                    rel_dir: "Three.Body.2023".to_owned(),
                    rel_path: "Three.Body.2023/Three.Body.S01E02.2160p.DV.mkv".to_owned(),
                    size: 4_100_000_000,
                    sha1: "SHA1_EP02".to_owned(),
                },
                ShareFileEntry {
                    file_id: "sf-3".to_owned(),
                    name: "Three.Body.S01E03.2160p.DV.mkv".to_owned(),
                    rel_dir: "Three.Body.2023".to_owned(),
                    rel_path: "Three.Body.2023/Three.Body.S01E03.2160p.DV.mkv".to_owned(),
                    size: 4_200_000_000,
                    sha1: "SHA1_EP03".to_owned(),
                },
                ShareFileEntry {
                    file_id: "sf-sample".to_owned(),
                    name: "sample.mkv".to_owned(),
                    rel_dir: "Three.Body.2023".to_owned(),
                    rel_path: "Three.Body.2023/sample.mkv".to_owned(),
                    size: 2_000_000,
                    sha1: "SHA1_SAMPLE".to_owned(),
                },
                ShareFileEntry {
                    file_id: "sf-sub".to_owned(),
                    name: "Three.Body.S01E01.ass".to_owned(),
                    rel_dir: "Three.Body.2023".to_owned(),
                    rel_path: "Three.Body.2023/Three.Body.S01E01.ass".to_owned(),
                    size: 120_000,
                    sha1: "SHA1_SUB".to_owned(),
                },
            ],
            temp_dir: Mutex::new(Vec::new()),
            receive_calls: Mutex::new(Vec::new()),
            download_calls: Mutex::new(Vec::new()),
            delete_calls: Mutex::new(Vec::new()),
            next_fid: AtomicU64::new(100),
        }
    }
}

impl P115Backend for MockP115Backend {
    fn test_connection<'a>(&'a self, _cookie: &'a str) -> P115Future<'a, AccountProfile> {
        Box::pin(async move {
            Ok(AccountProfile {
                user_id: "12345".to_owned(),
                user_name: "LuxTester".to_owned(),
                is_vip: true,
                level_name: "超级 VIP".to_owned(),
            })
        })
    }

    fn create_dir<'a>(
        &'a self,
        _cookie: &'a str,
        _parent_cid: &'a str,
        _name: &'a str,
    ) -> P115Future<'a, String> {
        Box::pin(async move { Ok("99887766".to_owned()) })
    }

    fn list_share_recursive<'a>(
        &'a self,
        _cookie: &'a str,
        share_code: &'a str,
        receive_code: &'a str,
        _max_depth: usize,
    ) -> P115Future<'a, ShareBrowseResult> {
        Box::pin(async move {
            Ok(ShareBrowseResult {
                share_code: share_code.to_owned(),
                receive_code: receive_code.to_owned(),
                share_title: "Three.Body.2023.4K".to_owned(),
                files: self.share_files.clone(),
                truncated: false,
            })
        })
    }

    fn share_receive<'a>(
        &'a self,
        _cookie: &'a str,
        _share_code: &'a str,
        _receive_code: &'a str,
        dst_dir_id: &'a str,
        file_ids: &'a [String],
    ) -> P115Future<'a, ()> {
        Box::pin(async move {
            let mut temp_dir = self.temp_dir.lock().await;
            let mut calls = self.receive_calls.lock().await;
            for fid in file_ids {
                calls.push(fid.clone());
                let Some(entry) = self.share_files.iter().find(|f| f.file_id == *fid) else {
                    return Err(P115Error::NotFound(format!("share file {fid} not found")));
                };
                let seq = self.next_fid.fetch_add(1, Ordering::Relaxed);
                temp_dir.insert(
                    0,
                    DriveFileEntry {
                        fid: format!("temp-fid-{seq}"),
                        cid: dst_dir_id.to_owned(),
                        name: entry.name.clone(),
                        size: entry.size,
                        pick_code: format!("pc-{}", entry.file_id),
                        sha1: entry.sha1.clone(),
                        is_dir: false,
                    },
                );
            }
            Ok(())
        })
    }

    fn share_send<'a>(
        &'a self,
        _cookie: &'a str,
        file_ids: &'a [String],
        receive_code: Option<&'a str>,
        _share_duration_days: Option<i64>,
    ) -> P115Future<'a, ShareSendResult> {
        Box::pin(async move {
            let seq = self.next_fid.fetch_add(1, Ordering::Relaxed);
            let share_code = format!("swmockself{seq}");
            let rc = receive_code.unwrap_or("abcd").to_owned();
            let _ = file_ids;
            Ok(ShareSendResult {
                share_url: format!("https://115cdn.com/s/{share_code}?password={rc}"),
                share_code,
                receive_code: rc,
                share_id: format!("mock-sid-{seq}"),
            })
        })
    }

    fn list_dir_files<'a>(
        &'a self,
        _cookie: &'a str,
        _cid: &'a str,
        _limit: usize,
    ) -> P115Future<'a, Vec<DriveFileEntry>> {
        Box::pin(async move { Ok(self.temp_dir.lock().await.clone()) })
    }

    fn download_url_with_ua<'a>(
        &'a self,
        _cookie: &'a str,
        pick_code: &'a str,
        user_agent: &'a str,
    ) -> P115Future<'a, String> {
        Box::pin(async move {
            self.download_calls
                .lock()
                .await
                .push((pick_code.to_owned(), user_agent.to_owned()));
            Ok(format!(
                "https://cdn.example.invalid/stream/{pick_code}?ua={user_agent}"
            ))
        })
    }

    fn delete_files<'a>(&'a self, _cookie: &'a str, file_ids: &'a [String]) -> P115Future<'a, ()> {
        Box::pin(async move {
            self.delete_calls.lock().await.push(file_ids.to_vec());
            let mut temp_dir = self.temp_dir.lock().await;
            temp_dir.retain(|entry| !file_ids.iter().any(|id| id == &entry.fid));
            Ok(())
        })
    }

    fn clean_recycle_bin<'a>(&'a self, _cookie: &'a str, _password: &'a str) -> P115Future<'a, ()> {
        Box::pin(async move { Ok(()) })
    }
}

async fn wait_for_socket(path: &std::path::Path) {
    for _ in 0..80 {
        if path.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for UDS socket {}", path.display());
}

#[tokio::test]
async fn p115_void_full_uds_workflow_preview_commit_resolve_lru_reorganize_and_delete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let host_sock = dir.path().join("host-rpc.sock");
    let plugin_sock = dir.path().join("p115-void.sock");
    let state_dir = dir.path().join("state");

    let host_state = Arc::new(MockHostState::default());
    let host_task = spawn_mock_host_uds(
        host_sock.clone(),
        "test-host-token".to_owned(),
        Arc::clone(&host_state),
    )
    .await;
    wait_for_socket(&host_sock).await;

    let host_client = HostRpcClient::new(&host_sock, "test-host-token").expect("host client");
    let host_gateway = Arc::new(UdsHostGateway::new(Some(host_client)));
    let mock_p115 = Arc::new(MockP115Backend::new());
    let p115_dyn: Arc<dyn P115Backend> = mock_p115.clone();
    let service = Arc::new(
        P115VoidService::with_backend(state_dir.clone(), host_gateway, p115_dyn)
            .expect("init p115 void service"),
    );

    let uds_args = UdsCliArgs {
        socket_path: plugin_sock.clone(),
        state_dir: state_dir.clone(),
        watch_stdin: false,
        allow_standalone: true,
        host_socket: Some(host_sock.clone()),
    };
    let ui_router = build_ui_router(Arc::clone(&service));
    let rpc_service = Arc::clone(&service);
    let plugin_task = tokio::spawn(async move {
        serve_uds_rpc_with_ui(
            uds_args,
            move |req| {
                let svc = Arc::clone(&rpc_service);
                async move { svc.handle_rpc(req).await }
            },
            ui_router,
        )
        .await
    });
    wait_for_socket(&plugin_sock).await;

    let client = reqwest::Client::builder()
        .unix_socket(plugin_sock.clone())
        .no_proxy()
        .build()
        .expect("uds http client");

    // 1. Health before configuration stays `ok` (the workbench must stay reachable so the admin
    //    can configure it) while `configured: false` reports the missing setup.
    let health: Value = client
        .get("http://localhost/v1/health")
        .send()
        .await
        .expect("health")
        .json()
        .await
        .expect("health json");
    assert_eq!(health["status"], "ok");
    assert_eq!(health["configured"], false);

    // 2. UI root injects X-Lux-Plugin-Ui-Base meta tag.
    let ui_html = client
        .get("http://localhost/ui/")
        .header(
            "X-Lux-Plugin-Ui-Base",
            "/api/v1/admin/plugins/org.lux.p115-void/ui",
        )
        .send()
        .await
        .expect("ui html")
        .text()
        .await
        .expect("ui html text");
    assert!(ui_html.contains(
        r#"<meta name="lux-ui-base" content="/api/v1/admin/plugins/org.lux.p115-void/ui">"#
    ));

    // 3. Configure 115 cookie + tempDirCid + LRU max items = 2.
    let settings_resp = client
        .put("http://localhost/ui/api/settings")
        .json(&json!({
            "cookie": "UID=12345_A1_1; CID=67890; SEID=supersecretseid9999",
            "tempDirCid": "99887766",
            "cleanupPolicy": "LRU_POOL",
            "lruMaxItems": 2,
            "lruMaxGb": 50,
            "urlCacheTtlSecs": 300
        }))
        .send()
        .await
        .expect("update settings");
    assert_eq!(settings_resp.status(), StatusCode::OK);
    let settings_body: Value = settings_resp.json().await.expect("settings json");
    assert_eq!(settings_body["settings"]["cookieConfigured"], true);
    let masked = settings_body["settings"]["cookieMasked"]
        .as_str()
        .unwrap_or("");
    assert!(!masked.contains("supersecretseid9999"));
    assert_eq!(settings_body["settings"]["tempDirCid"], "99887766");

    // 4. Health after configuration -> ok.
    let health_ok: Value = client
        .get("http://localhost/v1/health")
        .send()
        .await
        .expect("health ok")
        .json()
        .await
        .expect("health ok json");
    assert_eq!(health_ok["status"], "ok");
    assert_eq!(health_ok["configured"], true);

    // 5. Preview share link -> auto TMDB match + filter sample & subtitle.
    let preview_resp = client
        .post("http://localhost/ui/api/shares/preview")
        .json(&json!({
            "linksText": "https://115cdn.com/s/sw3test001?password=abcd",
            "libraryId": "lib-tv",
            "autoMatchMetadata": true
        }))
        .send()
        .await
        .expect("preview");
    assert_eq!(preview_resp.status(), StatusCode::OK);
    let preview: Value = preview_resp.json().await.expect("preview json");
    let items = preview["items"].as_array().expect("items array");
    assert_eq!(items.len(), 5);
    let selected_items: Vec<&Value> = items
        .iter()
        .filter(|i| i["selected"].as_bool() == Some(true))
        .collect();
    assert_eq!(selected_items.len(), 3);
    assert_eq!(
        selected_items[0]["relativePath"],
        "三体 (2023) [tmdbid=201834]/Season 01/三体 - S01E01 - [2160p DV].strm"
    );
    let skipped_count = items
        .iter()
        .filter(|i| i["status"].as_str() == Some("SKIPPED"))
        .count();
    assert_eq!(skipped_count, 2);

    // 6. Commit selected items -> writes 3 STRMs via host.strm.upsert + triggers scan.
    let commit_items: Vec<Value> = selected_items
        .iter()
        .map(|i| {
            json!({
                "shareCode": i["shareCode"],
                "receiveCode": i["receiveCode"],
                "shareTitle": i["shareTitle"],
                "fileId": i["fileId"],
                "fileName": i["fileName"],
                "relPath": i["relPath"],
                "size": i["size"],
                "sha1": i["sha1"],
                "mediaKind": i["mediaKind"],
                "title": i["title"],
                "originalTitle": i["originalTitle"],
                "year": i["year"],
                "tmdbId": i["tmdbId"],
                "season": i["season"],
                "episode": i["episode"],
                "resolution": i["resolution"],
                "edition": i["edition"],
                "relativePath": i["relativePath"],
                "overwrite": false
            })
        })
        .collect();
    let commit_resp = client
        .post("http://localhost/ui/api/shares/commit")
        .json(&json!({
            "libraryId": "lib-tv",
            "libraryName": "剧集虚空库",
            "items": commit_items,
            "triggerScan": true
        }))
        .send()
        .await
        .expect("commit");
    assert_eq!(commit_resp.status(), StatusCode::OK);
    let commit_body: Value = commit_resp.json().await.expect("commit json");
    assert_eq!(commit_body["createdCount"], 3);
    assert_eq!(commit_body["failed"].as_array().map(Vec::len), Some(0));
    let record_ids: Vec<String> = commit_body["recordIds"]
        .as_array()
        .expect("recordIds")
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(record_ids.len(), 3);

    {
        let written = host_state.written_strms.lock().await;
        assert_eq!(written.len(), 3);
        for content in written.values() {
            assert!(content.starts_with("lux-plugin://org.lux.p115-void/v1/"));
        }
        let scans = host_state.scan_calls.lock().await;
        assert_eq!(scans.len(), 1);
        assert_eq!(scans[0].0, "lib-tv");
        assert_eq!(scans[0].1.len(), 3);
    }

    // 7. Resolve record 1 with Infuse/7.7 -> cold transfer + UA-bound downurl.
    let target_1 = format!("lux-plugin://org.lux.p115-void/v1/{}", record_ids[0]);
    let resolve_1: Value = client
        .post("http://localhost/v1/rpc/strm.resolve")
        .json(&json!({
            "target": target_1,
            "userAgent": "Infuse/7.7"
        }))
        .send()
        .await
        .expect("resolve 1")
        .json()
        .await
        .expect("resolve 1 json");
    assert_eq!(resolve_1["result"]["status"], "RESOLVED");
    assert_eq!(
        resolve_1["result"]["url"],
        "https://cdn.example.invalid/stream/pc-sf-1?ua=Infuse/7.7"
    );
    assert_eq!(mock_p115.receive_calls.lock().await.len(), 1);
    assert_eq!(mock_p115.download_calls.lock().await.len(), 1);

    // 8. Second resolve with same UA hits URL cache (0 extra 115 API calls).
    let resolve_1_cached: Value = client
        .post("http://localhost/v1/rpc/strm.resolve")
        .json(&json!({
            "target": target_1,
            "userAgent": "Infuse/7.7"
        }))
        .send()
        .await
        .expect("resolve 1 cached")
        .json()
        .await
        .expect("resolve 1 cached json");
    assert_eq!(
        resolve_1_cached["result"]["url"],
        resolve_1["result"]["url"]
    );
    assert_eq!(mock_p115.receive_calls.lock().await.len(), 1);
    assert_eq!(mock_p115.download_calls.lock().await.len(), 1);

    // 9. Resolve record 1 with different UA -> hits temp-dir cache without extra share_receive.
    let resolve_1_vlc: Value = client
        .post("http://localhost/v1/rpc/strm.resolve")
        .json(&json!({
            "target": target_1,
            "userAgent": "VLC/3.0"
        }))
        .send()
        .await
        .expect("resolve 1 vlc")
        .json()
        .await
        .expect("resolve 1 vlc json");
    assert_eq!(
        resolve_1_vlc["result"]["url"],
        "https://cdn.example.invalid/stream/pc-sf-1?ua=VLC/3.0"
    );
    assert_eq!(mock_p115.receive_calls.lock().await.len(), 1);
    assert_eq!(mock_p115.download_calls.lock().await.len(), 2);

    // 10. Resolve record 2 and record 3 -> lruMaxItems=2 evicts record 1's temp fid!
    let target_2 = format!("lux-plugin://org.lux.p115-void/v1/{}", record_ids[1]);
    let resolve_2: Value = client
        .post("http://localhost/v1/rpc/strm.resolve")
        .json(&json!({ "target": target_2, "userAgent": "Infuse/7.7" }))
        .send()
        .await
        .expect("resolve 2")
        .json()
        .await
        .expect("resolve 2 json");
    assert_eq!(resolve_2["result"]["status"], "RESOLVED");
    assert_eq!(mock_p115.delete_calls.lock().await.len(), 0);

    let target_3 = format!("lux-plugin://org.lux.p115-void/v1/{}", record_ids[2]);
    let resolve_3: Value = client
        .post("http://localhost/v1/rpc/strm.resolve")
        .json(&json!({ "target": target_3, "userAgent": "Infuse/7.7" }))
        .send()
        .await
        .expect("resolve 3")
        .json()
        .await
        .expect("resolve 3 json");
    assert_eq!(resolve_3["result"]["status"], "RESOLVED");
    {
        let deletes = mock_p115.delete_calls.lock().await;
        assert_eq!(deletes.len(), 1);
        assert_eq!(deletes[0], vec!["temp-fid-100".to_owned()]);
    }

    // 11. Foreign lux-plugin:// scheme returns UNSUPPORTED.
    let foreign: Value = client
        .post("http://localhost/v1/rpc/strm.resolve")
        .json(&json!({ "target": "lux-plugin://org.lux.other/v1/abc" }))
        .send()
        .await
        .expect("foreign")
        .json()
        .await
        .expect("foreign json");
    assert_eq!(foreign["result"]["status"], "UNSUPPORTED");

    // 12. Reorganize record 1 title -> writes new path, deletes old path, triggers scan.
    let reorg_resp = client
        .post("http://localhost/ui/api/ledger/reorganize")
        .json(&json!({
            "items": [{
                "recordId": record_ids[0],
                "mediaKind": "SERIES",
                "title": "三体剧版",
                "year": 2023,
                "tmdbId": "201834",
                "season": 1,
                "episode": 1,
                "resolution": "2160p",
                "edition": "DV",
                "overwrite": true
            }]
        }))
        .send()
        .await
        .expect("reorganize");
    assert_eq!(reorg_resp.status(), StatusCode::OK);
    let reorg: Value = reorg_resp.json().await.expect("reorg json");
    assert_eq!(reorg["updatedCount"], 1);
    assert_eq!(reorg["renamedCount"], 1);
    {
        let written = host_state.written_strms.lock().await;
        assert!(
            written.contains_key(&(
                "lib-tv".to_owned(),
                "三体剧版 (2023) [tmdbid=201834]/Season 01/三体剧版 - S01E01 - [2160p DV].strm"
                    .to_owned()
            ))
        );
        assert!(!written.contains_key(&(
            "lib-tv".to_owned(),
            "三体 (2023) [tmdbid=201834]/Season 01/三体 - S01E01 - [2160p DV].strm".to_owned()
        )));
    }

    // 13. Delete record 2 -> deletes STRM and removes from ledger.
    let del_resp = client
        .post("http://localhost/ui/api/ledger/delete")
        .json(&json!({
            "recordIds": [record_ids[1]],
            "deleteStrmFiles": true,
            "triggerScan": true
        }))
        .send()
        .await
        .expect("delete");
    assert_eq!(del_resp.status(), StatusCode::OK);
    let del: Value = del_resp.json().await.expect("del json");
    assert_eq!(del["deletedCount"], 1);

    let ledger: Value = client
        .get("http://localhost/ui/api/ledger")
        .send()
        .await
        .expect("ledger")
        .json()
        .await
        .expect("ledger json");
    assert_eq!(ledger["stats"]["recordCount"], 2);

    // 14. Graceful shutdown.
    let shutdown = client
        .post("http://localhost/v1/lifecycle/shutdown")
        .send()
        .await
        .expect("shutdown");
    assert_eq!(shutdown.status(), StatusCode::OK);
    plugin_task
        .await
        .expect("join plugin task")
        .expect("serve uds ok");
    host_task.abort();
}

#[tokio::test]
async fn p115_client_http_endpoints_work_against_mock_http_server() {
    let app = Router::new()
        .route(
            "/user",
            get(|headers: HeaderMap| async move {
                let cookie = headers
                    .get("cookie")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if !cookie.contains("UID=123") {
                    return Json(json!({ "state": false, "errno": 99, "error": "not logged in" }));
                }
                Json(json!({
                    "state": true,
                    "data": {
                        "user_id": "123",
                        "user_name": "MockUser",
                        "is_privilege": 1
                    }
                }))
            }),
        )
        .route(
            "/share/snap",
            get(|Query(q): Query<std::collections::HashMap<String, String>>| async move {
                let cid = q.get("cid").map(String::as_str).unwrap_or("0");
                if cid == "0" {
                    Json(json!({
                        "state": true,
                        "data": {
                            "count": 1,
                            "shareinfo": { "share_title": "RootShare" },
                            "list": [
                                { "cid": "sub-1", "n": "Season 01", "fc": 0 }
                            ]
                        }
                    }))
                } else {
                    Json(json!({
                        "state": true,
                        "data": {
                            "count": 1,
                            "list": [
                                { "fid": "f-101", "n": "Ep01.mkv", "s": 2_000_000_000u64, "sha": "ABC123" }
                            ]
                        }
                    }))
                }
            }),
        )
        .route(
            "/files/add",
            post(|| async move { Json(json!({ "state": true, "cid": "dir-999" })) }),
        )
        .route(
            "/share/receive",
            post(|| async move { Json(json!({ "state": true })) }),
        )
        .route(
            "/share/send",
            post(|| async move {
                Json(json!({
                    "state": true,
                    "data": {
                        "share_code": "swcreated01",
                        "receive_code": "z9x8",
                        "share_url": "https://115cdn.com/s/swcreated01?password=z9x8",
                        "share_id": "share-id-1"
                    }
                }))
            }),
        )
        .route(
            "/files",
            get(|| async move {
                Json(json!({
                    "state": true,
                    "cid": "dir-999",
                    "data": [
                        { "fid": "tf-1", "cid": "dir-999", "n": "Ep01.mkv", "s": 2_000_000_000u64, "pc": "pick1", "sha": "ABC123" }
                    ]
                }))
            }),
        )
        .route(
            "/rb/delete",
            post(|| async move { Json(json!({ "state": true })) }),
        )
        .route(
            "/rb/clean",
            post(|| async move { Json(json!({ "state": true })) }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tcp");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let base = format!("http://{addr}");
    let endpoints = P115Endpoints {
        user_info: format!("{base}/user"),
        share_snap: format!("{base}/share/snap"),
        share_receive: format!("{base}/share/receive"),
        share_send: format!("{base}/share/send"),
        file_list: format!("{base}/files"),
        dir_add: format!("{base}/files/add"),
        file_delete: format!("{base}/rb/delete"),
        recycle_clean: format!("{base}/rb/clean"),
        download_get_url: format!("{base}/downurl"),
    };
    let client = P115Client::new(endpoints).expect("client");
    let cookie = "UID=123_A1_1; CID=456; SEID=7890abcdef";

    let profile = client.test_connection(cookie).await.expect("profile");
    assert_eq!(profile.user_id, "123");
    assert!(profile.is_vip);

    let created_cid = client
        .create_dir(cookie, "0", "Lux-Void-Temp")
        .await
        .expect("create_dir");
    assert_eq!(created_cid, "dir-999");

    let browse = client
        .list_share_recursive(cookie, "swmock01", "1234", 4)
        .await
        .expect("browse");
    assert_eq!(browse.share_title, "RootShare");
    assert_eq!(browse.files.len(), 1);
    assert_eq!(browse.files[0].rel_path, "Season 01/Ep01.mkv");

    client
        .share_receive(cookie, "swmock01", "1234", "dir-999", &["f-101".to_owned()])
        .await
        .expect("receive");

    let files = client
        .list_dir_files(cookie, "dir-999", 50)
        .await
        .expect("list_dir");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].pick_code, "pick1");

    client
        .delete_files(cookie, &["tf-1".to_owned()])
        .await
        .expect("delete");
    let sent = client
        .share_send(cookie, &["tf-1".to_owned()], None, Some(-1))
        .await
        .expect("share_send");
    assert_eq!(sent.share_code, "swcreated01");
    assert_eq!(sent.receive_code, "z9x8");
    client.clean_recycle_bin(cookie, "").await.expect("clean");

    server.abort();
}

#[tokio::test]
async fn adr060_host_naming_host_p115_proxy_and_self_rehosting_work_without_plugin_cookie() {
    let dir = tempfile::tempdir().expect("tempdir");
    let host_sock = dir.path().join("host-hexgate.sock");
    let plugin_sock = dir.path().join("p115-void-hexgate.sock");
    let state_dir = dir.path().join("state");

    let host_state = Arc::new(MockHostState {
        hexgate_enabled: true,
        ..Default::default()
    });
    let host_task = spawn_mock_host_uds(
        host_sock.clone(),
        "hexgate-token".to_owned(),
        Arc::clone(&host_state),
    )
    .await;
    wait_for_socket(&host_sock).await;

    let host_client = HostRpcClient::new(&host_sock, "hexgate-token").expect("host client");
    let host_gateway = Arc::new(UdsHostGateway::new(Some(host_client)));
    let mock_p115 = Arc::new(MockP115Backend::new());
    let service = Arc::new(
        P115VoidService::with_backend(state_dir.clone(), host_gateway, mock_p115.clone())
            .expect("init service"),
    );

    let uds_args = UdsCliArgs {
        socket_path: plugin_sock.clone(),
        state_dir: state_dir.clone(),
        watch_stdin: false,
        allow_standalone: true,
        host_socket: Some(host_sock.clone()),
    };
    let ui_router = build_ui_router(Arc::clone(&service));
    let rpc_service = Arc::clone(&service);
    let plugin_task = tokio::spawn(async move {
        serve_uds_rpc_with_ui(
            uds_args,
            move |req| {
                let svc = Arc::clone(&rpc_service);
                async move { svc.handle_rpc(req).await }
            },
            ui_router,
        )
        .await
    });
    wait_for_socket(&plugin_sock).await;

    let client = reqwest::Client::builder()
        .unix_socket(plugin_sock.clone())
        .no_proxy()
        .build()
        .expect("uds http client");

    // 1. Bootstrap reports host naming & host 115 accounts with zero plugin cookie configured.
    let boot: Value = client
        .get("http://localhost/ui/api/bootstrap")
        .send()
        .await
        .expect("bootstrap")
        .json()
        .await
        .expect("bootstrap json");
    assert_eq!(boot["usingHostNaming"], true);
    assert_eq!(boot["hostP115Available"], true);
    assert_eq!(boot["hostAccounts"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        boot["effectiveTemplates"]["series"],
        "{title} ({year})/Season {season}/{title} - S{season:02}E{episode:02}.strm"
    );

    // 2. Create temp dir through host 115 proxy with zero plugin cookie, and set shareOwnerAccountName.
    let set_resp = client
        .put("http://localhost/ui/api/settings")
        .json(&json!({
            "accountMode": "HOST",
            "hostAccountName": "primary",
            "shareOwnerAccountName": "share-owner",
            "createTempDirName": "LuxVoidTemp"
        }))
        .send()
        .await
        .expect("settings");
    assert_eq!(set_resp.status(), StatusCode::OK);
    let set_body: Value = set_resp.json().await.expect("settings json");
    assert_eq!(set_body["settings"]["cookieConfigured"], false);
    assert_eq!(set_body["settings"]["tempDirCid"], "77665544");

    // 3. Health is now configured=true even though plugin cookie is empty!
    let health: Value = client
        .get("http://localhost/v1/health")
        .send()
        .await
        .expect("health")
        .json()
        .await
        .expect("health json");
    assert_eq!(health["configured"], true);

    // 4. Preview uses host naming template (Season 1 instead of Season 01) & host 115 share browse.
    let preview: Value = client
        .post("http://localhost/ui/api/shares/preview")
        .json(&json!({
            "linksText": "https://115cdn.com/s/swext001?password=1234",
            "libraryId": "lib-tv",
            "autoMatchMetadata": true
        }))
        .send()
        .await
        .expect("preview")
        .json()
        .await
        .expect("preview json");
    let items = preview["items"].as_array().expect("items");
    assert_eq!(items.len(), 2);
    assert_eq!(
        items[0]["relativePath"],
        "三体 (2023)/Season 1/三体 - S01E01.strm"
    );

    // 5. Commit with DIRECT_REFERENCE first, then one-click rehostBatch -> rewrites ledger to self-hosted share!
    let commit_items: Vec<Value> = items
        .iter()
        .map(|i| {
            json!({
                "shareCode": i["shareCode"],
                "receiveCode": i["receiveCode"],
                "shareTitle": i["shareTitle"],
                "fileId": i["fileId"],
                "fileName": i["fileName"],
                "relPath": i["relPath"],
                "size": i["size"],
                "sha1": i["sha1"],
                "mediaKind": i["mediaKind"],
                "title": i["title"],
                "originalTitle": i["originalTitle"],
                "year": i["year"],
                "tmdbId": i["tmdbId"],
                "season": i["season"],
                "episode": i["episode"],
                "resolution": i["resolution"],
                "edition": i["edition"],
                "relativePath": i["relativePath"],
                "overwrite": false
            })
        })
        .collect();
    let commit_body: Value = client
        .post("http://localhost/ui/api/shares/commit")
        .json(&json!({
            "libraryId": "lib-tv",
            "libraryName": "剧集虚空库",
            "importMode": "DIRECT_REFERENCE",
            "items": commit_items,
            "triggerScan": true
        }))
        .send()
        .await
        .expect("commit")
        .json()
        .await
        .expect("commit json");
    assert_eq!(commit_body["createdCount"], 2);
    assert_eq!(commit_body["selfHostedCount"], 0);
    let record_id_0 = commit_body["recordIds"][0]
        .as_str()
        .expect("rec 0")
        .to_owned();

    let ledger_before: Value = client
        .get("http://localhost/ui/api/ledger")
        .send()
        .await
        .expect("ledger before")
        .json()
        .await
        .expect("ledger before json");
    let batch_id = ledger_before["batches"][0]["batchId"]
        .as_str()
        .expect("batchId")
        .to_owned();
    assert_eq!(ledger_before["batches"][0]["selfHosted"], false);
    let strms_before = host_state.written_strms.lock().await.clone();

    // 6. Trigger one-click rehostBatch -> uses share-owner account, creates duration=-1 share,
    //    deletes temp files, updates ledger without touching STRM files!
    let rehost_resp = client
        .post("http://localhost/ui/api/ledger/rehost")
        .json(&json!({ "batchId": batch_id }))
        .send()
        .await
        .expect("rehost");
    assert_eq!(rehost_resp.status(), StatusCode::OK);
    let rehost_body: Value = rehost_resp.json().await.expect("rehost json");
    assert_eq!(rehost_body["rehostedCount"], 2);
    assert_eq!(rehost_body["failedCount"], 0);
    let new_share_code = rehost_body["newShareCodes"][0]
        .as_str()
        .expect("new share code")
        .to_owned();
    assert!(new_share_code.starts_with("swself"));

    {
        let sends = host_state.host_share_send_calls.lock().await;
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0.as_deref(), Some("share-owner"));
        assert_eq!(sends[0].1.len(), 2);
        assert_eq!(sends[0].2, Some(-1));
        assert!(host_state.host_temp_dir.lock().await.is_empty());
        assert_eq!(*host_state.written_strms.lock().await, strms_before);
    }

    let ledger_after: Value = client
        .get("http://localhost/ui/api/ledger")
        .send()
        .await
        .expect("ledger after")
        .json()
        .await
        .expect("ledger after json");
    assert_eq!(ledger_after["batches"][0]["selfHosted"], true);
    assert_eq!(ledger_after["batches"][0]["shareCode"], new_share_code);
    assert_eq!(ledger_after["batches"][0]["originShareCode"], "swext001");

    // 7. Playback resolves from the NEW self-owned share via host 115 proxy using `primary` account!
    let resolve: Value = client
        .post("http://localhost/v1/rpc/strm.resolve")
        .json(&json!({
            "target": format!("lux-plugin://org.lux.p115-void/v1/{record_id_0}"),
            "userAgent": "Infuse/8.0"
        }))
        .send()
        .await
        .expect("resolve")
        .json()
        .await
        .expect("resolve json");
    assert_eq!(resolve["result"]["status"], "RESOLVED");
    let url = resolve["result"]["url"].as_str().unwrap_or("");
    assert!(url.starts_with("https://cdn.host.invalid/stream/host-pc-self-fid-"));
    assert_eq!(mock_p115.receive_calls.lock().await.len(), 0);
    assert_eq!(
        host_state.host_download_calls.lock().await[0].0.as_deref(),
        Some("primary")
    );

    let _ = client
        .post("http://localhost/v1/lifecycle/shutdown")
        .send()
        .await;
    plugin_task
        .await
        .expect("join plugin")
        .expect("serve uds ok");
    host_task.abort();
}
