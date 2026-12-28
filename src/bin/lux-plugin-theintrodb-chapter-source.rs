use std::{
    collections::HashMap,
    env,
    io::{self, BufRead, Read},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use flate2::read::GzDecoder;
use luxd::{
    application::plugin_protocol::{
        CHAPTER_LOOKUP_CAPABILITY, CHAPTER_LOOKUP_METHOD, ChapterDetectMarkerType,
        ChapterDetectRpcMarker, ChapterLookupRpcEpisode, ChapterLookupRpcRequest, PluginRequest,
        PluginResponse, PluginRpcError,
    },
    network::client_builder_from_env,
};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    time::sleep,
};

const PLUGIN_ID: &str = "org.lux.theintrodb-chapter-source";
const PLUGIN_NAME: &str = "在线片头片尾章节源（IntroDB + TheIntroDB）";
const INTRODB_API_BASE: &str = "https://api.introdb.app/segments";
const INTRODB_EXPORT_BASE: &str = "https://data.introdb.app/latest";
const THEINTRODB_API_BASE: &str = "https://api.theintrodb.org/v4/media";
const MAX_EPISODES: usize = 64;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_EXPORT_MANIFEST_BYTES: usize = 64 * 1024;
const MAX_EXPORT_GZIP_BYTES: usize = 32 * 1024 * 1024;
const MAX_EXPORT_CSV_BYTES: usize = 128 * 1024 * 1024;
const MAX_MEDIA_MILLISECONDS: i64 = 3_600_000_000;
const MIN_INTRO_DURATION_MS: i64 = 2_000;
const MAX_CONFIG_BYTES: usize = 32 * 1024;
const INTRODB_MIN_REQUEST_INTERVAL: Duration = Duration::from_millis(150);
const THEINTRODB_MIN_REQUEST_INTERVAL: Duration = Duration::from_millis(350);
const THEINTRODB_AUTH_MIN_REQUEST_INTERVAL: Duration = Duration::from_millis(120);
const INTRODB_EXPORT_REFRESH_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const INTRODB_EXPORT_FAILURE_COOLDOWN: Duration = Duration::from_secs(60 * 60);
const INTRODB_EXPORT_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(25);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RETRIES: usize = 2;
/// Overall wall-clock budget per `chapters.lookup` RPC, strictly below the host's 60s timeout so
/// slow upstreams return a structured result/error instead of killing the persistent process.
const MAX_RPC_BUDGET: Duration = Duration::from_secs(45);
const MAX_REQUEST_LINE_BYTES: usize = 1024 * 1024;
const MAX_CONSECUTIVE_UPSTREAM_FAILURES: usize = 3;
const LONG_RATE_LIMIT_THRESHOLD_SECS: u64 = 30;
const MIN_RATE_LIMIT_COOLDOWN_SECS: u64 = 60;
const DEFAULT_RATE_LIMIT_COOLDOWN_SECS: u64 = 60 * 60;
const MAX_RATE_LIMIT_COOLDOWN_SECS: u64 = 7 * 24 * 60 * 60;
const TICKS_PER_MILLISECOND: i64 = 10_000;
const INTRODB_EXPORT_MANIFEST_FILE: &str = "manifest.json";
const INTRODB_EXPORT_SEGMENTS_FILE: &str = "segments.csv.gz";
const INTRODB_EXPORT_SEGMENTLESS_FILE: &str = "segmentless.csv.gz";

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LookupRpcResponse {
    markers: Vec<ChapterDetectRpcMarker>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    failed_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    unprocessed_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rate_limited_retry_after_seconds: Option<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SourceKind {
    IntroDb,
    TheIntroDb,
}

impl SourceKind {
    const fn label(self) -> &'static str {
        match self {
            Self::IntroDb => "IntroDB",
            Self::TheIntroDb => "TheIntroDB",
        }
    }
}

struct SourceRuntime {
    api_base: String,
    rate_limiter: RequestRateLimiter,
    rate_limited_until: Option<tokio::time::Instant>,
}

impl SourceRuntime {
    fn new(api_base: &str, min_interval: Duration) -> Self {
        Self {
            api_base: api_base.to_owned(),
            rate_limiter: RequestRateLimiter::new(min_interval),
            rate_limited_until: None,
        }
    }

    fn remaining_rate_limit_secs(&mut self) -> Option<u64> {
        let until = self.rate_limited_until?;
        let now = tokio::time::Instant::now();
        if now >= until {
            self.rate_limited_until = None;
            return None;
        }
        let remaining = until.saturating_duration_since(now);
        let secs = remaining
            .as_secs()
            .saturating_add(u64::from(remaining.subsec_nanos() > 0));
        Some(secs.max(1))
    }

    fn mark_rate_limited(&mut self, retry_after_secs: Option<u64>) -> u64 {
        let cooldown = retry_after_secs
            .unwrap_or(DEFAULT_RATE_LIMIT_COOLDOWN_SECS)
            .clamp(MIN_RATE_LIMIT_COOLDOWN_SECS, MAX_RATE_LIMIT_COOLDOWN_SECS);
        self.rate_limited_until = Some(tokio::time::Instant::now() + Duration::from_secs(cooldown));
        cooldown
    }
}

struct RuntimeState {
    client: Option<Client>,
    introdb: SourceRuntime,
    introdb_offline: IntroDbOfflineStore,
    theintrodb: SourceRuntime,
    base_retry_delay: Duration,
}

impl Default for RuntimeState {
    fn default() -> Self {
        Self {
            client: None,
            introdb: SourceRuntime::new(INTRODB_API_BASE, INTRODB_MIN_REQUEST_INTERVAL),
            introdb_offline: IntroDbOfflineStore::new(
                INTRODB_EXPORT_BASE,
                default_offline_cache_dir(),
            ),
            theintrodb: SourceRuntime::new(THEINTRODB_API_BASE, THEINTRODB_MIN_REQUEST_INTERVAL),
            base_retry_delay: Duration::from_secs(1),
        }
    }
}

impl RuntimeState {
    fn source_mut(&mut self, source: SourceKind) -> &mut SourceRuntime {
        match source {
            SourceKind::IntroDb => &mut self.introdb,
            SourceKind::TheIntroDb => &mut self.theintrodb,
        }
    }

    fn client(&mut self) -> Result<Client, PluginRpcError> {
        if let Some(client) = self.client.as_ref() {
            return Ok(client.clone());
        }
        let client = client_builder_from_env()
            .map_err(|_| upstream_error("failed to initialize HTTP client"))?
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("lux-chapter-source/0.4")
            .build()
            .map_err(|_| upstream_error("failed to build HTTP client"))?;
        self.client = Some(client.clone());
        Ok(client)
    }
}

fn default_offline_cache_dir() -> Option<PathBuf> {
    env::var_os("LUX_CONFIG_DIR")
        .filter(|value| !value.is_empty())
        .map(|dir| PathBuf::from(dir).join("plugin-cache").join(PLUGIN_ID))
}

#[derive(Clone, Debug, Deserialize)]
struct IntroDbExportManifest {
    schema_version: u32,
    #[serde(default)]
    files: HashMap<String, IntroDbExportFileMeta>,
}

#[derive(Clone, Debug, Deserialize)]
struct IntroDbExportFileMeta {
    sha256: String,
}

#[derive(Clone, Copy, Debug, Default)]
struct RankedSegment {
    start_ms: Option<i64>,
    end_ms: Option<i64>,
    confidence_bp: u32,
    submission_count: u32,
}

impl RankedSegment {
    fn better_than(self, other: Self) -> bool {
        (self.confidence_bp, self.submission_count) > (other.confidence_bp, other.submission_count)
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct OfflineEpisodeEntry {
    intro: Option<RankedSegment>,
    credits: Option<RankedSegment>,
    no_intro: bool,
    no_credits: bool,
}

impl OfflineEpisodeEntry {
    fn to_media_response(self) -> MediaResponse {
        let mut response = MediaResponse {
            intro: Vec::new(),
            credits: Vec::new(),
            no_intro: self.no_intro,
            no_credits: self.no_credits,
        };
        if let Some(intro) = self.intro {
            response.intro.push(SegmentTimestamp {
                start_ms: intro.start_ms,
                end_ms: intro.end_ms,
            });
        }
        if let Some(credits) = self.credits {
            response.credits.push(SegmentTimestamp {
                start_ms: credits.start_ms,
                end_ms: credits.end_ms,
            });
        }
        response
    }
}

#[derive(Default)]
struct IntroDbOfflineIndex {
    shows: HashMap<String, HashMap<(u16, u16), OfflineEpisodeEntry>>,
}

impl IntroDbOfflineIndex {
    fn lookup(&self, imdb_id: &str, season: i64, episode: i64) -> Option<MediaResponse> {
        let season = u16::try_from(season).ok()?;
        let episode = u16::try_from(episode).ok()?;
        self.shows
            .get(imdb_id)?
            .get(&(season, episode))
            .map(|entry| entry.to_media_response())
    }
}

struct IntroDbOfflineStore {
    export_base: String,
    cache_dir: Option<PathBuf>,
    index: Option<Arc<IntroDbOfflineIndex>>,
    manifest_signature: Option<(String, Option<String>)>,
    last_checked: Option<tokio::time::Instant>,
    next_retry: Option<tokio::time::Instant>,
}

impl IntroDbOfflineStore {
    fn new(export_base: &str, cache_dir: Option<PathBuf>) -> Self {
        Self {
            export_base: export_base.trim_end_matches('/').to_owned(),
            cache_dir,
            index: None,
            manifest_signature: None,
            last_checked: None,
            next_retry: None,
        }
    }

    async fn ensure_index(
        &mut self,
        client: &Client,
        budget: Duration,
    ) -> Option<Arc<IntroDbOfflineIndex>> {
        if self.index.is_some()
            && self
                .last_checked
                .is_some_and(|checked| checked.elapsed() < INTRODB_EXPORT_REFRESH_INTERVAL)
        {
            return self.index.clone();
        }
        if self
            .next_retry
            .is_some_and(|retry_at| tokio::time::Instant::now() < retry_at)
        {
            return self.index.clone();
        }

        if self.index.is_none()
            && let Some(cache_dir) = self.cache_dir.clone()
            && let Some((index, signature, is_fresh)) = load_offline_cache(&cache_dir).await
        {
            self.index = Some(Arc::new(index));
            self.manifest_signature = Some(signature);
            if is_fresh {
                self.last_checked = Some(tokio::time::Instant::now());
                return self.index.clone();
            }
        }

        if self.export_base.is_empty() || budget < Duration::from_secs(2) {
            return self.index.clone();
        }

        let download_budget = budget.min(INTRODB_EXPORT_DOWNLOAD_TIMEOUT);
        match self.refresh_from_remote(client, download_budget).await {
            Ok(()) => {
                self.last_checked = Some(tokio::time::Instant::now());
                self.next_retry = None;
            }
            Err(()) => {
                self.next_retry =
                    Some(tokio::time::Instant::now() + INTRODB_EXPORT_FAILURE_COOLDOWN);
            }
        }
        self.index.clone()
    }

    async fn refresh_from_remote(&mut self, client: &Client, budget: Duration) -> Result<(), ()> {
        let deadline = tokio::time::Instant::now() + budget;
        let manifest_url = format!("{}/{INTRODB_EXPORT_MANIFEST_FILE}", self.export_base);
        let manifest_bytes = fetch_export_bytes(
            client,
            &manifest_url,
            MAX_EXPORT_MANIFEST_BYTES,
            deadline.saturating_duration_since(tokio::time::Instant::now()),
        )
        .await?;
        let manifest = parse_export_manifest(&manifest_bytes)?;
        let (segments_sha, segmentless_sha) = manifest_signature(&manifest)?;
        let signature = (segments_sha.clone(), segmentless_sha.clone());

        if self.index.is_some() && self.manifest_signature.as_ref() == Some(&signature) {
            if let Some(cache_dir) = self.cache_dir.as_deref() {
                let _ = write_file_atomic(
                    &cache_dir.join(INTRODB_EXPORT_MANIFEST_FILE),
                    &manifest_bytes,
                )
                .await;
            }
            return Ok(());
        }

        let segments_url = format!("{}/{INTRODB_EXPORT_SEGMENTS_FILE}", self.export_base);
        let segments_gz = fetch_export_bytes(
            client,
            &segments_url,
            MAX_EXPORT_GZIP_BYTES,
            deadline.saturating_duration_since(tokio::time::Instant::now()),
        )
        .await?;
        if sha256_hex(&segments_gz) != segments_sha {
            return Err(());
        }

        let segmentless_gz = if let Some(expected_sha) = segmentless_sha.as_deref() {
            let segmentless_url = format!("{}/{INTRODB_EXPORT_SEGMENTLESS_FILE}", self.export_base);
            let bytes = fetch_export_bytes(
                client,
                &segmentless_url,
                MAX_EXPORT_GZIP_BYTES,
                deadline.saturating_duration_since(tokio::time::Instant::now()),
            )
            .await?;
            if sha256_hex(&bytes) != expected_sha {
                return Err(());
            }
            Some(bytes)
        } else {
            None
        };

        let segments_for_parse = segments_gz.clone();
        let segmentless_for_parse = segmentless_gz.clone();
        let index = tokio::task::spawn_blocking(move || {
            parse_introdb_offline_index(&segments_for_parse, segmentless_for_parse.as_deref())
        })
        .await
        .map_err(|_| ())??;

        if let Some(cache_dir) = self.cache_dir.as_deref() {
            let _ = persist_offline_cache(
                cache_dir,
                &manifest_bytes,
                &segments_gz,
                segmentless_gz.as_deref(),
            )
            .await;
        }

        self.index = Some(Arc::new(index));
        self.manifest_signature = Some(signature);
        Ok(())
    }
}

async fn fetch_export_bytes(
    client: &Client,
    url: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Vec<u8>, ()> {
    if timeout.is_zero() {
        return Err(());
    }
    let parsed = Url::parse(url).map_err(|_| ())?;
    let response = client
        .get(parsed)
        .timeout(timeout)
        .send()
        .await
        .map_err(|_| ())?;
    if !response.status().is_success() {
        return Err(());
    }
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes as u64)
    {
        return Err(());
    }
    let mut response = response;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn parse_export_manifest(bytes: &[u8]) -> Result<IntroDbExportManifest, ()> {
    let manifest: IntroDbExportManifest = serde_json::from_slice(bytes).map_err(|_| ())?;
    if manifest.schema_version != 1 {
        return Err(());
    }
    Ok(manifest)
}

fn manifest_signature(manifest: &IntroDbExportManifest) -> Result<(String, Option<String>), ()> {
    let segments = manifest
        .files
        .get(INTRODB_EXPORT_SEGMENTS_FILE)
        .ok_or(())?
        .sha256
        .trim()
        .to_ascii_lowercase();
    if segments.len() != 64 || !segments.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(());
    }
    let segmentless = manifest
        .files
        .get(INTRODB_EXPORT_SEGMENTLESS_FILE)
        .map(|meta| meta.sha256.trim().to_ascii_lowercase())
        .filter(|sha| sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()));
    Ok((segments, segmentless))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

async fn load_offline_cache(
    cache_dir: &Path,
) -> Option<(IntroDbOfflineIndex, (String, Option<String>), bool)> {
    let manifest_path = cache_dir.join(INTRODB_EXPORT_MANIFEST_FILE);
    let manifest_bytes = fs::read(&manifest_path).await.ok()?;
    if manifest_bytes.len() > MAX_EXPORT_MANIFEST_BYTES {
        return None;
    }
    let manifest = parse_export_manifest(&manifest_bytes).ok()?;
    let signature = manifest_signature(&manifest).ok()?;
    let segments_gz = fs::read(cache_dir.join(INTRODB_EXPORT_SEGMENTS_FILE))
        .await
        .ok()?;
    if segments_gz.len() > MAX_EXPORT_GZIP_BYTES || sha256_hex(&segments_gz) != signature.0 {
        return None;
    }
    let segmentless_gz = match signature.1.as_deref() {
        Some(expected_sha) => {
            let bytes = fs::read(cache_dir.join(INTRODB_EXPORT_SEGMENTLESS_FILE))
                .await
                .ok()?;
            if bytes.len() > MAX_EXPORT_GZIP_BYTES || sha256_hex(&bytes) != expected_sha {
                return None;
            }
            Some(bytes)
        }
        None => None,
    };
    let is_fresh = fs::metadata(&manifest_path)
        .await
        .ok()
        .and_then(|meta| meta.modified().ok())
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age < INTRODB_EXPORT_REFRESH_INTERVAL);
    let index = tokio::task::spawn_blocking(move || {
        parse_introdb_offline_index(&segments_gz, segmentless_gz.as_deref())
    })
    .await
    .ok()?
    .ok()?;
    Some((index, signature, is_fresh))
}

async fn persist_offline_cache(
    cache_dir: &Path,
    manifest_bytes: &[u8],
    segments_gz: &[u8],
    segmentless_gz: Option<&[u8]>,
) -> io::Result<()> {
    fs::create_dir_all(cache_dir).await?;
    write_file_atomic(&cache_dir.join(INTRODB_EXPORT_SEGMENTS_FILE), segments_gz).await?;
    if let Some(bytes) = segmentless_gz {
        write_file_atomic(&cache_dir.join(INTRODB_EXPORT_SEGMENTLESS_FILE), bytes).await?;
    }
    write_file_atomic(
        &cache_dir.join(INTRODB_EXPORT_MANIFEST_FILE),
        manifest_bytes,
    )
    .await?;
    Ok(())
}

async fn write_file_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("cache"),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);
    fs::write(&tmp_path, bytes).await?;
    fs::rename(&tmp_path, path).await?;
    Ok(())
}

fn parse_introdb_offline_index(
    segments_gz: &[u8],
    segmentless_gz: Option<&[u8]>,
) -> Result<IntroDbOfflineIndex, ()> {
    let mut index = IntroDbOfflineIndex::default();
    parse_segments_csv_gz(segments_gz, &mut index)?;
    if let Some(bytes) = segmentless_gz {
        parse_segmentless_csv_gz(bytes, &mut index)?;
    }
    Ok(index)
}

fn parse_segments_csv_gz(gz_bytes: &[u8], index: &mut IntroDbOfflineIndex) -> Result<(), ()> {
    let decoder = GzDecoder::new(gz_bytes);
    let limited = decoder.take(MAX_EXPORT_CSV_BYTES as u64 + 1);
    let mut reader = io::BufReader::new(limited);
    let mut header_line = String::new();
    if reader.read_line(&mut header_line).map_err(|_| ())? == 0 {
        return Err(());
    }
    let headers: HashMap<&str, usize> = header_line
        .trim_end_matches(['\r', '\n'])
        .split(',')
        .enumerate()
        .map(|(idx, col)| (col.trim().trim_matches('"'), idx))
        .collect();
    let idx_imdb = *headers.get("imdb_id").ok_or(())?;
    let idx_is_movie = *headers.get("is_movie").ok_or(())?;
    let idx_season = *headers.get("season").ok_or(())?;
    let idx_episode = *headers.get("episode").ok_or(())?;
    let idx_segment = *headers.get("segment").ok_or(())?;
    let idx_start_ms = *headers.get("start_ms").ok_or(())?;
    let idx_end_ms = *headers.get("end_ms").ok_or(())?;
    let idx_confidence = headers.get("confidence").copied();
    let idx_submissions = headers.get("submission_count").copied();

    let mut line = String::new();
    let mut total_bytes = header_line.len();
    loop {
        line.clear();
        let read = reader.read_line(&mut line).map_err(|_| ())?;
        if read == 0 {
            break;
        }
        total_bytes = total_bytes.saturating_add(read);
        if total_bytes > MAX_EXPORT_CSV_BYTES {
            return Err(());
        }
        let cols: Vec<&str> = line
            .trim_end_matches(['\r', '\n'])
            .split(',')
            .map(|col| col.trim().trim_matches('"'))
            .collect();
        let Some(&is_movie) = cols.get(idx_is_movie) else {
            continue;
        };
        if !matches!(is_movie, "f" | "false" | "0" | "F" | "FALSE") {
            continue;
        }
        let Some(&imdb_id) = cols.get(idx_imdb) else {
            continue;
        };
        if !imdb_id.starts_with("tt") {
            continue;
        }
        let Ok(season) = cols.get(idx_season).copied().unwrap_or("").parse::<u16>() else {
            continue;
        };
        let Ok(episode) = cols.get(idx_episode).copied().unwrap_or("").parse::<u16>() else {
            continue;
        };
        let segment_kind = cols.get(idx_segment).copied().unwrap_or("");
        let is_intro = match segment_kind {
            "intro" => true,
            "outro" | "credits" => false,
            _ => continue,
        };
        let start_ms = cols
            .get(idx_start_ms)
            .copied()
            .filter(|v| !v.is_empty())
            .and_then(|v| v.parse::<i64>().ok());
        let end_ms = cols
            .get(idx_end_ms)
            .copied()
            .filter(|v| !v.is_empty())
            .and_then(|v| v.parse::<i64>().ok());
        if start_ms.is_none() && end_ms.is_none() {
            continue;
        }
        let confidence_bp = idx_confidence
            .and_then(|idx| cols.get(idx).copied())
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .map(|v| (v.clamp(0.0, 1.0) * 10_000.0).round() as u32)
            .unwrap_or(0);
        let submission_count = idx_submissions
            .and_then(|idx| cols.get(idx).copied())
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0);
        let candidate = RankedSegment {
            start_ms,
            end_ms,
            confidence_bp,
            submission_count,
        };

        let entry = index
            .shows
            .entry(imdb_id.to_owned())
            .or_default()
            .entry((season, episode))
            .or_default();
        let slot = if is_intro {
            &mut entry.intro
        } else {
            &mut entry.credits
        };
        if slot.is_none_or(|existing| candidate.better_than(existing)) {
            *slot = Some(candidate);
        }
    }
    Ok(())
}

fn parse_segmentless_csv_gz(gz_bytes: &[u8], index: &mut IntroDbOfflineIndex) -> Result<(), ()> {
    let decoder = GzDecoder::new(gz_bytes);
    let limited = decoder.take(MAX_EXPORT_CSV_BYTES as u64 + 1);
    let mut reader = io::BufReader::new(limited);
    let mut header_line = String::new();
    if reader.read_line(&mut header_line).map_err(|_| ())? == 0 {
        return Ok(());
    }
    let headers: HashMap<&str, usize> = header_line
        .trim_end_matches(['\r', '\n'])
        .split(',')
        .enumerate()
        .map(|(idx, col)| (col.trim().trim_matches('"'), idx))
        .collect();
    let idx_imdb = *headers.get("imdb_id").ok_or(())?;
    let idx_is_movie = *headers.get("is_movie").ok_or(())?;
    let idx_season = *headers.get("season").ok_or(())?;
    let idx_episode = *headers.get("episode").ok_or(())?;
    let idx_segment = *headers.get("segment").ok_or(())?;

    let mut line = String::new();
    let mut total_bytes = header_line.len();
    loop {
        line.clear();
        let read = reader.read_line(&mut line).map_err(|_| ())?;
        if read == 0 {
            break;
        }
        total_bytes = total_bytes.saturating_add(read);
        if total_bytes > MAX_EXPORT_CSV_BYTES {
            return Err(());
        }
        let cols: Vec<&str> = line
            .trim_end_matches(['\r', '\n'])
            .split(',')
            .map(|col| col.trim().trim_matches('"'))
            .collect();
        let Some(&is_movie) = cols.get(idx_is_movie) else {
            continue;
        };
        if !matches!(is_movie, "f" | "false" | "0" | "F" | "FALSE") {
            continue;
        }
        let Some(&imdb_id) = cols.get(idx_imdb) else {
            continue;
        };
        if !imdb_id.starts_with("tt") {
            continue;
        }
        let Ok(season) = cols.get(idx_season).copied().unwrap_or("").parse::<u16>() else {
            continue;
        };
        let Ok(episode) = cols.get(idx_episode).copied().unwrap_or("").parse::<u16>() else {
            continue;
        };
        let segment_kind = cols.get(idx_segment).copied().unwrap_or("");
        let entry = index
            .shows
            .entry(imdb_id.to_owned())
            .or_default()
            .entry((season, episode))
            .or_default();
        match segment_kind {
            "intro" => entry.no_intro = true,
            "outro" | "credits" => entry.no_credits = true,
            _ => {}
        }
    }
    Ok(())
}

enum FetchOutcome {
    Found(MediaResponse),
    NotFound,
    AuthError,
    RateLimited(u64),
    TransientError,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct RateLimitBody {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    retry_after_seconds: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SourceOrder {
    #[default]
    IntrodbFirst,
    TheintrodbFirst,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PluginConfig {
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default = "default_true")]
    enable_intro: bool,
    #[serde(default = "default_true")]
    enable_credits: bool,
    #[serde(default)]
    fallback_provider_ids: bool,
    #[serde(default = "default_true")]
    enable_introdb: bool,
    #[serde(default = "default_true")]
    enable_introdb_offline_dump: bool,
    #[serde(default = "default_true")]
    enable_theintrodb: bool,
    #[serde(default)]
    source_order: SourceOrder,
}

impl Default for PluginConfig {
    fn default() -> Self {
        Self {
            api_key: None,
            enable_intro: true,
            enable_credits: true,
            fallback_provider_ids: false,
            enable_introdb: true,
            enable_introdb_offline_dump: true,
            enable_theintrodb: true,
            source_order: SourceOrder::IntrodbFirst,
        }
    }
}

impl PluginConfig {
    fn ordered_sources(&self) -> Vec<SourceKind> {
        let mut sources = Vec::with_capacity(2);
        match self.source_order {
            SourceOrder::IntrodbFirst => {
                if self.enable_introdb {
                    sources.push(SourceKind::IntroDb);
                }
                if self.enable_theintrodb {
                    sources.push(SourceKind::TheIntroDb);
                }
            }
            SourceOrder::TheintrodbFirst => {
                if self.enable_theintrodb {
                    sources.push(SourceKind::TheIntroDb);
                }
                if self.enable_introdb {
                    sources.push(SourceKind::IntroDb);
                }
            }
        }
        sources
    }
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct MediaResponse {
    intro: Vec<SegmentTimestamp>,
    credits: Vec<SegmentTimestamp>,
    no_intro: bool,
    no_credits: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SegmentTimestamp {
    start_ms: Option<i64>,
    end_ms: Option<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LookupProvider<'a> {
    Tmdb(i64),
    Tvdb(i64),
    Imdb(&'a str),
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    #[cfg(unix)]
    if let Some(uds_args) =
        luxd::plugin_sdk::UdsCliArgs::from_env().map_err(io::Error::other)?
    {
        let state = std::sync::Arc::new(tokio::sync::Mutex::new(RuntimeState::default()));
        luxd::plugin_sdk::serve_uds_rpc(uds_args, move |request| {
            let state = std::sync::Arc::clone(&state);
            async move {
                let mut guard = state.lock().await;
                handle_request(request, &mut guard).await
            }
        })
        .await?;
        return Ok(());
    }

    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let mut output = stdout;
    let mut state = RuntimeState::default();
    let mut line_buf = Vec::with_capacity(4096);
    loop {
        let bytes_read =
            match read_bounded_line(&mut reader, &mut line_buf, MAX_REQUEST_LINE_BYTES).await {
                Ok(0) => break,
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    let response = PluginResponse {
                        id: "invalid-request".to_owned(),
                        result: None,
                        error: Some(invalid_request()),
                    };
                    let mut serialized = serde_json::to_vec(&response)?;
                    serialized.push(b'\n');
                    output.write_all(&serialized).await?;
                    output.flush().await?;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
        if bytes_read == 0 {
            break;
        }
        let line = match std::str::from_utf8(&line_buf) {
            Ok(text) => text.trim_end_matches(['\r', '\n']),
            Err(_) => {
                let response = PluginResponse {
                    id: "invalid-request".to_owned(),
                    result: None,
                    error: Some(invalid_request()),
                };
                let mut serialized = serde_json::to_vec(&response)?;
                serialized.push(b'\n');
                output.write_all(&serialized).await?;
                output.flush().await?;
                continue;
            }
        };
        let (should_shutdown, response) = match serde_json::from_str::<PluginRequest>(line) {
            Ok(request) => {
                let should_shutdown = request.method == "plugin.shutdown";
                (should_shutdown, handle_request(request, &mut state).await)
            }
            Err(_) => (
                false,
                PluginResponse {
                    id: "invalid-request".to_owned(),
                    result: None,
                    error: Some(invalid_request()),
                },
            ),
        };
        let mut serialized = serde_json::to_vec(&response)?;
        serialized.push(b'\n');
        output.write_all(&serialized).await?;
        output.flush().await?;
        if should_shutdown {
            break;
        }
    }
    Ok(())
}

async fn read_bounded_line<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    output: &mut Vec<u8>,
    max_bytes: usize,
) -> io::Result<usize> {
    output.clear();
    let mut total = 0usize;
    let mut exceeded = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            break;
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let consume = newline.map_or(available.len(), |pos| pos + 1);
        total = total.saturating_add(consume);
        if total > max_bytes {
            exceeded = true;
        } else {
            output.extend_from_slice(&available[..consume]);
        }
        reader.consume(consume);
        if newline.is_some() {
            break;
        }
    }
    if exceeded {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "request line exceeded maximum length",
        ));
    }
    Ok(total)
}

async fn handle_request(request: PluginRequest, state: &mut RuntimeState) -> PluginResponse {
    let id = request.id.clone();
    match handle_method(&request.method, request.params, state).await {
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

async fn handle_method(
    method: &str,
    params: Value,
    state: &mut RuntimeState,
) -> Result<Value, PluginRpcError> {
    match method {
        "plugin.hello" => Ok(json!({
            "id": PLUGIN_ID,
            "name": PLUGIN_NAME,
            "apiVersion": 1,
            "capabilities": [CHAPTER_LOOKUP_CAPABILITY],
            "supportedItemTypes": ["Episode"]
        })),
        "plugin.health" => Ok(json!({
            "status": "ok",
            "available": true,
            "configured": true
        })),
        CHAPTER_LOOKUP_METHOD => lookup(params, state).await,
        "plugin.shutdown" => Ok(json!({"accepted": true})),
        _ => Err(unsupported_method()),
    }
}

async fn lookup(params: Value, state: &mut RuntimeState) -> Result<Value, PluginRpcError> {
    let config = read_config().await.map_err(|_| config_error())?;
    lookup_with_config(params, &config, state).await
}

async fn lookup_with_config(
    params: Value,
    config: &PluginConfig,
    state: &mut RuntimeState,
) -> Result<Value, PluginRpcError> {
    let request: ChapterLookupRpcRequest =
        serde_json::from_value(params).map_err(|_| invalid_lookup_request())?;
    validate_request(&request)?;

    let enabled_sources = config.ordered_sources();
    if enabled_sources.is_empty() || (!config.enable_intro && !config.enable_credits) {
        return serde_json::to_value(LookupRpcResponse::default()).map_err(|_| invalid_output());
    }

    let client = state.client()?;
    let deadline = tokio::time::Instant::now() + MAX_RPC_BUDGET;

    let introdb_offline = if config.enable_introdb && config.enable_introdb_offline_dump {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        state.introdb_offline.ensure_index(&client, remaining).await
    } else {
        None
    };
    let introdb_offline_ready = introdb_offline.is_some();

    // Fail fast only when every enabled source is currently rate-limited.
    if let Some(min_cooldown) =
        all_sources_rate_limited_secs(&enabled_sources, state, introdb_offline_ready)
    {
        return Err(rate_limited_error(min_cooldown));
    }

    let mut markers = Vec::new();
    let mut failed_keys = Vec::new();
    let mut unprocessed_keys = Vec::new();
    let mut rate_limited_retry_after_seconds: Option<i64> = None;
    let mut succeeded_episodes = 0_usize;
    let mut consecutive_failures = 0_usize;
    let mut min_rate_limit_secs: Option<u64> = None;

    for (index, episode) in request.episodes.iter().enumerate() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            if succeeded_episodes == 0 && failed_keys.is_empty() && unprocessed_keys.is_empty() {
                return Err(upstream_error("chapter lookup batch timed out"));
            }
            unprocessed_keys.extend(request.episodes[index..].iter().map(|ep| ep.key.clone()));
            break;
        }
        let outcome = match tokio::time::timeout(
            remaining,
            lookup_episode(
                &client,
                config,
                &enabled_sources,
                state,
                introdb_offline.as_deref(),
                episode,
            ),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                if succeeded_episodes == 0 && failed_keys.is_empty() && unprocessed_keys.is_empty()
                {
                    return Err(upstream_error("chapter lookup episode timed out"));
                }
                unprocessed_keys.extend(request.episodes[index..].iter().map(|ep| ep.key.clone()));
                break;
            }
        };
        match outcome {
            EpisodeLookupResult::Markers(episode_markers) => {
                succeeded_episodes += 1;
                consecutive_failures = 0;
                markers.extend(episode_markers);
            }
            EpisodeLookupResult::NotFound => {
                succeeded_episodes += 1;
                consecutive_failures = 0;
            }
            EpisodeLookupResult::RateLimited(retry_after_secs) => {
                unprocessed_keys.push(episode.key.clone());
                min_rate_limit_secs = Some(
                    min_rate_limit_secs
                        .map_or(retry_after_secs, |current| current.min(retry_after_secs)),
                );
                if let Some(all_cooldown) =
                    all_sources_rate_limited_secs(&enabled_sources, state, introdb_offline_ready)
                {
                    if succeeded_episodes == 0 && failed_keys.is_empty() {
                        return Err(rate_limited_error(all_cooldown));
                    }
                    rate_limited_retry_after_seconds =
                        Some(all_cooldown.min(i64::MAX as u64) as i64);
                    unprocessed_keys.extend(
                        request.episodes[index + 1..]
                            .iter()
                            .map(|ep| ep.key.clone()),
                    );
                    break;
                }
            }
            EpisodeLookupResult::TransientFailure => {
                failed_keys.push(episode.key.clone());
                consecutive_failures += 1;
                if consecutive_failures >= MAX_CONSECUTIVE_UPSTREAM_FAILURES {
                    if succeeded_episodes > 0 || !unprocessed_keys.is_empty() {
                        unprocessed_keys.extend(
                            request.episodes[index + 1..]
                                .iter()
                                .map(|ep| ep.key.clone()),
                        );
                        break;
                    }
                    return Err(upstream_error("chapter lookup failed consecutively"));
                }
            }
        }
    }
    if succeeded_episodes == 0 && unprocessed_keys.is_empty() {
        if let Some(retry_after_secs) = min_rate_limit_secs {
            return Err(rate_limited_error(retry_after_secs));
        }
        return Err(upstream_error("chapter lookup upstream request failed"));
    }
    serde_json::to_value(LookupRpcResponse {
        markers,
        failed_keys,
        unprocessed_keys,
        rate_limited_retry_after_seconds,
    })
    .map_err(|_| invalid_output())
}

fn all_sources_rate_limited_secs(
    sources: &[SourceKind],
    state: &mut RuntimeState,
    introdb_offline_ready: bool,
) -> Option<u64> {
    let mut min_remaining: Option<u64> = None;
    for &source in sources {
        if source == SourceKind::IntroDb && introdb_offline_ready {
            return None;
        }
        let remaining = state.source_mut(source).remaining_rate_limit_secs()?;
        min_remaining = Some(min_remaining.map_or(remaining, |current| current.min(remaining)));
    }
    min_remaining
}

enum EpisodeLookupResult {
    Markers(Vec<ChapterDetectRpcMarker>),
    NotFound,
    RateLimited(u64),
    TransientFailure,
}

#[derive(Default)]
struct EpisodeSegments {
    intro: Option<(i64, i64)>,
    credits_start_ms: Option<i64>,
    intro_confirmed_absent: bool,
    credits_confirmed_absent: bool,
}

impl EpisodeSegments {
    fn is_complete(&self, config: &PluginConfig) -> bool {
        (!config.enable_intro || self.intro.is_some() || self.intro_confirmed_absent)
            && (!config.enable_credits
                || self.credits_start_ms.is_some()
                || self.credits_confirmed_absent)
    }

    fn merge(
        &mut self,
        episode: &ChapterLookupRpcEpisode,
        response: &MediaResponse,
        config: &PluginConfig,
    ) {
        if config.enable_intro && self.intro.is_none() {
            self.intro = response
                .intro
                .iter()
                .find_map(|segment| intro_range(segment, episode.duration_ticks));
            if self.intro.is_none() && response.no_intro {
                self.intro_confirmed_absent = true;
            }
        }
        if config.enable_credits && self.credits_start_ms.is_none() {
            let intro_end_ms = self.intro.map(|(_, end)| end);
            self.credits_start_ms = response
                .credits
                .iter()
                .filter_map(|segment| credits_start(segment, episode.duration_ticks))
                .find(|start| intro_end_ms.is_none_or(|end| *start >= end));
            if self.credits_start_ms.is_none() && response.no_credits {
                self.credits_confirmed_absent = true;
            }
        }
    }

    fn into_markers(self, episode: &ChapterLookupRpcEpisode) -> Vec<ChapterDetectRpcMarker> {
        let mut markers = Vec::new();
        let intro_end_ms = self.intro.map(|(_, end)| end);
        if let Some((start, end)) = self.intro {
            markers.push(marker(
                episode,
                ChapterDetectMarkerType::IntroStart,
                start,
                "Intro",
            ));
            markers.push(marker(
                episode,
                ChapterDetectMarkerType::IntroEnd,
                end,
                "Intro",
            ));
        }
        if let Some(start) = self.credits_start_ms
            && intro_end_ms.is_none_or(|end| start >= end)
        {
            markers.push(marker(
                episode,
                ChapterDetectMarkerType::CreditsStart,
                start,
                "Credits",
            ));
        }
        markers
    }
}

async fn lookup_episode(
    client: &Client,
    config: &PluginConfig,
    enabled_sources: &[SourceKind],
    state: &mut RuntimeState,
    introdb_offline: Option<&IntroDbOfflineIndex>,
    episode: &ChapterLookupRpcEpisode,
) -> Result<EpisodeLookupResult, PluginRpcError> {
    if providers_for(episode).is_empty() {
        return Err(invalid_lookup_request());
    }

    let mut merged = EpisodeSegments::default();
    let mut saw_success = false;
    let mut saw_not_found = false;
    let mut saw_transient_failure = false;
    let mut min_rate_limit_secs: Option<u64> = None;
    let mut attempted_any_source = false;

    for &source in enabled_sources {
        if merged.is_complete(config) {
            break;
        }
        let outcome = match source {
            SourceKind::IntroDb => {
                let Some(imdb_id) = episode.imdb_id.as_deref().filter(|id| !id.is_empty()) else {
                    continue;
                };
                if let Some(offline) = introdb_offline {
                    attempted_any_source = true;
                    match offline.lookup(imdb_id, episode.season_number, episode.episode_number) {
                        Some(response) => FetchOutcome::Found(response),
                        None => FetchOutcome::NotFound,
                    }
                } else {
                    if let Some(remaining) = state.source_mut(source).remaining_rate_limit_secs() {
                        min_rate_limit_secs = Some(
                            min_rate_limit_secs.map_or(remaining, |current| current.min(remaining)),
                        );
                        continue;
                    }
                    attempted_any_source = true;
                    fetch_from_introdb(client, state, episode, imdb_id).await?
                }
            }
            SourceKind::TheIntroDb => {
                if let Some(remaining) = state.source_mut(source).remaining_rate_limit_secs() {
                    if source_has_provider(source, episode) {
                        min_rate_limit_secs = Some(
                            min_rate_limit_secs.map_or(remaining, |current| current.min(remaining)),
                        );
                    }
                    continue;
                }
                attempted_any_source = true;
                fetch_from_theintrodb(client, config, state, episode).await?
            }
        };
        match outcome {
            FetchOutcome::Found(response) => {
                saw_success = true;
                merged.merge(episode, &response, config);
            }
            FetchOutcome::NotFound => {
                saw_not_found = true;
            }
            FetchOutcome::AuthError => {
                // Only fail the whole RPC on auth error when no other source can serve this episode.
                saw_transient_failure = true;
                if enabled_sources.len() == 1 {
                    return Err(upstream_error(&format!(
                        "{} authentication failed",
                        source.label()
                    )));
                }
            }
            FetchOutcome::RateLimited(retry_after_secs) => {
                min_rate_limit_secs = Some(
                    min_rate_limit_secs
                        .map_or(retry_after_secs, |current| current.min(retry_after_secs)),
                );
            }
            FetchOutcome::TransientError => {
                saw_transient_failure = true;
            }
        }
    }

    let complete = merged.is_complete(config);
    let markers = merged.into_markers(episode);
    if !markers.is_empty() {
        return Ok(EpisodeLookupResult::Markers(markers));
    }
    if complete {
        return Ok(EpisodeLookupResult::NotFound);
    }
    if let Some(retry_after_secs) = min_rate_limit_secs {
        return Ok(EpisodeLookupResult::RateLimited(retry_after_secs));
    }
    if saw_transient_failure {
        return Ok(EpisodeLookupResult::TransientFailure);
    }
    if saw_success || saw_not_found || !attempted_any_source {
        return Ok(EpisodeLookupResult::NotFound);
    }
    Ok(EpisodeLookupResult::NotFound)
}

fn source_has_provider(source: SourceKind, episode: &ChapterLookupRpcEpisode) -> bool {
    match source {
        SourceKind::IntroDb => episode.imdb_id.as_deref().is_some_and(|id| !id.is_empty()),
        SourceKind::TheIntroDb => !providers_for(episode).is_empty(),
    }
}

async fn fetch_from_introdb(
    client: &Client,
    state: &mut RuntimeState,
    episode: &ChapterLookupRpcEpisode,
    imdb_id: &str,
) -> Result<FetchOutcome, PluginRpcError> {
    let mut url =
        Url::parse(&state.introdb.api_base).map_err(|_| upstream_error("invalid IntroDB URL"))?;
    {
        let mut query = url.query_pairs_mut();
        query.append_pair("imdb_id", imdb_id);
        query.append_pair("season", &episode.season_number.to_string());
        query.append_pair("episode", &episode.episode_number.to_string());
    }
    execute_json_fetch(client, state, SourceKind::IntroDb, url, None).await
}

async fn fetch_from_theintrodb(
    client: &Client,
    config: &PluginConfig,
    state: &mut RuntimeState,
    episode: &ChapterLookupRpcEpisode,
) -> Result<FetchOutcome, PluginRpcError> {
    let all_providers = providers_for(episode);
    if all_providers.is_empty() {
        return Ok(FetchOutcome::NotFound);
    }
    let providers = if config.fallback_provider_ids {
        all_providers.as_slice()
    } else {
        &all_providers[..1]
    };
    let api_key = config
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());

    let mut saw_not_found = false;
    let mut saw_transient_failure = false;

    for &provider in providers {
        let mut url = Url::parse(&state.theintrodb.api_base)
            .map_err(|_| upstream_error("invalid TheIntroDB URL"))?;
        {
            let mut query = url.query_pairs_mut();
            match provider {
                LookupProvider::Tmdb(id) => {
                    query.append_pair("tmdb_id", &id.to_string());
                }
                LookupProvider::Tvdb(id) => {
                    query.append_pair("tvdb_id", &id.to_string());
                }
                LookupProvider::Imdb(id) => {
                    query.append_pair("imdb_id", id);
                }
            }
            query.append_pair("season", &episode.season_number.to_string());
            query.append_pair("episode", &episode.episode_number.to_string());
            if let Some(duration_ms) = duration_ms(episode.duration_ticks) {
                query.append_pair("duration_ms", &duration_ms.to_string());
            }
        }
        match execute_json_fetch(client, state, SourceKind::TheIntroDb, url, api_key).await? {
            FetchOutcome::Found(response) => return Ok(FetchOutcome::Found(response)),
            FetchOutcome::NotFound => saw_not_found = true,
            FetchOutcome::AuthError => return Ok(FetchOutcome::AuthError),
            FetchOutcome::RateLimited(retry_after_secs) => {
                return Ok(FetchOutcome::RateLimited(retry_after_secs));
            }
            FetchOutcome::TransientError => saw_transient_failure = true,
        }
    }

    if saw_not_found {
        Ok(FetchOutcome::NotFound)
    } else if saw_transient_failure {
        Ok(FetchOutcome::TransientError)
    } else {
        Ok(FetchOutcome::NotFound)
    }
}

async fn execute_json_fetch(
    client: &Client,
    state: &mut RuntimeState,
    source: SourceKind,
    url: Url,
    bearer_token: Option<&str>,
) -> Result<FetchOutcome, PluginRpcError> {
    let base_retry_delay = state.base_retry_delay;
    let interval_override = (source == SourceKind::TheIntroDb && bearer_token.is_some())
        .then_some(THEINTRODB_AUTH_MIN_REQUEST_INTERVAL);
    for attempt in 0..MAX_RETRIES {
        state
            .source_mut(source)
            .rate_limiter
            .wait_with_override(interval_override)
            .await;
        let mut request = client.get(url.clone()).header("Accept", "application/json");
        if let Some(token) = bearer_token {
            request = request.bearer_auth(token);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(_) => {
                if attempt + 1 == MAX_RETRIES {
                    return Ok(FetchOutcome::TransientError);
                }
                sleep(retry_delay(None, attempt, base_retry_delay)).await;
                continue;
            }
        };
        let status = response.status();
        if status == StatusCode::NOT_FOUND
            || status == StatusCode::NO_CONTENT
            || status == StatusCode::UNPROCESSABLE_ENTITY
        {
            return Ok(FetchOutcome::NotFound);
        }
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            return Ok(FetchOutcome::AuthError);
        }
        if status == StatusCode::TOO_MANY_REQUESTS {
            let header_secs = retry_after_header_seconds(&response);
            let body = read_response_body(response)
                .await
                .ok()
                .and_then(|bytes| serde_json::from_slice::<RateLimitBody>(&bytes).ok())
                .unwrap_or_default();
            if body.code.as_deref() == Some("specific_media_usage_limit_exceeded") {
                return Ok(FetchOutcome::TransientError);
            }
            let retry_after_secs = body.retry_after_seconds.or(header_secs);
            let is_quota_exhausted = body.code.as_deref() == Some("usage_limit_exceeded")
                || retry_after_secs.is_some_and(|seconds| seconds > LONG_RATE_LIMIT_THRESHOLD_SECS);
            if is_quota_exhausted {
                let cooldown = state.source_mut(source).mark_rate_limited(retry_after_secs);
                return Ok(FetchOutcome::RateLimited(cooldown));
            }
            if attempt + 1 == MAX_RETRIES {
                let cooldown = state
                    .source_mut(source)
                    .mark_rate_limited(retry_after_secs.or(Some(MIN_RATE_LIMIT_COOLDOWN_SECS)));
                return Ok(FetchOutcome::RateLimited(cooldown));
            }
            let delay = retry_after_secs
                .map(|seconds| Duration::from_secs(seconds.min(10)))
                .unwrap_or_else(|| retry_delay(None, attempt, base_retry_delay));
            sleep(delay).await;
            continue;
        }
        if status.is_server_error() {
            if attempt + 1 == MAX_RETRIES {
                return Ok(FetchOutcome::TransientError);
            }
            sleep(retry_delay(Some(&response), attempt, base_retry_delay)).await;
            continue;
        }
        if !status.is_success() {
            return Ok(FetchOutcome::TransientError);
        }
        let bytes = match read_response_body(response).await {
            Ok(bytes) => bytes,
            Err(_) if attempt + 1 < MAX_RETRIES => {
                sleep(retry_delay(None, attempt, base_retry_delay)).await;
                continue;
            }
            Err(_) => return Ok(FetchOutcome::TransientError),
        };
        return parse_media_response(&bytes)
            .map(FetchOutcome::Found)
            .ok_or_else(invalid_output);
    }
    Ok(FetchOutcome::TransientError)
}

/// Parses chapter segment payloads from both TheIntroDB v3/v4 and IntroDB (`/segments`).
/// Supports:
/// - Object keys: `{"intro": {...} | [...], "credits": {...} | [...], "outro": {...} | [...]}`
/// - Segment arrays: `{"segments": [...]}`, `{"items": [...]}`, `{"Items": [...]}`
/// - Top-level single range: `{"start_ms": ..., "end_ms": ...}` (or `start_sec` / `start`)
/// - IntroDB confirmed-absent flags: `{"no_intro": true, "no_outro": true}`
fn parse_media_response(bytes: &[u8]) -> Option<MediaResponse> {
    let raw: Value = serde_json::from_slice(bytes).ok()?;
    let obj = raw.as_object()?;
    let mut response = MediaResponse {
        intro: Vec::new(),
        credits: Vec::new(),
        no_intro: obj
            .get("no_intro")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        no_credits: obj
            .get("no_outro")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || obj
                .get("no_credits")
                .and_then(Value::as_bool)
                .unwrap_or(false),
    };

    // Format A: top-level range (IntroDB single-intro payloads)
    let top_type = obj
        .get("type")
        .or_else(|| obj.get("segment_type"))
        .and_then(Value::as_str)
        .unwrap_or("intro");
    if let Some(segment) = extract_range_object(obj) {
        push_segment(&mut response, top_type, segment);
    }

    // Format B: keyed fields (`intro`, `credits`, `outro`)
    for key in ["intro", "credits", "outro"] {
        let Some(value) = obj.get(key) else {
            continue;
        };
        match value {
            Value::Object(map) => {
                if let Some(segment) = extract_range_object(map) {
                    push_segment(&mut response, key, segment);
                }
            }
            Value::Array(list) => {
                for item in list {
                    if let Some(map) = item.as_object()
                        && let Some(segment) = extract_range_object(map)
                    {
                        push_segment(&mut response, key, segment);
                    }
                }
            }
            _ => {}
        }
    }

    // Format C: array containers (`segments`, `items`, `Items`)
    for list_key in ["segments", "items", "Items"] {
        let Some(list) = obj.get(list_key).and_then(Value::as_array) else {
            continue;
        };
        for item in list {
            let Some(map) = item.as_object() else {
                continue;
            };
            let Some(raw_type) = map
                .get("type")
                .or_else(|| map.get("Type"))
                .or_else(|| map.get("segment_type"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            if let Some(segment) = extract_range_object(map) {
                push_segment(&mut response, raw_type, segment);
            }
        }
    }

    Some(response)
}

fn push_segment(response: &mut MediaResponse, raw_type: &str, segment: SegmentTimestamp) {
    match raw_type.trim().to_ascii_lowercase().as_str() {
        "intro" | "opening" | "introstart" => response.intro.push(segment),
        "credits" | "outro" | "ending" | "creditsstart" => response.credits.push(segment),
        _ => {}
    }
}

fn extract_range_object(obj: &Map<String, Value>) -> Option<SegmentTimestamp> {
    if obj.contains_key("start_ms") || obj.contains_key("end_ms") {
        let start_ms = obj
            .get("start_ms")
            .and_then(value_to_f64)
            .map(|v| v.round() as i64);
        let end_ms = obj
            .get("end_ms")
            .and_then(value_to_f64)
            .map(|v| v.round() as i64);
        if start_ms.is_some() || end_ms.is_some() {
            return Some(SegmentTimestamp { start_ms, end_ms });
        }
    }
    if obj.contains_key("StartTicks") || obj.contains_key("EndTicks") {
        let start_ms = obj
            .get("StartTicks")
            .and_then(value_to_f64)
            .map(|v| (v as i64) / TICKS_PER_MILLISECOND);
        let end_ms = obj
            .get("EndTicks")
            .and_then(value_to_f64)
            .map(|v| (v as i64) / TICKS_PER_MILLISECOND);
        if start_ms.is_some() || end_ms.is_some() {
            return Some(SegmentTimestamp { start_ms, end_ms });
        }
    }
    for (start_key, end_key) in [
        ("start_sec", "end_sec"),
        ("start_seconds", "end_seconds"),
        ("start", "end"),
    ] {
        if obj.contains_key(start_key) || obj.contains_key(end_key) {
            let start_ms = obj
                .get(start_key)
                .and_then(value_to_f64)
                .map(|v| (v * 1000.0).round() as i64);
            let end_ms = obj
                .get(end_key)
                .and_then(value_to_f64)
                .map(|v| (v * 1000.0).round() as i64);
            if start_ms.is_some() || end_ms.is_some() {
                return Some(SegmentTimestamp { start_ms, end_ms });
            }
        }
    }
    None
}

fn value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(num) => num.as_f64().filter(|v| v.is_finite()),
        Value::String(text) => text.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

async fn read_response_body(mut response: reqwest::Response) -> Result<Vec<u8>, PluginRpcError> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
    {
        return Err(upstream_error("response body exceeded limit"));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| upstream_error("failed reading response chunk"))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(upstream_error("response body exceeded limit"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn retry_after_header_seconds(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
}

fn retry_delay(
    response: Option<&reqwest::Response>,
    attempt: usize,
    base_delay: Duration,
) -> Duration {
    if let Some(seconds) = response.and_then(retry_after_header_seconds) {
        return Duration::from_secs(seconds.min(10));
    }
    let multiplier = 1_u32.checked_shl(attempt.min(3) as u32).unwrap_or(8);
    base_delay
        .saturating_mul(multiplier)
        .min(Duration::from_secs(10))
}

#[cfg(test)]
fn markers_for_episode(
    episode: &ChapterLookupRpcEpisode,
    response: &MediaResponse,
    config: &PluginConfig,
) -> Vec<ChapterDetectRpcMarker> {
    let mut segments = EpisodeSegments::default();
    segments.merge(episode, response, config);
    segments.into_markers(episode)
}

fn marker(
    episode: &ChapterLookupRpcEpisode,
    marker_type: ChapterDetectMarkerType,
    start_ms: i64,
    name: &str,
) -> ChapterDetectRpcMarker {
    ChapterDetectRpcMarker {
        key: episode.key.clone(),
        marker_type,
        start_position_ticks: start_ms.saturating_mul(TICKS_PER_MILLISECOND),
        name: Some(name.to_owned()),
        confidence: 1.0,
    }
}

fn intro_range(segment: &SegmentTimestamp, duration_ticks: Option<i64>) -> Option<(i64, i64)> {
    let maximum = duration_ms(duration_ticks).unwrap_or(MAX_MEDIA_MILLISECONDS);
    let start = segment.start_ms.unwrap_or(0).clamp(0, maximum);
    let end = segment.end_ms.or_else(|| duration_ms(duration_ticks))?;
    let end = end.clamp(0, maximum);
    (end.saturating_sub(start) >= MIN_INTRO_DURATION_MS).then_some((start, end))
}

fn credits_start(segment: &SegmentTimestamp, duration_ticks: Option<i64>) -> Option<i64> {
    let maximum = duration_ms(duration_ticks).unwrap_or(MAX_MEDIA_MILLISECONDS);
    segment
        .start_ms
        .filter(|start| *start >= 0)
        .map(|start| start.clamp(0, maximum))
}

fn providers_for(episode: &ChapterLookupRpcEpisode) -> Vec<LookupProvider<'_>> {
    let mut providers = Vec::with_capacity(3);
    if let Some(id) = episode.tvdb_id.filter(|id| *id > 0) {
        providers.push(LookupProvider::Tvdb(id));
    }
    if let Some(id) = episode.tmdb_id.filter(|id| *id > 0) {
        providers.push(LookupProvider::Tmdb(id));
    }
    if let Some(id) = episode.imdb_id.as_deref().filter(|id| !id.is_empty()) {
        providers.push(LookupProvider::Imdb(id));
    }
    providers
}

#[cfg(test)]
fn provider_for(episode: &ChapterLookupRpcEpisode) -> Option<LookupProvider<'_>> {
    providers_for(episode).into_iter().next()
}

fn duration_ms(duration_ticks: Option<i64>) -> Option<i64> {
    duration_ticks
        .filter(|duration| *duration > 0)
        .map(|duration| duration / TICKS_PER_MILLISECOND)
        .filter(|duration| *duration > 0)
}

fn validate_request(request: &ChapterLookupRpcRequest) -> Result<(), PluginRpcError> {
    if request.episodes.is_empty() || request.episodes.len() > MAX_EPISODES {
        return Err(invalid_lookup_request());
    }
    let mut keys = HashMap::new();
    for episode in &request.episodes {
        let valid_imdb = episode.imdb_id.as_deref().is_none_or(|value| {
            value.len() > 2
                && value.len() <= 32
                && value.starts_with("tt")
                && value[2..]
                    .chars()
                    .all(|character| character.is_ascii_digit())
        });
        if episode.key.is_empty()
            || episode.key.len() > 128
            || keys.insert(episode.key.clone(), ()).is_some()
            || !(0..=1000).contains(&episode.season_number)
            || !(0..=10000).contains(&episode.episode_number)
            || !valid_imdb
            || providers_for(episode).is_empty()
            || episode
                .duration_ticks
                .is_some_and(|duration| !(1..=3_600_000_000_000).contains(&duration))
        {
            return Err(invalid_lookup_request());
        }
    }
    Ok(())
}

async fn read_config() -> io::Result<PluginConfig> {
    let Some(path) = env::var_os("LUX_PLUGIN_CONFIG_PATH")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            env::var_os("LUX_CONFIG_DIR")
                .filter(|value| !value.is_empty())
                .map(|dir| {
                    PathBuf::from(dir)
                        .join("plugin-config")
                        .join(format!("{PLUGIN_ID}.json"))
                })
        })
    else {
        return Ok(PluginConfig::default());
    };
    let bytes = match fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(PluginConfig::default());
        }
        Err(error) => return Err(error),
    };
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "config too large",
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))
}

struct RequestRateLimiter {
    min_interval: Duration,
    last_request: Option<tokio::time::Instant>,
}

impl RequestRateLimiter {
    fn new(min_interval: Duration) -> Self {
        Self {
            min_interval,
            last_request: None,
        }
    }

    async fn wait_with_override(&mut self, override_interval: Option<Duration>) {
        let interval = if self.min_interval.is_zero() {
            Duration::ZERO
        } else {
            override_interval.map_or(self.min_interval, |value| value.min(self.min_interval))
        };
        if !interval.is_zero()
            && let Some(last_request) = self.last_request
        {
            let elapsed = last_request.elapsed();
            if elapsed < interval {
                sleep(interval - elapsed).await;
            }
        }
        self.last_request = Some(tokio::time::Instant::now());
    }
}

fn invalid_request() -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_INVALID_REQUEST".to_owned(),
        message: "invalid plugin request".to_owned(),
    }
}

fn unsupported_method() -> PluginRpcError {
    PluginRpcError {
        code: "PLUGIN_UNSUPPORTED_METHOD".to_owned(),
        message: "unsupported plugin method".to_owned(),
    }
}

fn invalid_lookup_request() -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_INVALID_REQUEST".to_owned(),
        message: "invalid chapter lookup request".to_owned(),
    }
}

fn invalid_output() -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_INVALID_OUTPUT".to_owned(),
        message: "invalid chapter lookup output".to_owned(),
    }
}

fn config_error() -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_CONFIG_ERROR".to_owned(),
        message: "chapter lookup configuration is invalid".to_owned(),
    }
}

fn upstream_error(message: &str) -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_UPSTREAM_ERROR".to_owned(),
        message: message.to_owned(),
    }
}

fn rate_limited_error(retry_after_secs: u64) -> PluginRpcError {
    PluginRpcError {
        code: "CHAPTER_LOOKUP_RATE_LIMITED".to_owned(),
        message: format!(
            "remote chapter source rate limited; retry_after_seconds={retry_after_secs}"
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use axum::{Router, extract::Query, routing::get};
    use flate2::{Compression, write::GzEncoder};

    use super::*;

    fn episode() -> ChapterLookupRpcEpisode {
        ChapterLookupRpcEpisode {
            key: "episode".to_owned(),
            tmdb_id: Some(123),
            tvdb_id: Some(456),
            imdb_id: Some("tt1234567".to_owned()),
            season_number: 1,
            episode_number: 2,
            duration_ticks: Some(1_800_000_000),
        }
    }

    fn test_state(introdb_base: String, theintrodb_base: String) -> RuntimeState {
        RuntimeState {
            client: None,
            introdb: SourceRuntime::new(&introdb_base, Duration::ZERO),
            introdb_offline: IntroDbOfflineStore::new("", None),
            theintrodb: SourceRuntime::new(&theintrodb_base, Duration::ZERO),
            base_retry_delay: Duration::from_millis(5),
        }
    }

    fn gzip_bytes(raw: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(raw).expect("write gzip");
        encoder.finish().expect("finish gzip")
    }

    #[test]
    fn provider_lookup_prefers_tvdb_then_tmdb_then_imdb() {
        let mut value = episode();
        assert_eq!(provider_for(&value), Some(LookupProvider::Tvdb(456)));
        value.tvdb_id = None;
        assert_eq!(provider_for(&value), Some(LookupProvider::Tmdb(123)));
        value.tmdb_id = None;
        assert_eq!(
            provider_for(&value),
            Some(LookupProvider::Imdb("tt1234567"))
        );
    }

    #[test]
    fn converts_ranges_to_ticks_and_requires_a_real_credits_start() {
        let value = episode();
        let response = MediaResponse {
            intro: vec![SegmentTimestamp {
                start_ms: None,
                end_ms: Some(90_000),
            }],
            credits: vec![SegmentTimestamp {
                start_ms: Some(165_000),
                end_ms: None,
            }],
            ..MediaResponse::default()
        };
        let markers = markers_for_episode(&value, &response, &PluginConfig::default());
        assert_eq!(markers.len(), 3);
        assert_eq!(markers[0].start_position_ticks, 0);
        assert_eq!(markers[1].start_position_ticks, 900_000_000);
        assert_eq!(markers[2].start_position_ticks, 1_650_000_000);
    }

    #[test]
    fn ignores_unbounded_intro_and_credits_without_a_start() {
        let value = episode();
        let response = MediaResponse {
            intro: vec![SegmentTimestamp {
                start_ms: Some(10),
                end_ms: Some(5),
            }],
            credits: vec![SegmentTimestamp {
                start_ms: None,
                end_ms: Some(1_700_000),
            }],
            ..MediaResponse::default()
        };
        assert!(markers_for_episode(&value, &response, &PluginConfig::default()).is_empty());
    }

    #[test]
    fn parses_introdb_and_theintrodb_payload_formats() {
        let top_level = parse_media_response(
            br#"{"imdb_id":"tt5332206","season":2,"episode":1,"start_ms":0,"end_ms":43089,"no_outro":true}"#,
        )
        .expect("top-level format");
        assert_eq!(
            top_level.intro,
            vec![SegmentTimestamp {
                start_ms: Some(0),
                end_ms: Some(43089)
            }]
        );
        assert!(!top_level.no_intro);
        assert!(top_level.no_credits);

        let keyed_objects = parse_media_response(
            br#"{"intro":{"start_sec":5.0,"end_sec":85.5},"outro":{"start_sec":165.0,"end_sec":180.0}}"#,
        )
        .expect("keyed object format");
        assert_eq!(
            keyed_objects.intro,
            vec![SegmentTimestamp {
                start_ms: Some(5000),
                end_ms: Some(85500)
            }]
        );
        assert_eq!(
            keyed_objects.credits,
            vec![SegmentTimestamp {
                start_ms: Some(165000),
                end_ms: Some(180000)
            }]
        );

        let segments_array = parse_media_response(
            br#"{"segments":[{"type":"intro","start_ms":1000,"end_ms":45000},{"type":"credits","start_ms":160000,"end_ms":null}]}"#,
        )
        .expect("segments array format");
        assert_eq!(segments_array.intro.len(), 1);
        assert_eq!(segments_array.credits.len(), 1);
        assert_eq!(segments_array.credits[0].start_ms, Some(160000));
    }

    #[test]
    fn duration_is_sent_in_milliseconds() {
        assert_eq!(duration_ms(Some(1_800_000_000)), Some(180_000));
        assert_eq!(duration_ms(None), None);
    }

    #[test]
    fn skips_overlapping_credits_before_intro_end() {
        let value = episode();
        let response = MediaResponse {
            intro: vec![SegmentTimestamp {
                start_ms: Some(10_000),
                end_ms: Some(90_000),
            }],
            credits: vec![
                SegmentTimestamp {
                    start_ms: Some(60_000),
                    end_ms: None,
                },
                SegmentTimestamp {
                    start_ms: Some(165_000),
                    end_ms: None,
                },
            ],
            ..MediaResponse::default()
        };
        let markers = markers_for_episode(&value, &response, &PluginConfig::default());
        assert_eq!(markers.len(), 3);
        assert_eq!(markers[2].start_position_ticks, 1_650_000_000);
    }

    #[tokio::test]
    async fn introdb_first_merges_missing_credits_from_theintrodb_and_skips_theintrodb_when_complete()
     {
        let introdb_hits = Arc::new(AtomicUsize::new(0));
        let todb_hits = Arc::new(AtomicUsize::new(0));
        let introdb_hits_route = Arc::clone(&introdb_hits);
        let todb_hits_route = Arc::clone(&todb_hits);

        let app = Router::new()
            .route(
                "/segments",
                get(move |Query(params): Query<HashMap<String, String>>| {
                    let hits = Arc::clone(&introdb_hits_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        match params.get("episode").map(String::as_str) {
                            // Ep 1: IntroDB returns both intro & credits -> TheIntroDB should not be called.
                            Some("1") => (
                                StatusCode::OK,
                                json!({
                                    "intro": {"start_ms": 0, "end_ms": 43000},
                                    "credits": {"start_ms": 165000, "end_ms": 180000}
                                })
                                .to_string(),
                            ),
                            // Ep 2: IntroDB returns only intro -> TheIntroDB should complement credits.
                            Some("2") => (
                                StatusCode::OK,
                                json!({"start_ms": 10000, "end_ms": 50000}).to_string(),
                            ),
                            // Ep 4: IntroDB returns intro + no_outro=true -> complete, skip TheIntroDB.
                            Some("4") => (
                                StatusCode::OK,
                                json!({
                                    "intro": {"start_ms": 5000, "end_ms": 45000},
                                    "no_outro": true
                                })
                                .to_string(),
                            ),
                            _ => (StatusCode::NOT_FOUND, String::new()),
                        }
                    }
                }),
            )
            .route(
                "/v4/media",
                get(move |Query(params): Query<HashMap<String, String>>| {
                    let hits = Arc::clone(&todb_hits_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        match params.get("episode").map(String::as_str) {
                            Some("2") => (
                                StatusCode::OK,
                                json!({
                                    "intro": [{"start_ms": 12000, "end_ms": 55000}],
                                    "credits": [{"start_ms": 170000}]
                                })
                                .to_string(),
                            ),
                            Some("3") => (
                                StatusCode::OK,
                                json!({
                                    "intro": [{"start_ms": 0, "end_ms": 60000}]
                                })
                                .to_string(),
                            ),
                            _ => (StatusCode::NOT_FOUND, String::new()),
                        }
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;

        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        // Ep 3 has no IMDb ID -> IntroDB is skipped cleanly and TheIntroDB resolves via TVDb ID.
        let mut ep3 = episode();
        ep3.key = "ep-3".to_owned();
        ep3.episode_number = 3;
        ep3.imdb_id = None;

        // Ep 4 has intro + no_outro=true from IntroDB -> must NOT call TheIntroDB.
        let mut ep4 = episode();
        ep4.key = "ep-4".to_owned();
        ep4.episode_number = 4;

        let mut state = test_state(
            format!("http://{addr}/segments"),
            format!("http://{addr}/v4/media"),
        );
        let cfg = PluginConfig {
            enable_introdb_offline_dump: false,
            ..PluginConfig::default()
        };

        let val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1, ep2, ep3, ep4],
            })
            .expect("request json"),
            &cfg,
            &mut state,
        )
        .await
        .expect("dual-source lookup should succeed");
        let result: LookupRpcResponse = serde_json::from_value(val).expect("valid lookup result");

        assert_eq!(introdb_hits.load(Ordering::SeqCst), 3);
        assert_eq!(todb_hits.load(Ordering::SeqCst), 2);
        assert_eq!(result.markers.len(), 10);
        assert!(result.failed_keys.is_empty());
        assert!(result.unprocessed_keys.is_empty());

        let ep2_markers: Vec<_> = result.markers.iter().filter(|m| m.key == "ep-2").collect();
        assert_eq!(ep2_markers.len(), 3);
        assert_eq!(ep2_markers[0].start_position_ticks, 100_000_000);
        assert_eq!(ep2_markers[1].start_position_ticks, 500_000_000);
        assert_eq!(ep2_markers[2].start_position_ticks, 1_700_000_000);

        let ep3_markers: Vec<_> = result.markers.iter().filter(|m| m.key == "ep-3").collect();
        assert_eq!(ep3_markers.len(), 2);
        assert_eq!(ep3_markers[1].start_position_ticks, 600_000_000);

        server.abort();
    }

    #[tokio::test]
    async fn falls_back_across_provider_ids_and_reports_failed_keys_on_isolated_failure() {
        let app = Router::new().route(
            "/v4/media",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                if params.get("episode").map(String::as_str) == Some("1") {
                    if params.contains_key("tvdb_id") {
                        return (StatusCode::NOT_FOUND, String::new());
                    }
                    if params.get("tmdb_id").map(String::as_str) == Some("123") {
                        return (
                            StatusCode::OK,
                            json!({
                                "intro": [{"start_ms": 5000, "end_ms": 85000}],
                                "credits": [{"start_ms": 170000}]
                            })
                            .to_string(),
                        );
                    }
                }
                if params.get("episode").map(String::as_str) == Some("2") {
                    return (StatusCode::INTERNAL_SERVER_ERROR, String::new());
                }
                (StatusCode::NOT_FOUND, String::new())
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        let mut state = test_state(
            format!("http://{addr}/segments"),
            format!("http://{addr}/v4/media"),
        );
        let fallback_config = PluginConfig {
            enable_introdb: false,
            fallback_provider_ids: true,
            ..PluginConfig::default()
        };
        let result_val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1.clone(), ep2.clone()],
            })
            .expect("request json"),
            &fallback_config,
            &mut state,
        )
        .await
        .expect("isolated failure should preserve ep-1 results");
        let result: LookupRpcResponse =
            serde_json::from_value(result_val).expect("valid lookup result");
        assert_eq!(result.markers.len(), 3);
        assert!(result.markers.iter().all(|m| m.key == "ep-1"));
        assert_eq!(result.markers[0].start_position_ticks, 50_000_000);
        assert_eq!(result.failed_keys, vec!["ep-2".to_owned()]);
        assert!(result.unprocessed_keys.is_empty());

        let default_todb_only = PluginConfig {
            enable_introdb: false,
            ..PluginConfig::default()
        };
        let default_val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1],
            })
            .expect("request json"),
            &default_todb_only,
            &mut state,
        )
        .await
        .expect("primary-id 404 should return empty markers without fallback queries");
        let default_result: LookupRpcResponse =
            serde_json::from_value(default_val).expect("valid default lookup result");
        assert!(default_result.markers.is_empty());
        assert!(default_result.failed_keys.is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn specific_media_rate_limit_does_not_cooldown_whole_source() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_route = Arc::clone(&hits);
        let app = Router::new().route(
            "/v4/media",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let hits = Arc::clone(&hits_route);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    if params.get("episode").map(String::as_str) == Some("1") {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            json!({
                                "code": "specific_media_usage_limit_exceeded",
                                "retry_after_seconds": 3600
                            })
                            .to_string(),
                        );
                    }
                    (
                        StatusCode::OK,
                        json!({"intro": [{"start_ms": 0, "end_ms": 50000}]}).to_string(),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        let mut state = test_state(
            format!("http://{addr}/segments"),
            format!("http://{addr}/v4/media"),
        );
        let cfg = PluginConfig {
            enable_introdb: false,
            ..PluginConfig::default()
        };
        let val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1, ep2],
            })
            .expect("request json"),
            &cfg,
            &mut state,
        )
        .await
        .expect("per-media limit must not abort batch");
        let result: LookupRpcResponse = serde_json::from_value(val).expect("valid result");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert_eq!(result.failed_keys, vec!["ep-1".to_owned()]);
        assert_eq!(result.markers.len(), 2);
        assert!(result.rate_limited_retry_after_seconds.is_none());
        assert!(state.theintrodb.remaining_rate_limit_secs().is_none());
        server.abort();
    }

    #[tokio::test]
    async fn introdb_offline_export_serves_segments_segmentless_and_caches_to_disk() {
        let export_hits = Arc::new(AtomicUsize::new(0));
        let online_introdb_hits = Arc::new(AtomicUsize::new(0));
        let todb_hits = Arc::new(AtomicUsize::new(0));

        let segments_csv = "\
imdb_id,is_movie,season,episode,segment,start_ms,end_ms,confidence,submission_count,updated_at
tt1234567,f,1,1,intro,5000,45000,0.8,2,2026-01-01T00:00:00Z
tt1234567,f,1,1,intro,6000,46000,0.95,5,2026-01-02T00:00:00Z
tt1234567,f,1,1,outro,165000,180000,0.9,3,2026-01-02T00:00:00Z
tt1234567,f,1,2,intro,0,40000,1.0,4,2026-01-02T00:00:00Z
tt9999999,t,0,0,intro,0,90000,1.0,1,2026-01-02T00:00:00Z
";
        let segmentless_csv = "\
imdb_id,is_movie,season,episode,segment,updated_at
tt1234567,f,1,2,outro,2026-01-02T00:00:00Z
";
        let segments_gz = Arc::new(gzip_bytes(segments_csv.as_bytes()));
        let segmentless_gz = Arc::new(gzip_bytes(segmentless_csv.as_bytes()));
        let manifest_json = Arc::new(
            json!({
                "schema_version": 1,
                "generated_at": "2026-01-03T00:00:00Z",
                "files": {
                    "segments.csv.gz": {
                        "sha256": sha256_hex(&segments_gz),
                        "bytes": segments_gz.len()
                    },
                    "segmentless.csv.gz": {
                        "sha256": sha256_hex(&segmentless_gz),
                        "bytes": segmentless_gz.len()
                    }
                }
            })
            .to_string(),
        );

        let export_hits_m = Arc::clone(&export_hits);
        let manifest_route = Arc::clone(&manifest_json);
        let segments_route = Arc::clone(&segments_gz);
        let segmentless_route = Arc::clone(&segmentless_gz);
        let online_hits_route = Arc::clone(&online_introdb_hits);
        let todb_hits_route = Arc::clone(&todb_hits);

        let app = Router::new()
            .route(
                "/export/manifest.json",
                get(move || {
                    let hits = Arc::clone(&export_hits_m);
                    let body = Arc::clone(&manifest_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::OK, (*body).clone())
                    }
                }),
            )
            .route(
                "/export/segments.csv.gz",
                get(move || {
                    let body = Arc::clone(&segments_route);
                    async move { (StatusCode::OK, (*body).clone()) }
                }),
            )
            .route(
                "/export/segmentless.csv.gz",
                get(move || {
                    let body = Arc::clone(&segmentless_route);
                    async move { (StatusCode::OK, (*body).clone()) }
                }),
            )
            .route(
                "/segments",
                get(move || {
                    let hits = Arc::clone(&online_hits_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::NOT_FOUND, String::new())
                    }
                }),
            )
            .route(
                "/v4/media",
                get(move || {
                    let hits = Arc::clone(&todb_hits_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::NOT_FOUND, String::new())
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let cache_dir = tempfile::tempdir().expect("tempdir");
        let mut state = RuntimeState {
            client: None,
            introdb: SourceRuntime::new(&format!("http://{addr}/segments"), Duration::ZERO),
            introdb_offline: IntroDbOfflineStore::new(
                &format!("http://{addr}/export"),
                Some(cache_dir.path().to_path_buf()),
            ),
            theintrodb: SourceRuntime::new(&format!("http://{addr}/v4/media"), Duration::ZERO),
            base_retry_delay: Duration::from_millis(5),
        };

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        let val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1.clone(), ep2.clone()],
            })
            .expect("request json"),
            &PluginConfig::default(),
            &mut state,
        )
        .await
        .expect("offline export lookup should succeed");
        let result: LookupRpcResponse = serde_json::from_value(val).expect("valid result");

        // Higher-confidence row (6000..46000) won for ep1, plus outro 165000.
        // Ep2 had intro (0..40000) AND segmentless outro -> TheIntroDB must not be called!
        assert_eq!(export_hits.load(Ordering::SeqCst), 1);
        assert_eq!(online_introdb_hits.load(Ordering::SeqCst), 0);
        assert_eq!(todb_hits.load(Ordering::SeqCst), 0);
        assert_eq!(result.markers.len(), 5);
        let ep1_markers: Vec<_> = result.markers.iter().filter(|m| m.key == "ep-1").collect();
        assert_eq!(ep1_markers[0].start_position_ticks, 60_000_000);
        assert_eq!(ep1_markers[1].start_position_ticks, 460_000_000);
        assert_eq!(ep1_markers[2].start_position_ticks, 1_650_000_000);

        // Fresh RuntimeState pointing at the same disk cache must load from disk with 0 network calls.
        let mut restarted_state = RuntimeState {
            client: None,
            introdb: SourceRuntime::new(&format!("http://{addr}/segments"), Duration::ZERO),
            introdb_offline: IntroDbOfflineStore::new(
                &format!("http://{addr}/export"),
                Some(cache_dir.path().to_path_buf()),
            ),
            theintrodb: SourceRuntime::new(&format!("http://{addr}/v4/media"), Duration::ZERO),
            base_retry_delay: Duration::from_millis(5),
        };
        let second_val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1, ep2],
            })
            .expect("request json"),
            &PluginConfig::default(),
            &mut restarted_state,
        )
        .await
        .expect("restarted disk cache lookup should succeed");
        let second_result: LookupRpcResponse =
            serde_json::from_value(second_val).expect("valid second result");
        assert_eq!(second_result.markers.len(), 5);
        assert_eq!(
            export_hits.load(Ordering::SeqCst),
            1,
            "fresh disk cache should avoid re-fetching manifest"
        );
        server.abort();
    }

    #[tokio::test]
    async fn theintrodb_rate_limit_does_not_block_introdb_and_leaves_misses_unprocessed() {
        let todb_hits = Arc::new(AtomicUsize::new(0));
        let todb_hits_route = Arc::clone(&todb_hits);

        let app = Router::new()
            .route(
                "/segments",
                get(|Query(params): Query<HashMap<String, String>>| async move {
                    if params.get("episode").map(String::as_str) == Some("1") {
                        (
                            StatusCode::OK,
                            json!({"start_ms": 0, "end_ms": 45000}).to_string(),
                        )
                    } else {
                        (StatusCode::NOT_FOUND, String::new())
                    }
                }),
            )
            .route(
                "/v4/media",
                get(move || {
                    let hits = Arc::clone(&todb_hits_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        (
                            StatusCode::TOO_MANY_REQUESTS,
                            json!({
                                "code": "usage_limit_exceeded",
                                "retry_after_seconds": 50536
                            })
                            .to_string(),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        let mut state = test_state(
            format!("http://{addr}/segments"),
            format!("http://{addr}/v4/media"),
        );

        let cfg = PluginConfig {
            source_order: SourceOrder::TheintrodbFirst,
            enable_introdb_offline_dump: false,
            ..PluginConfig::default()
        };
        let val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1, ep2],
            })
            .expect("request json"),
            &cfg,
            &mut state,
        )
        .await
        .expect("IntroDB should keep serving even when TheIntroDB is rate-limited");
        let result: LookupRpcResponse = serde_json::from_value(val).expect("valid lookup result");

        assert_eq!(todb_hits.load(Ordering::SeqCst), 1);
        assert_eq!(result.markers.len(), 2);
        assert_eq!(result.unprocessed_keys, vec!["ep-2".to_owned()]);
        assert!(result.rate_limited_retry_after_seconds.is_none());
        assert!(state.theintrodb.remaining_rate_limit_secs().is_some());
        assert!(state.introdb.remaining_rate_limit_secs().is_none());

        server.abort();
    }

    #[tokio::test]
    async fn mid_batch_rate_limit_preserves_succeeded_and_marks_remaining_unprocessed() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_route = Arc::clone(&hits);
        let app = Router::new().route(
            "/v4/media",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let hits = Arc::clone(&hits_route);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    if params.get("episode").map(String::as_str) == Some("1") {
                        return (
                            StatusCode::OK,
                            json!({"intro": [{"start_ms": 0, "end_ms": 40000}]}).to_string(),
                        );
                    }
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        json!({
                            "code": "usage_limit_exceeded",
                            "retry_after_seconds": 3600
                        })
                        .to_string(),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;
        let mut ep3 = episode();
        ep3.key = "ep-3".to_owned();
        ep3.episode_number = 3;

        let mut state = test_state(
            format!("http://{addr}/segments"),
            format!("http://{addr}/v4/media"),
        );
        let todb_only = PluginConfig {
            enable_introdb: false,
            ..PluginConfig::default()
        };
        let val = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1, ep2, ep3],
            })
            .expect("request json"),
            &todb_only,
            &mut state,
        )
        .await
        .expect("partial batch before rate limit should return structured outcome");
        let result: LookupRpcResponse = serde_json::from_value(val).expect("valid partial result");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert_eq!(result.markers.len(), 2);
        assert_eq!(
            result.unprocessed_keys,
            vec!["ep-2".to_owned(), "ep-3".to_owned()]
        );
        assert!(result.rate_limited_retry_after_seconds.is_some());
        server.abort();
    }

    #[tokio::test]
    async fn aborts_immediately_when_only_enabled_source_hits_usage_limit_and_skips_subsequent_batches()
     {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_route = Arc::clone(&hits);
        let app = Router::new().route(
            "/v4/media",
            get(move || {
                let hits = Arc::clone(&hits_for_route);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        json!({
                            "code": "usage_limit_exceeded",
                            "error": "Usage limit exceeded",
                            "retry_after": "14.0 hours",
                            "retry_after_seconds": 50536
                        })
                        .to_string(),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut ep1 = episode();
        ep1.key = "ep-1".to_owned();
        ep1.episode_number = 1;
        let mut ep2 = episode();
        ep2.key = "ep-2".to_owned();
        ep2.episode_number = 2;

        let mut state = test_state(
            format!("http://{addr}/segments"),
            format!("http://{addr}/v4/media"),
        );
        let todb_only = PluginConfig {
            enable_introdb: false,
            ..PluginConfig::default()
        };
        let err = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1.clone(), ep2.clone()],
            })
            .expect("request json"),
            &todb_only,
            &mut state,
        )
        .await
        .expect_err("quota exhaustion must abort immediately");
        assert_eq!(err.code, "CHAPTER_LOOKUP_RATE_LIMITED");
        assert!(
            err.message.contains("retry_after_seconds=50536"),
            "{}",
            err.message
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        let second_err = lookup_with_config(
            serde_json::to_value(ChapterLookupRpcRequest {
                episodes: vec![ep1],
            })
            .expect("request json"),
            &todb_only,
            &mut state,
        )
        .await
        .expect_err("subsequent batch during cooldown must fail fast without network call");
        assert_eq!(second_err.code, "CHAPTER_LOOKUP_RATE_LIMITED");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn offline_export_failure_falls_back_to_online_introdb_and_respects_retry_cooldown() {
        let export_hits = Arc::new(AtomicUsize::new(0));
        let online_hits = Arc::new(AtomicUsize::new(0));
        let export_hits_route = Arc::clone(&export_hits);
        let online_hits_route = Arc::clone(&online_hits);

        let app = Router::new()
            .route(
                "/export/manifest.json",
                get(move || {
                    let hits = Arc::clone(&export_hits_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::SERVICE_UNAVAILABLE, String::new())
                    }
                }),
            )
            .route(
                "/segments",
                get(move || {
                    let hits = Arc::clone(&online_hits_route);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        (
                            StatusCode::OK,
                            json!({
                                "intro": {"start_ms": 0, "end_ms": 42000},
                                "no_outro": true
                            })
                            .to_string(),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let mut state = RuntimeState {
            client: None,
            introdb: SourceRuntime::new(&format!("http://{addr}/segments"), Duration::ZERO),
            introdb_offline: IntroDbOfflineStore::new(&format!("http://{addr}/export"), None),
            theintrodb: SourceRuntime::new(&format!("http://{addr}/v4/media"), Duration::ZERO),
            base_retry_delay: Duration::from_millis(5),
        };
        let ep1 = episode();
        let cfg = PluginConfig {
            enable_theintrodb: false,
            ..PluginConfig::default()
        };

        for _ in 0..2 {
            let val = lookup_with_config(
                serde_json::to_value(ChapterLookupRpcRequest {
                    episodes: vec![ep1.clone()],
                })
                .expect("request json"),
                &cfg,
                &mut state,
            )
            .await
            .expect("online fallback should succeed");
            let result: LookupRpcResponse = serde_json::from_value(val).expect("valid result");
            assert_eq!(result.markers.len(), 2);
        }

        assert_eq!(
            export_hits.load(Ordering::SeqCst),
            1,
            "failed export fetch must enter cooldown instead of retrying every batch"
        );
        assert_eq!(online_hits.load(Ordering::SeqCst), 2);
        server.abort();
    }
}
