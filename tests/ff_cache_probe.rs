//! Contract, cryptographic vector, protocol client, and stdio JSON-RPC lifecycle tests for
//! `org.lux.ff-cache-probe`.

use std::{path::PathBuf, process::Stdio, sync::Arc};

use axum::{
    Router,
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::Response,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STD};
use hmac::{Hmac, Mac};
use luxd::application::{
    ff_cache::{
        MEDIA_PROBE_CACHE_MISS_ERROR_CODE,
        cbor::{self, CborValue},
        client::{FfCacheClient, FfCacheConfig},
        crypto_v2::{
            hchacha20, hkdf_sha256, open_v2_request_envelope_for_server,
            seal_v2_response_envelope_for_server, sign_v2_request, x25519, x25519_public_key,
            xchacha20_poly1305_decrypt, xchacha20_poly1305_encrypt,
        },
        normalizer::normalize_cache_payload,
    },
    plugin_protocol::{MediaProbeRpcStreamType, PluginManifest},
};
use serde_json::{Value, json};
use sha2::Sha256;
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
};

type HmacSha256 = Hmac<Sha256>;

const SAMPLE_SHA1: &str = "a94a8fe5ccb19ba61c4c0873d391e987982fbbd3";
const MISS_SHA1: &str = "0000000000000000000000000000000000000000";
const UNAUTH_SHA1: &str = "1111111111111111111111111111111111111111";

fn sample_ffprobe_json() -> Value {
    json!({
        "format": {
            "format_name": "matroska,webm",
            "size": "1234567890",
            "duration": "120.500",
            "bit_rate": "8000000"
        },
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "hevc",
                "width": 3840,
                "height": 2160,
                "avg_frame_rate": "24000/1001",
                "pix_fmt": "yuv420p10le",
                "bits_per_raw_sample": "10",
                "color_space": "bt2020nc",
                "color_transfer": "smpte2084",
                "color_primaries": "bt2020",
                "disposition": {"default": 1, "forced": 0},
                "side_data_list": [
                    {"side_data_type": "DOVI configuration record", "dv_profile": 8}
                ]
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "eac3",
                "channels": 6,
                "channel_layout": "5.1(side)",
                "sample_rate": "48000",
                "tags": {"language": "eng", "title": "English 5.1"},
                "disposition": {"default": 1, "forced": 0}
            },
            {
                "index": 2,
                "codec_type": "subtitle",
                "codec_name": "ass",
                "tags": {"language": "zho", "title": "简体中文"},
                "disposition": {"default": 0, "forced": 1}
            }
        ]
    })
}

fn sample_emby_media_source_json() -> Value {
    json!({
        "MediaSourceInfo": {
            "Container": "mkv",
            "Size": 2_147_483_648_i64,
            "RunTimeTicks": 54_000_000_000_i64,
            "Bitrate": 12_500_000,
            "MediaStreams": [
                {
                    "Index": 0,
                    "Type": "Video",
                    "Codec": "HEVC",
                    "Width": 3840,
                    "Height": 2160,
                    "AverageFrameRate": 23.976,
                    "BitDepth": 10,
                    "VideoRange": "HDR10",
                    "DvProfile": 8,
                    "IsDefault": true,
                    "IsForced": false
                },
                {
                    "Index": 1,
                    "Type": "Audio",
                    "Codec": "TRUEHD",
                    "Language": "eng",
                    "Title": "TrueHD Atmos",
                    "Channels": 8,
                    "SampleRate": 48000,
                    "IsDefault": true,
                    "IsForced": false
                }
            ]
        }
    })
}

#[test]
fn manifest_passes_protocol_validation_and_declares_media_probe() {
    let manifest_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("manifests/org.lux.ff-cache-probe.json");
    let raw = std::fs::read_to_string(&manifest_path).expect("read manifest");
    let mut doc: Value = serde_json::from_str(&raw).expect("parse manifest json");
    doc["version"] = json!("0.1.0");
    doc["runtime"]["entrypoint"] = json!("binaries/linux-x86_64/lux-plugin-ff-cache-probe");

    let manifest = PluginManifest::from_value(doc).expect("manifest must validate");
    assert_eq!(manifest.id, "org.lux.ff-cache-probe");
    assert_eq!(manifest.plugin_type, "media_probe");
    assert_eq!(manifest.category, "MEDIA");
    assert!(manifest.capabilities.iter().any(|c| c == "media.probe"));
    assert_eq!(manifest.runtime.transport.as_deref(), Some("uds-http"));
}

#[test]
fn rfc_crypto_vectors_and_cbor_roundtrip_match_specifications() {
    // RFC 7748 Section 6.1 X25519 test vector.
    let alice_priv: [u8; 32] =
        hex::decode("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a")
            .unwrap()
            .try_into()
            .unwrap();
    let alice_pub = x25519_public_key(&alice_priv);
    assert_eq!(
        hex::encode(alice_pub),
        "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"
    );
    let bob_priv: [u8; 32] =
        hex::decode("5dab087e624a8a4b79e17f8b83800ee66f3bb1292618b6fd1c2f8b27ff88e0eb")
            .unwrap()
            .try_into()
            .unwrap();
    let bob_pub = x25519_public_key(&bob_priv);
    assert_eq!(
        hex::encode(bob_pub),
        "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f"
    );
    let shared_a = x25519(&alice_priv, &bob_pub);
    let shared_b = x25519(&bob_priv, &alice_pub);
    assert_eq!(shared_a, shared_b);
    assert_eq!(
        hex::encode(shared_a),
        "4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742"
    );

    // RFC 5869 Appendix A.1 HKDF-SHA256 Test Case 1.
    let ikm = hex::decode("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b").unwrap();
    let salt = hex::decode("000102030405060708090a0b0c").unwrap();
    let info = hex::decode("f0f1f2f3f4f5f6f7f8f9").unwrap();
    let okm = hkdf_sha256(&ikm, &salt, &info, 42);
    assert_eq!(
        hex::encode(okm),
        "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865"
    );

    // draft-irtf-cfrg-xchacha HChaCha20 & XChaCha20-Poly1305 test vectors.
    let key: [u8; 32] =
        hex::decode("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
            .unwrap()
            .try_into()
            .unwrap();
    let nonce16: [u8; 16] = hex::decode("000000090000004a0000000031415927")
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(
        hex::encode(hchacha20(&key, &nonce16)),
        "82413b4227b27bfed30e42508a877d73a0f9e4d58a74a853c12ec41326d3ecdc"
    );

    let xkey: [u8; 32] =
        hex::decode("808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f")
            .unwrap()
            .try_into()
            .unwrap();
    let xnonce: [u8; 24] = hex::decode("404142434445464748494a4b4c4d4e4f5051525354555657")
        .unwrap()
        .try_into()
        .unwrap();
    let aad = hex::decode("50515253c0c1c2c3c4c5c6c7").unwrap();
    let pt = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
    let ct = xchacha20_poly1305_encrypt(&xkey, &xnonce, pt, &aad);
    assert_eq!(
        hex::encode(&ct),
        concat!(
            "bd6d179d3e83d43b9576579493c0e939572a1700252bfaccbed2902c21396cbb",
            "731c7f1b0b4aa6440bf3a82f4eda7e39ae64c6708c54c216cb96b72e1213b452",
            "2f8c9ba40db5d945b11b69b982c1bb9e3f3fac2bc369488f76b2383565d3fff9",
            "21f9664c97637da9768812f615c68b13b52ec0875924c1c7987947deafd8780acf49"
        )
    );
    assert_eq!(
        xchacha20_poly1305_decrypt(&xkey, &xnonce, &ct, &aad).unwrap(),
        pt
    );

    // Deterministic CBOR roundtrip.
    let val = CborValue::Map(vec![
        (CborValue::Text("b".to_owned()), CborValue::Bool(true)),
        (CborValue::Text("a".to_owned()), CborValue::Int(-42)),
        (
            CborValue::Text("raw".to_owned()),
            CborValue::Bytes(vec![1, 2, 3]),
        ),
    ]);
    let encoded = cbor::encode(&val).unwrap();
    let decoded = cbor::decode(&encoded).unwrap();
    assert_eq!(decoded.map_get("a"), Some(&CborValue::Int(-42)));
    assert_eq!(decoded.map_get("b"), Some(&CborValue::Bool(true)));
    assert_eq!(
        decoded.map_get("raw"),
        Some(&CborValue::Bytes(vec![1, 2, 3]))
    );
}

#[test]
fn normalizer_handles_ffprobe_and_emby_media_source_payloads() {
    let ff = normalize_cache_payload(&json!({"data": sample_ffprobe_json()})).unwrap();
    assert_eq!(ff.container.as_deref(), Some("matroska,webm"));
    assert_eq!(ff.source_size, Some(1_234_567_890));
    assert_eq!(ff.duration_ticks, Some(1_205_000_000));
    assert_eq!(ff.streams.len(), 3);
    assert!(matches!(
        ff.streams[0].stream_type,
        MediaProbeRpcStreamType::Video
    ));
    assert_eq!(ff.streams[0].codec.as_deref(), Some("hevc"));
    assert!(matches!(
        ff.streams[2].stream_type,
        MediaProbeRpcStreamType::Subtitle
    ));
    assert!(ff.streams[2].is_forced);

    let emby = normalize_cache_payload(&sample_emby_media_source_json()).unwrap();
    assert_eq!(emby.container.as_deref(), Some("mkv"));
    assert_eq!(emby.source_size, Some(2_147_483_648));
    assert_eq!(emby.duration_ticks, Some(54_000_000_000));
    assert_eq!(emby.streams.len(), 2);
    assert_eq!(emby.streams[0].details["dvProfile"], json!(8));
    assert_eq!(emby.streams[1].codec.as_deref(), Some("truehd"));
}

#[derive(Clone)]
struct MockServerState {
    server_priv: [u8; 32],
    shared_secret: String,
    key_id: String,
}

async fn handle_v2(
    State(state): State<Arc<MockServerState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let client_id = headers
        .get("x-mt-client-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let key_id = headers
        .get("x-mt-key-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let ts = headers
        .get("x-mt-timestamp")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let nonce = headers
        .get("x-mt-nonce")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let sig = headers
        .get("x-mt-signature-v2")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();

    let info = format!("ff-cache-v2\n{key_id}\ndirectional-keys");
    let Ok((plain, keys)) = open_v2_request_envelope_for_server(
        &body,
        &state.server_priv,
        b"ff-cache-v2",
        info.as_bytes(),
        &[],
    ) else {
        return Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .body(axum::body::Body::empty())
            .unwrap();
    };
    let expected_sig = sign_v2_request(
        &keys.sig_key,
        "POST",
        "/api/v2/exchange",
        ts,
        nonce,
        &body,
        client_id,
        key_id,
    )
    .unwrap();
    if sig != expected_sig {
        return Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .body(axum::body::Body::empty())
            .unwrap();
    }

    let req: Value = serde_json::from_slice(&plain).unwrap();
    let sha1 = req["sha1"].as_str().unwrap_or_default();
    let (status, resp_json) = if sha1 == SAMPLE_SHA1 {
        (
            StatusCode::OK,
            json!({"found": true, "data": sample_ffprobe_json()}),
        )
    } else if sha1 == UNAUTH_SHA1 {
        (
            StatusCode::BAD_REQUEST,
            json!({"error": "authorization expired"}),
        )
    } else {
        (StatusCode::OK, json!({"found": false}))
    };

    let sealed = seal_v2_response_envelope_for_server(
        &serde_json::to_vec(&resp_json).unwrap(),
        &keys,
        &state.key_id,
        true,
        &[],
    )
    .unwrap();
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/cbor")
        .body(axum::body::Body::from(sealed))
        .unwrap()
}

#[derive(serde::Deserialize)]
struct QueryParams {
    sha1: String,
    service: Option<String>,
    size: Option<i64>,
}

async fn handle_v1_or_bearer(
    State(state): State<Arc<MockServerState>>,
    headers: HeaderMap,
    Query(query): Query<QueryParams>,
) -> Response {
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if auth != format!("Bearer {}", state.shared_secret) {
            return Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .body(axum::body::Body::empty())
                .unwrap();
        }
    } else {
        let ts = headers
            .get("x-mt-timestamp")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let nonce = headers
            .get("x-mt-nonce")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let sig = headers
            .get("x-mt-signature")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let service = query.service.as_deref().unwrap_or("organize_ff");
        let mut full_path = format!(
            "/api/v1/ff-probe-cache/query?sha1={}&service={service}",
            query.sha1
        );
        if let Some(size) = query.size {
            full_path.push_str(&format!("&size={size}"));
        }
        let canonical = format!("GET\n{full_path}\n{ts}\n{nonce}");
        let mut mac = HmacSha256::new_from_slice(state.shared_secret.as_bytes()).unwrap();
        mac.update(canonical.as_bytes());
        let expected = BASE64_STD.encode(mac.finalize().into_bytes());
        if sig != expected {
            return Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .body(axum::body::Body::empty())
                .unwrap();
        }
    }

    if query.sha1 == SAMPLE_SHA1 {
        let body = serde_json::to_vec(&sample_emby_media_source_json()).unwrap();
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(body))
            .unwrap()
    } else {
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(axum::body::Body::empty())
            .unwrap()
    }
}

#[tokio::test]
async fn clients_and_stdio_plugin_lifecycle_work_end_to_end() {
    let server_priv: [u8; 32] =
        hex::decode("5dab087e624a8a4b79e17f8b83800ee66f3bb1292618b6fd1c2f8b27ff88e0eb")
            .unwrap()
            .try_into()
            .unwrap();
    let server_pub_hex = hex::encode(x25519_public_key(&server_priv));
    let state = Arc::new(MockServerState {
        server_priv,
        shared_secret: "test-shared-secret".to_owned(),
        key_id: "ffv2-current".to_owned(),
    });

    let app = Router::new()
        .route("/api/v2/exchange", post(handle_v2))
        .route("/api/v1/ff-probe-cache/query", get(handle_v1_or_bearer))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let endpoint = format!("http://{addr}");

    // 1. Private network rejected by default.
    let blocked = FfCacheConfig::from_json(&json!({
        "endpoint": endpoint,
        "protocol": "v2",
        "serverPublicKey": server_pub_hex,
    }));
    assert!(blocked.is_err());

    // 2. v2 hit, miss, and 400 auth rejection.
    let v2_cfg = FfCacheConfig::from_json(&json!({
        "endpoint": endpoint,
        "protocol": "v2",
        "serverPublicKey": server_pub_hex,
        "allowPrivateNetwork": true,
    }))
    .unwrap();
    let v2_client = FfCacheClient::new(v2_cfg).unwrap();
    let hit = v2_client
        .query_by_sha1(SAMPLE_SHA1, Some(1_234_567_890))
        .await
        .unwrap();
    assert_eq!(hit.container.as_deref(), Some("matroska,webm"));
    assert_eq!(hit.streams.len(), 3);

    let miss_err = v2_client.query_by_sha1(MISS_SHA1, None).await.unwrap_err();
    assert_eq!(miss_err.code, MEDIA_PROBE_CACHE_MISS_ERROR_CODE);

    let auth_err = v2_client
        .query_by_sha1(UNAUTH_SHA1, None)
        .await
        .unwrap_err();
    assert_eq!(auth_err.code, "MEDIA_PROBE_HTTP_403");

    // 3. v1 and http_bearer clients.
    for proto in ["v1", "http_bearer"] {
        let cfg = FfCacheConfig::from_json(&json!({
            "endpoint": endpoint,
            "protocol": proto,
            "sharedSecret": "test-shared-secret",
            "allowPrivateNetwork": true,
        }))
        .unwrap();
        let client = FfCacheClient::new(cfg).unwrap();
        let res = client
            .query_by_sha1(SAMPLE_SHA1, Some(2_147_483_648))
            .await
            .unwrap();
        assert_eq!(res.container.as_deref(), Some("mkv"));
        let miss = client.query_by_sha1(MISS_SHA1, None).await.unwrap_err();
        assert_eq!(miss.code, MEDIA_PROBE_CACHE_MISS_ERROR_CODE);
    }

    // 4. Spawn compiled plugin binary over stdio JSON-RPC.
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("org.lux.ff-cache-probe.json");
    std::fs::write(
        &cfg_path,
        serde_json::to_vec(&json!({
            "endpoint": endpoint,
            "protocol": "v2",
            "serverPublicKey": server_pub_hex,
            "allowPrivateNetwork": true,
        }))
        .unwrap(),
    )
    .unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_lux-plugin-ff-cache-probe"))
        .env("LUX_PLUGIN_CONFIG_PATH", &cfg_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();

    async fn rpc(
        stdin: &mut tokio::process::ChildStdin,
        stdout: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
        req: Value,
    ) -> Value {
        let mut line = serde_json::to_vec(&req).unwrap();
        line.push(b'\n');
        stdin.write_all(&line).await.unwrap();
        stdin.flush().await.unwrap();
        let resp_line = stdout.next_line().await.unwrap().unwrap();
        serde_json::from_str(&resp_line).unwrap()
    }

    let hello = rpc(
        &mut stdin,
        &mut stdout,
        json!({"id": "1", "method": "plugin.hello", "params": {}}),
    )
    .await;
    assert_eq!(hello["result"]["id"], "org.lux.ff-cache-probe");

    let health = rpc(
        &mut stdin,
        &mut stdout,
        json!({"id": "2", "method": "plugin.health", "params": {}}),
    )
    .await;
    assert_eq!(health["result"]["available"], true);

    let probe_hit = rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": "3",
            "method": "media.probe",
            "params": {
                "url": "https://example.invalid/video.mkv",
                "sha1": SAMPLE_SHA1,
                "fileSize": 1_234_567_890
            }
        }),
    )
    .await;
    assert_eq!(probe_hit["result"]["container"], "matroska,webm");

    let probe_no_sha1 = rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": "4",
            "method": "media.probe",
            "params": {"url": "https://example.invalid/video.mkv"}
        }),
    )
    .await;
    assert_eq!(
        probe_no_sha1["error"]["code"],
        MEDIA_PROBE_CACHE_MISS_ERROR_CODE
    );

    let shutdown = rpc(
        &mut stdin,
        &mut stdout,
        json!({"id": "5", "method": "plugin.shutdown", "params": {}}),
    )
    .await;
    assert_eq!(shutdown["result"]["accepted"], true);
    let status = child.wait().await.unwrap();
    assert!(status.success());

    server_task.abort();
}
