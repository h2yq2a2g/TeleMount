use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tm_cfapi::CfBackendPort;
use tm_core::{
    AccountId, AccountRecord, AccountRole, BootstrapPointer, DeviceId, LocalConfig, NodeId,
    OnboardingStep,
};
use tm_crypto::MasterKeys;
use tm_db::{Database, ROOT_NODE_ID};
use tm_engine::StorageEngine;
use tm_localsync::LocalSyncBackend;
use tm_tg::{MockHub, MockTransport, TgPool, TgTransport};

use crate::adapters::{EngineCfPort, EngineLocalSyncPort};
use crate::bootstrap::{load_bootstrap, save_bootstrap};
use crate::dto::{AppSettings, UpdateInfo};
use crate::state::{AppState, hex_decode, hex_encode};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("{prefix}-{}", NodeId::new()));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn make_engine(tmp: &TempDir) -> (Arc<StorageEngine>, PathBuf) {
    let sync_root = tmp.path().join("mount");
    let data_dir = tmp.path().join("data");
    fs::create_dir_all(&sync_root).unwrap();
    fs::create_dir_all(&data_dir).unwrap();

    let db = Arc::new(Database::open_in_memory().unwrap());
    db.save_local_config(&LocalConfig {
        sync_root: sync_root.clone(),
        data_dir: data_dir.clone(),
        device_id: DeviceId::new(),
        device_name: "TestPC".into(),
        ..Default::default()
    })
    .unwrap();

    let hub = MockHub::new();
    let tr = Arc::new(MockTransport::with_hub(hub));
    let ch = tr
        .create_private_channel("Vault", "test")
        .await
        .unwrap();
    let acc_id = AccountId::new();
    db.upsert_account(&AccountRecord {
        account_id: acc_id,
        role: AccountRole::Primary,
        label: "Primary".into(),
        phone_hint: None,
        api_id: 1,
        dpapi_api_hash: Vec::new(),
        dpapi_session: Vec::new(),
        channel_id: ch.channel_id,
        channel_access_hash: ch.access_hash,
        channel_title: "Vault".into(),
        enabled: true,
        created_at: 1,
    })
    .unwrap();
    let pool = Arc::new(TgPool::new());
    pool.insert(acc_id, AccountRole::Primary, tr);
    let keys = Arc::new(MasterKeys::from_master_key([0x55; 32]));
    let engine = Arc::new(StorageEngine::new(db, keys, [0x22; 16], pool, data_dir, None).unwrap());
    (engine, sync_root)
}

#[test]
fn bootstrap_pointer_roundtrip_stays_under_1kb() {
    let tmp = TempDir::new("tm-app-boot");
    let path = tmp.path().join("TeleMount").join("bootstrap.json");
    let ptr = BootstrapPointer::new(
        PathBuf::from(r"D:\TeleMountData"),
        PathBuf::from(r"D:\TeleMount"),
        1_700_000_000_000,
    );
    save_bootstrap(&path, &ptr).unwrap();
    let raw = fs::read_to_string(&path).unwrap();
    assert!(raw.len() < 1024);
    let loaded = load_bootstrap(&path).unwrap().unwrap();
    assert_eq!(loaded, ptr);

    let state = AppState::with_bootstrap_path(path);
    let ob = state.onboarding_state().unwrap();
    assert_eq!(ob.step, OnboardingStep::Telegram);
    assert!(ob.has_bootstrap);
}

#[test]
fn hex_and_dto_json_parity_match_ui_camel_case() {
    let bytes = [0x00, 0xAB, 0xCD, 0xEF];
    let enc = hex_encode(&bytes);
    assert_eq!(enc, "00abcdef");
    assert_eq!(hex_decode(&enc).unwrap(), bytes);

    let settings = AppSettings {
        config: LocalConfig::default(),
        multi_device_sync_enabled: true,
        multi_device_sync_interval_secs: 45,
    };
    let val = serde_json::to_value(&settings).unwrap();
    assert_eq!(val["multiDeviceSyncEnabled"], true);
    assert_eq!(val["multiDeviceSyncIntervalSecs"], 45);
    assert!(val.get("syncRoot").is_some());
    assert!(val.get("vault").is_some());

    let upd = UpdateInfo {
        current_version: "1.0.0".into(),
        latest_version: Some("1.0.1".into()),
        update_available: true,
        release_notes: Some("Fixes".into()),
        published_at: None,
        checked_at: 100,
        configured: true,
        error: None,
    };
    let uval = serde_json::to_value(&upd).unwrap();
    assert_eq!(uval["updateAvailable"], true);
    assert_eq!(uval["currentVersion"], "1.0.0");
    assert_eq!(uval["configured"], true);
}

#[tokio::test]
async fn cf_port_adapter_is_idempotent_and_uses_single_trash() {
    let tmp = TempDir::new("tm-app-cfport");
    let (engine, sync_root) = make_engine(&tmp).await;
    let port = EngineCfPort::new(Arc::clone(&engine), sync_root.clone());

    let docs = sync_root.join("docs");
    fs::create_dir_all(&docs).unwrap();
    let file_path = docs.join("notes.txt");
    fs::write(&file_path, b"hello cfapi").unwrap();

    port.on_local_mkdir("docs").await.unwrap();
    port.on_local_dirty("docs/notes.txt", 11, 1000).await.unwrap();
    // Duplicate event with same (size, mtime) must be a no-op (no duplicate version created).
    port.on_local_dirty("docs/notes.txt", 11, 1000).await.unwrap();

    let stat = port.stat_by_path("docs/notes.txt").await.unwrap().unwrap();
    assert_eq!(stat.size, 11);
    assert_eq!(engine.list_versions(stat.node_id).unwrap().len(), 1);

    let read = port.fetch_range(stat.node_id, 0, 11).await.unwrap();
    assert_eq!(read, b"hello cfapi");

    port.on_local_rename("docs/notes.txt", "docs/notes-v2.txt")
        .await
        .unwrap();
    assert!(port.stat_by_path("docs/notes-v2.txt").await.unwrap().is_some());

    // Delete routes through Single Trash.
    port.on_local_delete("docs/notes-v2.txt", false).await.unwrap();
    assert_eq!(engine.list_trash().unwrap().len(), 1);
}

#[tokio::test]
async fn local_sync_port_adapter_uploads_dedups_and_downloads() {
    let tmp = TempDir::new("tm-app-lsport");
    let (engine, _sync_root) = make_engine(&tmp).await;
    let port = EngineLocalSyncPort::new(Arc::clone(&engine));

    let src = tmp.path().join("photo.bin");
    fs::write(&src, b"pixel-data-0123456789").unwrap();

    let dir = port.mkdir(ROOT_NODE_ID, "Computers/TestPC/Docs").await.unwrap();
    let uploaded = port
        .upload_file(dir.node_id, "sub/photo.bin", &src, 21, 5000)
        .await
        .unwrap();
    assert!(port.lookup_hash_exists(uploaded.content_hash.unwrap()).await.unwrap());

    let listed = port.list_dir(dir.node_id, "sub").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "photo.bin");

    let dl = tmp.path().join("restored.bin");
    port.download_file(dir.node_id, "sub/photo.bin", &dl).await.unwrap();
    assert_eq!(fs::read(&dl).unwrap(), b"pixel-data-0123456789");

    port.delete_remote(dir.node_id, "sub/photo.bin", false).await.unwrap();
    assert!(port.stat(dir.node_id, "sub/photo.bin").await.unwrap().is_none());
    assert_eq!(engine.list_trash().unwrap().len(), 1);
}

#[test]
fn tauri_conf_contains_updater_plugin_config() {
    let raw = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/tauri.conf.json"))
        .expect("read tauri.conf.json");
    let cfg: serde_json::Value = serde_json::from_str(&raw).expect("parse tauri.conf.json");
    let updater = &cfg["plugins"]["updater"];
    assert!(updater.is_object(), "plugins.updater must be an object (null panics tauri-plugin-updater)");
    let endpoints = updater["endpoints"]
        .as_array()
        .expect("plugins.updater.endpoints must be an array");
    assert!(
        !endpoints.is_empty(),
        "plugins.updater.endpoints must configure the GitHub Releases latest.json URL"
    );
    let url = endpoints[0].as_str().expect("endpoint must be a string");
    assert!(
        url.starts_with("https://github.com/") && url.ends_with("/releases/latest/download/latest.json"),
        "unexpected updater endpoint URL: {url}"
    );
    let pubkey = updater["pubkey"]
        .as_str()
        .expect("plugins.updater.pubkey must be a string");
    assert!(!pubkey.is_empty(), "plugins.updater.pubkey must be non-empty");
    let decoded = decode_base64_std(pubkey).expect("pubkey must be valid base64");
    let decoded_str = String::from_utf8(decoded).expect("minisign pubkey must be UTF-8");
    assert!(
        decoded_str.starts_with("untrusted comment: minisign public key:"),
        "pubkey must decode to a minisign public key"
    );
    assert_eq!(
        cfg["bundle"]["createUpdaterArtifacts"].as_bool(),
        Some(true),
        "bundle.createUpdaterArtifacts must be true for signed updater artifacts"
    );
}

fn decode_base64_std(input: &str) -> Option<Vec<u8>> {
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !clean.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity((clean.len() / 4) * 3);
    for chunk in clean.as_chunks::<4>().0 {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2])?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3])?;
                out.push((c << 6) | d);
            }
        } else if chunk[3] != b'=' {
            return None;
        }
    }
    Some(out)
}

#[test]
fn custom_protocol_embeds_ui_dist_and_disables_dev_mode() {
    const {
        assert!(
            cfg!(feature = "custom-protocol"),
            "tm-app must enable custom-protocol by default so standalone binaries do not point at localhost:5173"
        );
        assert!(
            !tauri::is_dev(),
            "tauri::is_dev() must be false when custom-protocol is enabled"
        );
    }

    let ctx: tauri::Context<tauri::Wry> = tauri::generate_context!();
    let index_asset = ctx
        .assets()
        .get(&tauri::utils::assets::AssetKey::from("index.html"))
        .expect("embedded ui/dist/index.html must be bundled into tauri::generate_context!()");
    let html = String::from_utf8_lossy(&index_asset);
    assert!(html.contains("theme-init.js"), "embedded index.html should reference external /theme-init.js");
    assert!(
        ctx.assets()
            .get(&tauri::utils::assets::AssetKey::from("theme-init.js"))
            .is_some(),
        "embedded theme-init.js must be bundled"
    );
}
