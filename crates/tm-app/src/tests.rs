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

#[test]
fn channel_summary_preserves_full_64bit_access_hash_over_json() {
    use crate::commands::telegram::{channel_sort_bucket, resolve_selected_access_hash};
    use crate::dto::ChannelSummary;
    use std::collections::HashMap;
    use tm_tg::ChannelInfo;

    let huge_pos: i64 = 9_123_456_789_012_345_677; // > 2^53 (corrupted by JS Number)
    let huge_neg: i64 = -8_765_432_109_876_543_211;
    let dto = ChannelSummary {
        channel_id: 2_123_456_789,
        access_hash: huge_pos.to_string(),
        title: "Vault".into(),
        is_private: true,
        is_megagroup: false,
        can_post: true,
        has_snapshot: true,
    };
    let json = serde_json::to_value(&dto).unwrap();
    assert_eq!(json["accessHash"], huge_pos.to_string());
    assert_eq!(json["isMegagroup"], false);
    assert_eq!(json["canPost"], true);
    let back: ChannelSummary = serde_json::from_value(json).unwrap();
    assert_eq!(back.access_hash.parse::<i64>().unwrap(), huge_pos);

    let mut known = HashMap::new();
    known.insert(
        42,
        ChannelInfo {
            channel_id: 42,
            access_hash: huge_neg,
            title: "Vault".into(),
            username: None,
            is_broadcast: true,
            is_megagroup: false,
            is_creator: true,
            can_post: true,
        },
    );
    // Always prefers authoritative server-side hash even if client sends a corrupted string.
    assert_eq!(
        resolve_selected_access_hash(&known, 42, "12345").unwrap(),
        huge_neg
    );
    // Falls back cleanly to decimal string parsing when channel is not cached.
    assert_eq!(
        resolve_selected_access_hash(&known, 99, &huge_pos.to_string()).unwrap(),
        huge_pos
    );
    // Rejects invalid access_hash strings.
    assert!(resolve_selected_access_hash(&known, 99, "not-an-i64").is_err());

    // Priority buckets: private writable broadcast (0) < other writable (1) < read-only (2).
    assert_eq!(channel_sort_bucket(true, false, true), 0);
    assert_eq!(channel_sort_bucket(true, true, true), 1);
    assert_eq!(channel_sort_bucket(false, false, true), 1);
    assert_eq!(channel_sort_bucket(true, false, false), 2);
}

#[tokio::test]
async fn heal_account_channel_hash_repairs_corrupted_hash_and_preserves_session() {
    use crate::state::heal_account_channel_hash;
    use tm_tg::TgTransport;

    let db = Arc::new(Database::open_in_memory().unwrap());
    let hub = MockHub::new();
    let tr_mock = Arc::new(MockTransport::with_hub(hub));
    let ch = tr_mock.create_private_channel("Healed Vault", "").await.unwrap();
    let tr: Arc<dyn TgTransport> = tr_mock;

    let acc_id = AccountId::new();
    let corrupted_hash = ch.access_hash ^ 0xFF;
    let initial = AccountRecord {
        account_id: acc_id,
        role: AccountRole::Primary,
        label: "Primary".into(),
        phone_hint: None,
        api_id: 1,
        dpapi_api_hash: vec![1, 2, 3],
        dpapi_session: vec![9, 8, 7, 6],
        channel_id: ch.channel_id,
        channel_access_hash: corrupted_hash,
        channel_title: "Old Title".into(),
        enabled: true,
        created_at: 1,
    };
    db.upsert_account(&initial).unwrap();

    // Simulate DbSessionPersistence updating dpapi_session between lookup and heal.
    let mut with_fresh_session = initial.clone();
    with_fresh_session.dpapi_session = vec![42, 43, 44, 45];
    db.upsert_account(&with_fresh_session).unwrap();

    let healed = heal_account_channel_hash(&db, &initial, &tr)
        .await
        .unwrap()
        .expect("corrupted hash should be healed");
    assert_eq!(healed.channel_access_hash, ch.access_hash);
    assert_eq!(healed.channel_title, "Healed Vault");
    assert_eq!(healed.dpapi_session, vec![42, 43, 44, 45]);

    let reloaded = db.get_account(acc_id).unwrap().unwrap();
    assert_eq!(reloaded.channel_access_hash, ch.access_hash);
    assert_eq!(reloaded.dpapi_session, vec![42, 43, 44, 45]);

    // Second call with authoritative hash is a no-op.
    assert!(
        heal_account_channel_hash(&db, &reloaded, &tr)
            .await
            .unwrap()
            .is_none()
    );
}

#[cfg(windows)]
#[tokio::test]
async fn commit_flushed_account_session_persists_dpapi_session_even_when_unstaged() {
    use crate::commands::telegram::commit_flushed_account_session;
    use tm_engine::DbSessionPersistence;
    use tm_tg::{PersistedSession, SessionPersistence};

    let db = Arc::new(Database::open_in_memory().unwrap());
    let acc_id = AccountId::new();
    let persistence = Arc::new(DbSessionPersistence::new(Arc::clone(&db), acc_id));
    let session = PersistedSession::new_empty(Arc::clone(&persistence) as Arc<dyn SessionPersistence>);
    assert!(persistence.export_dpapi_bytes().unwrap().is_empty());

    let record = AccountRecord {
        account_id: acc_id,
        role: AccountRole::Primary,
        label: "Primary".into(),
        phone_hint: None,
        api_id: 1,
        dpapi_api_hash: vec![1, 2, 3],
        dpapi_session: Vec::new(),
        channel_id: 123,
        channel_access_hash: 456,
        channel_title: "Vault".into(),
        enabled: true,
        created_at: 1,
    };

    // Without flushing, committing an unstaged empty session must fail cleanly.
    assert!(commit_flushed_account_session(|| Ok(()), &persistence, record.clone()).is_err());

    // With flush, dpapi_session is populated and readable from a fresh DbSessionPersistence.
    let committed =
        commit_flushed_account_session(|| session.flush(), &persistence, record).unwrap();
    assert!(!committed.dpapi_session.is_empty());

    let reloaded = DbSessionPersistence::new(Arc::clone(&db), acc_id);
    assert!(!reloaded.export_dpapi_bytes().unwrap().is_empty());
    let decoded = tm_tg::decode_session_data(&reloaded.load().unwrap().unwrap()).unwrap();
    assert_eq!(decoded.home_dc, 2);
}

#[tokio::test]
async fn attach_and_probe_account_reflects_live_connection_state() {
    use crate::commands::telegram::attach_and_probe_account;

    let tmp = TempDir::new("tm-app-probe");
    let (engine, _sync_root) = make_engine(&tmp).await;

    let ok_tr = Arc::new(MockTransport::with_hub(MockHub::new()));
    ok_tr.set_authorized(true);
    let ok_id = AccountId::new();
    assert!(
        attach_and_probe_account(&engine, ok_id, AccountRole::Primary, ok_tr).await,
        "authorized transport should report connected = true"
    );

    let unauth_tr = Arc::new(MockTransport::with_hub(MockHub::new()));
    unauth_tr.set_authorized(false);
    let unauth_id = AccountId::new();
    assert!(
        !attach_and_probe_account(&engine, unauth_id, AccountRole::Backup, unauth_tr).await,
        "unauthorized transport must report connected = false"
    );
}

#[tokio::test]
async fn probe_account_auth_marks_error_on_timeout() {
    use std::sync::Mutex;
    use std::time::Duration;
    use crate::state::probe_account_auth_with_timeout;
    use tm_tg::{
        BoxFuture, ChannelInfo, ChannelRef, ConnectionState, DocLocator, ListDocsFilter,
        TransferTracker, UploadRequest, UploadedDoc,
    };

    struct SlowTransport {
        state: Mutex<ConnectionState>,
        tracker: TransferTracker,
    }

    impl TgTransport for SlowTransport {
        fn is_authorized(&self) -> BoxFuture<'_, tm_core::Result<bool>> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(true)
            })
        }
        fn connection_state(&self) -> ConnectionState {
            self.state.lock().unwrap().clone()
        }
        fn mark_connection_error(&self, message: String) {
            *self.state.lock().unwrap() = ConnectionState::Error(message);
        }
        fn list_channels(&self) -> BoxFuture<'_, tm_core::Result<Vec<ChannelInfo>>> {
            unimplemented!()
        }
        fn create_private_channel<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
        ) -> BoxFuture<'a, tm_core::Result<ChannelInfo>> {
            unimplemented!()
        }
        fn resolve_channel(&self, _: i64, _: i64) -> BoxFuture<'_, tm_core::Result<ChannelInfo>> {
            unimplemented!()
        }
        fn upload_blob<'a>(
            &'a self,
            _: ChannelRef,
            _: UploadRequest,
            _: Box<dyn tokio::io::AsyncRead + Unpin + Send + 'a>,
        ) -> BoxFuture<'a, tm_core::Result<UploadedDoc>> {
            unimplemented!()
        }
        fn download_chunk<'a>(
            &'a self,
            _: ChannelRef,
            _: &'a DocLocator,
            _: u64,
            _: usize,
        ) -> BoxFuture<'a, tm_core::Result<Vec<u8>>> {
            unimplemented!()
        }
        fn download_full<'a>(
            &'a self,
            _: ChannelRef,
            _: &'a DocLocator,
        ) -> BoxFuture<'a, tm_core::Result<Vec<u8>>> {
            unimplemented!()
        }
        fn refresh_doc_meta(&self, _: ChannelRef, _: i64) -> BoxFuture<'_, tm_core::Result<UploadedDoc>> {
            unimplemented!()
        }
        fn forward_copy_batch<'a>(
            &'a self,
            _: ChannelRef,
            _: ChannelRef,
            _: &'a [i64],
        ) -> BoxFuture<'a, tm_core::Result<std::collections::HashMap<i64, UploadedDoc>>> {
            unimplemented!()
        }
        fn probe_channel_has_snapshot<'a>(
            &'a self,
            _: ChannelRef,
            _: &'a str,
            _: &'a str,
        ) -> BoxFuture<'a, tm_core::Result<bool>> {
            unimplemented!()
        }
        fn list_channel_docs<'a>(
            &'a self,
            _: ChannelRef,
            _: &'a ListDocsFilter,
        ) -> BoxFuture<'a, tm_core::Result<Vec<UploadedDoc>>> {
            unimplemented!()
        }
        fn delete_messages<'a>(
            &'a self,
            _: ChannelRef,
            _: &'a [i64],
        ) -> BoxFuture<'a, tm_core::Result<usize>> {
            unimplemented!()
        }
        fn tracker(&self) -> &TransferTracker {
            &self.tracker
        }
        fn set_rate_limits(&self, _: u64, _: u64) {}
        fn shutdown(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    let tr: Arc<dyn TgTransport> = Arc::new(SlowTransport {
        state: Mutex::new(ConnectionState::Connected),
        tracker: TransferTracker::new(),
    });
    assert!(
        !probe_account_auth_with_timeout(&tr, AccountId::new(), Duration::from_millis(20)).await
    );
    assert!(matches!(
        tr.connection_state(),
        ConnectionState::Error(msg) if msg.contains("timed out")
    ));
    // Strict probe used by live proxy reconnect MUST return Err on timeout (not Ok(false)).
    assert!(
        crate::state::probe_account_auth_result_with_timeout(
            &tr,
            AccountId::new(),
            Duration::from_millis(20),
        )
        .await
        .is_err()
    );
}

#[test]
fn collect_active_remote_entries_maps_root_parent_to_none_and_load_settings_overlays_vault() {
    use crate::state::{collect_active_remote_entries, load_app_settings};
    use tm_core::{Language, VaultSettings};

    let db = Database::open_in_memory().unwrap();
    let dir = db.mkdir(ROOT_NODE_ID, "Docs", 100, 1).unwrap();
    let sub = db.mkdir(dir.node_id, "Nested", 101, 2).unwrap();

    let entries = collect_active_remote_entries(&db).unwrap();
    let docs_entry = entries.iter().find(|e| e.node_id == dir.node_id).unwrap();
    assert_eq!(
        docs_entry.parent_id, None,
        "top-level nodes must map Some(ROOT_NODE_ID) -> None for CfApi reconciliation"
    );
    let sub_entry = entries.iter().find(|e| e.node_id == sub.node_id).unwrap();
    assert_eq!(sub_entry.parent_id, Some(dir.node_id));

    // Restored `vault_settings` table must override stale `local_config.vault` defaults.
    let mut cfg = LocalConfig::default();
    cfg.vault.read_ahead_bytes = 4 * 1024 * 1024;
    cfg.vault.max_versions = 10;
    db.save_local_config(&cfg).unwrap();

    let restored_vault = VaultSettings {
        read_ahead_bytes: 12 * 1024 * 1024,
        max_versions: 42,
        ..Default::default()
    };
    db.save_vault_settings(&restored_vault).unwrap();

    let loaded = load_app_settings(&db).unwrap();
    assert_eq!(loaded.config.vault.read_ahead_bytes, 12 * 1024 * 1024);
    assert_eq!(loaded.config.vault.max_versions, 42);

    // Step-1 pending language persists through `configure_storage`.
    let tmp = TempDir::new("tm-app-pending-lang");
    let state = AppState::with_bootstrap_path(tmp.path().join("bootstrap.json"));
    state.set_pending_language(Language::Vi);
    assert_eq!(state.onboarding_state().unwrap().language, Language::Vi);
    assert_eq!(state.effective_language(), Language::Vi);

    let configured_db = state
        .configure_storage(tmp.path().join("sync"), tmp.path().join("data"), 10 * 1024 * 1024 * 1024)
        .unwrap();
    assert_eq!(
        configured_db.load_local_config().unwrap().unwrap().language,
        Language::Vi
    );
    assert_eq!(state.onboarding_state().unwrap().language, Language::Vi);
}

#[tokio::test]
async fn cf_port_tracks_hydration_replaces_existing_file_and_suppresses_remote_delete_hook() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tm_engine::{RemoteChangeEvent, RemoteChangeHook};

    let tmp = TempDir::new("tm-app-cf-fixes");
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
    let tr = Arc::new(MockTransport::with_hub(MockHub::new()));
    let ch = tr.create_private_channel("Vault", "test").await.unwrap();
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
    let keys = Arc::new(MasterKeys::from_master_key([0x77; 32]));

    let delete_hooks = Arc::new(AtomicUsize::new(0));
    let delete_hooks_clone = Arc::clone(&delete_hooks);
    let hook: RemoteChangeHook = Arc::new(move |evt| {
        if matches!(
            evt,
            RemoteChangeEvent::SoftDeleted { .. } | RemoteChangeEvent::HardDeleted { .. }
        ) {
            delete_hooks_clone.fetch_add(1, Ordering::SeqCst);
        }
    });
    let engine =
        Arc::new(StorageEngine::new(db, keys, [0x33; 16], pool, data_dir, Some(hook)).unwrap());
    let port = EngineCfPort::new(Arc::clone(&engine), sync_root.clone());

    let f1 = sync_root.join("a.txt");
    let f2 = sync_root.join("b.txt");
    fs::write(&f1, b"alpha-content").unwrap();
    fs::write(&f2, b"bravo-content").unwrap();

    port.on_local_dirty("a.txt", 13, 1000).await.unwrap();
    port.on_local_dirty("b.txt", 13, 1000).await.unwrap();

    // Uploaded files must immediately have non-zero hydrated_bytes and appear in LRU candidates.
    let candidates = port.lru_dehydration_candidates().await.unwrap();
    assert_eq!(candidates.len(), 2);
    assert!(candidates.iter().all(|c| c.hydrated_bytes > 0));

    // Atomic replace: renaming `a.txt` over active `b.txt` must succeed (old `b.txt` trashed).
    port.on_local_rename("a.txt", "b.txt").await.unwrap();
    assert!(port.stat_by_path("a.txt").await.unwrap().is_none());
    let replaced = port.stat_by_path("b.txt").await.unwrap().unwrap();
    assert_eq!(
        port.fetch_range(replaced.node_id, 0, 13).await.unwrap(),
        b"alpha-content"
    );
    assert_eq!(engine.list_trash().unwrap().len(), 1);
    assert_eq!(
        delete_hooks.load(Ordering::SeqCst),
        0,
        "local overwrite delete must not emit remote delete hook back to CfApi"
    );

    // Local delete must also suppress remote delete hook.
    port.on_local_delete("b.txt", false).await.unwrap();
    assert_eq!(engine.list_trash().unwrap().len(), 2);
    assert_eq!(
        delete_hooks.load(Ordering::SeqCst),
        0,
        "on_local_delete must use delete_node_local and suppress remote hook"
    );
}

#[tokio::test]
async fn local_sync_port_handles_unicode_case_missing_root_and_conflicts() {
    use tm_core::SyncPairId;
    use tm_localsync::{LocalSyncConflictKind, LocalSyncConflictRecord};

    let tmp = TempDir::new("tm-app-ls-fixes");
    let (engine, _sync_root) = make_engine(&tmp).await;
    let port = EngineLocalSyncPort::new(Arc::clone(&engine));

    let root = port.mkdir(ROOT_NODE_ID, "Computers/TestPC/Work").await.unwrap();
    let src = tmp.path().join("doc.txt");
    fs::write(&src, b"vietnamese-file-data").unwrap();

    // Upload Vietnamese filename & verify Unicode case-insensitive stat + rename_remote.
    let uploaded = port
        .upload_file(root.node_id, "TÀI LIỆU/Đề Án.docx", &src, 20, 2000)
        .await
        .unwrap();
    let found = port
        .stat(root.node_id, "tài liệu/đề án.docx")
        .await
        .unwrap()
        .expect("Unicode case-insensitive lookup must find Vietnamese file");
    assert_eq!(found.node_id, uploaded.node_id);

    port.rename_remote(
        root.node_id,
        "TÀI LIỆU/Đề Án.docx",
        "TÀI LIỆU/đề án.docx",
    )
    .await
    .unwrap();
    let after_rename = port
        .stat(root.node_id, "tài liệu/đề án.docx")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_rename.name, "đề án.docx");

    // Recording a LocalSync conflict persists to `sync_conflicts` & `ActivityLog`.
    port.record_conflict(LocalSyncConflictRecord {
        pair_id: SyncPairId::new(),
        root_node_id: root.node_id,
        rel_path: "TÀI LIỆU/đề án.docx".into(),
        kind: LocalSyncConflictKind::ModifyVsModify,
        node_id: Some(uploaded.node_id),
        conflict_copy_node_id: None,
        conflict_copy_rel_path: None,
        local_won: false,
        device_name: "TestPC".into(),
        detail: "both sides changed".into(),
        detected_at: 3000,
    })
    .await
    .unwrap();
    let conflicts = engine.db().list_sync_conflicts(true).unwrap();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].file_name, "đề án.docx");

    // Soft-deleting the pair root must make `list_dir` return Err(NotFound), NEVER Ok(vec![]).
    let _ = engine.delete_node_local(root.node_id).unwrap();
    let err = port
        .list_dir(root.node_id, "")
        .await
        .expect_err("trashed pair root must return Err(NotFound) to abort local wipes");
    assert!(matches!(err, tm_core::TmError::NotFound(_)));
}

#[tokio::test]
async fn localsync_modify_conflict_resolution_honors_local_won_both_ways() {
    use crate::commands::dashboard::resolve_conflict_on_engine;
    use tm_core::{ConflictResolution, SyncPairId};
    use tm_localsync::{LocalSyncConflictKind, LocalSyncConflictRecord};

    // Test all 4 combinations: (local_won = true / false) x (KeptLocal / KeptRemote).
    for (local_won, resolution, expected_bytes) in [
        (true, ConflictResolution::KeptLocal, b"LOCAL-V2".as_slice()),
        (true, ConflictResolution::KeptRemote, b"REMOTE-V1".as_slice()),
        (false, ConflictResolution::KeptLocal, b"LOCAL-V2".as_slice()),
        (false, ConflictResolution::KeptRemote, b"REMOTE-V1".as_slice()),
    ] {
        let tmp = TempDir::new("tm-app-ls-conflict-res");
        let (engine, _sync_root) = make_engine(&tmp).await;
        let port = EngineLocalSyncPort::new(Arc::clone(&engine));
        let root = port.mkdir(ROOT_NODE_ID, "Computers/TestPC/Work").await.unwrap();

        let local_file = tmp.path().join("local.txt");
        let remote_file = tmp.path().join("remote.txt");
        fs::write(&local_file, b"LOCAL-V2").unwrap();
        fs::write(&remote_file, b"REMOTE-V1").unwrap();

        let (primary_meta, copy_meta) = if local_won {
            // Local won original path; remote saved in conflict copy.
            let p = port
                .upload_file(root.node_id, "notes.txt", &local_file, 8, 2000)
                .await
                .unwrap();
            let c = port
                .upload_file(root.node_id, "notes (Conflict).txt", &remote_file, 9, 1000)
                .await
                .unwrap();
            (p, c)
        } else {
            // Remote won original path; local saved in conflict copy.
            let p = port
                .upload_file(root.node_id, "notes.txt", &remote_file, 9, 2000)
                .await
                .unwrap();
            let c = port
                .upload_file(root.node_id, "notes (Conflict).txt", &local_file, 8, 1000)
                .await
                .unwrap();
            (p, c)
        };

        port.record_conflict(LocalSyncConflictRecord {
            pair_id: SyncPairId::new(),
            root_node_id: root.node_id,
            rel_path: "notes.txt".into(),
            kind: LocalSyncConflictKind::ModifyVsModify,
            node_id: Some(primary_meta.node_id),
            conflict_copy_node_id: Some(copy_meta.node_id),
            conflict_copy_rel_path: Some("notes (Conflict).txt".into()),
            local_won,
            device_name: "TestPC".into(),
            detail: "concurrent edit".into(),
            detected_at: 3000,
        })
        .await
        .unwrap();

        let conflicts = engine.db().list_sync_conflicts(true).unwrap();
        assert_eq!(conflicts.len(), 1);
        let cid = conflicts[0].conflict_id;

        resolve_conflict_on_engine(engine.db(), &engine, None, None, cid, resolution).unwrap();

        // Conflict must now be marked resolved and copy node must be trashed.
        assert!(engine.db().list_sync_conflicts(true).unwrap().is_empty());
        assert!(
            engine
                .db()
                .get_node(copy_meta.node_id)
                .unwrap()
                .unwrap()
                .deleted_at
                .is_some(),
            "losing conflict copy must be trashed for local_won={local_won} resolution={resolution:?}"
        );

        let actual = engine
            .read_file_range(primary_meta.node_id, 0, expected_bytes.len() as u64)
            .await
            .unwrap();
        assert_eq!(
            actual.as_slice(),
            expected_bytes,
            "wrong bytes kept for local_won={local_won} resolution={resolution:?}"
        );
    }
}

#[tokio::test]
async fn proxy_reconnect_staging_is_atomic_across_multiple_accounts() {
    use crate::commands::settings::stage_and_apply_proxy_reconnect;

    let pool = TgPool::new();
    let acc1 = AccountId::new();
    let acc2 = AccountId::new();
    let orig1: Arc<dyn TgTransport> = Arc::new(MockTransport::with_hub(MockHub::new()));
    let orig2: Arc<dyn TgTransport> = Arc::new(MockTransport::with_hub(MockHub::new()));
    pool.insert(acc1, AccountRole::Primary, Arc::clone(&orig1));
    pool.insert(acc2, AccountRole::Backup, Arc::clone(&orig2));
    pool.set_proxy_url(Some("socks5://127.0.0.1:1080".into()))
        .unwrap();

    // When Account 2 fails to connect/probe on the new proxy, Account 1 MUST NOT be swapped!
    let staged_ok = Arc::new(MockTransport::with_hub(MockHub::new()));
    let staged_ok_ref = Arc::clone(&staged_ok);
    let err = stage_and_apply_proxy_reconnect(
        &pool,
        Some("socks5://127.0.0.1:9999".into()),
        true,
        move |aid, _proxy| {
            let ok_tr = Arc::clone(&staged_ok_ref);
            async move {
                if aid == acc1 {
                    Ok(ok_tr as Arc<dyn TgTransport>)
                } else {
                    Err(tm_core::TmError::Telegram("proxy unreachable".into()))
                }
            }
        },
    )
    .await
    .expect_err("partial multi-account proxy failure must error");
    assert!(err.to_string().contains("proxy unreachable"));
    assert_eq!(
        pool.proxy_url().as_deref(),
        Some("socks5://127.0.0.1:1080"),
        "proxy URL must remain rolled back on partial failure"
    );
    assert!(Arc::ptr_eq(&pool.get(acc1).unwrap(), &orig1));
    assert!(Arc::ptr_eq(&pool.get(acc2).unwrap(), &orig2));
    assert_eq!(
        staged_ok.connection_state(),
        tm_tg::ConnectionState::Disconnected,
        "staged transport must be shut down on rollback"
    );

    // When ALL accounts succeed, both transports swap atomically and proxy_url updates.
    let next1: Arc<dyn TgTransport> = Arc::new(MockTransport::with_hub(MockHub::new()));
    let next2: Arc<dyn TgTransport> = Arc::new(MockTransport::with_hub(MockHub::new()));
    let n1 = Arc::clone(&next1);
    let n2 = Arc::clone(&next2);
    stage_and_apply_proxy_reconnect(
        &pool,
        Some("socks5://127.0.0.1:2080".into()),
        true,
        move |aid, _proxy| {
            let t = if aid == acc1 {
                Arc::clone(&n1)
            } else {
                Arc::clone(&n2)
            };
            async move { Ok(t) }
        },
    )
    .await
    .unwrap();
    assert_eq!(pool.proxy_url().as_deref(), Some("socks5://127.0.0.1:2080"));
    assert!(Arc::ptr_eq(&pool.get(acc1).unwrap(), &next1));
    assert!(Arc::ptr_eq(&pool.get(acc2).unwrap(), &next2));
}

#[test]
fn same_storage_path_ignores_windows_case_slashes_and_extended_prefix() {
    use crate::state::same_storage_path;

    assert!(same_storage_path(
        Path::new(r"D:\TeleMountData"),
        Path::new(r"d:\telemountdata\"),
    ));
    assert!(same_storage_path(
        Path::new(r"D:\TeleMountData"),
        Path::new(r"\\?\D:\TeleMountData\"),
    ));
    assert!(same_storage_path(
        Path::new("D:/TeleMount/"),
        Path::new(r"d:\telemount"),
    ));
    assert!(same_storage_path(Path::new(r"D:\"), Path::new("d:/")));
    assert!(same_storage_path(Path::new(r"D:\"), Path::new(r"\\?\D:\\")));
    assert!(same_storage_path(Path::new(r"D:\"), Path::new("d:")));
    assert!(!same_storage_path(
        Path::new(r"D:\TeleMountData"),
        Path::new(r"E:\TeleMountData"),
    ));
}
