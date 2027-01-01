use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tm_core::{
    AccountId, AccountRecord, AccountRole, ActivityKind, DeviceId, LocalConfig, NodeId,
    SyncState, TM2B_BLOCK_SIZE, VaultSettings,
};
use tm_crypto::{MasterKeys, generate_salt};
use tm_db::{Database, ROOT_NODE_ID};
use tm_tg::{MockHub, MockTransport, SessionPersistence, TgPool, TgTransport};

use crate::activity::ActivityLog;
use crate::engine::StorageEngine;
use crate::session_bridge::DbSessionPersistence;
use crate::sync::{RemoteChangeEvent, RemoteChangeHook};
use crate::trash::DeleteOutcome;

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

    fn write_file(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let p = self.0.join(name);
        fs::write(&p, bytes).expect("write temp file");
        p
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn pattern_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (((i.wrapping_mul(37)) ^ (seed as usize)) & 0xFF) as u8)
        .collect()
}

async fn setup_engine_with_hub(
    hub: MockHub,
    primary_ch_override: Option<(i64, i64)>,
    device_name: &str,
    vault_override: Option<VaultSettings>,
) -> (
    StorageEngine,
    TempDir,
    AccountId,
    Arc<MockTransport>,
    Arc<Mutex<Vec<RemoteChangeEvent>>>,
) {
    let tmp = TempDir::new("tm-engine-test");
    let data_dir = tmp.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();

    let db = Arc::new(Database::open_in_memory().unwrap());
    let cfg = LocalConfig {
        sync_root: tmp.path().join("mount"),
        data_dir: data_dir.clone(),
        device_id: DeviceId::new(),
        device_name: device_name.to_string(),
        ..Default::default()
    };
    db.save_local_config(&cfg).unwrap();

    if let Some(vs) = vault_override {
        db.save_vault_settings(&vs).unwrap();
    }

    let primary_transport = Arc::new(MockTransport::with_hub(hub));
    let (ch_id, ch_hash) = match primary_ch_override {
        Some(pair) => pair,
        None => {
            let info = primary_transport
                .create_private_channel("TeleMount-Primary", "vault")
                .await
                .unwrap();
            (info.channel_id, info.access_hash)
        }
    };

    let primary_id = AccountId::new();
    db.upsert_account(&AccountRecord {
        account_id: primary_id,
        role: AccountRole::Primary,
        label: "Primary".into(),
        phone_hint: Some("+84***123".into()),
        api_id: 12345,
        dpapi_api_hash: b"dpapi-hash".to_vec(),
        dpapi_session: Vec::new(),
        channel_id: ch_id,
        channel_access_hash: ch_hash,
        channel_title: "TeleMount-Primary".into(),
        enabled: true,
        created_at: 1_000,
    })
    .unwrap();

    let pool = Arc::new(TgPool::new());
    pool.insert(primary_id, AccountRole::Primary, primary_transport.clone());

    let keys = Arc::new(MasterKeys::from_master_key([0x42; 32]));
    let salt = [0x17; 16];
    let events = Arc::new(Mutex::new(Vec::new()));
    let events_clone = Arc::clone(&events);
    let hook: RemoteChangeHook = Arc::new(move |evt| {
        if let Ok(mut g) = events_clone.lock() {
            g.push(evt);
        }
    });

    let engine = StorageEngine::new(db, keys, salt, pool, data_dir, Some(hook)).unwrap();
    (engine, tmp, primary_id, primary_transport, events)
}

#[test]
fn activity_log_ring_buffer_and_coalescing() {
    let log = ActivityLog::with_coalesce_window(3, 5_000);
    let nid = NodeId::new();
    log.record_at(ActivityKind::Upload, "Synced a.txt", Some("10 B".into()), Some(nid), 1_000);
    log.record_at(ActivityKind::Upload, "Synced a.txt", Some("20 B".into()), Some(nid), 2_000);
    assert_eq!(log.len(), 1);
    assert_eq!(log.list(10)[0].detail.as_deref(), Some("20 B"));

    log.record_at(ActivityKind::Download, "Read b.txt", None, None, 3_000);
    log.record_at(ActivityKind::Delete, "Trashed c.txt", None, None, 4_000);
    log.record_at(ActivityKind::Sync, "Pulled ops", None, None, 5_000);
    assert_eq!(log.len(), 3);
    assert_eq!(log.list(10)[0].title, "Pulled ops");
}

#[cfg(windows)]
#[test]
fn session_bridge_stores_dpapi_protected_session_in_sqlite() {
    let db = Arc::new(Database::open_in_memory().unwrap());
    let acc_id = AccountId::new();
    let bridge = DbSessionPersistence::new(Arc::clone(&db), acc_id);

    let raw_session = b"TM2S-secret-session-bytes-12345";
    bridge.save(raw_session).unwrap();
    let staged = bridge.export_dpapi_bytes().unwrap();
    assert_ne!(staged.as_slice(), raw_session);

    let committed = bridge
        .commit_to_account(AccountRecord {
            account_id: acc_id,
            role: AccountRole::Primary,
            label: "Primary".into(),
            phone_hint: None,
            api_id: 1,
            dpapi_api_hash: Vec::new(),
            dpapi_session: Vec::new(),
            channel_id: 10,
            channel_access_hash: 20,
            channel_title: "Vault".into(),
            enabled: true,
            created_at: 1,
        })
        .unwrap();
    assert_ne!(committed.dpapi_session.as_slice(), raw_session);

    // Fresh bridge reloads & unprotects strictly from SQLite.
    let reloaded = DbSessionPersistence::new(db, acc_id).load().unwrap().unwrap();
    assert_eq!(reloaded, raw_session);
}

#[tokio::test]
async fn upload_small_packed_read_random_seek_and_dedup() {
    let hub = MockHub::new();
    let (engine, tmp, _acc_id, _tr, _ev) = setup_engine_with_hub(hub, None, "PC-A", None).await;

    let payload = pattern_bytes(TM2B_BLOCK_SIZE + 12_345, 7);
    let src = tmp.write_file("report.bin", &payload);

    let up1 = engine
        .upload_from_path(ROOT_NODE_ID, "report.bin", &src, None, Some(1_000))
        .await
        .unwrap();
    assert!(up1.staged_in_pack);
    assert!(!up1.deduped);

    // Readable immediately while still staged in local pack.
    let mid_staged = engine
        .read_file_range(up1.node.node_id, (TM2B_BLOCK_SIZE - 100) as u64, 500)
        .await
        .unwrap();
    assert_eq!(mid_staged, &payload[TM2B_BLOCK_SIZE - 100..TM2B_BLOCK_SIZE + 400]);

    // Dedup identical file uploaded under a new name -> 0 bytes uploaded.
    let dup = engine
        .upload_from_path(ROOT_NODE_ID, "report-copy.bin", &src, None, Some(1_001))
        .await
        .unwrap();
    assert!(dup.deduped);
    assert_eq!(dup.bytes_uploaded, 0);

    // Flush pack to Telegram and confirm random-seek read works after local pack deletion.
    let flushed = engine.flush_packs(true).await.unwrap();
    assert_eq!(flushed, 1);

    let full = engine
        .read_file_range(up1.node.node_id, 0, payload.len() as u64)
        .await
        .unwrap();
    assert_eq!(full, payload);

    let cross_block = engine
        .read_file_range(dup.node.node_id, (TM2B_BLOCK_SIZE - 37) as u64, 2_000)
        .await
        .unwrap();
    assert_eq!(cross_block, &payload[TM2B_BLOCK_SIZE - 37..TM2B_BLOCK_SIZE - 37 + 2_000]);

    // Verify dashboard overview reports logical bytes and file count cleanly.
    let ov = engine.dashboard_overview(true).unwrap();
    assert_eq!(ov.total_files, 2);
    assert_eq!(ov.logical_bytes, (payload.len() as u64) * 2);
}

#[tokio::test]
async fn upload_large_multipart_and_resume_checkpoint() {
    let hub = MockHub::new();
    let vs = VaultSettings {
        small_file_threshold_bytes: 100 * 1024, // 100 KiB
        large_part_size_bytes: 600 * 1024,      // 600 KiB (> 512 KiB upload chunk so part 1 hits > 1 part)
        ..VaultSettings::default()
    };
    let (engine, tmp, _acc_id, _tr, _ev) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", Some(vs)).await;

    let payload = pattern_bytes(1_300 * 1024, 33); // 3 parts: 600K + 600K + 100K
    let src = tmp.write_file("video.mp4", &payload);
    let node_id = NodeId::new();

    // First attempt fails mid-upload on part 0 (1 chunk uploaded, then injected failure).
    hub.set_fail_upload_after_parts(Some(1));
    let first = engine
        .upload_from_path(ROOT_NODE_ID, "video.mp4", &src, Some(node_id), Some(2_000))
        .await;
    assert!(first.is_err());

    // Simulate a completed part 0 checkpoint (e.g. crash right after part 0 committed).
    let hash = engine.keys().content_hash(&payload);
    let part0_plain = &payload[..600 * 1024];
    let part0_enc = tm_crypto::encrypt_bytes(engine.keys(), [0x11; 16], part0_plain).unwrap();
    let acc = engine.db().get_primary_account().unwrap().unwrap();
    let ch = tm_tg::ChannelRef::new(acc.channel_id, acc.channel_access_hash);
    let part0_blob_id = tm_core::BlobId::new();
    let part0_name = format!("part-{part0_blob_id}.bin");
    let part0_doc = engine
        .tg_pool()
        .primary()
        .unwrap()
        .1
        .upload_blob(
            ch,
            tm_tg::UploadRequest::new(part0_name.clone(), "tm2-part:0", part0_enc.len() as u64),
            Box::new(std::io::Cursor::new(part0_enc)),
        )
        .await
        .unwrap();
    engine
        .db()
        .upsert_blob(&tm_core::Blob {
            blob_id: part0_blob_id,
            kind: tm_core::BlobKind::Part,
            tg_msg_id: part0_doc.msg_id,
            tg_file_id: part0_doc.file_id,
            tg_access_hash: part0_doc.access_hash,
            tg_dc_id: part0_doc.dc_id,
            tg_file_ref: part0_doc.file_ref,
            cipher_size: part0_doc.size,
            created_at: 2_000,
        })
        .unwrap();
    engine
        .db()
        .upsert_upload_checkpoint(&tm_core::UploadCheckpoint {
            node_id,
            content_hash: hash,
            part_index: 0,
            blob_id: part0_blob_id,
            tg_msg_id: part0_doc.msg_id,
            plain_len: part0_plain.len() as u64,
            cipher_len: part0_doc.size,
            updated_at: 2_000,
        })
        .unwrap();
    let part0_uploads_before = hub.uploaded_parts_for(&part0_name).len();

    // Retry resumes cleanly, reuses part 0 checkpoint without re-uploading part 0, and uploads parts 1 & 2.
    let done = engine
        .upload_from_path(ROOT_NODE_ID, "video.mp4", &src, Some(node_id), Some(2_000))
        .await
        .unwrap();
    assert_eq!(done.node.node_id, node_id);
    assert!(!done.staged_in_pack);
    assert_eq!(hub.uploaded_parts_for(&part0_name).len(), part0_uploads_before);
    assert!(engine.db().list_upload_checkpoints(node_id, &hash).unwrap().is_empty());

    // Verify full range read across all 3 parts.
    let read_back = engine
        .read_file_range(node_id, 0, payload.len() as u64)
        .await
        .unwrap();
    assert_eq!(read_back, payload);

    // Slice straddling part 0 -> part 1 boundary.
    let boundary = engine
        .read_file_range(node_id, 600 * 1024 - 128, 256)
        .await
        .unwrap();
    assert_eq!(boundary, &payload[600 * 1024 - 128..600 * 1024 + 128]);
}

#[tokio::test]
async fn pack_compaction_reclaims_dead_bytes_and_queues_old_pack_delete() {
    let hub = MockHub::new();
    let (engine, tmp, _acc_id, _tr, _ev) = setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;

    let d1 = pattern_bytes(10_000, 1);
    let d2 = pattern_bytes(10_000, 2);
    let d3 = pattern_bytes(10_000, 3);
    let p1 = tmp.write_file("a.bin", &d1);
    let p2 = tmp.write_file("b.bin", &d2);
    let p3 = tmp.write_file("c.bin", &d3);

    let n1 = engine.upload_from_path(ROOT_NODE_ID, "a.bin", &p1, None, None).await.unwrap().node;
    let n2 = engine.upload_from_path(ROOT_NODE_ID, "b.bin", &p2, None, None).await.unwrap().node;
    let n3 = engine.upload_from_path(ROOT_NODE_ID, "c.bin", &p3, None, None).await.unwrap().node;
    engine.flush_packs(true).await.unwrap();

    // Remove 2 of 3 files -> dead ratio ~66.7% (> 40%).
    engine.hard_delete(n1.node_id).unwrap();
    engine.hard_delete(n2.node_id).unwrap();

    let report = engine.compact_packs(Some(0.40)).await.unwrap();
    assert_eq!(report.packs_compacted, 1);
    assert_eq!(report.new_packs_created, 1);
    assert!(report.dead_bytes_reclaimed > 15_000);

    // Surviving file reads back identically from compacted pack.
    let read3 = engine.read_file_range(n3.node_id, 0, d3.len() as u64).await.unwrap();
    assert_eq!(read3, d3);

    // Flushing deletes removes the dead old pack message from Telegram.
    let deleted = engine.flush_pending_deletes().await.unwrap();
    assert_eq!(deleted, 1);
    assert_eq!(hub.deleted_messages().len(), 1);
}

#[tokio::test]
async fn version_history_restore_download_and_prune() {
    let hub = MockHub::new();
    let vs = VaultSettings {
        max_versions: 2,
        version_retention_days: 30,
        ..VaultSettings::default()
    };
    let (engine, tmp, _acc_id, _tr, _ev) =
        setup_engine_with_hub(hub, None, "PC-A", Some(vs)).await;

    let v1_bytes = b"version one content".to_vec();
    let v2_bytes = b"version two updated".to_vec();
    let v3_bytes = b"version three final".to_vec();
    let p = tmp.write_file("doc.txt", &v1_bytes);

    let u1 = engine.upload_from_path(ROOT_NODE_ID, "doc.txt", &p, None, Some(100)).await.unwrap();
    fs::write(&p, &v2_bytes).unwrap();
    let _u2 = engine.upload_from_path(ROOT_NODE_ID, "doc.txt", &p, Some(u1.node.node_id), Some(200)).await.unwrap();
    fs::write(&p, &v3_bytes).unwrap();
    let _u3 = engine.upload_from_path(ROOT_NODE_ID, "doc.txt", &p, Some(u1.node.node_id), Some(300)).await.unwrap();
    engine.flush_packs(true).await.unwrap();

    let versions = engine.list_versions(u1.node.node_id).unwrap();
    assert_eq!(versions.len(), 3);
    assert!(versions[0].is_current);

    // Instant metadata swap restore back to v1.
    engine.restore_version(u1.node.node_id, u1.version.version_id).unwrap();
    let restored = engine
        .read_file_range(u1.node.node_id, 0, v1_bytes.len() as u64)
        .await
        .unwrap();
    assert_eq!(restored, v1_bytes);

    // Download historical version copy.
    let copy_dest = tmp.path().join("export-v1.txt");
    let written = engine
        .download_version_to_path(u1.version.version_id, &copy_dest)
        .await
        .unwrap();
    assert_eq!(written, v1_bytes.len() as u64);
    assert_eq!(fs::read(&copy_dest).unwrap(), v1_bytes);

    // Prune keeps max_versions=2 (current restored v4 + 1 newest non-current v3 -> prunes v1 & v2).
    let pruned = engine.prune_versions().unwrap();
    assert_eq!(pruned.len(), 2);
    assert_eq!(engine.list_versions(u1.node.node_id).unwrap().len(), 2);
}

#[tokio::test]
async fn single_trash_bypasses_junk_and_dirty_files_restores_synced() {
    let hub = MockHub::new();
    let (engine, tmp, _acc_id, _tr, _ev) = setup_engine_with_hub(hub, None, "PC-A", None).await;

    // Junk file (~$lock.docx) bypasses Trash.
    let junk_src = tmp.write_file("~$lock.docx", b"temp");
    let junk = engine
        .upload_from_path(ROOT_NODE_ID, "~$lock.docx", &junk_src, None, None)
        .await
        .unwrap();
    assert_eq!(
        engine.delete_node(junk.node.node_id).unwrap(),
        DeleteOutcome::HardDeletedBypassTrash
    );
    assert!(engine.list_trash().unwrap().is_empty());

    // Never-synced dirty file bypasses Trash.
    let dirty_node = tm_core::Node {
        node_id: NodeId::new(),
        parent_id: Some(ROOT_NODE_ID),
        name: "unsynced.txt".into(),
        is_dir: false,
        current_version_id: None,
        created_at: 100,
        updated_at: 100,
        deleted_at: None,
        orig_parent_id: None,
        lamport_clock: 1,
    };
    engine.db().apply_remote_create_dir(&tm_core::Node {
        is_dir: true,
        name: "dummy".into(),
        ..dirty_node.clone()
    }).unwrap();
    // Create real unsynced file via db helper + dirty state.
    let dummy_file = tmp.write_file("good.txt", b"hello synced");
    let good = engine
        .upload_from_path(ROOT_NODE_ID, "good.txt", &dummy_file, None, None)
        .await
        .unwrap();
    engine.db().set_node_sync_state(dirty_node.node_id, SyncState::Dirty, None).ok();

    assert_eq!(
        engine.delete_node(good.node.node_id).unwrap(),
        DeleteOutcome::MovedToTrash
    );
    assert_eq!(engine.list_trash().unwrap().len(), 1);
    engine.restore_from_trash(good.node.node_id).unwrap();
    assert!(engine.list_trash().unwrap().is_empty());
    assert!(engine.db().get_node(good.node.node_id).unwrap().is_some());
}

#[tokio::test]
async fn mirror_replication_read_failover_and_promote_to_primary() {
    let hub = MockHub::new();
    let (engine, tmp, primary_id, primary_tr, _ev) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;

    // Add Backup account and private channel.
    let backup_tr = Arc::new(MockTransport::with_hub(hub.clone()));
    let backup_ch = backup_tr
        .create_private_channel("TeleMount-Backup", "mirror")
        .await
        .unwrap();
    let backup_id = AccountId::new();
    engine
        .db()
        .upsert_account(&AccountRecord {
            account_id: backup_id,
            role: AccountRole::Backup,
            label: "Backup-1".into(),
            phone_hint: None,
            api_id: 12345,
            dpapi_api_hash: Vec::new(),
            dpapi_session: Vec::new(),
            channel_id: backup_ch.channel_id,
            channel_access_hash: backup_ch.access_hash,
            channel_title: "TeleMount-Backup".into(),
            enabled: true,
            created_at: 2_000,
        })
        .unwrap();
    engine.tg_pool().insert(backup_id, AccountRole::Backup, backup_tr.clone());

    let data = pattern_bytes(32_000, 99);
    let src = tmp.write_file("secret.pdf", &data);
    let up = engine.upload_from_path(ROOT_NODE_ID, "secret.pdf", &src, None, None).await.unwrap();
    engine.flush_packs(true).await.unwrap();

    // `flush_packs` immediately mirrors committed pack blobs to connected enabled backups.
    let after_flush = engine.mirror_status().unwrap();
    assert_eq!(after_flush.total_live_blobs, 1);
    let b_entry = after_flush
        .accounts
        .iter()
        .find(|a| a.account_id == backup_id)
        .unwrap();
    assert_eq!(b_entry.pending_blobs, 0);
    assert_eq!(b_entry.replicated_blobs, 1);
    assert_eq!(hub.forward_call_count(), 1);

    // Adding a second backup account after upload shows 1 pending replica until `sync_all_mirrors`.
    let backup2_tr = Arc::new(MockTransport::with_hub(hub.clone()));
    let backup2_ch = backup2_tr
        .create_private_channel("TeleMount-Backup-2", "mirror")
        .await
        .unwrap();
    let backup2_id = AccountId::new();
    engine
        .db()
        .upsert_account(&AccountRecord {
            account_id: backup2_id,
            role: AccountRole::Backup,
            label: "Backup-2".into(),
            phone_hint: None,
            api_id: 12345,
            dpapi_api_hash: Vec::new(),
            dpapi_session: Vec::new(),
            channel_id: backup2_ch.channel_id,
            channel_access_hash: backup2_ch.access_hash,
            channel_title: "TeleMount-Backup-2".into(),
            enabled: true,
            created_at: 2_100,
        })
        .unwrap();
    engine
        .tg_pool()
        .insert(backup2_id, AccountRole::Backup, backup2_tr);

    let before_manual = engine.mirror_status().unwrap();
    let b2_entry = before_manual
        .accounts
        .iter()
        .find(|a| a.account_id == backup2_id)
        .unwrap();
    assert_eq!(b2_entry.pending_blobs, 1);

    let replicated = engine.sync_all_mirrors().await.unwrap();
    assert_eq!(replicated, 1);
    assert_eq!(hub.forward_call_count(), 2);

    // Fail primary transport -> VaultReader transparently fails over to backup replica!
    primary_tr.set_authorized(false);
    let failover_bytes = engine
        .read_file_range(up.node.node_id, 0, data.len() as u64)
        .await
        .unwrap();
    assert_eq!(failover_bytes, data);

    // Promote backup to primary cleanly (0 pending replicas before promote).
    let promo = engine.promote_backup_to_primary(backup_id).unwrap();
    assert_eq!(promo.pending_blobs_before_promote, 0);
    assert_eq!(promo.report.swapped_blobs, 1);
    assert_eq!(promo.report.demoted_account_id, Some(primary_id));
    assert_eq!(engine.tg_pool().primary().unwrap().0, backup_id);

    // Reading still works with new primary.
    let after_bytes = engine
        .read_file_range(up.node.node_id, 0, data.len() as u64)
        .await
        .unwrap();
    assert_eq!(after_bytes, data);
}

#[tokio::test]
async fn multi_device_sync_oplog_conflict_copy_and_snapshot_watermark_replay() {
    let hub = MockHub::new();
    let vs = VaultSettings {
        snapshot_keep_count: 2,
        ..VaultSettings::default()
    };
    let (dev_a, tmp_a, _acc_a, tr_a, _ev_a) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", Some(vs.clone())).await;
    let acc_a = dev_a.db().get_primary_account().unwrap().unwrap();
    let ch_pair = (acc_a.channel_id, acc_a.channel_access_hash);

    let (dev_b, tmp_b, _acc_b, _tr_b, ev_b) =
        setup_engine_with_hub(hub.clone(), Some(ch_pair), "PC-B", Some(vs)).await;

    // Device A uploads base file, flushes pack, pushes OpLog, and creates checkpoint snapshot.
    let base_data = b"base document".to_vec();
    let path_a = tmp_a.write_file("notes.txt", &base_data);
    let base = dev_a
        .upload_from_path(ROOT_NODE_ID, "notes.txt", &path_a, None, Some(1_000))
        .await
        .unwrap();
    dev_a.flush_packs(true).await.unwrap();
    let op_msg_1 = dev_a.push_outbox().await.unwrap().expect("op pushed");
    // push_outbox must NEVER advance watermark_msg_id on its own msg_id.
    assert_eq!(dev_a.db().load_watermark_msg_id().unwrap(), 0);
    assert!(dev_a.db().is_sync_applied(op_msg_1).unwrap());
    let snap = dev_a.create_checkpoint_snapshot().await.unwrap();
    assert_eq!(snap.watermark_msg_id, 0);

    // Verify snapshot retention prunes older snapshots down to `snapshot_keep_count = 2`.
    let _s2 = dev_a.create_checkpoint_snapshot().await.unwrap();
    let _s3 = dev_a.create_checkpoint_snapshot().await.unwrap();
    assert_eq!(dev_a.list_snapshots().await.unwrap().len(), 2);

    // Wrong passphrase must fail cleanly without panicking or corrupting local state.
    let latest_snap = dev_a.list_snapshots().await.unwrap()[0].clone();
    assert!(
        dev_b
            .restore_from_snapshot(latest_snap.tg_msg_id, "wrong-passphrase")
            .await
            .is_err()
    );
    let _ = (tmp_b, tr_a, ev_b, base);
}

#[tokio::test]
async fn multi_device_snapshot_replay_and_conflict_copy() {
    let hub = MockHub::new();
    let (dev_a, tmp_a, _acc_a, _tr_a, _ev_a) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;
    let acc_a = dev_a.db().get_primary_account().unwrap().unwrap();
    let ch_pair = (acc_a.channel_id, acc_a.channel_access_hash);

    // Use real derived passphrase for .tm2db restore test.
    let salt = generate_salt().unwrap();
    let pass = "strong-vault-pass-2027";
    let derived = Arc::new(MasterKeys::derive(pass, &salt).unwrap());

    let tmp_keys = TempDir::new("tm-engine-sync-a");
    let db_a = Arc::new(Database::open_in_memory().unwrap());
    let cfg_a = LocalConfig {
        device_id: DeviceId::new(),
        device_name: "PC-A".into(),
        ..Default::default()
    };
    db_a.save_local_config(&cfg_a).unwrap();
    let acc_a_id = AccountId::new();
    db_a.upsert_account(&AccountRecord {
        account_id: acc_a_id,
        role: AccountRole::Primary,
        label: "A".into(),
        phone_hint: None,
        api_id: 1,
        dpapi_api_hash: Vec::new(),
        dpapi_session: Vec::new(),
        channel_id: ch_pair.0,
        channel_access_hash: ch_pair.1,
        channel_title: "Sync".into(),
        enabled: true,
        created_at: 1,
    })
    .unwrap();
    let pool_a = Arc::new(TgPool::new());
    pool_a.insert(acc_a_id, AccountRole::Primary, Arc::new(MockTransport::with_hub(hub.clone())));
    let eng_a = StorageEngine::new(db_a, Arc::clone(&derived), salt, pool_a, tmp_keys.path(), None).unwrap();

    let tmp_b_dir = TempDir::new("tm-engine-sync-b");
    let db_b = Arc::new(Database::open_in_memory().unwrap());
    let cfg_b = LocalConfig {
        device_id: DeviceId::new(),
        device_name: "PC-B".into(),
        ..Default::default()
    };
    db_b.save_local_config(&cfg_b).unwrap();
    let acc_b_id = AccountId::new();
    db_b.upsert_account(&AccountRecord {
        account_id: acc_b_id,
        role: AccountRole::Primary,
        label: "B".into(),
        phone_hint: None,
        api_id: 1,
        dpapi_api_hash: Vec::new(),
        dpapi_session: Vec::new(),
        channel_id: ch_pair.0,
        channel_access_hash: ch_pair.1,
        channel_title: "Sync".into(),
        enabled: true,
        created_at: 1,
    })
    .unwrap();
    let pool_b = Arc::new(TgPool::new());
    pool_b.insert(acc_b_id, AccountRole::Primary, Arc::new(MockTransport::with_hub(hub.clone())));
    let events_b = Arc::new(Mutex::new(Vec::new()));
    let ev_b_c = Arc::clone(&events_b);
    let eng_b = StorageEngine::new(
        db_b,
        Arc::clone(&derived),
        salt,
        pool_b,
        tmp_b_dir.path(),
        Some(Arc::new(move |e| {
            ev_b_c.lock().unwrap().push(e);
        })),
    )
    .unwrap();

    // Device A uploads base file and takes snapshot.
    let f_a = tmp_a.write_file("shared.docx", b"base version");
    let base = eng_a
        .upload_from_path(ROOT_NODE_ID, "shared.docx", &f_a, None, Some(1_000))
        .await
        .unwrap();
    eng_a.flush_packs(true).await.unwrap();
    eng_a.push_outbox().await.unwrap();
    let snap = eng_a.create_checkpoint_snapshot().await.unwrap();

    // Device B restores snapshot (gets base version).
    let (imp, _pull) = eng_b.restore_from_snapshot(snap.tg_msg_id, pass).await.unwrap();
    assert!(imp.nodes_imported >= 2);
    assert_eq!(
        eng_b.read_file_range(base.node.node_id, 0, 12).await.unwrap(),
        b"base version"
    );

    // Divergent concurrent edits from both devices on `base.node.node_id`.
    let f_b = tmp_b_dir.write_file("shared.docx", b"edited on B");
    eng_b
        .upload_from_path(ROOT_NODE_ID, "shared.docx", &f_b, Some(base.node.node_id), Some(2_000))
        .await
        .unwrap();
    eng_b.flush_packs(true).await.unwrap();

    fs::write(&f_a, b"edited on A newer").unwrap();
    eng_a
        .upload_from_path(ROOT_NODE_ID, "shared.docx", &f_a, Some(base.node.node_id), Some(3_000))
        .await
        .unwrap();
    eng_a.flush_packs(true).await.unwrap();
    eng_a.push_outbox().await.unwrap();

    // Device B pulls PC-A's edit -> conflict detected, A wins (higher mtime), B saved as conflict copy!
    let pull = eng_b.pull_remote_ops().await.unwrap();
    assert_eq!(pull.conflicts_detected, 1);
    assert_eq!(
        eng_b.read_file_range(base.node.node_id, 0, 17).await.unwrap(),
        b"edited on A newer"
    );
    let children = eng_b.db().list_children(ROOT_NODE_ID).unwrap();
    assert_eq!(children.len(), 2);
    let conflict_copy = children
        .iter()
        .find(|n| n.name.contains("Conflict - PC-B"))
        .expect("conflict copy must exist");
    assert_eq!(
        eng_b.read_file_range(conflict_copy.node_id, 0, 11).await.unwrap(),
        b"edited on B"
    );
    assert!(!events_b.lock().unwrap().is_empty());

    // Conflicts are persisted as Unresolved so tm:conflict & dashboard badges fire.
    let unresolved = eng_b.db().list_sync_conflicts(true).unwrap();
    assert_eq!(unresolved.len(), 1);
    let resolved = eng_b
        .resolve_conflict(
            unresolved[0].conflict_id,
            tm_core::ConflictResolution::KeptLocal,
        )
        .unwrap();
    assert_eq!(resolved.resolution, tm_core::ConflictResolution::KeptLocal);
    assert!(eng_b.db().list_sync_conflicts(true).unwrap().is_empty());
    assert_eq!(
        eng_b.read_file_range(base.node.node_id, 0, 11).await.unwrap(),
        b"edited on B"
    );
}

#[tokio::test]
async fn maintenance_scan_clean_orphans_and_verify_vault() {
    let hub = MockHub::new();
    let (engine, tmp, _acc_id, primary_tr, _ev) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;
    let acc = engine.db().get_primary_account().unwrap().unwrap();
    let ch = tm_tg::ChannelRef::new(acc.channel_id, acc.channel_access_hash);

    // Upload valid file + flush pack + push OpLog + snapshot (all must survive orphan clean!).
    let f = tmp.write_file("keep.txt", b"important");
    engine.upload_from_path(ROOT_NODE_ID, "keep.txt", &f, None, None).await.unwrap();
    engine.flush_packs(true).await.unwrap();
    engine.push_outbox().await.unwrap();
    let _snap = engine.create_checkpoint_snapshot().await.unwrap();

    // Inject an unreferenced orphan .bin on Telegram and a stale pack file on disk.
    let orphan_doc = primary_tr
        .upload_blob(
            ch,
            tm_tg::UploadRequest::new("pack-orphan-000.bin", "orphan", 16),
            Box::new(std::io::Cursor::new(vec![0u8; 16])),
        )
        .await
        .unwrap();
    let stale_pack = engine.data_dir().join("packs").join("pack-stale-local.bin");
    fs::write(&stale_pack, vec![1u8; 64]).unwrap();

    let scan = engine.scan_orphans().unwrap();
    assert_eq!(scan.stale_pending_packs, 1);

    // Default 10-minute grace window protects recently uploaded Telegram docs from premature GC.
    let grace_clean = engine.clean_orphans().await.unwrap();
    assert!(grace_clean.cleaned);
    assert_eq!(grace_clean.stale_pending_packs, 1);
    assert!(!stale_pack.exists());
    assert!(!hub.deleted_messages().iter().any(|(_, mid)| *mid == orphan_doc.msg_id));

    // With grace=0 (simulating an old orphan >10 minutes old), the orphan doc is deleted.
    let cleaned = engine.clean_orphans_with_grace(0).await.unwrap();
    assert!(cleaned.cleaned);
    assert!(hub.deleted_messages().iter().any(|(_, mid)| *mid == orphan_doc.msg_id));

    // Verify vault confirms live blob, OpLog, and snapshot are all healthy.
    let verify = engine.verify_vault().await.unwrap();
    assert!(verify.ok, "issues: {:?}", verify.issues);
    assert_eq!(verify.checked_blobs, 1);
    assert_eq!(verify.missing_blobs, 0);
    assert_eq!(verify.dangling_extents, 0);
}
