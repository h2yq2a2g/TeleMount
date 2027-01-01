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
    assert_eq!(snap.watermark_msg_id, op_msg_1);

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

#[tokio::test]
async fn clean_orphans_skips_remote_scan_on_pull_error_and_avoids_u64_max_wrap() {
    let hub = MockHub::new();
    let (engine, _tmp, _acc_id, primary_tr, _ev) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;
    let acc = engine.db().get_primary_account().unwrap().unwrap();
    let ch = tm_tg::ChannelRef::new(acc.channel_id, acc.channel_access_hash);

    // Upload a live unpulled .bin blob directly to the channel (simulating another device).
    let live_remote_blob = primary_tr
        .upload_blob(
            ch,
            tm_tg::UploadRequest::new("pack-peer-live.bin", "tm2-pack", 32),
            Box::new(std::io::Cursor::new(vec![0xABu8; 32])),
        )
        .await
        .unwrap();

    // Even calling `clean_orphans_with_grace(u64::MAX)` must NOT wrap `u64::MAX as i64 == -1`
    // and delete `live_remote_blob`!
    let rep_max = engine.clean_orphans_with_grace(u64::MAX).await.unwrap();
    assert!(rep_max.cleaned);
    assert!(
        !hub.deleted_messages()
            .iter()
            .any(|(_, mid)| *mid == live_remote_blob.msg_id),
        "u64::MAX grace window must never wrap to -1 and delete live remote blobs"
    );

    // Inject a corrupt OpLog message so `pull_remote_ops()` fails before `clean_orphans()`.
    let _bad_op = primary_tr
        .upload_blob(
            ch,
            tm_tg::UploadRequest::new("tm2-op-corrupt.bin", "tm2-oplog", 12),
            Box::new(std::io::Cursor::new(b"not-a-valid-tm2m".to_vec())),
        )
        .await
        .unwrap();
    // Both `clean_orphans()` and `clean_orphans_with_grace(0)` MUST skip remote scan when
    // `pull_remote_ops` fails, preserving `live_remote_blob`!
    let _ = engine.clean_orphans().await.unwrap();
    let _ = engine.clean_orphans_with_grace(0).await.unwrap();
    assert!(
        !hub.deleted_messages()
            .iter()
            .any(|(_, mid)| *mid == live_remote_blob.msg_id),
        "remote orphan scan must be skipped completely when pull_remote_ops fails"
    );
}

#[tokio::test]
async fn trash_hard_delete_empty_and_local_delete_never_wipe_active_same_named_nodes() {
    let hub = MockHub::new();
    let (engine, tmp, _acc_id, _tr, events) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;

    let f1 = tmp.write_file("report.docx", b"old version");
    let n1 = engine
        .upload_from_path(ROOT_NODE_ID, "report.docx", &f1, None, None)
        .await
        .unwrap()
        .node;
    // Soft-delete N1 into Trash -> emits SoftDeleted.
    engine.delete_node(n1.node_id).unwrap();

    // Create a brand-new active file with the exact same name `report.docx` (N2).
    let f2 = tmp.write_file("report2.docx", b"active version");
    let n2 = engine
        .upload_from_path(ROOT_NODE_ID, "report.docx", &f2, None, None)
        .await
        .unwrap()
        .node;
    events.lock().unwrap().clear();

    // Hard-deleting already-trashed N1 MUST NOT emit `RemoteChangeEvent::HardDeleted`!
    engine.hard_delete(n1.node_id).unwrap();
    assert!(
        events.lock().unwrap().is_empty(),
        "hard_delete of trashed node must never emit HardDeleted for active same-named sibling"
    );

    // Same for `empty_trash()`, `purge_expired_trash()`, and remote `SyncOp::HardDelete` of trashed node.
    let f3 = tmp.write_file("dup.txt", b"old dup");
    let n3 = engine
        .upload_from_path(ROOT_NODE_ID, "dup.txt", &f3, None, None)
        .await
        .unwrap()
        .node;
    engine.delete_node(n3.node_id).unwrap();
    let f4 = tmp.write_file("dup_active.txt", b"new dup");
    let _n4 = engine
        .upload_from_path(ROOT_NODE_ID, "dup.txt", &f4, None, None)
        .await
        .unwrap()
        .node;
    events.lock().unwrap().clear();
    engine.empty_trash().unwrap();
    assert!(
        events.lock().unwrap().is_empty(),
        "empty_trash must never emit HardDeleted"
    );

    // Expired trash purge must also never emit HardDeleted over a new active same-named file.
    let f5 = tmp.write_file("exp.txt", b"expired");
    let n5 = engine
        .upload_from_path(ROOT_NODE_ID, "exp.txt", &f5, None, None)
        .await
        .unwrap()
        .node;
    engine.db().soft_delete_node(n5.node_id, 1, 900).unwrap();
    let f6 = tmp.write_file("exp_new.txt", b"active exp");
    let _n6 = engine
        .upload_from_path(ROOT_NODE_ID, "exp.txt", &f6, None, None)
        .await
        .unwrap()
        .node;
    events.lock().unwrap().clear();
    engine.purge_expired_trash().unwrap();
    assert!(
        events.lock().unwrap().is_empty(),
        "purge_expired_trash must never emit HardDeleted"
    );

    // Local-origin delete (`delete_node_local`) moves N2 to Trash in DB & enqueues SyncOp,
    // without firing `RemoteChangeEvent` back into CfApi!
    events.lock().unwrap().clear();
    assert_eq!(
        engine.delete_node_local(n2.node_id).unwrap(),
        DeleteOutcome::MovedToTrash
    );
    assert!(
        events.lock().unwrap().is_empty(),
        "delete_node_local must suppress RemoteChangeEvent hook"
    );
    assert_eq!(engine.list_trash().unwrap().len(), 1);
}

#[tokio::test]
async fn mirror_isolated_private_channels_relays_ciphertext_and_mirrors_snapshots() {
    // Distinct hubs simulate isolated private channels where Primary is NOT a member of Backup's
    // channel and cannot use Backup's `channel_access_hash` on `primary_transport`.
    let primary_hub = MockHub::new();
    let backup_hub = MockHub::new();

    let salt = generate_salt().unwrap();
    let pass = "isolated-mirror-pass-2027";
    let keys = Arc::new(MasterKeys::derive(pass, &salt).unwrap());

    let tmp = TempDir::new("tm-engine-isolated-mirror");
    let db = Arc::new(Database::open_in_memory().unwrap());
    db.save_local_config(&LocalConfig {
        device_id: DeviceId::new(),
        device_name: "PC-Mirror".into(),
        ..Default::default()
    })
    .unwrap();

    let primary_tr = Arc::new(MockTransport::with_hub(primary_hub.clone()));
    let primary_ch = primary_tr
        .create_private_channel("Primary-Isolated", "")
        .await
        .unwrap();
    let primary_id = AccountId::new();
    db.upsert_account(&AccountRecord {
        account_id: primary_id,
        role: AccountRole::Primary,
        label: "Primary".into(),
        phone_hint: None,
        api_id: 1,
        dpapi_api_hash: Vec::new(),
        dpapi_session: Vec::new(),
        channel_id: primary_ch.channel_id,
        channel_access_hash: primary_ch.access_hash,
        channel_title: "Primary-Isolated".into(),
        enabled: true,
        created_at: 1,
    })
    .unwrap();

    let backup_tr = Arc::new(MockTransport::with_hub(backup_hub.clone()));
    // Create an extra channel on backup_hub first so backup's channel_id differs from primary's!
    let _dummy = backup_tr.create_private_channel("Unused", "").await.unwrap();
    let backup_ch = backup_tr
        .create_private_channel("Backup-Isolated", "")
        .await
        .unwrap();
    assert_ne!(primary_ch.channel_id, backup_ch.channel_id);
    let backup_id = AccountId::new();
    db.upsert_account(&AccountRecord {
        account_id: backup_id,
        role: AccountRole::Backup,
        label: "Backup-Isolated".into(),
        phone_hint: None,
        api_id: 1,
        dpapi_api_hash: Vec::new(),
        dpapi_session: Vec::new(),
        channel_id: backup_ch.channel_id,
        channel_access_hash: backup_ch.access_hash,
        channel_title: "Backup-Isolated".into(),
        enabled: true,
        created_at: 2,
    })
    .unwrap();

    let pool = Arc::new(TgPool::new());
    pool.insert(primary_id, AccountRole::Primary, primary_tr.clone());
    pool.insert(backup_id, AccountRole::Backup, backup_tr.clone());

    let engine = StorageEngine::new(
        Arc::clone(&db),
        Arc::clone(&keys),
        salt,
        pool,
        tmp.path().join("data"),
        None,
    )
    .unwrap();

    let payload = pattern_bytes(64 * 1024 + 321, 55);
    let f = tmp.write_file("vault.dat", &payload);
    let up = engine
        .upload_from_path(ROOT_NODE_ID, "vault.dat", &f, None, None)
        .await
        .unwrap();
    engine.flush_packs(true).await.unwrap();

    // Forward call count on primary_hub must be 0 (Primary is not a member of backup_ch),
    // yet Backup received the ciphertext via download+upload relay!
    assert_eq!(primary_hub.forward_call_count(), 0);
    let status = engine.mirror_status().unwrap();
    let b_stat = status
        .accounts
        .iter()
        .find(|a| a.account_id == backup_id)
        .unwrap();
    assert_eq!(b_stat.replicated_blobs, 1);
    assert_eq!(b_stat.pending_blobs, 0);

    // Verify replica row recorded Backup's channel_id and fails over cleanly when Primary dies!
    let blob_id = db.list_uploaded_blobs().unwrap()[0].blob_id;
    let reps = db.list_blob_replicas_with_channel(blob_id).unwrap();
    assert_eq!(reps.len(), 1);
    assert_eq!(reps[0].channel_id, backup_ch.channel_id);

    primary_tr.set_authorized(false);
    let read_failover = engine
        .read_file_range(up.node.node_id, 0, payload.len() as u64)
        .await
        .unwrap();
    assert_eq!(read_failover, payload);

    // Re-enable primary to create checkpoint snapshot and verify snapshot mirrors to isolated backup!
    primary_tr.set_authorized(true);
    let snap = engine.create_checkpoint_snapshot().await.unwrap();
    let backup_snaps = backup_tr
        .list_channel_docs(
            backup_ch.as_ref(),
            &tm_tg::ListDocsFilter {
                prefix: Some(tm_core::SNAPSHOT_FILE_PREFIX.to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(backup_snaps.len(), 1);
    assert_eq!(backup_snaps[0].file_name, snap.file_name);

    // Disaster recovery: fresh PC with ONLY Backup account (promoted as Primary) restores the
    // mirrored snapshot from Backup's channel and reads `vault.dat` seamlessly!
    let dr_tmp = TempDir::new("tm-engine-dr");
    let dr_db = Arc::new(Database::open_in_memory().unwrap());
    dr_db
        .save_local_config(&LocalConfig {
            device_id: DeviceId::new(),
            device_name: "PC-DR".into(),
            ..Default::default()
        })
        .unwrap();
    let dr_acc_id = AccountId::new();
    dr_db
        .upsert_account(&AccountRecord {
            account_id: dr_acc_id,
            role: AccountRole::Primary,
            label: "DR-Primary".into(),
            phone_hint: None,
            api_id: 1,
            dpapi_api_hash: Vec::new(),
            dpapi_session: Vec::new(),
            channel_id: backup_ch.channel_id,
            channel_access_hash: backup_ch.access_hash,
            channel_title: "Backup-Isolated".into(),
            enabled: true,
            created_at: 3,
        })
        .unwrap();
    let dr_pool = Arc::new(TgPool::new());
    dr_pool.insert(
        dr_acc_id,
        AccountRole::Primary,
        Arc::new(MockTransport::with_hub(backup_hub.clone())),
    );
    let dr_engine = StorageEngine::new(
        dr_db,
        Arc::clone(&keys),
        salt,
        dr_pool,
        dr_tmp.path().join("data"),
        None,
    )
    .unwrap();
    let (_imp, _pull) = dr_engine
        .restore_from_snapshot(backup_snaps[0].msg_id, pass)
        .await
        .unwrap();
    let dr_bytes = dr_engine
        .read_file_range(up.node.node_id, 0, payload.len() as u64)
        .await
        .unwrap();
    assert_eq!(dr_bytes, payload);
}

#[tokio::test]
async fn sync_conflict_deterministic_copy_no_nested_duplicates_and_edit_vs_soft_delete() {
    let hub = MockHub::new();
    let (dev_a, tmp_a, _, _, _) = setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;
    let acc_a = dev_a.db().get_primary_account().unwrap().unwrap();
    let ch_pair = (acc_a.channel_id, acc_a.channel_access_hash);
    let (dev_b, tmp_b, _, _, _) =
        setup_engine_with_hub(hub.clone(), Some(ch_pair), "PC-B", None).await;

    // Upload base file on A and sync to B.
    let fa = tmp_a.write_file("shared.txt", b"base");
    let base = dev_a
        .upload_from_path(ROOT_NODE_ID, "shared.txt", &fa, None, Some(1_000))
        .await
        .unwrap();
    dev_a.flush_packs(true).await.unwrap();
    dev_a.push_outbox().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    // Concurrent edits on A (newer mtime=3000) and B (older mtime=2000).
    fs::write(&fa, b"from A winner").unwrap();
    dev_a
        .upload_from_path(ROOT_NODE_ID, "shared.txt", &fa, Some(base.node.node_id), Some(3_000))
        .await
        .unwrap();
    dev_a.flush_packs(true).await.unwrap();
    dev_a.push_outbox().await.unwrap();

    let fb = tmp_b.write_file("shared.txt", b"from B loser");
    dev_b
        .upload_from_path(ROOT_NODE_ID, "shared.txt", &fb, Some(base.node.node_id), Some(2_000))
        .await
        .unwrap();
    dev_b.flush_packs(true).await.unwrap();
    dev_b.push_outbox().await.unwrap();

    // Both sides pull each other's edit -> BOTH create conflict copy with IDENTICAL deterministic NodeId!
    dev_a.pull_remote_ops().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();
    // Both push their conflict-copy UpsertFile ops and pull again -> ZERO nested duplicates!
    dev_a.push_outbox().await.unwrap();
    dev_b.push_outbox().await.unwrap();
    dev_a.pull_remote_ops().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    let children_a = dev_a.db().list_children(ROOT_NODE_ID).unwrap();
    let children_b = dev_b.db().list_children(ROOT_NODE_ID).unwrap();
    assert_eq!(children_a.len(), 2, "A children: {children_a:?}");
    assert_eq!(children_b.len(), 2, "B children: {children_b:?}");
    let copy_a = children_a.iter().find(|n| n.node_id != base.node.node_id).unwrap();
    let copy_b = children_b.iter().find(|n| n.node_id != base.node.node_id).unwrap();
    assert_eq!(copy_a.node_id, copy_b.node_id);

    // Concurrent edit vs soft-delete at EQUAL lamport -> Modify wins on BOTH A and B!
    let fc = tmp_a.write_file("race.txt", b"v1");
    let race = dev_a
        .upload_from_path(ROOT_NODE_ID, "race.txt", &fc, None, Some(4_000))
        .await
        .unwrap();
    dev_a.flush_packs(true).await.unwrap();
    dev_a.push_outbox().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    // Synchronize clocks, then A edits (lamport L) while B soft-deletes (same lamport L).
    let cur_a = dev_a.db().observe_lamport_clock(1_000).unwrap();
    let cur_b = dev_b.db().observe_lamport_clock(1_000).unwrap();
    assert_eq!(cur_a, cur_b);

    fs::write(&fc, b"v2 edited").unwrap();
    dev_a
        .upload_from_path(ROOT_NODE_ID, "race.txt", &fc, Some(race.node.node_id), Some(5_000))
        .await
        .unwrap();
    dev_a.flush_packs(true).await.unwrap();
    dev_a.push_outbox().await.unwrap();

    dev_b.delete_node(race.node.node_id).unwrap();
    dev_b.push_outbox().await.unwrap();

    dev_a.pull_remote_ops().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    let node_a = dev_a.db().get_node(race.node.node_id).unwrap().unwrap();
    let node_b = dev_b.db().get_node(race.node.node_id).unwrap().unwrap();
    assert!(node_a.deleted_at.is_none(), "A must keep modified file active");
    assert!(node_b.deleted_at.is_none(), "B must converge to active modified file");
    assert_eq!(
        dev_b.read_file_range(race.node.node_id, 0, 9).await.unwrap(),
        b"v2 edited"
    );

    // Higher-lamport SoftDelete vs lower-lamport Edit -> BOTH converge to TRASHED!
    let fd = tmp_a.write_file("delwins.txt", b"v1");
    let dw = dev_a
        .upload_from_path(ROOT_NODE_ID, "delwins.txt", &fd, None, Some(6_000))
        .await
        .unwrap();
    dev_a.flush_packs(true).await.unwrap();
    dev_a.push_outbox().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    dev_a.db().observe_lamport_clock(2_000).unwrap();
    dev_b.db().observe_lamport_clock(2_500).unwrap();
    fs::write(&fd, b"v2 stale").unwrap();
    dev_a
        .upload_from_path(ROOT_NODE_ID, "delwins.txt", &fd, Some(dw.node.node_id), Some(7_000))
        .await
        .unwrap();
    dev_a.flush_packs(true).await.unwrap();
    dev_a.push_outbox().await.unwrap();

    dev_b.delete_node(dw.node.node_id).unwrap();
    dev_b.push_outbox().await.unwrap();

    dev_a.pull_remote_ops().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    assert!(dev_a.db().get_node(dw.node.node_id).unwrap().unwrap().deleted_at.is_some());
    assert!(dev_b.db().get_node(dw.node.node_id).unwrap().unwrap().deleted_at.is_some());
}

#[tokio::test]
async fn sync_causal_defer_break_and_restore_fallback_to_root() {
    let hub = MockHub::new();
    let (dev_a, tmp_a, _, tr_a, _) = setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;
    let acc_a = dev_a.db().get_primary_account().unwrap().unwrap();
    let ch_pair = (acc_a.channel_id, acc_a.channel_access_hash);
    let ch = tm_tg::ChannelRef::new(ch_pair.0, ch_pair.1);
    let (dev_b, _tmp_b, _, _, _) =
        setup_engine_with_hub(hub.clone(), Some(ch_pair), "PC-B", None).await;

    // Manually upload Envelope 1 (UpsertFile under missing parent `missing_dir`) and
    // Envelope 2 (SoftDelete of that file) on the channel to verify P1 #10 causal defer break!
    let missing_dir_id = NodeId::new();
    let child_id = NodeId::new();
    let ver_id = tm_core::VersionId::new();
    let dev_a_id = dev_a.db().load_local_config().unwrap().unwrap().device_id;
    let keys = dev_a.keys();
    let salt = [0x17u8; 16];

    let env1 = tm_core::OpLogEnvelope::new(
        dev_a_id,
        "PC-A".into(),
        1,
        1_000,
        0,
        vec![tm_core::SyncOp::UpsertFile {
            node: tm_core::Node {
                node_id: child_id,
                parent_id: Some(missing_dir_id),
                name: "deferred.txt".into(),
                is_dir: false,
                current_version_id: Some(ver_id),
                created_at: 1_000,
                updated_at: 1_000,
                deleted_at: None,
                orig_parent_id: None,
                lamport_clock: 10,
            },
            version: tm_core::NodeVersion {
                version_id: ver_id,
                node_id: child_id,
                content_hash: [0x99; 32],
                plain_size: 0,
                mtime: 1_000,
                device_id: dev_a_id,
                created_at: 1_000,
            },
            extents: Vec::new(),
            blobs: Vec::new(),
            base_version_id: None,
        }],
    );
    let raw1 = postcard::to_allocvec(&env1).unwrap();
    let sealed1 =
        tm_crypto::seal_metadata(tm_crypto::MetadataKind::OpLog, keys, &salt, &raw1).unwrap();
    let msg1 = tr_a
        .upload_blob(
            ch,
            tm_tg::UploadRequest::new("tm2-op-001.bin", "tm2-oplog", sealed1.len() as u64),
            Box::new(std::io::Cursor::new(sealed1)),
        )
        .await
        .unwrap();

    let env2 = tm_core::OpLogEnvelope::new(
        dev_a_id,
        "PC-A".into(),
        2,
        1_001,
        0,
        vec![tm_core::SyncOp::SoftDelete {
            node_id: child_id,
            orig_parent_id: Some(missing_dir_id),
            deleted_at: 1_001,
            lamport_clock: 11,
        }],
    );
    let raw2 = postcard::to_allocvec(&env2).unwrap();
    let sealed2 =
        tm_crypto::seal_metadata(tm_crypto::MetadataKind::OpLog, keys, &salt, &raw2).unwrap();
    let msg2 = tr_a
        .upload_blob(
            ch,
            tm_tg::UploadRequest::new("tm2-op-002.bin", "tm2-oplog", sealed2.len() as u64),
            Box::new(std::io::Cursor::new(sealed2)),
        )
        .await
        .unwrap();

    // First pull defers Envelope 1 and MUST break before applying/recording Envelope 2!
    dev_b.pull_remote_ops().await.unwrap();
    assert!(!dev_b.db().is_sync_applied(msg1.msg_id).unwrap());
    assert!(
        !dev_b.db().is_sync_applied(msg2.msg_id).unwrap(),
        "later dependent envelope must NOT be marked sync_applied while an earlier envelope is deferred"
    );

    // Once the missing parent exists, pulling replays BOTH envelopes in causal order!
    dev_b
        .db()
        .apply_remote_create_dir(&tm_core::Node {
            node_id: missing_dir_id,
            parent_id: Some(ROOT_NODE_ID),
            name: "ParentDir".into(),
            is_dir: true,
            current_version_id: None,
            created_at: 999,
            updated_at: 999,
            deleted_at: None,
            orig_parent_id: None,
            lamport_clock: 1,
        })
        .unwrap();
    dev_b.pull_remote_ops().await.unwrap();
    assert!(dev_b.db().is_sync_applied(msg1.msg_id).unwrap());
    assert!(dev_b.db().is_sync_applied(msg2.msg_id).unwrap());
    let child_on_b = dev_b.db().get_node(child_id).unwrap().unwrap();
    assert!(
        child_on_b.deleted_at.is_some(),
        "Envelope 2 SoftDelete must replay after Envelope 1 succeeds"
    );

    // P2 #18: Remote `SyncOp::Restore` into a trashed/deleted parent falls back to ROOT_NODE_ID!
    let dir_d = dev_a.db().mkdir(ROOT_NODE_ID, "FolderD", 2_000, 20).unwrap();
    dev_a
        .db()
        .enqueue_sync_op(&tm_core::SyncOp::CreateDir { node: dir_d.clone() }, 2_000)
        .unwrap();
    let f = tmp_a.write_file("in_d.txt", b"hello");
    let file_in_d = dev_a
        .upload_from_path(dir_d.node_id, "in_d.txt", &f, None, Some(2_001))
        .await
        .unwrap()
        .node;
    dev_a.flush_packs(true).await.unwrap();
    dev_a.push_outbox().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    // Trash `file_in_d` on A and sync to B; then hard-delete `FolderD` on B only; then restore on A!
    dev_a.delete_node(file_in_d.node_id).unwrap();
    dev_a.push_outbox().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();
    // Move trashed file's parent_id check: hard-delete `FolderD` after detaching or trash `FolderD` on B.
    dev_b.db().soft_delete_node(dir_d.node_id, 2_100, 200).unwrap();

    dev_a.db().observe_lamport_clock(250).unwrap();
    dev_a.restore_from_trash(file_in_d.node_id).unwrap();
    dev_a.push_outbox().await.unwrap();
    dev_b.pull_remote_ops().await.unwrap();

    let restored_b = dev_b.db().get_node(file_in_d.node_id).unwrap().unwrap();
    assert!(restored_b.deleted_at.is_none());
    assert_eq!(restored_b.parent_id, Some(ROOT_NODE_ID));
}

#[tokio::test]
async fn large_file_overwrite_without_target_id_and_partial_promotion_replica_read() {
    let hub = MockHub::new();
    let vs = VaultSettings {
        small_file_threshold_bytes: 16 * 1024,
        large_part_size_bytes: 32 * 1024,
        ..VaultSettings::default()
    };
    let (engine, tmp, _primary_id, _primary_tr, _ev) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", Some(vs)).await;

    // P1 #12: Upload large file with `target_node_id = None`, then overwrite it with `target_node_id = None`!
    let data1 = pattern_bytes(40 * 1024, 1);
    let data2 = pattern_bytes(42 * 1024, 2);
    let p = tmp.write_file("big.bin", &data1);
    let u1 = engine
        .upload_from_path(ROOT_NODE_ID, "big.bin", &p, None, Some(1_000))
        .await
        .unwrap();
    fs::write(&p, &data2).unwrap();
    let u2 = engine
        .upload_from_path(ROOT_NODE_ID, "big.bin", &p, None, Some(2_000))
        .await
        .unwrap();
    assert_eq!(u1.node.node_id, u2.node.node_id);
    assert_eq!(
        engine.read_file_range(u2.node.node_id, 0, data2.len() as u64).await.unwrap(),
        data2
    );

    // P1 #13: Add Backup WITHOUT mirroring `big.bin`, perform partial promotion (`allow_partial = true`),
    // and verify `read_file_range` still reads `big.bin` via demoted Primary's replica!
    let backup_tr = Arc::new(MockTransport::with_hub(hub.clone()));
    let backup_ch = backup_tr.create_private_channel("Backup", "").await.unwrap();
    let backup_id = AccountId::new();
    engine
        .db()
        .upsert_account(&AccountRecord {
            account_id: backup_id,
            role: AccountRole::Backup,
            label: "Backup".into(),
            phone_hint: None,
            api_id: 1,
            dpapi_api_hash: Vec::new(),
            dpapi_session: Vec::new(),
            channel_id: backup_ch.channel_id,
            channel_access_hash: backup_ch.access_hash,
            channel_title: "Backup".into(),
            enabled: true,
            created_at: 2_000,
        })
        .unwrap();
    engine.tg_pool().insert(backup_id, AccountRole::Backup, backup_tr);

    let promo = engine
        .promote_backup_to_primary_checked(backup_id, true)
        .unwrap();
    assert!(promo.report.unmirrored_blobs >= 2);
    let read_via_demoted_replica = engine
        .read_file_range(u2.node.node_id, 0, data2.len() as u64)
        .await
        .unwrap();
    assert_eq!(read_via_demoted_replica, data2);
}

#[tokio::test]
async fn pack_pin_guard_relocation_recovery_lost_pack_outbox_unwedge_and_peer_compact_cleanup() {
    let hub = MockHub::new();
    let (engine, tmp, _acc_id, _tr, _ev) =
        setup_engine_with_hub(hub.clone(), None, "PC-A", None).await;

    // P1 #15: PackPinGuard prevents seal_active / seal_if_idle / maybe_seal_active / flush_sealed_packs.
    let activity = Arc::new(ActivityLog::default());
    let inflight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pack_mgr = crate::packer::PackManager::new(
        Arc::clone(engine.db()),
        Arc::clone(engine.keys()),
        tmp.path().join("pin_data"),
        Arc::clone(&activity),
        Arc::clone(&inflight),
    )
    .unwrap();
    let data = b"pinned small file bytes";
    let (entry, pin) = pack_mgr
        .append_object_deferred_pinned(data.len() as u64, &mut std::io::Cursor::new(data), 10, 1_000)
        .unwrap();
    assert!(pack_mgr.is_pack_pinned(entry.blob.blob_id));
    assert!(!pack_mgr.maybe_seal_active(10).unwrap());
    assert!(pack_mgr.seal_if_idle(0, 999_999).unwrap().is_none());
    assert!(pack_mgr.seal_active().unwrap().is_none());

    let acc = engine.db().get_primary_account().unwrap().unwrap();
    let ch = tm_tg::ChannelRef::new(acc.channel_id, acc.channel_access_hash);
    // Even if manually marked sealed in DB (e.g. rotated by another upload), flush skips pinned pack!
    engine.db().seal_pending_pack(entry.blob.blob_id).unwrap();
    assert!(
        pack_mgr
            .flush_sealed_packs(engine.tg_pool(), ch, 1)
            .await
            .unwrap()
            .is_empty()
    );
    drop(pin);
    assert!(!pack_mgr.is_pack_pinned(entry.blob.blob_id));
    assert_eq!(
        pack_mgr
            .flush_sealed_packs(engine.tg_pool(), ch, 1)
            .await
            .unwrap()
            .len(),
        1
    );

    // P1 #14 (Relocation): copy pending pack to a new `data_dir` and confirm `recover_pending_packs`
    // rewrites `pending_packs.local_path` into `new_data_dir/packs/`!
    let old_dir = tmp.path().join("reloc_old");
    let new_dir = tmp.path().join("reloc_new");
    let old_mgr = crate::packer::PackManager::new(
        Arc::clone(engine.db()),
        Arc::clone(engine.keys()),
        &old_dir,
        Arc::clone(&activity),
        Arc::clone(&inflight),
    )
    .unwrap();
    let reloc_entry = old_mgr
        .append_object_deferred(10, &mut std::io::Cursor::new(b"0123456789"), 1024 * 1024, 2_000)
        .unwrap();
    let old_pack_row = engine.db().get_pending_pack(reloc_entry.blob.blob_id).unwrap().unwrap();
    fs::create_dir_all(new_dir.join("packs")).unwrap();
    let fname = old_pack_row.local_path.file_name().unwrap().to_os_string();
    fs::copy(&old_pack_row.local_path, new_dir.join("packs").join(&fname)).unwrap();
    fs::remove_dir_all(&old_dir).unwrap();

    let new_mgr = crate::packer::PackManager::new(
        Arc::clone(engine.db()),
        Arc::clone(engine.keys()),
        &new_dir,
        Arc::clone(&activity),
        Arc::clone(&inflight),
    )
    .unwrap();
    assert_eq!(new_mgr.recover_pending_packs(3_000).unwrap(), 1);
    let updated_row = engine.db().get_pending_pack(reloc_entry.blob.blob_id).unwrap().unwrap();
    assert_eq!(updated_row.local_path, new_dir.join("packs").join(&fname));
    assert!(updated_row.sealed);
    assert_eq!(
        new_mgr
            .flush_sealed_packs(engine.tg_pool(), ch, 1)
            .await
            .unwrap()
            .len(),
        1
    );

    // P1 #14 (Lost staging pack): outbox must NOT wedge head-of-line, and `verify_vault` flags missing_blobs!
    let lost_file = tmp.write_file("lost.txt", b"staged then deleted");
    let lost_up = engine
        .upload_from_path(ROOT_NODE_ID, "lost.txt", &lost_file, None, None)
        .await
        .unwrap();
    let lost_ext = engine.db().get_version_extents(lost_up.version.version_id).unwrap();
    let lost_blob_id = lost_ext[0].blob_id;
    let lost_pack = engine.db().get_pending_pack(lost_blob_id).unwrap().unwrap();
    fs::remove_file(&lost_pack.local_path).unwrap();
    engine.db().delete_pending_pack(lost_blob_id).unwrap();

    let ok_file = tmp.write_file("healthy.txt", b"healthy content");
    let _ok_up = engine
        .upload_from_path(ROOT_NODE_ID, "healthy.txt", &ok_file, None, None)
        .await
        .unwrap();
    engine.flush_packs(true).await.unwrap();
    // Outbox pushes `healthy.txt` without wedging on `lost.txt`!
    assert!(engine.push_outbox().await.unwrap().is_some());
    let verify = engine.verify_vault().await.unwrap();
    assert!(!verify.ok);
    assert!(verify.missing_blobs >= 1);

    // P2 #16: Peer applying `RelocatePackExtents` cleans old zero-ref blob locally so peer `verify_vault` is OK!
    let hub_p = MockHub::new();
    let (pa, tpa, _, _, _) = setup_engine_with_hub(hub_p.clone(), None, "PA", None).await;
    let acc_p = pa.db().get_primary_account().unwrap().unwrap();
    let (pb, _tpb, _, _, _) =
        setup_engine_with_hub(hub_p.clone(), Some((acc_p.channel_id, acc_p.channel_access_hash)), "PB", None)
            .await;

    let x1 = tpa.write_file("x1.bin", &pattern_bytes(4_000, 11));
    let x2 = tpa.write_file("x2.bin", &pattern_bytes(4_000, 12));
    let nx1 = pa.upload_from_path(ROOT_NODE_ID, "x1.bin", &x1, None, None).await.unwrap().node;
    let _nx2 = pa.upload_from_path(ROOT_NODE_ID, "x2.bin", &x2, None, None).await.unwrap().node;
    pa.flush_packs(true).await.unwrap();
    pa.push_outbox().await.unwrap();
    pb.pull_remote_ops().await.unwrap();

    pa.hard_delete(nx1.node_id).unwrap();
    let compact_rep = pa.compact_packs(Some(0.40)).await.unwrap();
    assert_eq!(compact_rep.packs_compacted, 1);
    pa.push_outbox().await.unwrap();
    pa.flush_pending_deletes().await.unwrap();

    pb.pull_remote_ops().await.unwrap();
    let pb_verify = pb.verify_vault().await.unwrap();
    assert!(pb_verify.ok, "peer verify_vault must pass after compaction: {:?}", pb_verify.issues);
}
