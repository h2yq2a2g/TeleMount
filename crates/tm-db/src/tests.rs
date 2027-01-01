//! Integration tests for `tm-db` using temporary file-backed SQLite databases.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use tm_core::{
    AccountId, AccountRecord, AccountRole, Blob, BlobId, BlobKind, BlobReplica, ConflictId,
    ConflictResolution, DeviceId, Language, LocalConfig, LocalNodeState, NodeId, PendingPack,
    SyncConflict, SyncFolderMode, SyncFolderPair, SyncOp, SyncPairId, SyncState, UploadCheckpoint,
    VaultSettings, VersionExtent, VersionId,
};
use tm_crypto::MasterKeys;

use crate::{Database, LocalSyncEntry, PackCompactionMove, ROOT_NODE_ID};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDb {
    dir: PathBuf,
    path: PathBuf,
}

impl TempDb {
    fn new(name: &str) -> Self {
        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "telemount-db-test-{name}-{}-{n}",
            std::process::id()
        ));
        let path = dir.join("telemount.db");
        Self { dir, path }
    }

    fn open(&self) -> Database {
        Database::open(&self.path).expect("open db")
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn make_blob(kind: BlobKind, tg_msg_id: i64, cipher_size: u64, created_at: i64) -> Blob {
    Blob {
        blob_id: BlobId::new(),
        kind,
        tg_msg_id,
        tg_file_id: tg_msg_id * 10,
        tg_access_hash: tg_msg_id * 100,
        tg_dc_id: 5,
        tg_file_ref: vec![1, 2, 3],
        cipher_size,
        created_at,
    }
}

fn make_account(role: AccountRole, label: &str, channel_id: i64) -> AccountRecord {
    AccountRecord {
        account_id: AccountId::new(),
        role,
        label: label.into(),
        phone_hint: Some("+84***123".into()),
        api_id: 12345,
        dpapi_api_hash: vec![0xAA, 0xBB],
        dpapi_session: vec![0xCC, 0xDD],
        channel_id,
        channel_access_hash: 999,
        channel_title: format!("{label} Channel"),
        enabled: true,
        created_at: 1000,
    }
}

#[test]
fn open_configures_wal_and_is_idempotent() {
    let tmp = TempDb::new("wal");
    let db = tmp.open();
    {
        let conn = db.lock().unwrap();
        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
        let fk: i64 = conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0)).unwrap();
        let ts: i64 = conn.query_row("PRAGMA temp_store", [], |r| r.get(0)).unwrap();
        let busy: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0)).unwrap();
        assert_eq!(mode.to_lowercase(), "wal");
        assert_eq!(fk, 1);
        assert_eq!(ts, 2); // MEMORY
        assert_eq!(busy, 10000);
    }
    let root = db.get_root().unwrap();
    assert_eq!(root.node_id, ROOT_NODE_ID);
    assert!(root.parent_id.is_none());
    assert!(root.is_dir);
    assert_eq!(root.name, "");
    drop(db);

    // Re-opening must succeed idempotently.
    let db2 = tmp.open();
    assert_eq!(db2.get_root().unwrap().node_id, ROOT_NODE_ID);
    db2.wal_checkpoint().unwrap();
}

#[test]
fn paths_folders_move_trash_restore_and_search() {
    let tmp = TempDb::new("catalog");
    let db = tmp.open();
    let dev = DeviceId::new();

    let docs = db.ensure_dir_path("/Docs/Projects", 100, 1).unwrap();
    assert_eq!(db.get_node_path(docs.node_id).unwrap(), "/Docs/Projects");

    // Case-insensitive resolution.
    assert_eq!(
        db.resolve_path(r"docs\projects").unwrap().unwrap().node_id,
        docs.node_id
    );

    let blob = make_blob(BlobKind::Pack, 10, 1024, 100);
    let ext = VersionExtent {
        version_id: VersionId::nil(),
        seq: 0,
        blob_id: blob.blob_id,
        blob_offset: 0,
        cipher_len: 1024,
        plain_len: 900,
    };
    let (file, v1) = db
        .upsert_file_version(
            None,
            docs.node_id,
            "Report.pdf",
            [0x11; 32],
            900,
            100,
            dev,
            100,
            2,
            std::slice::from_ref(&blob),
            &[ext],
        )
        .unwrap();
    assert_eq!(
        db.resolve_path("/DOCS/projects/report.pdf")
            .unwrap()
            .unwrap()
            .node_id,
        file.node_id
    );
    assert_eq!(file.current_version_id, Some(v1.version_id));
    assert_eq!(db.get_version_extents(v1.version_id).unwrap().len(), 1);

    // Duplicate dir creation (case-insensitive) fails.
    let docs_parent = db.resolve_path_required("/Docs").unwrap();
    assert!(db.mkdir(docs_parent.node_id, "projects", 101, 3).is_err());

    // Move & rename O(1).
    let archive = db.mkdir(ROOT_NODE_ID, "Archive", 102, 4).unwrap();
    let moved = db
        .rename_or_move_node(file.node_id, archive.node_id, "Final.pdf", 103, 5)
        .unwrap();
    assert_eq!(db.get_node_path(moved.node_id).unwrap(), "/Archive/Final.pdf");

    // Prevent moving dir into itself / descendant.
    assert!(
        db.rename_or_move_node(docs_parent.node_id, docs.node_id, "Projects", 104, 6)
            .is_err()
    );

    // Search active.
    assert_eq!(db.search_nodes("final", false, 10).unwrap().len(), 1);
    assert_eq!(db.list_children(archive.node_id).unwrap().len(), 1);

    // Soft-delete -> Trash preserves original path.
    db.soft_delete_node(moved.node_id, 200, 7).unwrap();
    assert!(db.resolve_path("/Archive/Final.pdf").unwrap().is_none());
    let trash = db.list_trash().unwrap();
    assert_eq!(trash.len(), 1);
    assert_eq!(db.get_node_path(moved.node_id).unwrap(), "/Archive/Final.pdf");
    assert_eq!(db.search_nodes("final", false, 10).unwrap().len(), 0);
    assert_eq!(db.search_nodes("final", true, 10).unwrap().len(), 1);

    // Restore from Trash.
    let restored = db.restore_node(moved.node_id, None, None, 210, 8).unwrap();
    assert!(!restored.is_trashed());
    assert_eq!(db.resolve_path("/Archive/Final.pdf").unwrap().unwrap().node_id, moved.node_id);

    // Empty trash after trashing again.
    db.soft_delete_node(moved.node_id, 220, 9).unwrap();
    assert_eq!(db.empty_trash().unwrap(), 1);
    assert!(db.get_node(moved.node_id).unwrap().is_none());
}

#[test]
fn version_history_restore_prune_and_dedup() {
    let tmp = TempDb::new("versions");
    let db = tmp.open();
    let dev = DeviceId::new();

    let b1 = make_blob(BlobKind::Pack, 100, 500, 100);
    let b2 = make_blob(BlobKind::Pack, 101, 600, 200);
    let b3 = make_blob(BlobKind::Pack, 102, 700, 300);

    let (file, v1) = db
        .upsert_file_version(
            None,
            ROOT_NODE_ID,
            "notes.txt",
            [0x01; 32],
            400,
            100,
            dev,
            1_000_000,
            1,
            std::slice::from_ref(&b1),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: b1.blob_id,
                blob_offset: 0,
                cipher_len: 500,
                plain_len: 400,
            }],
        )
        .unwrap();

    // Dedup lookup finds live v1 by content_hash.
    let dedup = db.find_dedup_by_hash(&[0x01; 32]).unwrap().unwrap();
    assert_eq!(dedup.version_id, v1.version_id);
    assert_eq!(dedup.extents[0].blob_id, b1.blob_id);

    // Staging blob not in pending_packs must NOT be returned as live dedup match.
    let staged = make_blob(BlobKind::Part, 0, 500, 200);
    db.upsert_file_version(
        None,
        ROOT_NODE_ID,
        "staged.bin",
        [0x99; 32],
        400,
        200,
        dev,
        2_000_000,
        2,
        std::slice::from_ref(&staged),
        &[VersionExtent {
            version_id: VersionId::nil(),
            seq: 0,
            blob_id: staged.blob_id,
            blob_offset: 0,
            cipher_len: 500,
            plain_len: 400,
        }],
    )
    .unwrap();
    assert!(db.find_dedup_by_hash(&[0x99; 32]).unwrap().is_none());
    db.upsert_pending_pack(&PendingPack {
        blob_id: staged.blob_id,
        local_path: PathBuf::from(r"D:\TeleMountData\packs\pack-1.bin"),
        bytes_written: 500,
        entry_count: 1,
        sealed: false,
        created_at: 200,
        last_append_at: 200,
    })
    .unwrap();
    assert!(db.find_dedup_by_hash(&[0x99; 32]).unwrap().is_some());

    // Add v2 and v3 to notes.txt.
    let (_, v2) = db
        .upsert_file_version(
            Some(file.node_id),
            ROOT_NODE_ID,
            "notes.txt",
            [0x02; 32],
            500,
            200,
            dev,
            2_000_000,
            3,
            std::slice::from_ref(&b2),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: b2.blob_id,
                blob_offset: 0,
                cipher_len: 600,
                plain_len: 500,
            }],
        )
        .unwrap();
    let day = 86_400_000i64;
    let (_, v3) = db
        .upsert_file_version(
            Some(file.node_id),
            ROOT_NODE_ID,
            "notes.txt",
            [0x03; 32],
            600,
            300,
            dev,
            40 * day,
            4,
            std::slice::from_ref(&b3),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: b3.blob_id,
                blob_offset: 0,
                cipher_len: 700,
                plain_len: 600,
            }],
        )
        .unwrap();
    assert_eq!(db.list_versions(file.node_id).unwrap().len(), 3);

    // Restore v1 pointer swap.
    let swapped = db.restore_version(file.node_id, v1.version_id, 40 * day + 1, 5).unwrap();
    assert_eq!(swapped.current_version_id, Some(v1.version_id));

    // Prune keeping max_versions=2 & retention_days=30: v1 (current!) MUST survive, v2 pruned!
    let pruned = db.prune_versions(2, 30, 41 * day).unwrap();
    assert!(pruned.contains(&v2.version_id));
    assert!(!pruned.contains(&v1.version_id));
    assert!(db.get_version(v3.version_id).unwrap().is_some());
    assert!(db.get_node(file.node_id).unwrap().unwrap().current_version_id == Some(v1.version_id));
}

#[test]
fn pack_accounting_compaction_orphan_gc_and_replica_promotion() {
    let tmp = TempDb::new("blobs-replicas");
    let db = tmp.open();
    let dev = DeviceId::new();

    let primary = make_account(AccountRole::Primary, "Primary", -1001);
    let backup = make_account(AccountRole::Backup, "Backup", -2002);
    db.upsert_account(&primary).unwrap();
    db.upsert_account(&backup).unwrap();

    // Pack blob with 1000 cipher bytes holding two 400-byte entries + 200 bytes dead.
    let old_pack = make_blob(BlobKind::Pack, 50, 1000, 100);
    let (f1, _) = db
        .upsert_file_version(
            None,
            ROOT_NODE_ID,
            "a.bin",
            [0x10; 32],
            350,
            100,
            dev,
            100,
            1,
            std::slice::from_ref(&old_pack),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: old_pack.blob_id,
                blob_offset: 0,
                cipher_len: 400,
                plain_len: 350,
            }],
        )
        .unwrap();
    // Deduped file pointing to the exact same extent offset (must not double-count live bytes!).
    db.upsert_file_version(
        None,
        ROOT_NODE_ID,
        "a-copy.bin",
        [0x10; 32],
        350,
        100,
        dev,
        101,
        2,
        &[],
        &[VersionExtent {
            version_id: VersionId::nil(),
            seq: 0,
            blob_id: old_pack.blob_id,
            blob_offset: 0,
            cipher_len: 400,
            plain_len: 350,
        }],
    )
    .unwrap();
    let (f2, _) = db
        .upsert_file_version(
            None,
            ROOT_NODE_ID,
            "b.bin",
            [0x20; 32],
            350,
            100,
            dev,
            102,
            3,
            &[],
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: old_pack.blob_id,
                blob_offset: 400,
                cipher_len: 400,
                plain_len: 350,
            }],
        )
        .unwrap();

    // Replica tracking before compaction.
    assert_eq!(db.find_missing_replicas(backup.account_id, 10).unwrap().len(), 1);
    db.upsert_blob_replica(&BlobReplica {
        account_id: backup.account_id,
        blob_id: old_pack.blob_id,
        replica_msg_id: 500,
        tg_file_id: 5000,
        tg_access_hash: 6000,
        tg_dc_id: 4,
        tg_file_ref: vec![9, 9],
    })
    .unwrap();
    assert_eq!(db.count_account_replicas(backup.account_id).unwrap().replicated_blobs, 1);

    let acc0 = db.pack_accounting(old_pack.blob_id).unwrap().unwrap();
    assert_eq!(acc0.live_bytes, 800);
    assert_eq!(acc0.dead_bytes, 200);

    // Delete f2 so dead ratio jumps to 60% (>= 40%).
    db.hard_delete_node(f2.node_id).unwrap();
    let candidates = db.list_pack_accounting(0.40).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].live_bytes, 400);
    assert_eq!(candidates[0].dead_bytes, 600);

    // Compact live slice to new pack blob in 1 transaction.
    let new_pack = make_blob(BlobKind::Pack, 60, 400, 200);
    let moved = db
        .relocate_pack_extents(
            old_pack.blob_id,
            &new_pack,
            &[PackCompactionMove {
                old_blob_offset: 0,
                new_blob_offset: 0,
                new_cipher_len: 400,
            }],
        )
        .unwrap();
    assert_eq!(moved, 2); // both a.bin and deduped a-copy.bin relocated!

    // old_pack is now orphaned -> purge queues delete for BOTH primary & backup channel messages!
    assert_eq!(db.find_orphan_blobs().unwrap().len(), 1);
    let purge = db.purge_orphan_blobs_and_enqueue_deletes(300).unwrap();
    assert_eq!(purge.deleted_blobs, 1);
    assert_eq!(purge.queued_tg_deletes, 2);
    let deletes = db.list_pending_tg_deletes(10).unwrap();
    assert_eq!(deletes.len(), 2);
    db.record_tg_delete_retry(deletes[0].id, "timeout").unwrap();
    db.remove_pending_tg_delete(deletes[0].id).unwrap();
    assert_eq!(db.list_pending_tg_deletes(10).unwrap().len(), 1);

    // Replicate new_pack to backup, then promote backup -> primary!
    db.upsert_blob_replica(&BlobReplica {
        account_id: backup.account_id,
        blob_id: new_pack.blob_id,
        replica_msg_id: 777,
        tg_file_id: 7770,
        tg_access_hash: 8880,
        tg_dc_id: 2,
        tg_file_ref: vec![7, 7],
    })
    .unwrap();
    let report = db.promote_backup_to_primary(backup.account_id).unwrap();
    assert_eq!(report.promoted_account_id, backup.account_id);
    assert_eq!(report.demoted_account_id, Some(primary.account_id));
    assert_eq!(report.swapped_blobs, 1);

    assert_eq!(db.get_primary_account().unwrap().unwrap().account_id, backup.account_id);
    let swapped_blob = db.get_blob(new_pack.blob_id).unwrap().unwrap();
    assert_eq!(swapped_blob.tg_msg_id, 777);
    assert_eq!(swapped_blob.tg_dc_id, 2);
    let demoted_rep = db
        .get_blob_replica(primary.account_id, new_pack.blob_id)
        .unwrap()
        .unwrap();
    assert_eq!(demoted_rep.replica_msg_id, 60);
    assert!(db.get_node(f1.node_id).unwrap().is_some());
}

#[test]
fn snapshot_export_import_replaces_catalog_and_preserves_all_local_tables() {
    let tmp_src = TempDb::new("snap-src");
    let src = tmp_src.open();
    let salt = [0x33u8; 16];
    let pass = "strong-vault-passphrase";
    let keys = MasterKeys::derive(pass, &salt).unwrap();
    let dev = DeviceId::new();

    let dir = src.mkdir(ROOT_NODE_ID, "Photos", 10, 1).unwrap();
    let blob = make_blob(BlobKind::Part, 42, 2048, 10);
    let (file, _) = src
        .upsert_file_version(
            None,
            dir.node_id,
            "cat.jpg",
            [0x55; 32],
            2000,
            10,
            dev,
            10,
            2,
            std::slice::from_ref(&blob),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: blob.blob_id,
                blob_offset: 0,
                cipher_len: 2048,
                plain_len: 2000,
            }],
        )
        .unwrap();
    let src_settings = VaultSettings {
        max_versions: 25,
        trash_retention_days: 60,
        ..VaultSettings::default()
    };
    src.save_vault_settings(&src_settings).unwrap();

    // Put local-only state in source DB to ensure it is NOT exported.
    let src_acc = make_account(AccountRole::Primary, "SourceAcc", -100);
    src.upsert_account(&src_acc).unwrap();
    src.save_local_config(&LocalConfig {
        sync_root: PathBuf::from(r"D:\SrcRoot"),
        language: Language::Vi,
        ..LocalConfig::default()
    })
    .unwrap();

    let snapshot_bytes = src.export_catalog_snapshot(999, &keys, &salt).unwrap();

    // Prepare destination DB with ALL 11 local-only tables populated.
    let tmp_dst = TempDb::new("snap-dst");
    let dst = tmp_dst.open();

    let local_acc = make_account(AccountRole::Primary, "DestAcc", -200);
    dst.upsert_account(&local_acc).unwrap();
    dst.save_local_config(&LocalConfig {
        sync_root: PathBuf::from(r"E:\DestRoot"),
        language: Language::En,
        ..LocalConfig::default()
    })
    .unwrap();
    let tracked_node_id = NodeId::new();
    dst.upsert_local_node_state(&LocalNodeState {
        node_id: tracked_node_id,
        sync_state: SyncState::Dirty,
        hydrated_bytes: 4096,
        pinned: true,
        last_access_ns: 123,
        retry_count: 1,
        last_error: Some("retry".into()),
    })
    .unwrap();
    dst.upsert_upload_checkpoint(&UploadCheckpoint {
        node_id: tracked_node_id,
        content_hash: [0x77; 32],
        part_index: 0,
        blob_id: BlobId::new(),
        tg_msg_id: 321,
        plain_len: 1024,
        cipher_len: 1072,
        updated_at: 500,
    })
    .unwrap();
    let pack_id = BlobId::new();
    dst.upsert_pending_pack(&PendingPack {
        blob_id: pack_id,
        local_path: PathBuf::from(r"E:\Data\packs\p.bin"),
        bytes_written: 128,
        entry_count: 1,
        sealed: false,
        created_at: 500,
        last_append_at: 501,
    })
    .unwrap();
    let outbox_seq = dst
        .enqueue_sync_op(&SyncOp::HardDelete { node_id: tracked_node_id, lamport_clock: 1 }, 500)
        .unwrap();
    dst.record_sync_applied(111, "tm2-op-1.bin", dev, 1, 500).unwrap();
    let conflict_id = ConflictId::new();
    dst.upsert_sync_conflict(&SyncConflict {
        conflict_id,
        node_id: tracked_node_id,
        file_name: "c.txt".into(),
        local_version_id: VersionId::new(),
        remote_version_id: VersionId::new(),
        remote_device_name: "PC-B".into(),
        conflict_copy_node_id: None,
        detected_at: 500,
        resolution: ConflictResolution::Unresolved,
    })
    .unwrap();
    let pair_id = SyncPairId::new();
    dst.upsert_local_sync_pair(&SyncFolderPair {
        pair_id,
        label: "Docs".into(),
        local_path: PathBuf::from(r"C:\Users\Huy\Documents"),
        remote_root_node_id: ROOT_NODE_ID,
        remote_display_path: "/Computers/MyPC/Documents".into(),
        mode: SyncFolderMode::BackupOneWay,
        ignore_patterns: vec!["*.tmp".into()],
        enabled: true,
        last_scan_at: Some(500),
        last_error: None,
    })
    .unwrap();
    dst.upsert_local_sync_entry(&LocalSyncEntry {
        pair_id,
        rel_path: "a.docx".into(),
        node_id: Some(tracked_node_id),
        size: 100,
        mtime: 500,
        remote_size: 100,
        remote_mtime_ms: 490,
        content_hash: Some([0x88; 32]),
        synced_at: 500,
    })
    .unwrap();
    dst.enqueue_tg_delete(local_acc.account_id, local_acc.channel_id, 888, 500)
        .unwrap();

    // Seed a stale catalog node that should disappear after snapshot import.
    dst.mkdir(ROOT_NODE_ID, "StaleFolder", 1, 1).unwrap();

    // Import snapshot using passphrase alone!
    let imported = dst.import_catalog_snapshot(&snapshot_bytes, pass).unwrap();
    assert_eq!(imported.watermark_msg_id, 999);
    assert_eq!(imported.vault_salt, salt);
    assert_eq!(imported.master_keys.master_key(), keys.master_key());
    assert_eq!(imported.nodes_imported, 3); // root + Photos + cat.jpg

    // Catalog tables replaced cleanly.
    assert!(dst.resolve_path("/StaleFolder").unwrap().is_none());
    assert_eq!(
        dst.resolve_path("/Photos/cat.jpg").unwrap().unwrap().node_id,
        file.node_id
    );
    assert_eq!(dst.load_vault_settings().unwrap().max_versions, 25);

    // ALL 11 local-only tables preserved identically!
    assert_eq!(dst.get_primary_account().unwrap().unwrap().account_id, local_acc.account_id);
    assert_eq!(dst.load_local_config().unwrap().unwrap().sync_root, PathBuf::from(r"E:\DestRoot"));
    assert!(dst.get_local_node_state(tracked_node_id).unwrap().unwrap().pinned);
    assert_eq!(dst.list_upload_checkpoints(tracked_node_id, &[0x77; 32]).unwrap().len(), 1);
    assert!(dst.get_pending_pack(pack_id).unwrap().is_some());
    assert_eq!(dst.list_pending_outbox(10).unwrap()[0].seq, outbox_seq);
    assert!(dst.is_sync_applied(111).unwrap());
    assert_eq!(dst.list_sync_conflicts(true).unwrap()[0].conflict_id, conflict_id);
    assert!(dst.get_local_sync_pair(pair_id).unwrap().is_some());
    let entry = dst.get_local_sync_entry(pair_id, "a.docx").unwrap().unwrap();
    assert_eq!(entry.remote_size, 100);
    assert_eq!(entry.remote_mtime_ms, 490);
    assert_eq!(dst.list_pending_tg_deletes(10).unwrap().len(), 1);

    // Wrong passphrase leaves destination completely untouched!
    assert!(dst.import_catalog_snapshot(&snapshot_bytes, "wrong-pass").is_err());
    assert!(dst.resolve_path("/Photos/cat.jpg").unwrap().is_some());
}

#[test]
fn lru_candidates_outbox_conflicts_and_vault_stats() {
    let tmp = TempDb::new("local-misc");
    let db = tmp.open();
    let dev = DeviceId::new();
    let make_file = |name: &str| {
        db.upsert_file_version(None, ROOT_NODE_ID, name, [0x01; 32], 100, 10, dev, 10, 1, &[], &[])
            .unwrap()
            .0
            .node_id
    };
    let n1 = make_file("f1.bin");
    let n2 = make_file("f2.bin");
    let n3 = make_file("f3.bin");
    let n4 = make_file("f4.bin");
    let trashed = make_file("trashed.bin");
    let dir_id = db.mkdir(ROOT_NODE_ID, "Folder", 10, 1).unwrap().node_id;
    let orphan_id = NodeId::new();
    db.soft_delete_node(trashed, 20, 2).unwrap();

    db.record_node_hydration(n1, 500, 300).unwrap();
    db.record_node_hydration(n2, 400, 100).unwrap(); // oldest -> first candidate
    db.record_node_hydration(n3, 900, 50).unwrap();
    db.set_node_pinned(n3, true).unwrap(); // pinned -> excluded
    db.record_node_hydration(n4, 700, 10).unwrap();
    db.set_node_sync_state(n4, SyncState::Dirty, None).unwrap(); // dirty -> excluded
    // Trashed, directory, and orphaned local_node_state rows MUST be ignored by LRU & stats.
    db.record_node_hydration(trashed, 1234, 1).unwrap();
    db.record_node_hydration(dir_id, 5678, 2).unwrap();
    db.record_node_hydration(orphan_id, 9999, 3).unwrap();
    db.set_node_pinned(orphan_id, true).unwrap();

    let lru = db.list_lru_eviction_candidates(10).unwrap();
    assert_eq!(lru.len(), 2);
    assert_eq!(lru[0].node_id, n2);
    assert_eq!(lru[1].node_id, n1);

    let s1 = db.enqueue_sync_op(&SyncOp::HardDelete { node_id: n1, lamport_clock: 1 }, 10).unwrap();
    let s2 = db.enqueue_sync_op(&SyncOp::HardDelete { node_id: n2, lamport_clock: 2 }, 20).unwrap();
    assert_eq!(db.list_pending_outbox(10).unwrap().len(), 2);
    assert_eq!(db.mark_outbox_flushed(s1, 555).unwrap(), 1);
    assert_eq!(db.list_pending_outbox(10).unwrap()[0].seq, s2);
    assert_eq!(db.delete_flushed_outbox().unwrap(), 1);

    let cid = ConflictId::new();
    db.upsert_sync_conflict(&SyncConflict {
        conflict_id: cid,
        node_id: n1,
        file_name: "doc.docx".into(),
        local_version_id: VersionId::new(),
        remote_version_id: VersionId::new(),
        remote_device_name: "Laptop".into(),
        conflict_copy_node_id: None,
        detected_at: 99,
        resolution: ConflictResolution::Unresolved,
    })
    .unwrap();
    assert_eq!(db.vault_stats().unwrap().unresolved_conflicts, 1);
    db.resolve_sync_conflict(cid, ConflictResolution::KeptBoth).unwrap();
    assert_eq!(db.list_sync_conflicts(true).unwrap().len(), 0);
    assert_eq!(db.list_sync_conflicts(false).unwrap().len(), 1);

    assert_eq!(db.next_lamport_clock().unwrap(), 1);
    assert_eq!(db.next_lamport_clock().unwrap(), 2);
    db.save_watermark_msg_id(777).unwrap();
    assert_eq!(db.load_watermark_msg_id().unwrap(), 777);

    let stats = db.vault_stats().unwrap();
    assert_eq!(stats.pending_outbox_ops, 1);
    assert_eq!(stats.pinned_files, 1);
    assert_eq!(stats.pinned_bytes, 900);
    assert_eq!(stats.cached_files, 3);
    assert_eq!(stats.hydrated_unpinned_bytes, 1600);
}

#[test]
fn remaining_repository_methods_and_snapshot_with_keys() {
    let tmp = TempDb::new("coverage");
    let db = tmp.open();
    let dev = DeviceId::new();
    let salt = [0x66u8; 16];
    let keys = MasterKeys::from_master_key([0x67; 32]);

    // Staged blob -> mark uploaded -> update file ref.
    let staged = make_blob(BlobKind::Part, 0, 2048, 100);
    db.upsert_blob(&staged).unwrap();
    db.mark_blob_uploaded(staged.blob_id, 42, 420, 4200, 3, &[1, 2], 2048)
        .unwrap();
    db.update_blob_file_ref(staged.blob_id, &[3, 4, 5]).unwrap();
    let loaded = db.get_blob(staged.blob_id).unwrap().unwrap();
    assert_eq!(loaded.tg_msg_id, 42);
    assert_eq!(loaded.tg_dc_id, 3);
    assert_eq!(loaded.tg_file_ref, vec![3, 4, 5]);

    // Replica list & delete.
    let acc = make_account(AccountRole::Backup, "B", -999);
    db.upsert_account(&acc).unwrap();
    db.upsert_blob_replica(&BlobReplica {
        account_id: acc.account_id,
        blob_id: staged.blob_id,
        replica_msg_id: 99,
        tg_file_id: 1,
        tg_access_hash: 2,
        tg_dc_id: 3,
        tg_file_ref: vec![9],
    })
    .unwrap();
    assert_eq!(db.list_blob_replicas(staged.blob_id).unwrap().len(), 1);
    db.delete_blob_replica(acc.account_id, staged.blob_id).unwrap();
    assert!(db.list_blob_replicas(staged.blob_id).unwrap().is_empty());
    db.delete_account(acc.account_id).unwrap();
    assert!(db.get_account(acc.account_id).unwrap().is_none());

    // Local node state list & delete, local KV delete.
    let n = NodeId::new();
    db.set_node_sync_state(n, SyncState::Error, Some("boom")).unwrap();
    assert_eq!(db.list_nodes_by_sync_state(SyncState::Error).unwrap().len(), 1);
    db.delete_local_node_state(n).unwrap();
    assert!(db.get_local_node_state(n).unwrap().is_none());
    db.set_local_kv("temp", "val").unwrap();
    assert_eq!(db.get_local_kv("temp").unwrap().as_deref(), Some("val"));
    db.delete_local_kv("temp").unwrap();
    assert!(db.get_local_kv("temp").unwrap().is_none());

    // Pending pack seal & delete, checkpoint clear.
    let pid = BlobId::new();
    db.upsert_pending_pack(&PendingPack {
        blob_id: pid,
        local_path: PathBuf::from(r"D:\Data\packs\p.bin"),
        bytes_written: 100,
        entry_count: 1,
        sealed: false,
        created_at: 10,
        last_append_at: 10,
    })
    .unwrap();
    db.seal_pending_pack(pid).unwrap();
    assert!(db.list_pending_packs().unwrap()[0].sealed);
    db.delete_pending_pack(pid).unwrap();
    assert!(db.list_pending_packs().unwrap().is_empty());

    db.upsert_upload_checkpoint(&UploadCheckpoint {
        node_id: n,
        content_hash: [0xAB; 32],
        part_index: 0,
        blob_id: staged.blob_id,
        tg_msg_id: 42,
        plain_len: 100,
        cipher_len: 148,
        updated_at: 10,
    })
    .unwrap();
    db.clear_upload_checkpoints(n, &[0xAB; 32]).unwrap();
    assert!(db.list_upload_checkpoints(n, &[0xAB; 32]).unwrap().is_empty());

    // sync_applied list.
    db.record_sync_applied(12, "tm2-op-12.bin", dev, 3, 500).unwrap();
    assert_eq!(db.list_sync_applied(10).unwrap().len(), 1);

    // Local sync pair/entry list & delete.
    let pair_id = SyncPairId::new();
    db.upsert_local_sync_pair(&SyncFolderPair {
        pair_id,
        label: "Work".into(),
        local_path: PathBuf::from(r"C:\Work"),
        remote_root_node_id: ROOT_NODE_ID,
        remote_display_path: "/Computers/PC/Work".into(),
        mode: SyncFolderMode::Bidirectional,
        ignore_patterns: vec![],
        enabled: true,
        last_scan_at: None,
        last_error: None,
    })
    .unwrap();
    db.upsert_local_sync_entry(&LocalSyncEntry {
        pair_id,
        rel_path: "f.txt".into(),
        node_id: Some(n),
        size: 10,
        mtime: 10,
        remote_size: 10,
        remote_mtime_ms: 10,
        content_hash: None,
        synced_at: 10,
    })
    .unwrap();
    assert_eq!(db.list_local_sync_pairs().unwrap().len(), 1);
    assert_eq!(db.list_local_sync_entries(pair_id).unwrap().len(), 1);
    db.delete_local_sync_entry(pair_id, "f.txt").unwrap();
    assert!(db.list_local_sync_entries(pair_id).unwrap().is_empty());
    db.delete_local_sync_pair(pair_id).unwrap();
    assert!(db.list_local_sync_pairs().unwrap().is_empty());

    // Snapshot import with already-derived keys.
    let snap = db.export_catalog_snapshot(321, &keys, &salt).unwrap();
    let dst = Database::open_in_memory().unwrap();
    let rep = dst.import_catalog_snapshot_with_keys(&snap, &keys).unwrap();
    assert_eq!(rep.watermark_msg_id, 321);
    assert_eq!(rep.blobs_imported, 1);
}

#[test]
fn blob_never_downgrades_and_rejects_pending_tg_delete_resurrection() {
    let tmp = TempDb::new("blob-hardening");
    let db = tmp.open();
    let dev = DeviceId::new();
    let primary = make_account(AccountRole::Primary, "P", -1001);
    db.upsert_account(&primary).unwrap();

    // Staged blob keeps MAX(cipher_size) and never shrinks.
    let mut staged = make_blob(BlobKind::Pack, 0, 2000, 100);
    db.upsert_blob(&staged).unwrap();
    staged.cipher_size = 500;
    db.upsert_blob(&staged).unwrap();
    assert_eq!(db.get_blob(staged.blob_id).unwrap().unwrap().cipher_size, 2000);

    // Commit atomically via commit_uploaded_pack.
    db.upsert_pending_pack(&PendingPack {
        blob_id: staged.blob_id,
        local_path: PathBuf::from(r"D:\packs\p1.bin"),
        bytes_written: 2000,
        entry_count: 1,
        sealed: true,
        created_at: 100,
        last_append_at: 100,
    })
    .unwrap();
    let committed = db
        .commit_uploaded_pack(staged.blob_id, 77, 770, 7700, 5, &[4, 5], 2048)
        .unwrap();
    assert_eq!(committed.tg_msg_id, 77);
    assert!(db.get_pending_pack(staged.blob_id).unwrap().is_none());

    // Re-upserting a stale staged copy (tg_msg_id == 0) MUST NOT downgrade committed blob.
    let stale_copy = Blob {
        blob_id: staged.blob_id,
        kind: BlobKind::Pack,
        tg_msg_id: 0,
        tg_file_id: 0,
        tg_access_hash: 0,
        tg_dc_id: 0,
        tg_file_ref: Vec::new(),
        cipher_size: 123,
        created_at: 100,
    };
    db.upsert_blob(&stale_copy).unwrap();
    let after = db.get_blob(staged.blob_id).unwrap().unwrap();
    assert_eq!(after.tg_msg_id, 77);
    assert_eq!(after.tg_file_id, 770);
    assert_eq!(after.tg_file_ref, vec![4, 5]);
    assert_eq!(after.cipher_size, 2048);

    // Enqueue tg_msg_id 77 for deletion: re-inserting or referencing it in upsert_file_version MUST fail!
    db.enqueue_tg_delete(primary.account_id, primary.channel_id, 77, 200)
        .unwrap();
    let err = db.upsert_blob(&after).unwrap_err();
    assert_eq!(err.error_code(), "conflict");
    let err = db
        .upsert_file_version(
            None,
            ROOT_NODE_ID,
            "resurrect.bin",
            [0xAB; 32],
            100,
            200,
            dev,
            200,
            1,
            &[],
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: staged.blob_id,
                blob_offset: 0,
                cipher_len: 100,
                plain_len: 100,
            }],
        )
        .unwrap_err();
    assert_eq!(err.error_code(), "conflict");

    // Atomic part + checkpoint commit.
    let part = make_blob(BlobKind::Part, 88, 512, 300);
    let node_id = NodeId::new();
    db.commit_part_and_checkpoint(
        &part,
        &UploadCheckpoint {
            node_id,
            content_hash: [0xCD; 32],
            part_index: 0,
            blob_id: part.blob_id,
            tg_msg_id: 88,
            plain_len: 464,
            cipher_len: 512,
            updated_at: 300,
        },
    )
    .unwrap();
    assert!(db.get_blob(part.blob_id).unwrap().is_some());
    assert_eq!(db.list_upload_checkpoints(node_id, &[0xCD; 32]).unwrap().len(), 1);
}

#[test]
fn orphan_gc_skips_uploaded_blobs_without_primary_account() {
    let tmp = TempDb::new("orphan-no-primary");
    let db = tmp.open();
    let uploaded = make_blob(BlobKind::Part, 55, 1024, 100);
    let staged = make_blob(BlobKind::Pack, 0, 256, 100);
    db.upsert_blob(&uploaded).unwrap();
    db.upsert_blob(&staged).unwrap();

    let purge = db.purge_orphan_blobs_and_enqueue_deletes(200).unwrap();
    assert_eq!(purge.deleted_blobs, 1); // only staged blob deleted
    assert!(db.get_blob(uploaded.blob_id).unwrap().is_some());
    assert!(db.get_blob(staged.blob_id).unwrap().is_none());
}

#[test]
fn trashed_ancestor_blocks_children_search_and_restores_to_root() {
    let tmp = TempDb::new("trashed-ancestor");
    let db = tmp.open();
    let dev = DeviceId::new();

    let work = db.mkdir(ROOT_NODE_ID, "Work", 10, 1).unwrap();
    let reports = db.mkdir(work.node_id, "Reports", 11, 2).unwrap();
    let (pdf, _) = db
        .upsert_file_version(None, reports.node_id, "Q1.pdf", [0x11; 32], 10, 12, dev, 12, 3, &[], &[])
        .unwrap();

    // Trash /Work (Reports and Q1.pdf still have deleted_at IS NULL).
    db.soft_delete_node(work.node_id, 20, 4).unwrap();

    // Active ops under /Work/Reports MUST fail.
    assert!(db.mkdir(reports.node_id, "Sub", 21, 5).is_err());
    // Active search MUST NOT return Q1.pdf or Reports.
    assert!(db.search_nodes("Q1", false, 10).unwrap().is_empty());
    assert!(db.search_nodes("Reports", false, 10).unwrap().is_empty());
    // Including trashed still finds them.
    assert_eq!(db.search_nodes("Q1", true, 10).unwrap().len(), 1);

    // Trash Q1.pdf then restore without override -> grandparent /Work is trashed so falls back to root!
    db.soft_delete_node(pdf.node_id, 22, 6).unwrap();
    let restored = db.restore_node(pdf.node_id, None, None, 23, 7).unwrap();
    assert_eq!(restored.parent_id, Some(ROOT_NODE_ID));
    assert!(db.resolve_path("/Q1.pdf").unwrap().is_some());

    // Cycle guards on restore_node(override_parent_id) and apply_remote_create_dir.
    let a = db.mkdir(ROOT_NODE_ID, "A", 30, 8).unwrap();
    let b = db.mkdir(a.node_id, "B", 31, 9).unwrap();
    db.soft_delete_node(a.node_id, 32, 10).unwrap();
    let err = db.restore_node(a.node_id, Some(b.node_id), None, 33, 11).unwrap_err();
    // b's ancestor a is trashed, so ensure_active_dir_conn rejects it cleanly.
    assert!(matches!(err.error_code(), "invalid_input" | "loop_detected"));

    let mut moved_a = a.clone();
    moved_a.parent_id = Some(b.node_id);
    moved_a.lamport_clock = 99;
    let err = db.apply_remote_create_dir(&moved_a).unwrap_err();
    assert_eq!(err.error_code(), "loop_detected");

    // Pre-existing DB cycle MUST NOT deadlock rename_or_move_node.
    let c = db.mkdir(ROOT_NODE_ID, "C", 40, 12).unwrap();
    let d = db.mkdir(c.node_id, "D", 41, 13).unwrap();
    {
        let conn = db.lock().unwrap();
        conn.execute(
            "UPDATE nodes SET parent_id = ?2 WHERE node_id = ?1",
            rusqlite::params![c.node_id.to_hyphenated(), d.node_id.to_hyphenated()],
        )
        .unwrap();
    }
    let e = db.mkdir(ROOT_NODE_ID, "E", 42, 14).unwrap();
    let err = db.rename_or_move_node(e.node_id, d.node_id, "E", 43, 15).unwrap_err();
    assert_eq!(err.error_code(), "loop_detected");
}

#[test]
fn windows_name_validation_and_unicode_ci_remote_conflicts() {
    let tmp = TempDb::new("names-unicode");
    let db = tmp.open();
    let dev = DeviceId::new();

    for bad in ["CON", "nul.txt", "bad:name", "trail.", "trail "] {
        assert_eq!(
            db.mkdir(ROOT_NODE_ID, bad, 10, 1).unwrap_err().error_code(),
            "invalid_path"
        );
    }

    // Unicode case-variant collision in apply_remote_create_dir and apply_remote_file_version.
    let d1 = tm_core::Node {
        node_id: NodeId::new(),
        parent_id: Some(ROOT_NODE_ID),
        name: "Tài_Liệu".into(),
        is_dir: true,
        current_version_id: None,
        created_at: 10,
        updated_at: 10,
        deleted_at: None,
        orig_parent_id: None,
        lamport_clock: 1,
    };
    db.apply_remote_create_dir(&d1).unwrap();
    let d2 = tm_core::Node {
        node_id: NodeId::new(),
        name: "tài_liệu".into(),
        ..d1.clone()
    };
    assert_eq!(db.apply_remote_create_dir(&d2).unwrap_err().error_code(), "conflict");

    let f1 = tm_core::Node {
        node_id: NodeId::new(),
        parent_id: Some(ROOT_NODE_ID),
        name: "Đọc.txt".into(),
        is_dir: false,
        current_version_id: None,
        created_at: 10,
        updated_at: 10,
        deleted_at: None,
        orig_parent_id: None,
        lamport_clock: 1,
    };
    let v1 = tm_core::NodeVersion {
        version_id: VersionId::new(),
        node_id: f1.node_id,
        content_hash: [0x11; 32],
        plain_size: 0,
        mtime: 10,
        device_id: dev,
        created_at: 10,
    };
    db.apply_remote_file_version(&f1, &v1, &[], &[], true).unwrap();

    let f2 = tm_core::Node {
        node_id: NodeId::new(),
        name: "đọc.txt".into(),
        ..f1
    };
    let v2 = tm_core::NodeVersion {
        version_id: VersionId::new(),
        node_id: f2.node_id,
        ..v1
    };
    assert_eq!(
        db.apply_remote_file_version(&f2, &v2, &[], &[], true)
            .unwrap_err()
            .error_code(),
        "conflict"
    );
}

#[test]
fn snapshot_handles_same_named_siblings_and_excludes_staged_blobs() {
    let tmp_src = TempDb::new("snap-siblings-src");
    let src = tmp_src.open();
    let salt = [0x44u8; 16];
    let keys = MasterKeys::from_master_key([0x45; 32]);
    let dev = DeviceId::new();

    let dir_a = src.mkdir(ROOT_NODE_ID, "A", 10, 1).unwrap();
    let dir_b = src.mkdir(ROOT_NODE_ID, "B", 11, 2).unwrap();
    let b1 = make_blob(BlobKind::Part, 101, 500, 10);
    let b2 = make_blob(BlobKind::Part, 102, 500, 11);
    src.upsert_file_version(
        None,
        dir_a.node_id,
        "cover.jpg",
        [0x01; 32],
        450,
        10,
        dev,
        10,
        3,
        std::slice::from_ref(&b1),
        &[VersionExtent {
            version_id: VersionId::nil(),
            seq: 0,
            blob_id: b1.blob_id,
            blob_offset: 0,
            cipher_len: 500,
            plain_len: 450,
        }],
    )
    .unwrap();
    let (file_b, committed_v) = src
        .upsert_file_version(
            None,
            dir_b.node_id,
            "cover.jpg",
            [0x02; 32],
            450,
            11,
            dev,
            11,
            4,
            std::slice::from_ref(&b2),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: b2.blob_id,
                blob_offset: 0,
                cipher_len: 500,
                plain_len: 450,
            }],
        )
        .unwrap();

    // Add an uncommitted v2 to file_b AND a brand-new uncommitted ghost file.
    let staged_b = make_blob(BlobKind::Pack, 0, 300, 12);
    src.upsert_file_version(
        Some(file_b.node_id),
        dir_b.node_id,
        "cover.jpg",
        [0x03; 32],
        250,
        12,
        dev,
        12,
        5,
        std::slice::from_ref(&staged_b),
        &[VersionExtent {
            version_id: VersionId::nil(),
            seq: 0,
            blob_id: staged_b.blob_id,
            blob_offset: 0,
            cipher_len: 300,
            plain_len: 250,
        }],
    )
    .unwrap();
    let staged_ghost = make_blob(BlobKind::Pack, 0, 200, 13);
    src.upsert_file_version(
        None,
        dir_a.node_id,
        "ghost.tmp",
        [0x04; 32],
        150,
        13,
        dev,
        13,
        6,
        std::slice::from_ref(&staged_ghost),
        &[VersionExtent {
            version_id: VersionId::nil(),
            seq: 0,
            blob_id: staged_ghost.blob_id,
            blob_offset: 0,
            cipher_len: 200,
            plain_len: 150,
        }],
    )
    .unwrap();

    src.save_watermark_msg_id(456).unwrap();
    let (wm, snap_bytes) = src
        .export_catalog_snapshot_at_current_watermark(&keys, &salt)
        .unwrap();
    assert_eq!(wm, 456);

    let dst = Database::open_in_memory().unwrap();
    let rep = dst.import_catalog_snapshot_with_keys(&snap_bytes, &keys).unwrap();
    assert_eq!(rep.watermark_msg_id, 456);
    assert!(dst.resolve_path("/A/cover.jpg").unwrap().is_some());
    let imported_b = dst.resolve_path("/B/cover.jpg").unwrap().unwrap();
    // Fell back to latest committed version!
    assert_eq!(imported_b.current_version_id, Some(committed_v.version_id));
    // Brand-new staged-only ghost file omitted!
    assert!(dst.resolve_path("/A/ghost.tmp").unwrap().is_none());
    assert!(dst.get_blob(staged_b.blob_id).unwrap().is_none());
    assert!(dst.get_blob(staged_ghost.blob_id).unwrap().is_none());
}

#[test]
fn promotion_guards_partial_coverage_and_single_primary_index() {
    let tmp = TempDb::new("promote-guards");
    let db = tmp.open();

    let primary = make_account(AccountRole::Primary, "P", -1001);
    let backup = make_account(AccountRole::Backup, "B", -2002);
    db.upsert_account(&primary).unwrap();
    db.upsert_account(&backup).unwrap();

    // Partial UNIQUE index rejects a second primary row.
    let second_primary = make_account(AccountRole::Primary, "P2", -3003);
    assert!(db.upsert_account(&second_primary).is_err());

    // Targeted DPAPI session update never clobbers role/channel/enabled.
    assert!(db.update_account_dpapi_session(primary.account_id, &[9, 8, 7]).unwrap());
    let reloaded = db.get_account(primary.account_id).unwrap().unwrap();
    assert_eq!(reloaded.role, AccountRole::Primary);
    assert_eq!(reloaded.channel_id, -1001);
    assert_eq!(reloaded.dpapi_session, vec![9, 8, 7]);
    assert!(!db.update_account_dpapi_session(AccountId::new(), &[1]).unwrap());

    // Reject promoting backup with channel_id == 0.
    let uncfg = make_account(AccountRole::Backup, "Uncfg", 0);
    db.upsert_account(&uncfg).unwrap();
    assert_eq!(
        db.promote_backup_to_primary(uncfg.account_id)
            .unwrap_err()
            .error_code(),
        "invalid_input"
    );

    // One mirrored blob + one unmirrored blob.
    let mirrored = make_blob(BlobKind::Part, 10, 500, 10);
    let unmirrored = make_blob(BlobKind::Part, 20, 600, 20);
    db.upsert_blob(&mirrored).unwrap();
    db.upsert_blob(&unmirrored).unwrap();
    db.upsert_blob_replica(&BlobReplica {
        account_id: backup.account_id,
        blob_id: mirrored.blob_id,
        replica_msg_id: 110,
        tg_file_id: 1100,
        tg_access_hash: 2200,
        tg_dc_id: 2,
        tg_file_ref: vec![1],
    })
    .unwrap();

    // Default strict promotion rejects partial coverage.
    assert_eq!(
        db.promote_backup_to_primary(backup.account_id)
            .unwrap_err()
            .error_code(),
        "conflict"
    );

    // Partial promotion preserves unmirrored coords on demoted primary and clears blobs.tg_msg_id.
    let report = db
        .promote_backup_to_primary_checked(backup.account_id, true)
        .unwrap();
    assert_eq!(report.swapped_blobs, 1);
    assert_eq!(report.unmirrored_blobs, 1);
    assert_eq!(db.count_unlocated_blobs().unwrap(), 1);
    assert_eq!(db.get_blob(mirrored.blob_id).unwrap().unwrap().tg_msg_id, 110);
    assert_eq!(db.get_blob(unmirrored.blob_id).unwrap().unwrap().tg_msg_id, 0);
    assert_eq!(
        db.get_blob_replica(primary.account_id, unmirrored.blob_id)
            .unwrap()
            .unwrap()
            .replica_msg_id,
        20
    );
    // New primary won't try to forward unmirrored blob from its own channel.
    assert!(db.find_missing_replicas(primary.account_id, 10).unwrap().is_empty());

    // Delete sync_applied above watermark and returning-ID trash/hard-delete helpers.
    let dev = DeviceId::new();
    db.record_sync_applied(5, "op5", dev, 1, 10).unwrap();
    db.record_sync_applied(10, "op10", dev, 1, 10).unwrap();
    db.record_sync_applied(15, "op15", dev, 1, 10).unwrap();
    assert_eq!(db.delete_sync_applied_above(10).unwrap(), 1);
    assert!(db.is_sync_applied(10).unwrap());
    assert!(!db.is_sync_applied(15).unwrap());

    let folder = db.mkdir(ROOT_NODE_ID, "TrashDir", 10, 1).unwrap();
    let child = db
        .upsert_file_version(None, folder.node_id, "x.txt", [0x55; 32], 1, 10, dev, 10, 2, &[], &[])
        .unwrap()
        .0;
    db.record_node_hydration(child.node_id, 100, 1).unwrap();
    db.soft_delete_node(folder.node_id, 20, 3).unwrap();
    let deleted_ids = db.empty_trash_returning_ids().unwrap();
    assert_eq!(deleted_ids.len(), 2);
    assert!(deleted_ids.contains(&folder.node_id));
    assert!(deleted_ids.contains(&child.node_id));
    assert!(db.get_local_node_state(child.node_id).unwrap().is_none());

    let n_a = NodeId::new();
    let n_b = NodeId::new();
    db.set_node_pinned(n_a, true).unwrap();
    db.set_node_pinned(n_b, true).unwrap();
    assert_eq!(db.delete_local_node_states_for_ids(&[n_a, n_b]).unwrap(), 2);
    assert!(db.get_local_node_state(n_a).unwrap().is_none());
}

#[test]
fn v1_to_v2_migration_adds_remote_columns_and_backfills() {
    let tmp = TempDb::new("v1-v2-migrate");
    std::fs::create_dir_all(&tmp.dir).unwrap();
    {
        let conn = rusqlite::Connection::open(&tmp.path).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);
             INSERT INTO schema_migrations VALUES (1, 100);
             CREATE TABLE nodes (
                 node_id TEXT PRIMARY KEY, parent_id TEXT, name TEXT NOT NULL,
                 is_dir INTEGER NOT NULL, current_version_id TEXT,
                 created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
                 deleted_at INTEGER, orig_parent_id TEXT, lamport_clock INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE vault_settings (
                 id INTEGER PRIMARY KEY CHECK(id = 1), small_file_threshold_bytes INTEGER NOT NULL,
                 pack_target_bytes INTEGER NOT NULL, pack_idle_secs INTEGER NOT NULL,
                 large_part_size_bytes INTEGER NOT NULL, compact_dead_ratio REAL NOT NULL,
                 max_versions INTEGER NOT NULL, version_retention_days INTEGER NOT NULL,
                 trash_retention_days INTEGER NOT NULL, snapshot_keep_count INTEGER NOT NULL,
                 read_ahead_bytes INTEGER NOT NULL, updated_at INTEGER NOT NULL
             );
             CREATE TABLE accounts (
                 account_id TEXT PRIMARY KEY, role TEXT NOT NULL, label TEXT NOT NULL,
                 phone_hint TEXT, api_id INTEGER NOT NULL, dpapi_api_hash BLOB NOT NULL,
                 dpapi_session BLOB NOT NULL, channel_id INTEGER NOT NULL,
                 channel_access_hash INTEGER NOT NULL, channel_title TEXT NOT NULL,
                 enabled INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL
             );
             CREATE TABLE local_sync_pairs (
                 pair_id TEXT PRIMARY KEY, label TEXT NOT NULL, local_path TEXT NOT NULL,
                 remote_root_node_id TEXT NOT NULL, remote_display_path TEXT NOT NULL,
                 mode TEXT NOT NULL, ignore_patterns_json TEXT NOT NULL,
                 enabled INTEGER NOT NULL DEFAULT 1, last_scan_at INTEGER, last_error TEXT
             );
             CREATE TABLE local_sync_entries (
                 pair_id TEXT NOT NULL REFERENCES local_sync_pairs(pair_id) ON DELETE CASCADE,
                 rel_path TEXT NOT NULL, node_id TEXT, size INTEGER NOT NULL,
                 mtime INTEGER NOT NULL, content_hash BLOB, synced_at INTEGER NOT NULL,
                 PRIMARY KEY (pair_id, rel_path)
             );",
        )
        .unwrap();
        let pid = SyncPairId::new();
        conn.execute(
            "INSERT INTO local_sync_pairs VALUES (?1, 'L', 'C:\\L', ?2, '/L', 'bidirectional', '[]', 1, NULL, NULL)",
            rusqlite::params![pid.to_hyphenated(), ROOT_NODE_ID.to_hyphenated()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO local_sync_entries VALUES (?1, 'doc.txt', NULL, 42, 123456, NULL, 123456)",
            [pid.to_hyphenated()],
        )
        .unwrap();
    }

    let db = tmp.open();
    let pairs = db.list_local_sync_pairs().unwrap();
    let entry = db.get_local_sync_entry(pairs[0].pair_id, "doc.txt").unwrap().unwrap();
    assert_eq!(entry.remote_size, 42);
    assert_eq!(entry.remote_mtime_ms, 123456);
    db.upsert_account(&make_account(AccountRole::Primary, "P1", -1)).unwrap();
    assert!(db.upsert_account(&make_account(AccountRole::Primary, "P2", -2)).is_err());
}

#[test]
fn v2_to_v3_migration_adds_blob_replicas_channel_id_and_backfills() {
    let tmp = TempDb::new("v2-v3-migrate");
    std::fs::create_dir_all(&tmp.dir).unwrap();
    let backup_id = AccountId::new();
    let blob_id = BlobId::new();
    {
        let conn = rusqlite::Connection::open(&tmp.path).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);
             INSERT INTO schema_migrations VALUES (1, 100);
             INSERT INTO schema_migrations VALUES (2, 100);
             CREATE TABLE nodes (
                 node_id TEXT PRIMARY KEY, parent_id TEXT, name TEXT NOT NULL,
                 is_dir INTEGER NOT NULL, current_version_id TEXT,
                 created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
                 deleted_at INTEGER, orig_parent_id TEXT, lamport_clock INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE vault_settings (
                 id INTEGER PRIMARY KEY CHECK(id = 1), small_file_threshold_bytes INTEGER NOT NULL,
                 pack_target_bytes INTEGER NOT NULL, pack_idle_secs INTEGER NOT NULL,
                 large_part_size_bytes INTEGER NOT NULL, compact_dead_ratio REAL NOT NULL,
                 max_versions INTEGER NOT NULL, version_retention_days INTEGER NOT NULL,
                 trash_retention_days INTEGER NOT NULL, snapshot_keep_count INTEGER NOT NULL,
                 read_ahead_bytes INTEGER NOT NULL, updated_at INTEGER NOT NULL
             );
             CREATE TABLE blobs (
                 blob_id TEXT PRIMARY KEY, kind TEXT NOT NULL,
                 tg_msg_id INTEGER NOT NULL DEFAULT 0, tg_file_id INTEGER NOT NULL DEFAULT 0,
                 tg_access_hash INTEGER NOT NULL DEFAULT 0, tg_dc_id INTEGER NOT NULL DEFAULT 0,
                 tg_file_ref BLOB NOT NULL, cipher_size INTEGER NOT NULL, created_at INTEGER NOT NULL
             );
             CREATE TABLE blob_replicas (
                 account_id TEXT NOT NULL, blob_id TEXT NOT NULL REFERENCES blobs(blob_id),
                 replica_msg_id INTEGER NOT NULL, tg_file_id INTEGER NOT NULL DEFAULT 0,
                 tg_access_hash INTEGER NOT NULL DEFAULT 0, tg_dc_id INTEGER NOT NULL DEFAULT 0,
                 tg_file_ref BLOB NOT NULL, PRIMARY KEY (account_id, blob_id)
             );
             CREATE TABLE accounts (
                 account_id TEXT PRIMARY KEY, role TEXT NOT NULL, label TEXT NOT NULL,
                 phone_hint TEXT, api_id INTEGER NOT NULL, dpapi_api_hash BLOB NOT NULL,
                 dpapi_session BLOB NOT NULL, channel_id INTEGER NOT NULL,
                 channel_access_hash INTEGER NOT NULL, channel_title TEXT NOT NULL,
                 enabled INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL
             );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO accounts VALUES (?1, 'backup', 'B1', NULL, 1, X'01', X'02', -5555, 77, 'Backup', 1, 100)",
            [backup_id.to_hyphenated()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO blobs VALUES (?1, 'pack', 10, 100, 200, 5, X'AA', 512, 100)",
            [blob_id.to_hyphenated()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO blob_replicas VALUES (?1, ?2, 99, 990, 9900, 5, X'BB')",
            rusqlite::params![backup_id.to_hyphenated(), blob_id.to_hyphenated()],
        )
        .unwrap();
    }

    let db = tmp.open();
    let reps = db.list_blob_replicas_with_channel(blob_id).unwrap();
    assert_eq!(reps.len(), 1);
    assert_eq!(reps[0].channel_id, -5555);
    assert_eq!(reps[0].replica.replica_msg_id, 99);
}

#[test]
fn snapshot_v2_remaps_replicas_promotes_backup_restore_and_exports_replica_only_blobs() {
    let salt = [0x61u8; 16];
    let keys = MasterKeys::from_master_key([0x62; 32]);
    let dev = DeviceId::new();

    let pc1 = Database::open_in_memory().unwrap();
    let primary1 = make_account(AccountRole::Primary, "Primary-PC1", -1001);
    let backup1 = make_account(AccountRole::Backup, "Backup-PC1", -2002);
    pc1.upsert_account(&primary1).unwrap();
    pc1.upsert_account(&backup1).unwrap();

    let blob_mirrored = make_blob(BlobKind::Part, 10, 1024, 100);
    let blob_unmirrored = make_blob(BlobKind::Part, 20, 2048, 101);
    let (f1, _v1) = pc1
        .upsert_file_version(
            None,
            ROOT_NODE_ID,
            "mirrored.bin",
            [0x11; 32],
            900,
            100,
            dev,
            100,
            50,
            std::slice::from_ref(&blob_mirrored),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: blob_mirrored.blob_id,
                blob_offset: 0,
                cipher_len: 1024,
                plain_len: 900,
            }],
        )
        .unwrap();
    let (f2, _v2) = pc1
        .upsert_file_version(
            None,
            ROOT_NODE_ID,
            "unmirrored.bin",
            [0x22; 32],
            1900,
            101,
            dev,
            101,
            80,
            std::slice::from_ref(&blob_unmirrored),
            &[VersionExtent {
                version_id: VersionId::nil(),
                seq: 0,
                blob_id: blob_unmirrored.blob_id,
                blob_offset: 0,
                cipher_len: 2048,
                plain_len: 1900,
            }],
        )
        .unwrap();
    pc1.upsert_blob_replica_with_channel(
        &BlobReplica {
            account_id: backup1.account_id,
            blob_id: blob_mirrored.blob_id,
            replica_msg_id: 777,
            tg_file_id: 7770,
            tg_access_hash: 77700,
            tg_dc_id: 4,
            tg_file_ref: vec![7, 7, 7],
        },
        backup1.channel_id,
    )
    .unwrap();

    let snap_bytes = pc1.export_catalog_snapshot(15, &keys, &salt).unwrap();

    // Case A: Fresh PC-2 with same primary channel -1001 and a brand-new random Backup AccountId
    // for channel -2002 (linked BEFORE restore) -> replica account_id remaps cleanly!
    let pc2 = Database::open_in_memory().unwrap();
    let primary2 = make_account(AccountRole::Primary, "Primary-PC2", -1001);
    let backup2 = make_account(AccountRole::Backup, "Backup-PC2", -2002);
    assert_ne!(backup2.account_id, backup1.account_id);
    pc2.upsert_account(&primary2).unwrap();
    pc2.upsert_account(&backup2).unwrap();

    pc2.import_catalog_snapshot_with_keys_for_channel(&snap_bytes, &keys, Some(-1001))
        .unwrap();
    let remapped = pc2
        .get_blob_replica(backup2.account_id, blob_mirrored.blob_id)
        .unwrap()
        .expect("replica must be remapped to PC-2's backup account_id");
    assert_eq!(remapped.replica_msg_id, 777);
    assert!(pc2.get_blob_replica(backup1.account_id, blob_mirrored.blob_id).unwrap().is_none());
    // Lamport clock also advanced to >= 80 from imported nodes (P1 #8).
    assert_eq!(pc2.next_lamport_clock().unwrap(), 81);

    // Also verify linking Backup AFTER restore automatically remaps via `upsert_account`.
    let pc2b = Database::open_in_memory().unwrap();
    pc2b.import_catalog_snapshot_with_keys_for_channel(&snap_bytes, &keys, Some(-1001))
        .unwrap();
    let late_backup = make_account(AccountRole::Backup, "Late-Backup", -2002);
    pc2b.upsert_account(&late_backup).unwrap();
    assert_eq!(
        pc2b.get_blob_replica(late_backup.account_id, blob_mirrored.blob_id)
            .unwrap()
            .unwrap()
            .replica_msg_id,
        777
    );

    // Case B: Disaster recovery on PC-3 restoring from Backup channel -2002 as the new Primary!
    let pc3 = Database::open_in_memory().unwrap();
    let promoted_primary = make_account(AccountRole::Primary, "Recovered-Primary", -2002);
    pc3.upsert_account(&promoted_primary).unwrap();
    pc3.import_catalog_snapshot_with_keys_for_channel(&snap_bytes, &keys, Some(-2002))
        .unwrap();
    let b1_after = pc3.get_blob(blob_mirrored.blob_id).unwrap().unwrap();
    assert_eq!(b1_after.tg_msg_id, 777);
    assert_eq!(b1_after.tg_file_id, 7770);
    assert_eq!(b1_after.tg_dc_id, 4);
    let b2_after = pc3.get_blob(blob_unmirrored.blob_id).unwrap().unwrap();
    assert_eq!(b2_after.tg_msg_id, 0);
    let b2_reps = pc3.list_blob_replicas_with_channel(blob_unmirrored.blob_id).unwrap();
    assert_eq!(b2_reps.len(), 1);
    assert_eq!(b2_reps[0].channel_id, -1001);
    assert_eq!(b2_reps[0].replica.replica_msg_id, 20);
    assert!(pc3.get_node(f1.node_id).unwrap().is_some());
    assert!(pc3.get_node(f2.node_id).unwrap().is_some());

    // Case C: Partial backup promotion clears `tg_msg_id = 0` on `blob_unmirrored`, yet
    // snapshot export MUST still include replica-backed blobs (P1 #13)!
    pc1.promote_backup_to_primary_checked(backup1.account_id, true)
        .unwrap();
    assert_eq!(pc1.get_blob(blob_unmirrored.blob_id).unwrap().unwrap().tg_msg_id, 0);
    let partial_snap = pc1.export_catalog_snapshot(25, &keys, &salt).unwrap();
    let pc4 = Database::open_in_memory().unwrap();
    pc4.import_catalog_snapshot_with_keys(&partial_snap, &keys)
        .unwrap();
    assert!(pc4.get_node(f2.node_id).unwrap().is_some());
    let exported_b2 = pc4.get_blob(blob_unmirrored.blob_id).unwrap().unwrap();
    assert_eq!(exported_b2.tg_msg_id, 0);
    assert_eq!(
        pc4.list_blob_replicas_with_channel(blob_unmirrored.blob_id)
            .unwrap()
            .len(),
        1
    );

    // Case D: Legacy v1.0.0 snapshot payload still decodes cleanly!
    #[derive(serde::Serialize)]
    struct LegacyV1 {
        schema_version: u16,
        watermark_msg_id: i64,
        exported_at: i64,
        nodes: Vec<tm_core::Node>,
        node_versions: Vec<tm_core::NodeVersion>,
        blobs: Vec<Blob>,
        version_extents: Vec<VersionExtent>,
        blob_replicas: Vec<BlobReplica>,
        vault_settings: VaultSettings,
    }
    let v1_payload = LegacyV1 {
        schema_version: 1,
        watermark_msg_id: 9,
        exported_at: 1000,
        nodes: vec![pc1.get_root().unwrap()],
        node_versions: Vec::new(),
        blobs: vec![make_blob(BlobKind::Pack, 44, 128, 100)],
        version_extents: Vec::new(),
        blob_replicas: Vec::new(),
        vault_settings: VaultSettings::default(),
    };
    let v1_raw = postcard::to_allocvec(&v1_payload).unwrap();
    let v1_sealed =
        tm_crypto::seal_metadata(tm_crypto::MetadataKind::Snapshot, &keys, &salt, &v1_raw)
            .unwrap();
    let pc5 = Database::open_in_memory().unwrap();
    let v1_rep = pc5.import_catalog_snapshot_with_keys(&v1_sealed, &keys).unwrap();
    assert_eq!(v1_rep.watermark_msg_id, 9);
    assert_eq!(v1_rep.blobs_imported, 1);
}

#[test]
fn lamport_observe_missing_parent_not_found_and_active_cte_stats_lru() {
    let tmp = TempDb::new("cte-lamport-search");
    let db = tmp.open();
    let dev = DeviceId::new();

    // P1 #8: observe_lamport_clock monotonically raises clock and never regresses.
    assert_eq!(db.observe_lamport_clock(250).unwrap(), 250);
    assert_eq!(db.observe_lamport_clock(100).unwrap(), 250);
    assert_eq!(db.next_lamport_clock().unwrap(), 251);

    // P1 #10: apply_remote_file_version returns TmError::NotFound (not Database FK error) on missing parent.
    let missing_parent = NodeId::new();
    let remote_file = tm_core::Node {
        node_id: NodeId::new(),
        parent_id: Some(missing_parent),
        name: "orphan.txt".into(),
        is_dir: false,
        current_version_id: None,
        created_at: 100,
        updated_at: 100,
        deleted_at: None,
        orig_parent_id: None,
        lamport_clock: 1,
    };
    let remote_ver = tm_core::NodeVersion {
        version_id: VersionId::new(),
        node_id: remote_file.node_id,
        content_hash: [0x33; 32],
        plain_size: 10,
        mtime: 100,
        device_id: dev,
        created_at: 100,
    };
    assert_eq!(
        db.apply_remote_file_version(&remote_file, &remote_ver, &[], &[], true)
            .unwrap_err()
            .error_code(),
        "not_found"
    );

    // P2 #19: Soft-deleting a directory excludes descendants from vault_stats & LRU candidates.
    let folder = db.mkdir(ROOT_NODE_ID, "TrashedFolder", 10, 1).unwrap();
    let sub = db.mkdir(folder.node_id, "Sub", 11, 2).unwrap();
    let (nested_cached, _) = db
        .upsert_file_version(None, sub.node_id, "cached.bin", [0x41; 32], 500, 12, dev, 12, 3, &[], &[])
        .unwrap();
    let (nested_pinned, _) = db
        .upsert_file_version(None, folder.node_id, "pinned.bin", [0x42; 32], 700, 13, dev, 13, 4, &[], &[])
        .unwrap();
    let (active_file, _) = db
        .upsert_file_version(None, ROOT_NODE_ID, "active.bin", [0x43; 32], 300, 14, dev, 14, 5, &[], &[])
        .unwrap();
    db.record_node_hydration(nested_cached.node_id, 500, 1).unwrap();
    db.set_node_pinned(nested_pinned.node_id, true).unwrap();
    db.record_node_hydration(nested_pinned.node_id, 700, 2).unwrap();
    db.record_node_hydration(active_file.node_id, 300, 3).unwrap();

    db.soft_delete_node(folder.node_id, 20, 6).unwrap();

    let stats = db.vault_stats().unwrap();
    assert_eq!(stats.total_files, 1);
    assert_eq!(stats.total_dirs, 0);
    assert_eq!(stats.logical_bytes, 300);
    assert_eq!(stats.cached_files, 1);
    assert_eq!(stats.pinned_files, 0);
    assert_eq!(stats.hydrated_unpinned_bytes, 300);
    assert_eq!(stats.pinned_bytes, 0);

    // LRU candidates exclude trashed-dir descendants and support limit == 0 (unbounded).
    let lru_all = db.list_lru_eviction_candidates(0).unwrap();
    assert_eq!(lru_all.len(), 1);
    assert_eq!(lru_all[0].node_id, active_file.node_id);

    // #124 P1 #2: search_file_nodes filters is_dir = 0 in SQL before LIMIT.
    for i in 0..70 {
        db.mkdir(ROOT_NODE_ID, &format!("Folder-{i:03}"), 1000 + i, 10 + i)
            .unwrap();
    }
    let files_only = db.search_file_nodes("", false, 10).unwrap();
    assert_eq!(files_only.len(), 1);
    assert_eq!(files_only[0].node_id, active_file.node_id);

    // P2 #20: delete_account purges blob_replicas and pending_tg_deletes for that account.
    let backup = make_account(AccountRole::Backup, "Removable", -9009);
    db.upsert_account(&backup).unwrap();
    let b = make_blob(BlobKind::Part, 55, 100, 50);
    db.upsert_blob(&b).unwrap();
    db.upsert_blob_replica_with_channel(
        &BlobReplica {
            account_id: backup.account_id,
            blob_id: b.blob_id,
            replica_msg_id: 550,
            tg_file_id: 5500,
            tg_access_hash: 55000,
            tg_dc_id: 5,
            tg_file_ref: vec![1],
        },
        backup.channel_id,
    )
    .unwrap();
    db.enqueue_tg_delete(backup.account_id, backup.channel_id, 550, 100)
        .unwrap();
    db.delete_account(backup.account_id).unwrap();
    assert!(db.list_blob_replicas(b.blob_id).unwrap().is_empty());
    assert!(db.list_pending_tg_deletes(10).unwrap().is_empty());

    // P1 #14: rewrite_pending_pack_paths + list_unbacked_staged_blobs + delete_blob_if_unreferenced_local + wal_checkpoint_truncate.
    let staged_ok = make_blob(BlobKind::Pack, 0, 128, 60);
    let staged_lost = make_blob(BlobKind::Pack, 0, 256, 61);
    db.upsert_blob(&staged_ok).unwrap();
    db.upsert_blob(&staged_lost).unwrap();
    db.upsert_pending_pack(&PendingPack {
        blob_id: staged_ok.blob_id,
        local_path: PathBuf::from(r"D:\OldData\packs\pack-abc.bin"),
        bytes_written: 128,
        entry_count: 1,
        sealed: false,
        created_at: 60,
        last_append_at: 60,
    })
    .unwrap();
    let rewritten = db
        .rewrite_pending_pack_paths(std::path::Path::new(r"E:\NewData\packs"))
        .unwrap();
    assert_eq!(rewritten, 1);
    assert_eq!(
        db.get_pending_pack(staged_ok.blob_id)
            .unwrap()
            .unwrap()
            .local_path,
        PathBuf::from(r"E:\NewData\packs\pack-abc.bin")
    );

    let unbacked = db.list_unbacked_staged_blobs().unwrap();
    assert_eq!(unbacked.len(), 1);
    assert_eq!(unbacked[0].blob_id, staged_lost.blob_id);
    assert!(db.delete_blob_if_unreferenced_local(staged_lost.blob_id).unwrap());
    assert!(db.list_unbacked_staged_blobs().unwrap().is_empty());
    db.wal_checkpoint_truncate().unwrap();
}
