//! Catalog node, version history, trash, search, and deduplication repository methods.

use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use tm_core::{
    Blob, DeviceId, Node, NodeId, NodeVersion, Result, TM2B_HASH_SIZE, TmError, VersionExtent,
    VersionId,
};

use crate::Database;
use crate::blobs::{ensure_extents_not_pending_delete_conn, insert_blob_conn};
use crate::schema::map_sql_err;
use crate::types::{DedupMatch, ROOT_NODE_ID};

pub(crate) fn parse_id<T: std::str::FromStr>(raw: &str, col: &str) -> rusqlite::Result<T>
where
    T::Err: std::fmt::Display,
{
    raw.parse::<T>().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            format!("invalid {col} '{raw}': {e}").into(),
        )
    })
}

pub(crate) fn parse_opt_id<T: std::str::FromStr>(raw: Option<String>, col: &str) -> rusqlite::Result<Option<T>>
where
    T::Err: std::fmt::Display,
{
    match raw {
        Some(s) => Ok(Some(parse_id(&s, col)?)),
        None => Ok(None),
    }
}

pub(crate) fn parse_hash(bytes: Vec<u8>) -> rusqlite::Result<[u8; TM2B_HASH_SIZE]> {
    bytes.try_into().map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Blob,
            "content_hash must be 32 bytes".into(),
        )
    })
}

pub(crate) fn row_to_node(row: &Row<'_>) -> rusqlite::Result<Node> {
    let node_id_s: String = row.get(0)?;
    let parent_id_s: Option<String> = row.get(1)?;
    let name: String = row.get(2)?;
    let is_dir: i64 = row.get(3)?;
    let cur_ver_s: Option<String> = row.get(4)?;
    let created_at: i64 = row.get(5)?;
    let updated_at: i64 = row.get(6)?;
    let deleted_at: Option<i64> = row.get(7)?;
    let orig_parent_s: Option<String> = row.get(8)?;
    let lamport_clock: i64 = row.get(9)?;

    Ok(Node {
        node_id: parse_id(&node_id_s, "node_id")?,
        parent_id: parse_opt_id(parent_id_s, "parent_id")?,
        name,
        is_dir: is_dir != 0,
        current_version_id: parse_opt_id(cur_ver_s, "current_version_id")?,
        created_at,
        updated_at,
        deleted_at,
        orig_parent_id: parse_opt_id(orig_parent_s, "orig_parent_id")?,
        lamport_clock,
    })
}

pub(crate) fn row_to_version(row: &Row<'_>) -> rusqlite::Result<NodeVersion> {
    let version_id_s: String = row.get(0)?;
    let node_id_s: String = row.get(1)?;
    let hash_bytes: Vec<u8> = row.get(2)?;
    let plain_size: i64 = row.get(3)?;
    let mtime: i64 = row.get(4)?;
    let device_id_s: String = row.get(5)?;
    let created_at: i64 = row.get(6)?;

    Ok(NodeVersion {
        version_id: parse_id(&version_id_s, "version_id")?,
        node_id: parse_id(&node_id_s, "node_id")?,
        content_hash: parse_hash(hash_bytes)?,
        plain_size: plain_size.max(0) as u64,
        mtime,
        device_id: parse_id(&device_id_s, "device_id")?,
        created_at,
    })
}

pub(crate) fn row_to_extent(row: &Row<'_>) -> rusqlite::Result<VersionExtent> {
    let version_id_s: String = row.get(0)?;
    let seq: i64 = row.get(1)?;
    let blob_id_s: String = row.get(2)?;
    let blob_offset: i64 = row.get(3)?;
    let cipher_len: i64 = row.get(4)?;
    let plain_len: i64 = row.get(5)?;

    Ok(VersionExtent {
        version_id: parse_id(&version_id_s, "version_id")?,
        seq: seq.max(0) as u32,
        blob_id: parse_id(&blob_id_s, "blob_id")?,
        blob_offset: blob_offset.max(0) as u64,
        cipher_len: cipher_len.max(0) as u64,
        plain_len: plain_len.max(0) as u64,
    })
}

const NODE_COLS: &str = "node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock";

fn validate_entry_name(name: &str) -> Result<()> {
    tm_core::validate_windows_entry_name(name)
}

fn is_active_subtree_conn(conn: &Connection, node_id: NodeId) -> Result<bool> {
    let mut visited = HashSet::new();
    let mut cursor = Some(node_id);
    while let Some(curr) = cursor {
        if !visited.insert(curr) {
            return Err(TmError::LoopDetected(format!(
                "cycle detected in directory tree at node {curr}"
            )));
        }
        let Some(node) = get_node_conn(conn, curr)? else {
            return Ok(false);
        };
        if node.deleted_at.is_some() {
            return Ok(false);
        }
        cursor = node.parent_id;
    }
    Ok(true)
}

fn ensure_no_cycle_conn(conn: &Connection, node_id: NodeId, new_parent_id: NodeId) -> Result<()> {
    let mut visited = HashSet::new();
    let mut cursor = Some(new_parent_id);
    while let Some(cid) = cursor {
        if cid == node_id {
            return Err(TmError::LoopDetected(format!(
                "cannot place directory {node_id} inside its own subtree"
            )));
        }
        if !visited.insert(cid) {
            return Err(TmError::LoopDetected(format!(
                "cycle detected in directory tree at node {cid}"
            )));
        }
        cursor = get_node_conn(conn, cid)?.and_then(|n| n.parent_id);
    }
    Ok(())
}

fn find_active_child_ci(conn: &Connection, parent_id: NodeId, name: &str) -> Result<Option<Node>> {
    let target = name.to_lowercase();
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {NODE_COLS} FROM nodes WHERE parent_id = ?1 AND deleted_at IS NULL"
        ))
        .map_err(map_sql_err)?;
    let mut rows = stmt
        .query([parent_id.to_hyphenated()])
        .map_err(map_sql_err)?;
    while let Some(row) = rows.next().map_err(map_sql_err)? {
        let node = row_to_node(row).map_err(map_sql_err)?;
        if node.name.to_lowercase() == target {
            return Ok(Some(node));
        }
    }
    Ok(None)
}

fn get_node_conn(conn: &Connection, node_id: NodeId) -> Result<Option<Node>> {
    conn.query_row(
        &format!("SELECT {NODE_COLS} FROM nodes WHERE node_id = ?1"),
        [node_id.to_hyphenated()],
        row_to_node,
    )
    .optional()
    .map_err(map_sql_err)
}

fn get_root_conn(conn: &Connection) -> Result<Node> {
    conn.query_row(
        &format!("SELECT {NODE_COLS} FROM nodes WHERE parent_id IS NULL AND deleted_at IS NULL LIMIT 1"),
        [],
        row_to_node,
    )
    .map_err(map_sql_err)
}

fn ensure_active_dir_conn(conn: &Connection, node_id: NodeId) -> Result<Node> {
    let node = get_node_conn(conn, node_id)?
        .ok_or_else(|| TmError::NotFound(format!("parent directory {node_id}")))?;
    if !node.is_dir {
        return Err(TmError::InvalidInput(format!(
            "node {node_id} ('{}') is not a directory",
            node.name
        )));
    }
    if node.deleted_at.is_some() || !is_active_subtree_conn(conn, node_id)? {
        return Err(TmError::InvalidInput(format!(
            "parent directory {node_id} or an ancestor is in Trash"
        )));
    }
    Ok(node)
}

fn collect_subtree_ids(conn: &Connection, root_id: NodeId) -> Result<Vec<NodeId>> {
    let mut out = Vec::new();
    let mut stack = vec![root_id];
    let mut seen = HashSet::new();
    while let Some(curr) = stack.pop() {
        if !seen.insert(curr) {
            continue;
        }
        out.push(curr);
        let mut stmt = conn
            .prepare("SELECT node_id FROM nodes WHERE parent_id = ?1")
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([curr.to_hyphenated()], |r| {
                let s: String = r.get(0)?;
                parse_id::<NodeId>(&s, "node_id")
            })
            .map_err(map_sql_err)?;
        for id in rows {
            stack.push(id.map_err(map_sql_err)?);
        }
    }
    Ok(out)
}

fn hard_delete_node_conn(conn: &Connection, node_id: NodeId) -> Result<Vec<NodeId>> {
    let node = get_node_conn(conn, node_id)?
        .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
    if node.parent_id.is_none() {
        return Err(TmError::InvalidInput("cannot delete root node".into()));
    }

    let ids = collect_subtree_ids(conn, node_id)?;
    // Break FK pointers first, then delete extents, versions, local state, and nodes bottom-up.
    for id in &ids {
        conn.execute(
            "UPDATE nodes SET current_version_id = NULL WHERE node_id = ?1",
            [id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
    }
    for id in &ids {
        let s = id.to_hyphenated();
        conn.execute(
            "DELETE FROM version_extents WHERE version_id IN (SELECT version_id FROM node_versions WHERE node_id = ?1)",
            [&s],
        )
        .map_err(map_sql_err)?;
        conn.execute("DELETE FROM node_versions WHERE node_id = ?1", [&s])
            .map_err(map_sql_err)?;
        conn.execute("DELETE FROM local_node_state WHERE node_id = ?1", [&s])
            .map_err(map_sql_err)?;
    }
    for id in ids.iter().rev() {
        conn.execute("DELETE FROM nodes WHERE node_id = ?1", [id.to_hyphenated()])
            .map_err(map_sql_err)?;
    }
    Ok(ids)
}

impl Database {
    /// Returns the catalog root directory node (`parent_id IS NULL`).
    pub fn get_root(&self) -> Result<Node> {
        let conn = self.lock()?;
        get_root_conn(&conn)
    }

    /// Fetches a node by its global UUIDv7 `node_id` (active or trashed).
    pub fn get_node(&self, node_id: NodeId) -> Result<Option<Node>> {
        let conn = self.lock()?;
        get_node_conn(&conn, node_id)
    }

    /// Returns `true` if `node_id` exists and neither it nor any ancestor is in Trash.
    pub fn is_node_active(&self, node_id: NodeId) -> Result<bool> {
        let conn = self.lock()?;
        is_active_subtree_conn(&conn, node_id)
    }

    /// Resolves a slash- or backslash-delimited virtual path case-insensitively (Windows semantics).
    pub fn resolve_path(&self, path: &str) -> Result<Option<Node>> {
        let conn = self.lock()?;
        let mut current = get_root_conn(&conn)?;
        for seg in path.split(['/', '\\']) {
            if seg.is_empty() || seg == "." {
                continue;
            }
            if seg == ".." {
                return Err(TmError::InvalidPath(format!(
                    "parent traversal '..' not permitted: '{path}'"
                )));
            }
            if !current.is_dir {
                return Ok(None);
            }
            match find_active_child_ci(&conn, current.node_id, seg)? {
                Some(next) => current = next,
                None => return Ok(None),
            }
        }
        Ok(Some(current))
    }

    /// Resolves an active path or returns `TmError::NotFound`.
    pub fn resolve_path_required(&self, path: &str) -> Result<Node> {
        self.resolve_path(path)?
            .ok_or_else(|| TmError::NotFound(format!("path '{path}'")))
    }

    /// Reconstructs the display path of a node (e.g. `"/Docs/Report.pdf"`).
    ///
    /// For trashed nodes, follows `orig_parent_id` when present so Trash displays the original path.
    pub fn get_node_path(&self, node_id: NodeId) -> Result<String> {
        let conn = self.lock()?;
        let mut segments = Vec::new();
        let mut visited = HashSet::new();
        let mut current = get_node_conn(&conn, node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;

        while visited.insert(current.node_id) {
            if current.parent_id.is_none() {
                break;
            }
            segments.push(current.name.clone());
            let next_parent = if current.deleted_at.is_some() {
                current.orig_parent_id.or(current.parent_id)
            } else {
                current.parent_id
            };
            match next_parent {
                Some(pid) => match get_node_conn(&conn, pid)? {
                    Some(p) => current = p,
                    None => break,
                },
                None => break,
            }
        }

        if segments.is_empty() {
            return Ok("/".to_string());
        }
        segments.reverse();
        Ok(format!("/{}", segments.join("/")))
    }

    /// Creates a directory under `parent_id` (fails with `AlreadyExists` on case-insensitive collision).
    pub fn mkdir(
        &self,
        parent_id: NodeId,
        name: &str,
        created_at: i64,
        lamport_clock: i64,
    ) -> Result<Node> {
        validate_entry_name(name)?;
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        ensure_active_dir_conn(&tx, parent_id)?;
        if find_active_child_ci(&tx, parent_id, name)?.is_some() {
            return Err(TmError::AlreadyExists(format!(
                "entry '{name}' already exists under {parent_id}"
            )));
        }
        let node = Node {
            node_id: NodeId::new(),
            parent_id: Some(parent_id),
            name: name.to_string(),
            is_dir: true,
            current_version_id: None,
            created_at,
            updated_at: created_at,
            deleted_at: None,
            orig_parent_id: None,
            lamport_clock,
        };
        tx.execute(
            "INSERT INTO nodes
             (node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock)
             VALUES (?1, ?2, ?3, 1, NULL, ?4, ?5, NULL, NULL, ?6)",
            params![
                node.node_id.to_hyphenated(),
                parent_id.to_hyphenated(),
                &node.name,
                node.created_at,
                node.updated_at,
                node.lamport_clock,
            ],
        )
        .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(node)
    }

    /// Ensures every directory segment in `path` exists (case-insensitive) and returns the leaf directory.
    pub fn ensure_dir_path(
        &self,
        path: &str,
        now_ms: i64,
        lamport_clock: i64,
    ) -> Result<Node> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let mut current = get_root_conn(&tx)?;
        for seg in path.split(['/', '\\']) {
            if seg.is_empty() || seg == "." {
                continue;
            }
            validate_entry_name(seg)?;
            if let Some(existing) = find_active_child_ci(&tx, current.node_id, seg)? {
                if !existing.is_dir {
                    return Err(TmError::AlreadyExists(format!(
                        "file exists where directory expected: '{seg}'"
                    )));
                }
                current = existing;
            } else {
                let next = Node {
                    node_id: NodeId::new(),
                    parent_id: Some(current.node_id),
                    name: seg.to_string(),
                    is_dir: true,
                    current_version_id: None,
                    created_at: now_ms,
                    updated_at: now_ms,
                    deleted_at: None,
                    orig_parent_id: None,
                    lamport_clock,
                };
                tx.execute(
                    "INSERT INTO nodes
                     (node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock)
                     VALUES (?1, ?2, ?3, 1, NULL, ?4, ?5, NULL, NULL, ?6)",
                    params![
                        next.node_id.to_hyphenated(),
                        current.node_id.to_hyphenated(),
                        &next.name,
                        next.created_at,
                        next.updated_at,
                        next.lamport_clock,
                    ],
                )
                .map_err(map_sql_err)?;
                current = next;
            }
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(current)
    }

    /// Creates or updates a file node and atomically commits its new `NodeVersion`, `Blob`s, and `VersionExtent`s.
    ///
    /// If `target_node_id` is `Some`, updates that node; otherwise reuses an active case-insensitive
    /// sibling with `name` under `parent_id`, or creates a new UUIDv7 file node.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_file_version(
        &self,
        target_node_id: Option<NodeId>,
        parent_id: NodeId,
        name: &str,
        content_hash: [u8; TM2B_HASH_SIZE],
        plain_size: u64,
        mtime: i64,
        device_id: DeviceId,
        now_ms: i64,
        lamport_clock: i64,
        blobs: &[Blob],
        extents: &[VersionExtent],
    ) -> Result<(Node, NodeVersion)> {
        validate_entry_name(name)?;
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        ensure_active_dir_conn(&tx, parent_id)?;

        // Register/update blobs referenced by this version and reject any blob queued for deletion.
        for blob in blobs {
            insert_blob_conn(&tx, blob)?;
        }
        ensure_extents_not_pending_delete_conn(&tx, extents)?;

        let existing = match target_node_id {
            Some(nid) => get_node_conn(&tx, nid)?,
            None => find_active_child_ci(&tx, parent_id, name)?,
        };

        let node = match existing {
            Some(mut n) => {
                if n.is_dir {
                    return Err(TmError::AlreadyExists(format!(
                        "directory already exists with name '{name}'"
                    )));
                }
                if let Some(other) = find_active_child_ci(&tx, parent_id, name)?
                    && other.node_id != n.node_id
                {
                    return Err(TmError::Conflict(format!(
                        "another entry '{name}' already exists under {parent_id}"
                    )));
                }
                n.parent_id = Some(parent_id);
                n.name = name.to_string();
                n.updated_at = now_ms;
                n.deleted_at = None;
                n.orig_parent_id = None;
                n.lamport_clock = lamport_clock;
                tx.execute(
                    "UPDATE nodes SET parent_id = ?2, name = ?3, updated_at = ?4, deleted_at = NULL, orig_parent_id = NULL, lamport_clock = ?5 WHERE node_id = ?1",
                    params![
                        n.node_id.to_hyphenated(),
                        parent_id.to_hyphenated(),
                        &n.name,
                        n.updated_at,
                        n.lamport_clock,
                    ],
                )
                .map_err(map_sql_err)?;
                n
            }
            None => {
                let n = Node {
                    node_id: target_node_id.unwrap_or_default(),
                    parent_id: Some(parent_id),
                    name: name.to_string(),
                    is_dir: false,
                    current_version_id: None,
                    created_at: now_ms,
                    updated_at: now_ms,
                    deleted_at: None,
                    orig_parent_id: None,
                    lamport_clock,
                };
                tx.execute(
                    "INSERT INTO nodes
                     (node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock)
                     VALUES (?1, ?2, ?3, 0, NULL, ?4, ?5, NULL, NULL, ?6)",
                    params![
                        n.node_id.to_hyphenated(),
                        parent_id.to_hyphenated(),
                        &n.name,
                        n.created_at,
                        n.updated_at,
                        n.lamport_clock,
                    ],
                )
                .map_err(map_sql_err)?;
                n
            }
        };

        let version_id = VersionId::new();
        let version = NodeVersion {
            version_id,
            node_id: node.node_id,
            content_hash,
            plain_size,
            mtime,
            device_id,
            created_at: now_ms,
        };
        tx.execute(
            "INSERT INTO node_versions
             (version_id, node_id, content_hash, plain_size, mtime, device_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                version.version_id.to_hyphenated(),
                version.node_id.to_hyphenated(),
                version.content_hash.as_slice(),
                version.plain_size as i64,
                version.mtime,
                version.device_id.to_hyphenated(),
                version.created_at,
            ],
        )
        .map_err(map_sql_err)?;

        for ext in extents {
            tx.execute(
                "INSERT INTO version_extents (version_id, seq, blob_id, blob_offset, cipher_len, plain_len)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    version.version_id.to_hyphenated(),
                    ext.seq as i64,
                    ext.blob_id.to_hyphenated(),
                    ext.blob_offset as i64,
                    ext.cipher_len as i64,
                    ext.plain_len as i64,
                ],
            )
            .map_err(map_sql_err)?;
        }

        tx.execute(
            "UPDATE nodes SET current_version_id = ?2 WHERE node_id = ?1",
            params![node.node_id.to_hyphenated(), version.version_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;

        tx.commit().map_err(map_sql_err)?;
        let mut updated_node = node;
        updated_node.current_version_id = Some(version.version_id);
        Ok((updated_node, version))
    }

    /// Renames or moves a node in O(1) (changing only `parent_id` and `name`).
    pub fn rename_or_move_node(
        &self,
        node_id: NodeId,
        new_parent_id: NodeId,
        new_name: &str,
        updated_at: i64,
        lamport_clock: i64,
    ) -> Result<Node> {
        validate_entry_name(new_name)?;
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let mut node = get_node_conn(&tx, node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        if node.parent_id.is_none() {
            return Err(TmError::InvalidInput("cannot move or rename root node".into()));
        }
        ensure_active_dir_conn(&tx, new_parent_id)?;

        // Prevent moving a directory into itself or any of its descendants (with cycle guard).
        if node.is_dir {
            ensure_no_cycle_conn(&tx, node_id, new_parent_id)?;
        }

        if let Some(other) = find_active_child_ci(&tx, new_parent_id, new_name)?
            && other.node_id != node_id
        {
            return Err(TmError::AlreadyExists(format!(
                "destination '{new_name}' already exists under {new_parent_id}"
            )));
        }

        node.parent_id = Some(new_parent_id);
        node.name = new_name.to_string();
        node.updated_at = updated_at;
        node.lamport_clock = lamport_clock;
        tx.execute(
            "UPDATE nodes SET parent_id = ?2, name = ?3, updated_at = ?4, lamport_clock = ?5 WHERE node_id = ?1",
            params![
                node.node_id.to_hyphenated(),
                new_parent_id.to_hyphenated(),
                &node.name,
                node.updated_at,
                node.lamport_clock,
            ],
        )
        .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(node)
    }

    /// Soft-deletes a node into the single Trash, recording `orig_parent_id`.
    pub fn soft_delete_node(
        &self,
        node_id: NodeId,
        deleted_at: i64,
        lamport_clock: i64,
    ) -> Result<Node> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let mut node = get_node_conn(&tx, node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        if node.parent_id.is_none() {
            return Err(TmError::InvalidInput("cannot trash root node".into()));
        }
        if node.deleted_at.is_none() {
            node.orig_parent_id = node.parent_id;
            node.deleted_at = Some(deleted_at);
            node.updated_at = deleted_at;
            node.lamport_clock = lamport_clock;
            tx.execute(
                "UPDATE nodes SET deleted_at = ?2, orig_parent_id = ?3, updated_at = ?2, lamport_clock = ?4 WHERE node_id = ?1",
                params![
                    node.node_id.to_hyphenated(),
                    deleted_at,
                    node.orig_parent_id.map(|p| p.to_hyphenated()),
                    lamport_clock,
                ],
            )
            .map_err(map_sql_err)?;
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(node)
    }

    /// Restores a trashed node back to its original parent (or root if original parent is gone/trashed).
    pub fn restore_node(
        &self,
        node_id: NodeId,
        override_parent_id: Option<NodeId>,
        override_name: Option<&str>,
        updated_at: i64,
        lamport_clock: i64,
    ) -> Result<Node> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let mut node = get_node_conn(&tx, node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        if node.deleted_at.is_none() {
            return Ok(node);
        }

        let target_parent = match override_parent_id {
            Some(pid) => {
                ensure_active_dir_conn(&tx, pid)?;
                if node.is_dir {
                    ensure_no_cycle_conn(&tx, node_id, pid)?;
                }
                pid
            }
            None => {
                let candidate = node.orig_parent_id.or(node.parent_id).unwrap_or(ROOT_NODE_ID);
                let ok_parent = match get_node_conn(&tx, candidate)? {
                    Some(p) if p.is_dir => match is_active_subtree_conn(&tx, p.node_id) {
                        Ok(true) => {
                            if node.is_dir {
                                ensure_no_cycle_conn(&tx, node_id, p.node_id).is_ok()
                            } else {
                                true
                            }
                        }
                        Ok(false) | Err(TmError::LoopDetected(_)) => false,
                        Err(e) => return Err(e),
                    },
                    _ => false,
                };
                if ok_parent {
                    candidate
                } else {
                    get_root_conn(&tx)?.node_id
                }
            }
        };

        let target_name = match override_name {
            Some(name) => {
                validate_entry_name(name)?;
                name.to_string()
            }
            None => node.name.clone(),
        };
        if let Some(other) = find_active_child_ci(&tx, target_parent, &target_name)?
            && other.node_id != node_id
        {
            return Err(TmError::Conflict(format!(
                "cannot restore '{target_name}': active entry already exists"
            )));
        }

        node.parent_id = Some(target_parent);
        node.orig_parent_id = None;
        node.name = target_name;
        node.deleted_at = None;
        node.updated_at = updated_at;
        node.lamport_clock = lamport_clock;
        tx.execute(
            "UPDATE nodes SET parent_id = ?2, orig_parent_id = NULL, name = ?3, deleted_at = NULL, updated_at = ?4, lamport_clock = ?5 WHERE node_id = ?1",
            params![
                node.node_id.to_hyphenated(),
                target_parent.to_hyphenated(),
                &node.name,
                updated_at,
                lamport_clock,
            ],
        )
        .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(node)
    }

    /// Permanently removes a node (and its subtree if a directory) from catalog tables and `local_node_state`.
    ///
    /// Call `purge_orphan_blobs_and_enqueue_deletes` afterwards to reclaim zero-ref blobs.
    pub fn hard_delete_node(&self, node_id: NodeId) -> Result<u64> {
        Ok(self.hard_delete_node_returning_ids(node_id)?.len() as u64)
    }

    /// Permanently removes a node (and its subtree if a directory) and returns every deleted `NodeId`.
    pub fn hard_delete_node_returning_ids(&self, node_id: NodeId) -> Result<Vec<NodeId>> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let ids = hard_delete_node_conn(&tx, node_id)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(ids)
    }

    /// Permanently removes all trashed nodes and returns the total number of deleted nodes.
    pub fn empty_trash(&self) -> Result<u64> {
        Ok(self.empty_trash_returning_ids()?.len() as u64)
    }

    /// Permanently removes all trashed nodes (and their subtrees) and returns every deleted `NodeId`.
    pub fn empty_trash_returning_ids(&self) -> Result<Vec<NodeId>> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let trashed_ids: Vec<NodeId> = {
            let mut stmt = tx
                .prepare("SELECT node_id FROM nodes WHERE deleted_at IS NOT NULL")
                .map_err(map_sql_err)?;
            let rows = stmt
                .query_map([], |r| {
                    let s: String = r.get(0)?;
                    parse_id::<NodeId>(&s, "node_id")
                })
                .map_err(map_sql_err)?;
            let mut ids = Vec::new();
            for id in rows {
                ids.push(id.map_err(map_sql_err)?);
            }
            ids
        };
        let mut deleted = Vec::new();
        for id in trashed_ids {
            if get_node_conn(&tx, id)?.is_some() {
                deleted.extend(hard_delete_node_conn(&tx, id)?);
            }
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(deleted)
    }

    /// Lists active (non-trashed) direct children of `parent_id`, directories first then case-insensitive name.
    pub fn list_children(&self, parent_id: NodeId) -> Result<Vec<Node>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {NODE_COLS} FROM nodes WHERE parent_id = ?1 AND deleted_at IS NULL"
            ))
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([parent_id.to_hyphenated()], row_to_node)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        out.sort_by(|a, b| {
            b.is_dir
                .cmp(&a.is_dir)
                .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
        });
        Ok(out)
    }

    /// Lists all nodes currently in the single Trash ordered by `deleted_at DESC`.
    pub fn list_trash(&self) -> Result<Vec<Node>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {NODE_COLS} FROM nodes WHERE deleted_at IS NOT NULL ORDER BY deleted_at DESC, node_id DESC"
            ))
            .map_err(map_sql_err)?;
        let rows = stmt.query_map([], row_to_node).map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Searches active (or optionally trashed) nodes by case-insensitive substring match on `name`.
    pub fn search_nodes(&self, query: &str, include_trashed: bool, limit: usize) -> Result<Vec<Node>> {
        self.search_nodes_inner(query, include_trashed, false, limit)
    }

    /// Searches active (or optionally trashed) file nodes ONLY (`is_dir = 0` filtered in SQL
    /// before enforcing `limit`), so vaults with many folders never starve file search results.
    pub fn search_file_nodes(
        &self,
        query: &str,
        include_trashed: bool,
        limit: usize,
    ) -> Result<Vec<Node>> {
        self.search_nodes_inner(query, include_trashed, true, limit)
    }

    fn search_nodes_inner(
        &self,
        query: &str,
        include_trashed: bool,
        files_only: bool,
        limit: usize,
    ) -> Result<Vec<Node>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let needle = query.trim().to_lowercase();
        let conn = self.lock()?;
        let mut clauses = vec!["parent_id IS NOT NULL"];
        if !include_trashed {
            clauses.push("deleted_at IS NULL");
        }
        if files_only {
            clauses.push("is_dir = 0");
        }
        let sql = format!(
            "SELECT {NODE_COLS} FROM nodes WHERE {} ORDER BY updated_at DESC",
            clauses.join(" AND ")
        );
        let mut stmt = conn.prepare(&sql).map_err(map_sql_err)?;
        let mut rows = stmt.query([]).map_err(map_sql_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(map_sql_err)? {
            let node = row_to_node(row).map_err(map_sql_err)?;
            if !include_trashed {
                match is_active_subtree_conn(&conn, node.node_id) {
                    Ok(true) => {}
                    Ok(false) | Err(TmError::LoopDetected(_)) => continue,
                    Err(e) => return Err(e),
                }
            }
            if needle.is_empty() || node.name.to_lowercase().contains(&needle) {
                out.push(node);
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out)
    }

    /// Inserts or updates a remote directory node preserving its exact UUIDv7 `node_id`.
    pub fn apply_remote_create_dir(&self, node: &Node) -> Result<Node> {
        if !node.is_dir {
            return Err(TmError::InvalidInput(
                "apply_remote_create_dir expects a directory node".into(),
            ));
        }
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let existing = get_node_conn(&tx, node.node_id)?;
        if let Some(ref ex) = existing {
            if !ex.is_dir {
                return Err(TmError::InvalidInput(format!(
                    "node {} already exists as a file",
                    node.node_id
                )));
            }
            if node.lamport_clock < ex.lamport_clock {
                return Ok(ex.clone());
            }
            if ex.parent_id.is_none() && node.parent_id.is_some() {
                return Err(TmError::InvalidInput("cannot move root directory".into()));
            }
        }

        if let Some(pid) = node.parent_id {
            validate_entry_name(&node.name)?;
            let parent = get_node_conn(&tx, pid)?
                .ok_or_else(|| TmError::NotFound(format!("parent directory {pid}")))?;
            if !parent.is_dir {
                return Err(TmError::InvalidInput(format!(
                    "parent node {pid} is not a directory"
                )));
            }
            ensure_no_cycle_conn(&tx, node.node_id, pid)?;
            if node.deleted_at.is_none()
                && let Some(other) = find_active_child_ci(&tx, pid, &node.name)?
                && other.node_id != node.node_id
            {
                return Err(TmError::Conflict(format!(
                    "active entry '{}' already exists under {pid}",
                    node.name
                )));
            }
        } else if existing.is_none() || !node.name.is_empty() || node.deleted_at.is_some() {
            return Err(TmError::InvalidInput(
                "cannot create or invalidate root directory via remote op".into(),
            ));
        }

        if existing.is_some() {
            tx.execute(
                "UPDATE nodes SET parent_id = ?2, name = ?3, updated_at = ?4, deleted_at = ?5,
                 orig_parent_id = ?6, lamport_clock = ?7 WHERE node_id = ?1",
                params![
                    node.node_id.to_hyphenated(),
                    node.parent_id.map(|p| p.to_hyphenated()),
                    &node.name,
                    node.updated_at,
                    node.deleted_at,
                    node.orig_parent_id.map(|p| p.to_hyphenated()),
                    node.lamport_clock,
                ],
            )
            .map_err(map_sql_err)?;
        } else {
            tx.execute(
                "INSERT INTO nodes
                 (node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock)
                 VALUES (?1, ?2, ?3, 1, NULL, ?4, ?5, ?6, ?7, ?8)",
                params![
                    node.node_id.to_hyphenated(),
                    node.parent_id.map(|p| p.to_hyphenated()),
                    &node.name,
                    node.created_at,
                    node.updated_at,
                    node.deleted_at,
                    node.orig_parent_id.map(|p| p.to_hyphenated()),
                    node.lamport_clock,
                ],
            )
            .map_err(map_sql_err)?;
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(node.clone())
    }

    /// Commits a remote `NodeVersion` (preserving exact `node_id` and `version_id`), its `Blob`s,
    /// and its `VersionExtent`s. If `update_current` is `true`, points `nodes.current_version_id`
    /// at `version.version_id` (used when remote wins; pass `false` to preserve a losing version in history).
    pub fn apply_remote_file_version(
        &self,
        node: &Node,
        version: &NodeVersion,
        blobs: &[Blob],
        extents: &[VersionExtent],
        update_current: bool,
    ) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        for blob in blobs {
            insert_blob_conn(&tx, blob)?;
        }
        ensure_extents_not_pending_delete_conn(&tx, extents)?;

        let existing = get_node_conn(&tx, node.node_id)?;
        if existing.is_none() || update_current {
            validate_entry_name(&node.name)?;
            let pid = node
                .parent_id
                .ok_or_else(|| TmError::InvalidInput("file node must have a parent_id".into()))?;
            let parent = get_node_conn(&tx, pid)?
                .ok_or_else(|| TmError::NotFound(format!("parent directory {pid}")))?;
            if !parent.is_dir {
                return Err(TmError::InvalidInput(format!(
                    "parent node {pid} is not a directory"
                )));
            }
            if node.deleted_at.is_none()
                && let Some(other) = find_active_child_ci(&tx, pid, &node.name)?
                && other.node_id != node.node_id
            {
                return Err(TmError::Conflict(format!(
                    "active entry '{}' already exists under {pid}",
                    node.name
                )));
            }
        }
        if existing.is_none() {
            tx.execute(
                "INSERT INTO nodes
                 (node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock)
                 VALUES (?1, ?2, ?3, 0, NULL, ?4, ?5, ?6, ?7, ?8)",
                params![
                    node.node_id.to_hyphenated(),
                    node.parent_id.map(|p| p.to_hyphenated()),
                    &node.name,
                    node.created_at,
                    node.updated_at,
                    node.deleted_at,
                    node.orig_parent_id.map(|p| p.to_hyphenated()),
                    node.lamport_clock,
                ],
            )
            .map_err(map_sql_err)?;
        }
        tx.execute(
            "INSERT OR IGNORE INTO node_versions
             (version_id, node_id, content_hash, plain_size, mtime, device_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                version.version_id.to_hyphenated(),
                version.node_id.to_hyphenated(),
                version.content_hash.as_slice(),
                version.plain_size as i64,
                version.mtime,
                version.device_id.to_hyphenated(),
                version.created_at,
            ],
        )
        .map_err(map_sql_err)?;
        for ext in extents {
            tx.execute(
                "INSERT OR REPLACE INTO version_extents (version_id, seq, blob_id, blob_offset, cipher_len, plain_len)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    ext.version_id.to_hyphenated(),
                    ext.seq as i64,
                    ext.blob_id.to_hyphenated(),
                    ext.blob_offset as i64,
                    ext.cipher_len as i64,
                    ext.plain_len as i64,
                ],
            )
            .map_err(map_sql_err)?;
        }
        if update_current {
            tx.execute(
                "UPDATE nodes SET parent_id = ?2, name = ?3, current_version_id = ?4, updated_at = ?5,
                 deleted_at = ?6, orig_parent_id = ?7, lamport_clock = ?8 WHERE node_id = ?1",
                params![
                    node.node_id.to_hyphenated(),
                    node.parent_id.map(|p| p.to_hyphenated()),
                    &node.name,
                    version.version_id.to_hyphenated(),
                    node.updated_at,
                    node.deleted_at,
                    node.orig_parent_id.map(|p| p.to_hyphenated()),
                    node.lamport_clock,
                ],
            )
            .map_err(map_sql_err)?;
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(())
    }

    /// Removes a specific historical version record and its extents (never deletes a node's current version).
    pub fn delete_version_if_not_current(&self, version_id: VersionId) -> Result<bool> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let is_current: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM nodes WHERE current_version_id = ?1)",
                [version_id.to_hyphenated()],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        if is_current {
            return Ok(false);
        }
        tx.execute(
            "DELETE FROM version_extents WHERE version_id = ?1",
            [version_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
        let deleted = tx
            .execute(
                "DELETE FROM node_versions WHERE version_id = ?1",
                [version_id.to_hyphenated()],
            )
            .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(deleted > 0)
    }

    /// Fetches a specific `NodeVersion`.
    pub fn get_version(&self, version_id: VersionId) -> Result<Option<NodeVersion>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT version_id, node_id, content_hash, plain_size, mtime, device_id, created_at
             FROM node_versions WHERE version_id = ?1",
            [version_id.to_hyphenated()],
            row_to_version,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Returns the ordered list of `VersionExtent` segments composing `version_id`.
    pub fn get_version_extents(&self, version_id: VersionId) -> Result<Vec<VersionExtent>> {
        let conn = self.lock()?;
        get_version_extents_conn(&conn, version_id)
    }

    /// Lists all historical versions for `node_id`, newest first.
    pub fn list_versions(&self, node_id: NodeId) -> Result<Vec<NodeVersion>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT version_id, node_id, content_hash, plain_size, mtime, device_id, created_at
                 FROM node_versions WHERE node_id = ?1 ORDER BY created_at DESC, version_id DESC",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([node_id.to_hyphenated()], row_to_version)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Restores a previous version of `node_id` via an instant metadata pointer swap.
    pub fn restore_version(
        &self,
        node_id: NodeId,
        version_id: VersionId,
        updated_at: i64,
        lamport_clock: i64,
    ) -> Result<Node> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let mut node = get_node_conn(&tx, node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        let belongs: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM node_versions WHERE version_id = ?1 AND node_id = ?2)",
                params![version_id.to_hyphenated(), node_id.to_hyphenated()],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        if !belongs {
            return Err(TmError::NotFound(format!(
                "version {version_id} for node {node_id}"
            )));
        }
        node.current_version_id = Some(version_id);
        node.updated_at = updated_at;
        node.lamport_clock = lamport_clock;
        tx.execute(
            "UPDATE nodes SET current_version_id = ?2, updated_at = ?3, lamport_clock = ?4 WHERE node_id = ?1",
            params![
                node.node_id.to_hyphenated(),
                version_id.to_hyphenated(),
                updated_at,
                lamport_clock,
            ],
        )
        .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(node)
    }

    /// Prunes non-current file versions exceeding `max_versions` or older than `retention_days`.
    ///
    /// Never removes a node's `current_version_id`. Returns pruned `VersionId`s.
    pub fn prune_versions(
        &self,
        max_versions: u32,
        retention_days: u32,
        now_ms: i64,
    ) -> Result<Vec<VersionId>> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let cutoff_ms = if retention_days > 0 {
            Some(now_ms.saturating_sub(i64::from(retention_days) * 86_400_000))
        } else {
            None
        };

        let file_nodes: Vec<(NodeId, Option<VersionId>)> = {
            let mut stmt = tx
                .prepare("SELECT node_id, current_version_id FROM nodes WHERE is_dir = 0")
                .map_err(map_sql_err)?;
            let rows = stmt
                .query_map([], |r| {
                    let nid: String = r.get(0)?;
                    let cv: Option<String> = r.get(1)?;
                    Ok((parse_id(&nid, "node_id")?, parse_opt_id(cv, "current_version_id")?))
                })
                .map_err(map_sql_err)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_sql_err)?);
            }
            out
        };

        let mut to_prune = Vec::new();
        let max_keep_extra = max_versions.saturating_sub(1) as usize;

        for (nid, current_vid) in file_nodes {
            let mut stmt = tx
                .prepare(
                    "SELECT version_id, created_at FROM node_versions
                     WHERE node_id = ?1 ORDER BY created_at DESC, version_id DESC",
                )
                .map_err(map_sql_err)?;
            let rows = stmt
                .query_map([nid.to_hyphenated()], |r| {
                    let vs: String = r.get(0)?;
                    let ts: i64 = r.get(1)?;
                    Ok((parse_id::<VersionId>(&vs, "version_id")?, ts))
                })
                .map_err(map_sql_err)?;

            let mut kept_non_current = 0usize;
            for item in rows {
                let (vid, created_at) = item.map_err(map_sql_err)?;
                if Some(vid) == current_vid {
                    continue;
                }
                let over_count = max_versions > 0 && kept_non_current >= max_keep_extra;
                let too_old = cutoff_ms.is_some_and(|c| created_at < c);
                if over_count || too_old {
                    to_prune.push(vid);
                } else {
                    kept_non_current += 1;
                }
            }
        }

        for vid in &to_prune {
            let s = vid.to_hyphenated();
            tx.execute("DELETE FROM version_extents WHERE version_id = ?1", [&s])
                .map_err(map_sql_err)?;
            tx.execute("DELETE FROM node_versions WHERE version_id = ?1", [&s])
                .map_err(map_sql_err)?;
        }

        tx.commit().map_err(map_sql_err)?;
        Ok(to_prune)
    }

    /// Looks up an existing live version matching `content_hash` for zero-upload deduplication.
    ///
    /// A match is live only when every referenced blob either has `tg_msg_id > 0` or is tracked
    /// inside `pending_packs`.
    pub fn find_dedup_by_hash(
        &self,
        content_hash: &[u8; TM2B_HASH_SIZE],
    ) -> Result<Option<DedupMatch>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT version_id, plain_size FROM node_versions
                 WHERE content_hash = ?1 ORDER BY created_at DESC",
            )
            .map_err(map_sql_err)?;
        let mut rows = stmt
            .query([content_hash.as_slice()])
            .map_err(map_sql_err)?;

        while let Some(row) = rows.next().map_err(map_sql_err)? {
            let vid_s: String = row.get(0).map_err(map_sql_err)?;
            let plain_size: i64 = row.get(1).map_err(map_sql_err)?;
            let version_id: VersionId = parse_id(&vid_s, "version_id").map_err(map_sql_err)?;
            let extents = get_version_extents_conn(&conn, version_id)?;
            if plain_size == 0 && extents.is_empty() {
                return Ok(Some(DedupMatch {
                    version_id,
                    plain_size: 0,
                    extents,
                }));
            }
            if extents.is_empty() {
                continue;
            }
            let mut all_live = true;
            for ext in &extents {
                let is_live: bool = conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM blobs b
                             WHERE b.blob_id = ?1
                               AND (b.tg_msg_id > 0 OR EXISTS(SELECT 1 FROM pending_packs p WHERE p.blob_id = b.blob_id))
                         )",
                        [ext.blob_id.to_hyphenated()],
                        |r| r.get(0),
                    )
                    .map_err(map_sql_err)?;
                if !is_live {
                    all_live = false;
                    break;
                }
            }
            if all_live {
                return Ok(Some(DedupMatch {
                    version_id,
                    plain_size: plain_size.max(0) as u64,
                    extents,
                }));
            }
        }
        Ok(None)
    }
}

pub(crate) fn get_version_extents_conn(
    conn: &Connection,
    version_id: VersionId,
) -> Result<Vec<VersionExtent>> {
    let mut stmt = conn
        .prepare(
            "SELECT version_id, seq, blob_id, blob_offset, cipher_len, plain_len
             FROM version_extents WHERE version_id = ?1 ORDER BY seq ASC",
        )
        .map_err(map_sql_err)?;
    let rows = stmt
        .query_map([version_id.to_hyphenated()], row_to_extent)
        .map_err(map_sql_err)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(map_sql_err)?);
    }
    Ok(out)
}
