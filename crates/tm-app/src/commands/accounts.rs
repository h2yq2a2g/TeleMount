//! Accounts, multi-account mirroring, `.tm2db` snapshots, and maintenance Tauri commands.

use std::sync::Arc;

use tauri::State;
use tm_core::{
    AccountId, AccountRole, BackupSnapshotInfo, CompactReport, MirrorStatus, OrphanReport, TmError,
    VerifyReport,
};

use crate::dto::{AccountSummary, IpcResult, parse_ipc_id, to_ipc_err};
use crate::state::AppState;

#[tauri::command]
pub fn list_accounts(state: State<'_, Arc<AppState>>) -> IpcResult<Vec<AccountSummary>> {
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    let active = state.active_runtime();
    let accounts = db.list_accounts().map_err(to_ipc_err)?;
    Ok(accounts
        .into_iter()
        .map(|a| {
            let connected = active.as_ref().is_some_and(|rt| {
                rt.engine
                    .tg_pool()
                    .get(a.account_id)
                    .is_some_and(|t| t.connection_state().is_connected())
            });
            AccountSummary {
                account_id: a.account_id,
                role: a.role,
                label: a.label,
                phone_hint: a.phone_hint,
                channel_id: a.channel_id,
                channel_title: a.channel_title,
                enabled: a.enabled,
                connected,
                created_at: a.created_at,
            }
        })
        .collect())
}

#[tauri::command]
pub fn get_mirror_status(state: State<'_, Arc<AppState>>) -> IpcResult<MirrorStatus> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine.mirror_status().map_err(to_ipc_err)
}

#[tauri::command]
pub async fn sync_all_mirrors(state: State<'_, Arc<AppState>>) -> IpcResult<()> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let _ = rt.engine.sync_all_mirrors().await.map_err(to_ipc_err)?;
    Ok(())
}

#[tauri::command]
pub fn promote_backup_account(
    state: State<'_, Arc<AppState>>,
    account_id: String,
) -> IpcResult<MirrorStatus> {
    let aid: AccountId = parse_ipc_id(&account_id, "account_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let outcome = rt
        .engine
        .promote_backup_to_primary(aid)
        .map_err(to_ipc_err)?;
    let mut status = rt.engine.mirror_status().map_err(to_ipc_err)?;
    if outcome.pending_blobs_before_promote > 0
        && let Some(primary) = status.accounts.iter_mut().find(|a| a.account_id == aid)
        && primary.last_error.is_none()
    {
        primary.last_error = Some(format!(
            "{} blob(s) had not mirrored before promotion",
            outcome.pending_blobs_before_promote
        ));
    }
    Ok(status)
}

#[tauri::command]
pub async fn remove_account(
    state: State<'_, Arc<AppState>>,
    account_id: String,
) -> IpcResult<MirrorStatus> {
    let aid: AccountId = parse_ipc_id(&account_id, "account_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let acc = rt
        .db
        .get_account(aid)
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::NotFound(format!("account {aid}"))))?;
    if acc.role == AccountRole::Primary {
        return Err(to_ipc_err(TmError::InvalidInput(
            "cannot remove the primary account; promote a backup first".into(),
        )));
    }
    if let Some(tr) = rt.engine.tg_pool().remove(aid) {
        tr.shutdown().await;
    }
    rt.db.delete_account(aid).map_err(to_ipc_err)?;
    rt.engine.mirror_status().map_err(to_ipc_err)
}

#[tauri::command]
pub async fn create_backup_snapshot(
    state: State<'_, Arc<AppState>>,
) -> IpcResult<BackupSnapshotInfo> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine.create_checkpoint_snapshot().await.map_err(to_ipc_err)
}

#[tauri::command]
pub async fn compact_packs(state: State<'_, Arc<AppState>>) -> IpcResult<CompactReport> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine.compact_packs(None).await.map_err(to_ipc_err)
}

#[tauri::command]
pub fn scan_orphans(state: State<'_, Arc<AppState>>) -> IpcResult<OrphanReport> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine.scan_orphans().map_err(to_ipc_err)
}

#[tauri::command]
pub async fn clean_orphans(state: State<'_, Arc<AppState>>) -> IpcResult<OrphanReport> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine.clean_orphans().await.map_err(to_ipc_err)
}

#[tauri::command]
pub async fn verify_vault(state: State<'_, Arc<AppState>>) -> IpcResult<VerifyReport> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine.verify_vault().await.map_err(to_ipc_err)
}
