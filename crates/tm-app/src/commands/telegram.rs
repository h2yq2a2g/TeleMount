//! Telegram QR, Phone/OTP, 2FA, and private channel selection Tauri commands.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tauri::{AppHandle, State};
use tm_core::{AccountId, AccountRecord, AccountRole, SNAPSHOT_FILE_EXT, SNAPSHOT_FILE_PREFIX, TmError};
use tm_crypto::dpapi_protect;
use tm_engine::DbSessionPersistence;
use tm_tg::{ChannelInfo, GrammersConfig, GrammersTransport, QrPollResult, SignInOutcome, TgTransport};

use crate::bootstrap::unix_now_ms;
use crate::dto::{
    AccountSummary, ChannelSummary, IpcResult, QrLoginState, TgAuthStatus, TgAuthStep, to_ipc_err,
};
use crate::state::{AppState, PendingAuthSession, connect_account_transport};

const MAX_SNAPSHOT_PROBES: usize = 25;
const SNAPSHOT_PROBE_TIMEOUT: Duration = Duration::from_secs(4);

pub(crate) fn channel_sort_bucket(is_private: bool, is_megagroup: bool, can_post: bool) -> u8 {
    if is_private && can_post && !is_megagroup {
        0
    } else if can_post {
        1
    } else {
        2
    }
}

pub(crate) fn resolve_selected_access_hash(
    known_channels: &HashMap<i64, ChannelInfo>,
    channel_id: i64,
    raw_access_hash: &str,
) -> IpcResult<i64> {
    if let Some(known) = known_channels.get(&channel_id) {
        return Ok(known.access_hash);
    }
    raw_access_hash.trim().parse::<i64>().map_err(|e| {
        to_ipc_err(TmError::InvalidInput(format!(
            "invalid access_hash '{raw_access_hash}': {e}"
        )))
    })
}

fn channel_to_summary(ch: ChannelInfo, has_snapshot: bool) -> ChannelSummary {
    ChannelSummary {
        channel_id: ch.channel_id,
        access_hash: ch.access_hash.to_string(),
        title: ch.title,
        is_private: ch.username.is_none(),
        is_megagroup: ch.is_megagroup,
        can_post: ch.can_post,
        has_snapshot,
    }
}

fn mask_phone(phone: &str) -> String {
    let digits: Vec<char> = phone.trim().chars().collect();
    if digits.len() <= 4 {
        return "***".to_string();
    }
    let prefix: String = digits[..3.min(digits.len())].iter().collect();
    let suffix: String = digits[digits.len().saturating_sub(3)..].iter().collect();
    format!("{prefix}***{suffix}")
}

fn ensure_db_for_auth(state: &AppState) -> IpcResult<Arc<tm_db::Database>> {
    state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("storage must be configured before Telegram login".into())))
}

async fn create_auth_session(
    state: &AppState,
    api_id: i32,
    api_hash: String,
    role: AccountRole,
    label: Option<String>,
    phone_hint: Option<String>,
) -> IpcResult<(String, Arc<GrammersTransport>)> {
    let db = ensure_db_for_auth(state)?;
    let proxy_url = db
        .load_local_config()
        .map_err(to_ipc_err)?
        .and_then(|c| c.proxy_url);
    let account_id = AccountId::new();
    let persistence = Arc::new(DbSessionPersistence::new(Arc::clone(&db), account_id));
    let mut cfg = GrammersConfig::new(account_id, api_id, api_hash.clone());
    cfg.proxy_url = proxy_url;
    let transport = Arc::new(
        GrammersTransport::connect(cfg, Arc::clone(&persistence) as Arc<dyn tm_tg::SessionPersistence>)
            .await
            .map_err(to_ipc_err)?,
    );
    let session_key = account_id.to_hyphenated();
    let label_str = label
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| match role {
            AccountRole::Primary => "Primary".to_string(),
            AccountRole::Backup => "Backup Mirror".to_string(),
        });

    let mut sessions = state.auth_sessions.lock().await;
    sessions.insert(
        session_key.clone(),
        PendingAuthSession {
            account_id,
            transport: Arc::clone(&transport),
            persistence,
            role,
            label: label_str,
            api_id,
            api_hash,
            phone_hint,
            step: TgAuthStep::WaitingQr,
            password_hint: None,
            known_channels: HashMap::new(),
        },
    );
    Ok((session_key, transport))
}

#[tauri::command]
pub async fn tg_start_qr_login(
    state: State<'_, Arc<AppState>>,
    api_id: i32,
    api_hash: String,
    role: AccountRole,
    label: Option<String>,
) -> IpcResult<QrLoginState> {
    let (session_key, transport) =
        create_auth_session(&state, api_id, api_hash, role, label, None).await?;
    let qr = match transport.start_qr_login().await {
        Ok(q) => q,
        Err(err) => {
            let _ = state.auth_sessions.lock().await.remove(&session_key);
            transport.shutdown().await;
            return Err(to_ipc_err(err));
        }
    };
    Ok(QrLoginState {
        session_key,
        svg: qr.data_uri,
        expires_at: qr.expires.saturating_mul(1_000),
        status: TgAuthStep::WaitingQr,
    })
}

#[tauri::command]
pub async fn tg_poll_qr_login(
    state: State<'_, Arc<AppState>>,
    session_key: String,
) -> IpcResult<TgAuthStatus> {
    let (transport, role) = {
        let sessions = state.auth_sessions.lock().await;
        let s = sessions
            .get(&session_key)
            .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;
        (Arc::clone(&s.transport), s.role)
    };

    let poll = transport.poll_qr_login().await.map_err(to_ipc_err)?;
    let mut sessions = state.auth_sessions.lock().await;
    let session = sessions
        .get_mut(&session_key)
        .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;

    match poll {
        QrPollResult::Pending(_) => Ok(TgAuthStatus {
            session_key,
            step: TgAuthStep::WaitingQr,
            password_hint: None,
            phone_masked: session.phone_hint.clone(),
            account_label: Some(session.label.clone()),
            error: None,
        }),
        QrPollResult::PasswordRequired { hint } => {
            session.step = TgAuthStep::PasswordRequired;
            session.password_hint = hint.clone();
            Ok(TgAuthStatus {
                session_key,
                step: TgAuthStep::PasswordRequired,
                password_hint: hint,
                phone_masked: session.phone_hint.clone(),
                account_label: Some(session.label.clone()),
                error: None,
            })
        }
        QrPollResult::Authorized(user) => {
            session.step = TgAuthStep::Authorized;
            let phone_masked = user.phone.as_deref().map(mask_phone);
            session.phone_hint = phone_masked.clone();
            if role == AccountRole::Primary
                && let Ok(mut g) = state.pending_primary_account.write()
            {
                *g = Some(session.account_id);
            }
            let display = user
                .username
                .map(|u| format!("@{u}"))
                .unwrap_or(user.first_name);
            Ok(TgAuthStatus {
                session_key,
                step: TgAuthStep::Authorized,
                password_hint: None,
                phone_masked,
                account_label: Some(display),
                error: None,
            })
        }
        QrPollResult::Expired => {
            session.step = TgAuthStep::Expired;
            Ok(TgAuthStatus {
                session_key,
                step: TgAuthStep::Expired,
                password_hint: None,
                phone_masked: None,
                account_label: None,
                error: Some("QR login token expired".into()),
            })
        }
    }
}

#[tauri::command]
pub async fn tg_send_phone_code(
    state: State<'_, Arc<AppState>>,
    api_id: i32,
    api_hash: String,
    phone: String,
    role: AccountRole,
    label: Option<String>,
) -> IpcResult<TgAuthStatus> {
    let masked = mask_phone(&phone);
    let (session_key, transport) =
        create_auth_session(&state, api_id, api_hash, role, label, Some(masked.clone())).await?;
    if let Err(err) = transport.request_login_code(&phone).await {
        let _ = state.auth_sessions.lock().await.remove(&session_key);
        transport.shutdown().await;
        return Err(to_ipc_err(err));
    }
    let mut sessions = state.auth_sessions.lock().await;
    if let Some(s) = sessions.get_mut(&session_key) {
        s.step = TgAuthStep::CodeSent;
    }
    Ok(TgAuthStatus {
        session_key,
        step: TgAuthStep::CodeSent,
        password_hint: None,
        phone_masked: Some(masked),
        account_label: None,
        error: None,
    })
}

#[tauri::command]
pub async fn tg_verify_phone_code(
    state: State<'_, Arc<AppState>>,
    session_key: String,
    code: String,
) -> IpcResult<TgAuthStatus> {
    let (transport, role) = {
        let sessions = state.auth_sessions.lock().await;
        let s = sessions
            .get(&session_key)
            .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;
        (Arc::clone(&s.transport), s.role)
    };

    let outcome = transport.sign_in_code(&code).await.map_err(to_ipc_err)?;
    let mut sessions = state.auth_sessions.lock().await;
    let session = sessions
        .get_mut(&session_key)
        .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;

    match outcome {
        SignInOutcome::Authorized(user) => {
            session.step = TgAuthStep::Authorized;
            if role == AccountRole::Primary
                && let Ok(mut g) = state.pending_primary_account.write()
            {
                *g = Some(session.account_id);
            }
            let display = user
                .username
                .map(|u| format!("@{u}"))
                .unwrap_or(user.first_name);
            Ok(TgAuthStatus {
                session_key,
                step: TgAuthStep::Authorized,
                password_hint: None,
                phone_masked: session.phone_hint.clone(),
                account_label: Some(display),
                error: None,
            })
        }
        SignInOutcome::PasswordRequired { hint } => {
            session.step = TgAuthStep::PasswordRequired;
            session.password_hint = hint.clone();
            Ok(TgAuthStatus {
                session_key,
                step: TgAuthStep::PasswordRequired,
                password_hint: hint,
                phone_masked: session.phone_hint.clone(),
                account_label: None,
                error: None,
            })
        }
        SignInOutcome::SignUpRequired => Err(to_ipc_err(TmError::AuthRequired(
            "this phone number is not registered on Telegram".into(),
        ))),
    }
}

#[tauri::command]
pub async fn tg_verify_2fa_password(
    state: State<'_, Arc<AppState>>,
    session_key: String,
    password: String,
) -> IpcResult<TgAuthStatus> {
    let (transport, role) = {
        let sessions = state.auth_sessions.lock().await;
        let s = sessions
            .get(&session_key)
            .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;
        (Arc::clone(&s.transport), s.role)
    };
    let user = transport.check_password(&password).await.map_err(to_ipc_err)?;
    let mut sessions = state.auth_sessions.lock().await;
    let session = sessions
        .get_mut(&session_key)
        .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;
    session.step = TgAuthStep::Authorized;
    if session.phone_hint.is_none() {
        session.phone_hint = user.phone.as_deref().map(mask_phone);
    }
    if role == AccountRole::Primary
        && let Ok(mut g) = state.pending_primary_account.write()
    {
        *g = Some(session.account_id);
    }
    let display = user
        .username
        .map(|u| format!("@{u}"))
        .unwrap_or(user.first_name);
    Ok(TgAuthStatus {
        session_key,
        step: TgAuthStep::Authorized,
        password_hint: None,
        phone_masked: session.phone_hint.clone(),
        account_label: Some(display),
        error: None,
    })
}

#[tauri::command]
pub async fn tg_list_channels(
    state: State<'_, Arc<AppState>>,
    session_key: String,
) -> IpcResult<Vec<ChannelSummary>> {
    let transport = {
        let sessions = state.auth_sessions.lock().await;
        Arc::clone(
            &sessions
                .get(&session_key)
                .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?
                .transport,
        )
    };
    let mut channels = transport.list_channels().await.map_err(to_ipc_err)?;
    {
        let mut sessions = state.auth_sessions.lock().await;
        if let Some(session) = sessions.get_mut(&session_key) {
            session.known_channels = channels
                .iter()
                .map(|c| (c.channel_id, c.clone()))
                .collect();
        }
    }

    channels.sort_by(|a, b| {
        let ba = channel_sort_bucket(a.username.is_none(), a.is_megagroup, a.can_post);
        let bb = channel_sort_bucket(b.username.is_none(), b.is_megagroup, b.can_post);
        (ba, a.title.to_lowercase(), a.channel_id).cmp(&(bb, b.title.to_lowercase(), b.channel_id))
    });

    // Only run single-RPC snapshot probes on the top writable private broadcast channels
    // so listing 200+ channels finishes quickly without scanning full message histories.
    let probe_targets: Vec<(usize, tm_tg::ChannelRef)> = channels
        .iter()
        .enumerate()
        .filter(|(_, ch)| channel_sort_bucket(ch.username.is_none(), ch.is_megagroup, ch.can_post) == 0)
        .take(MAX_SNAPSHOT_PROBES)
        .map(|(idx, ch)| (idx, ch.as_ref()))
        .collect();

    use futures::stream::{self, StreamExt};
    let probed: Vec<(usize, bool)> = stream::iter(probe_targets.into_iter().map(|(idx, ch_ref)| {
        let tr = Arc::clone(&transport);
        async move {
            let has_snapshot = tokio::time::timeout(
                SNAPSHOT_PROBE_TIMEOUT,
                tr.probe_channel_has_snapshot(ch_ref, SNAPSHOT_FILE_PREFIX, SNAPSHOT_FILE_EXT),
            )
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or(false);
            (idx, has_snapshot)
        }
    }))
    .buffer_unordered(4)
    .collect()
    .await;

    let mut has_snap = vec![false; channels.len()];
    for (idx, found) in probed {
        if let Some(slot) = has_snap.get_mut(idx) {
            *slot = found;
        }
    }

    let mut out: Vec<ChannelSummary> = channels
        .into_iter()
        .zip(has_snap)
        .map(|(ch, found)| channel_to_summary(ch, found))
        .collect();
    out.sort_by(|a, b| {
        let ba = channel_sort_bucket(a.is_private, a.is_megagroup, a.can_post);
        let bb = channel_sort_bucket(b.is_private, b.is_megagroup, b.can_post);
        (!a.has_snapshot, ba, a.title.to_lowercase(), a.channel_id).cmp(&(
            !b.has_snapshot,
            bb,
            b.title.to_lowercase(),
            b.channel_id,
        ))
    });
    Ok(out)
}

#[tauri::command]
pub async fn tg_create_private_channel(
    state: State<'_, Arc<AppState>>,
    session_key: String,
    title: String,
) -> IpcResult<ChannelSummary> {
    let transport = {
        let sessions = state.auth_sessions.lock().await;
        Arc::clone(
            &sessions
                .get(&session_key)
                .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?
                .transport,
        )
    };
    let ch = transport
        .create_private_channel(title.trim(), "TeleMount encrypted storage vault")
        .await
        .map_err(to_ipc_err)?;
    {
        let mut sessions = state.auth_sessions.lock().await;
        if let Some(session) = sessions.get_mut(&session_key) {
            session.known_channels.insert(ch.channel_id, ch.clone());
        }
    }
    Ok(channel_to_summary(ch, false))
}

pub(crate) fn commit_flushed_account_session(
    flush: impl FnOnce() -> tm_core::Result<()>,
    persistence: &DbSessionPersistence,
    record: AccountRecord,
) -> tm_core::Result<AccountRecord> {
    flush()?;
    if persistence.export_dpapi_bytes()?.is_empty() {
        return Err(TmError::Crypto(
            "Telegram session bytes were empty after flush".into(),
        ));
    }
    persistence.commit_to_account(record)
}

pub(crate) async fn attach_and_probe_account(
    engine: &tm_engine::StorageEngine,
    account_id: AccountId,
    role: AccountRole,
    live_tr: Arc<dyn TgTransport>,
) -> bool {
    let _ = crate::state::probe_account_auth(&live_tr, account_id).await;
    let connected = live_tr.connection_state().is_connected();
    engine.tg_pool().insert(account_id, role, live_tr);
    connected
}

#[tauri::command]
pub async fn tg_select_channel(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    session_key: String,
    channel_id: i64,
    access_hash: String,
    title: String,
) -> IpcResult<AccountSummary> {
    if channel_id == 0 {
        return Err(to_ipc_err(TmError::InvalidInput(
            "channel_id must be non-zero".into(),
        )));
    }
    let db = ensure_db_for_auth(&state)?;
    // Validate auth step, authoritative access_hash, & role uniqueness before removing the session.
    let (
        account_id,
        role,
        label,
        phone_hint,
        api_id,
        api_hash,
        resolved_access_hash,
        resolved_title,
        persistence,
        transport,
        replace_existing_primary,
    ) = {
        let sessions = state.auth_sessions.lock().await;
        let s = sessions
            .get(&session_key)
            .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;
        if s.step != TgAuthStep::Authorized {
            return Err(to_ipc_err(TmError::AuthRequired(
                "Telegram login must be authorized before selecting a channel".into(),
            )));
        }
        let mut replace_primary: Option<AccountRecord> = None;
        if s.role == AccountRole::Primary
            && let Some(existing_primary) = db.get_primary_account().map_err(to_ipc_err)?
            && existing_primary.account_id != s.account_id
        {
            // While onboarding is still incomplete (no vault key persisted and no active runtime),
            // allow replacing the pending primary account so users navigating Back from Step 3
            // can re-link or change channel without getting trapped by AlreadyExists.
            let onboarding_incomplete = db
                .get_local_kv(crate::state::KV_VAULT_MASTER_KEY_DPAPI)
                .map_err(to_ipc_err)?
                .is_none()
                && state.active_runtime().is_none();
            if !onboarding_incomplete {
                return Err(to_ipc_err(TmError::AlreadyExists(
                    "a primary Telegram account is already configured".into(),
                )));
            }
            replace_primary = Some(existing_primary);
        }
        let resolved_hash =
            resolve_selected_access_hash(&s.known_channels, channel_id, &access_hash)?;
        let resolved_title = if title.trim().is_empty() {
            s.known_channels
                .get(&channel_id)
                .map(|c| c.title.clone())
                .unwrap_or_default()
        } else {
            title
        };
        (
            s.account_id,
            s.role,
            s.label.clone(),
            s.phone_hint.clone(),
            s.api_id,
            s.api_hash.clone(),
            resolved_hash,
            resolved_title,
            Arc::clone(&s.persistence),
            Arc::clone(&s.transport),
            replace_primary,
        )
    };

    let dpapi_api_hash = dpapi_protect(api_hash.as_bytes()).map_err(to_ipc_err)?;
    let record = AccountRecord {
        account_id,
        role,
        label,
        phone_hint,
        api_id,
        dpapi_api_hash,
        dpapi_session: Vec::new(),
        channel_id,
        channel_access_hash: resolved_access_hash,
        channel_title: resolved_title,
        enabled: true,
        created_at: unix_now_ms(),
    };
    let committed = if let Some(old_primary) = replace_existing_primary {
        // Flush & verify session bytes BEFORE deleting the replaced primary row so failures leave DB intact.
        transport.flush_session().map_err(to_ipc_err)?;
        if persistence.export_dpapi_bytes().map_err(to_ipc_err)?.is_empty() {
            return Err(to_ipc_err(TmError::Crypto(
                "Telegram session bytes were empty after flush".into(),
            )));
        }
        db.delete_account(old_primary.account_id)
            .map_err(to_ipc_err)?;
        match persistence.commit_to_account(record) {
            Ok(c) => c,
            Err(err) => {
                let _ = db.upsert_account(&old_primary);
                return Err(to_ipc_err(err));
            }
        }
    } else {
        commit_flushed_account_session(|| transport.flush_session(), &persistence, record)
            .map_err(to_ipc_err)?
    };
    let _ = state.auth_sessions.lock().await.remove(&session_key);
    if role == AccountRole::Primary
        && let Ok(mut g) = state.pending_primary_account.write()
        && *g == Some(account_id)
    {
        *g = None;
    }
    transport.shutdown().await;

    let mut connected = false;
    if let Some(rt) = state.active_runtime() {
        let proxy = db
            .load_local_config()
            .map_err(to_ipc_err)?
            .and_then(|c| c.proxy_url);
        match connect_account_transport(&db, &committed, proxy).await {
            Ok(live_tr) => {
                connected = attach_and_probe_account(
                    &rt.engine,
                    committed.account_id,
                    committed.role,
                    live_tr,
                )
                .await;
                crate::state::emit_dashboard_event(Some(&app), &rt.engine, &rt.cf_handle);
            }
            Err(err) => {
                tracing::warn!(account_id = %committed.account_id, error = %err, "failed to attach newly selected account transport");
            }
        }
    }

    Ok(AccountSummary {
        account_id: committed.account_id,
        role: committed.role,
        label: committed.label,
        phone_hint: committed.phone_hint,
        channel_id: committed.channel_id,
        channel_title: committed.channel_title,
        enabled: committed.enabled,
        connected,
        created_at: committed.created_at,
    })
}

#[tauri::command]
pub async fn tg_cancel_auth(
    state: State<'_, Arc<AppState>>,
    session_key: String,
) -> IpcResult<()> {
    let removed = {
        let mut sessions = state.auth_sessions.lock().await;
        sessions.remove(&session_key)
    };
    if let Some(s) = removed {
        if let Ok(mut g) = state.pending_primary_account.write()
            && *g == Some(s.account_id)
        {
            *g = None;
        }
        s.transport.shutdown().await;
    }
    Ok(())
}
