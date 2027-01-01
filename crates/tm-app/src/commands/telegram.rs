//! Telegram QR, Phone/OTP, 2FA, and private channel selection Tauri commands.

use std::sync::Arc;

use tauri::State;
use tm_core::{AccountId, AccountRecord, AccountRole, SNAPSHOT_FILE_EXT, SNAPSHOT_FILE_PREFIX, TmError};
use tm_crypto::dpapi_protect;
use tm_engine::DbSessionPersistence;
use tm_tg::{GrammersConfig, GrammersTransport, ListDocsFilter, QrPollResult, SignInOutcome, TgTransport};

use crate::bootstrap::unix_now_ms;
use crate::dto::{
    AccountSummary, ChannelSummary, IpcResult, QrLoginState, TgAuthStatus, TgAuthStep, to_ipc_err,
};
use crate::state::{AppState, PendingAuthSession, connect_account_transport};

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
    let channels = transport.list_channels().await.map_err(to_ipc_err)?;
    use futures::stream::{self, StreamExt};
    let out: Vec<ChannelSummary> = stream::iter(channels.into_iter().map(|ch| {
        let tr = Arc::clone(&transport);
        async move {
            let has_snapshot = tr
                .list_channel_docs(
                    ch.as_ref(),
                    &ListDocsFilter {
                        prefix: Some(SNAPSHOT_FILE_PREFIX.to_string()),
                        min_msg_id: 0,
                        max_msg_id: 0,
                        limit: 5,
                    },
                )
                .await
                .map(|docs| docs.iter().any(|d| d.file_name.ends_with(SNAPSHOT_FILE_EXT)))
                .unwrap_or(false);
            ChannelSummary {
                channel_id: ch.channel_id,
                access_hash: ch.access_hash,
                title: ch.title,
                is_private: ch.username.is_none(),
                has_snapshot,
            }
        }
    }))
    .buffer_unordered(4)
    .collect()
    .await;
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
    Ok(ChannelSummary {
        channel_id: ch.channel_id,
        access_hash: ch.access_hash,
        title: ch.title,
        is_private: ch.username.is_none(),
        has_snapshot: false,
    })
}

#[tauri::command]
pub async fn tg_select_channel(
    state: State<'_, Arc<AppState>>,
    session_key: String,
    channel_id: i64,
    access_hash: i64,
    title: String,
) -> IpcResult<AccountSummary> {
    if channel_id == 0 {
        return Err(to_ipc_err(TmError::InvalidInput(
            "channel_id must be non-zero".into(),
        )));
    }
    let db = ensure_db_for_auth(&state)?;
    // Validate auth step & role uniqueness before removing the session (keeps retryable on error).
    let (account_id, role, label, phone_hint, api_id, api_hash, persistence, transport) = {
        let sessions = state.auth_sessions.lock().await;
        let s = sessions
            .get(&session_key)
            .ok_or_else(|| to_ipc_err(TmError::NotFound("auth session not found".into())))?;
        if s.step != TgAuthStep::Authorized {
            return Err(to_ipc_err(TmError::AuthRequired(
                "Telegram login must be authorized before selecting a channel".into(),
            )));
        }
        if s.role == AccountRole::Primary
            && let Some(existing_primary) = db.get_primary_account().map_err(to_ipc_err)?
            && existing_primary.account_id != s.account_id
        {
            return Err(to_ipc_err(TmError::AlreadyExists(
                "a primary Telegram account is already configured".into(),
            )));
        }
        (
            s.account_id,
            s.role,
            s.label.clone(),
            s.phone_hint.clone(),
            s.api_id,
            s.api_hash.clone(),
            Arc::clone(&s.persistence),
            Arc::clone(&s.transport),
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
        channel_access_hash: access_hash,
        channel_title: title,
        enabled: true,
        created_at: unix_now_ms(),
    };
    let committed = persistence.commit_to_account(record).map_err(to_ipc_err)?;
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
                rt.engine
                    .tg_pool()
                    .insert(committed.account_id, committed.role, live_tr);
                connected = true;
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
