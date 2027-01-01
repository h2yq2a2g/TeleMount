//! Real MTProto transport built on `grammers` 0.12.0.
//!
//! Features:
//! - Custom `PersistedSession` (DPAPI + SQLite via `SessionPersistence`, zero plaintext session files)
//! - QR Login (`auth.exportLoginToken` / `auth.importLoginToken` + SVG), Phone/OTP, and 2FA Cloud Password
//! - Parallel MTProto uploads (`upload.saveBigFilePart` / `saveFilePart`) with bounded
//!   `FuturesUnordered` workers (`1..=16`), 512 KiB chunks, resumable `skip_parts` (with `file_id`),
//!   live `RateLimiter`, `FloodWait` auto-sleep, transient retry/backoff, and `TransferTracker`
//! - DC-aware random-offset downloads (`upload.getFile`) with 4 KiB/512 KiB alignment and automatic
//!   `FILE_REFERENCE_EXPIRED` refresh via `channels.getMessages`
//! - Batched server-side mirroring via raw TL `messages.forwardMessages(drop_author = true)`

use std::collections::{HashMap, HashSet};
use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::stream::{FuturesUnordered, StreamExt};
use grammers_client::client::PasswordToken;
use grammers_client::{Client, SignInError};
use grammers_mtsender::{ConnectionParams, InvocationError, NoRetries, SenderPool, SenderPoolHandle};
use grammers_session::Session;
use grammers_session::types::{ChannelKind, PeerAuth, PeerInfo, UpdateState, UpdatesState};
use grammers_session::updates::UpdatesLike;
use grammers_tl_types as tl;
use rand::TryRng;
use rand::rngs::SysRng;
use tm_core::{AccountId, Result, TmError, TransferDirection};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use zeroize::{Zeroize, Zeroizing};

use crate::error::{
    file_migrate_dc_id, flood_wait_seconds, is_file_location_refreshable, is_transient_rpc_error,
    is_unauthorized, map_invocation_error, map_sign_in_error, migrate_dc_id,
};
use crate::md5::Md5;
use crate::proxy::{ProxyScheme, validate_proxy_url, validate_socks5_credentials};
use crate::qr::build_qr_login_token;
use crate::ratelimit::RateLimiter;
use crate::session::{PersistedSession, SessionPersistence};
use crate::tracker::TransferTracker;
use crate::transport::{BoxFuture, TgTransport};
use crate::types::{
    AuthUserInfo, BIG_FILE_THRESHOLD_BYTES, ChannelInfo, ChannelRef, ConnectionState, DocLocator,
    ListDocsFilter, MAX_DELETE_BATCH_SIZE, MAX_FORWARD_BATCH_SIZE, MAX_UPLOAD_PART_SIZE,
    MAX_UPLOAD_PARTS_PREMIUM, QrLoginToken, QrPollResult, SignInOutcome, UploadRequest,
    UploadedDoc, align_get_file_window,
};

const MAX_FILE_REF_REFRESH_RETRIES: usize = 2;
const MAX_FOREIGN_DC_AUTH_RETRIES: usize = 2;
const MAX_FILE_MIGRATE_RETRIES: usize = 4;
const MAX_HOME_MIGRATE_RETRIES: usize = 4;
const MAX_QR_MIGRATE_RETRIES: usize = 4;
const MAX_FLOOD_WAIT_RETRIES: usize = 6;
const MAX_TRANSIENT_RETRIES: usize = 3;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const HISTORY_PAGE_SIZE: i32 = 100;
const MAX_HISTORY_PAGES: usize = 5_000;
const DIALOGS_PAGE_SIZE: i32 = 100;
const MAX_DIALOGS_PAGES_PER_FOLDER: usize = 100;

/// Configuration for connecting a [`GrammersTransport`] instance.
#[derive(Clone)]
pub struct GrammersConfig {
    pub account_id: AccountId,
    pub api_id: i32,
    pub api_hash: String,
    pub proxy_url: Option<String>,
    pub up_limit_kbps: u64,
    pub down_limit_kbps: u64,
    pub device_model: String,
    pub system_version: String,
    pub app_version: String,
    /// Maximum `FLOOD_WAIT` delay (in seconds) that auto-sleeps instead of returning an error.
    pub flood_wait_auto_sleep_max_secs: u64,
}

impl GrammersConfig {
    pub fn new(account_id: AccountId, api_id: i32, api_hash: impl Into<String>) -> Self {
        Self {
            account_id,
            api_id,
            api_hash: api_hash.into(),
            proxy_url: None,
            up_limit_kbps: 0,
            down_limit_kbps: 0,
            device_model: "TeleMount Desktop".to_string(),
            system_version: "Windows".to_string(),
            app_version: env!("CARGO_PKG_VERSION").to_string(),
            flood_wait_auto_sleep_max_secs: 300,
        }
    }
}

impl std::fmt::Debug for GrammersConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrammersConfig")
            .field("account_id", &self.account_id)
            .field("api_id", &self.api_id)
            .field("api_hash", &"<redacted>")
            .field(
                "proxy_url",
                &self.proxy_url.as_ref().map(|_| "<configured>"),
            )
            .field("up_limit_kbps", &self.up_limit_kbps)
            .field("down_limit_kbps", &self.down_limit_kbps)
            .finish()
    }
}

impl Drop for GrammersConfig {
    fn drop(&mut self) {
        self.api_hash.zeroize();
        if let Some(ref mut proxy) = self.proxy_url {
            proxy.zeroize();
        }
    }
}

struct PhoneLoginToken {
    phone: String,
    phone_code_hash: String,
}

struct PendingAuth {
    login_token: Option<PhoneLoginToken>,
    pre_authorized_user: Option<AuthUserInfo>,
    password_token: Option<PasswordToken>,
    password_required: bool,
    qr_token: Option<QrLoginToken>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CachedDocCoords {
    file_id: i64,
    access_hash: i64,
    dc_id: i32,
    file_ref: Vec<u8>,
}

type DocCoordsCache = Arc<Mutex<HashMap<(i64, i64), CachedDocCoords>>>;

#[derive(Debug, Default)]
struct ForeignDcAuthEpochs {
    epochs: HashMap<(i32, i32), u64>,
}

impl ForeignDcAuthEpochs {
    fn current_epoch(&self, home_dc: i32, target_dc: i32) -> u64 {
        self.epochs.get(&(home_dc, target_dc)).copied().unwrap_or(0)
    }

    fn already_refreshed(&self, home_dc: i32, target_dc: i32, observed_epoch: u64) -> bool {
        self.current_epoch(home_dc, target_dc) > observed_epoch
    }

    fn record_completed(&mut self, home_dc: i32, target_dc: i32) -> u64 {
        let entry = self.epochs.entry((home_dc, target_dc)).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    fn clear(&mut self) {
        self.epochs.clear();
    }
}

enum RawInvokeError {
    Invocation(InvocationError),
    Tm(TmError),
}

impl RawInvokeError {
    fn is_rpc(&self, name: &str) -> bool {
        matches!(self, Self::Invocation(err) if err.is(name))
    }

    fn into_tm_error(self) -> TmError {
        match self {
            Self::Invocation(err) => map_invocation_error(err),
            Self::Tm(err) => err,
        }
    }
}

/// Live Telegram MTProto transport backed by `grammers` 0.12.0.
pub struct GrammersTransport {
    account_id: AccountId,
    api_id: i32,
    api_hash: Zeroizing<String>,
    flood_wait_max_secs: u64,
    session: Arc<PersistedSession>,
    sender_handle: SenderPoolHandle,
    client: Client,
    runner_task: AsyncMutex<Option<JoinHandle<()>>>,
    updates_task: AsyncMutex<Option<JoinHandle<()>>>,
    qr_update_ready: Arc<AtomicBool>,
    state: Arc<Mutex<ConnectionState>>,
    up_limiter: RateLimiter,
    down_limiter: RateLimiter,
    tracker: TransferTracker,
    auth_pending: AsyncMutex<PendingAuth>,
    /// In-memory cache of refreshed `(channel_id, msg_id) -> (file_id, access_hash, dc_id, file_ref)`.
    doc_coords_cache: DocCoordsCache,
    /// Per-`(home_dc, target_dc)` foreign-DC auth copy epochs for coalescing concurrent refreshes.
    auth_dc_epochs: Mutex<ForeignDcAuthEpochs>,
    /// Serializes foreign-DC `ExportAuthorization`/`ImportAuthorization` exchanges.
    auth_copied_dcs: AsyncMutex<()>,
}

impl GrammersTransport {
    /// Connects a `grammers` `SenderPool` using the provided `SessionPersistence` backend.
    ///
    /// Supports `socks5://` and `socks5h://` natively via `grammers-mtsender`'s `proxy` feature.
    /// Telegram DC targets are numeric `SocketAddr`s, so `socks5h://` is normalized to `socks5://`.
    /// Unsupported schemes (`socks4`, `socks4a`, `http`, `https`) return `TmError::Configuration`
    /// instead of silently bypassing the proxy.
    pub async fn connect(
        mut config: GrammersConfig,
        persistence: Arc<dyn SessionPersistence>,
    ) -> Result<Self> {
        let api_hash = Zeroizing::new(std::mem::take(&mut config.api_hash));
        let raw_proxy = config.proxy_url.take().map(Zeroizing::new);
        if config.api_id <= 0 || api_hash.trim().is_empty() {
            return Err(TmError::InvalidInput(
                "Telegram api_id and api_hash are required".into(),
            ));
        }
        let proxy_url = match raw_proxy.as_deref() {
            Some(proxy) => Some(resolve_grammers_proxy_url(proxy.as_str())?),
            None => None,
        };

        let session = Arc::new(PersistedSession::load(persistence)?);
        let params = ConnectionParams {
            device_model: std::mem::take(&mut config.device_model),
            system_version: std::mem::take(&mut config.system_version),
            app_version: std::mem::take(&mut config.app_version),
            proxy_url,
            // Handle FloodWait and transient retries inside GrammersTransport so every event is
            // recorded in TransferTracker's bounded ring buffer.
            retry_policy: Box::new(NoRetries),
            ..Default::default()
        };

        let pool = SenderPool::with_configuration(Arc::clone(&session), config.api_id, params);
        let sender_handle = pool.handle.thin.clone();
        let client = Client::new(pool.handle);
        let runner_task = tokio::spawn(pool.runner.run());
        let qr_update_ready = Arc::new(AtomicBool::new(false));
        let updates_flag = Arc::clone(&qr_update_ready);
        let mut updates_rx = pool.updates;
        let updates_task = tokio::spawn(async move {
            while let Some(update) = updates_rx.recv().await {
                if updates_like_has_login_token(&update) {
                    updates_flag.store(true, Ordering::Release);
                }
            }
        });

        Ok(Self {
            account_id: config.account_id,
            api_id: config.api_id,
            api_hash,
            flood_wait_max_secs: config.flood_wait_auto_sleep_max_secs,
            session,
            sender_handle,
            client,
            runner_task: AsyncMutex::new(Some(runner_task)),
            updates_task: AsyncMutex::new(Some(updates_task)),
            qr_update_ready,
            state: Arc::new(Mutex::new(ConnectionState::Connecting)),
            up_limiter: RateLimiter::new_kbps(config.up_limit_kbps),
            down_limiter: RateLimiter::new_kbps(config.down_limit_kbps),
            tracker: TransferTracker::new(),
            auth_pending: AsyncMutex::new(PendingAuth {
                login_token: None,
                pre_authorized_user: None,
                password_token: None,
                password_required: false,
                qr_token: None,
            }),
            doc_coords_cache: Arc::new(Mutex::new(HashMap::new())),
            auth_dc_epochs: Mutex::new(ForeignDcAuthEpochs::default()),
            auth_copied_dcs: AsyncMutex::new(()),
        })
    }

    pub fn account_id(&self) -> AccountId {
        self.account_id
    }

    /// Exports a serialized snapshot of the current `PersistedSession` (`TM2S` v1 bytes).
    pub fn export_session_bytes(&self) -> Result<Vec<u8>> {
        self.session.export_bytes()
    }

    /// Explicitly flushes the current in-memory session snapshot to `SessionPersistence`.
    pub fn flush_session(&self) -> Result<()> {
        self.session.flush()
    }

    /// Returns the authenticated Telegram user profile if currently signed in.
    pub async fn current_user(&self) -> Result<Option<AuthUserInfo>> {
        match self
            .invoke_home_idempotent(
                "users.getUsers",
                &tl::functions::users::GetUsers {
                    id: vec![tl::enums::InputUser::UserSelf],
                },
            )
            .await
        {
            Ok(users) => {
                for user in users {
                    if let tl::enums::User::User(u) = user {
                        self.update_state(set_state_if_not_disconnected(ConnectionState::Connected));
                        return Ok(Some(AuthUserInfo {
                            user_id: u.id,
                            first_name: u.first_name.unwrap_or_default(),
                            last_name: u.last_name,
                            username: u.username,
                            phone: u.phone,
                        }));
                    }
                }
                Ok(None)
            }
            Err(TmError::AuthRequired(_)) => {
                self.update_state(set_state_if_not_disconnected(ConnectionState::Unauthorized));
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// Starts a Telegram QR login flow using raw TL `auth.exportLoginToken`.
    pub async fn start_qr_login(&self) -> Result<QrLoginToken> {
        {
            let mut pending = self.auth_pending.lock().await;
            pending.qr_token = None;
        }
        self.qr_update_ready.store(false, Ordering::Release);
        match self.poll_qr_login().await? {
            QrPollResult::Pending(qr) => Ok(qr),
            QrPollResult::PasswordRequired { .. } => Err(TmError::AuthRequired(
                "2FA cloud password required to complete login".into(),
            )),
            QrPollResult::Authorized(_) => Err(TmError::Conflict(
                "account is already authorized".into(),
            )),
            QrPollResult::Expired => Err(TmError::Telegram("exported QR token immediately expired".into())),
        }
    }

    /// Polls QR login status, caching the active token and only invoking `auth.exportLoginToken`
    /// when no cached token exists, when `Update::LoginToken` arrived via `pool.updates`, or
    /// when the cached token has reached/passed expiry.
    pub async fn poll_qr_login(&self) -> Result<QrPollResult> {
        let now = unix_now_secs();
        let cached = self.auth_pending.lock().await.qr_token.clone();
        let update_ready = self.qr_update_ready.swap(false, Ordering::AcqRel);

        if !qr_poll_needs_rpc(cached.as_ref(), update_ready, now)
            && let Some(tok) = cached
        {
            return Ok(QrPollResult::Pending(tok));
        }

        let req = tl::functions::auth::ExportLoginToken {
            api_id: self.api_id,
            api_hash: self.api_hash.as_str().to_string(),
            except_ids: Vec::new(),
        };

        let token_resp = match self
            .invoke_home_raw("auth.exportLoginToken", &req, true)
            .await
        {
            Ok(resp) => resp,
            Err(err) if err.is_rpc("SESSION_PASSWORD_NEEDED") => {
                self.clear_qr_cache().await;
                return self.prepare_2fa_prompt().await;
            }
            Err(err) => {
                if update_ready {
                    // Restore update flag so the next poll retries immediately instead of waiting for expiry.
                    self.qr_update_ready.store(true, Ordering::Release);
                }
                return Err(err.into_tm_error());
            }
        };

        self.handle_qr_login_response(token_resp).await
    }

    /// Calls raw TL `auth.importLoginToken` (handling DC migration with bounded cycle checks,
    /// token expiry, and `SESSION_PASSWORD_NEEDED` transitions into 2FA).
    pub async fn import_qr_token(&self, token: &[u8]) -> Result<QrPollResult> {
        let resp = match self
            .invoke_home_raw(
                "auth.importLoginToken",
                &tl::functions::auth::ImportLoginToken {
                    token: token.to_vec(),
                },
                true,
            )
            .await
        {
            Ok(r) => r,
            Err(err) if err.is_rpc("SESSION_PASSWORD_NEEDED") => {
                self.clear_qr_cache().await;
                return self.prepare_2fa_prompt().await;
            }
            Err(err) => return Err(err.into_tm_error()),
        };

        self.handle_qr_login_response(resp).await
    }

    async fn clear_qr_cache(&self) {
        self.auth_pending.lock().await.qr_token = None;
        self.qr_update_ready.store(false, Ordering::Release);
    }

    async fn handle_qr_login_response(
        &self,
        mut token_resp: tl::enums::auth::LoginToken,
    ) -> Result<QrPollResult> {
        let mut visited_dcs = HashSet::new();
        if let Ok(home_dc) = self.session.home_dc_id() {
            visited_dcs.insert(home_dc);
        }
        let mut migrate_hops = 0usize;

        while let tl::enums::auth::LoginToken::MigrateTo(mig) = token_resp {
            if mig.dc_id <= 0
                || migrate_hops >= MAX_QR_MIGRATE_RETRIES
                || !visited_dcs.insert(mig.dc_id)
            {
                return Err(TmError::Telegram(format!(
                    "rejected cyclic or excessive loginTokenMigrateTo (DC {})",
                    mig.dc_id
                )));
            }
            migrate_hops += 1;
            let prev_dc = self.session.home_dc_id().unwrap_or(0);
            self.switch_home_dc(prev_dc, mig.dc_id).await?;
            token_resp = match self
                .invoke_in_dc_raw_with_retry(
                    mig.dc_id,
                    "auth.importLoginToken",
                    &tl::functions::auth::ImportLoginToken { token: mig.token },
                    true,
                )
                .await
            {
                Ok(resp) => resp,
                Err(err) if err.is_rpc("SESSION_PASSWORD_NEEDED") => {
                    self.clear_qr_cache().await;
                    return self.prepare_2fa_prompt().await;
                }
                Err(err) => return Err(err.into_tm_error()),
            };
        }

        match token_resp {
            tl::enums::auth::LoginToken::Token(tok) => {
                let expires = i64::from(tok.expires);
                if expires <= unix_now_secs() {
                    self.clear_qr_cache().await;
                    return Ok(QrPollResult::Expired);
                }
                let qr = build_qr_login_token(tok.token, expires)?;
                self.auth_pending.lock().await.qr_token = Some(qr.clone());
                Ok(QrPollResult::Pending(qr))
            }
            tl::enums::auth::LoginToken::Success(ok) => {
                self.clear_qr_cache().await;
                match ok.authorization {
                    tl::enums::auth::Authorization::Authorization(auth) => {
                        let user = self.finalize_auth_user(auth.user).await?;
                        Ok(QrPollResult::Authorized(user))
                    }
                    tl::enums::auth::Authorization::SignUpRequired(_) => Err(TmError::AuthRequired(
                        "sign up with an official Telegram client first".into(),
                    )),
                }
            }
            tl::enums::auth::LoginToken::MigrateTo(_) => Err(TmError::Telegram(
                "unexpected repeated loginTokenMigrateTo".into(),
            )),
        }
    }

    /// Requests an OTP login code via SMS or another active Telegram client using raw
    /// `auth.sendCode` (safely handling `303 PHONE_MIGRATE`, `SentCode::Success`, and
    /// `SentCode::PaymentRequired` without panicking).
    pub async fn request_login_code(&self, phone: &str) -> Result<()> {
        let trimmed_phone = phone.trim().to_string();
        let req = tl::functions::auth::SendCode {
            phone_number: trimmed_phone.clone(),
            api_id: self.api_id,
            api_hash: self.api_hash.as_str().to_string(),
            settings: tl::types::CodeSettings {
                allow_flashcall: false,
                current_number: false,
                allow_app_hash: false,
                allow_missed_call: false,
                allow_firebase: false,
                logout_tokens: None,
                token: None,
                app_sandbox: None,
                unknown_number: false,
            }
            .into(),
        };

        let sent = self
            .invoke_home_raw("auth.sendCode", &req, false)
            .await
            .map_err(RawInvokeError::into_tm_error)?;

        match sent {
            tl::enums::auth::SentCode::Code(code) => {
                let mut pending = self.auth_pending.lock().await;
                pending.login_token = Some(PhoneLoginToken {
                    phone: trimmed_phone,
                    phone_code_hash: code.phone_code_hash,
                });
                pending.pre_authorized_user = None;
                pending.password_token = None;
                pending.password_required = false;
                pending.qr_token = None;
                Ok(())
            }
            tl::enums::auth::SentCode::Success(success) => match success.authorization {
                tl::enums::auth::Authorization::Authorization(auth) => {
                    let user = self.finalize_auth_user(auth.user).await?;
                    let mut pending = self.auth_pending.lock().await;
                    pending.login_token = None;
                    pending.pre_authorized_user = Some(user);
                    pending.password_token = None;
                    pending.password_required = false;
                    pending.qr_token = None;
                    Ok(())
                }
                tl::enums::auth::Authorization::SignUpRequired(_) => Err(TmError::AuthRequired(
                    "sign up with an official Telegram client first".into(),
                )),
            },
            tl::enums::auth::SentCode::PaymentRequired(pay) => {
                let mut pending = self.auth_pending.lock().await;
                pending.login_token = None;
                pending.pre_authorized_user = None;
                Err(map_sent_code_payment_required(&pay))
            }
        }
    }

    /// Submits the phone OTP verification code obtained after [`Self::request_login_code`].
    pub async fn sign_in_code(&self, code: &str) -> Result<SignInOutcome> {
        let (phone, phone_code_hash) = {
            let mut pending = self.auth_pending.lock().await;
            if let Some(user) = pending.pre_authorized_user.take() {
                return Ok(SignInOutcome::Authorized(user));
            }
            let login_token = pending.login_token.as_ref().ok_or_else(|| {
                TmError::AuthRequired("request_login_code must be called first".into())
            })?;
            (
                login_token.phone.clone(),
                login_token.phone_code_hash.clone(),
            )
        };

        let req = tl::functions::auth::SignIn {
            phone_number: phone,
            phone_code_hash,
            phone_code: Some(code.trim().to_string()),
            email_verification: None,
        };

        match self.invoke_home_raw("auth.signIn", &req, false).await {
            Ok(tl::enums::auth::Authorization::Authorization(auth)) => {
                let user = self.finalize_auth_user(auth.user).await?;
                let mut pending = self.auth_pending.lock().await;
                pending.login_token = None;
                pending.pre_authorized_user = None;
                pending.password_token = None;
                pending.password_required = false;
                pending.qr_token = None;
                Ok(SignInOutcome::Authorized(user))
            }
            Ok(tl::enums::auth::Authorization::SignUpRequired(_)) => {
                Ok(SignInOutcome::SignUpRequired)
            }
            Err(err) if err.is_rpc("SESSION_PASSWORD_NEEDED") => {
                let pw_token = self.fetch_validated_password_token().await?;
                let hint = pw_token.hint().map(str::to_string);
                let mut pending = self.auth_pending.lock().await;
                pending.login_token = None;
                pending.pre_authorized_user = None;
                pending.password_token = Some(pw_token);
                pending.password_required = true;
                Ok(SignInOutcome::PasswordRequired { hint })
            }
            Err(err) if err.is_rpc("PHONE_CODE_*") => {
                Err(TmError::InvalidInput("invalid verification code".into()))
            }
            Err(err) => Err(err.into_tm_error()),
        }
    }

    /// Completes login with a Telegram 2FA Cloud Password after `PasswordRequired`.
    pub async fn check_password(&self, password: &str) -> Result<AuthUserInfo> {
        let pw_token = {
            let mut pending = self.auth_pending.lock().await;
            if let Some(tok) = pending.password_token.take() {
                tok
            } else if pending.password_required {
                drop(pending);
                self.fetch_validated_password_token().await?
            } else {
                return Err(TmError::AuthRequired(
                    "no 2FA password challenge is pending".into(),
                ));
            }
        };

        match self.client.check_password(pw_token, password.as_bytes()).await {
            Ok(user) => {
                let mut pending = self.auth_pending.lock().await;
                pending.login_token = None;
                pending.pre_authorized_user = None;
                pending.password_token = None;
                pending.password_required = false;
                pending.qr_token = None;
                drop(pending);
                self.qr_update_ready.store(false, Ordering::Release);
                self.update_state(set_state_if_not_disconnected(ConnectionState::Connected));
                Ok(user_to_info(&user))
            }
            Err(SignInError::InvalidPassword(retry_token)) => {
                let mut pending = self.auth_pending.lock().await;
                pending.password_token = Some(retry_token);
                pending.password_required = true;
                Err(TmError::InvalidInput("invalid 2FA cloud password".into()))
            }
            Err(SignInError::Other(inner)) if is_unauthorized(&inner) => {
                self.auth_pending.lock().await.password_required = false;
                self.update_state(set_state_if_not_disconnected(ConnectionState::Unauthorized));
                Err(map_invocation_error(inner))
            }
            Err(err) => {
                // Preserve `password_required` so retries after transient errors (IO/timeout/
                // FLOOD_WAIT) re-fetch `account.getPassword` instead of stranding 2FA login.
                self.auth_pending.lock().await.password_required = true;
                Err(map_sign_in_error(err))
            }
        }
    }

    /// Logs out of Telegram, disconnects the runner, clears caches, and clears persisted session state.
    pub async fn logout(&self) -> Result<()> {
        if let Err(err) = self.client.sign_out().await {
            warn!(?err, "sign_out RPC returned error; clearing local session anyway");
        }
        // Disconnect and stop the runner before clearing so it cannot race and resurrect state.
        self.shutdown_runner().await;
        self.session.clear()?;
        {
            let mut pending = self.auth_pending.lock().await;
            pending.login_token = None;
            pending.pre_authorized_user = None;
            pending.password_token = None;
            pending.password_required = false;
            pending.qr_token = None;
        }
        self.qr_update_ready.store(false, Ordering::Release);
        {
            let _guard = self.auth_copied_dcs.lock().await;
            if let Ok(mut epochs) = self.auth_dc_epochs.lock() {
                epochs.clear();
            }
        }
        if let Ok(mut cache) = self.doc_coords_cache.lock() {
            cache.clear();
        }
        self.set_state(ConnectionState::Unauthorized);
        Ok(())
    }

    async fn fetch_validated_password_token(&self) -> Result<PasswordToken> {
        let password_enum = self
            .invoke_home_idempotent(
                "account.getPassword",
                &tl::functions::account::GetPassword {},
            )
            .await?;
        let password: tl::types::account::Password = password_enum.into();
        validate_password_info(&password)?;
        Ok(PasswordToken::new(password))
    }

    async fn prepare_2fa_prompt(&self) -> Result<QrPollResult> {
        let pw_token = self.fetch_validated_password_token().await?;
        let hint = pw_token.hint().map(str::to_string);
        let mut pending = self.auth_pending.lock().await;
        pending.password_token = Some(pw_token);
        pending.password_required = true;
        Ok(QrPollResult::PasswordRequired { hint })
    }

    async fn finalize_auth_user(&self, user: tl::enums::User) -> Result<AuthUserInfo> {
        let tl::enums::User::User(u) = user else {
            return Err(TmError::Telegram("Telegram returned empty user after login".into()));
        };
        let peer = PeerInfo::User {
            id: u.id,
            auth: u.access_hash.map(PeerAuth::from_hash),
            bot: Some(u.bot),
            is_self: Some(true),
        };
        self.session
            .cache_peer(peer)
            .await
            .map_err(|e| TmError::Telegram(e.to_string()))?;
        if let Ok(tl::enums::updates::State::State(state)) = self
            .client
            .invoke(&tl::functions::updates::GetState {})
            .await
        {
            let _ = self
                .session
                .set_update_state(UpdateState::All(UpdatesState {
                    pts: state.pts,
                    qts: state.qts,
                    date: state.date,
                    seq: state.seq,
                    channels: Vec::new(),
                }))
                .await;
        }
        self.update_state(set_state_if_not_disconnected(ConnectionState::Connected));
        Ok(AuthUserInfo {
            user_id: u.id,
            first_name: u.first_name.unwrap_or_default(),
            last_name: u.last_name,
            username: u.username,
            phone: u.phone,
        })
    }

    fn set_state(&self, new_state: ConnectionState) {
        if let Ok(mut g) = self.state.lock() {
            *g = new_state;
        }
    }

    fn update_state(&self, transition: impl FnOnce(&ConnectionState) -> Option<ConnectionState>) {
        if let Ok(mut g) = self.state.lock()
            && let Some(next) = transition(&g)
        {
            *g = next;
        }
    }

    async fn switch_home_dc(&self, old_dc: i32, new_dc: i32) -> Result<()> {
        if old_dc > 0 && old_dc != new_dc {
            self.sender_handle.disconnect_from_dc(old_dc);
        }
        self.session
            .set_home_dc_id(new_dc)
            .await
            .map_err(|e| TmError::Telegram(e.to_string()))
    }

    async fn invoke_home<R: tl::RemoteCall>(
        &self,
        op_name: &str,
        req: &R,
    ) -> Result<R::Return> {
        let dc_id = self
            .session
            .home_dc_id()
            .map_err(|e| TmError::Telegram(e.to_string()))?;
        self.invoke_in_dc_with_retry(dc_id, op_name, req, false).await
    }

    async fn invoke_home_idempotent<R: tl::RemoteCall>(
        &self,
        op_name: &str,
        req: &R,
    ) -> Result<R::Return> {
        let dc_id = self
            .session
            .home_dc_id()
            .map_err(|e| TmError::Telegram(e.to_string()))?;
        self.invoke_in_dc_with_retry(dc_id, op_name, req, true).await
    }

    async fn invoke_home_raw<R: tl::RemoteCall>(
        &self,
        op_name: &str,
        req: &R,
        retry_transient: bool,
    ) -> std::result::Result<R::Return, RawInvokeError> {
        let dc_id = self
            .session
            .home_dc_id()
            .map_err(|e| RawInvokeError::Tm(TmError::Telegram(e.to_string())))?;
        self.invoke_in_dc_raw_with_retry(dc_id, op_name, req, retry_transient)
            .await
    }

    async fn invoke_in_dc_with_retry<R: tl::RemoteCall>(
        &self,
        dc_id: i32,
        op_name: &str,
        req: &R,
        retry_transient: bool,
    ) -> Result<R::Return> {
        self.invoke_in_dc_raw_with_retry(dc_id, op_name, req, retry_transient)
            .await
            .map_err(RawInvokeError::into_tm_error)
    }

    async fn invoke_in_dc_raw_with_retry<R: tl::RemoteCall>(
        &self,
        initial_dc_id: i32,
        op_name: &str,
        req: &R,
        retry_transient: bool,
    ) -> std::result::Result<R::Return, RawInvokeError> {
        let mut dc_id = initial_dc_id;
        let mut visited_dcs = HashSet::from([dc_id]);
        let mut migrate_attempts = 0usize;
        let mut flood_attempts = 0usize;
        let mut transient_attempts = 0usize;
        loop {
            match self.client.invoke_in_dc(dc_id, req).await {
                Ok(val) => {
                    self.update_state(|cur| next_state_on_rpc_ok(cur, op_name));
                    return Ok(val);
                }
                Err(err) => {
                    let is_home_dc = self.session.home_dc_id().ok() == Some(dc_id);
                    if is_home_dc
                        && file_migrate_dc_id(&err).is_none()
                        && let Some(target_dc) = migrate_dc_id(&err)
                    {
                        let next_dc = resolve_home_migrate(
                            target_dc,
                            dc_id,
                            &mut visited_dcs,
                            &mut migrate_attempts,
                        )
                        .map_err(RawInvokeError::Tm)?;
                        warn!(
                            op = op_name,
                            from_dc = dc_id,
                            to_dc = next_dc,
                            error = %err,
                            "Telegram 303 home-DC migration; updating home_dc_id and retrying"
                        );
                        self.switch_home_dc(dc_id, next_dc)
                            .await
                            .map_err(RawInvokeError::Tm)?;
                        dc_id = next_dc;
                        continue;
                    }
                    if let Some(secs) = flood_wait_seconds(&err) {
                        self.tracker
                            .record_flood_wait(Some(self.account_id), op_name, secs);
                        flood_attempts += 1;
                        if flood_attempts <= MAX_FLOOD_WAIT_RETRIES
                            && secs <= self.flood_wait_max_secs
                        {
                            warn!(
                                op = op_name,
                                dc_id,
                                wait_secs = secs,
                                attempt = flood_attempts,
                                "Telegram FLOOD_WAIT; sleeping before retry"
                            );
                            tokio::time::sleep(Duration::from_secs(secs)).await;
                            continue;
                        }
                        return Err(RawInvokeError::Tm(TmError::FloodWait { seconds: secs }));
                    }
                    if retry_transient && is_transient_rpc_error(&err) {
                        transient_attempts += 1;
                        if transient_attempts <= MAX_TRANSIENT_RETRIES {
                            let delay = transient_retry_delay(transient_attempts);
                            warn!(
                                op = op_name,
                                dc_id,
                                attempt = transient_attempts,
                                delay_ms = delay.as_millis() as u64,
                                error = %err,
                                "transient Telegram error on idempotent RPC; backing off"
                            );
                            tokio::time::sleep(delay).await;
                            continue;
                        }
                    }
                    if is_unauthorized(&err) && is_home_dc {
                        self.update_state(set_state_if_not_disconnected(
                            ConnectionState::Unauthorized,
                        ));
                        return Err(RawInvokeError::Invocation(err));
                    }
                    if is_home_dc && is_network_invocation_error(&err) {
                        let msg = err.to_string();
                        self.update_state(|cur| next_state_on_rpc_network_err(cur, msg));
                    }
                    return Err(RawInvokeError::Invocation(err));
                }
            }
        }
    }

    fn foreign_dc_auth_epoch(&self, home_dc: i32, target_dc: i32) -> u64 {
        self.auth_dc_epochs
            .lock()
            .map(|g| g.current_epoch(home_dc, target_dc))
            .unwrap_or(0)
    }

    async fn copy_auth_to_dc(&self, target_dc: i32, observed_epoch: Option<u64>) -> Result<()> {
        let _guard = self.auth_copied_dcs.lock().await;
        let home_dc = self
            .session
            .home_dc_id()
            .map_err(|e| TmError::Telegram(e.to_string()))?;
        if target_dc == home_dc {
            return Ok(());
        }
        {
            let epochs = self
                .auth_dc_epochs
                .lock()
                .map_err(|_| TmError::Internal("auth_dc_epochs lock poisoned".into()))?;
            let min_required = observed_epoch.unwrap_or(0);
            if epochs.already_refreshed(home_dc, target_dc, min_required) {
                debug!(
                    home_dc,
                    target_dc,
                    observed_epoch = min_required,
                    "reusing recently completed foreign-DC authorization copy"
                );
                return Ok(());
            }
        }

        let tl::enums::auth::ExportedAuthorization::Authorization(exported) = self
            .invoke_in_dc_with_retry(
                home_dc,
                "auth.exportAuthorization",
                &tl::functions::auth::ExportAuthorization { dc_id: target_dc },
                true,
            )
            .await?;

        let current_home_dc = self
            .session
            .home_dc_id()
            .map_err(|e| TmError::Telegram(e.to_string()))?;
        if target_dc == current_home_dc {
            return Ok(());
        }

        self.invoke_in_dc_with_retry(
            target_dc,
            "auth.importAuthorization",
            &tl::functions::auth::ImportAuthorization {
                id: exported.id,
                bytes: exported.bytes,
            },
            true,
        )
        .await?;

        if let Ok(mut epochs) = self.auth_dc_epochs.lock() {
            epochs.record_completed(current_home_dc, target_dc);
        }
        Ok(())
    }

    async fn shutdown_runner(&self) {
        self.client.disconnect();
        if let Some(handle) = self.updates_task.lock().await.take() {
            handle.abort();
            let _ = handle.await;
        }
        if let Some(mut handle) = self.runner_task.lock().await.take()
            && tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut handle)
                .await
                .is_err()
        {
            warn!(
                account_id = %self.account_id,
                "SenderPoolRunner did not stop within shutdown timeout; aborting task"
            );
            handle.abort();
            let _ = handle.await;
        }
    }

    fn cached_doc_coords(&self, channel_id: i64, msg_id: i64) -> Option<CachedDocCoords> {
        self.doc_coords_cache
            .lock()
            .ok()
            .and_then(|g| g.get(&(channel_id, msg_id)).cloned())
    }

    fn store_doc_coords(&self, channel_id: i64, doc: &UploadedDoc) {
        self.store_doc_coords_tuple(
            channel_id,
            doc.msg_id,
            CachedDocCoords {
                file_id: doc.file_id,
                access_hash: doc.access_hash,
                dc_id: doc.dc_id,
                file_ref: doc.file_ref.clone(),
            },
        );
    }

    fn store_doc_coords_tuple(&self, channel_id: i64, msg_id: i64, coords: CachedDocCoords) {
        if let Ok(mut g) = self.doc_coords_cache.lock() {
            // Keep bounded to avoid unbounded RAM growth over millions of messages.
            if g.len() > 16_384 {
                g.clear();
            }
            g.insert((channel_id, msg_id), coords);
        }
    }

    async fn fetch_doc_meta(&self, channel: ChannelRef, msg_id: i64) -> Result<UploadedDoc> {
        let msg_id_i32 = i32::try_from(msg_id)
            .map_err(|_| TmError::InvalidInput(format!("invalid message id: {msg_id}")))?;
        let resp = self
            .invoke_home_idempotent(
                "channels.getMessages",
                &tl::functions::channels::GetMessages {
                    channel: channel.to_input_channel(),
                    id: vec![tl::types::InputMessageId { id: msg_id_i32 }.into()],
                },
            )
            .await?;

        let (messages, _) = unpack_messages_list(resp);
        for msg in messages {
            if let Some(doc) = extract_doc_from_message(&msg)
                && doc.msg_id == msg_id
            {
                self.store_doc_coords(channel.channel_id, &doc);
                return Ok(doc);
            }
        }
        Err(TmError::NotFound(format!(
            "document message {msg_id} not found in channel {}",
            channel.channel_id
        )))
    }

    async fn fetch_docs_meta_batch(
        &self,
        channel: ChannelRef,
        msg_ids: &[i64],
    ) -> Result<HashMap<i64, UploadedDoc>> {
        let mut out = HashMap::new();
        if msg_ids.is_empty() {
            return Ok(out);
        }
        let mut seen = HashSet::new();
        let unique_ids: Vec<i32> = msg_ids
            .iter()
            .copied()
            .filter(|&id| seen.insert(id))
            .filter_map(|id| i32::try_from(id).ok())
            .collect();
        for chunk in unique_ids.chunks(HISTORY_PAGE_SIZE as usize) {
            if chunk.is_empty() {
                continue;
            }
            let input_ids: Vec<tl::enums::InputMessage> = chunk
                .iter()
                .map(|&id| tl::types::InputMessageId { id }.into())
                .collect();
            let resp = self
                .invoke_home_idempotent(
                    "channels.getMessages",
                    &tl::functions::channels::GetMessages {
                        channel: channel.to_input_channel(),
                        id: input_ids,
                    },
                )
                .await?;
            let (messages, _) = unpack_messages_list(resp);
            for msg in &messages {
                if let Some(doc) = extract_doc_from_message(msg) {
                    self.store_doc_coords(channel.channel_id, &doc);
                    out.insert(doc.msg_id, doc);
                }
            }
        }
        Ok(out)
    }

    async fn resolve_forwarded_docs(
        &self,
        target_channel: ChannelRef,
        updates: tl::enums::Updates,
        src_ids: &[i32],
        random_ids: &[i64],
    ) -> Result<HashMap<i64, UploadedDoc>> {
        let mut extracted = extract_forwarded_docs(updates, src_ids, random_ids);
        if !extracted.missing_dst_ids.is_empty() {
            let dst_ids: Vec<i64> = extracted
                .missing_dst_ids
                .iter()
                .map(|&(_, dst_id)| dst_id)
                .collect();
            let fetched = self.fetch_docs_meta_batch(target_channel, &dst_ids).await?;
            for (src_id, dst_id) in extracted.missing_dst_ids {
                if let Some(doc) = fetched.get(&dst_id) {
                    extracted.docs.insert(src_id, doc.clone());
                }
            }
        }
        for doc in extracted.docs.values() {
            self.store_doc_coords(target_channel.channel_id, doc);
        }
        Ok(extracted.docs)
    }
}

impl TgTransport for GrammersTransport {
    fn is_authorized(&self) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            match self
                .invoke_home_idempotent("updates.getState", &tl::functions::updates::GetState {})
                .await
            {
                Ok(_) => {
                    self.update_state(|cur| next_state_on_auth_probe(cur, Ok(true)));
                    Ok(true)
                }
                Err(TmError::AuthRequired(_)) => {
                    self.update_state(|cur| next_state_on_auth_probe(cur, Ok(false)));
                    Ok(false)
                }
                Err(err) => {
                    let msg = err.to_string();
                    self.update_state(|cur| next_state_on_auth_probe(cur, Err(msg)));
                    Err(err)
                }
            }
        })
    }

    fn connection_state(&self) -> ConnectionState {
        self.state
            .lock()
            .map(|g| g.clone())
            .unwrap_or(ConnectionState::Disconnected)
    }

    fn mark_connection_error(&self, message: String) {
        self.update_state(|cur| next_state_on_rpc_network_err(cur, message));
    }

    fn list_channels(&self) -> BoxFuture<'_, Result<Vec<ChannelInfo>>> {
        Box::pin(async move {
            let mut channels_by_id: HashMap<i64, ChannelInfo> = HashMap::new();
            let mut channel_hashes: HashMap<i64, i64> = HashMap::new();
            let mut chat_ids: HashSet<i64> = HashSet::new();
            let mut user_hashes: HashMap<i64, i64> = HashMap::new();

            for folder_id in [0i32, 1i32] {
                let mut offset_date = 0i32;
                let mut offset_id = 0i32;
                let mut offset_peer = tl::enums::InputPeer::Empty;
                let mut seen_cursors: HashSet<(i32, i32, (u8, i64))> = HashSet::new();

                for _page in 0..MAX_DIALOGS_PAGES_PER_FOLDER {
                    let resp = match self
                        .invoke_home_idempotent(
                            "messages.getDialogs",
                            &tl::functions::messages::GetDialogs {
                                exclude_pinned: false,
                                folder_id: Some(folder_id),
                                offset_date,
                                offset_id,
                                offset_peer: offset_peer.clone(),
                                limit: DIALOGS_PAGE_SIZE,
                                hash: 0,
                            },
                        )
                        .await
                    {
                        Ok(r) => r,
                        Err(err) if folder_id == 1 && !matches!(err, TmError::AuthRequired(_)) => {
                            warn!(folder_id, error = %err, "failed to load archived Telegram dialogs; continuing with main folder");
                            break;
                        }
                        Err(err) => return Err(err),
                    };

                    let (dialogs, messages, users, chats, is_last) = match resp {
                        tl::enums::messages::Dialogs::Dialogs(d) => {
                            (d.dialogs, d.messages, d.users, d.chats, true)
                        }
                        tl::enums::messages::Dialogs::Slice(d) => {
                            // Telegram frequently returns fewer than `limit` dialogs in Slice
                            // even when more pages exist; stop only on empty/cursor-end/cycle.
                            (d.dialogs, d.messages, d.users, d.chats, false)
                        }
                        tl::enums::messages::Dialogs::NotModified(_) => break,
                    };

                    let mut peer_infos = Vec::new();
                    collect_dialog_page_peers(
                        &chats,
                        &users,
                        &mut channel_hashes,
                        &mut chat_ids,
                        &mut user_hashes,
                        &mut channels_by_id,
                        &mut peer_infos,
                    );
                    if !peer_infos.is_empty() {
                        let _ = self.session.cache_peers(peer_infos).await;
                    }

                    if is_last || dialogs.is_empty() {
                        break;
                    }
                    let Some((next_date, next_id, next_peer, pkey)) = extract_next_dialogs_cursor(
                        &dialogs,
                        &messages,
                        &channel_hashes,
                        &chat_ids,
                        &user_hashes,
                        offset_date,
                    ) else {
                        break;
                    };
                    if !seen_cursors.insert((next_date, next_id, pkey)) {
                        break;
                    }
                    offset_date = next_date;
                    offset_id = next_id;
                    offset_peer = next_peer;
                }
            }

            // `messages.getAllChats` is absent in grammers-tl-types 0.12.0; supplement with
            // `channels.getAdminedPublicChannels` as a best-effort fallback for unmessaged channels.
            if let Ok(resp) = self
                .invoke_home_idempotent(
                    "channels.getAdminedPublicChannels",
                    &tl::functions::channels::GetAdminedPublicChannels {
                        by_location: false,
                        check_limit: false,
                        for_personal: false,
                        for_community_peer: false,
                    },
                )
                .await
            {
                let mut peer_infos = Vec::new();
                for chat in resp.chats() {
                    if let tl::enums::Chat::Channel(ch) = chat
                        && !ch.min
                        && !ch.left
                        && let Some(access_hash) = ch.access_hash
                        && !channels_by_id.contains_key(&ch.id)
                    {
                        peer_infos.push(channel_peer_info(&ch, access_hash));
                        channels_by_id.insert(ch.id, channel_info_from_tl(&ch, access_hash));
                    }
                }
                if !peer_infos.is_empty() {
                    let _ = self.session.cache_peers(peer_infos).await;
                }
            }

            let mut channels: Vec<ChannelInfo> = channels_by_id.into_values().collect();
            channels.sort_by_key(|c| c.channel_id);
            Ok(channels)
        })
    }

    fn create_private_channel<'a>(
        &'a self,
        title: &'a str,
        about: &'a str,
    ) -> BoxFuture<'a, Result<ChannelInfo>> {
        Box::pin(async move {
            let updates = self
                .invoke_home(
                    "channels.createChannel",
                    &tl::functions::channels::CreateChannel {
                        broadcast: true,
                        megagroup: false,
                        for_import: false,
                        forum: false,
                        title: title.to_string(),
                        about: about.to_string(),
                        geo_point: None,
                        address: None,
                        ttl_period: None,
                    },
                )
                .await?;

            let chats = match updates {
                tl::enums::Updates::Updates(u) => u.chats,
                tl::enums::Updates::Combined(u) => u.chats,
                _ => Vec::new(),
            };
            for chat in chats {
                if let tl::enums::Chat::Channel(ch) = chat
                    && let Some(access_hash) = ch.access_hash
                {
                    let _ = self
                        .session
                        .cache_peer(channel_peer_info(&ch, access_hash))
                        .await;
                    return Ok(channel_info_from_tl(&ch, access_hash));
                }
            }
            Err(TmError::Telegram(
                "createChannel response did not include created channel".into(),
            ))
        })
    }

    fn resolve_channel(
        &self,
        channel_id: i64,
        access_hash: i64,
    ) -> BoxFuture<'_, Result<ChannelInfo>> {
        Box::pin(async move {
            let input = ChannelRef::new(channel_id, access_hash).to_input_channel();
            let resp = self
                .invoke_home_idempotent(
                    "channels.getChannels",
                    &tl::functions::channels::GetChannels { id: vec![input] },
                )
                .await?;

            let chats = match resp {
                tl::enums::messages::Chats::Chats(c) => c.chats,
                tl::enums::messages::Chats::Slice(c) => c.chats,
            };
            for chat in chats {
                if let tl::enums::Chat::Channel(ch) = chat
                    && ch.id == channel_id
                {
                    let resolved_hash = ch.access_hash.unwrap_or(access_hash);
                    return Ok(channel_info_from_tl(&ch, resolved_hash));
                }
            }
            Err(TmError::NotFound(format!(
                "channel {channel_id} not accessible"
            )))
        })
    }

    fn upload_blob<'a>(
        &'a self,
        channel: ChannelRef,
        req: UploadRequest,
        reader: Box<dyn AsyncRead + Unpin + Send + 'a>,
    ) -> BoxFuture<'a, Result<UploadedDoc>> {
        Box::pin(async move {
            let transfer_id = req
                .transfer_id
                .clone()
                .unwrap_or_else(|| format!("tg-up-{}", next_random_id()));
            self.tracker.start_transfer(
                transfer_id.clone(),
                req.node_id,
                req.file_name.clone(),
                TransferDirection::Upload,
                req.total_size,
            );

            let res = self.upload_blob_inner(channel, &req, &transfer_id, reader).await;
            match &res {
                Ok(doc) => {
                    self.store_doc_coords(channel.channel_id, doc);
                    self.tracker.complete_transfer(&transfer_id);
                }
                Err(err) => {
                    self.tracker.fail_transfer(&transfer_id, err.to_string());
                }
            }
            res
        })
    }

    fn download_chunk<'a>(
        &'a self,
        channel: ChannelRef,
        loc: &'a DocLocator,
        offset: u64,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            if limit == 0 {
                return Ok(Vec::new());
            }

            let home_dc = self
                .session
                .home_dc_id()
                .map_err(|e| TmError::Telegram(e.to_string()))?;
            let (mut file_id, mut access_hash, mut file_ref, raw_dc_id) =
                if let Some(cached) = self.cached_doc_coords(channel.channel_id, loc.msg_id) {
                    (
                        cached.file_id,
                        cached.access_hash,
                        cached.file_ref,
                        cached.dc_id,
                    )
                } else {
                    (
                        loc.file_id,
                        loc.access_hash,
                        loc.file_ref.clone(),
                        loc.dc_id,
                    )
                };
            let mut dc_id = resolve_effective_dc_id(raw_dc_id, home_dc);
            let mut coords_migrated = dc_id != raw_dc_id;
            let mut visited_dcs = HashSet::from([dc_id]);
            let mut out = Vec::with_capacity(limit);
            let mut cur_offset = offset;
            let mut remaining = limit;
            let mut ref_retries = 0usize;
            let mut auth_retries = 0usize;
            let mut migrate_retries = 0usize;
            let mut flood_retries = 0usize;
            let mut transient_retries = 0usize;

            while remaining > 0 {
                let (aligned_offset, aligned_limit, slice_start, slice_len) =
                    align_get_file_window(cur_offset, remaining);
                let rpc = tl::functions::upload::GetFile {
                    precise: true,
                    cdn_supported: false,
                    location: tl::types::InputDocumentFileLocation {
                        id: file_id,
                        access_hash,
                        file_reference: file_ref.clone(),
                        thumb_size: String::new(),
                    }
                    .into(),
                    offset: aligned_offset as i64,
                    limit: aligned_limit,
                };

                let cur_home_dc = self.session.home_dc_id().unwrap_or(home_dc);
                let observed_auth_epoch = if dc_id != cur_home_dc {
                    self.foreign_dc_auth_epoch(cur_home_dc, dc_id)
                } else {
                    0
                };

                match self.client.invoke_in_dc(dc_id, &rpc).await {
                    Ok(tl::enums::upload::File::File(file)) => {
                        self.update_state(|cur| next_state_on_rpc_ok(cur, "upload.getFile"));
                        transient_retries = 0;
                        if coords_migrated {
                            self.store_doc_coords_tuple(
                                channel.channel_id,
                                loc.msg_id,
                                CachedDocCoords {
                                    file_id,
                                    access_hash,
                                    dc_id,
                                    file_ref: file_ref.clone(),
                                },
                            );
                            coords_migrated = false;
                        }
                        if file.bytes.len() <= slice_start {
                            break;
                        }
                        let end = (slice_start + slice_len).min(file.bytes.len());
                        let chunk = &file.bytes[slice_start..end];
                        let n = chunk.len();
                        self.down_limiter.acquire(n as u64).await;
                        out.extend_from_slice(chunk);
                        cur_offset = cur_offset.saturating_add(n as u64);
                        remaining = remaining.saturating_sub(n);

                        if file.bytes.len() < aligned_limit as usize {
                            // Reached EOF of the Telegram document.
                            break;
                        }
                    }
                    Ok(tl::enums::upload::File::CdnRedirect(_)) => {
                        return Err(TmError::Telegram(
                            "unexpected CDN redirect from upload.getFile".into(),
                        ));
                    }
                    Err(err) if is_unauthorized(&err) => {
                        match classify_download_401(&err, dc_id, cur_home_dc, auth_retries) {
                            DownloadAuthAction::FailUnauthorized => {
                                self.update_state(set_state_if_not_disconnected(
                                    ConnectionState::Unauthorized,
                                ));
                                return Err(TmError::AuthRequired(err.to_string()));
                            }
                            DownloadAuthAction::FailAuthRequired => {
                                return Err(TmError::AuthRequired(err.to_string()));
                            }
                            DownloadAuthAction::ReexportForeignDc => {
                                auth_retries += 1;
                                debug!(
                                    dc_id,
                                    attempt = auth_retries,
                                    observed_auth_epoch,
                                    "foreign-DC AUTH_KEY_UNREGISTERED; ensuring fresh foreign-DC auth"
                                );
                                self.copy_auth_to_dc(dc_id, Some(observed_auth_epoch))
                                    .await?;
                            }
                        }
                    }
                    Err(err) if file_migrate_dc_id(&err).is_some() => {
                        let target_dc =
                            resolve_file_migrate(&err, dc_id, &mut visited_dcs, &mut migrate_retries)?;
                        debug!(from_dc = dc_id, to_dc = target_dc, "upload.getFile FILE_MIGRATE");
                        dc_id = target_dc;
                        coords_migrated = true;
                    }
                    Err(err) if is_file_location_refreshable(&err) => {
                        if ref_retries >= MAX_FILE_REF_REFRESH_RETRIES {
                            return Err(map_invocation_error(err));
                        }
                        ref_retries += 1;
                        debug!(
                            channel_id = channel.channel_id,
                            msg_id = loc.msg_id,
                            error = %err,
                            "stale document coordinates/file_ref; refreshing via channels.getMessages"
                        );
                        let fresh = self.fetch_doc_meta(channel, loc.msg_id).await?;
                        file_id = fresh.file_id;
                        access_hash = fresh.access_hash;
                        file_ref = fresh.file_ref;
                        let fresh_home_dc = self.session.home_dc_id().unwrap_or(cur_home_dc);
                        let fresh_dc = resolve_effective_dc_id(fresh.dc_id, fresh_home_dc);
                        if fresh_dc != dc_id {
                            dc_id = fresh_dc;
                            visited_dcs.clear();
                            visited_dcs.insert(dc_id);
                        }
                        coords_migrated = fresh_dc != fresh.dc_id;
                    }
                    Err(err) if flood_wait_seconds(&err).is_some() => {
                        let secs = flood_wait_seconds(&err).unwrap();
                        self.tracker
                            .record_flood_wait(Some(self.account_id), "upload.getFile", secs);
                        flood_retries += 1;
                        if flood_retries > MAX_FLOOD_WAIT_RETRIES || secs > self.flood_wait_max_secs
                        {
                            return Err(TmError::FloodWait { seconds: secs });
                        }
                        tokio::time::sleep(Duration::from_secs(secs)).await;
                    }
                    Err(err) if is_transient_rpc_error(&err) => {
                        transient_retries += 1;
                        if transient_retries > MAX_TRANSIENT_RETRIES {
                            let is_net_err =
                                dc_id == cur_home_dc && is_network_invocation_error(&err);
                            let mapped = map_invocation_error(err);
                            if is_net_err {
                                let msg = mapped.to_string();
                                self.update_state(|cur| next_state_on_rpc_network_err(cur, msg));
                            }
                            return Err(mapped);
                        }
                        let delay = transient_retry_delay(transient_retries);
                        warn!(
                            op = "upload.getFile",
                            dc_id,
                            attempt = transient_retries,
                            delay_ms = delay.as_millis() as u64,
                            error = %err,
                            "transient error during upload.getFile; backing off"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(err) => {
                        let is_net_err =
                            dc_id == cur_home_dc && is_network_invocation_error(&err);
                        let mapped = map_invocation_error(err);
                        if is_net_err {
                            let msg = mapped.to_string();
                            self.update_state(|cur| next_state_on_rpc_network_err(cur, msg));
                        }
                        return Err(mapped);
                    }
                }
            }

            Ok(out)
        })
    }

    fn download_full<'a>(
        &'a self,
        channel: ChannelRef,
        loc: &'a DocLocator,
    ) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let transfer_id = format!(
                "tg-down-{}-{}-{}",
                channel.channel_id,
                loc.msg_id,
                next_random_id()
            );
            self.tracker.start_transfer(
                transfer_id.clone(),
                None,
                format!("msg-{}", loc.msg_id),
                TransferDirection::Download,
                0,
            );

            let mut out = Vec::new();
            let mut offset = 0u64;
            let chunk_size = crate::types::MAX_DOWNLOAD_CHUNK_SIZE;
            loop {
                match self.download_chunk(channel, loc, offset, chunk_size).await {
                    Ok(chunk) if chunk.is_empty() => break,
                    Ok(chunk) => {
                        let n = chunk.len();
                        out.extend_from_slice(&chunk);
                        offset = offset.saturating_add(n as u64);
                        self.tracker.update_progress(&transfer_id, offset);
                        if n < chunk_size {
                            break;
                        }
                    }
                    Err(err) => {
                        self.tracker.fail_transfer(&transfer_id, err.to_string());
                        return Err(err);
                    }
                }
            }

            self.tracker.complete_transfer(&transfer_id);
            Ok(out)
        })
    }

    fn refresh_doc_meta(
        &self,
        channel: ChannelRef,
        msg_id: i64,
    ) -> BoxFuture<'_, Result<UploadedDoc>> {
        Box::pin(async move { self.fetch_doc_meta(channel, msg_id).await })
    }

    fn forward_copy_batch<'a>(
        &'a self,
        from_channel: ChannelRef,
        to_channel: ChannelRef,
        msg_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<HashMap<i64, UploadedDoc>>> {
        Box::pin(async move {
            let mut mapped = HashMap::new();
            if msg_ids.is_empty() {
                return Ok(mapped);
            }

            for chunk in msg_ids.chunks(MAX_FORWARD_BATCH_SIZE) {
                let ids: Vec<i32> = chunk
                    .iter()
                    .map(|&id| {
                        i32::try_from(id).map_err(|_| {
                            TmError::InvalidInput(format!("invalid message id for forward: {id}"))
                        })
                    })
                    .collect::<Result<_>>()?;
                let random_ids: Vec<i64> = ids.iter().map(|_| next_random_id()).collect();

                let updates = self
                    .invoke_home_idempotent(
                        "messages.forwardMessages",
                        &tl::functions::messages::ForwardMessages {
                            silent: true,
                            background: false,
                            with_my_score: false,
                            drop_author: true,
                            drop_media_captions: false,
                            noforwards: false,
                            allow_paid_floodskip: false,
                            from_ephemeral: false,
                            from_peer: from_channel.to_input_peer(),
                            id: ids.clone(),
                            random_id: random_ids.clone(),
                            to_peer: to_channel.to_input_peer(),
                            top_msg_id: None,
                            reply_to: None,
                            schedule_date: None,
                            schedule_repeat_period: None,
                            send_as: None,
                            quick_reply_shortcut: None,
                            effect: None,
                            video_timestamp: None,
                            allow_paid_stars: None,
                            suggested_post: None,
                        },
                    )
                    .await?;

                let mut by_dst_msg_id = self
                    .resolve_forwarded_docs(to_channel, updates, &ids, &random_ids)
                    .await?;
                for (src_id, doc) in by_dst_msg_id.drain() {
                    mapped.insert(src_id, doc);
                }
            }

            Ok(mapped)
        })
    }

    fn probe_channel_has_snapshot<'a>(
        &'a self,
        channel: ChannelRef,
        prefix: &'a str,
        suffix: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let resp = self
                .invoke_home_idempotent(
                    "messages.search",
                    &tl::functions::messages::Search {
                        peer: channel.to_input_peer(),
                        q: prefix.to_string(),
                        from_id: None,
                        saved_peer_id: None,
                        saved_reaction: None,
                        top_msg_id: None,
                        filter: tl::enums::MessagesFilter::InputMessagesFilterDocument,
                        min_date: 0,
                        max_date: 0,
                        offset_id: 0,
                        add_offset: 0,
                        limit: 5,
                        max_id: 0,
                        min_id: 0,
                        hash: 0,
                    },
                )
                .await?;

            let (messages, _) = unpack_messages_list(resp);
            for msg in &messages {
                if let Some(doc) = extract_doc_from_message(msg) {
                    self.store_doc_coords(channel.channel_id, &doc);
                    if (doc.file_name.starts_with(prefix) || doc.caption.starts_with(prefix))
                        && doc.file_name.ends_with(suffix)
                    {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        })
    }

    fn list_channel_docs<'a>(
        &'a self,
        channel: ChannelRef,
        filter: &'a ListDocsFilter,
    ) -> BoxFuture<'a, Result<Vec<UploadedDoc>>> {
        Box::pin(async move {
            paginate_channel_docs(
                filter,
                MAX_HISTORY_PAGES,
                |offset_id, min_id| async move {
                    self.invoke_home_idempotent(
                        "messages.getHistory",
                        &tl::functions::messages::GetHistory {
                            peer: channel.to_input_peer(),
                            offset_id,
                            offset_date: 0,
                            add_offset: 0,
                            limit: HISTORY_PAGE_SIZE,
                            max_id: 0,
                            min_id,
                            hash: 0,
                        },
                    )
                    .await
                },
                |doc| {
                    self.store_doc_coords(channel.channel_id, doc);
                },
            )
            .await
        })
    }

    fn delete_messages<'a>(
        &'a self,
        channel: ChannelRef,
        msg_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let mut deleted = 0usize;
            for chunk in msg_ids.chunks(MAX_DELETE_BATCH_SIZE) {
                let ids: Vec<i32> = chunk
                    .iter()
                    .filter_map(|&id| i32::try_from(id).ok())
                    .collect();
                if ids.is_empty() {
                    continue;
                }
                let tl::enums::messages::AffectedMessages::Messages(affected) = self
                    .invoke_home_idempotent(
                        "channels.deleteMessages",
                        &tl::functions::channels::DeleteMessages {
                            channel: channel.to_input_channel(),
                            id: ids.clone(),
                        },
                    )
                    .await?;
                deleted += if affected.pts_count > 0 {
                    affected.pts_count as usize
                } else {
                    ids.len()
                };
            }
            Ok(deleted)
        })
    }

    fn tracker(&self) -> &TransferTracker {
        &self.tracker
    }

    fn set_rate_limits(&self, up_kbps: u64, down_kbps: u64) {
        self.up_limiter.set_limit_kbps(up_kbps);
        self.down_limiter.set_limit_kbps(down_kbps);
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.shutdown_runner().await;
            self.set_state(ConnectionState::Disconnected);
        })
    }
}

impl GrammersTransport {
    async fn upload_blob_inner<'a>(
        &'a self,
        channel: ChannelRef,
        req: &UploadRequest,
        transfer_id: &str,
        reader: Box<dyn AsyncRead + Unpin + Send + 'a>,
    ) -> Result<UploadedDoc> {
        let total_parts = validate_upload_request(req)?;
        let total_size = req.total_size;
        let is_big = total_size > BIG_FILE_THRESHOLD_BYTES;
        let file_id = req.file_id.unwrap_or_else(next_random_id);
        let workers = req.clamped_threads();

        let (actual_parts, actual_bytes, md5_checksum) = run_upload_pipeline(
            reader,
            total_size,
            total_parts,
            workers,
            !is_big,
            &req.skip_parts,
            &self.up_limiter,
            &self.tracker,
            transfer_id,
            req.on_part_uploaded.clone(),
            req.on_progress.clone(),
            move |my_part, chunk| async move {
                let ok = if is_big {
                    self.invoke_home_idempotent(
                        "upload.saveBigFilePart",
                        &tl::functions::upload::SaveBigFilePart {
                            file_id,
                            file_part: my_part,
                            file_total_parts: total_parts,
                            bytes: chunk,
                        },
                    )
                    .await?
                } else {
                    self.invoke_home_idempotent(
                        "upload.saveFilePart",
                        &tl::functions::upload::SaveFilePart {
                            file_id,
                            file_part: my_part,
                            bytes: chunk,
                        },
                    )
                    .await?
                };
                if !ok {
                    return Err(TmError::Telegram(format!(
                        "Telegram rejected uploaded part {my_part}/{total_parts}"
                    )));
                }
                Ok(())
            },
        )
        .await?;

        if actual_parts != total_parts || actual_bytes != total_size {
            return Err(TmError::InvalidInput(format!(
                "uploaded stream size/parts mismatch: got {actual_bytes} bytes ({actual_parts} parts), expected {total_size} bytes ({total_parts} parts)"
            )));
        }

        let safe_name = if req.file_name.is_empty() {
            "blob.bin".to_string()
        } else {
            req.file_name.clone()
        };

        let input_file = if is_big {
            tl::types::InputFileBig {
                id: file_id,
                parts: actual_parts,
                name: safe_name.clone(),
            }
            .into()
        } else {
            tl::types::InputFile {
                id: file_id,
                parts: actual_parts,
                name: safe_name.clone(),
                md5_checksum: md5_checksum.unwrap_or_default(),
            }
            .into()
        };

        let media = tl::types::InputMediaUploadedDocument {
            nosound_video: false,
            force_file: true,
            spoiler: false,
            file: input_file,
            thumb: None,
            mime_type: req.mime_type.clone(),
            attributes: vec![tl::types::DocumentAttributeFilename {
                file_name: safe_name.clone(),
            }
            .into()],
            stickers: None,
            ttl_seconds: None,
            video_cover: None,
            video_timestamp: None,
        }
        .into();

        let random_id = next_random_id();
        let updates = self
            .invoke_home_idempotent(
                "messages.sendMedia",
                &tl::functions::messages::SendMedia {
                    silent: true,
                    background: false,
                    clear_draft: false,
                    noforwards: false,
                    update_stickersets_order: false,
                    invert_media: false,
                    allow_paid_floodskip: false,
                    peer: channel.to_input_peer(),
                    reply_to: None,
                    media,
                    message: req.caption.clone(),
                    random_id,
                    reply_markup: None,
                    entities: None,
                    schedule_date: None,
                    schedule_repeat_period: None,
                    send_as: None,
                    quick_reply_shortcut: None,
                    effect: None,
                    allow_paid_stars: None,
                    suggested_post: None,
                },
            )
            .await?;

        let docs = self
            .resolve_forwarded_docs(channel, updates, &[0], &[random_id])
            .await?;
        if let Some(mut doc) = docs.into_values().next() {
            if doc.caption.is_empty() && !req.caption.is_empty() {
                doc.caption = req.caption.clone();
            }
            info!(
                channel_id = channel.channel_id,
                msg_id = doc.msg_id,
                size = doc.size,
                file_name = %doc.file_name,
                "uploaded blob to Telegram"
            );
            return Ok(doc);
        }

        Err(TmError::Telegram(
            "messages.sendMedia response did not contain uploaded document".into(),
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DownloadAuthAction {
    FailUnauthorized,
    FailAuthRequired,
    ReexportForeignDc,
}

fn classify_download_401(
    err: &InvocationError,
    dc_id: i32,
    home_dc: i32,
    auth_retries: usize,
) -> DownloadAuthAction {
    if dc_id == home_dc {
        return DownloadAuthAction::FailUnauthorized;
    }
    let is_unregistered = matches!(err, InvocationError::Rpc(rpc) if rpc.is("AUTH_KEY_UNREGISTERED"));
    if !is_unregistered {
        return DownloadAuthAction::FailUnauthorized;
    }
    if auth_retries >= MAX_FOREIGN_DC_AUTH_RETRIES {
        return DownloadAuthAction::FailAuthRequired;
    }
    DownloadAuthAction::ReexportForeignDc
}

fn resolve_effective_dc_id(raw_dc_id: i32, home_dc: i32) -> i32 {
    if raw_dc_id > 0 { raw_dc_id } else { home_dc }
}

fn resolve_home_migrate(
    target_dc: i32,
    current_dc: i32,
    visited_dcs: &mut HashSet<i32>,
    migrate_retries: &mut usize,
) -> Result<i32> {
    if target_dc <= 0
        || *migrate_retries >= MAX_HOME_MIGRATE_RETRIES
        || target_dc == current_dc
        || !visited_dcs.insert(target_dc)
    {
        return Err(TmError::Telegram(format!(
            "rejected cyclic or excessive home-DC migration from DC {current_dc} to DC {target_dc}"
        )));
    }
    *migrate_retries += 1;
    Ok(target_dc)
}

fn updates_like_has_login_token(update: &UpdatesLike) -> bool {
    let UpdatesLike::Updates(updates) = update else {
        return false;
    };
    match updates {
        tl::enums::Updates::UpdateShort(u) => matches!(u.update, tl::enums::Update::LoginToken),
        tl::enums::Updates::Updates(u) => u
            .updates
            .iter()
            .any(|upd| matches!(upd, tl::enums::Update::LoginToken)),
        tl::enums::Updates::Combined(u) => u
            .updates
            .iter()
            .any(|upd| matches!(upd, tl::enums::Update::LoginToken)),
        _ => false,
    }
}

fn qr_poll_needs_rpc(cached: Option<&QrLoginToken>, update_ready: bool, now_secs: i64) -> bool {
    if update_ready {
        return true;
    }
    match cached {
        None => true,
        Some(tok) => now_secs >= tok.expires,
    }
}

fn map_sent_code_payment_required(pay: &tl::types::auth::SentCodePaymentRequired) -> TmError {
    TmError::AuthRequired(format!(
        "Telegram requires paid SMS verification ({} {}) for this phone number; use QR code login instead",
        pay.amount, pay.currency
    ))
}

fn resolve_file_migrate(
    err: &InvocationError,
    current_dc: i32,
    visited_dcs: &mut HashSet<i32>,
    migrate_retries: &mut usize,
) -> Result<i32> {
    let target_dc = file_migrate_dc_id(err)
        .ok_or_else(|| TmError::Telegram(format!("non-FILE_MIGRATE redirect: {err}")))?;
    if *migrate_retries >= MAX_FILE_MIGRATE_RETRIES
        || target_dc == current_dc
        || visited_dcs.contains(&target_dc)
    {
        return Err(TmError::Telegram(format!(
            "rejected cyclic or excessive FILE_MIGRATE from DC {current_dc} to DC {target_dc}"
        )));
    }
    *migrate_retries += 1;
    visited_dcs.insert(target_dc);
    Ok(target_dc)
}

fn transient_retry_delay(attempt: usize) -> Duration {
    let shift = attempt.saturating_sub(1).min(4) as u32;
    Duration::from_millis(200u64.saturating_mul(1u64 << shift).min(2_000))
}

fn validate_password_info(password: &tl::types::account::Password) -> Result<()> {
    let Some(algo) = password.current_algo.as_ref() else {
        return Err(TmError::Telegram(
            "Telegram 2FA challenge is missing current_algo".into(),
        ));
    };
    let tl::enums::PasswordKdfAlgo::Sha256Sha256Pbkdf2Hmacsha512iter100000Sha256ModPow(params) =
        algo
    else {
        return Err(TmError::Telegram(
            "unsupported Telegram 2FA KDF algorithm".into(),
        ));
    };
    if params.salt1.is_empty() || params.salt2.is_empty() {
        return Err(TmError::Telegram(
            "Telegram 2FA challenge has empty KDF salt".into(),
        ));
    }
    if !grammers_crypto::two_factor_auth::check_p_and_g(&params.p, &params.g) {
        return Err(TmError::Telegram(
            "Telegram 2FA challenge has invalid SRP modulus/generator".into(),
        ));
    }
    if password.srp_b.as_ref().is_none_or(Vec::is_empty) {
        return Err(TmError::Telegram(
            "Telegram 2FA challenge is missing srp_b".into(),
        ));
    }
    if password.srp_id.is_none() {
        return Err(TmError::Telegram(
            "Telegram 2FA challenge is missing srp_id".into(),
        ));
    }
    if password.secure_random.is_empty() {
        return Err(TmError::Telegram(
            "Telegram 2FA challenge is missing secure_random".into(),
        ));
    }
    Ok(())
}

fn validate_upload_request(req: &UploadRequest) -> Result<i32> {
    if req.total_size == 0 {
        return Err(TmError::InvalidInput(
            "cannot upload a 0-byte blob to Telegram".into(),
        ));
    }
    if !req.skip_parts.is_empty() && req.file_id.is_none() {
        return Err(TmError::InvalidInput(
            "skip_parts requires a checkpointed UploadRequest.file_id".into(),
        ));
    }
    if req.file_id == Some(0) {
        return Err(TmError::InvalidInput(
            "UploadRequest.file_id must be non-zero".into(),
        ));
    }
    if req.max_parts <= 0 || req.max_parts > MAX_UPLOAD_PARTS_PREMIUM {
        return Err(TmError::InvalidInput(format!(
            "UploadRequest.max_parts ({}) must be in 1..={MAX_UPLOAD_PARTS_PREMIUM}",
            req.max_parts
        )));
    }
    let total_parts_u64 = req.total_size.div_ceil(MAX_UPLOAD_PART_SIZE as u64);
    let max_parts = req.max_parts;
    if total_parts_u64 > max_parts as u64 {
        return Err(TmError::InvalidInput(format!(
            "upload exceeds Telegram part limit: {total_parts_u64} parts > {max_parts} ({} MiB max)",
            max_parts / 2
        )));
    }
    let total_parts = i32::try_from(total_parts_u64)
        .map_err(|_| TmError::InvalidInput("upload part count overflows i32".into()))?;
    for &idx in &req.skip_parts {
        if idx < 0 || idx >= total_parts {
            return Err(TmError::InvalidInput(format!(
                "skip_parts index {idx} out of range 0..{total_parts}"
            )));
        }
    }
    Ok(total_parts)
}

#[allow(clippy::too_many_arguments)]
async fn run_upload_pipeline<'a, F, Fut>(
    reader: Box<dyn AsyncRead + Unpin + Send + 'a>,
    total_size: u64,
    total_parts: i32,
    workers: usize,
    compute_md5: bool,
    skip_parts: &HashSet<i32>,
    up_limiter: &RateLimiter,
    tracker: &TransferTracker,
    transfer_id: &str,
    on_part_uploaded: Option<crate::types::PartUploadedCallback>,
    on_progress: Option<crate::types::ProgressCallback>,
    mut upload_part: F,
) -> Result<(i32, u64, Option<String>)>
where
    F: FnMut(i32, Vec<u8>) -> Fut,
    Fut: Future<Output = Result<()>> + Send + 'a,
{
    let workers = workers.max(1);
    let bytes_done = Arc::new(AtomicI64::new(0));
    let mut md5 = compute_md5.then(Md5::new);
    let reader = Arc::new(AsyncMutex::new(reader));
    let mut tasks = FuturesUnordered::new();
    let mut part_idx: i32 = 0;
    let mut seen_bytes: u64 = 0;

    loop {
        let chunk = read_exact_or_eof(&reader, MAX_UPLOAD_PART_SIZE).await?;
        if chunk.is_empty() {
            break;
        }
        let chunk_len = chunk.len() as u64;
        seen_bytes = seen_bytes.saturating_add(chunk_len);
        if part_idx >= total_parts || seen_bytes > total_size {
            return Err(TmError::InvalidInput(format!(
                "upload stream exceeded declared size {total_size} bytes ({total_parts} parts)"
            )));
        }

        // Hash skipped chunks too so resumed <= 10 MiB uploads still send a valid MD5 checksum.
        if let Some(hasher) = &mut md5 {
            hasher.update(&chunk);
        }

        if skip_parts.contains(&part_idx) {
            let done = bytes_done
                .fetch_add(chunk_len as i64, Ordering::Relaxed)
                .saturating_add(chunk_len as i64) as u64;
            tracker.update_progress(transfer_id, done);
            if let Some(cb) = &on_progress {
                cb(done, total_size);
            }
            part_idx += 1;
            continue;
        }

        // Drain completed part uploads BEFORE pushing the next chunk future so concurrency
        // stays bounded without trapping permits inside unpolled FuturesUnordered entries.
        while tasks.len() >= workers {
            if let Some(res) = tasks.next().await {
                res?;
            }
        }

        let bytes_done_ref = Arc::clone(&bytes_done);
        let on_part = on_part_uploaded.clone();
        let on_prog = on_progress.clone();
        let my_part = part_idx;
        let tid = transfer_id.to_string();
        let limiter = up_limiter.clone();
        let tracker_ref = tracker.clone();
        let send_fut = upload_part(my_part, chunk);

        tasks.push(async move {
            limiter.acquire(chunk_len).await;
            send_fut.await?;
            if let Some(cb) = on_part {
                cb(my_part);
            }
            let done = bytes_done_ref
                .fetch_add(chunk_len as i64, Ordering::Relaxed)
                .saturating_add(chunk_len as i64) as u64;
            tracker_ref.update_progress(&tid, done);
            if let Some(cb) = on_prog {
                cb(done, total_size);
            }
            Ok::<(), TmError>(())
        });

        part_idx += 1;
    }

    while let Some(res) = tasks.next().await {
        res?;
    }

    if part_idx == 0 {
        return Err(TmError::InvalidInput(
            "cannot upload a 0-byte blob to Telegram".into(),
        ));
    }

    Ok((part_idx, seen_bytes, md5.map(Md5::finalize_hex)))
}

async fn read_exact_or_eof<'a>(
    reader: &AsyncMutex<Box<dyn AsyncRead + Unpin + Send + 'a>>,
    max_len: usize,
) -> Result<Vec<u8>> {
    let mut guard = reader.lock().await;
    let mut buf = vec![0u8; max_len];
    let mut read = 0usize;
    while read < max_len {
        let n = guard.read(&mut buf[read..]).await?;
        if n == 0 {
            break;
        }
        read += n;
    }
    buf.truncate(read);
    Ok(buf)
}

fn channel_peer_info(ch: &tl::types::Channel, access_hash: i64) -> PeerInfo {
    let kind = if ch.megagroup {
        ChannelKind::Megagroup
    } else if ch.gigagroup {
        ChannelKind::Gigagroup
    } else {
        ChannelKind::Broadcast
    };
    PeerInfo::Channel {
        id: ch.id,
        auth: Some(PeerAuth::from_hash(access_hash)),
        kind: Some(kind),
    }
}

fn channel_can_post(ch: &tl::types::Channel) -> bool {
    if ch.left {
        return false;
    }
    if ch.creator {
        return true;
    }
    if let Some(tl::enums::ChatAdminRights::Rights(rights)) = &ch.admin_rights {
        return ch.megagroup || ch.gigagroup || rights.post_messages;
    }
    if ch.megagroup || ch.gigagroup {
        let is_restricted = |br: &Option<tl::enums::ChatBannedRights>| {
            matches!(
                br,
                Some(tl::enums::ChatBannedRights::Rights(r))
                    if r.view_messages || r.send_messages || r.send_media || r.send_docs
            )
        };
        return !is_restricted(&ch.banned_rights) && !is_restricted(&ch.default_banned_rights);
    }
    false
}

fn channel_info_from_tl(ch: &tl::types::Channel, access_hash: i64) -> ChannelInfo {
    ChannelInfo {
        channel_id: ch.id,
        access_hash,
        title: ch.title.clone(),
        username: ch.username.clone(),
        is_broadcast: ch.broadcast,
        is_megagroup: ch.megagroup,
        is_creator: ch.creator,
        can_post: channel_can_post(ch),
    }
}

fn collect_dialog_page_peers(
    chats: &[tl::enums::Chat],
    users: &[tl::enums::User],
    channel_hashes: &mut HashMap<i64, i64>,
    chat_ids: &mut HashSet<i64>,
    user_hashes: &mut HashMap<i64, i64>,
    channels_by_id: &mut HashMap<i64, ChannelInfo>,
    peer_infos: &mut Vec<PeerInfo>,
) {
    for chat in chats {
        match chat {
            tl::enums::Chat::Channel(ch) => {
                // Skip `min: true` constructors (forwarded-message references with stripped
                // rights and min access_hash that fail with CHANNEL_INVALID on RPCs).
                if ch.min {
                    continue;
                }
                if let Some(access_hash) = ch.access_hash {
                    channel_hashes.insert(ch.id, access_hash);
                    if !ch.left {
                        peer_infos.push(channel_peer_info(ch, access_hash));
                        channels_by_id.insert(ch.id, channel_info_from_tl(ch, access_hash));
                    }
                }
            }
            tl::enums::Chat::ChannelForbidden(ch) => {
                channel_hashes.entry(ch.id).or_insert(ch.access_hash);
            }
            tl::enums::Chat::Chat(ch) => {
                chat_ids.insert(ch.id);
            }
            tl::enums::Chat::Forbidden(ch) => {
                chat_ids.insert(ch.id);
            }
            _ => {}
        }
    }
    for user in users {
        if let tl::enums::User::User(u) = user
            && !u.min
        {
            user_hashes.insert(u.id, u.access_hash.unwrap_or(0));
        }
    }
}

fn peer_key(peer: &tl::enums::Peer) -> (u8, i64) {
    match peer {
        tl::enums::Peer::User(u) => (0, u.user_id),
        tl::enums::Peer::Chat(c) => (1, c.chat_id),
        tl::enums::Peer::Channel(c) => (2, c.channel_id),
    }
}

fn peer_matches(a: &tl::enums::Peer, b: &tl::enums::Peer) -> bool {
    peer_key(a) == peer_key(b)
}

fn message_peer_matches(msg: &tl::enums::Message, target: &tl::enums::Peer) -> bool {
    match msg {
        tl::enums::Message::Message(m) => peer_matches(&m.peer_id, target),
        tl::enums::Message::Service(s) => peer_matches(&s.peer_id, target),
        tl::enums::Message::Empty(e) => e.peer_id.as_ref().is_some_and(|p| peer_matches(p, target)),
    }
}

fn message_date(msg: &tl::enums::Message) -> Option<i32> {
    match msg {
        tl::enums::Message::Message(m) => Some(m.date),
        tl::enums::Message::Service(s) => Some(s.date),
        tl::enums::Message::Empty(_) => None,
    }
}

fn resolve_input_peer(
    peer: &tl::enums::Peer,
    channel_hashes: &HashMap<i64, i64>,
    chat_ids: &HashSet<i64>,
    user_hashes: &HashMap<i64, i64>,
) -> Option<tl::enums::InputPeer> {
    match peer {
        tl::enums::Peer::Channel(pc) => channel_hashes.get(&pc.channel_id).map(|&access_hash| {
            tl::types::InputPeerChannel {
                channel_id: pc.channel_id,
                access_hash,
            }
            .into()
        }),
        tl::enums::Peer::Chat(pc) => chat_ids
            .contains(&pc.chat_id)
            .then(|| tl::types::InputPeerChat { chat_id: pc.chat_id }.into()),
        tl::enums::Peer::User(pu) => user_hashes.get(&pu.user_id).map(|&access_hash| {
            tl::types::InputPeerUser {
                user_id: pu.user_id,
                access_hash,
            }
            .into()
        }),
    }
}

fn extract_next_dialogs_cursor(
    dialogs: &[tl::enums::Dialog],
    messages: &[tl::enums::Message],
    channel_hashes: &HashMap<i64, i64>,
    chat_ids: &HashSet<i64>,
    user_hashes: &HashMap<i64, i64>,
    prev_offset_date: i32,
) -> Option<(i32, i32, tl::enums::InputPeer, (u8, i64))> {
    for dialog in dialogs.iter().rev() {
        let tl::enums::Dialog::Dialog(d) = dialog else {
            continue;
        };
        let Some(input_peer) = resolve_input_peer(&d.peer, channel_hashes, chat_ids, user_hashes)
        else {
            continue;
        };
        let date = messages
            .iter()
            .find(|m| m.id() == d.top_message && message_peer_matches(m, &d.peer))
            .and_then(message_date)
            .or_else(|| {
                messages
                    .iter()
                    .find(|m| m.id() == d.top_message)
                    .and_then(message_date)
            })
            .unwrap_or(prev_offset_date);
        return Some((date, d.top_message, input_peer, peer_key(&d.peer)));
    }
    None
}

fn unpack_messages_list(res: tl::enums::messages::Messages) -> (Vec<tl::enums::Message>, bool) {
    match res {
        tl::enums::messages::Messages::Messages(m) => (m.messages, true),
        tl::enums::messages::Messages::Slice(m) => (m.messages, false),
        tl::enums::messages::Messages::ChannelMessages(m) => (m.messages, false),
        tl::enums::messages::Messages::NotModified(_) => (Vec::new(), true),
    }
}

fn should_stop_history_pagination(
    is_complete: bool,
    min_seen: i32,
    min_id: i32,
    offset_id: i32,
) -> bool {
    is_complete
        || min_seen == i32::MAX
        || min_seen <= min_id.saturating_add(1)
        || (offset_id > 0 && min_seen >= offset_id)
}

async fn paginate_channel_docs<F, Fut, S>(
    filter: &ListDocsFilter,
    max_pages: usize,
    mut fetch_page: F,
    mut on_doc_seen: S,
) -> Result<Vec<UploadedDoc>>
where
    F: FnMut(i32, i32) -> Fut,
    Fut: Future<Output = Result<tl::enums::messages::Messages>>,
    S: FnMut(&UploadedDoc),
{
    let mut results = Vec::new();
    let mut offset_id = if filter.max_msg_id > 0 {
        i32::try_from(filter.max_msg_id)
            .unwrap_or(i32::MAX)
            .saturating_add(1)
    } else {
        0
    };
    let min_id = i32::try_from(filter.min_msg_id.max(0)).unwrap_or(i32::MAX);

    for _page in 0..max_pages {
        let resp = fetch_page(offset_id, min_id).await?;
        let (messages, is_complete) = unpack_messages_list(resp);
        if messages.is_empty() {
            break;
        }

        let mut min_seen = i32::MAX;
        for msg in &messages {
            let id = msg.id();
            if id < min_seen {
                min_seen = id;
            }
            if let Some(doc) = extract_doc_from_message(msg) {
                on_doc_seen(&doc);
                if doc.msg_id <= filter.min_msg_id {
                    continue;
                }
                if filter.max_msg_id > 0 && doc.msg_id > filter.max_msg_id {
                    continue;
                }
                if let Some(prefix) = &filter.prefix
                    && !doc.file_name.starts_with(prefix)
                    && !doc.caption.starts_with(prefix)
                {
                    continue;
                }
                results.push(doc);
                if filter.limit > 0 && results.len() >= filter.limit {
                    return Ok(results);
                }
            }
        }

        if should_stop_history_pagination(is_complete, min_seen, min_id, offset_id) {
            break;
        }
        offset_id = min_seen;
    }

    Ok(results)
}

fn extract_doc_from_media(
    msg_id: i64,
    date: i64,
    caption: String,
    media: Option<&tl::enums::MessageMedia>,
) -> Option<UploadedDoc> {
    let Some(tl::enums::MessageMedia::Document(media_doc)) = media else {
        return None;
    };
    let Some(tl::enums::Document::Document(doc)) = &media_doc.document else {
        return None;
    };
    let file_name = doc
        .attributes
        .iter()
        .find_map(|attr| match attr {
            tl::enums::DocumentAttribute::Filename(f) => Some(f.file_name.clone()),
            _ => None,
        })
        .unwrap_or_default();

    Some(UploadedDoc {
        msg_id,
        file_id: doc.id,
        access_hash: doc.access_hash,
        dc_id: doc.dc_id,
        file_ref: doc.file_reference.clone(),
        size: doc.size.max(0) as u64,
        file_name,
        caption,
        mime_type: doc.mime_type.clone(),
        date,
    })
}

fn extract_doc_from_message(message: &tl::enums::Message) -> Option<UploadedDoc> {
    let tl::enums::Message::Message(msg) = message else {
        return None;
    };
    extract_doc_from_media(
        i64::from(msg.id),
        i64::from(msg.date),
        msg.message.clone(),
        msg.media.as_ref(),
    )
}

#[derive(Debug, Default)]
struct ExtractedForwardedDocs {
    docs: HashMap<i64, UploadedDoc>,
    /// `(src_id, dst_msg_id)` pairs resolved to a destination message ID whose document
    /// payload was omitted from `Updates` and must be fetched via `channels.getMessages`.
    missing_dst_ids: Vec<(i64, i64)>,
}

fn extract_forwarded_docs(
    updates: tl::enums::Updates,
    src_ids: &[i32],
    random_ids: &[i64],
) -> ExtractedForwardedDocs {
    let list = match updates {
        tl::enums::Updates::Updates(u) => u.updates,
        tl::enums::Updates::Combined(u) => u.updates,
        tl::enums::Updates::UpdateShort(u) => vec![u.update],
        tl::enums::Updates::UpdateShortSentMessage(s) => {
            let mut res = ExtractedForwardedDocs::default();
            if src_ids.len() == 1 {
                let src_id = i64::from(src_ids[0]);
                let dst_id = i64::from(s.id);
                if let Some(doc) = extract_doc_from_media(
                    dst_id,
                    i64::from(s.date),
                    String::new(),
                    s.media.as_ref(),
                ) {
                    res.docs.insert(src_id, doc);
                } else if dst_id > 0 {
                    res.missing_dst_ids.push((src_id, dst_id));
                }
            }
            return res;
        }
        _ => return ExtractedForwardedDocs::default(),
    };

    let mut rnd_to_dst = HashMap::new();
    let mut dst_to_doc = HashMap::new();
    for upd in &list {
        match upd {
            tl::enums::Update::MessageId(m) => {
                rnd_to_dst.insert(m.random_id, i64::from(m.id));
            }
            tl::enums::Update::NewChannelMessage(m) => {
                if let Some(doc) = extract_doc_from_message(&m.message) {
                    dst_to_doc.insert(doc.msg_id, doc);
                }
            }
            tl::enums::Update::NewMessage(m) => {
                if let Some(doc) = extract_doc_from_message(&m.message) {
                    dst_to_doc.insert(doc.msg_id, doc);
                }
            }
            _ => {}
        }
    }

    let mut res = ExtractedForwardedDocs::default();
    for (&src_id, &rnd) in src_ids.iter().zip(random_ids.iter()) {
        if let Some(&dst_id) = rnd_to_dst.get(&rnd) {
            if let Some(doc) = dst_to_doc.remove(&dst_id) {
                res.docs.insert(i64::from(src_id), doc);
            } else if dst_id > 0 {
                res.missing_dst_ids.push((i64::from(src_id), dst_id));
            }
        }
    }

    // Fallback when Telegram emits a single NewChannelMessage/NewMessage without Update::MessageId.
    if res.docs.is_empty()
        && res.missing_dst_ids.is_empty()
        && src_ids.len() == 1
        && dst_to_doc.len() == 1
        && let Some((_, doc)) = dst_to_doc.into_iter().next()
    {
        res.docs.insert(i64::from(src_ids[0]), doc);
    }
    res
}

fn user_to_info(user: &grammers_client::peer::User) -> AuthUserInfo {
    AuthUserInfo {
        user_id: user.id().bare_id_unchecked(),
        first_name: user.first_name().unwrap_or_default().to_string(),
        last_name: user.last_name().map(str::to_string),
        username: user.username().map(str::to_string),
        phone: user.phone().map(str::to_string),
    }
}

fn seed_to_positive_i64(raw: u64) -> i64 {
    ((raw & 0x7fff_ffff_ffff_ffff) as i64).max(1)
}

fn next_random_id() -> i64 {
    static NEXT_ID: AtomicI64 = AtomicI64::new(0);
    let current = NEXT_ID.load(Ordering::Relaxed);
    if current == 0 {
        let mut raw = [0u8; 8];
        let seed_u64 = if SysRng.try_fill_bytes(&mut raw).is_ok() {
            u64::from_le_bytes(raw)
        } else {
            let mut h = RandomState::new().build_hasher();
            h.write_u128(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(1),
            );
            h.finish()
        };
        let seed = seed_to_positive_i64(seed_u64);
        let _ = NEXT_ID.compare_exchange(0, seed, Ordering::SeqCst, Ordering::SeqCst);
    }
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    seed_to_positive_i64(id as u64)
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Validates `proxy` and normalizes `socks5`/`socks5h` URLs for `grammers-mtsender`.
///
/// `grammers-mtsender` 0.12.0's `proxy` feature accepts only the `socks5` scheme, and
/// Telegram DC endpoints are already resolved IP `SocketAddr`s, so `socks5h://` is rewritten
/// to `socks5://`. Schemes `grammers-mtsender` cannot tunnel fail loudly with
/// `TmError::Configuration` (password redacted).
fn resolve_grammers_proxy_url(proxy: &str) -> Result<String> {
    let parsed = validate_proxy_url(proxy)?;
    validate_socks5_credentials(parsed.username.as_deref(), parsed.password.as_deref())?;
    match parsed.scheme {
        ProxyScheme::Socks5 => Ok(parsed.raw_url().to_string()),
        ProxyScheme::Socks5h => {
            let rest = parsed
                .raw_url()
                .split_once("://")
                .map(|(_, r)| r)
                .unwrap_or_default();
            Ok(format!("socks5://{rest}"))
        }
        unsupported => Err(TmError::Configuration(format!(
            "proxy {} ({}) is not supported by grammers-mtsender 0.12.0; use socks5:// or socks5h://",
            parsed.redacted_url(),
            unsupported
        ))),
    }
}

fn set_state_if_not_disconnected(
    target: ConnectionState,
) -> impl FnOnce(&ConnectionState) -> Option<ConnectionState> {
    move |cur| (*cur != ConnectionState::Disconnected).then_some(target)
}

fn is_network_invocation_error(err: &InvocationError) -> bool {
    matches!(
        err,
        InvocationError::Io(_) | InvocationError::Transport(_) | InvocationError::Dropped(_)
    )
}

fn next_state_on_rpc_ok(current: &ConnectionState, op_name: &str) -> Option<ConnectionState> {
    if op_name.starts_with("auth.") || op_name == "account.getPassword" {
        return None;
    }
    match current {
        ConnectionState::Connecting
        | ConnectionState::Reconnecting
        | ConnectionState::Error(_) => Some(ConnectionState::Connected),
        ConnectionState::Connected
        | ConnectionState::Unauthorized
        | ConnectionState::Disconnected => None,
    }
}

fn next_state_on_rpc_network_err(
    current: &ConnectionState,
    message: String,
) -> Option<ConnectionState> {
    match current {
        ConnectionState::Connected
        | ConnectionState::Connecting
        | ConnectionState::Reconnecting
        | ConnectionState::Error(_) => Some(ConnectionState::Error(message)),
        ConnectionState::Unauthorized | ConnectionState::Disconnected => None,
    }
}

fn next_state_on_auth_probe(
    current: &ConnectionState,
    outcome: std::result::Result<bool, String>,
) -> Option<ConnectionState> {
    if *current == ConnectionState::Disconnected {
        return None;
    }
    match outcome {
        Ok(true) => Some(ConnectionState::Connected),
        Ok(false) => Some(ConnectionState::Unauthorized),
        Err(msg) => Some(ConnectionState::Error(msg)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::MemoryPersistence;

    #[test]
    fn resolve_proxy_url_normalizes_socks5h_and_rejects_non_socks5() {
        assert_eq!(
            resolve_grammers_proxy_url("socks5://127.0.0.1:1080").unwrap(),
            "socks5://127.0.0.1:1080"
        );
        assert_eq!(
            resolve_grammers_proxy_url("SOCKS5H://alice:secret@127.0.0.1:1080").unwrap(),
            "socks5://alice:secret@127.0.0.1:1080"
        );
        for unsupported in [
            "http://alice:secret@127.0.0.1:8080",
            "https://alice:secret@127.0.0.1:8443",
            "socks4://127.0.0.1:1081",
            "socks4a://127.0.0.1:1081",
        ] {
            let err = resolve_grammers_proxy_url(unsupported).unwrap_err();
            assert!(matches!(err, TmError::Configuration(_)));
            assert!(!err.to_string().contains("secret"));
        }
    }

    #[tokio::test]
    async fn connect_validates_credentials_and_proxy_without_bypassing() {
        let store = Arc::new(MemoryPersistence::new());

        let bad_creds = GrammersConfig::new(AccountId::new(), 0, "");
        assert!(GrammersTransport::connect(bad_creds, store.clone()).await.is_err());

        let mut bad_proxy = GrammersConfig::new(AccountId::new(), 12345, "hash");
        bad_proxy.proxy_url = Some("ftp://127.0.0.1:21".into());
        assert!(matches!(
            GrammersTransport::connect(bad_proxy, store.clone()).await,
            Err(TmError::InvalidInput(_))
        ));

        let mut unsupported_proxy = GrammersConfig::new(AccountId::new(), 12345, "hash");
        unsupported_proxy.proxy_url = Some("http://alice:secret@127.0.0.1:8080".into());
        let err = GrammersTransport::connect(unsupported_proxy, store)
            .await
            .err()
            .expect("must not silently bypass unsupported proxy");
        assert!(matches!(err, TmError::Configuration(_)));
        assert!(!err.to_string().contains("secret"));
    }

    #[test]
    fn extract_forwarded_docs_maps_src_ids_via_random_ids() {
        let make_msg = |msg_id: i32, doc_id: i64, name: &str| {
            tl::enums::Message::Message(tl::types::Message {
                out: true,
                mentioned: false,
                media_unread: false,
                silent: true,
                post: true,
                from_scheduled: false,
                legacy: false,
                edit_hide: false,
                pinned: false,
                noforwards: false,
                invert_media: false,
                offline: false,
                video_processing_pending: false,
                paid_suggested_post_stars: false,
                paid_suggested_post_ton: false,
                id: msg_id,
                from_id: None,
                from_boosts_applied: None,
                from_rank: None,
                peer_id: tl::types::PeerChannel { channel_id: 999 }.into(),
                saved_peer_id: None,
                fwd_from: None,
                via_bot_id: None,
                via_business_bot_id: None,
                guestchat_via_from: None,
                reply_to: None,
                date: 1_700_000_000,
                message: name.to_string(),
                media: Some(
                    tl::types::MessageMediaDocument {
                        nopremium: false,
                        spoiler: false,
                        video: false,
                        round: false,
                        voice: false,
                        document: Some(
                            tl::types::Document {
                                id: doc_id,
                                access_hash: doc_id + 10,
                                file_reference: vec![1, 2, 3],
                                date: 1_700_000_000,
                                mime_type: "application/octet-stream".into(),
                                size: 4096,
                                thumbs: None,
                                video_thumbs: None,
                                dc_id: 5,
                                attributes: vec![tl::types::DocumentAttributeFilename {
                                    file_name: name.to_string(),
                                }
                                .into()],
                            }
                            .into(),
                        ),
                        alt_documents: None,
                        video_cover: None,
                        video_timestamp: None,
                        ttl_seconds: None,
                    }
                    .into(),
                ),
                reply_markup: None,
                entities: None,
                views: None,
                forwards: None,
                replies: None,
                edit_date: None,
                post_author: None,
                grouped_id: None,
                reactions: None,
                restriction_reason: None,
                ttl_period: None,
                quick_reply_shortcut_id: None,
                effect: None,
                factcheck: None,
                report_delivery_until_date: None,
                paid_message_stars: None,
                suggested_post: None,
                schedule_repeat_period: None,
                summary_from_language: None,
                rich_message: None,
            })
        };

        let updates = tl::enums::Updates::Updates(tl::types::Updates {
            updates: vec![
                tl::types::UpdateMessageId {
                    id: 501,
                    random_id: 111,
                }
                .into(),
                tl::types::UpdateMessageId {
                    id: 502,
                    random_id: 222,
                }
                .into(),
                tl::types::UpdateNewChannelMessage {
                    message: make_msg(501, 9001, "pack-a.bin"),
                    pts: 1,
                    pts_count: 1,
                }
                .into(),
                tl::types::UpdateNewChannelMessage {
                    message: make_msg(502, 9002, "pack-b.bin"),
                    pts: 2,
                    pts_count: 1,
                }
                .into(),
            ],
            users: Vec::new(),
            chats: Vec::new(),
            date: 1_700_000_000,
            seq: 0,
        });

        let extracted = extract_forwarded_docs(updates, &[10, 20], &[111, 222]);
        assert!(extracted.missing_dst_ids.is_empty());
        let mapped = extracted.docs;
        assert_eq!(mapped.len(), 2);
        assert_eq!(mapped[&10].msg_id, 501);
        assert_eq!(mapped[&10].file_id, 9001);
        assert_eq!(mapped[&10].file_name, "pack-a.bin");
        assert_eq!(mapped[&20].msg_id, 502);
        assert_eq!(mapped[&20].file_id, 9002);

        // Update::MessageId without embedded NewChannelMessage records missing_dst_ids for fallback.
        let id_only = tl::enums::Updates::Updates(tl::types::Updates {
            updates: vec![
                tl::types::UpdateMessageId {
                    id: 601,
                    random_id: 333,
                }
                .into(),
                tl::types::UpdateMessageId {
                    id: 602,
                    random_id: 444,
                }
                .into(),
                tl::types::UpdateNewChannelMessage {
                    message: make_msg(601, 9101, "present.bin"),
                    pts: 3,
                    pts_count: 1,
                }
                .into(),
            ],
            users: Vec::new(),
            chats: Vec::new(),
            date: 1_700_000_000,
            seq: 0,
        });
        let partial = extract_forwarded_docs(id_only, &[30, 40], &[333, 444]);
        assert_eq!(partial.docs.len(), 1);
        assert_eq!(partial.docs[&30].msg_id, 601);
        assert_eq!(partial.missing_dst_ids, vec![(40, 602)]);

        // Updates::UpdateShort with NewChannelMessage resolves directly.
        let short_msg = tl::enums::Updates::UpdateShort(tl::types::UpdateShort {
            update: tl::types::UpdateNewChannelMessage {
                message: make_msg(701, 9201, "short.bin"),
                pts: 4,
                pts_count: 1,
            }
            .into(),
            date: 1_700_000_000,
        });
        let from_short = extract_forwarded_docs(short_msg, &[0], &[555]);
        assert_eq!(from_short.docs.len(), 1);
        assert_eq!(from_short.docs[&0].msg_id, 701);
        assert!(from_short.missing_dst_ids.is_empty());

        // Updates::UpdateShort with Update::MessageId falls back via missing_dst_ids.
        let short_id = tl::enums::Updates::UpdateShort(tl::types::UpdateShort {
            update: tl::types::UpdateMessageId {
                id: 702,
                random_id: 666,
            }
            .into(),
            date: 1_700_000_000,
        });
        let from_short_id = extract_forwarded_docs(short_id, &[0], &[666]);
        assert!(from_short_id.docs.is_empty());
        assert_eq!(from_short_id.missing_dst_ids, vec![(0, 702)]);

        // Updates::UpdateShortSentMessage with embedded document extracts directly.
        let short_sent_with_doc =
            tl::enums::Updates::UpdateShortSentMessage(tl::types::UpdateShortSentMessage {
                out: true,
                id: 801,
                pts: 5,
                pts_count: 1,
                date: 1_700_000_123,
                media: Some(
                    tl::types::MessageMediaDocument {
                        nopremium: false,
                        spoiler: false,
                        video: false,
                        round: false,
                        voice: false,
                        document: Some(
                            tl::types::Document {
                                id: 9301,
                                access_hash: 9311,
                                file_reference: vec![9, 8, 7],
                                date: 1_700_000_123,
                                mime_type: "application/octet-stream".into(),
                                size: 8192,
                                thumbs: None,
                                video_thumbs: None,
                                dc_id: 4,
                                attributes: vec![tl::types::DocumentAttributeFilename {
                                    file_name: "sent-short.bin".into(),
                                }
                                .into()],
                            }
                            .into(),
                        ),
                        alt_documents: None,
                        video_cover: None,
                        video_timestamp: None,
                        ttl_seconds: None,
                    }
                    .into(),
                ),
                entities: None,
                ttl_period: None,
            });
        let from_sent_doc = extract_forwarded_docs(short_sent_with_doc, &[0], &[777]);
        assert_eq!(from_sent_doc.docs.len(), 1);
        assert_eq!(from_sent_doc.docs[&0].msg_id, 801);
        assert_eq!(from_sent_doc.docs[&0].file_id, 9301);
        assert_eq!(from_sent_doc.docs[&0].file_name, "sent-short.bin");
        assert!(from_sent_doc.missing_dst_ids.is_empty());

        // Updates::UpdateShortSentMessage without media falls back via missing_dst_ids.
        let short_sent_no_media =
            tl::enums::Updates::UpdateShortSentMessage(tl::types::UpdateShortSentMessage {
                out: true,
                id: 802,
                pts: 6,
                pts_count: 1,
                date: 1_700_000_124,
                media: None,
                entities: None,
                ttl_period: None,
            });
        let from_sent_empty = extract_forwarded_docs(short_sent_no_media, &[0], &[888]);
        assert!(from_sent_empty.docs.is_empty());
        assert_eq!(from_sent_empty.missing_dst_ids, vec![(0, 802)]);
    }

    #[tokio::test]
    async fn upload_pipeline_completes_over_2mib_without_deadlock() {
        use std::io::Cursor;
        use std::sync::atomic::AtomicUsize;

        // 5 MiB = 10 parts of 512 KiB (> 4 * 512 KiB = 2 MiB default worker window).
        let payload: Vec<u8> = (0..(5 * 1024 * 1024)).map(|i| (i % 251) as u8).collect();
        let total_size = payload.len() as u64;
        let req = UploadRequest::new("big.bin", "test", total_size);
        let total_parts = validate_upload_request(&req).unwrap();
        assert_eq!(total_parts, 10);

        let mut expected_md5 = Md5::new();
        expected_md5.update(&payload);
        let expected_hex = expected_md5.finalize_hex();

        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let seen_parts = Arc::new(Mutex::new(Vec::new()));
        let tracker = TransferTracker::new();
        tracker.start_transfer("up-test", None, "big.bin", TransferDirection::Upload, total_size);
        let limiter = RateLimiter::unlimited();

        let (parts, bytes, md5_hex) = tokio::time::timeout(
            Duration::from_secs(10),
            run_upload_pipeline(
                Box::new(Cursor::new(payload)),
                total_size,
                total_parts,
                4,
                true,
                &HashSet::new(),
                &limiter,
                &tracker,
                "up-test",
                None,
                None,
                |idx, _chunk| {
                    let in_flight = Arc::clone(&in_flight);
                    let max_in_flight = Arc::clone(&max_in_flight);
                    let seen_parts = Arc::clone(&seen_parts);
                    async move {
                        let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(cur, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        seen_parts.lock().unwrap().push(idx);
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    }
                },
            ),
        )
        .await
        .expect("upload pipeline must not deadlock on >2 MiB payload")
        .unwrap();

        assert_eq!(parts, 10);
        assert_eq!(bytes, total_size);
        assert_eq!(md5_hex.as_deref(), Some(expected_hex.as_str()));
        assert!(max_in_flight.load(Ordering::SeqCst) <= 4);
        assert!(max_in_flight.load(Ordering::SeqCst) >= 2);
        let mut got = seen_parts.lock().unwrap().clone();
        got.sort_unstable();
        assert_eq!(got, (0..10).collect::<Vec<i32>>());
    }

    #[tokio::test]
    async fn upload_pipeline_supports_resume_with_file_id_and_md5() {
        use std::io::Cursor;

        let payload: Vec<u8> = (0..(2 * 1024 * 1024)).map(|i| (i % 199) as u8).collect();
        let total_size = payload.len() as u64;
        let mut req = UploadRequest::new("resume.bin", "", total_size);
        req.file_id = Some(987654);
        req.skip_parts = HashSet::from([0, 1]);
        let total_parts = validate_upload_request(&req).unwrap();

        let mut expected_md5 = Md5::new();
        expected_md5.update(&payload);
        let expected_hex = expected_md5.finalize_hex();

        let uploaded = Arc::new(Mutex::new(Vec::new()));
        let tracker = TransferTracker::new();
        let limiter = RateLimiter::unlimited();
        let (parts, bytes, md5_hex) = run_upload_pipeline(
            Box::new(Cursor::new(payload)),
            total_size,
            total_parts,
            2,
            true,
            &req.skip_parts,
            &limiter,
            &tracker,
            "up-resume",
            None,
            None,
            |idx, _chunk| {
                let uploaded = Arc::clone(&uploaded);
                async move {
                    uploaded.lock().unwrap().push(idx);
                    Ok(())
                }
            },
        )
        .await
        .unwrap();

        assert_eq!(parts, 4);
        assert_eq!(bytes, total_size);
        assert_eq!(md5_hex.as_deref(), Some(expected_hex.as_str()));
        let mut got = uploaded.lock().unwrap().clone();
        got.sort_unstable();
        assert_eq!(got, vec![2, 3]);
    }

    #[test]
    fn upload_validation_rejects_invalid_resume_and_over_limit() {
        // 0 bytes rejected.
        assert!(validate_upload_request(&UploadRequest::new("e.bin", "", 0)).is_err());

        // skip_parts without file_id rejected.
        let mut no_fid = UploadRequest::new("a.bin", "", 1024 * 1024);
        no_fid.skip_parts.insert(0);
        assert!(validate_upload_request(&no_fid).is_err());

        // file_id == 0 rejected.
        let mut zero_fid = UploadRequest::new("a.bin", "", 1024 * 1024);
        zero_fid.file_id = Some(0);
        assert!(validate_upload_request(&zero_fid).is_err());

        // Out-of-range skip_parts rejected.
        let mut oob = UploadRequest::new("a.bin", "", 1024 * 1024);
        oob.file_id = Some(77);
        oob.skip_parts.insert(2);
        assert!(validate_upload_request(&oob).is_err());

        // > 4000 parts (> 2 GiB) rejected under standard limit.
        let over_2gib =
            (crate::types::MAX_UPLOAD_PARTS_STANDARD as u64 + 1) * MAX_UPLOAD_PART_SIZE as u64;
        assert!(validate_upload_request(&UploadRequest::new("huge.bin", "", over_2gib)).is_err());

        // Allowed when caller opts into Premium limit (<= 8000 parts).
        let mut prem = UploadRequest::new("huge.bin", "", over_2gib);
        prem.max_parts = MAX_UPLOAD_PARTS_PREMIUM;
        assert_eq!(
            validate_upload_request(&prem).unwrap(),
            crate::types::MAX_UPLOAD_PARTS_STANDARD + 1
        );

        // > 8000 parts always rejected.
        let mut over_prem = UploadRequest::new("too_huge.bin", "", over_2gib);
        over_prem.max_parts = MAX_UPLOAD_PARTS_PREMIUM + 1;
        assert!(validate_upload_request(&over_prem).is_err());
    }

    #[test]
    fn download_401_and_file_migrate_guards_prevent_loops() {
        let auth_unreg = InvocationError::Rpc(grammers_mtsender::RpcError {
            code: 401,
            name: "AUTH_KEY_UNREGISTERED".into(),
            value: None,
            caused_by: None,
        });
        let revoked = InvocationError::Rpc(grammers_mtsender::RpcError {
            code: 401,
            name: "SESSION_REVOKED".into(),
            value: None,
            caused_by: None,
        });

        assert_eq!(
            classify_download_401(&auth_unreg, 2, 2, 0),
            DownloadAuthAction::FailUnauthorized
        );
        assert_eq!(
            classify_download_401(&revoked, 5, 2, 0),
            DownloadAuthAction::FailUnauthorized
        );
        assert_eq!(
            classify_download_401(&auth_unreg, 5, 2, 0),
            DownloadAuthAction::ReexportForeignDc
        );
        assert_eq!(
            classify_download_401(&auth_unreg, 5, 2, 1),
            DownloadAuthAction::ReexportForeignDc
        );
        assert_eq!(
            classify_download_401(&auth_unreg, 5, 2, 2),
            DownloadAuthAction::FailAuthRequired
        );

        let mig = |dc: u32| {
            InvocationError::Rpc(grammers_mtsender::RpcError {
                code: 303,
                name: "FILE_MIGRATE".into(),
                value: Some(dc),
                caused_by: None,
            })
        };
        let mut visited = HashSet::from([1]);
        let mut retries = 0usize;
        // Same DC rejected.
        assert!(resolve_file_migrate(&mig(1), 1, &mut visited, &mut retries).is_err());
        // Valid hop succeeds.
        assert_eq!(
            resolve_file_migrate(&mig(2), 1, &mut visited, &mut retries).unwrap(),
            2
        );
        // Cycle back to DC 1 rejected.
        assert!(resolve_file_migrate(&mig(1), 2, &mut visited, &mut retries).is_err());
        // Exhausting MAX_FILE_MIGRATE_RETRIES (4) stops redirects.
        let mut cur = 2;
        for next in [3, 4, 5] {
            cur = resolve_file_migrate(&mig(next), cur, &mut visited, &mut retries).unwrap();
        }
        assert!(resolve_file_migrate(&mig(6), cur, &mut visited, &mut retries).is_err());
    }

    #[test]
    fn random_id_seed_mask_and_values_are_positive_non_colliding() {
        assert_eq!(seed_to_positive_i64(0), 1);
        assert_eq!(seed_to_positive_i64(0x8000_0000_0000_0000), 1);
        assert_eq!(seed_to_positive_i64(0x8000_0000_0000_1234), 0x1234);
        assert_eq!(seed_to_positive_i64(u64::MAX), i64::MAX);
        let a = next_random_id();
        let b = next_random_id();
        assert!(a > 0 && b > 0);
        assert_ne!(a, b);
    }

    #[test]
    fn validate_password_info_rejects_missing_or_invalid_srp() {
        let base = || tl::types::account::Password {
            has_recovery: false,
            has_secure_values: false,
            has_password: true,
            current_algo: None,
            srp_b: Some(vec![1; 256]),
            srp_id: Some(123),
            hint: None,
            email_unconfirmed_pattern: None,
            new_algo: tl::enums::PasswordKdfAlgo::Unknown,
            new_secure_algo: tl::enums::SecurePasswordKdfAlgo::Unknown,
            secure_random: vec![7; 32],
            pending_reset_date: None,
            login_email_pattern: None,
        };

        assert!(validate_password_info(&base()).is_err());

        let mut unknown = base();
        unknown.current_algo = Some(tl::enums::PasswordKdfAlgo::Unknown);
        assert!(validate_password_info(&unknown).is_err());

        let mut bad_pg = base();
        bad_pg.current_algo = Some(
            tl::types::PasswordKdfAlgoSha256Sha256Pbkdf2Hmacsha512iter100000Sha256ModPow {
                salt1: vec![1; 8],
                salt2: vec![2; 8],
                g: 99,
                p: vec![3; 16],
            }
            .into(),
        );
        assert!(validate_password_info(&bad_pg).is_err());

        let mut missing_srp = base();
        missing_srp.srp_b = None;
        missing_srp.srp_id = None;
        assert!(validate_password_info(&missing_srp).is_err());
    }

    #[test]
    fn resolve_grammers_proxy_url_rejects_bad_socks5_creds() {
        assert!(resolve_grammers_proxy_url("socks5://:pass@127.0.0.1:1080").is_err());
        assert!(resolve_grammers_proxy_url("socks5://alice:p%40ss@127.0.0.1:1080").is_err());
        let long = "x".repeat(256);
        assert!(resolve_grammers_proxy_url(&format!("socks5://{long}:pw@127.0.0.1:1080")).is_err());
    }

    fn make_tl_channel(id: i64, access_hash: i64, title: &str) -> tl::types::Channel {
        tl::types::Channel {
            creator: false,
            left: false,
            broadcast: true,
            verified: false,
            megagroup: false,
            restricted: false,
            signatures: false,
            min: false,
            scam: false,
            has_link: false,
            has_geo: false,
            slowmode_enabled: false,
            call_active: false,
            call_not_empty: false,
            fake: false,
            gigagroup: false,
            noforwards: false,
            join_to_send: false,
            join_request: false,
            forum: false,
            stories_hidden: false,
            stories_hidden_min: false,
            stories_unavailable: false,
            signature_profiles: false,
            autotranslation: false,
            broadcast_messages_allowed: false,
            monoforum: false,
            forum_tabs: false,
            in_news: false,
            forum_sidebar: false,
            id,
            access_hash: Some(access_hash),
            title: title.to_string(),
            username: None,
            photo: tl::enums::ChatPhoto::Empty,
            date: 1_700_000_000,
            restriction_reason: None,
            admin_rights: None,
            banned_rights: None,
            default_banned_rights: None,
            participants_count: None,
            usernames: None,
            stories_max_id: None,
            color: None,
            profile_color: None,
            emoji_status: None,
            level: None,
            subscription_until_date: None,
            bot_verification_icon: None,
            send_paid_messages_stars: None,
            linked_monoforum_id: None,
            linked_community_id: None,
            pinned_msg_id: None,
        }
    }

    fn make_tl_dialog(peer: tl::enums::Peer, top_message: i32) -> tl::enums::Dialog {
        tl::enums::Dialog::Dialog(tl::types::Dialog {
            pinned: false,
            unread_mark: false,
            view_forum_as_messages: false,
            peer,
            top_message,
            read_inbox_max_id: 0,
            read_outbox_max_id: 0,
            unread_count: 0,
            unread_mentions_count: 0,
            unread_reactions_count: 0,
            unread_poll_votes_count: 0,
            notify_settings: tl::types::PeerNotifySettings {
                show_previews: None,
                silent: None,
                mute_until: None,
                ios_sound: None,
                android_sound: None,
                other_sound: None,
                stories_muted: None,
                stories_hide_sender: None,
                stories_ios_sound: None,
                stories_android_sound: None,
                stories_other_sound: None,
            }
            .into(),
            pts: None,
            draft: None,
            folder_id: None,
            ttl_period: None,
        })
    }

    #[test]
    fn channel_can_post_and_left_filtering() {
        let mut ch = make_tl_channel(100, 123, "Read Only Broadcast");
        assert!(!channel_can_post(&ch));

        ch.creator = true;
        assert!(channel_can_post(&ch));
        ch.left = true;
        assert!(!channel_can_post(&ch));

        ch.left = false;
        ch.creator = false;
        ch.admin_rights = Some(
            tl::types::ChatAdminRights {
                change_info: false,
                post_messages: true,
                edit_messages: false,
                delete_messages: false,
                ban_users: false,
                invite_users: false,
                pin_messages: false,
                add_admins: false,
                anonymous: false,
                manage_call: false,
                other: false,
                manage_topics: false,
                post_stories: false,
                edit_stories: false,
                delete_stories: false,
                manage_direct_messages: false,
                manage_ranks: false,
                manage_linked_peers: false,
                manage_welcome_messages: false,
            }
            .into(),
        );
        assert!(channel_can_post(&ch));

        if let Some(tl::enums::ChatAdminRights::Rights(ref mut r)) = ch.admin_rights {
            r.post_messages = false;
        }
        assert!(!channel_can_post(&ch));

        let mut group = make_tl_channel(200, 456, "Megagroup");
        group.broadcast = false;
        group.megagroup = true;
        assert!(channel_can_post(&group));
        group.default_banned_rights = Some(
            tl::types::ChatBannedRights {
                view_messages: false,
                send_messages: true,
                send_media: false,
                send_stickers: false,
                send_gifs: false,
                send_games: false,
                send_inline: false,
                embed_links: false,
                send_polls: false,
                change_info: false,
                invite_users: false,
                pin_messages: false,
                manage_topics: false,
                send_photos: false,
                send_videos: false,
                send_roundvideos: false,
                send_audios: false,
                send_voices: false,
                send_docs: false,
                send_plain: false,
                edit_rank: false,
                send_reactions: false,
                manage_linked_peers: false,
                until_date: 0,
            }
            .into(),
        );
        assert!(!channel_can_post(&group));

        let mut left_ch = make_tl_channel(300, 789, "Left Channel");
        left_ch.left = true;
        let mut min_overwrite = make_tl_channel(100, 999999, "Min Copy");
        min_overwrite.min = true;
        min_overwrite.creator = false;
        let mut min_only = make_tl_channel(400, 888888, "Forwarded Min Channel");
        min_only.min = true;
        let mut ch_hashes = HashMap::new();
        let mut chat_ids = HashSet::new();
        let mut user_hashes = HashMap::from([(7i64, 111_222_333i64)]);
        let mut by_id = HashMap::new();
        let mut peers = Vec::new();
        let min_user = tl::enums::User::User(tl::types::User {
            is_self: false,
            contact: false,
            mutual_contact: false,
            deleted: false,
            bot: false,
            bot_chat_history: false,
            bot_nochats: false,
            verified: false,
            restricted: false,
            min: true,
            bot_inline_geo: false,
            support: false,
            scam: false,
            apply_min_photo: false,
            fake: false,
            bot_attach_menu: false,
            premium: false,
            attach_menu_enabled: false,
            bot_can_edit: false,
            close_friend: false,
            stories_hidden: false,
            stories_unavailable: false,
            contact_require_premium: false,
            bot_business: false,
            bot_has_main_app: false,
            bot_forum_view: false,
            bot_forum_can_manage_topics: false,
            bot_can_manage_bots: false,
            bot_guestchat: false,
            bot_guard: false,
            bot_forum_sidebar: false,
            id: 7,
            access_hash: Some(555_555),
            first_name: Some("Min".into()),
            last_name: None,
            username: None,
            phone: None,
            photo: None,
            status: None,
            bot_info_version: None,
            restriction_reason: None,
            bot_inline_placeholder: None,
            lang_code: None,
            emoji_status: None,
            usernames: None,
            stories_max_id: None,
            color: None,
            profile_color: None,
            bot_active_users: None,
            bot_verification_icon: None,
            send_paid_messages_stars: None,
            linked_community_id: None,
        });
        collect_dialog_page_peers(
            &[
                tl::enums::Chat::Channel(ch),
                tl::enums::Chat::Channel(left_ch),
                tl::enums::Chat::Channel(min_overwrite),
                tl::enums::Chat::Channel(min_only),
            ],
            &[min_user],
            &mut ch_hashes,
            &mut chat_ids,
            &mut user_hashes,
            &mut by_id,
            &mut peers,
        );
        assert!(by_id.contains_key(&100));
        assert_eq!(by_id.get(&100).unwrap().access_hash, 123);
        assert_eq!(by_id.get(&100).unwrap().title, "Read Only Broadcast");
        assert!(!by_id.contains_key(&300));
        assert!(!by_id.contains_key(&400));
        assert!(!ch_hashes.contains_key(&400));
        assert_eq!(ch_hashes.get(&100), Some(&123));
        // Left channel hash is still retained for pagination cursor resolution.
        assert_eq!(ch_hashes.get(&300), Some(&789));
        // Min channel must not enter peer_infos either.
        assert_eq!(peers.len(), 1);
        // Min user must not overwrite existing full user hash.
        assert_eq!(user_hashes.get(&7), Some(&111_222_333));
    }

    #[test]
    fn extract_next_dialogs_cursor_handles_folder_service_peer_collision_and_fallback() {
        let ch_peer: tl::enums::Peer = tl::types::PeerChannel { channel_id: 42 }.into();
        let user_peer: tl::enums::Peer = tl::types::PeerUser { user_id: 7 }.into();
        let missing_peer: tl::enums::Peer = tl::types::PeerChannel { channel_id: 999 }.into();

        let dialogs = vec![
            make_tl_dialog(ch_peer.clone(), 10),
            // Unresolvable peer at the end should be skipped in favor of channel 42.
            make_tl_dialog(missing_peer, 11),
            // Archived folder row at the tail must NOT abort pagination.
            tl::enums::Dialog::Folder(tl::types::DialogFolder {
                pinned: false,
                folder: tl::types::Folder {
                    autofill_new_broadcasts: false,
                    autofill_public_groups: false,
                    autofill_new_correspondents: false,
                    id: 1,
                    title: "Archived".into(),
                    photo: None,
                }
                .into(),
                peer: tl::types::PeerChannel { channel_id: 42 }.into(),
                top_message: 99,
                unread_muted_peers_count: 0,
                unread_unmuted_peers_count: 0,
                unread_muted_messages_count: 0,
                unread_unmuted_messages_count: 0,
            }),
        ];

        // Colliding msg id 10: user message has wrong date 111, channel service msg has date 222.
        let messages = vec![
            tl::enums::Message::Message(tl::types::Message {
                out: false,
                mentioned: false,
                media_unread: false,
                silent: false,
                post: false,
                from_scheduled: false,
                legacy: false,
                edit_hide: false,
                pinned: false,
                noforwards: false,
                invert_media: false,
                offline: false,
                video_processing_pending: false,
                paid_suggested_post_stars: false,
                paid_suggested_post_ton: false,
                id: 10,
                from_id: None,
                from_boosts_applied: None,
                from_rank: None,
                peer_id: user_peer,
                saved_peer_id: None,
                fwd_from: None,
                via_bot_id: None,
                via_business_bot_id: None,
                reply_to: None,
                date: 111,
                message: "dm".into(),
                media: None,
                reply_markup: None,
                entities: None,
                views: None,
                forwards: None,
                replies: None,
                edit_date: None,
                post_author: None,
                grouped_id: None,
                reactions: None,
                restriction_reason: None,
                ttl_period: None,
                quick_reply_shortcut_id: None,
                effect: None,
                factcheck: None,
                report_delivery_until_date: None,
                paid_message_stars: None,
                suggested_post: None,
                schedule_repeat_period: None,
                summary_from_language: None,
                guestchat_via_from: None,
                rich_message: None,
            }),
            tl::enums::Message::Service(tl::types::MessageService {
                out: false,
                mentioned: false,
                media_unread: false,
                reactions_are_possible: false,
                silent: false,
                post: true,
                legacy: false,
                id: 10,
                from_id: None,
                peer_id: ch_peer,
                saved_peer_id: None,
                reply_to: None,
                date: 222,
                action: tl::enums::MessageAction::Empty,
                reactions: None,
                ttl_period: None,
            }),
        ];

        let ch_hashes = HashMap::from([(42i64, 555_666_777_888_999_111i64)]);
        let chat_ids = HashSet::new();
        let user_hashes = HashMap::new();
        let (date, id, peer, pkey) = extract_next_dialogs_cursor(
            &dialogs,
            &messages,
            &ch_hashes,
            &chat_ids,
            &user_hashes,
            0,
        )
        .expect("cursor should be extracted");
        assert_eq!(date, 222);
        assert_eq!(id, 10);
        assert_eq!(pkey, (2, 42));
        assert!(matches!(
            peer,
            tl::enums::InputPeer::Channel(c)
                if c.channel_id == 42 && c.access_hash == 555_666_777_888_999_111
        ));
    }

    #[test]
    fn connection_state_transitions_handle_auth_network_and_shutdown() {
        // Non-auth RPC success flips Connecting / Reconnecting / Error -> Connected.
        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Connecting, "channels.getChannels"),
            Some(ConnectionState::Connected)
        );
        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Reconnecting, "updates.getState"),
            Some(ConnectionState::Connected)
        );
        assert_eq!(
            next_state_on_rpc_ok(
                &ConnectionState::Error("timeout".into()),
                "messages.getDialogs"
            ),
            Some(ConnectionState::Connected)
        );
        // Pre-auth RPCs never mark the transport Connected.
        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Connecting, "auth.exportLoginToken"),
            None
        );
        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Error("io".into()), "auth.importAuthorization"),
            None
        );
        // Disconnected / Unauthorized / Connected do not transition on RPC Ok.
        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Disconnected, "updates.getState"),
            None
        );
        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Unauthorized, "updates.getState"),
            None
        );
        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Connected, "updates.getState"),
            None
        );

        // Network error transitions Connected / Connecting / Reconnecting / Error -> Error(msg).
        assert_eq!(
            next_state_on_rpc_network_err(&ConnectionState::Connected, "reset".into()),
            Some(ConnectionState::Error("reset".into()))
        );
        assert_eq!(
            next_state_on_rpc_network_err(&ConnectionState::Connecting, "unreachable".into()),
            Some(ConnectionState::Error("unreachable".into()))
        );
        assert_eq!(
            next_state_on_rpc_network_err(&ConnectionState::Reconnecting, "eof".into()),
            Some(ConnectionState::Error("eof".into()))
        );
        assert_eq!(
            next_state_on_rpc_network_err(&ConnectionState::Error("old".into()), "new".into()),
            Some(ConnectionState::Error("new".into()))
        );
        // Disconnected / Unauthorized never get overwritten by network errors.
        assert_eq!(
            next_state_on_rpc_network_err(&ConnectionState::Disconnected, "dropped".into()),
            None
        );
        assert_eq!(
            next_state_on_rpc_network_err(&ConnectionState::Unauthorized, "dropped".into()),
            None
        );
        // Recovery after network error succeeds cleanly.
        let after_err =
            next_state_on_rpc_network_err(&ConnectionState::Connected, "reset".into()).unwrap();
        assert_eq!(
            next_state_on_rpc_ok(&after_err, "updates.getState"),
            Some(ConnectionState::Connected)
        );

        // Auth probe updates state appropriately unless Disconnected.
        assert_eq!(
            next_state_on_auth_probe(&ConnectionState::Connecting, Ok(true)),
            Some(ConnectionState::Connected)
        );
        assert_eq!(
            next_state_on_auth_probe(&ConnectionState::Error("net".into()), Ok(true)),
            Some(ConnectionState::Connected)
        );
        assert_eq!(
            next_state_on_auth_probe(&ConnectionState::Connected, Ok(false)),
            Some(ConnectionState::Unauthorized)
        );
        assert_eq!(
            next_state_on_auth_probe(&ConnectionState::Connected, Err("io".into())),
            Some(ConnectionState::Error("io".into()))
        );
        assert_eq!(
            next_state_on_auth_probe(&ConnectionState::Disconnected, Ok(true)),
            None
        );
        assert_eq!(
            next_state_on_auth_probe(&ConnectionState::Disconnected, Err("dropped".into())),
            None
        );
    }

    #[test]
    fn is_network_invocation_error_classifies_only_connectivity_failures() {
        assert!(is_network_invocation_error(&InvocationError::Io(
            std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset")
        )));
        assert!(is_network_invocation_error(&InvocationError::Dropped(
            "runner stopped"
        )));
        assert!(!is_network_invocation_error(&InvocationError::Rpc(
            grammers_mtsender::RpcError {
                code: 400,
                name: "CHANNEL_INVALID".into(),
                value: None,
                caused_by: None,
            }
        )));
        assert!(!is_network_invocation_error(&InvocationError::Rpc(
            grammers_mtsender::RpcError {
                code: 420,
                name: "FLOOD_WAIT".into(),
                value: Some(5),
                caused_by: None,
            }
        )));
    }

    fn make_test_doc_message(msg_id: i32, doc_id: i64, name: &str) -> tl::enums::Message {
        tl::enums::Message::Message(tl::types::Message {
            out: true,
            mentioned: false,
            media_unread: false,
            silent: true,
            post: true,
            from_scheduled: false,
            legacy: false,
            edit_hide: false,
            pinned: false,
            noforwards: false,
            invert_media: false,
            offline: false,
            video_processing_pending: false,
            paid_suggested_post_stars: false,
            paid_suggested_post_ton: false,
            id: msg_id,
            from_id: None,
            from_boosts_applied: None,
            from_rank: None,
            peer_id: tl::types::PeerChannel { channel_id: 999 }.into(),
            saved_peer_id: None,
            fwd_from: None,
            via_bot_id: None,
            via_business_bot_id: None,
            guestchat_via_from: None,
            reply_to: None,
            date: 1_700_000_000 + msg_id,
            message: name.to_string(),
            media: Some(
                tl::types::MessageMediaDocument {
                    nopremium: false,
                    spoiler: false,
                    video: false,
                    round: false,
                    voice: false,
                    document: Some(
                        tl::types::Document {
                            id: doc_id,
                            access_hash: doc_id + 100,
                            file_reference: vec![1, 2, 3],
                            date: 1_700_000_000 + msg_id,
                            mime_type: "application/octet-stream".into(),
                            size: 1024,
                            thumbs: None,
                            video_thumbs: None,
                            dc_id: 5,
                            attributes: vec![tl::types::DocumentAttributeFilename {
                                file_name: name.to_string(),
                            }
                            .into()],
                        }
                        .into(),
                    ),
                    alt_documents: None,
                    video_cover: None,
                    video_timestamp: None,
                    ttl_seconds: None,
                }
                .into(),
            ),
            reply_markup: None,
            entities: None,
            views: None,
            forwards: None,
            replies: None,
            edit_date: None,
            post_author: None,
            grouped_id: None,
            reactions: None,
            restriction_reason: None,
            ttl_period: None,
            quick_reply_shortcut_id: None,
            effect: None,
            factcheck: None,
            report_delivery_until_date: None,
            paid_message_stars: None,
            suggested_post: None,
            schedule_repeat_period: None,
            summary_from_language: None,
            rich_message: None,
        })
    }

    fn make_channel_messages_page(messages: Vec<tl::enums::Message>) -> tl::enums::messages::Messages {
        tl::enums::messages::Messages::ChannelMessages(tl::types::messages::ChannelMessages {
            inexact: false,
            pts: 1,
            count: 500,
            offset_id_offset: None,
            messages,
            topics: Vec::new(),
            chats: Vec::new(),
            users: Vec::new(),
        })
    }

    #[tokio::test]
    async fn channel_history_pagination_continues_past_short_pages_with_deleted_holes() {
        // Verify unpack_messages_list completeness flags across all variants.
        let (_, complete_full) = unpack_messages_list(tl::enums::messages::Messages::Messages(
            tl::types::messages::Messages {
                messages: Vec::new(),
                topics: Vec::new(),
                chats: Vec::new(),
                users: Vec::new(),
            },
        ));
        assert!(complete_full);

        let (_, complete_not_mod) =
            unpack_messages_list(tl::enums::messages::Messages::NotModified(
                tl::types::messages::MessagesNotModified { count: 0 },
            ));
        assert!(complete_not_mod);

        let (_, complete_slice) = unpack_messages_list(tl::enums::messages::Messages::Slice(
            tl::types::messages::MessagesSlice {
                inexact: false,
                count: 50,
                next_rate: None,
                offset_id_offset: None,
                search_flood: None,
                messages: Vec::new(),
                topics: Vec::new(),
                chats: Vec::new(),
                users: Vec::new(),
            },
        ));
        assert!(!complete_slice);

        let (_, complete_channel) = unpack_messages_list(make_channel_messages_page(Vec::new()));
        assert!(!complete_channel);

        // Simulate a channel with deleted holes: each ChannelMessages page returns far fewer
        // than HISTORY_PAGE_SIZE (100) messages, yet older messages exist on subsequent pages.
        let requested_offsets = Arc::new(Mutex::new(Vec::new()));
        let offsets_ref = Arc::clone(&requested_offsets);
        let seen_ids = Arc::new(Mutex::new(Vec::new()));
        let seen_ref = Arc::clone(&seen_ids);

        let docs = paginate_channel_docs(
            &ListDocsFilter::default(),
            MAX_HISTORY_PAGES,
            move |offset_id, _min_id| {
                let offsets_ref = Arc::clone(&offsets_ref);
                async move {
                    offsets_ref.lock().unwrap().push(offset_id);
                    let page = match offset_id {
                        0 => make_channel_messages_page(vec![
                            make_test_doc_message(150, 1150, "tm2-op-150.bin"),
                            make_test_doc_message(120, 1120, "tm2-op-120.bin"),
                        ]),
                        120 => make_channel_messages_page(vec![
                            make_test_doc_message(80, 1080, "tm2-op-080.bin"),
                            make_test_doc_message(40, 1040, "tm2-op-040.bin"),
                        ]),
                        40 => make_channel_messages_page(vec![
                            make_test_doc_message(10, 1010, "tm2-op-010.bin"),
                        ]),
                        _ => make_channel_messages_page(Vec::new()),
                    };
                    Ok(page)
                }
            },
            |doc| {
                seen_ref.lock().unwrap().push(doc.msg_id);
            },
        )
        .await
        .unwrap();

        let ids: Vec<i64> = docs.iter().map(|d| d.msg_id).collect();
        assert_eq!(ids, vec![150, 120, 80, 40, 10]);
        assert_eq!(*seen_ids.lock().unwrap(), vec![150, 120, 80, 40, 10]);
        assert_eq!(*requested_offsets.lock().unwrap(), vec![0, 120, 40, 10]);

        // Stops immediately when min_seen reaches min_id + 1 (no redundant trailing RPC).
        let calls = Arc::new(Mutex::new(0usize));
        let calls_ref = Arc::clone(&calls);
        let bounded = paginate_channel_docs(
            &ListDocsFilter {
                min_msg_id: 39,
                ..ListDocsFilter::default()
            },
            MAX_HISTORY_PAGES,
            move |_offset_id, _min_id| {
                let calls_ref = Arc::clone(&calls_ref);
                async move {
                    *calls_ref.lock().unwrap() += 1;
                    Ok(make_channel_messages_page(vec![
                        make_test_doc_message(80, 2080, "op-80.bin"),
                        make_test_doc_message(40, 2040, "op-40.bin"),
                    ]))
                }
            },
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(bounded.len(), 2);
        assert_eq!(*calls.lock().unwrap(), 1);

        // Stops cleanly if server returns non-decreasing message IDs (prevents infinite loop).
        let stuck_calls = Arc::new(Mutex::new(0usize));
        let stuck_ref = Arc::clone(&stuck_calls);
        let _ = paginate_channel_docs(
            &ListDocsFilter::default(),
            MAX_HISTORY_PAGES,
            move |_offset_id, _min_id| {
                let stuck_ref = Arc::clone(&stuck_ref);
                async move {
                    *stuck_ref.lock().unwrap() += 1;
                    Ok(make_channel_messages_page(vec![
                        make_test_doc_message(50, 3050, "stuck.bin"),
                    ]))
                }
            },
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(*stuck_calls.lock().unwrap(), 2);
    }

    #[test]
    fn qr_login_update_detection_and_poll_caching() {
        let short_login = UpdatesLike::Updates(tl::enums::Updates::UpdateShort(
            tl::types::UpdateShort {
                update: tl::enums::Update::LoginToken,
                date: 1_700_000_000,
            },
        ));
        assert!(updates_like_has_login_token(&short_login));

        let full_login = UpdatesLike::Updates(tl::enums::Updates::Updates(tl::types::Updates {
            updates: vec![tl::enums::Update::LoginToken],
            users: Vec::new(),
            chats: Vec::new(),
            date: 1_700_000_000,
            seq: 1,
        }));
        assert!(updates_like_has_login_token(&full_login));

        let combined_login =
            UpdatesLike::Updates(tl::enums::Updates::Combined(tl::types::UpdatesCombined {
                updates: vec![tl::enums::Update::LoginToken],
                users: Vec::new(),
                chats: Vec::new(),
                date: 1_700_000_000,
                seq_start: 1,
                seq: 1,
            }));
        assert!(updates_like_has_login_token(&combined_login));

        let unrelated = UpdatesLike::Updates(tl::enums::Updates::TooLong);
        assert!(!updates_like_has_login_token(&unrelated));
        assert!(!updates_like_has_login_token(&UpdatesLike::ConnectionClosed));

        let qr = build_qr_login_token(vec![1, 2, 3, 4], 1_700_000_030).unwrap();
        // No cached token -> must invoke exportLoginToken.
        assert!(qr_poll_needs_rpc(None, false, 1_700_000_000));
        // Cached unexpired token with no Update::LoginToken -> do NOT spam exportLoginToken.
        assert!(!qr_poll_needs_rpc(Some(&qr), false, 1_700_000_010));
        assert!(!qr_poll_needs_rpc(Some(&qr), false, 1_700_000_029));
        // Update::LoginToken arrived -> invoke immediately even before expiry.
        assert!(qr_poll_needs_rpc(Some(&qr), true, 1_700_000_005));
        // At or past expiry -> invoke to check completion / rotate.
        assert!(qr_poll_needs_rpc(Some(&qr), false, 1_700_000_030));
        assert!(qr_poll_needs_rpc(Some(&qr), false, 1_700_000_035));
    }

    #[tokio::test]
    async fn doc_coords_cache_effective_dc_and_shutdown_cleans_updates_task() {
        assert_eq!(resolve_effective_dc_id(0, 2), 2);
        assert_eq!(resolve_effective_dc_id(-3, 5), 5);
        assert_eq!(resolve_effective_dc_id(4, 2), 4);

        let store = Arc::new(MemoryPersistence::new());
        let cfg = GrammersConfig::new(AccountId::new(), 12345, "0123456789abcdef");
        let tr = GrammersTransport::connect(cfg, store).await.unwrap();
        assert!(tr.updates_task.lock().await.is_some());

        let doc = UploadedDoc {
            msg_id: 42,
            file_id: 900_001,
            access_hash: -123_456_789,
            dc_id: 4,
            file_ref: vec![0xaa, 0xbb, 0xcc],
            size: 4096,
            file_name: "blob.bin".into(),
            caption: String::new(),
            mime_type: "application/octet-stream".into(),
            date: 1_700_000_000,
        };
        tr.store_doc_coords(777, &doc);
        let cached = tr.cached_doc_coords(777, 42).expect("cached full coords");
        assert_eq!(cached.file_id, 900_001);
        assert_eq!(cached.access_hash, -123_456_789);
        assert_eq!(cached.dc_id, 4);
        assert_eq!(cached.file_ref, vec![0xaa, 0xbb, 0xcc]);

        tr.shutdown().await;
        assert!(tr.updates_task.lock().await.is_none());
        assert_eq!(tr.connection_state(), ConnectionState::Disconnected);
    }

    #[test]
    fn home_migrate_guard_and_foreign_dc_auth_epoch_coalescing() {
        let mut visited = HashSet::from([2]);
        let mut retries = 0usize;
        assert!(resolve_home_migrate(0, 2, &mut visited, &mut retries).is_err());
        assert!(resolve_home_migrate(2, 2, &mut visited, &mut retries).is_err());
        assert_eq!(resolve_home_migrate(4, 2, &mut visited, &mut retries).unwrap(), 4);
        // Cycle back to DC 2 rejected.
        assert!(resolve_home_migrate(2, 4, &mut visited, &mut retries).is_err());
        let mut cur = 4;
        for next in [1, 3, 5] {
            cur = resolve_home_migrate(next, cur, &mut visited, &mut retries).unwrap();
        }
        // Exceeding MAX_HOME_MIGRATE_RETRIES (4) rejected.
        assert!(resolve_home_migrate(6, cur, &mut visited, &mut retries).is_err());

        // Epoch coalescing prevents N parallel tasks from stampeding copy_auth_to_dc.
        let mut epochs = ForeignDcAuthEpochs::default();
        assert_eq!(epochs.current_epoch(2, 5), 0);
        assert!(!epochs.already_refreshed(2, 5, 0));
        // Task 1 finishes export/import and bumps epoch 0 -> 1.
        assert_eq!(epochs.record_completed(2, 5), 1);
        // Tasks 2..N that all observed epoch 0 before their 401 see already_refreshed == true.
        assert!(epochs.already_refreshed(2, 5, 0));
        // A later genuine expiry observed at epoch 1 is NOT skipped.
        assert!(!epochs.already_refreshed(2, 5, 1));
        assert_eq!(epochs.record_completed(2, 5), 2);
        assert!(epochs.already_refreshed(2, 5, 1));
        // Separate home DC has independent epoch tracking.
        assert_eq!(epochs.current_epoch(4, 5), 0);
        assert!(!epochs.already_refreshed(4, 5, 0));
        epochs.clear();
        assert_eq!(epochs.current_epoch(2, 5), 0);
    }

    #[test]
    fn sent_code_payment_required_and_preauth_password_state() {
        let pay = tl::types::auth::SentCodePaymentRequired {
            store_product: "sms_fee".into(),
            phone_code_hash: "hash".into(),
            support_email_address: "support@telegram.org".into(),
            support_email_subject: "SMS".into(),
            premium_days: 7,
            currency: "USD".into(),
            amount: 199,
        };
        let err = map_sent_code_payment_required(&pay);
        assert!(matches!(err, TmError::AuthRequired(_)));
        let msg = err.to_string();
        assert!(msg.contains("USD"));
        assert!(msg.contains("QR"));

        assert_eq!(
            next_state_on_rpc_ok(&ConnectionState::Connecting, "account.getPassword"),
            None
        );
    }
}
