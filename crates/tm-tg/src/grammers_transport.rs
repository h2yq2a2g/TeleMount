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
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::stream::{FuturesUnordered, StreamExt};
use grammers_client::client::{LoginToken, PasswordToken};
use grammers_client::{Client, SignInError};
use grammers_mtsender::{ConnectionParams, InvocationError, NoRetries, SenderPool};
use grammers_session::Session;
use grammers_session::types::{ChannelKind, PeerAuth, PeerInfo};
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
    file_migrate_dc_id, flood_wait_seconds, is_file_ref_expired, is_transient_rpc_error,
    is_unauthorized, map_invocation_error, map_sign_in_error,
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
const MAX_QR_MIGRATE_RETRIES: usize = 4;
const MAX_FLOOD_WAIT_RETRIES: usize = 6;
const MAX_TRANSIENT_RETRIES: usize = 3;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const HISTORY_PAGE_SIZE: i32 = 100;
const DIALOGS_PAGE_SIZE: i32 = 100;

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

struct PendingAuth {
    login_token: Option<LoginToken>,
    password_token: Option<PasswordToken>,
    password_required: bool,
}

type FileRefCache = Arc<Mutex<HashMap<(i64, i64), Vec<u8>>>>;

/// Live Telegram MTProto transport backed by `grammers` 0.12.0.
pub struct GrammersTransport {
    account_id: AccountId,
    api_id: i32,
    api_hash: Zeroizing<String>,
    flood_wait_max_secs: u64,
    session: Arc<PersistedSession>,
    client: Client,
    runner_task: AsyncMutex<Option<JoinHandle<()>>>,
    state: Arc<Mutex<ConnectionState>>,
    up_limiter: RateLimiter,
    down_limiter: RateLimiter,
    tracker: TransferTracker,
    auth_pending: AsyncMutex<PendingAuth>,
    /// In-memory cache of refreshed `(channel_id, msg_id) -> file_ref` bytes.
    file_ref_cache: FileRefCache,
    auth_copied_dcs: AsyncMutex<Vec<i32>>,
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
        let client = Client::new(pool.handle);
        let runner_task = tokio::spawn(pool.runner.run());
        // Drop unused updates receiver unless a dedicated realtime sync listener is attached.
        drop(pool.updates);

        Ok(Self {
            account_id: config.account_id,
            api_id: config.api_id,
            api_hash,
            flood_wait_max_secs: config.flood_wait_auto_sleep_max_secs,
            session,
            client,
            runner_task: AsyncMutex::new(Some(runner_task)),
            state: Arc::new(Mutex::new(ConnectionState::Connecting)),
            up_limiter: RateLimiter::new_kbps(config.up_limit_kbps),
            down_limiter: RateLimiter::new_kbps(config.down_limit_kbps),
            tracker: TransferTracker::new(),
            auth_pending: AsyncMutex::new(PendingAuth {
                login_token: None,
                password_token: None,
                password_required: false,
            }),
            file_ref_cache: Arc::new(Mutex::new(HashMap::new())),
            auth_copied_dcs: AsyncMutex::new(Vec::new()),
        })
    }

    pub fn account_id(&self) -> AccountId {
        self.account_id
    }

    /// Exports a serialized snapshot of the current `PersistedSession` (`TM2S` v1 bytes).
    pub fn export_session_bytes(&self) -> Result<Vec<u8>> {
        self.session.export_bytes()
    }

    /// Returns the authenticated Telegram user profile if currently signed in.
    pub async fn current_user(&self) -> Result<Option<AuthUserInfo>> {
        match self.invoke_home("users.getUsers", &tl::functions::users::GetUsers {
            id: vec![tl::enums::InputUser::UserSelf],
        })
        .await
        {
            Ok(users) => {
                for user in users {
                    if let tl::enums::User::User(u) = user {
                        self.set_state(ConnectionState::Connected);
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
                self.set_state(ConnectionState::Unauthorized);
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// Starts a Telegram QR login flow using raw TL `auth.exportLoginToken`.
    pub async fn start_qr_login(&self) -> Result<QrLoginToken> {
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

    /// Polls `auth.exportLoginToken` (handling `LoginTokenMigrateTo`, `LoginTokenSuccess`,
    /// and `SESSION_PASSWORD_NEEDED` transitions into 2FA).
    pub async fn poll_qr_login(&self) -> Result<QrPollResult> {
        let req = tl::functions::auth::ExportLoginToken {
            api_id: self.api_id,
            api_hash: self.api_hash.as_str().to_string(),
            except_ids: Vec::new(),
        };

        let token_resp = match self.client.invoke(&req).await {
            Ok(resp) => resp,
            Err(err) if err.is("SESSION_PASSWORD_NEEDED") => {
                return self.prepare_2fa_prompt().await;
            }
            Err(err) => return Err(map_invocation_error(err)),
        };

        self.handle_qr_login_response(token_resp).await
    }

    /// Calls raw TL `auth.importLoginToken` (handling DC migration with bounded cycle checks,
    /// token expiry, and `SESSION_PASSWORD_NEEDED` transitions into 2FA).
    pub async fn import_qr_token(&self, token: &[u8]) -> Result<QrPollResult> {
        let resp = match self
            .client
            .invoke(&tl::functions::auth::ImportLoginToken {
                token: token.to_vec(),
            })
            .await
        {
            Ok(r) => r,
            Err(err) if err.is("SESSION_PASSWORD_NEEDED") => {
                return self.prepare_2fa_prompt().await;
            }
            Err(err) => return Err(map_invocation_error(err)),
        };

        self.handle_qr_login_response(resp).await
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
            if migrate_hops >= MAX_QR_MIGRATE_RETRIES || !visited_dcs.insert(mig.dc_id) {
                return Err(TmError::Telegram(format!(
                    "rejected cyclic or excessive loginTokenMigrateTo (DC {})",
                    mig.dc_id
                )));
            }
            migrate_hops += 1;
            self.session
                .set_home_dc_id(mig.dc_id)
                .await
                .map_err(|e| TmError::Telegram(e.to_string()))?;
            token_resp = match self
                .client
                .invoke_in_dc(
                    mig.dc_id,
                    &tl::functions::auth::ImportLoginToken { token: mig.token },
                )
                .await
            {
                Ok(resp) => resp,
                Err(err) if err.is("SESSION_PASSWORD_NEEDED") => {
                    return self.prepare_2fa_prompt().await;
                }
                Err(err) => return Err(map_invocation_error(err)),
            };
        }

        match token_resp {
            tl::enums::auth::LoginToken::Token(tok) => {
                if i64::from(tok.expires) <= unix_now_secs() {
                    return Ok(QrPollResult::Expired);
                }
                let qr = build_qr_login_token(tok.token, i64::from(tok.expires))?;
                Ok(QrPollResult::Pending(qr))
            }
            tl::enums::auth::LoginToken::Success(ok) => match ok.authorization {
                tl::enums::auth::Authorization::Authorization(auth) => {
                    let user = self.finalize_auth_user(auth.user).await?;
                    Ok(QrPollResult::Authorized(user))
                }
                tl::enums::auth::Authorization::SignUpRequired(_) => Err(TmError::AuthRequired(
                    "sign up with an official Telegram client first".into(),
                )),
            },
            tl::enums::auth::LoginToken::MigrateTo(_) => Err(TmError::Telegram(
                "unexpected repeated loginTokenMigrateTo".into(),
            )),
        }
    }

    /// Requests an OTP login code via SMS or another active Telegram client.
    pub async fn request_login_code(&self, phone: &str) -> Result<()> {
        let token = self
            .client
            .request_login_code(phone.trim(), self.api_hash.as_str())
            .await
            .map_err(map_invocation_error)?;
        let mut pending = self.auth_pending.lock().await;
        pending.login_token = Some(token);
        pending.password_token = None;
        pending.password_required = false;
        Ok(())
    }

    /// Submits the phone OTP verification code obtained after [`Self::request_login_code`].
    pub async fn sign_in_code(&self, code: &str) -> Result<SignInOutcome> {
        let res = {
            let pending = self.auth_pending.lock().await;
            let login_token = pending.login_token.as_ref().ok_or_else(|| {
                TmError::AuthRequired("request_login_code must be called first".into())
            })?;
            self.client.sign_in(login_token, code.trim()).await
        };

        match res {
            Ok(user) => {
                let mut pending = self.auth_pending.lock().await;
                pending.login_token = None;
                pending.password_token = None;
                pending.password_required = false;
                drop(pending);
                self.set_state(ConnectionState::Connected);
                Ok(SignInOutcome::Authorized(user_to_info(&user)))
            }
            Err(SignInError::PasswordRequired(pw_token)) => {
                let hint = pw_token.hint().map(str::to_string);
                let mut pending = self.auth_pending.lock().await;
                pending.login_token = None;
                pending.password_token = Some(pw_token);
                pending.password_required = true;
                Ok(SignInOutcome::PasswordRequired { hint })
            }
            Err(SignInError::SignUpRequired) => Ok(SignInOutcome::SignUpRequired),
            Err(err) => Err(map_sign_in_error(err)),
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
                pending.password_token = None;
                pending.password_required = false;
                drop(pending);
                self.set_state(ConnectionState::Connected);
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
                self.set_state(ConnectionState::Unauthorized);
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
            pending.password_token = None;
            pending.password_required = false;
        }
        self.auth_copied_dcs.lock().await.clear();
        if let Ok(mut cache) = self.file_ref_cache.lock() {
            cache.clear();
        }
        self.set_state(ConnectionState::Unauthorized);
        Ok(())
    }

    async fn fetch_validated_password_token(&self) -> Result<PasswordToken> {
        let password_enum = self
            .client
            .invoke(&tl::functions::account::GetPassword {})
            .await
            .map_err(map_invocation_error)?;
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
        self.set_state(ConnectionState::Connected);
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

    async fn invoke_in_dc_with_retry<R: tl::RemoteCall>(
        &self,
        dc_id: i32,
        op_name: &str,
        req: &R,
        retry_transient: bool,
    ) -> Result<R::Return> {
        let mut flood_attempts = 0usize;
        let mut transient_attempts = 0usize;
        loop {
            match self.client.invoke_in_dc(dc_id, req).await {
                Ok(val) => return Ok(val),
                Err(err) => {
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
                        return Err(TmError::FloodWait { seconds: secs });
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
                    if is_unauthorized(&err)
                        && self.session.home_dc_id().ok() == Some(dc_id)
                    {
                        self.set_state(ConnectionState::Unauthorized);
                    }
                    return Err(map_invocation_error(err));
                }
            }
        }
    }

    async fn copy_auth_to_dc(&self, target_dc: i32, force_refresh: bool) -> Result<()> {
        let mut copied = self.auth_copied_dcs.lock().await;
        if force_refresh {
            copied.retain(|&dc| dc != target_dc);
        } else if copied.contains(&target_dc) {
            return Ok(());
        }
        let home_dc = self
            .session
            .home_dc_id()
            .map_err(|e| TmError::Telegram(e.to_string()))?;
        if target_dc == home_dc {
            return Ok(());
        }
        let tl::enums::auth::ExportedAuthorization::Authorization(exported) = self
            .client
            .invoke(&tl::functions::auth::ExportAuthorization { dc_id: target_dc })
            .await
            .map_err(|err| {
                if is_unauthorized(&err) {
                    self.set_state(ConnectionState::Unauthorized);
                }
                map_invocation_error(err)
            })?;
        self.client
            .invoke_in_dc(
                target_dc,
                &tl::functions::auth::ImportAuthorization {
                    id: exported.id,
                    bytes: exported.bytes,
                },
            )
            .await
            .map_err(map_invocation_error)?;
        copied.push(target_dc);
        Ok(())
    }

    async fn shutdown_runner(&self) {
        self.client.disconnect();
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

    fn cached_file_ref(&self, channel_id: i64, msg_id: i64) -> Option<Vec<u8>> {
        self.file_ref_cache
            .lock()
            .ok()
            .and_then(|g| g.get(&(channel_id, msg_id)).cloned())
    }

    fn store_file_ref(&self, channel_id: i64, msg_id: i64, file_ref: &[u8]) {
        if let Ok(mut g) = self.file_ref_cache.lock() {
            // Keep bounded to avoid unbounded RAM growth over millions of messages.
            if g.len() > 16_384 {
                g.clear();
            }
            g.insert((channel_id, msg_id), file_ref.to_vec());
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

        let messages = unpack_messages_list(resp);
        for msg in messages {
            if let Some(doc) = extract_doc_from_message(&msg)
                && doc.msg_id == msg_id
            {
                self.store_file_ref(channel.channel_id, doc.msg_id, &doc.file_ref);
                return Ok(doc);
            }
        }
        Err(TmError::NotFound(format!(
            "document message {msg_id} not found in channel {}",
            channel.channel_id
        )))
    }
}

impl TgTransport for GrammersTransport {
    fn is_authorized(&self) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            match self.client.is_authorized().await {
                Ok(true) => {
                    self.set_state(ConnectionState::Connected);
                    Ok(true)
                }
                Ok(false) => {
                    self.set_state(ConnectionState::Unauthorized);
                    Ok(false)
                }
                Err(err) => {
                    let mapped = map_invocation_error(err);
                    self.set_state(ConnectionState::Error(mapped.to_string()));
                    Err(mapped)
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

    fn list_channels(&self) -> BoxFuture<'_, Result<Vec<ChannelInfo>>> {
        Box::pin(async move {
            let mut channels = Vec::new();
            let mut offset_date = 0;
            let mut offset_id = 0;
            let mut offset_peer = tl::enums::InputPeer::Empty;

            loop {
                let resp = self
                    .invoke_home(
                        "messages.getDialogs",
                        &tl::functions::messages::GetDialogs {
                            exclude_pinned: false,
                            folder_id: None,
                            offset_date,
                            offset_id,
                            offset_peer: offset_peer.clone(),
                            limit: DIALOGS_PAGE_SIZE,
                            hash: 0,
                        },
                    )
                    .await?;

                let (dialogs, messages, users, chats, is_last) = match resp {
                    tl::enums::messages::Dialogs::Dialogs(d) => {
                        (d.dialogs, d.messages, d.users, d.chats, true)
                    }
                    tl::enums::messages::Dialogs::Slice(d) => {
                        let done = d.dialogs.len() < DIALOGS_PAGE_SIZE as usize;
                        (d.dialogs, d.messages, d.users, d.chats, done)
                    }
                    tl::enums::messages::Dialogs::NotModified(_) => break,
                };

                let mut peer_infos = Vec::new();
                for chat in &chats {
                    if let tl::enums::Chat::Channel(ch) = chat
                        && let Some(access_hash) = ch.access_hash
                    {
                        let kind = if ch.megagroup {
                            ChannelKind::Megagroup
                        } else if ch.gigagroup {
                            ChannelKind::Gigagroup
                        } else {
                            ChannelKind::Broadcast
                        };
                        peer_infos.push(PeerInfo::Channel {
                            id: ch.id,
                            auth: Some(PeerAuth::from_hash(access_hash)),
                            kind: Some(kind),
                        });
                        channels.push(ChannelInfo {
                            channel_id: ch.id,
                            access_hash,
                            title: ch.title.clone(),
                            username: ch.username.clone(),
                            is_broadcast: ch.broadcast,
                            is_megagroup: ch.megagroup,
                            is_creator: ch.creator,
                        });
                    }
                }
                if !peer_infos.is_empty() {
                    let _ = self.session.cache_peers(peer_infos).await;
                }

                if is_last || dialogs.is_empty() {
                    break;
                }
                if let Some(tl::enums::Dialog::Dialog(last)) = dialogs.last() {
                    offset_id = last.top_message;
                    if let Some(msg) = messages.iter().find(|m| m.id() == last.top_message)
                        && let tl::enums::Message::Message(inner) = msg
                    {
                        offset_date = inner.date;
                    }
                    offset_peer = match &last.peer {
                        tl::enums::Peer::Channel(pc) => channels
                            .iter()
                            .find(|c| c.channel_id == pc.channel_id)
                            .map(|info| info.as_ref().to_input_peer())
                            .unwrap_or(tl::enums::InputPeer::Empty),
                        tl::enums::Peer::Chat(pc) => {
                            tl::types::InputPeerChat { chat_id: pc.chat_id }.into()
                        }
                        tl::enums::Peer::User(pu) => users
                            .iter()
                            .find_map(|u| match u {
                                tl::enums::User::User(inner) if inner.id == pu.user_id => Some(
                                    tl::types::InputPeerUser {
                                        user_id: inner.id,
                                        access_hash: inner.access_hash.unwrap_or(0),
                                    }
                                    .into(),
                                ),
                                _ => None,
                            })
                            .unwrap_or(tl::enums::InputPeer::Empty),
                    };
                    if matches!(offset_peer, tl::enums::InputPeer::Empty) {
                        break;
                    }
                } else {
                    break;
                }
            }

            channels.sort_by_key(|c| c.channel_id);
            channels.dedup_by_key(|c| c.channel_id);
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
                        .cache_peer(PeerInfo::Channel {
                            id: ch.id,
                            auth: Some(PeerAuth::from_hash(access_hash)),
                            kind: Some(ChannelKind::Broadcast),
                        })
                        .await;
                    return Ok(ChannelInfo {
                        channel_id: ch.id,
                        access_hash,
                        title: ch.title,
                        username: ch.username,
                        is_broadcast: ch.broadcast,
                        is_megagroup: ch.megagroup,
                        is_creator: ch.creator,
                    });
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
                .invoke_home(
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
                    return Ok(ChannelInfo {
                        channel_id: ch.id,
                        access_hash: resolved_hash,
                        title: ch.title,
                        username: ch.username,
                        is_broadcast: ch.broadcast,
                        is_megagroup: ch.megagroup,
                        is_creator: ch.creator,
                    });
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
                    self.store_file_ref(channel.channel_id, doc.msg_id, &doc.file_ref);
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
            let mut file_ref = self
                .cached_file_ref(channel.channel_id, loc.msg_id)
                .unwrap_or_else(|| loc.file_ref.clone());
            let mut dc_id = loc.dc_id;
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
                        id: loc.file_id,
                        access_hash: loc.access_hash,
                        file_reference: file_ref.clone(),
                        thumb_size: String::new(),
                    }
                    .into(),
                    offset: aligned_offset as i64,
                    limit: aligned_limit,
                };

                match self.client.invoke_in_dc(dc_id, &rpc).await {
                    Ok(tl::enums::upload::File::File(file)) => {
                        transient_retries = 0;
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
                        match classify_download_401(&err, dc_id, home_dc, auth_retries) {
                            DownloadAuthAction::FailUnauthorized => {
                                self.set_state(ConnectionState::Unauthorized);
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
                                    "foreign-DC AUTH_KEY_UNREGISTERED; evicting cache and re-exporting auth"
                                );
                                self.copy_auth_to_dc(dc_id, true).await?;
                            }
                        }
                    }
                    Err(err) if file_migrate_dc_id(&err).is_some() => {
                        let target_dc =
                            resolve_file_migrate(&err, dc_id, &mut visited_dcs, &mut migrate_retries)?;
                        debug!(from_dc = dc_id, to_dc = target_dc, "upload.getFile FILE_MIGRATE");
                        dc_id = target_dc;
                    }
                    Err(err) if is_file_ref_expired(&err) => {
                        if ref_retries >= MAX_FILE_REF_REFRESH_RETRIES {
                            return Err(map_invocation_error(err));
                        }
                        ref_retries += 1;
                        debug!(
                            channel_id = channel.channel_id,
                            msg_id = loc.msg_id,
                            "FILE_REFERENCE_EXPIRED; refreshing via channels.getMessages"
                        );
                        let fresh = self.fetch_doc_meta(channel, loc.msg_id).await?;
                        file_ref = fresh.file_ref;
                        if fresh.dc_id != dc_id {
                            dc_id = fresh.dc_id;
                            visited_dcs.clear();
                            visited_dcs.insert(dc_id);
                        }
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
                            return Err(map_invocation_error(err));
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
                    Err(err) => return Err(map_invocation_error(err)),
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
                    .invoke_home(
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

                let mut by_dst_msg_id = extract_forwarded_docs(updates, &ids, &random_ids);
                for (src_id, doc) in by_dst_msg_id.drain() {
                    self.store_file_ref(to_channel.channel_id, doc.msg_id, &doc.file_ref);
                    mapped.insert(src_id, doc);
                }
            }

            Ok(mapped)
        })
    }

    fn list_channel_docs<'a>(
        &'a self,
        channel: ChannelRef,
        filter: &'a ListDocsFilter,
    ) -> BoxFuture<'a, Result<Vec<UploadedDoc>>> {
        Box::pin(async move {
            let mut results = Vec::new();
            let mut offset_id = if filter.max_msg_id > 0 {
                (filter.max_msg_id as i32).saturating_add(1)
            } else {
                0
            };
            let min_id = filter.min_msg_id.max(0) as i32;

            loop {
                let resp = self
                    .invoke_home(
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
                    .await?;

                let messages = unpack_messages_list(resp);
                if messages.is_empty() {
                    break;
                }

                let page_len = messages.len();
                let mut min_seen = i32::MAX;
                for msg in &messages {
                    let id = msg.id();
                    if id < min_seen {
                        min_seen = id;
                    }
                    if let Some(doc) = extract_doc_from_message(msg) {
                        self.store_file_ref(channel.channel_id, doc.msg_id, &doc.file_ref);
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

                if page_len < HISTORY_PAGE_SIZE as usize || min_seen <= min_id + 1 || min_seen == i32::MAX {
                    break;
                }
                offset_id = min_seen;
            }

            Ok(results)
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
                    .invoke_home(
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
            .invoke_home(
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

        let docs = extract_forwarded_docs(updates, &[0], &[random_id]);
        if let Some(doc) = docs.into_values().next() {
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

fn unpack_messages_list(res: tl::enums::messages::Messages) -> Vec<tl::enums::Message> {
    match res {
        tl::enums::messages::Messages::Messages(m) => m.messages,
        tl::enums::messages::Messages::Slice(m) => m.messages,
        tl::enums::messages::Messages::ChannelMessages(m) => m.messages,
        tl::enums::messages::Messages::NotModified(_) => Vec::new(),
    }
}

fn extract_doc_from_message(message: &tl::enums::Message) -> Option<UploadedDoc> {
    let tl::enums::Message::Message(msg) = message else {
        return None;
    };
    let Some(tl::enums::MessageMedia::Document(media_doc)) = &msg.media else {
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
        msg_id: i64::from(msg.id),
        file_id: doc.id,
        access_hash: doc.access_hash,
        dc_id: doc.dc_id,
        file_ref: doc.file_reference.clone(),
        size: doc.size.max(0) as u64,
        file_name,
        caption: msg.message.clone(),
        mime_type: doc.mime_type.clone(),
        date: i64::from(msg.date),
    })
}

fn extract_forwarded_docs(
    updates: tl::enums::Updates,
    src_ids: &[i32],
    random_ids: &[i64],
) -> HashMap<i64, UploadedDoc> {
    let list = match updates {
        tl::enums::Updates::Updates(u) => u.updates,
        tl::enums::Updates::Combined(u) => u.updates,
        _ => return HashMap::new(),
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

    let mut out = HashMap::new();
    for (&src_id, &rnd) in src_ids.iter().zip(random_ids.iter()) {
        if let Some(dst_id) = rnd_to_dst.get(&rnd)
            && let Some(doc) = dst_to_doc.remove(dst_id)
        {
            out.insert(i64::from(src_id), doc);
        }
    }

    // Fallback when Telegram emits a single NewChannelMessage without Update::MessageId.
    if out.is_empty() && src_ids.len() == 1 && dst_to_doc.len() == 1
        && let Some((_, doc)) = dst_to_doc.into_iter().next()
    {
        out.insert(i64::from(src_ids[0]), doc);
    }
    out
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

        let mapped = extract_forwarded_docs(updates, &[10, 20], &[111, 222]);
        assert_eq!(mapped.len(), 2);
        assert_eq!(mapped[&10].msg_id, 501);
        assert_eq!(mapped[&10].file_id, 9001);
        assert_eq!(mapped[&10].file_name, "pack-a.bin");
        assert_eq!(mapped[&20].msg_id, 502);
        assert_eq!(mapped[&20].file_id, 9002);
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
}
