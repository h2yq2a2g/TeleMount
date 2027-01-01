//! Multi-account Telegram transport pool (`Primary` + `N Backup` mirror accounts).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tm_core::{AccountId, AccountRole, Result, TmError, TransferItem};

use crate::proxy::validate_proxy_url;
use crate::tracker::FloodWaitEvent;
use crate::transport::TgTransport;

struct PoolEntry {
    role: AccountRole,
    transport: Arc<dyn TgTransport>,
}

struct PoolState {
    entries: HashMap<AccountId, PoolEntry>,
    primary_id: Option<AccountId>,
    proxy_url: Option<String>,
    up_limit_kbps: u64,
    down_limit_kbps: u64,
}

/// Manages one Primary and zero or more Backup [`TgTransport`] instances with live
/// rate-limit updates, proxy config validation, atomic role promotion, and clean shutdown.
pub struct TgPool {
    state: RwLock<PoolState>,
}

impl Default for TgPool {
    fn default() -> Self {
        Self::new()
    }
}

impl TgPool {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(PoolState {
                entries: HashMap::new(),
                primary_id: None,
                proxy_url: None,
                up_limit_kbps: 0,
                down_limit_kbps: 0,
            }),
        }
    }

    /// Registers or replaces an account transport in the pool, applying current rate limits.
    pub fn insert(&self, account_id: AccountId, role: AccountRole, transport: Arc<dyn TgTransport>) {
        if let Ok(mut g) = self.state.write() {
            transport.set_rate_limits(g.up_limit_kbps, g.down_limit_kbps);
            if role == AccountRole::Primary {
                if let Some(old_id) = g.primary_id
                    && old_id != account_id
                    && let Some(old) = g.entries.get_mut(&old_id)
                {
                    old.role = AccountRole::Backup;
                }
                g.primary_id = Some(account_id);
            } else if g.primary_id == Some(account_id) {
                g.primary_id = None;
            }
            g.entries.insert(account_id, PoolEntry { role, transport });
        }
    }

    /// Removes and returns an account transport so the caller can shut it down.
    pub fn remove(&self, account_id: AccountId) -> Option<Arc<dyn TgTransport>> {
        let mut g = self.state.write().ok()?;
        let removed = g.entries.remove(&account_id)?;
        if g.primary_id == Some(account_id) {
            g.primary_id = None;
        }
        Some(removed.transport)
    }

    /// Returns the transport for a specific `account_id`, if present.
    pub fn get(&self, account_id: AccountId) -> Option<Arc<dyn TgTransport>> {
        self.state
            .read()
            .ok()
            .and_then(|g| g.entries.get(&account_id).map(|e| Arc::clone(&e.transport)))
    }

    /// Returns the current Primary account ID and transport.
    pub fn primary(&self) -> Option<(AccountId, Arc<dyn TgTransport>)> {
        let g = self.state.read().ok()?;
        let id = g.primary_id?;
        let entry = g.entries.get(&id)?;
        Some((id, Arc::clone(&entry.transport)))
    }

    /// Returns all Backup accounts sorted by `AccountId`.
    pub fn backups(&self) -> Vec<(AccountId, Arc<dyn TgTransport>)> {
        let Ok(g) = self.state.read() else {
            return Vec::new();
        };
        let mut out: Vec<(AccountId, Arc<dyn TgTransport>)> = g
            .entries
            .iter()
            .filter(|(_, e)| e.role == AccountRole::Backup)
            .map(|(id, e)| (*id, Arc::clone(&e.transport)))
            .collect();
        out.sort_by_key(|(id, _)| *id);
        out
    }

    /// Returns all registered account IDs sorted ascending.
    pub fn list_ids(&self) -> Vec<AccountId> {
        let Ok(g) = self.state.read() else {
            return Vec::new();
        };
        let mut ids: Vec<AccountId> = g.entries.keys().copied().collect();
        ids.sort();
        ids
    }

    /// Returns the current role of `account_id`.
    pub fn role_of(&self, account_id: AccountId) -> Option<AccountRole> {
        self.state
            .read()
            .ok()
            .and_then(|g| g.entries.get(&account_id).map(|e| e.role))
    }

    /// Atomically promotes a Backup account to Primary and demotes the previous Primary to Backup.
    /// Returns the previous Primary `AccountId`, if any.
    pub fn promote_to_primary(&self, account_id: AccountId) -> Result<Option<AccountId>> {
        let mut g = self
            .state
            .write()
            .map_err(|_| TmError::Internal("TgPool lock poisoned".into()))?;
        if !g.entries.contains_key(&account_id) {
            return Err(TmError::NotFound(format!("account {account_id} not in pool")));
        }
        let previous = g.primary_id;
        if let Some(old_id) = previous
            && old_id != account_id
            && let Some(old) = g.entries.get_mut(&old_id)
        {
            old.role = AccountRole::Backup;
        }
        if let Some(new_primary) = g.entries.get_mut(&account_id) {
            new_primary.role = AccountRole::Primary;
        }
        g.primary_id = Some(account_id);
        Ok(previous.filter(|&id| id != account_id))
    }

    /// Updates global upload and download bandwidth limits live across all pool accounts.
    pub fn set_rate_limits(&self, up_kbps: u64, down_kbps: u64) {
        if let Ok(mut g) = self.state.write() {
            g.up_limit_kbps = up_kbps;
            g.down_limit_kbps = down_kbps;
            for entry in g.entries.values() {
                entry.transport.set_rate_limits(up_kbps, down_kbps);
            }
        }
    }

    /// Returns the currently configured `(up_limit_kbps, down_limit_kbps)`.
    pub fn rate_limits(&self) -> (u64, u64) {
        self.state
            .read()
            .map(|g| (g.up_limit_kbps, g.down_limit_kbps))
            .unwrap_or((0, 0))
    }

    /// Validates and updates the pool's stored proxy URL (`None` disables proxy).
    /// Only schemes supported natively by `grammers-mtsender 0.12.0` (`socks5`, `socks5h`)
    /// are accepted. Call [`Self::reconnect_all`] or [`Self::reconnect_account`] to apply
    /// socket-level proxy changes to live transports.
    pub fn set_proxy_url(&self, proxy_url: Option<String>) -> Result<()> {
        let normalized = match proxy_url {
            Some(ref s) if !s.trim().is_empty() => {
                let parsed = validate_proxy_url(s)?;
                if !parsed.scheme.is_grammers_native() {
                    return Err(TmError::Configuration(format!(
                        "proxy {} ({}) is not supported by grammers-mtsender 0.12.0; use socks5:// or socks5h://",
                        parsed.redacted_url(),
                        parsed.scheme
                    )));
                }
                Some(parsed.raw_url().to_string())
            }
            _ => None,
        };
        let mut g = self
            .state
            .write()
            .map_err(|_| TmError::Internal("TgPool lock poisoned".into()))?;
        g.proxy_url = normalized;
        Ok(())
    }

    /// Reconnects a single account transport using `connector`, swapping it in-place and
    /// shutting down the old transport after the lock is released.
    pub async fn reconnect_account<F, Fut>(
        &self,
        account_id: AccountId,
        connector: F,
    ) -> Result<()>
    where
        F: FnOnce(AccountId, AccountRole, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<Arc<dyn TgTransport>>>,
    {
        let (role, proxy_url) = {
            let g = self
                .state
                .read()
                .map_err(|_| TmError::Internal("TgPool lock poisoned".into()))?;
            let entry = g
                .entries
                .get(&account_id)
                .ok_or_else(|| TmError::NotFound(format!("account {account_id} not in pool")))?;
            (entry.role, g.proxy_url.clone())
        };

        let replacement = connector(account_id, role, proxy_url).await?;
        let old = {
            let mut g = self
                .state
                .write()
                .map_err(|_| TmError::Internal("TgPool lock poisoned".into()))?;
            replacement.set_rate_limits(g.up_limit_kbps, g.down_limit_kbps);
            g.entries
                .get_mut(&account_id)
                .map(|entry| std::mem::replace(&mut entry.transport, Arc::clone(&replacement)))
        };
        let Some(old_transport) = old else {
            // Account was removed concurrently; shut down the newly created transport.
            replacement.shutdown().await;
            return Err(TmError::NotFound(format!(
                "account {account_id} removed during reconnect"
            )));
        };
        old_transport.shutdown().await;
        Ok(())
    }

    /// Reconnects every registered account (e.g. after a live proxy change), preserving roles
    /// and rate limits. Failed accounts retain their previous transport and are returned.
    pub async fn reconnect_all<F, Fut>(&self, mut connector: F) -> Vec<(AccountId, TmError)>
    where
        F: FnMut(AccountId, AccountRole, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<Arc<dyn TgTransport>>>,
    {
        let ids = self.list_ids();
        let mut errors = Vec::new();
        for id in ids {
            if let Err(err) = self.reconnect_account(id, &mut connector).await {
                errors.push((id, err));
            }
        }
        errors
    }

    /// Returns the currently configured proxy URL, if any.
    pub fn proxy_url(&self) -> Option<String> {
        self.state.read().ok().and_then(|g| g.proxy_url.clone())
    }

    /// Collects active `TransferItem` rows across all pool accounts.
    pub fn aggregate_transfers(&self) -> Vec<TransferItem> {
        let transports: Vec<Arc<dyn TgTransport>> = self
            .state
            .read()
            .map(|g| g.entries.values().map(|e| Arc::clone(&e.transport)).collect())
            .unwrap_or_default();
        let mut out = Vec::new();
        for t in transports {
            out.extend(t.tracker().active_transfers());
        }
        out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at).then_with(|| a.id.cmp(&b.id)));
        out
    }

    /// Returns `(upload_speed_bps, download_speed_bps)` summed across all accounts.
    pub fn aggregate_speeds(&self) -> (u64, u64) {
        let transports: Vec<Arc<dyn TgTransport>> = self
            .state
            .read()
            .map(|g| g.entries.values().map(|e| Arc::clone(&e.transport)).collect())
            .unwrap_or_default();
        let mut up = 0u64;
        let mut down = 0u64;
        for t in transports {
            let (u, d) = t.tracker().aggregate_speeds();
            up = up.saturating_add(u);
            down = down.saturating_add(d);
        }
        (up, down)
    }

    /// Collects recent `FloodWaitEvent` records across all pool accounts, sorted oldest-to-newest.
    pub fn recent_flood_waits(&self) -> Vec<FloodWaitEvent> {
        let transports: Vec<Arc<dyn TgTransport>> = self
            .state
            .read()
            .map(|g| g.entries.values().map(|e| Arc::clone(&e.transport)).collect())
            .unwrap_or_default();
        let mut out = Vec::new();
        for t in transports {
            out.extend(t.tracker().recent_flood_waits());
        }
        out.sort_by_key(|e| e.timestamp_ms);
        out
    }

    /// Gracefully shuts down every transport in the pool and clears the registry.
    pub async fn shutdown_all(&self) {
        let transports: Vec<Arc<dyn TgTransport>> = self
            .state
            .write()
            .map(|mut g| {
                g.primary_id = None;
                g.entries.drain().map(|(_, e)| e.transport).collect()
            })
            .unwrap_or_default();
        for t in transports {
            t.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::{MockHub, MockTransport};
    use crate::types::ConnectionState;

    #[tokio::test]
    async fn pool_manages_roles_limits_proxy_and_shutdown() {
        let pool = TgPool::new();
        let hub = MockHub::new();
        let acc1 = AccountId::new();
        let acc2 = AccountId::new();
        let t1 = Arc::new(MockTransport::with_hub(hub.clone()));
        let t2 = Arc::new(MockTransport::with_hub(hub));

        pool.insert(acc1, AccountRole::Primary, t1.clone());
        pool.insert(acc2, AccountRole::Backup, t2.clone());

        assert_eq!(pool.primary().unwrap().0, acc1);
        assert_eq!(pool.backups().len(), 1);
        assert_eq!(pool.role_of(acc2), Some(AccountRole::Backup));

        pool.set_rate_limits(2048, 4096);
        assert_eq!(pool.rate_limits(), (2048, 4096));

        assert!(pool.set_proxy_url(Some("ftp://bad:21".into())).is_err());
        assert!(matches!(
            pool.set_proxy_url(Some("http://user:secret@127.0.0.1:8080".into())),
            Err(TmError::Configuration(_))
        ));
        assert!(matches!(
            pool.set_proxy_url(Some("socks4://127.0.0.1:1081".into())),
            Err(TmError::Configuration(_))
        ));
        pool.set_proxy_url(Some("socks5://127.0.0.1:1080".into()))
            .unwrap();
        assert_eq!(pool.proxy_url().as_deref(), Some("socks5://127.0.0.1:1080"));

        let prev = pool.promote_to_primary(acc2).unwrap();
        assert_eq!(prev, Some(acc1));
        assert_eq!(pool.primary().unwrap().0, acc2);
        assert_eq!(pool.role_of(acc1), Some(AccountRole::Backup));

        // Demoting the current primary via insert(..., Backup, ...) clears primary_id.
        let t2_replacement = Arc::new(MockTransport::with_hub(MockHub::new()));
        pool.insert(acc2, AccountRole::Backup, t2_replacement.clone());
        assert!(pool.primary().is_none());
        assert_eq!(pool.backups().len(), 2);

        // Reconnect replaces transports in-place, shuts down old ones, and preserves roles on error.
        let seen_proxies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_ref = Arc::clone(&seen_proxies);
        let t1_old = pool.get(acc1).unwrap();
        let errs = pool
            .reconnect_all(|id, _role, proxy| {
                seen_ref.lock().unwrap().push((id, proxy));
                async move {
                    if id == acc2 {
                        Err(TmError::Telegram("simulated connect failure".into()))
                    } else {
                        Ok(Arc::new(MockTransport::new()) as Arc<dyn TgTransport>)
                    }
                }
            })
            .await;
        assert_eq!(errs.len(), 1);
        assert_eq!(errs[0].0, acc2);
        assert_eq!(t1_old.connection_state(), ConnectionState::Disconnected);
        let t1_new = pool.get(acc1).unwrap();
        assert_eq!(t1_new.connection_state(), ConnectionState::Connected);
        assert_eq!(pool.get(acc2).unwrap().connection_state(), ConnectionState::Connected);
        assert_eq!(seen_proxies.lock().unwrap().len(), 2);

        pool.shutdown_all().await;
        assert!(pool.list_ids().is_empty());
        assert_eq!(t1.connection_state(), ConnectionState::Disconnected);
        assert_eq!(t1_new.connection_state(), ConnectionState::Disconnected);
        assert_eq!(t2_replacement.connection_state(), ConnectionState::Disconnected);
    }
}
