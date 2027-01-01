//! SQLite + Windows DPAPI bridge for `tm_tg::SessionPersistence`.
//!
//! Guarantees zero plaintext Telegram session files ever touch disk.

use std::sync::{Arc, Mutex};

use tm_core::{AccountId, AccountRecord, Result, TmError};
use tm_crypto::{dpapi_protect, dpapi_unprotect};
use tm_db::Database;
use tm_tg::SessionPersistence;

/// Persists serialized `grammers` sessions inside `tm-db`'s `accounts.dpapi_session` column,
/// sealed with Windows DPAPI (`CurrentUser`).
///
/// If the account row has not yet been inserted (e.g. during onboarding login before channel
/// selection), the DPAPI-protected bytes are staged in memory until `commit_to_account` is called.
pub struct DbSessionPersistence {
    db: Arc<Database>,
    account_id: AccountId,
    staged_dpapi: Mutex<Option<Vec<u8>>>,
}

impl DbSessionPersistence {
    /// Creates a DPAPI-backed session bridge bound to `account_id`.
    pub fn new(db: Arc<Database>, account_id: AccountId) -> Self {
        Self {
            db,
            account_id,
            staged_dpapi: Mutex::new(None),
        }
    }

    /// Returns the latest DPAPI-encrypted session bytes (from memory staging or SQLite).
    pub fn export_dpapi_bytes(&self) -> Result<Vec<u8>> {
        if let Some(bytes) = self
            .staged_dpapi
            .lock()
            .map_err(|_| TmError::Internal("session bridge mutex poisoned".into()))?
            .clone()
        {
            return Ok(bytes);
        }
        Ok(self
            .db
            .get_account(self.account_id)?
            .map(|a| a.dpapi_session)
            .unwrap_or_default())
    }

    /// Persists a new or updated `AccountRecord` populated with the latest DPAPI-sealed session bytes.
    pub fn commit_to_account(&self, mut account: AccountRecord) -> Result<AccountRecord> {
        account.account_id = self.account_id;
        let mut guard = self
            .staged_dpapi
            .lock()
            .map_err(|_| TmError::Internal("session bridge mutex poisoned".into()))?;
        if let Some(bytes) = guard.as_ref() {
            account.dpapi_session = bytes.clone();
        } else if let Some(existing) = self.db.get_account(self.account_id)? {
            account.dpapi_session = existing.dpapi_session;
        }
        self.db.upsert_account(&account)?;
        *guard = None;
        Ok(account)
    }
}

impl SessionPersistence for DbSessionPersistence {
    fn load(&self) -> Result<Option<Vec<u8>>> {
        let sealed = self.export_dpapi_bytes()?;
        if sealed.is_empty() {
            return Ok(None);
        }
        let plain = dpapi_unprotect(&sealed)?;
        Ok(Some(plain.to_vec()))
    }

    fn save(&self, bytes: &[u8]) -> Result<()> {
        let sealed = if bytes.is_empty() {
            Vec::new()
        } else {
            dpapi_protect(bytes)?
        };

        let mut guard = self
            .staged_dpapi
            .lock()
            .map_err(|_| TmError::Internal("session bridge mutex poisoned".into()))?;
        if self.db.update_account_dpapi_session(self.account_id, &sealed)? {
            *guard = None;
        } else {
            *guard = Some(sealed);
        }
        Ok(())
    }
}
