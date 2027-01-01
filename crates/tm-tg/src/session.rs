//! Custom `grammers_session::Session` backed by a caller-supplied `SessionPersistence` trait.
//!
//! TeleMount v2 never writes plaintext Telegram session files to disk: `tm-engine` / `tm-db`
//! implements `SessionPersistence` by encrypting bytes with Windows DPAPI and storing them in
//! the `accounts.dpapi_session` SQLite column.

use std::collections::HashMap;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
use std::sync::{Arc, Mutex, MutexGuard};

use grammers_session::types::{
    ChannelKind, ChannelState, DcOption, PeerAuth, PeerId, PeerInfo, UpdateState, UpdatesState,
};
use grammers_session::{BoxFuture, Session, SessionData};
use tm_core::{Result, TmError};
use zeroize::{Zeroize, Zeroizing};

const SESSION_MAGIC: [u8; 4] = *b"TM2S";
const SESSION_FORMAT_VERSION: u8 = 1;
const MIN_DC_ENTRY_BYTES: usize = 4 + 4 + 2 + 16 + 2 + 4 + 4 + 1;
const MIN_PEER_ENTRY_BYTES: usize = 1 + 8;
const MIN_CHANNEL_STATE_BYTES: usize = 8 + 4;

/// Persistence backend for serialized `grammers` session bytes (wrapped with DPAPI in SQLite).
pub trait SessionPersistence: Send + Sync + 'static {
    /// Loads previously saved serialized session bytes, or `Ok(None)` if this account is new.
    fn load(&self) -> Result<Option<Vec<u8>>>;

    /// Persists the latest serialized session bytes atomically.
    fn save(&self, data: &[u8]) -> Result<()>;
}

/// In-memory `SessionPersistence` useful for unit tests and pre-commit onboarding flows.
#[derive(Clone, Default)]
pub struct MemoryPersistence {
    inner: Arc<Mutex<Option<Vec<u8>>>>,
}

impl MemoryPersistence {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(bytes))),
        }
    }

    /// Returns a clone of the most recently saved bytes, if any.
    pub fn snapshot(&self) -> Option<Vec<u8>> {
        self.inner.lock().ok().and_then(|g| g.clone())
    }
}

impl SessionPersistence for MemoryPersistence {
    fn load(&self) -> Result<Option<Vec<u8>>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| TmError::Internal("memory session persistence lock poisoned".into()))?;
        Ok(guard.clone())
    }

    fn save(&self, data: &[u8]) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| TmError::Internal("memory session persistence lock poisoned".into()))?;
        *guard = Some(data.to_vec());
        Ok(())
    }
}

/// Error returned by [`PersistedSession`] when locking or persistence fails.
#[derive(Debug, Clone)]
pub struct PersistedSessionError(pub String);

impl fmt::Display for PersistedSessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PersistedSessionError {}

impl From<TmError> for PersistedSessionError {
    fn from(err: TmError) -> Self {
        Self(err.to_string())
    }
}

/// Thread-safe `grammers_session::Session` that mirrors every mutation into [`SessionPersistence`].
pub struct PersistedSession {
    /// Serializes mutation + encode + save so concurrent writers never overwrite newer snapshots.
    /// Lock order: ALWAYS acquire `persist_lock` before `data`.
    persist_lock: Mutex<()>,
    data: Mutex<SessionData>,
    persistence: Arc<dyn SessionPersistence>,
}

impl PersistedSession {
    /// Loads any existing session bytes from `persistence`, or starts with `SessionData::default()`.
    pub fn load(persistence: Arc<dyn SessionPersistence>) -> Result<Self> {
        let initial = match persistence.load()? {
            Some(bytes) if !bytes.is_empty() => decode_session_data(&bytes)?,
            _ => SessionData::default(),
        };
        Ok(Self {
            persist_lock: Mutex::new(()),
            data: Mutex::new(initial),
            persistence,
        })
    }

    /// Creates an empty session backed by `persistence` without loading prior bytes.
    pub fn new_empty(persistence: Arc<dyn SessionPersistence>) -> Self {
        Self {
            persist_lock: Mutex::new(()),
            data: Mutex::new(SessionData::default()),
            persistence,
        }
    }

    /// Serializes the current session state into the versioned `TM2S` binary format.
    pub fn export_bytes(&self) -> Result<Vec<u8>> {
        let guard = self
            .data
            .lock()
            .map_err(|_| TmError::Internal("session lock poisoned".into()))?;
        Ok(encode_session_data(&guard))
    }

    /// Re-encodes and saves the current in-memory session snapshot to `persistence`.
    pub fn flush(&self) -> Result<()> {
        let _persist = self
            .persist_lock
            .lock()
            .map_err(|_| TmError::Internal("session persist lock poisoned".into()))?;
        let encoded = Zeroizing::new({
            let guard = self
                .data
                .lock()
                .map_err(|_| TmError::Internal("session lock poisoned".into()))?;
            encode_session_data(&guard)
        });
        self.persistence.save(&encoded)
    }

    /// Replaces the in-memory session from serialized `TM2S` bytes and persists them immediately.
    pub fn replace_bytes(&self, bytes: &[u8]) -> Result<()> {
        let _persist = self
            .persist_lock
            .lock()
            .map_err(|_| TmError::Internal("session persist lock poisoned".into()))?;
        let decoded = decode_session_data(bytes)?;
        let encoded = Zeroizing::new(encode_session_data(&decoded));
        self.persistence.save(&encoded)?;
        let mut guard = self
            .data
            .lock()
            .map_err(|_| TmError::Internal("session lock poisoned".into()))?;
        let mut old = std::mem::replace(&mut *guard, decoded);
        zeroize_session_data(&mut old);
        Ok(())
    }

    /// Resets session auth keys, peers, and update state to defaults (used after logout)
    /// and persists the cleared state.
    pub fn clear(&self) -> Result<()> {
        let _persist = self
            .persist_lock
            .lock()
            .map_err(|_| TmError::Internal("session persist lock poisoned".into()))?;
        let fresh = SessionData::default();
        let encoded = Zeroizing::new(encode_session_data(&fresh));
        self.persistence.save(&encoded)?;
        let mut guard = self
            .data
            .lock()
            .map_err(|_| TmError::Internal("session lock poisoned".into()))?;
        let mut old = std::mem::replace(&mut *guard, fresh);
        zeroize_session_data(&mut old);
        Ok(())
    }

    fn lock_persist(&self) -> std::result::Result<MutexGuard<'_, ()>, PersistedSessionError> {
        self.persist_lock
            .lock()
            .map_err(|_| PersistedSessionError("session persist lock poisoned".to_string()))
    }

    fn lock_data(&self) -> std::result::Result<MutexGuard<'_, SessionData>, PersistedSessionError> {
        self.data
            .lock()
            .map_err(|_| PersistedSessionError("session lock poisoned".to_string()))
    }

    /// Applies `mutate` to a snapshot under `persist_lock`, persists the re-encoded latest state,
    /// and commits the mutation in memory only after `save()` succeeds.
    fn commit_mutation<F>(&self, mutate: F) -> std::result::Result<(), PersistedSessionError>
    where
        F: FnOnce(&mut SessionData) -> bool,
    {
        let _persist = self.lock_persist()?;
        let mut candidate = clone_session_data(&*self.lock_data()?);
        if !mutate(&mut candidate) {
            zeroize_session_data(&mut candidate);
            return Ok(());
        }
        let encoded = Zeroizing::new(encode_session_data(&candidate));
        if let Err(err) = self.persistence.save(&encoded) {
            zeroize_session_data(&mut candidate);
            return Err(PersistedSessionError::from(err));
        }
        let mut old = {
            let mut guard = self.lock_data()?;
            std::mem::replace(&mut *guard, candidate)
        };
        zeroize_session_data(&mut old);
        Ok(())
    }
}

impl Session for PersistedSession {
    type Error = PersistedSessionError;

    fn home_dc_id(&self) -> std::result::Result<i32, Self::Error> {
        Ok(self.lock_data()?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        Box::pin(async move {
            self.commit_mutation(|data| {
                if data.home_dc == dc_id {
                    return false;
                }
                data.home_dc = dc_id;
                true
            })
        })
    }

    fn dc_option(&self, dc_id: i32) -> std::result::Result<Option<DcOption>, Self::Error> {
        Ok(self.lock_data()?.dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(
        &self,
        dc_option: &DcOption,
    ) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            self.commit_mutation(|data| {
                if data.dc_options.get(&dc_option.id) == Some(&dc_option) {
                    return false;
                }
                data.dc_options.insert(dc_option.id, dc_option);
                true
            })
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, std::result::Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.peer_infos.get(&peer).cloned()) })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        Box::pin(async move {
            self.commit_mutation(|data| {
                let id = peer.id();
                let before = data.peer_infos.get(&id).cloned();
                data.peer_infos
                    .entry(id)
                    .or_insert_with(|| peer.clone())
                    .extend_info(&peer);
                before.as_ref() != data.peer_infos.get(&id)
            })
        })
    }

    fn cache_peers(
        &self,
        peers: Vec<PeerInfo>,
    ) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        Box::pin(async move {
            self.commit_mutation(|data| {
                let mut changed = false;
                for peer in peers {
                    let id = peer.id();
                    let before = data.peer_infos.get(&id).cloned();
                    data.peer_infos
                        .entry(id)
                        .or_insert_with(|| peer.clone())
                        .extend_info(&peer);
                    if before.as_ref() != data.peer_infos.get(&id) {
                        changed = true;
                    }
                }
                changed
            })
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, std::result::Result<UpdatesState, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.updates_state.clone()) })
    }

    fn set_update_state(
        &self,
        update: UpdateState,
    ) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        Box::pin(async move {
            self.commit_mutation(|data| {
                match update {
                    UpdateState::All(updates_state) => {
                        if data.updates_state == updates_state {
                            return false;
                        }
                        data.updates_state = updates_state;
                    }
                    UpdateState::Primary { pts, date, seq } => {
                        if data.updates_state.pts == pts
                            && data.updates_state.date == date
                            && data.updates_state.seq == seq
                        {
                            return false;
                        }
                        data.updates_state.pts = pts;
                        data.updates_state.date = date;
                        data.updates_state.seq = seq;
                    }
                    UpdateState::Secondary { qts } => {
                        if data.updates_state.qts == qts {
                            return false;
                        }
                        data.updates_state.qts = qts;
                    }
                    UpdateState::Channel { id, pts } => {
                        if data
                            .updates_state
                            .channels
                            .iter()
                            .any(|c| c.id == id && c.pts == pts)
                            && data
                                .updates_state
                                .channels
                                .iter()
                                .filter(|c| c.id == id)
                                .count()
                                == 1
                        {
                            return false;
                        }
                        data.updates_state.channels.retain(|c| c.id != id);
                        data.updates_state.channels.push(ChannelState { id, pts });
                    }
                }
                true
            })
        })
    }
}

fn clone_session_data(data: &SessionData) -> SessionData {
    SessionData {
        home_dc: data.home_dc,
        dc_options: data.dc_options.clone(),
        peer_infos: data.peer_infos.clone(),
        updates_state: data.updates_state.clone(),
    }
}

fn zeroize_session_data(data: &mut SessionData) {
    for dc in data.dc_options.values_mut() {
        if let Some(ref mut key) = dc.auth_key {
            key.zeroize();
        }
    }
}

/// Encodes `SessionData` into compact, deterministic `TM2S` v1 little-endian binary bytes.
pub fn encode_session_data(data: &SessionData) -> Vec<u8> {
    let mut dc_ids: Vec<i32> = data.dc_options.keys().copied().collect();
    dc_ids.sort_unstable();

    let mut peers: Vec<(i64, &PeerInfo)> = data
        .peer_infos
        .iter()
        .filter_map(|(pid, info)| pid.bot_api_dialog_id().map(|raw| (raw, info)))
        .collect();
    peers.sort_by_key(|(raw, _)| *raw);

    // Precompute exact length so plaintext `auth_key` bytes are never moved by Vec reallocation.
    let dc_bytes: usize = dc_ids
        .iter()
        .map(|id| {
            MIN_DC_ENTRY_BYTES
                + if data.dc_options[id].auth_key.is_some() {
                    256
                } else {
                    0
                }
        })
        .sum();
    let peer_bytes: usize = peers
        .iter()
        .map(|(_, info)| match info {
            PeerInfo::User { auth, .. } => {
                1 + 8 + if auth.is_some() { 9 } else { 1 } + 1 + 1
            }
            PeerInfo::Chat { .. } => MIN_PEER_ENTRY_BYTES,
            PeerInfo::Channel { auth, .. } => {
                1 + 8 + if auth.is_some() { 9 } else { 1 } + 1
            }
        })
        .sum();
    let ch_bytes = data.updates_state.channels.len() * MIN_CHANNEL_STATE_BYTES;
    let total_len = 4 + 1 + 4 + 4 + dc_bytes + 4 + peer_bytes + 16 + 4 + ch_bytes;

    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&SESSION_MAGIC);
    out.push(SESSION_FORMAT_VERSION);
    out.extend_from_slice(&data.home_dc.to_le_bytes());

    out.extend_from_slice(&(dc_ids.len() as u32).to_le_bytes());
    for id in dc_ids {
        let dc = &data.dc_options[&id];
        out.extend_from_slice(&dc.id.to_le_bytes());
        out.extend_from_slice(&dc.ipv4.ip().octets());
        out.extend_from_slice(&dc.ipv4.port().to_le_bytes());
        out.extend_from_slice(&dc.ipv6.ip().octets());
        out.extend_from_slice(&dc.ipv6.port().to_le_bytes());
        out.extend_from_slice(&dc.ipv6.flowinfo().to_le_bytes());
        out.extend_from_slice(&dc.ipv6.scope_id().to_le_bytes());
        match &dc.auth_key {
            Some(key) => {
                out.push(1);
                out.extend_from_slice(key);
            }
            None => out.push(0),
        }
    }

    out.extend_from_slice(&(peers.len() as u32).to_le_bytes());
    for (_, info) in peers {
        match info {
            PeerInfo::User {
                id,
                auth,
                bot,
                is_self,
            } => {
                out.push(1);
                out.extend_from_slice(&id.to_le_bytes());
                write_opt_i64(&mut out, auth.map(PeerAuth::hash));
                write_opt_bool(&mut out, *bot);
                write_opt_bool(&mut out, *is_self);
            }
            PeerInfo::Chat { id } => {
                out.push(2);
                out.extend_from_slice(&id.to_le_bytes());
            }
            PeerInfo::Channel { id, auth, kind } => {
                out.push(3);
                out.extend_from_slice(&id.to_le_bytes());
                write_opt_i64(&mut out, auth.map(PeerAuth::hash));
                let kind_byte = match kind {
                    None => 0,
                    Some(ChannelKind::Broadcast) => 1,
                    Some(ChannelKind::Megagroup) => 2,
                    Some(ChannelKind::Gigagroup) => 3,
                    Some(ChannelKind::Community) => 4,
                };
                out.push(kind_byte);
            }
        }
    }

    out.extend_from_slice(&data.updates_state.pts.to_le_bytes());
    out.extend_from_slice(&data.updates_state.qts.to_le_bytes());
    out.extend_from_slice(&data.updates_state.date.to_le_bytes());
    out.extend_from_slice(&data.updates_state.seq.to_le_bytes());
    out.extend_from_slice(&(data.updates_state.channels.len() as u32).to_le_bytes());
    for ch in &data.updates_state.channels {
        out.extend_from_slice(&ch.id.to_le_bytes());
        out.extend_from_slice(&ch.pts.to_le_bytes());
    }

    out
}

/// Decodes `TM2S` v1 bytes back into `SessionData`, rejecting corrupted or truncated input.
pub fn decode_session_data(bytes: &[u8]) -> Result<SessionData> {
    let mut r = Reader::new(bytes);
    let magic = r.read_bytes::<4>()?;
    if magic != SESSION_MAGIC {
        return Err(TmError::InvalidFormat("invalid session magic header".into()));
    }
    let version = r.read_u8()?;
    if version != SESSION_FORMAT_VERSION {
        return Err(TmError::InvalidFormat(format!(
            "unsupported session format version: {version}"
        )));
    }

    let home_dc = r.read_i32()?;
    let dc_count = r.read_u32()? as usize;
    if dc_count > r.remaining() / MIN_DC_ENTRY_BYTES {
        return Err(TmError::InvalidFormat(format!(
            "session dc_count {dc_count} exceeds remaining payload bytes"
        )));
    }
    let mut dc_options = HashMap::with_capacity(dc_count);
    for _ in 0..dc_count {
        let id = r.read_i32()?;
        let ipv4_bytes = r.read_bytes::<4>()?;
        let ipv4_port = r.read_u16()?;
        let ipv6_bytes = r.read_bytes::<16>()?;
        let ipv6_port = r.read_u16()?;
        let flowinfo = r.read_u32()?;
        let scope_id = r.read_u32()?;
        let has_key = r.read_u8()?;
        let auth_key = match has_key {
            0 => None,
            1 => Some(r.read_bytes::<256>()?),
            other => {
                return Err(TmError::InvalidFormat(format!(
                    "invalid auth_key flag byte in session: {other}"
                )));
            }
        };
        dc_options.insert(
            id,
            DcOption {
                id,
                ipv4: SocketAddrV4::new(Ipv4Addr::from(ipv4_bytes), ipv4_port),
                ipv6: SocketAddrV6::new(Ipv6Addr::from(ipv6_bytes), ipv6_port, flowinfo, scope_id),
                auth_key,
            },
        );
    }

    let peer_count = r.read_u32()? as usize;
    if peer_count > r.remaining() / MIN_PEER_ENTRY_BYTES {
        return Err(TmError::InvalidFormat(format!(
            "session peer_count {peer_count} exceeds remaining payload bytes"
        )));
    }
    let mut peer_infos = HashMap::with_capacity(peer_count);
    for _ in 0..peer_count {
        let tag = r.read_u8()?;
        let (peer_id, info) = match tag {
            1 => {
                let id = r.read_i64()?;
                let peer_id = PeerId::user(id).ok_or_else(|| {
                    TmError::InvalidFormat(format!("invalid user peer id in session: {id}"))
                })?;
                let auth = r.read_opt_i64()?.map(PeerAuth::from_hash);
                let bot = r.read_opt_bool()?;
                let is_self = r.read_opt_bool()?;
                (
                    peer_id,
                    PeerInfo::User {
                        id,
                        auth,
                        bot,
                        is_self,
                    },
                )
            }
            2 => {
                let id = r.read_i64()?;
                let peer_id = PeerId::chat(id).ok_or_else(|| {
                    TmError::InvalidFormat(format!("invalid chat peer id in session: {id}"))
                })?;
                (peer_id, PeerInfo::Chat { id })
            }
            3 => {
                let id = r.read_i64()?;
                let peer_id = PeerId::channel(id).ok_or_else(|| {
                    TmError::InvalidFormat(format!("invalid channel peer id in session: {id}"))
                })?;
                let auth = r.read_opt_i64()?.map(PeerAuth::from_hash);
                let kind = match r.read_u8()? {
                    0 => None,
                    1 => Some(ChannelKind::Broadcast),
                    2 => Some(ChannelKind::Megagroup),
                    3 => Some(ChannelKind::Gigagroup),
                    4 => Some(ChannelKind::Community),
                    other => {
                        return Err(TmError::InvalidFormat(format!(
                            "invalid channel kind in session: {other}"
                        )));
                    }
                };
                (peer_id, PeerInfo::Channel { id, auth, kind })
            }
            other => {
                return Err(TmError::InvalidFormat(format!(
                    "invalid peer tag in session: {other}"
                )));
            }
        };
        peer_infos.insert(peer_id, info);
    }

    let pts = r.read_i32()?;
    let qts = r.read_i32()?;
    let date = r.read_i32()?;
    let seq = r.read_i32()?;
    let ch_count = r.read_u32()? as usize;
    if ch_count > r.remaining() / MIN_CHANNEL_STATE_BYTES {
        return Err(TmError::InvalidFormat(format!(
            "session channel_state_count {ch_count} exceeds remaining payload bytes"
        )));
    }
    let mut channels = Vec::with_capacity(ch_count);
    for _ in 0..ch_count {
        let id = r.read_i64()?;
        let ch_pts = r.read_i32()?;
        channels.push(ChannelState { id, pts: ch_pts });
    }

    if r.remaining() != 0 {
        return Err(TmError::InvalidFormat(format!(
            "unexpected {} trailing bytes in session payload",
            r.remaining()
        )));
    }

    Ok(SessionData {
        home_dc,
        dc_options,
        peer_infos,
        updates_state: UpdatesState {
            pts,
            qts,
            date,
            seq,
            channels,
        },
    })
}

fn write_opt_i64(out: &mut Vec<u8>, value: Option<i64>) {
    match value {
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        None => out.push(0),
    }
}

fn write_opt_bool(out: &mut Vec<u8>, value: Option<bool>) {
    match value {
        None => out.push(0),
        Some(false) => out.push(1),
        Some(true) => out.push(2),
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn read_bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let end = self
            .pos
            .checked_add(N)
            .filter(|&e| e <= self.bytes.len())
            .ok_or_else(|| TmError::InvalidFormat("truncated session payload".into()))?;
        let mut arr = [0u8; N];
        arr.copy_from_slice(&self.bytes[self.pos..end]);
        self.pos = end;
        Ok(arr)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_bytes::<1>()?[0])
    }

    fn read_u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.read_bytes::<2>()?))
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.read_bytes::<4>()?))
    }

    fn read_i32(&mut self) -> Result<i32> {
        Ok(i32::from_le_bytes(self.read_bytes::<4>()?))
    }

    fn read_i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.read_bytes::<8>()?))
    }

    fn read_opt_i64(&mut self) -> Result<Option<i64>> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.read_i64()?)),
            other => Err(TmError::InvalidFormat(format!(
                "invalid option i64 tag in session: {other}"
            ))),
        }
    }

    fn read_opt_bool(&mut self) -> Result<Option<bool>> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(false)),
            2 => Ok(Some(true)),
            other => Err(TmError::InvalidFormat(format!(
                "invalid option bool tag in session: {other}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn persisted_session_roundtrips_all_fields() {
        let store = Arc::new(MemoryPersistence::new());
        let session = PersistedSession::load(store.clone()).expect("load empty");
        assert_eq!(session.home_dc_id().unwrap(), 2);

        session.set_home_dc_id(5).await.unwrap();
        let mut dc5 = session.dc_option(5).unwrap().unwrap();
        let mut key = [0u8; 256];
        for (i, b) in key.iter_mut().enumerate() {
            *b = i as u8;
        }
        dc5.auth_key = Some(key);
        session.set_dc_option(&dc5).await.unwrap();

        session
            .cache_peer(PeerInfo::User {
                id: 123456,
                auth: Some(PeerAuth::from_hash(987654321)),
                bot: Some(false),
                is_self: Some(true),
            })
            .await
            .unwrap();
        session
            .cache_peer(PeerInfo::Channel {
                id: 777888,
                auth: Some(PeerAuth::from_hash(-42)),
                kind: Some(ChannelKind::Broadcast),
            })
            .await
            .unwrap();
        session
            .set_update_state(UpdateState::Primary {
                pts: 10,
                date: 200,
                seq: 3,
            })
            .await
            .unwrap();
        session
            .set_update_state(UpdateState::Channel {
                id: 777888,
                pts: 99,
            })
            .await
            .unwrap();

        // Reload from persisted bytes into a fresh PersistedSession.
        let reloaded = PersistedSession::load(store.clone()).expect("reload");
        assert_eq!(reloaded.home_dc_id().unwrap(), 5);
        assert_eq!(
            reloaded.dc_option(5).unwrap().unwrap().auth_key,
            Some(key)
        );
        let ch = reloaded
            .peer(PeerId::channel(777888).unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ch.auth(), Some(PeerAuth::from_hash(-42)));
        let st = reloaded.updates_state().await.unwrap();
        assert_eq!(st.pts, 10);
        assert_eq!(st.date, 200);
        assert_eq!(st.seq, 3);
        assert_eq!(st.channels, vec![ChannelState { id: 777888, pts: 99 }]);

        // Clear resets back to defaults and persists cleanly.
        reloaded.clear().unwrap();
        let cleared = PersistedSession::load(store).unwrap();
        assert_eq!(cleared.home_dc_id().unwrap(), 2);
        assert!(cleared.dc_option(5).unwrap().unwrap().auth_key.is_none());
    }

    #[test]
    fn decode_rejects_corrupt_or_truncated_bytes() {
        assert!(decode_session_data(b"NOPE\x01").is_err());
        assert!(decode_session_data(b"TM2S\x99\x02\x00\x00\x00").is_err());
        assert!(decode_session_data(b"TM2S\x01\x02").is_err());

        // Huge bogus dc_count must be rejected without OOM/panic.
        let mut bad_dc = Vec::new();
        bad_dc.extend_from_slice(&SESSION_MAGIC);
        bad_dc.push(SESSION_FORMAT_VERSION);
        bad_dc.extend_from_slice(&2i32.to_le_bytes());
        bad_dc.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_session_data(&bad_dc).is_err());

        // Huge bogus peer_count must be rejected without OOM/panic.
        let mut bad_peer_cnt = Vec::new();
        bad_peer_cnt.extend_from_slice(&SESSION_MAGIC);
        bad_peer_cnt.push(SESSION_FORMAT_VERSION);
        bad_peer_cnt.extend_from_slice(&2i32.to_le_bytes());
        bad_peer_cnt.extend_from_slice(&0u32.to_le_bytes());
        bad_peer_cnt.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_session_data(&bad_peer_cnt).is_err());

        // Out-of-range user PeerId must return InvalidFormat instead of panicking.
        let mut bad_peer_id = Vec::new();
        bad_peer_id.extend_from_slice(&SESSION_MAGIC);
        bad_peer_id.push(SESSION_FORMAT_VERSION);
        bad_peer_id.extend_from_slice(&2i32.to_le_bytes());
        bad_peer_id.extend_from_slice(&0u32.to_le_bytes()); // dc_count = 0
        bad_peer_id.extend_from_slice(&1u32.to_le_bytes()); // peer_count = 1
        bad_peer_id.push(1); // User tag
        bad_peer_id.extend_from_slice(&(-999i64).to_le_bytes()); // invalid user id
        bad_peer_id.push(0); // auth = None
        bad_peer_id.push(0); // bot = None
        bad_peer_id.push(0); // is_self = None
        bad_peer_id.extend_from_slice(&[0u8; 20]); // updates state + ch_count = 0
        assert!(decode_session_data(&bad_peer_id).is_err());

        // Trailing bytes must be rejected.
        let mut with_trailing = encode_session_data(&SessionData::default());
        with_trailing.push(0xde);
        assert!(decode_session_data(&with_trailing).is_err());
    }

    #[tokio::test]
    async fn failed_save_does_not_mutate_in_memory_state() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FailOncePersistence {
            fail_next: AtomicBool,
            inner: MemoryPersistence,
        }
        impl SessionPersistence for FailOncePersistence {
            fn load(&self) -> Result<Option<Vec<u8>>> {
                self.inner.load()
            }
            fn save(&self, data: &[u8]) -> Result<()> {
                if self.fail_next.swap(false, Ordering::SeqCst) {
                    return Err(TmError::Internal("disk full".into()));
                }
                self.inner.save(data)
            }
        }

        let store = Arc::new(FailOncePersistence {
            fail_next: AtomicBool::new(true),
            inner: MemoryPersistence::new(),
        });
        let session = PersistedSession::load(store.clone()).unwrap();
        assert_eq!(session.home_dc_id().unwrap(), 2);

        // First write fails: memory stays at DC 2.
        assert!(session.set_home_dc_id(4).await.is_err());
        assert_eq!(session.home_dc_id().unwrap(), 2);

        // Retrying the same mutation must NOT be skipped and must persist DC 4.
        session.set_home_dc_id(4).await.unwrap();
        assert_eq!(session.home_dc_id().unwrap(), 4);
        let reloaded = PersistedSession::load(store).unwrap();
        assert_eq!(reloaded.home_dc_id().unwrap(), 4);
    }

    #[tokio::test]
    async fn concurrent_mutations_and_clear_serialize_saves() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct SerialCheckPersistence {
            in_save: AtomicUsize,
            max_concurrent_saves: AtomicUsize,
            inner: MemoryPersistence,
        }
        impl SessionPersistence for SerialCheckPersistence {
            fn load(&self) -> Result<Option<Vec<u8>>> {
                self.inner.load()
            }
            fn save(&self, data: &[u8]) -> Result<()> {
                let now = self.in_save.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_concurrent_saves.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(2));
                let res = self.inner.save(data);
                self.in_save.fetch_sub(1, Ordering::SeqCst);
                res
            }
        }

        let store = Arc::new(SerialCheckPersistence {
            in_save: AtomicUsize::new(0),
            max_concurrent_saves: AtomicUsize::new(0),
            inner: MemoryPersistence::new(),
        });
        let session = Arc::new(PersistedSession::load(store.clone()).unwrap());
        let mut handles = Vec::new();
        for i in 1..=8 {
            let s = Arc::clone(&session);
            handles.push(tokio::spawn(async move {
                s.set_update_state(UpdateState::Primary {
                    pts: i,
                    date: i * 10,
                    seq: i,
                })
                .await
                .unwrap();
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(store.max_concurrent_saves.load(Ordering::SeqCst), 1);

        // Final persisted snapshot must match in-memory state exactly.
        let mem = session.updates_state().await.unwrap();
        let disk = PersistedSession::load(store).unwrap().updates_state().await.unwrap();
        assert_eq!(mem, disk);
    }

    #[tokio::test]
    async fn flush_persists_current_session_even_when_store_is_empty() {
        let store = Arc::new(MemoryPersistence::new());
        let session = PersistedSession::new_empty(store.clone());
        assert!(store.snapshot().is_none());

        session.flush().unwrap();
        let saved = store.snapshot().expect("flush must write TM2S bytes");
        assert!(!saved.is_empty());
        let decoded = decode_session_data(&saved).unwrap();
        assert_eq!(decoded.home_dc, 2);
    }
}
