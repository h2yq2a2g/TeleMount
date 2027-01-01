//! Error classification and mapping helpers between `grammers` and `tm_core::TmError`.

use grammers_client::SignInError;
use grammers_mtsender::{InvocationError, RpcError};
use tm_core::TmError;

/// Returns `Some(seconds)` when an RPC/invocation error represents a Telegram `FLOOD_WAIT`
/// (or `FLOOD_PREMIUM_WAIT`) rate limit.
pub fn flood_wait_seconds(err: &InvocationError) -> Option<u64> {
    match err {
        InvocationError::Rpc(rpc) => rpc_flood_wait_seconds(rpc),
        _ => None,
    }
}

/// Returns `Some(seconds)` when a raw `RpcError` is a Telegram flood wait.
pub fn rpc_flood_wait_seconds(rpc: &RpcError) -> Option<u64> {
    if rpc.code == 420 && (rpc.is("FLOOD_WAIT") || rpc.is("FLOOD_PREMIUM_WAIT") || rpc.is("FLOOD_*"))
    {
        return Some(u64::from(rpc.value.unwrap_or(1)).max(1));
    }
    None
}

/// Returns `true` when Telegram rejects a stale or invalid `file_reference` so callers
/// should re-fetch message metadata via `channels.getMessages` and retry.
pub fn is_file_ref_expired(err: &InvocationError) -> bool {
    match err {
        InvocationError::Rpc(rpc) => {
            rpc.is("FILE_REFERENCE_EXPIRED")
                || rpc.is("FILE_REFERENCE_INVALID")
                || rpc.is("FILE_REFERENCE_*")
                || rpc.is("FILEREF_UPGRADE_NEEDED")
        }
        _ => false,
    }
}

/// Returns `true` when Telegram rejects document download coordinates (`FILE_REFERENCE_*`,
/// `FILEREF_UPGRADE_NEEDED`, `FILE_ID_INVALID`, or `LOCATION_INVALID`) that can be repaired
/// by re-fetching message metadata via `channels.getMessages`.
pub fn is_file_location_refreshable(err: &InvocationError) -> bool {
    if is_file_ref_expired(err) {
        return true;
    }
    match err {
        InvocationError::Rpc(rpc) => {
            rpc.is("FILE_ID_INVALID") || rpc.is("LOCATION_INVALID")
        }
        _ => false,
    }
}

/// Returns `true` when a `TmError` signals an expired Telegram file reference.
pub fn is_tm_file_ref_expired(err: &TmError) -> bool {
    match err {
        TmError::Telegram(msg) => {
            msg.contains("FILE_REFERENCE_EXPIRED")
                || msg.contains("FILE_REFERENCE_INVALID")
                || msg.contains("FILE_REFERENCE_")
                || msg.contains("FILEREF_UPGRADE_NEEDED")
        }
        _ => false,
    }
}

/// Returns `true` when a `TmError` signals an invalid channel ID or corrupted `access_hash`
/// (`CHANNEL_INVALID` / `PEER_ID_INVALID`).
pub fn is_channel_invalid_error(err: &TmError) -> bool {
    match err {
        TmError::Telegram(msg) => {
            msg.contains("CHANNEL_INVALID") || msg.contains("PEER_ID_INVALID")
        }
        _ => false,
    }
}

/// Returns `Some(target_dc_id)` on `303` migration errors (`FILE_MIGRATE`, `PHONE_MIGRATE`,
/// `NETWORK_MIGRATE`, `USER_MIGRATE`).
pub fn migrate_dc_id(err: &InvocationError) -> Option<i32> {
    match err {
        InvocationError::Rpc(rpc)
            if rpc.code == 303
                && (rpc.is("FILE_MIGRATE")
                    || rpc.is("FILE_MIGRATE_*")
                    || rpc.is("PHONE_MIGRATE")
                    || rpc.is("NETWORK_MIGRATE")
                    || rpc.is("USER_MIGRATE")) =>
        {
            rpc.value.and_then(|v| i32::try_from(v).ok()).filter(|&id| id > 0)
        }
        _ => None,
    }
}

/// Returns `Some(target_dc_id)` specifically for `303 FILE_MIGRATE*` errors from `upload.getFile`.
pub fn file_migrate_dc_id(err: &InvocationError) -> Option<i32> {
    match err {
        InvocationError::Rpc(rpc)
            if rpc.code == 303 && (rpc.is("FILE_MIGRATE") || rpc.is("FILE_MIGRATE_*")) =>
        {
            rpc.value.and_then(|v| i32::try_from(v).ok()).filter(|&id| id > 0)
        }
        _ => None,
    }
}

/// Returns `true` for transient network/server errors where retrying an idempotent RPC is safe.
pub fn is_transient_rpc_error(err: &InvocationError) -> bool {
    match err {
        InvocationError::Io(io_err) => !matches!(
            io_err.kind(),
            std::io::ErrorKind::InvalidData | std::io::ErrorKind::InvalidInput
        ),
        InvocationError::Rpc(rpc) => {
            matches!(rpc.code, 500 | 503 | -500 | -503)
                || rpc.is("INTERNAL")
                || rpc.is("TIMEOUT")
                || rpc.is("MSG_WAIT_FAILED")
                || rpc.is("RPC_CALL_FAIL")
        }
        InvocationError::Transport(transport_err) => {
            is_transient_transport_error_debug(&format!("{transport_err:?}"))
        }
        _ => false,
    }
}

fn is_transient_transport_error_debug(debug_repr: &str) -> bool {
    // `grammers_mtproto::transport::Error` is not re-exported by `grammers_mtsender 0.12.0`;
    // `BadStatus { status: 429 }` signals transient transport-level connection rate limiting.
    debug_repr == "BadStatus { status: 429 }"
}

/// Returns `true` if Telegram indicates the account is not authorized (`401`).
pub fn is_unauthorized(err: &InvocationError) -> bool {
    match err {
        InvocationError::Rpc(rpc) => rpc.code == 401,
        _ => false,
    }
}

/// Converts a `grammers` `InvocationError` into a unified `tm_core::TmError`.
pub fn map_invocation_error(err: InvocationError) -> TmError {
    if let Some(seconds) = flood_wait_seconds(&err) {
        return TmError::FloodWait { seconds };
    }
    if is_unauthorized(&err) {
        return TmError::AuthRequired(err.to_string());
    }
    match err {
        InvocationError::Io(io_err) => TmError::Io(io_err),
        other => TmError::Telegram(other.to_string()),
    }
}

/// Converts a `grammers_client::SignInError` into a unified `tm_core::TmError`.
pub fn map_sign_in_error(err: SignInError) -> TmError {
    match err {
        SignInError::SignUpRequired => {
            TmError::AuthRequired("sign up with an official Telegram client first".to_string())
        }
        SignInError::PasswordRequired(_) => {
            TmError::AuthRequired("2FA cloud password required".to_string())
        }
        SignInError::InvalidCode => TmError::InvalidInput("invalid verification code".to_string()),
        SignInError::InvalidPassword(_) => {
            TmError::InvalidInput("invalid 2FA cloud password".to_string())
        }
        SignInError::Other(inner) => map_invocation_error(inner),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rpc_err(code: i32, name: &str, value: Option<u32>) -> InvocationError {
        InvocationError::Rpc(RpcError {
            code,
            name: name.to_string(),
            value,
            caused_by: None,
        })
    }

    #[test]
    fn flood_wait_and_file_ref_detection() {
        let fw = rpc_err(420, "FLOOD_WAIT", Some(27));
        assert_eq!(flood_wait_seconds(&fw), Some(27));
        assert!(matches!(
            map_invocation_error(fw),
            TmError::FloodWait { seconds: 27 }
        ));

        let expired = rpc_err(400, "FILE_REFERENCE_EXPIRED", None);
        assert!(is_file_ref_expired(&expired));
        assert!(is_file_location_refreshable(&expired));
        assert!(is_tm_file_ref_expired(&map_invocation_error(expired)));

        let file_id_inv = rpc_err(400, "FILE_ID_INVALID", None);
        assert!(!is_file_ref_expired(&file_id_inv));
        assert!(is_file_location_refreshable(&file_id_inv));

        let loc_inv = rpc_err(400, "LOCATION_INVALID", None);
        assert!(!is_file_ref_expired(&loc_inv));
        assert!(is_file_location_refreshable(&loc_inv));

        let other_400 = rpc_err(400, "OFFSET_INVALID", None);
        assert!(!is_file_location_refreshable(&other_400));

        let mig = rpc_err(303, "FILE_MIGRATE", Some(5));
        assert_eq!(migrate_dc_id(&mig), Some(5));
        assert_eq!(file_migrate_dc_id(&mig), Some(5));

        let phone_mig = rpc_err(303, "PHONE_MIGRATE", Some(2));
        assert_eq!(migrate_dc_id(&phone_mig), Some(2));
        assert_eq!(file_migrate_dc_id(&phone_mig), None);

        let unknown_303 = rpc_err(303, "SOME_OTHER_REDIRECT", Some(4));
        assert_eq!(migrate_dc_id(&unknown_303), None);
        assert_eq!(file_migrate_dc_id(&unknown_303), None);

        let bad_dc = rpc_err(303, "FILE_MIGRATE", Some(0));
        assert_eq!(file_migrate_dc_id(&bad_dc), None);

        let unauth = rpc_err(401, "AUTH_KEY_UNREGISTERED", None);
        assert!(is_unauthorized(&unauth));
        assert!(matches!(
            map_invocation_error(unauth),
            TmError::AuthRequired(_)
        ));

        assert!(is_transient_rpc_error(&rpc_err(500, "INTERNAL", None)));
        assert!(is_transient_rpc_error(&rpc_err(-503, "Timeout", None)));
        assert!(is_transient_rpc_error(&InvocationError::Io(
            std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset")
        )));
        assert!(!is_transient_rpc_error(&InvocationError::Io(
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "bad")
        )));
        assert!(!is_transient_rpc_error(&rpc_err(400, "FILE_PARTS_INVALID", None)));
        assert!(is_transient_transport_error_debug("BadStatus { status: 429 }"));
        assert!(!is_transient_transport_error_debug("BadStatus { status: 404 }"));
        assert!(!is_transient_transport_error_debug("BadLen { got: 429 }"));
        assert!(!is_transient_transport_error_debug("MissingBytes"));

        let ch_inv = map_invocation_error(rpc_err(400, "CHANNEL_INVALID", None));
        assert!(is_channel_invalid_error(&ch_inv));
        let peer_inv = map_invocation_error(rpc_err(400, "PEER_ID_INVALID", None));
        assert!(is_channel_invalid_error(&peer_inv));
        assert!(!is_channel_invalid_error(&TmError::Telegram(
            "rpc error 400: FLOOD_WAIT".into()
        )));
        assert!(!is_channel_invalid_error(&TmError::NotFound(
            "CHANNEL_INVALID".into()
        )));
    }
}
