use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

macro_rules! define_typed_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Uuid);

        impl $name {
            /// Generates a new time-ordered UUIDv7 identifier.
            #[inline]
            pub fn new() -> Self {
                Self(Uuid::now_v7())
            }

            /// Wraps an existing UUID without validating version (allows deserializing legacy/test fixtures).
            #[inline]
            pub const fn from_uuid(id: Uuid) -> Self {
                Self(id)
            }

            /// Returns the all-zeros nil identifier.
            #[inline]
            pub const fn nil() -> Self {
                Self(Uuid::nil())
            }

            /// Returns `true` if this identifier is nil.
            #[inline]
            pub const fn is_nil(&self) -> bool {
                self.0.is_nil()
            }

            /// Borrows the inner `Uuid`.
            #[inline]
            pub const fn as_uuid(&self) -> &Uuid {
                &self.0
            }

            /// Consumes the wrapper and returns the inner `Uuid`.
            #[inline]
            pub const fn into_uuid(self) -> Uuid {
                self.0
            }

            /// Returns the canonical lowercase hyphenated UUID string (used in SQLite TEXT columns).
            #[inline]
            pub fn to_hyphenated(&self) -> String {
                self.0.hyphenated().to_string()
            }

            /// Extracts the Unix timestamp in milliseconds if this ID carries a UUIDv7 timestamp.
            pub fn timestamp_ms(&self) -> Option<u64> {
                let ts = self.0.get_timestamp()?;
                let (secs, nanos) = ts.to_unix();
                Some(secs.saturating_mul(1000).saturating_add(u64::from(nanos / 1_000_000)))
            }
        }

        impl Default for $name {
            #[inline]
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }

        impl FromStr for $name {
            type Err = uuid::Error;

            fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
                Uuid::parse_str(s).map(Self)
            }
        }

        impl From<Uuid> for $name {
            #[inline]
            fn from(value: Uuid) -> Self {
                Self(value)
            }
        }

        impl From<$name> for Uuid {
            #[inline]
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl AsRef<Uuid> for $name {
            #[inline]
            fn as_ref(&self) -> &Uuid {
                &self.0
            }
        }
    };
}

define_typed_id!(
    /// Global UUIDv7 identifier for a file or directory node across all devices.
    NodeId
);
define_typed_id!(
    /// Global UUIDv7 identifier for an immutable version of a file node.
    VersionId
);
define_typed_id!(
    /// Global UUIDv7 identifier for an immutable encrypted blob (pack or large part).
    BlobId
);
define_typed_id!(
    /// Local UUIDv7 identifier for a configured Telegram account (Primary or Backup).
    AccountId
);
define_typed_id!(
    /// Persistent UUIDv7 identifier for a TeleMount client installation/device.
    DeviceId
);
define_typed_id!(
    /// Local UUIDv7 identifier for a Local Folder Sync pair.
    SyncPairId
);
define_typed_id!(
    /// Local UUIDv7 identifier for a recorded multi-device or local-sync conflict.
    ConflictId
);

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Version;

    #[test]
    fn typed_ids_generate_uuid_v7_with_timestamp() {
        let node = NodeId::new();
        let ver = VersionId::new();
        let blob = BlobId::new();
        let acc = AccountId::new();
        let dev = DeviceId::new();

        assert_eq!(node.as_uuid().get_version(), Some(Version::SortRand));
        assert_eq!(ver.as_uuid().get_version(), Some(Version::SortRand));
        assert_eq!(blob.as_uuid().get_version(), Some(Version::SortRand));
        assert_eq!(acc.as_uuid().get_version(), Some(Version::SortRand));
        assert_eq!(dev.as_uuid().get_version(), Some(Version::SortRand));
        assert!(node.timestamp_ms().is_some());
        assert!(!node.is_nil());
    }

    #[test]
    fn typed_id_string_and_json_roundtrip() {
        let id = NodeId::new();
        let s = id.to_hyphenated();
        let parsed: NodeId = s.parse().expect("valid UUID");
        assert_eq!(id, parsed);

        let json = serde_json::to_string(&id).expect("serialize");
        assert_eq!(json, format!("\"{s}\""));
        let decoded: NodeId = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(id, decoded);

        let nil = BlobId::nil();
        assert!(nil.is_nil());
        assert!(nil.timestamp_ms().is_none());
    }
}
