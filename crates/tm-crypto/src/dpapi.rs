//! Windows DPAPI (`CryptProtectData` / `CryptUnprotectData`, `CurrentUser` scope) secret wrapping.
//!
//! All output buffers allocated by Win32 are zeroized (on unprotect) and released via `LocalFree`.

use tm_core::Result;
use zeroize::Zeroizing;

#[cfg(windows)]
mod platform {
    use std::ptr;

    use tm_core::{Result, TmError};
    use windows::Win32::Foundation::{HLOCAL, LocalFree};
    use windows::Win32::Security::Cryptography::{
        CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
    };
    use windows::core::PCWSTR;
    use zeroize::{Zeroize, Zeroizing};

    const DPAPI_ENTROPY: &[u8] = b"TeleMount-v2-DPAPI";
    // UTF-16 null-terminated description "TeleMount-v2"
    const DPAPI_DESCR_UTF16: &[u16] = &[
        b'T' as u16,
        b'e' as u16,
        b'l' as u16,
        b'e' as u16,
        b'M' as u16,
        b'o' as u16,
        b'u' as u16,
        b'n' as u16,
        b't' as u16,
        b'-' as u16,
        b'v' as u16,
        b'2' as u16,
        0,
    ];

    struct LocalBlobGuard {
        blob: CRYPT_INTEGER_BLOB,
        zeroize_on_drop: bool,
    }

    impl Drop for LocalBlobGuard {
        fn drop(&mut self) {
            if !self.blob.pbData.is_null() {
                if self.zeroize_on_drop && self.blob.cbData > 0 {
                    // SAFETY: `pbData` was allocated by `CryptProtectData`/`CryptUnprotectData`
                    // with length `cbData` and remains exclusively owned by this guard until freed.
                    unsafe {
                        let slice = std::slice::from_raw_parts_mut(
                            self.blob.pbData,
                            self.blob.cbData as usize,
                        );
                        slice.zeroize();
                    }
                }
                // SAFETY: `pbData` originates from Win32 DPAPI and must be freed via `LocalFree`.
                unsafe {
                    let _ = LocalFree(Some(HLOCAL(self.blob.pbData.cast())));
                }
                self.blob.pbData = ptr::null_mut();
                self.blob.cbData = 0;
            }
        }
    }

    fn entropy_blob() -> CRYPT_INTEGER_BLOB {
        CRYPT_INTEGER_BLOB {
            cbData: DPAPI_ENTROPY.len() as u32,
            pbData: DPAPI_ENTROPY.as_ptr().cast_mut(),
        }
    }

    pub fn protect(plaintext: &[u8]) -> Result<Vec<u8>> {
        let len = u32::try_from(plaintext.len())
            .map_err(|_| TmError::InvalidInput("DPAPI input exceeds u32 length".into()))?;
        let data_in = CRYPT_INTEGER_BLOB {
            cbData: len,
            pbData: plaintext.as_ptr().cast_mut(),
        };
        let entropy = entropy_blob();
        let mut out_guard = LocalBlobGuard {
            blob: CRYPT_INTEGER_BLOB::default(),
            zeroize_on_drop: false,
        };

        // SAFETY: All input pointers remain valid for the duration of the synchronous Win32 call;
        // `out_guard` guarantees `LocalFree` cleanup on both success and failure.
        unsafe {
            CryptProtectData(
                &data_in,
                PCWSTR::from_raw(DPAPI_DESCR_UTF16.as_ptr()),
                Some(&entropy),
                None,
                None,
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut out_guard.blob,
            )
        }
        .map_err(|e| TmError::Crypto(format!("DPAPI CryptProtectData failed: {e}")))?;

        if out_guard.blob.pbData.is_null() {
            return Err(TmError::Crypto("DPAPI returned null output buffer".into()));
        }
        // SAFETY: `cbData` bytes starting at `pbData` are initialized by `CryptProtectData`.
        let protected = unsafe {
            std::slice::from_raw_parts(out_guard.blob.pbData, out_guard.blob.cbData as usize)
                .to_vec()
        };
        Ok(protected)
    }

    pub fn unprotect(ciphertext: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        if ciphertext.is_empty() {
            return Err(TmError::InvalidInput("DPAPI ciphertext is empty".into()));
        }
        let len = u32::try_from(ciphertext.len())
            .map_err(|_| TmError::InvalidInput("DPAPI input exceeds u32 length".into()))?;
        let data_in = CRYPT_INTEGER_BLOB {
            cbData: len,
            pbData: ciphertext.as_ptr().cast_mut(),
        };
        let entropy = entropy_blob();
        let mut out_guard = LocalBlobGuard {
            blob: CRYPT_INTEGER_BLOB::default(),
            zeroize_on_drop: true,
        };

        // SAFETY: Input pointers remain valid for the call; `out_guard` wipes plaintext bytes
        // and calls `LocalFree` when leaving scope.
        unsafe {
            CryptUnprotectData(
                &data_in,
                None,
                Some(&entropy),
                None,
                None,
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut out_guard.blob,
            )
        }
        .map_err(|e| TmError::Crypto(format!("DPAPI CryptUnprotectData failed: {e}")))?;

        if out_guard.blob.pbData.is_null() && out_guard.blob.cbData > 0 {
            return Err(TmError::Crypto("DPAPI returned null output buffer".into()));
        }
        let mut plain = Zeroizing::new(Vec::with_capacity(out_guard.blob.cbData as usize));
        if out_guard.blob.cbData > 0 {
            // SAFETY: `cbData` bytes starting at `pbData` are initialized by `CryptUnprotectData`.
            let slice = unsafe {
                std::slice::from_raw_parts(out_guard.blob.pbData, out_guard.blob.cbData as usize)
            };
            plain.extend_from_slice(slice);
        }
        Ok(plain)
    }
}

#[cfg(not(windows))]
mod platform {
    use tm_core::{Result, TmError};
    use zeroize::Zeroizing;

    pub fn protect(_plaintext: &[u8]) -> Result<Vec<u8>> {
        Err(TmError::Configuration(
            "Windows DPAPI is only available on Windows".into(),
        ))
    }

    pub fn unprotect(_ciphertext: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        Err(TmError::Configuration(
            "Windows DPAPI is only available on Windows".into(),
        ))
    }
}

/// Encrypts `plaintext` with Windows DPAPI scoped to the current Windows user account.
pub fn dpapi_protect(plaintext: &[u8]) -> Result<Vec<u8>> {
    platform::protect(plaintext)
}

/// Decrypts a DPAPI-protected blob back into a zeroize-on-drop buffer.
pub fn dpapi_unprotect(ciphertext: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    platform::unprotect(ciphertext)
}
