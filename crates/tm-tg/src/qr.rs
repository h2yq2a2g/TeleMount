//! QR login URL encoding, RFC 4648 base64 helpers, and SVG rendering via `qrcode`.

use qrcode::render::svg;
use qrcode::{EcLevel, QrCode};
use tm_core::{Result, TmError};

use crate::types::QrLoginToken;

const BASE64_STD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const BASE64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Standard RFC 4648 base64 encoding with `=` padding.
pub fn base64_encode(input: &[u8]) -> String {
    encode_with_alphabet(input, BASE64_STD, true)
}

/// URL-safe RFC 4648 base64 encoding without padding (used by Telegram `tg://login?token=...`).
pub fn base64_url_encode(input: &[u8]) -> String {
    encode_with_alphabet(input, BASE64_URL, false)
}

fn encode_with_alphabet(input: &[u8], alphabet: &[u8; 64], pad: bool) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;

        out.push(alphabet[((n >> 18) & 0x3f) as usize] as char);
        out.push(alphabet[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(alphabet[((n >> 6) & 0x3f) as usize] as char);
        } else if pad {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(alphabet[(n & 0x3f) as usize] as char);
        } else if pad {
            out.push('=');
        }
    }
    out
}

/// Formats a raw Telegram `auth.loginToken` into its canonical deep link.
pub fn login_token_url(token: &[u8]) -> String {
    format!("tg://login?token={}", base64_url_encode(token))
}

/// Renders arbitrary text content into a crisp inline SVG QR code.
pub fn render_qr_svg(content: &str) -> Result<String> {
    let code = QrCode::with_error_correction_level(content.as_bytes(), EcLevel::M)
        .map_err(|e| TmError::Internal(format!("QR code generation failed: {e}")))?;

    let svg_xml = code
        .render::<svg::Color<'_>>()
        .quiet_zone(true)
        .min_dimensions(220, 220)
        .dark_color(svg::Color("#111827"))
        .light_color(svg::Color("#ffffff"))
        .build();

    Ok(svg_xml)
}

/// Builds a complete `QrLoginToken` with deep-link URL, inline SVG, and `data:image/svg+xml;base64,...` URI.
pub fn build_qr_login_token(token: Vec<u8>, expires: i64) -> Result<QrLoginToken> {
    let url = login_token_url(&token);
    let svg = render_qr_svg(&url)?;
    let data_uri = format!("data:image/svg+xml;base64,{}", base64_encode(svg.as_bytes()));
    Ok(QrLoginToken {
        token,
        url,
        svg,
        data_uri,
        expires,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_matches_rfc4648_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_url_encode(&[0xfb, 0xff, 0xfe]), "-__-");
    }

    #[test]
    fn qr_login_token_generates_valid_svg_and_data_uri() {
        let raw = vec![0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfb, 0xfe];
        let qr = build_qr_login_token(raw.clone(), 1_900_000_000).expect("qr token");
        let encoded_token = qr
            .url
            .strip_prefix("tg://login?token=")
            .expect("canonical deep link prefix");
        assert!(!encoded_token.contains('+'));
        assert!(!encoded_token.contains('/'));
        assert!(!encoded_token.contains('='));
        assert!(qr.svg.contains("<svg"));
        assert!(qr.svg.contains("</svg>"));
        assert!(qr.data_uri.starts_with("data:image/svg+xml;base64,"));
        assert_eq!(qr.token, raw);
        assert_eq!(qr.expires, 1_900_000_000);
    }
}
