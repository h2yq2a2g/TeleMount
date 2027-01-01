//! Proxy URL parsing and validation for SOCKS4, SOCKS5, and HTTP/HTTPS CONNECT proxies.

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};

use tm_core::{Result, TmError};
use zeroize::Zeroize;

/// Supported proxy URL schemes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProxyScheme {
    Socks4,
    Socks4a,
    Socks5,
    Socks5h,
    Http,
    Https,
}

impl ProxyScheme {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Socks4 => "socks4",
            Self::Socks4a => "socks4a",
            Self::Socks5 => "socks5",
            Self::Socks5h => "socks5h",
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    /// Returns `true` if `grammers-mtsender`'s built-in `proxy` feature natively supports
    /// this scheme (`socks5` / `socks5h`).
    #[inline]
    pub const fn is_grammers_native(self) -> bool {
        matches!(self, Self::Socks5 | Self::Socks5h)
    }
}

impl fmt::Display for ProxyScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Validated proxy configuration with credential-redacted `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    pub scheme: ProxyScheme,
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    raw_url: String,
}

impl ProxyConfig {
    /// Returns the original normalized proxy URL (contains credentials if provided).
    #[inline]
    pub fn raw_url(&self) -> &str {
        &self.raw_url
    }

    /// Formats the proxy URL with any password masked as `***` (safe for UI/logs).
    pub fn redacted_url(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };

        match (&self.username, &self.password) {
            (Some(user), Some(_)) => format!("{}://{user}:***@{host}:{}", self.scheme, self.port),
            (Some(user), None) => format!("{}://{user}@{host}:{}", self.scheme, self.port),
            (None, Some(_)) => format!("{}://:***@{host}:{}", self.scheme, self.port),
            (None, None) => format!("{}://{host}:{}", self.scheme, self.port),
        }
    }
}

impl Drop for ProxyConfig {
    fn drop(&mut self) {
        if let Some(ref mut p) = self.password {
            p.zeroize();
        }
        self.raw_url.zeroize();
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("scheme", &self.scheme)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("has_username", &self.username.is_some())
            .field("has_password", &self.password.is_some())
            .finish()
    }
}

impl fmt::Display for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.redacted_url())
    }
}

/// Parses and validates a SOCKS4/SOCKS5/HTTP/HTTPS proxy URL.
///
/// Accepted forms:
/// - `socks5://127.0.0.1:1080`
/// - `socks5://user:pass@proxy.example.com:1080`
/// - `socks5h://[::1]:1080`
/// - `socks4://127.0.0.1:1080`
/// - `http://user:pass@127.0.0.1:8080`
/// - `https://proxy.example.com:443`
pub fn validate_proxy_url(raw: &str) -> Result<ProxyConfig> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(TmError::InvalidInput("proxy URL cannot be empty".into()));
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(TmError::InvalidInput(
            "proxy URL cannot contain whitespace or control characters".into(),
        ));
    }

    let (scheme_raw, rest) = trimmed
        .split_once("://")
        .ok_or_else(|| TmError::InvalidInput("proxy URL must include a scheme (e.g. socks5://)".into()))?;

    let scheme = match scheme_raw.to_ascii_lowercase().as_str() {
        "socks4" => ProxyScheme::Socks4,
        "socks4a" => ProxyScheme::Socks4a,
        "socks5" => ProxyScheme::Socks5,
        "socks5h" => ProxyScheme::Socks5h,
        "http" => ProxyScheme::Http,
        "https" => ProxyScheme::Https,
        other => {
            return Err(TmError::InvalidInput(format!(
                "unsupported proxy scheme '{other}'; expected socks4, socks5, http, or https"
            )));
        }
    };

    if rest.contains('#') || rest.contains('?') {
        return Err(TmError::InvalidInput(
            "proxy URL must not contain query parameters or fragments".into(),
        ));
    }

    let authority = match rest.split_once('/') {
        Some((auth, "")) => auth,
        Some(_) => {
            return Err(TmError::InvalidInput(
                "proxy URL must not contain a path".into(),
            ));
        }
        None => rest,
    };

    if authority.is_empty() {
        return Err(TmError::InvalidInput("proxy URL is missing host and port".into()));
    }

    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((ui, hp)) => (Some(ui), hp),
        None => (None, authority),
    };

    let (username, password) = match userinfo {
        Some("") => {
            return Err(TmError::InvalidInput(
                "proxy URL has empty credentials before '@'".into(),
            ));
        }
        Some(ui) => {
            let (raw_user, raw_pass) = match ui.split_once(':') {
                Some((u, p)) => (u, Some(p)),
                None => (ui, None),
            };
            if raw_user.is_empty() && raw_pass.is_none_or(str::is_empty) {
                return Err(TmError::InvalidInput(
                    "proxy URL has empty credentials before '@'".into(),
                ));
            }
            if scheme.is_grammers_native() {
                if raw_user.contains('%') || raw_pass.is_some_and(|p| p.contains('%')) {
                    return Err(TmError::InvalidInput(
                        "SOCKS5 proxy credentials must not contain percent-encoding (grammers-mtsender 0.12.0 sends raw URL credentials)".into(),
                    ));
                }
                let user = (!raw_user.is_empty()).then(|| raw_user.to_string());
                let pass = raw_pass.filter(|p| !p.is_empty()).map(str::to_string);
                validate_socks5_credentials(user.as_deref(), pass.as_deref())?;
                (user, pass)
            } else {
                let user = if raw_user.is_empty() {
                    None
                } else {
                    Some(percent_decode(raw_user)?)
                };
                let pass = match raw_pass {
                    Some(p) if !p.is_empty() => Some(percent_decode(p)?),
                    _ => None,
                };
                (user, pass)
            }
        }
        None => (None, None),
    };

    let (host, port_str) = parse_host_port(hostport)?;
    let port: u16 = port_str
        .parse()
        .map_err(|_| TmError::InvalidInput(format!("invalid proxy port '{port_str}'")))?;
    if port == 0 {
        return Err(TmError::InvalidInput(
            "proxy port must be between 1 and 65535".into(),
        ));
    }

    validate_host(&host)?;

    Ok(ProxyConfig {
        scheme,
        host,
        port,
        username,
        password,
        raw_url: trimmed.to_string(),
    })
}

/// Validates RFC 1929 / `grammers-mtsender 0.12.0` SOCKS5 credential constraints.
pub(crate) fn validate_socks5_credentials(
    username: Option<&str>,
    password: Option<&str>,
) -> Result<()> {
    if username.is_none() && password.is_some() {
        return Err(TmError::InvalidInput(
            "SOCKS5 proxy password requires a non-empty username".into(),
        ));
    }
    if let Some(u) = username
        && u.len() > 255
    {
        return Err(TmError::InvalidInput(
            "SOCKS5 proxy username exceeds 255 bytes".into(),
        ));
    }
    if let Some(p) = password
        && p.len() > 255
    {
        return Err(TmError::InvalidInput(
            "SOCKS5 proxy password exceeds 255 bytes".into(),
        ));
    }
    Ok(())
}

fn parse_host_port(hostport: &str) -> Result<(String, &str)> {
    if hostport.is_empty() {
        return Err(TmError::InvalidInput(
            "proxy URL is missing host and port".into(),
        ));
    }

    if let Some(after_bracket) = hostport.strip_prefix('[') {
        let (ipv6_str, tail) = after_bracket.split_once(']').ok_or_else(|| {
            TmError::InvalidInput("unclosed '[' in IPv6 proxy host".into())
        })?;
        if ipv6_str.parse::<Ipv6Addr>().is_err() {
            return Err(TmError::InvalidInput(format!(
                "invalid IPv6 proxy host '{ipv6_str}'"
            )));
        }
        let port_str = tail.strip_prefix(':').ok_or_else(|| {
            TmError::InvalidInput("proxy URL must include an explicit :port".into())
        })?;
        if port_str.is_empty() {
            return Err(TmError::InvalidInput("proxy port cannot be empty".into()));
        }
        return Ok((ipv6_str.to_string(), port_str));
    }

    let (host, port_str) = hostport.rsplit_once(':').ok_or_else(|| {
        TmError::InvalidInput("proxy URL must include an explicit :port".into())
    })?;
    if host.is_empty() {
        return Err(TmError::InvalidInput("proxy host cannot be empty".into()));
    }
    if host.contains(':') {
        return Err(TmError::InvalidInput(
            "IPv6 proxy host must be enclosed in brackets, e.g. [::1]:1080".into(),
        ));
    }
    if port_str.is_empty() {
        return Err(TmError::InvalidInput("proxy port cannot be empty".into()));
    }

    Ok((host.to_string(), port_str))
}

fn validate_host(host: &str) -> Result<()> {
    if host.parse::<Ipv4Addr>().is_ok() || host.parse::<Ipv6Addr>().is_ok() {
        return Ok(());
    }

    if host.len() > 253 || host.starts_with('.') || host.ends_with('.') {
        return Err(TmError::InvalidInput(format!("invalid proxy host '{host}'")));
    }

    for label in host.split('.') {
        if label.is_empty() || label.len() > 63 || label.starts_with('-') || label.ends_with('-') {
            return Err(TmError::InvalidInput(format!("invalid proxy host '{host}'")));
        }
        if !label
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-')
        {
            return Err(TmError::InvalidInput(format!("invalid proxy host '{host}'")));
        }
    }

    Ok(())
}

fn percent_decode(input: &str) -> Result<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(TmError::InvalidInput(
                    "incomplete percent-encoding in proxy credentials".into(),
                ));
            }
            let hi = hex_nibble(bytes[i + 1])?;
            let lo = hex_nibble(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| {
        TmError::InvalidInput("proxy credentials are not valid UTF-8".into())
    })
}

fn hex_nibble(b: u8) -> Result<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(TmError::InvalidInput(
            "invalid hex digit in percent-encoded proxy credentials".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_socks_and_http_proxy_urls() {
        let p = validate_proxy_url("socks5://127.0.0.1:1080").unwrap();
        assert_eq!(p.scheme, ProxyScheme::Socks5);
        assert_eq!(p.host, "127.0.0.1");
        assert_eq!(p.port, 1080);
        assert!(p.username.is_none());
        assert!(p.scheme.is_grammers_native());

        let auth = validate_proxy_url("HTTP://alice:p%40ss%20w@proxy.example.com:8080/").unwrap();
        assert_eq!(auth.scheme, ProxyScheme::Http);
        assert_eq!(auth.host, "proxy.example.com");
        assert_eq!(auth.port, 8080);
        assert_eq!(auth.username.as_deref(), Some("alice"));
        assert_eq!(auth.password.as_deref(), Some("p@ss w"));
        assert!(!auth.scheme.is_grammers_native());
        assert_eq!(auth.redacted_url(), "http://alice:***@proxy.example.com:8080");
        assert!(!format!("{auth:?}").contains("p@ss w"));

        let s4 = validate_proxy_url("socks4://10.0.0.1:1081").unwrap();
        assert_eq!(s4.scheme, ProxyScheme::Socks4);

        let v6 = validate_proxy_url("socks5h://[::1]:1080").unwrap();
        assert_eq!(v6.scheme, ProxyScheme::Socks5h);
        assert_eq!(v6.host, "::1");
        assert_eq!(v6.port, 1080);
    }

    #[test]
    fn rejects_invalid_proxy_urls() {
        for bad in [
            "",
            "   ",
            "ftp://127.0.0.1:21",
            "127.0.0.1:1080",
            "socks5://127.0.0.1",
            "socks5://127.0.0.1:0",
            "socks5://127.0.0.1:70000",
            "socks5://127.0.0.1:abc",
            "socks5://::1:1080",
            "socks5://[::1:1080",
            "socks5://@127.0.0.1:1080",
            "socks5://127.0.0.1:1080/path",
            "socks5://127.0.0.1:1080?x=1",
            "socks5://user:p%2@127.0.0.1:1080",
            "socks5://user:p%40ss@127.0.0.1:1080",
            "socks5://u%20ser:pass@127.0.0.1:1080",
            "socks5://:pass@127.0.0.1:1080",
            "socks5://:@127.0.0.1:1080",
            "socks5://bad host:1080",
            "socks5://-bad.host:1080",
        ] {
            assert!(validate_proxy_url(bad).is_err(), "expected error for {bad:?}");
        }

        let long_user = "a".repeat(256);
        let long_pass = "b".repeat(256);
        assert!(validate_proxy_url(&format!("socks5://{long_user}:pw@127.0.0.1:1080")).is_err());
        assert!(validate_proxy_url(&format!("socks5://user:{long_pass}@127.0.0.1:1080")).is_err());
    }

    #[test]
    fn redacted_url_includes_at_for_password_only_config() {
        let cfg = ProxyConfig {
            scheme: ProxyScheme::Socks5,
            host: "127.0.0.1".into(),
            port: 1080,
            username: None,
            password: Some("secret".into()),
            raw_url: "socks5://:secret@127.0.0.1:1080".into(),
        };
        assert_eq!(cfg.redacted_url(), "socks5://:***@127.0.0.1:1080");
        assert!(!cfg.redacted_url().contains("secret"));
    }
}
