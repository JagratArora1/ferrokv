//! Request checks for a localhost tool that can kill processes.
//!
//! Binding to loopback keeps other machines out, but not other web pages in
//! the user's own browser. Three checks deal with those:
//!
//! - **Host** ([`check_host`], every request). In a DNS rebinding attack a
//!   hostile page's domain is made to resolve to 127.0.0.1, so the browser
//!   treats this server as same-origin with the page. The `Host` header still
//!   carries the hostile name, so only loopback names are accepted.
//! - **Control header** ([`check_control`], mutating requests). Another origin
//!   cannot send it without a CORS preflight, which is never approved.
//! - **Origin** ([`check_control`]). If the browser names an origin, it must be
//!   this server.

use std::net::{IpAddr, SocketAddr};

use axum::extract::{Request, State};
use axum::http::header::{HOST, ORIGIN};
use axum::http::{HeaderMap, HeaderName, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::CONTROL_HEADER;

/// The `host:port` values that name this server.
#[derive(Debug, Clone)]
pub struct AllowedHosts(Vec<String>);

impl AllowedHosts {
    /// The names of a server listening on `addr`, a loopback address.
    #[must_use]
    pub fn for_addr(addr: SocketAddr) -> Self {
        let port = addr.port();
        let ip = match addr.ip() {
            IpAddr::V4(ip) => ip.to_string(),
            IpAddr::V6(ip) => format!("[{ip}]"),
        };
        let mut hosts = vec![format!("{ip}:{port}"), format!("localhost:{port}")];
        if port == 80 {
            // Browsers leave the default port out.
            hosts.extend([ip, "localhost".to_owned()]);
        }
        Self(hosts)
    }

    fn contains(&self, host: &str) -> bool {
        self.0.iter().any(|own| own.eq_ignore_ascii_case(host))
    }
}

/// Middleware that refuses requests addressed to any other host name.
pub async fn check_host(State(own): State<AllowedHosts>, request: Request, next: Next) -> Response {
    let header = single(request.headers(), &HOST);
    let target = request.uri().authority();
    let allowed = header.is_some_and(|host| own.contains(host))
        && target.is_none_or(|authority| own.contains(authority.as_str()));
    if !allowed {
        tracing::warn!("refused a request for another host name");
        return (StatusCode::FORBIDDEN, "wrong Host header\n").into_response();
    }
    next.run(request).await
}

/// Middleware that refuses mutating requests that this server's own page did
/// not send.
pub async fn check_control(
    State(own): State<AllowedHosts>,
    request: Request,
    next: Next,
) -> Response {
    let headers = request.headers();
    if !headers.contains_key(CONTROL_HEADER) {
        let text = format!("missing {CONTROL_HEADER} header\n");
        return (StatusCode::FORBIDDEN, text).into_response();
    }
    if headers.contains_key(ORIGIN) {
        let host = single(headers, &ORIGIN).and_then(|origin| origin.strip_prefix("http://"));
        if !host.is_some_and(|host| own.contains(host)) {
            tracing::warn!("refused a control request from another origin");
            return (StatusCode::FORBIDDEN, "wrong Origin header\n").into_response();
        }
    }
    next.run(request).await
}

/// The header's value if it occurs exactly once and is plain text.
fn single<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    value.to_str().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_loopback_names_with_the_right_port_are_ours() {
        let own = AllowedHosts::for_addr("127.0.0.1:7400".parse().unwrap());
        for host in ["127.0.0.1:7400", "localhost:7400", "LOCALHOST:7400"] {
            assert!(own.contains(host), "{host}");
        }
        for host in [
            "",
            "localhost",
            "localhost:7401",
            "evil.example:7400",
            "localhost.evil.example:7400",
            "127.0.0.1:7400@evil.example",
        ] {
            assert!(!own.contains(host), "{host}");
        }
        let v6 = AllowedHosts::for_addr("[::1]:80".parse().unwrap());
        assert!(v6.contains("[::1]:80") && v6.contains("localhost"));
    }
}
