//! Interactive OAuth client registration and loopback callbacks. Protocol
//! adapters validate the query and publish credentials before responding.
use std::time::Duration;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

/// Kit's published client ID metadata document. Servers that accept URL
/// client IDs read Kit's name, site and logo from it; the others fall back
/// to dynamic registration.
pub(crate) const CLIENT_METADATA_URL: &str = "https://kitagent.dev/oauth/client.json";
const MAX_CALLBACK_BYTES: usize = 16 * 1024;

pub(crate) fn validate_registration(
    dynamic: bool,
    client_id: Option<&str>,
    metadata_url: Option<&str>,
) -> Result<(), String> {
    if dynamic && metadata_url.is_some() {
        return Err("Dynamic registration and a client metadata URL cannot be combined".into());
    }
    if dynamic && client_id.is_some() {
        return Err(
            "Dynamic registration and a pre-registered client ID cannot be combined".into(),
        );
    }
    Ok(())
}

/// Both SDKs distinguish metadata documents from ordinary client IDs by
/// a non-root path. Check raw components before URL normalization as well.
pub(crate) fn validate_cimd_url(raw: &str) -> Result<(), String> {
    let (_, rest) = raw.split_once("://").ok_or("invalid client metadata URL")?;
    let components = rest.split(['?', '#']).next().unwrap_or_default();
    let (authority, path) = components
        .split_once('/')
        .ok_or("client metadata URL needs a path")?;
    if authority.is_empty()
        || authority.contains('@')
        || raw.contains('\\')
        || raw
            .chars()
            .any(|ch| ch.is_ascii_whitespace() || ch.is_control())
    {
        return Err("invalid client metadata URL authority or characters".into());
    }
    for segment in path.split('/') {
        let decoded = segment.replace("%2E", ".").replace("%2e", ".");
        if matches!(decoded.as_str(), "." | "..") {
            return Err("client metadata URL must not contain dot segments".into());
        }
    }
    let parsed = super::endpoints::https(raw, "client metadata")?;
    if parsed.path().is_empty() || parsed.path() == "/" {
        return Err("client metadata URL must have a non-root path".into());
    }
    Ok(())
}

pub(crate) fn metadata_url(dynamic: bool, configured: Option<&str>) -> Option<&str> {
    (!dynamic).then_some(configured.unwrap_or(CLIENT_METADATA_URL))
}

/// Reject ambiguous OAuth fields before either adapter delegates to its SDK.
/// State and issuer matching remain specific to the authorization session.
pub(crate) struct Callback {
    pub(crate) state: Option<String>,
    pub(crate) issuer: Option<String>,
    pub(crate) result: Result<String, String>,
    pub(crate) description: Option<String>,
}

impl Callback {
    pub(crate) fn parse(query: &str) -> Option<Self> {
        let (mut code, mut error, mut state, mut issuer, mut description) =
            (None, None, None, None, None);
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            let field = match key.as_ref() {
                "code" => &mut code,
                "error" => &mut error,
                "state" => &mut state,
                "iss" => &mut issuer,
                "error_description" => &mut description,
                _ => continue,
            };
            if field.replace(value.into_owned()).is_some() {
                return None;
            }
        }
        let state = state.filter(|s| !s.is_empty());
        let result = match (code, error) {
            (Some(code), None) if !code.is_empty() && state.is_some() => Ok(code),
            (None, Some(error)) if !error.is_empty() => Err(error),
            _ => return None,
        };
        Some(Self {
            state,
            issuer,
            result,
            description,
        })
    }
}

pub(crate) struct Loopback {
    listener: TcpListener,
    path: String,
    redirect_uri: String,
}

impl Loopback {
    pub(crate) async fn bind(path: &str) -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| format!("could not bind OAuth callback: {error}"))?;
        let address = listener
            .local_addr()
            .map_err(|error| format!("could not inspect OAuth callback: {error}"))?;
        Ok(Self {
            listener,
            path: path.to_owned(),
            redirect_uri: format!("http://{address}{path}"),
        })
    }

    pub(crate) fn redirect_uri(&self) -> &str {
        &self.redirect_uri
    }

    /// Ignore unrelated requests without ending the caller's login deadline.
    pub(crate) async fn accept(&self) -> Result<(TcpStream, String), String> {
        loop {
            let (mut stream, _) = self
                .listener
                .accept()
                .await
                .map_err(|error| format!("OAuth callback failed: {error}"))?;
            if let Ok(Ok(target)) =
                timeout(Duration::from_secs(5), request_target(&mut stream)).await
                && let Some((path, query)) = target.split_once('?')
                && path == self.path
            {
                return Ok((stream, query.to_owned()));
            }
            respond(&mut stream, false, None).await;
        }
    }
}

async fn request_target(stream: &mut TcpStream) -> Result<String, String> {
    let mut bytes = Vec::new();
    loop {
        if bytes.len() >= MAX_CALLBACK_BYTES {
            return Err("OAuth callback request was too large".into());
        }
        let mut chunk = [0; 1024];
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|error| format!("could not read OAuth callback: {error}"))?;
        if read == 0 {
            return Err("OAuth callback closed before sending a request".into());
        }
        bytes.extend_from_slice(&chunk[..read]);
        if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    parse_request_target(&bytes)
}

fn parse_request_target(bytes: &[u8]) -> Result<String, String> {
    let request =
        std::str::from_utf8(bytes).map_err(|_| "OAuth callback was not valid HTTP".to_string())?;
    let mut parts = request
        .lines()
        .next()
        .ok_or_else(|| "OAuth callback was empty".to_string())?
        .split_whitespace();
    if parts.next() != Some("GET") {
        return Err("OAuth callback must use GET".into());
    }
    parts
        .next()
        .map(str::to_string)
        .ok_or_else(|| "OAuth callback omitted its target".into())
}

fn callback_page(success: bool, description: Option<&str>) -> String {
    let (state, badge, title, heading, message) = if success {
        (
            "",
            "Success",
            "Authentication successful",
            "Authentication successful.",
            "You can close this tab and return to Kit.",
        )
    } else {
        (
            "failed",
            "Not confirmed",
            "Authentication not confirmed",
            "Sign-in not confirmed.",
            "Return to Kit to check sign-in status. You can close this tab.",
        )
    };
    let detail = description
        .filter(|text| !success && !text.trim().is_empty())
        .map(|text| {
            // Provider text is untrusted. Bound it before escaping, and insert it last.
            let text: String = text.trim().chars().take(512).collect();
            let escaped = text
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
                .replace('"', "&quot;")
                .replace('\'', "&#39;");
            format!("<p class=\"error-detail\">{escaped}</p>")
        })
        .unwrap_or_default();
    include_str!("auth-page.html")
        .replace("{title}", title)
        .replace("{state}", state)
        .replace("{badge}", badge)
        .replace("{heading}", heading)
        .replace("{message}", message)
        .replace("{detail}", &detail)
}

pub(crate) async fn respond(stream: &mut TcpStream, success: bool, description: Option<&str>) {
    let status = if success { "200 OK" } else { "400 Bad Request" };
    let body = callback_page(success, description);
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nContent-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::{Loopback, parse_request_target};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn only_accepts_the_registered_path() {
        let callback = Loopback::bind("/callback/nonce").await.unwrap();
        let address = callback.listener.local_addr().unwrap();
        let client = async {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream
                .write_all(b"GET /callback?code=wrong HTTP/1.1\r\n\r\n")
                .await
                .unwrap();
            let mut rejection = String::new();
            stream.read_to_string(&mut rejection).await.unwrap();
            assert!(rejection.starts_with("HTTP/1.1 400"));
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream
                .write_all(b"GET /callback/nonce?code=right HTTP/1.1\r\n\r\n")
                .await
                .unwrap();
        };
        let (accepted, ()) = tokio::join!(callback.accept(), client);
        assert_eq!(accepted.unwrap().1, "code=right");
    }

    #[tokio::test]
    async fn callback_serves_html_for_success_and_failure() {
        for (success, status, heading) in [
            (true, "200 OK", "Authentication successful."),
            (false, "400 Bad Request", "Sign-in not confirmed."),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            super::respond(&mut server, success, Some("Denied <script> & {heading}")).await;
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with(&format!("HTTP/1.1 {status}")));
            assert!(response.contains("Content-Type: text/html; charset=utf-8"));
            assert!(response.contains(heading));
            assert_eq!(
                response.contains("Denied &lt;script&gt; &amp; {heading}"),
                !success
            );
            let (headers, body) = response.split_once("\r\n\r\n").unwrap();
            assert!(headers.contains(&format!("Content-Length: {}", body.len())));
        }
    }

    #[test]
    fn callback_accepts_only_get_requests_with_targets() {
        assert_eq!(
            parse_request_target(b"GET /callback?code=x&state=y HTTP/1.1\r\n\r\n").unwrap(),
            "/callback?code=x&state=y"
        );
        assert!(parse_request_target(b"POST /callback HTTP/1.1\r\n\r\n").is_err());
        assert!(parse_request_target(b"GET\r\n\r\n").is_err());
    }
}
