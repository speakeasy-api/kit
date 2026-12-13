//! Hook-specific endpoint policy and AHP metadata discovery.
use super::{HookLoginOptions, map_auth_error};
use crate::oauth::{self, browser};
use agenthooksprotocol::{
    Backend, BackendTransport, Presence,
    auth::{
        AuthError, AuthErrorCode, AuthorizationManager, AuthorizationMetadata,
        ProtectedResourceMetadata,
    },
    client::HookError,
};
use serde::Deserialize;
use std::{collections::HashSet, sync::Arc, time::Duration};

const OAUTH_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const OAUTH_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

fn is_disallowed_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_unspecified()
                || v4.is_multicast()
                || v4.is_documentation()
        }
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_disallowed_ip(std::net::IpAddr::V4(v4));
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
        }
    }
}

/// Validates an OAuth endpoint URL (authorization, token, registration, or issuer).
///
/// Enforces:
/// - HTTPS scheme (loopback HTTP permitted only in `#[cfg(test)]`)
/// - No userinfo and no fragment (RFC 6749 §§3.1–3.2)
/// - Destination policy rejecting private, link-local, loopback, unspecified,
///   and multicast IP literals (and `localhost`/`.local` hostnames) in non-test builds
pub(super) fn validate_oauth_endpoint(raw: &str, label: &str) -> Result<url::Url, String> {
    let parsed = oauth::endpoints::parse(raw, label)?;
    let is_https = parsed.scheme() == "https";
    let is_test_loopback = cfg!(test)
        && matches!(
            parsed.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
        );
    if !is_https && !(is_test_loopback && parsed.scheme() == "http") {
        return Err(format!("{label} URL must use HTTPS"));
    }
    if !is_test_loopback {
        match parsed.host() {
            Some(url::Host::Ipv4(v4)) if is_disallowed_ip(std::net::IpAddr::V4(v4)) => {
                return Err(format!("{label} URL targets a disallowed IP address"));
            }
            Some(url::Host::Ipv6(v6)) if is_disallowed_ip(std::net::IpAddr::V6(v6)) => {
                return Err(format!("{label} URL targets a disallowed IP address"));
            }
            Some(url::Host::Domain(domain)) => {
                let lower = domain.to_ascii_lowercase();
                if lower == "localhost"
                    || lower.ends_with(".localhost")
                    || lower.ends_with(".local")
                    || lower.ends_with(".internal")
                {
                    return Err(format!("{label} URL targets a disallowed local host"));
                }
            }
            None => return Err(format!("{label} URL is missing a host")),
            _ => {}
        }
    }
    Ok(parsed)
}

/// Validates resolved IP addresses against the OAuth destination policy,
/// rejecting private, loopback, link-local, unspecified, broadcast, documentation,
/// and multicast addresses.
pub(super) fn validate_resolved_ips(
    addrs: &[std::net::SocketAddr],
    label: &str,
) -> Result<(), String> {
    if addrs.is_empty() {
        return Err(format!("{label} host resolved to no IP addresses"));
    }
    for addr in addrs {
        if is_disallowed_ip(addr.ip()) {
            return Err(format!("{label} URL resolves to a disallowed IP address"));
        }
    }
    Ok(())
}

#[derive(Debug)]
pub(super) enum EndpointError {
    Policy(String),
    Lookup(String),
}

impl EndpointError {
    pub(super) fn hook_error(self) -> HookError {
        HookError::authentication(match self {
            Self::Policy(_) => AuthErrorCode::UntrustedDestination,
            Self::Lookup(_) => AuthErrorCode::DiscoveryFailed,
        })
    }
}

impl From<String> for EndpointError {
    fn from(message: String) -> Self {
        Self::Policy(message)
    }
}

impl From<EndpointError> for String {
    fn from(error: EndpointError) -> Self {
        match error {
            EndpointError::Policy(message) | EndpointError::Lookup(message) => message,
        }
    }
}

/// Validates an OAuth endpoint URL syntactically and verifies that its DNS-resolved
/// addresses satisfy Kit's destination policy before connecting (in non-test builds).
pub(super) async fn validate_oauth_endpoint_resolved(
    raw: &str,
    label: &str,
) -> Result<url::Url, EndpointError> {
    let parsed = validate_oauth_endpoint(raw, label)?;
    let is_test_loopback = cfg!(test)
        && matches!(
            parsed.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
        );
    if !is_test_loopback && let Some(url::Host::Domain(domain)) = parsed.host() {
        let port = parsed.port_or_known_default().unwrap_or(443);
        let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((domain, port))
            .await
            .map_err(|error| {
                EndpointError::Lookup(format!("could not resolve {label} host: {error}"))
            })?
            .collect();
        if addrs.is_empty() {
            return Err(EndpointError::Lookup(format!(
                "{label} host resolved to no IP addresses"
            )));
        }
        validate_resolved_ips(&addrs, label)?;
    }
    Ok(parsed)
}

pub(super) fn validate_issuer(raw: &str) -> Result<url::Url, String> {
    let url = validate_oauth_endpoint(raw, "OAuth issuer")?;
    if url.query().is_some() {
        return Err("OAuth issuer must not contain a query".into());
    }
    Ok(url)
}

/// Validate only endpoints used by the selected flow. Registration is checked
/// separately when the browser flow actually requires dynamic registration.
async fn validate_as_metadata_resolved(
    expected_issuer: &str,
    meta: &AuthorizationMetadata,
    require_authorization_endpoint: bool,
) -> Result<(), EndpointError> {
    validate_as_metadata(expected_issuer, meta, require_authorization_endpoint)?;
    validate_oauth_endpoint_resolved(&meta.issuer, "OAuth issuer").await?;
    validate_oauth_endpoint_resolved(&meta.token_endpoint, "OAuth token endpoint").await?;
    if require_authorization_endpoint && let Some(auth_ep) = meta.authorization_endpoint.as_deref()
    {
        validate_oauth_endpoint_resolved(auth_ep, "OAuth authorization endpoint").await?;
    }
    Ok(())
}
/// Validates RFC 8414 / OIDC Authorization Server Metadata:
/// - Exact issuer match (no trailing-slash stripping per RFC 8414 §3.3)
/// - HTTPS and destination policy on the issuer and selected endpoints
/// - Same-origin enforcement on the token endpoint
pub(super) fn validate_as_metadata(
    expected_issuer: &str,
    meta: &AuthorizationMetadata,
    require_authorization_endpoint: bool,
) -> Result<(), String> {
    if meta.issuer != expected_issuer {
        return Err(format!(
            "OAuth metadata issuer mismatch: expected `{expected_issuer}`, got `{}`",
            meta.issuer
        ));
    }
    let issuer_url = validate_issuer(&meta.issuer)?;
    let token_url = validate_oauth_endpoint(&meta.token_endpoint, "OAuth token endpoint")?;
    if token_url.origin() != issuer_url.origin() {
        return Err(
            "OAuth token_endpoint must share the same origin as the authorization server issuer"
                .into(),
        );
    }
    if require_authorization_endpoint {
        let auth_ep = meta
            .authorization_endpoint
            .as_deref()
            .ok_or("OAuth metadata is missing authorization_endpoint")?;
        validate_oauth_endpoint(auth_ep, "OAuth authorization endpoint")?;
    }
    Ok(())
}

/// Validates RFC 9728 §3.3 protected resource metadata against the expected resource.
pub(super) fn validate_prm_resource(
    expected_resource: &str,
    prm: &ProtectedResourceMetadata,
) -> Result<(), String> {
    if prm.resource != expected_resource {
        return Err(format!(
            "protected resource metadata mismatch: expected `{expected_resource}`, got `{}`",
            prm.resource
        ));
    }
    Ok(())
}

/// Validates an OAuth 2.0 scope token per RFC 6749 §3.3 (`%x21 / %x23-5B / %x5D-7E`).
pub(super) fn validate_scope_token(token: &str) -> Result<(), String> {
    if token.is_empty() {
        return Err("OAuth scope token must not be empty".into());
    }
    if !token
        .bytes()
        .all(|b| b == 0x21 || (0x23..=0x5B).contains(&b) || (0x5D..=0x7E).contains(&b))
    {
        return Err(format!("invalid OAuth scope token `{token}`"));
    }
    Ok(())
}

/// Custom DNS resolver installed on Kit's OAuth HTTP client so the exact
/// IP addresses used by `reqwest` connections are validated against Kit's
/// destination policy at connection time (preventing DNS-rebinding TOCTOU).
struct PolicyDnsResolver;

impl reqwest::dns::Resolve for PolicyDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let is_test_loopback =
                cfg!(test) && matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1");
            let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?
                .collect();
            if !is_test_loopback {
                validate_resolved_ips(&addrs, "OAuth endpoint").map_err(|msg| {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        msg,
                    )) as Box<dyn std::error::Error + Send + Sync>
                })?;
            }
            let iter: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

pub(super) fn default_oauth_http_client() -> Result<reqwest::Client, AuthError> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(OAUTH_CONNECT_TIMEOUT)
        .timeout(OAUTH_REQUEST_TIMEOUT)
        .dns_resolver(Arc::new(PolicyDnsResolver))
        .build()
        .map_err(|error| AuthError::Http(format!("failed to build OAuth HTTP client: {error}")))
}

pub(super) fn build_manager(
    resource_url: &str,
    http_client: Option<&reqwest::Client>,
) -> Result<AuthorizationManager, AuthError> {
    let client = match http_client {
        Some(client) => client.clone(),
        None => default_oauth_http_client()?,
    };
    Ok(AuthorizationManager::new(resource_url)?.with_http_client(client))
}

pub(super) async fn discover_for_manager(
    manager: &AuthorizationManager,
    issuer: &str,
) -> Result<AuthorizationMetadata, HookError> {
    validate_issuer(issuer)
        .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
    validate_oauth_endpoint_resolved(issuer, "OAuth issuer")
        .await
        .map_err(EndpointError::hook_error)?;
    let meta = manager
        .discover_metadata(Some(issuer))
        .await
        .map_err(map_auth_error)?;
    validate_as_metadata_resolved(issuer, &meta, false)
        .await
        .map_err(EndpointError::hook_error)?;
    Ok(meta)
}

pub(super) struct LoginRegistration<'a> {
    pub(super) explicit_client_id: Option<&'a str>,
    pub(super) options: &'a HookLoginOptions,
    pub(super) pinned: bool,
}

impl LoginRegistration<'_> {
    pub(super) fn select(
        &self,
        meta: &AuthorizationMetadata,
        iss_supported: bool,
    ) -> Result<Option<String>, String> {
        if meta
            .grant_types_supported
            .as_ref()
            .is_some_and(|grants| !grants.iter().any(|g| g == "authorization_code"))
            || meta
                .response_types_supported
                .as_ref()
                .is_some_and(|types| !types.iter().any(|t| t == "code"))
        {
            return Err("issuer does not support authorization code login".into());
        }
        let client = self.explicit_client_id.or_else(|| {
            if meta.client_id_metadata_document_supported == Some(true) {
                browser::metadata_url(
                    self.options.dynamic_registration,
                    self.options.client_metadata_url.as_deref(),
                )
            } else {
                None
            }
        });
        if client.is_some() && !self.pinned && !iss_supported {
            return Err("issuer does not advertise RFC 9207 `authorization_response_iss_parameter_supported`; retry with `--dynamic-registration` or pin `issuer` in `hooks.json`".into());
        }
        Ok(client.map(str::to_owned))
    }
}

pub(super) fn query_metadata_url(resource: &str) -> Result<Option<String>, String> {
    let url = validate_oauth_endpoint(resource, "OAuth protected resource")?;
    Ok(url.query().map(|query| {
        let path = if url.path() == "/" { "" } else { url.path() };
        format!(
            "{}/.well-known/oauth-protected-resource{path}?{query}",
            url.origin().ascii_serialization()
        )
    }))
}

pub(super) async fn discover_login_as_metadata(
    manager: &AuthorizationManager,
    canonical_dest: &str,
    resource: &str,
    configured_issuer: Option<&str>,
    backend: &Backend,
    http_client: &reqwest::Client,
    registration: &LoginRegistration<'_>,
) -> Result<(AuthorizationMetadata, bool, Option<String>), String> {
    let candidates = if let Some(issuer) = configured_issuer {
        vec![issuer.to_owned()]
    } else {
        let advertised = probe_www_authenticate(canonical_dest, backend, http_client).await?;
        let metadata_url = match advertised {
            Some(url) => Some(url),
            None => query_metadata_url(resource)?,
        };
        if let Some(url) = metadata_url.as_deref() {
            validate_oauth_endpoint_resolved(url, "OAuth protected resource metadata").await?;
        }
        let prm = manager
            .discover_protected_resource_metadata(metadata_url.as_deref())
            .await
            .map_err(|error| format!("OAuth protected resource discovery failed: {error}"))?;
        validate_prm_resource(resource, &prm)?;
        prm.authorization_servers
    };
    let mut last_error = String::from("protected resource metadata lists no authorization servers");
    for issuer in candidates {
        let candidate = async {
            let issuer_url = validate_issuer(&issuer)?;
            validate_oauth_endpoint_resolved(&issuer, "OAuth issuer").await?;
            let meta = manager
                .discover_metadata(Some(&issuer))
                .await
                .map_err(|error| format!("OAuth metadata discovery failed: {error}"))?;
            validate_as_metadata_resolved(&issuer, &meta, true).await?;
            let iss_supported = fetch_iss_parameter_supported(http_client, &meta).await?;
            let client = registration.select(&meta, iss_supported)?;
            if client.is_none() {
                let endpoint = meta
                    .registration_endpoint
                    .as_deref()
                    .ok_or("issuer does not support the requested client registration")?;
                let url = validate_oauth_endpoint_resolved(endpoint, "OAuth registration endpoint")
                    .await?;
                if url.origin() != issuer_url.origin() {
                    return Err("OAuth registration_endpoint must share the same origin as the authorization server issuer".to_owned());
                }
            }
            Ok((meta, iss_supported, client))
        };
        match candidate.await {
            Ok(selected) => return Ok(selected),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

// The SDK omits the RFC 9207 extension and exposes no raw discovery response.
// Only trust a document matching the complete metadata selected by the manager.
#[derive(Deserialize)]
struct LoginMetadata {
    #[serde(flatten)]
    metadata: AuthorizationMetadata,
    #[serde(default)]
    authorization_response_iss_parameter_supported: bool,
}

pub(super) async fn fetch_iss_parameter_supported(
    http_client: &reqwest::Client,
    selected: &AuthorizationMetadata,
) -> Result<bool, String> {
    let issuer_url = validate_issuer(&selected.issuer)?;
    let origin = issuer_url.origin().ascii_serialization();
    let path = issuer_url.path().trim_end_matches('/');
    let candidates = if path.is_empty() {
        vec![
            format!("{origin}/.well-known/oauth-authorization-server"),
            format!("{origin}/.well-known/openid-configuration"),
        ]
    } else {
        vec![
            format!("{origin}/.well-known/oauth-authorization-server{path}"),
            format!("{origin}/.well-known/openid-configuration{path}"),
            format!("{origin}{path}/.well-known/openid-configuration"),
        ]
    };
    for url in candidates {
        let Ok(resp) = http_client
            .get(&url)
            .header("accept", "application/json")
            .send()
            .await
        else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(document) = resp.json::<LoginMetadata>().await else {
            continue;
        };
        if &document.metadata == selected {
            return Ok(document.authorization_response_iss_parameter_supported);
        }
    }
    Err("OAuth metadata changed while verifying issuer callback support".into())
}

// Match the SDK's default BackendOptions header sources: environment variables
// and the explicit credential map (empty in Kit). Do not reinterpret valueRef as
// permission to read an arbitrary file or environment variable.
pub(super) fn probe_headers(backend: &Backend) -> Result<reqwest::header::HeaderMap, String> {
    use agenthooksprotocol::HttpHeaderValue;
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    let mut result = HeaderMap::new();
    let BackendTransport::Http(http) = &backend.transport else {
        return Err("expected HTTP hook".into());
    };
    if let Presence::Present(headers) = &http.headers {
        for (name, configured) in &headers.0 {
            if name.eq_ignore_ascii_case("authorization") {
                continue;
            }
            let name =
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| "invalid HTTP header name")?;
            let value = match configured.as_ref() {
                HttpHeaderValue::String(literal) => literal.clone(),
                HttpHeaderValue::HttpHeaderSource(source) => {
                    match (&source.value_env, &source.value_ref) {
                        (Presence::Present(key), Presence::Missing)
                            if oauth::machine::is_env_var_name(key) =>
                        {
                            std::env::var(key).map_err(|_| "HTTP header source unavailable")?
                        }
                        _ => return Err("HTTP header source unavailable".into()),
                    }
                }
            };
            let mut value =
                HeaderValue::from_str(&value).map_err(|_| "invalid HTTP header value")?;
            value.set_sensitive(true);
            result.insert(name, value);
        }
    }
    Ok(result)
}

/// Probes an AHP HTTP hook endpoint using the AHP `hooks/configuration` JSON-RPC
/// POST request with `params.protocolVersion` and the hook's configured non-auth
/// headers, inspecting all `WWW-Authenticate` header values in field order.
async fn probe_www_authenticate(
    url: &str,
    backend: &Backend,
    http_client: &reqwest::Client,
) -> Result<Option<String>, String> {
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":"configuration-probe","method":"hooks/configuration","params":{{"protocolVersion":"{}"}}}}"#,
        agenthooksprotocol::PROTOCOL_VERSION
    );
    let response = http_client
        .post(url)
        .header("content-type", "application/json")
        .headers(probe_headers(backend)?)
        .body(body)
        .send()
        .await;
    let Ok(response) = response else {
        return Ok(None);
    };
    if response.status().as_u16() != 401 {
        return Ok(None);
    }
    extract_bearer_resource_metadata_url(
        response
            .headers()
            .get_all("www-authenticate")
            .iter()
            .filter_map(|v| v.to_str().ok()),
    )
}

/// The SDK challenge parser is private. Treat combined challenges and separate
/// fields alike: a realm without metadata does not change the discovery URL.
pub(super) fn extract_bearer_resource_metadata_url<'a>(
    headers: impl IntoIterator<Item = &'a str>,
) -> Result<Option<String>, String> {
    let mut selected = None;
    for header in headers {
        if header
            .bytes()
            .any(|b| (b < 0x20 && b != b'\t') || b == 0x7f)
        {
            continue;
        }
        for part in split_www_authenticate_challenges(header) {
            let Some((scheme, rest)) = part.trim().split_at_checked(6) else {
                continue;
            };
            if !scheme.eq_ignore_ascii_case("bearer") || !rest.starts_with([' ', '\t']) {
                continue;
            }
            if let Some(url) = extract_param_value(rest, "resource_metadata") {
                if selected.as_ref().is_some_and(|prior| prior != &url) {
                    return Err("conflicting Bearer resource_metadata URLs".into());
                }
                selected = Some(url);
            }
        }
    }
    Ok(selected)
}

fn split_www_authenticate_challenges(header: &str) -> Vec<&str> {
    let mut challenges = Vec::new();
    let mut start = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (i, byte) in header.bytes().enumerate() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            b',' if !quoted => {
                // A comma before another name=value continues this challenge.
                let next = header[i + 1..].trim_start();
                let end = next.find([' ', '\t', '=', ',']).unwrap_or(next.len());
                if end > 0 && !next[end..].trim_start().starts_with('=') {
                    challenges.push(&header[start..i]);
                    start = i + 1;
                }
            }
            _ => {}
        }
    }
    if start < header.len() {
        challenges.push(&header[start..]);
    }
    challenges
}

fn extract_param_value(params: &str, name: &str) -> Option<String> {
    let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
    let mut seen = HashSet::new();
    let mut found = None;
    let mut rest = params.trim_start();
    while !rest.is_empty() {
        let key_end = rest.find(['=', ',', ' ', '\t']).unwrap_or(rest.len());
        let key = &rest[..key_end];
        rest = rest[key_end..].trim_start();
        if key.is_empty() || !key.bytes().all(token) || !seen.insert(key.to_ascii_lowercase()) {
            return None;
        }
        rest = rest.strip_prefix('=')?.trim_start();
        let (value, after) = if let Some(quoted) = rest.strip_prefix('"') {
            let mut val = String::new();
            let mut escaped = false;
            let mut end_idx = None;
            for (idx, ch) in quoted.char_indices() {
                if escaped {
                    val.push(ch);
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    end_idx = Some(idx + 1);
                    break;
                } else {
                    val.push(ch);
                }
            }
            (val, &quoted[end_idx?..])
        } else {
            let val_end = rest.find([',', ' ', '\t']).unwrap_or(rest.len());
            if val_end == 0 || !rest[..val_end].bytes().all(token) {
                return None;
            }
            (rest[..val_end].to_owned(), &rest[val_end..])
        };
        if key.eq_ignore_ascii_case("scope")
            && value
                .split(' ')
                .any(|scope| validate_scope_token(scope).is_err())
        {
            return None;
        }
        if key.eq_ignore_ascii_case(name) && !value.is_empty() {
            found = Some(value);
        }
        rest = after.trim_start();
        if !rest.is_empty() {
            rest = rest.strip_prefix(',')?.trim_start();
            if rest.is_empty() {
                return None;
            }
        }
    }
    found
}
