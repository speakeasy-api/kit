//! Hook registration, CLI status and interactive browser sign-in.
use super::{
    KitCredentialStore, StoredHookGrant, canonical_destination, clear_indexed_hook_identities,
    confidential_method, credential_identity,
    discovery::{
        LoginRegistration, build_manager, default_oauth_http_client, discover_login_as_metadata,
        validate_oauth_endpoint_resolved, validate_scope_token,
    },
};
use crate::{
    ahp::{load_registration, owner_key},
    credentials::CredentialStorage,
    oauth::{
        self, FLOW_TIMEOUT,
        browser::{self, Loopback, respond},
        machine::resolve_secret_ref,
        new_generation,
    },
};
use agenthooksprotocol::{
    Authentication, AuthenticationOauth, AuthenticationOauthFlow, Backend, BackendTransport,
    Presence, Registration,
    adapters::registered::AuthPurpose,
    auth::{AuthorizationManager, ClientMetadata, StoredCredentials},
};
use std::{
    collections::{BTreeSet, HashSet},
    future::Future,
    path::Path,
};
use tokio::time::{Instant, timeout_at};

/// Formats a URL as a safe origin-only label (omitting path, query, userinfo,
/// and fragment) for CLI status/list/login output.
pub(super) fn safe_endpoint_label(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(parsed) => parsed.origin().ascii_serialization(),
        Err(_) => "<invalid-url>".into(),
    }
}

/// Resolves effective scopes for interactive login, preserving the distinction
/// between an omitted preset (`None`) and an explicit empty preset (`Some(&[])`).
pub(super) fn resolve_effective_scopes(
    configured_preset: Option<&[String]>,
    cli_scopes: &[String],
) -> Result<Vec<String>, String> {
    for scope in cli_scopes {
        validate_scope_token(scope)?;
    }
    if let Some(preset) = configured_preset {
        let mut preset_set = BTreeSet::new();
        for scope in preset {
            validate_scope_token(scope)?;
            if !preset_set.insert(scope.as_str()) {
                return Err("duplicate scope in configured OAuth scope preset".into());
            }
        }
        if !cli_scopes.is_empty() {
            let cli_set: BTreeSet<&str> = cli_scopes.iter().map(String::as_str).collect();
            if preset_set != cli_set {
                return Err(
                    "CLI `--scope` values do not match the configured OAuth scope preset in `hooks.json`"
                        .into(),
                );
            }
        }
        return Ok(preset.to_vec());
    }
    Ok(cli_scopes.to_vec())
}

/// Returns the set of backend IDs in `registration` that support interactive
/// `kit hooks login` (PKCE or unbound HTTP hooks without explicit Authorization headers).
pub(crate) fn interactive_login_backend_ids(registration: &Registration) -> HashSet<String> {
    registration
        .hooks
        .iter()
        .filter(|backend| matches!(describe_backend(backend), HookAuth::Interactive(_)))
        .map(|backend| backend.id.to_string())
        .collect()
}

/// Checks whether `backend` declares an interactive `authorization_code_pkce`
/// upload authentication binding in any subscription.
pub(crate) fn has_unsupported_interactive_upload_binding(backend: &Backend) -> bool {
    use agenthooksprotocol::generated::BackendSubscriptionsItem as Subscription;
    let Presence::Present(subscriptions) = &backend.subscriptions else {
        return false;
    };
    subscriptions.iter().any(|subscription| {
        let upload = match subscription {
            Subscription::Intercept(sub) => &sub.upload,
            Subscription::Observe(sub) => &sub.upload,
            Subscription::Unknown(raw) => {
                let auth = &raw["upload"]["auth"];
                return auth["type"] == "oauth" && auth["flow"] == "authorization_code_pkce";
            }
        };
        if let Presence::Present(upload) = upload
            && let Presence::Present(auth) = &upload.auth
            && let Authentication::Oauth(oauth) = auth.as_ref()
        {
            return oauth.flow == AuthenticationOauthFlow::AuthorizationCodePkce;
        }
        false
    })
}

/// Emits an actionable admission diagnostic for any backend configuring an
/// unsupported interactive PKCE upload binding.
pub(crate) fn warn_unsupported_interactive_upload_bindings(registration: &Registration) {
    for backend in &registration.hooks {
        if has_unsupported_interactive_upload_binding(backend) {
            let msg = format!(
                "agent hook `{}` configures an interactive `authorization_code_pkce` upload binding, which is unsupported by `kit hooks login`; configure `client_credentials` or `bearer` for upload bindings instead",
                backend.id.as_str()
            );
            tracing::warn!(backend_id = %backend.id.as_str(), "{msg}");
            eprintln!("kit: {msg}");
        }
    }
}

/// Options for interactive `kit hooks login <hook-id>`.
#[derive(Clone, Debug, Default)]
pub struct HookLoginOptions {
    pub client_id: Option<String>,
    pub client_metadata_url: Option<String>,
    pub dynamic_registration: bool,
    pub scopes: Vec<String>,
    pub token_auth_method: Option<String>,
    pub no_browser: bool,
}

impl HookLoginOptions {
    fn validate(&self) -> Result<(), String> {
        browser::validate_registration(
            self.dynamic_registration,
            self.client_id.as_deref(),
            self.client_metadata_url.as_deref(),
        )?;
        if let Some(url) = self.client_metadata_url.as_deref() {
            browser::validate_cimd_url(url)?;
        }
        if let Some(method) = self.token_auth_method.as_deref()
            && !super::CONFIDENTIAL_METHODS.contains(&method)
        {
            return Err(format!(
                "unsupported `--token-auth-method` `{method}`; use `client_secret_basic` or `client_secret_post`"
            ));
        }
        Ok(())
    }
}

enum HookAuth<'a> {
    Stdio,
    ExplicitHeader,
    Bearer,
    Machine {
        url: &'a str,
        oauth: &'a AuthenticationOauth,
    },
    Interactive(InteractiveHook<'a>),
    Unknown,
}

// CLI commands must also recognize invalid configurations for status and
// logout. Keep the typed registration until a command needs a destination.
struct InteractiveHook<'a> {
    url: &'a str,
    oauth: Option<&'a AuthenticationOauth>,
}

impl InteractiveHook<'_> {
    fn scopes(&self) -> Option<&[String]> {
        match &self.oauth?.scopes {
            Presence::Present(scopes) => Some(scopes),
            Presence::Missing => None,
        }
    }

    fn resource<'a>(&'a self, destination: &'a str) -> &'a str {
        self.oauth
            .map_or(destination, |oauth| oauth.resource.as_str())
    }

    fn resolve(&self, id: &str) -> Result<(String, String), String> {
        let destination = canonical_destination(self.url)?;
        let identity = credential_identity(
            id,
            AuthPurpose::Event,
            &destination,
            self.resource(&destination),
            self.oauth.map(|oauth| oauth.issuer.as_str()),
            self.oauth.map(|oauth| oauth.client_id.as_str()),
            self.scopes(),
        )?;
        Ok((destination, identity))
    }
}

fn describe_backend(backend: &Backend) -> HookAuth<'_> {
    let http = match &backend.transport {
        BackendTransport::Http(http) => http,
        BackendTransport::Stdio(_) => return HookAuth::Stdio,
        BackendTransport::Unknown(_) => return HookAuth::Unknown,
    };
    if let Presence::Present(headers) = &http.headers
        && headers
            .0
            .keys()
            .any(|name| name.eq_ignore_ascii_case("authorization"))
    {
        return HookAuth::ExplicitHeader;
    }
    let url = http.url.as_str();
    let oauth = match &backend.authentication {
        Presence::Missing => None,
        Presence::Present(auth) => match &**auth {
            Authentication::Bearer(_) => return HookAuth::Bearer,
            Authentication::Oauth(oauth) => match oauth.flow {
                AuthenticationOauthFlow::ClientCredentials => {
                    return HookAuth::Machine { url, oauth };
                }
                AuthenticationOauthFlow::AuthorizationCodePkce => Some(oauth),
                AuthenticationOauthFlow::Unknown(_) => return HookAuth::Unknown,
            },
        },
    };
    HookAuth::Interactive(InteractiveHook { url, oauth })
}

fn find_backend<'a>(registration: &'a Registration, hook_id: &str) -> Result<&'a Backend, String> {
    registration
        .hooks
        .iter()
        .find(|backend| backend.id.as_str() == hook_id)
        .map(Box::as_ref)
        .ok_or_else(|| format!("unknown hook backend `{hook_id}`"))
}

fn format_expiry(expires_at: Option<u64>) -> String {
    let Some(exp) = expires_at else {
        return "unknown expiry".into();
    };
    match exp.saturating_sub(oauth::machine::now()) {
        0 => "expired".into(),
        remaining @ 3600.. => {
            format!(
                "valid ({}h {}m remaining)",
                remaining / 3600,
                (remaining % 3600) / 60
            )
        }
        remaining @ 60.. => format!("valid ({}m remaining)", remaining / 60),
        remaining => format!("valid ({remaining}s remaining)"),
    }
}

/// Lists all configured hook backends and their authentication status.
pub async fn list_hooks(root: &Path, storage: &CredentialStorage) -> Result<String, String> {
    hook_status(root, None, storage).await
}

/// Shows authentication status for one or all configured hook backends.
pub async fn hook_status(
    root: &Path,
    hook_id: Option<&str>,
    storage: &CredentialStorage,
) -> Result<String, String> {
    let Some((registration, owners)) = load_registration(root) else {
        return match hook_id {
            Some(id) => Err(format!("no hooks configured; unknown hook backend `{id}`")),
            None => Ok("No agent hooks configured.\n".into()),
        };
    };

    let backends: Vec<&Backend> = match hook_id {
        Some(id) => vec![find_backend(&registration, id)?],
        None => registration.hooks.iter().map(Box::as_ref).collect(),
    };
    if backends.is_empty() {
        return Ok("No agent hooks configured.\n".into());
    }
    let mut lines = Vec::new();
    for backend in backends {
        let id = backend.id.as_str();
        let status = match describe_backend(backend) {
            HookAuth::Stdio => "stdio (no HTTP authentication)".into(),
            HookAuth::ExplicitHeader => "http (explicit Authorization header)".into(),
            HookAuth::Bearer => "http (static bearer)".into(),
            HookAuth::Unknown => "unsupported transport or authentication".into(),
            HookAuth::Machine { url, oauth } => format!(
                "http (oauth client_credentials, issuer={}, client_id={}, endpoint={})",
                safe_endpoint_label(&oauth.issuer),
                oauth.client_id,
                safe_endpoint_label(url)
            ),
            HookAuth::Interactive(hook) => {
                let identity = match hook.resolve(id) {
                    Ok((_, identity)) => identity,
                    Err(error) if hook_id.is_some() => return Err(error),
                    Err(error) => {
                        lines.push(format!("{id}: http (invalid destination URL: {error})"));
                        continue;
                    }
                };
                let store = KitCredentialStore::for_hook(storage, owners.key(id), &identity);
                let mode = if hook.oauth.is_some() {
                    "oauth authorization_code_pkce"
                } else {
                    "http (unbound / discoverable oauth)"
                };
                let endpoint = safe_endpoint_label(hook.url);
                let status = match store.load_grant().await {
                    Ok(Some(grant)) => {
                        let creds = grant.credentials;
                        let status = if creds.has_valid_token() {
                            format_expiry(creds.expires_at)
                        } else if creds.refresh_token.is_some() {
                            "expired (refresh token stored)".into()
                        } else {
                            "expired (re-login required)".into()
                        };
                        let issuer = creds
                            .issuer
                            .as_deref()
                            .or_else(|| hook.oauth.map(|oauth| oauth.issuer.as_str()))
                            .map(safe_endpoint_label)
                            .unwrap_or_else(|| "unknown".into());
                        let scopes = creds
                            .scope
                            .filter(|s| !s.is_empty())
                            .map(|s| format!(", scopes={s}"))
                            .unwrap_or_default();
                        format!(
                            "signed in ({status}, issuer={issuer}, endpoint={endpoint}{scopes})"
                        )
                    }
                    Ok(None) => format!("not signed in (endpoint={endpoint})"),
                    Err(error) if hook_id.is_some() => return Err(error.to_string()),
                    Err(error) => {
                        lines.push(format!(
                            "{id}: {mode} — credential store error ({error}, endpoint={endpoint})"
                        ));
                        continue;
                    }
                };
                let upload_note = if has_unsupported_interactive_upload_binding(backend) {
                    " [warning: interactive PKCE upload binding unsupported; use client_credentials or bearer]"
                } else {
                    ""
                };
                format!("{mode} — {status}{upload_note}")
            }
        };
        lines.push(format!("{id}: {status}"));
    }
    Ok(format!("{}\n", lines.join("\n")))
}

/// Clears stored interactive OAuth credentials for `hook_id`, including any
/// retired grants recorded for `hook_id` after binding or registration changes.
pub async fn hook_logout(
    root: &Path,
    hook_id: &str,
    storage: &CredentialStorage,
) -> Result<String, String> {
    let mut non_interactive = false;
    let mut owner = owner_key(root, hook_id);
    let current_identity = if let Some((registration, owners)) = load_registration(root)
        && let Ok(backend) = find_backend(&registration, hook_id)
    {
        owner = owners.key(hook_id).to_owned();
        match describe_backend(backend) {
            HookAuth::Interactive(hook) => hook.resolve(hook_id).ok().map(|(_, identity)| identity),
            _ => {
                non_interactive = true;
                None
            }
        }
    } else {
        None
    };

    let existed = clear_indexed_hook_identities(storage, &owner, current_identity.as_deref())
        .await
        .map_err(|error| error.to_string())?;
    if existed {
        Ok(format!("Cleared OAuth credentials for hook `{hook_id}`.\n"))
    } else if non_interactive {
        Err(format!(
            "hook `{hook_id}` does not use interactive OAuth credentials"
        ))
    } else {
        Ok(format!(
            "No stored OAuth credentials found for hook `{hook_id}`.\n"
        ))
    }
}

/// Performs interactive Authorization Code + PKCE S256 login for `hook_id`.
pub async fn hook_login(
    root: &Path,
    hook_id: &str,
    storage: &CredentialStorage,
    options: HookLoginOptions,
) -> Result<String, String> {
    let no_browser = options.no_browser;
    hook_login_with_handler(
        root,
        hook_id,
        storage,
        options,
        None,
        move |auth_url| async move {
            println!("Authorize hook `{hook_id}` by visiting:\n  {auth_url}");
            if !no_browser {
                let _ = tokio::task::spawn_blocking(move || {
                    crate::provider::openai_auth::open_browser_bounded(&auth_url);
                })
                .await;
            }
            Ok(())
        },
    )
    .await
}

pub(super) async fn hook_login_with_handler<F, Fut>(
    root: &Path,
    hook_id: &str,
    storage: &CredentialStorage,
    options: HookLoginOptions,
    http_client: Option<reqwest::Client>,
    on_authorize_url: F,
) -> Result<String, String>
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    options.validate()?;
    let deadline = Instant::now() + FLOW_TIMEOUT;

    let (registration, owners) = load_registration(root)
        .ok_or_else(|| format!("no hooks configured; unknown hook backend `{hook_id}`"))?;
    let backend = find_backend(&registration, hook_id)?;

    let hook = match describe_backend(backend) {
        HookAuth::Interactive(hook) => hook,
        other => {
            let reason = match other {
                HookAuth::Machine { .. } => {
                    "client_credentials flow and authenticates automatically"
                }
                HookAuth::Bearer => "static bearer authentication",
                HookAuth::ExplicitHeader => "an explicit Authorization header",
                HookAuth::Stdio => "stdio transport",
                _ => "an unsupported transport or authentication flow",
            };
            return Err(format!(
                "hook `{hook_id}` uses {reason} and does not support interactive OAuth login"
            ));
        }
    };
    let (canonical_dest, identity) = hook.resolve(hook_id)?;
    let resource = hook.resource(&canonical_dest);
    let configured_issuer = hook.oauth.map(|oauth| oauth.issuer.as_str());
    let configured_client_id = hook.oauth.map(|oauth| oauth.client_id.as_str());
    validate_oauth_endpoint_resolved(&canonical_dest, "hook destination").await?;

    // Resolve and validate scopes before discovery/consent.
    let effective_scopes = resolve_effective_scopes(hook.scopes(), &options.scopes)?;

    // Resolve confidential PKCE client secret before browser consent so local
    // credential errors fail fast.
    let resolved_secret = match hook.oauth.map(|oauth| &oauth.client_secret_ref) {
        Some(Presence::Present(reference)) => Some(resolve_secret_ref(reference).await?),
        _ => None,
    };
    let store = KitCredentialStore::for_hook(storage, owners.key(hook_id), &identity);

    let claim = store.claim().await?;
    let login = async {
        let effective_http = match http_client {
            Some(client) => client,
            None => default_oauth_http_client().map_err(|error| error.to_string())?,
        };

        // The SDK's default in-memory store isolates this attempt until commit.
        let manager = build_manager(&canonical_dest, resource, Some(&effective_http))
            .map_err(|error| format!("OAuth setup failed: {error}"))?;

        let explicit_client_id = configured_client_id.or(options.client_id.as_deref());
        let registration = LoginRegistration {
            explicit_client_id,
            options: &options,
            pinned: configured_issuer.is_some(),
        };
        let (as_metadata, registration_client_id) = timeout_at(
            deadline,
            discover_login_as_metadata(
                &manager,
                &canonical_dest,
                resource,
                configured_issuer,
                backend,
                &effective_http,
                &registration,
            ),
        )
        .await
        .map_err(|_| "OAuth discovery timed out".to_owned())??;

        let iss_param_supported =
            as_metadata.authorization_response_iss_parameter_supported == Some(true);

        //    - CIMD (`https://kitagent.dev/oauth/client.json`) and pre-registered clients
        //      register the fixed path `/callback` (RFC 8252 §§7.3, 8.4: only port varies).
        //    - DCR registers a per-attempt issuer-bound path `/callback/<nonce>` (RFC 9700 §4.4.2.2).
        let callback_path = if registration_client_id.is_none() {
            format!("/callback/{}", new_generation()?)
        } else {
            "/callback".to_owned()
        };
        let listener = Loopback::bind(&callback_path).await?;
        let redirect_uri = listener.redirect_uri();

        let token_auth_method = if resolved_secret.is_some() {
            confidential_method(&as_metadata, options.token_auth_method.as_deref())?
        } else {
            "none"
        };

        let client_metadata = ClientMetadata {
            client_id: registration_client_id,
            client_secret: resolved_secret.as_ref().map(|s| s.to_string()),
            client_name: Some("Kit".into()),
            redirect_uris: vec![redirect_uri.to_owned()],
            grant_types: Some(vec!["authorization_code".into(), "refresh_token".into()]),
            response_types: Some(vec!["code".into()]),
            token_endpoint_auth_method: Some(token_auth_method.to_owned()),
            scope: (!effective_scopes.is_empty()).then(|| effective_scopes.join(" ")),
            ..ClientMetadata::default()
        };

        let registration = timeout_at(deadline, manager.register_client(client_metadata))
            .await
            .map_err(|_| "OAuth client registration timed out".to_owned())?
            .map_err(|error| format!("OAuth client registration failed: {error}"))?;

        let scope_refs = effective_scopes
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let auth_url = manager
            .get_authorization_url(&scope_refs, redirect_uri)
            .await
            .map_err(|error| format!("could not create OAuth authorization URL: {error}"))?;
        validate_oauth_endpoint_resolved(&auth_url.url, "OAuth authorization URL").await?;

        on_authorize_url(auth_url.url).await?;

        // Keep the callback open until the grant is durable.
        let (mut creds, mut callback_stream) = timeout_at(
            deadline,
            wait_and_exchange(
                &listener,
                &manager,
                &auth_url.state,
                &as_metadata.issuer,
                iss_param_supported,
            ),
        )
        .await
        .map_err(|_| "OAuth callback timed out".to_owned())??;

        // Never persist a secret resolved from a local `clientSecretRef`.
        if resolved_secret.is_some() {
            creds.client_secret = None;
        }

        let persisted_auth_method = registration
            .token_endpoint_auth_method
            .filter(|method| super::CONFIDENTIAL_METHODS.contains(&method.as_str()))
            .or_else(|| {
                resolved_secret
                    .as_ref()
                    .map(|_| token_auth_method.to_owned())
            });
        let expires_at = creds.expires_at;
        let issuer_label =
            safe_endpoint_label(creds.issuer.as_deref().unwrap_or(&as_metadata.issuer));
        let grant = StoredHookGrant::new(creds, persisted_auth_method)?;
        let notification_error = match store.commit(&claim, grant).await {
            Ok(error) => error,
            Err(error) => {
                respond(
                    &mut callback_stream,
                    false,
                    Some("Check sign-in status in Kit before retrying."),
                )
                .await;
                return Err(format!("could not save OAuth credentials: {error}"));
            }
        };

        respond(&mut callback_stream, true, None).await;

        let expiry = format_expiry(expires_at);
        let restart_note = notification_error
            .map(|error| {
                format!(" {error}. Restart running Kit sessions to apply new credentials.")
            })
            .unwrap_or_default();
        Ok(format!(
            "Authenticated hook `{hook_id}` (issuer={issuer_label}, {expiry}).{restart_note}\n"
        ))
    };
    let result = login.await;
    // The CLI can shut down its runtime immediately on return. Await cleanup
    // on errors; BrowserClaim::drop remains the fallback for cancellation.
    if let Err(error) = &result
        && let Err(cleanup) = claim.abandon().await
    {
        return Err(format!("{error}; could not release OAuth login: {cleanup}"));
    }
    result
}

pub(super) enum CallbackOutcome {
    Ignore,
    Error {
        code: String,
        description: Option<String>,
    },
    Code(String),
}

pub(super) fn parse_callback_query(
    query: &str,
    expected_state: &str,
    expected_issuer: &str,
    iss_param_supported: bool,
) -> CallbackOutcome {
    let Some(callback) = browser::Callback::parse(query) else {
        return CallbackOutcome::Ignore;
    };
    // An advertised RFC 9207 issuer must match exactly. Otherwise reject an
    // unexpected issuer and rely on the issuer-bound redirect path.
    if callback.state.as_deref() != Some(expected_state)
        || callback.issuer.as_deref() != iss_param_supported.then_some(expected_issuer)
    {
        return CallbackOutcome::Ignore;
    }
    match callback.result {
        Ok(code) => CallbackOutcome::Code(code),
        Err(code) => CallbackOutcome::Error {
            code,
            description: callback.description,
        },
    }
}

async fn wait_and_exchange(
    listener: &Loopback,
    manager: &AuthorizationManager,
    expected_state: &str,
    expected_issuer: &str,
    iss_param_supported: bool,
) -> Result<(StoredCredentials, tokio::net::TcpStream), String> {
    loop {
        let (mut stream, query) = listener.accept().await?;
        match parse_callback_query(&query, expected_state, expected_issuer, iss_param_supported) {
            CallbackOutcome::Ignore => {
                respond(&mut stream, false, None).await;
                continue;
            }
            CallbackOutcome::Error { code, description } => {
                respond(&mut stream, false, description.as_deref()).await;
                return Err(match description {
                    Some(desc) => format!("OAuth authorization failed ({code}): {desc}"),
                    None => format!("OAuth authorization failed: {code}"),
                });
            }
            CallbackOutcome::Code(code) => {
                match manager.exchange_code_for_token(&code, expected_state).await {
                    Ok(creds) => {
                        return Ok((creds, stream));
                    }
                    Err(error) => {
                        respond(
                            &mut stream,
                            false,
                            Some("Check sign-in status in Kit before retrying."),
                        )
                        .await;
                        return Err(format!("OAuth token exchange failed: {error}"));
                    }
                }
            }
        }
    }
}
