//! Checks the interactive login generation before rmcp dispatches an HTTP request.

use std::{
    collections::HashMap,
    fmt, io,
    sync::{Arc, Mutex},
};

use agentkit_mcp::{
    ClientJsonRpcMessage, McpHttpClient, McpSseStream, StreamableHttpTransportConfig,
};
use async_trait::async_trait;
use reqwest::{
    StatusCode,
    header::{HeaderName, HeaderValue},
    redirect::Policy,
};
use rmcp::transport::streamable_http_client::{
    InsufficientScopeError, StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
};

use super::credentials::{Authority, Lease};
use super::{McpError, MetadataMap, connect_auth_request};
use tokio::sync::broadcast;

// agentkit-mcp 0.13 flattens HTTP challenges during catalog listing into
// Transport errors. Subscribe only for the duration of a connection attempt.
#[derive(Clone)]
pub(super) struct Challenges(broadcast::Sender<MetadataMap>);

impl Challenges {
    pub(super) fn listen(&self) -> broadcast::Receiver<MetadataMap> {
        self.0.subscribe()
    }
}

pub(super) fn discovery_error(
    server: &str,
    error: McpError,
    receiver: Option<&mut broadcast::Receiver<MetadataMap>>,
) -> McpError {
    if matches!(error, McpError::Transport(_))
        && let Some(challenge) = receiver.and_then(|rx| rx.try_recv().ok())
    {
        let mut request = connect_auth_request(server);
        request.challenge = challenge;
        return McpError::AuthRequired(Box::new(request));
    }
    error
}

const PREFIX: &str = "kit-login:";
type Error = StreamableHttpError<reqwest::Error>;

#[derive(Debug)]
pub(super) struct StaleLogin;

impl fmt::Display for StaleLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MCP login is no longer current; rediscover the MCP server")
    }
}

impl std::error::Error for StaleLogin {}

// The SDK snapshots a bearer per connection. Carry the generation in that
// snapshot instead of reading it from mutable connection state at send time.
// Only this module unwraps the snapshot into a wire bearer.
pub(super) fn bearer(lease: Option<&Lease>, token: String) -> String {
    match lease {
        Some(lease) => format!("{PREFIX}{}:{token}", lease.generation()),
        None => token,
    }
}

fn shared_http_client() -> Result<reqwest::Client, Error> {
    static CLIENT: Mutex<Option<reqwest::Client>> = Mutex::new(None);
    {
        let guard = match CLIENT.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(client) = guard.as_ref() {
            return Ok(client.clone());
        }
    }
    let built = reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .redirect(rmcp_redirects())
        .build()
        .map_err(|error| {
            Error::Io(io::Error::other(format!(
                "could not build the MCP HTTP client: {error}"
            )))
        })?;
    let mut guard = match CLIENT.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    Ok(guard.get_or_insert(built).clone())
}

pub(super) fn install(
    config: &mut StreamableHttpTransportConfig,
    authority: Authority,
) -> Result<Challenges, String> {
    let challenges = Challenges(broadcast::channel(4).0);
    config.http_client = Some(Arc::new(Client {
        authority,
        challenges: challenges.clone(),
    }));
    Ok(challenges)
}

// Match rmcp 3.9.0's default reqwest client. A custom transport otherwise
// inherits reqwest redirects, which can rewrite a POST or send custom headers
// to a different origin.
fn rmcp_redirects() -> Policy {
    const MAX_REDIRECTS: usize = 10;
    Policy::custom(|attempt| {
        let preserves_body = matches!(
            attempt.status(),
            StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT
        );
        let same_origin = attempt
            .previous()
            .first()
            .is_some_and(|url| url.origin() == attempt.url().origin());
        if !preserves_body || !same_origin {
            attempt.stop()
        } else if attempt.previous().len() > MAX_REDIRECTS {
            attempt.error(format!("exceeded {MAX_REDIRECTS} redirects"))
        } else {
            tracing::debug!(
                status = %attempt.status(),
                from = attempt.previous().last().map(|url| url.path()).unwrap_or_default(),
                to = attempt.url().path(),
                "following same-origin redirect"
            );
            attempt.follow()
        }
    })
}

struct Client {
    challenges: Challenges,
    authority: Authority,
}

impl Client {
    async fn admit(&self, auth_header: Option<String>) -> Result<Option<String>, Error> {
        let Some(header) = auth_header else {
            return Ok(None);
        };
        let denied = || Error::Io(io::Error::new(io::ErrorKind::PermissionDenied, StaleLogin));
        let (generation, token) = header
            .strip_prefix(PREFIX)
            .and_then(|tagged| tagged.split_once(':'))
            .filter(|(generation, token)| !generation.is_empty() && !token.is_empty())
            .ok_or_else(denied)?;
        match self.authority.snapshot().await {
            Ok(Some(lease)) if lease.generation() == generation => Ok(Some(token.to_owned())),
            Ok(_) => Err(denied()),
            Err(_) => Err(Error::Io(io::Error::other(
                "could not check the current MCP login in credential storage",
            ))),
        }
    }
}

#[async_trait]
impl McpHttpClient for Client {
    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, Error> {
        let http = shared_http_client()?;
        let bearer = self.admit(auth_header).await?;
        let result = http
            .post_message(uri, message, session_id, bearer, custom_headers)
            .await;
        if let Err(error) = &result {
            let mut challenge = MetadataMap::new();
            let header = match error {
                Error::AuthRequired(error) => &error.www_authenticate_header,
                Error::InsufficientScope(error) => {
                    challenge.insert("insufficient_scope".into(), true.into());
                    if let Some(scope) = &error.required_scope {
                        challenge.insert("required_scope".into(), scope.clone().into());
                    }
                    &error.www_authenticate_header
                }
                _ => return result,
            };
            challenge.insert("www_authenticate".into(), header.clone().into());
            let _ = self.challenges.0.send(challenge);
        }
        result
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), Error> {
        let http = shared_http_client()?;
        let bearer = self.admit(auth_header).await?;
        http.delete_session(uri, session_id, bearer, custom_headers)
            .await
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<McpSseStream, Error> {
        let http = shared_http_client()?;
        let bearer = self.admit(auth_header).await.map_err(|error| match error {
            // rmcp retries I/O failures on SSE reconnect. Its scope error is
            // terminal and carries no upgrade scope, so this login is never retried.
            Error::Io(ref cause)
                if cause
                    .get_ref()
                    .is_some_and(|cause| cause.is::<StaleLogin>()) =>
            {
                Error::InsufficientScope(InsufficientScopeError::new(StaleLogin.to_string(), None))
            }
            error => error,
        })?;
        http.get_stream(uri, session_id, last_event_id, bearer, custom_headers)
            .await
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::{credentials::CredentialStorage, tools::mcp::credentials::Claim};
    use axum::{Router, extract::Request, response::IntoResponse};
    use futures_util::StreamExt;
    use rmcp::transport::auth::StoredCredentials;
    use serde_json::json;
    use tokio::net::TcpListener;

    async fn complete_login(authority: &Authority, token: &str) -> Lease {
        let Claim::Owned(claim) = authority
            .claim(crate::tools::mcp::credentials::Intent::Replace)
            .await
            .unwrap()
        else {
            panic!("expected to own the login claim");
        };
        claim
            .commit(StoredCredentials::new(
                "client".into(),
                Some(
                    serde_json::from_value(json!({
                        "access_token": token,
                        "token_type": "Bearer"
                    }))
                    .unwrap(),
                ),
                vec![],
                None,
            ))
            .await
            .unwrap();
        claim.lease.clone()
    }

    #[tokio::test]
    async fn transport_admits_only_the_current_login_for_post_sse_and_delete() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().to_owned());
        let authority = Authority::new(&storage, "interactive".into(), None);
        let first = complete_login(&authority, "access:one").await;
        let snapshot = Some(bearer(Some(&first), "access:one".into()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri: Arc<str> = format!("http://{}", listener.local_addr().unwrap()).into();
        let app = Router::new().fallback(|request: Request| async move {
            let headers = request.headers();
            assert_eq!(headers["x-tenant"], "a");
            if request.uri().path() == "/anonymous" {
                assert!(!headers.contains_key("authorization"));
                return StatusCode::ACCEPTED.into_response();
            }
            assert_eq!(headers["authorization"], "Bearer access:one");
            assert_eq!(headers["mcp-session-id"], "session");
            match *request.method() {
                reqwest::Method::GET => {
                    assert_eq!(headers["last-event-id"], "previous");
                    (
                        [("content-type", "text/event-stream")],
                        "id: next\ndata: {}\n\n",
                    )
                        .into_response()
                }
                reqwest::Method::POST | reqwest::Method::DELETE => {
                    StatusCode::ACCEPTED.into_response()
                }
                _ => panic!("unexpected MCP HTTP method"),
            }
        });
        let peer = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut config = StreamableHttpTransportConfig::new(uri.as_ref());
        install(&mut config, authority.clone()).unwrap();
        let client = config.http_client.unwrap();
        let headers = HashMap::from([(
            HeaderName::from_static("x-tenant"),
            HeaderValue::from_static("a"),
        )]);
        let session: Arc<str> = "session".into();
        let message =
            || serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"ping"})).unwrap();
        assert!(
            client
                .post_message(
                    format!("{uri}/anonymous").into(),
                    message(),
                    None,
                    None,
                    headers.clone()
                )
                .await
                .is_ok()
        );
        // Issuer refresh holds this store-wide lock over network I/O.
        // Admission must still reach the MCP server while the lock is held.
        let refresh = storage.lock_refresh().await.unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            client.post_message(
                uri.clone(),
                message(),
                Some(session.clone()),
                snapshot.clone(),
                headers.clone(),
            ),
        )
        .await
        .expect("admission must not wait for issuer refresh")
        .unwrap();
        drop(refresh);
        let mut stream = client
            .get_stream(
                uri.clone(),
                Some(session.clone()),
                Some("previous".into()),
                snapshot.clone(),
                headers.clone(),
            )
            .await
            .unwrap();
        assert_eq!(
            stream.next().await.unwrap().unwrap().id.as_deref(),
            Some("next")
        );
        client
            .delete_session(
                uri.clone(),
                session.clone(),
                snapshot.clone(),
                headers.clone(),
            )
            .await
            .unwrap();

        // A distinct owner changes durable state under the already installed client.
        let other = Authority::new(&storage, "interactive".into(), None);
        other.clear().await.unwrap();
        let assert_denied = |error: Error| assert!(error.to_string().contains("rediscover"));
        assert_denied(
            client
                .post_message(
                    uri.clone(),
                    message(),
                    None,
                    snapshot.clone(),
                    headers.clone(),
                )
                .await
                .err()
                .unwrap(),
        );
        complete_login(&other, "access:two").await;
        let resume = client
            .get_stream(
                uri.clone(),
                Some(session.clone()),
                Some("previous".into()),
                snapshot.clone(),
                headers.clone(),
            )
            .await;
        assert!(matches!(resume, Err(Error::InsufficientScope(error))
            if error.www_authenticate_header == StaleLogin.to_string()
                && error.required_scope.is_none()));
        assert_denied(
            client
                .delete_session(uri.clone(), session, snapshot, headers.clone())
                .await
                .unwrap_err(),
        );
        assert_denied(
            client
                .post_message(uri, message(), None, Some("access:two".into()), headers)
                .await
                .err()
                .unwrap(),
        );
        peer.abort();
    }
}
