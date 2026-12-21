//! Adapter between rmcp's store callbacks and Kit's shared login leases.
use crate::{credentials::CredentialStorage, oauth};
use async_trait::async_trait;
use rmcp::transport::auth::{AuthError, CredentialStore, StoredCredentials};

pub(super) use oauth::{Claim, Intent};
pub(crate) type Authority = oauth::Authority<StoredCredentials>;
pub(crate) type Lease = oauth::Lease<StoredCredentials>;
pub(super) type BrowserClaim = oauth::BrowserClaim<StoredCredentials>;

impl oauth::Grant for StoredCredentials {
    const NAMESPACE: &'static str = "mcp-oauth";

    fn granted_scopes(&self) -> &[String] {
        &self.granted_scopes
    }
}

#[async_trait]
impl CredentialStore for Lease {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        self.load_grant().await.map_err(AuthError::InternalError)
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        if self
            .rotate(credentials, None)
            .await
            .map_err(AuthError::InternalError)?
        {
            Ok(())
        } else {
            Err(AuthError::AuthorizationRequired)
        }
    }

    async fn clear(&self) -> Result<(), AuthError> {
        self.retire().await.map_err(AuthError::InternalError)
    }
}

pub(crate) async fn with_refresh_lock<T>(
    storage: &CredentialStorage,
    future: impl Future<Output = Result<T, AuthError>>,
) -> Result<T, AuthError> {
    oauth::refresh_scope(storage)
        .await
        .map_err(AuthError::InternalError)?
        .scope(future)
        .await
}
