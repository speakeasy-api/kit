//! Version-specific wire dispatch for parent-owned children.
//!
//! The initialize message includes both generations' identity/capability keys:
//! the selected protocol then determines response parsing and all session RPCs.
use agent_client_protocol::{
    ConnectionTo, Error, JsonRpcRequest, RawJsonRpcId, UntypedMessage, schema::ProtocolVersion,
    v2::schema as v2,
};
use agentkit_acp as v1;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

#[cfg(test)]
mod negotiation_tests;

// The SDK's stock Client builder pins v1 (and rewrites initialize), while
// Client.v2() rejects v1. These JSON-RPC roles leave protocol selection to this
// module without reinitializing a connection. An explicit v2 rejection may
// cause the caller to start a fresh process with a v1 offer. Request payloads
// still use the SDK's typed schemas.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Client;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Agent;

macro_rules! peer_role {
    ($role:ident, $peer:ident) => {
        impl agent_client_protocol::Role for $role {
            type Counterpart = $peer;
            fn role_id(&self) -> agent_client_protocol::RoleId {
                agent_client_protocol::RoleId::from_singleton(self)
            }
            fn counterpart(&self) -> $peer {
                $peer
            }
            async fn default_handle_dispatch_from(
                &self,
                message: agent_client_protocol::Dispatch,
                _connection: ConnectionTo<Self>,
            ) -> Result<agent_client_protocol::Handled<agent_client_protocol::Dispatch>, Error>
            {
                Ok(agent_client_protocol::Handled::No {
                    message,
                    retry: false,
                })
            }
        }
        impl agent_client_protocol::role::HasPeer<Self> for $role {
            fn remote_style(&self, _peer: Self) -> agent_client_protocol::role::RemoteStyle {
                agent_client_protocol::role::RemoteStyle::Counterpart
            }
        }
    };
}
peer_role!(Client, Agent);
peer_role!(Agent, Client);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Version {
    V1,
    V2,
}

#[derive(Clone, Debug, Serialize, Deserialize, agent_client_protocol::JsonRpcRequest)]
#[request(method = "session/request_permission", response = v1::RequestPermissionResponse)]
pub(super) struct PermissionRequest {
    pub options: Vec<v1::PermissionOption>,
}

fn initialize_params(version: Version) -> Result<Value, Error> {
    let mut params = serde_json::to_value(
        v1::InitializeRequest::new(match version {
            Version::V1 => ProtocolVersion::V1,
            Version::V2 => ProtocolVersion::V2,
        })
        .client_info(v1::Implementation::new("kit", env!("CARGO_PKG_VERSION")))
        .client_capabilities(
            v1::ClientCapabilities::new()
                .subagents(v1::SubagentCapabilities::default())
                .session(
                    v1::ClientSessionCapabilities::new()
                        .config_options(
                            v1::SessionConfigOptionsCapabilities::new()
                                .boolean(v1::BooleanConfigOptionCapabilities::new()),
                        )
                        .compaction(v1::CompactionCapabilities::default())
                        .notices(v1::NoticeCapabilities::default()),
                ),
        ),
    )?;
    if version == Version::V1 {
        return Ok(params);
    }
    let v2_params = serde_json::to_value(v2::InitializeRequest::new(
        ProtocolVersion::V2,
        v2::Implementation::new("kit", env!("CARGO_PKG_VERSION")),
    ))?;
    if let (Some(params), Value::Object(v2_params)) = (params.as_object_mut(), v2_params) {
        params.extend(v2_params);
    }
    Ok(params)
}

pub(super) type Initialized = (Version, v1::AgentCapabilities, Vec<v1::AuthMethod>, bool);

// ACP has no structured supported-version error. Recognize the explicit SDK
// rejection, not arbitrary invalid requests or messages containing "version".
pub(super) fn requires_v1(error: &Error) -> bool {
    const REJECTION: &str =
        "unsupported ACP protocol version 2; this endpoint only supports ACP protocol version 1";
    error.code == agent_client_protocol::ErrorCode::INVALID_REQUEST
        && (error.data.as_ref().and_then(Value::as_str) == Some(REJECTION)
            || error.message == REJECTION)
}

pub(super) async fn initialize(
    connection: &ConnectionTo<Agent>,
    offer: Version,
) -> Result<Initialized, Error> {
    let response = connection
        .send_request(UntypedMessage::new(
            "initialize",
            initialize_params(offer)?,
        )?)
        .block_task()
        .await?;
    let initialized = negotiated(response)?;
    if offer == Version::V1 && initialized.0 != Version::V1 {
        return Err(Error::invalid_request());
    }
    Ok(initialized)
}

fn negotiated(response: Value) -> Result<Initialized, Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Selected {
        protocol_version: ProtocolVersion,
    }
    let selected = <Selected as Deserialize>::deserialize(&response)?;
    match selected.protocol_version {
        ProtocolVersion::V1 => {
            let initialized: v1::InitializeResponse = serde_json::from_value(response)?;
            Ok((
                Version::V1,
                initialized.agent_capabilities,
                initialized.auth_methods,
                false,
            ))
        }
        ProtocolVersion::V2 => {
            let initialized: v2::InitializeResponse = serde_json::from_value(response)?;
            let mut capabilities = v1::AgentCapabilities::default();
            let mut supports_steer = false;
            if let Some(session) = initialized.capabilities.session {
                if let Some(prompt) = session.prompt {
                    supports_steer = prompt
                        .delivery
                        .is_some_and(|delivery| delivery.steer.is_some());
                    capabilities.prompt_capabilities.image = prompt.image.is_some();
                    capabilities.prompt_capabilities.audio = prompt.audio.is_some();
                    capabilities.prompt_capabilities.embedded_context =
                        prompt.embedded_context.is_some();
                }
                if session.additional_directories.is_some() {
                    capabilities.session_capabilities.additional_directories =
                        Some(Default::default());
                }
                if session.delete.is_some() {
                    capabilities.session_capabilities.delete = Some(Default::default());
                }
                // close is baseline in v2; fork remains explicitly advertised.
                capabilities.session_capabilities.close = Some(Default::default());
                if session.fork.is_some() {
                    capabilities.session_capabilities.fork = Some(Default::default());
                }
            } else {
                return Err(Error::into_internal_error(std::io::Error::other(
                    "ACP v2 harness does not advertise session support",
                )));
            }
            // These descriptors are used only for the existing bounded method-ID
            // diagnostic, never to execute terminal commands or authenticate.
            let auth_methods = initialized
                .auth_methods
                .into_iter()
                .map(|method| {
                    v1::AuthMethod::Agent(v1::AuthMethodAgent::new(
                        method.method_id().to_string(),
                        method.name(),
                    ))
                })
                .collect();
            Ok((Version::V2, capabilities, auth_methods, supports_steer))
        }
        other => Err(Error::into_internal_error(std::io::Error::other(format!(
            "ACP harness selected unsupported protocol version {other}"
        )))),
    }
}

// These requests share JSON payloads; responses also need config identifiers
// normalized below. Keep prompt separate: v2 acceptance is not a v1 stop reason.
pub(super) trait SessionRequest: JsonRpcRequest + Serialize {
    type V2: JsonRpcRequest + DeserializeOwned;
    fn into_v2(self) -> Result<Self::V2, Error> {
        cast(self)
    }
}
macro_rules! session_requests {
    ($($name:ident),* $(,)?) => {$(
        impl SessionRequest for v1::$name { type V2 = v2::$name; }
    )*};
}
session_requests!(NewSessionRequest, ForkSessionRequest, CloseSessionRequest);

impl SessionRequest for v1::SetSessionConfigOptionRequest {
    type V2 = v2::SetSessionConfigOptionRequest;
    fn into_v2(self) -> Result<Self::V2, Error> {
        let mut params = serde_json::to_value(self)?;
        params["type"] = Value::String(
            if params["value"].is_boolean() {
                "boolean"
            } else {
                "id"
            }
            .into(),
        );
        Ok(serde_json::from_value(params)?)
    }
}

fn cast<T: DeserializeOwned>(value: impl Serialize) -> Result<T, Error> {
    Ok(serde_json::from_value(serde_json::to_value(value)?)?)
}

fn session_response<T: DeserializeOwned>(response: impl Serialize) -> Result<T, Error> {
    let mut response = serde_json::to_value(response)?;
    normalize_config_options(&mut response);
    Ok(serde_json::from_value(response)?)
}

pub(super) fn normalize_config_options(response: &mut Value) {
    if let Some(options) = response
        .get_mut("configOptions")
        .and_then(Value::as_array_mut)
    {
        for option in options {
            if let Some(option) = option.as_object_mut() {
                if let Some(id) = option.remove("configId") {
                    option.insert("id".into(), id);
                }
                if let Some(groups) = option.get_mut("options").and_then(Value::as_array_mut) {
                    for group in groups {
                        if let Some(group) = group.as_object_mut()
                            && let Some(id) = group.remove("groupId")
                        {
                            group.insert("group".into(), id);
                        }
                    }
                }
            }
        }
    }
}

pub(super) async fn request<R>(
    connection: ConnectionTo<Agent>,
    version: Version,
    request: R,
) -> Result<R::Response, Error>
where
    R: SessionRequest,
    R::Response: DeserializeOwned,
    <R::V2 as JsonRpcRequest>::Response: Serialize,
{
    match version {
        Version::V1 => connection.send_request(request).block_task().await,
        Version::V2 => {
            let request = request.into_v2()?;
            session_response(connection.send_request(request).block_task().await?)
        }
    }
}

/// Prompt insertion is acknowledged independently of foreground settlement.
pub(super) fn steer(
    connection: &ConnectionTo<Agent>,
    session_id: v1::SessionId,
    content: Vec<v1::ContentBlock>,
) -> Result<impl Future<Output = Result<Value, Error>> + Send + 'static, Error> {
    let request = v2::PromptRequest::new(session_id.to_string(), cast(content)?)
        .delivery(v2::PromptDelivery::Steer);
    // Publish while the generation is still guarded. The receipt wait is only
    // local: timing out must not send a request cancellation to the child.
    let (reply, receipt) = tokio::sync::oneshot::channel();
    connection
        .prepare_request(request)
        .on_receiving_result(async move |result| {
            let _ = reply.send(result);
            Ok(())
        })?;
    Ok(async move {
        let inserted = receipt.await.map_err(Error::into_internal_error)??;
        Ok(serde_json::to_value(inserted)?)
    })
}

pub(super) fn fork(
    connection: &ConnectionTo<Agent>,
    version: Version,
    request: v1::ForkSessionRequest,
) -> Result<
    (
        RawJsonRpcId,
        impl Future<Output = Result<v1::ForkSessionResponse, Error>> + Send + 'static,
    ),
    Error,
> {
    let message = match version {
        Version::V1 => UntypedMessage::new("session/fork", request)?,
        Version::V2 => UntypedMessage::new("session/fork", request.into_v2()?)?,
    };
    let request = connection.send_request(message);
    let id = request.id().clone();
    Ok((id, async move {
        let response = request.block_task().await?;
        match version {
            Version::V1 => Ok(serde_json::from_value(response)?),
            Version::V2 => {
                session_response(serde_json::from_value::<v2::ForkSessionResponse>(response)?)
            }
        }
    }))
}

pub(super) enum PromptAcceptance {
    V1(Box<v1::PromptResponse>),
    V2(v2::MessageId),
}

pub(super) async fn prompt(
    connection: &ConnectionTo<Agent>,
    version: Version,
    session_id: v1::SessionId,
    content: Vec<v1::ContentBlock>,
) -> Result<PromptAcceptance, Error> {
    match version {
        Version::V1 => connection
            .send_request(v1::PromptRequest::new(session_id, content))
            .block_task()
            .await
            .map(|response| PromptAcceptance::V1(Box::new(response))),
        Version::V2 => {
            let inserted = connection
                .send_request(v2::PromptRequest::new(
                    session_id.to_string(),
                    cast(content)?,
                ))
                .block_task()
                .await?;
            Ok(PromptAcceptance::V2(inserted.message_id))
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn handshake_identifies_kit_without_advertising_services() {
        let legacy = initialize_params(Version::V1).unwrap();
        assert_eq!(
            legacy["clientCapabilities"]["session"]["configOptions"]["boolean"],
            json!({})
        );
        let params = initialize_params(Version::V2).unwrap();
        assert_eq!(params["protocolVersion"], 2);
        assert_eq!(params["clientInfo"], params["info"]);
        assert_eq!(params["info"]["name"], "kit");
        assert_eq!(params["info"]["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(params["capabilities"], json!({}));
        assert_eq!(
            params["clientCapabilities"]["session"]["compaction"],
            json!({})
        );
        assert_eq!(
            params["clientCapabilities"]["session"]["notices"],
            json!({})
        );
        let caps: v1::ClientCapabilities =
            serde_json::from_value(params["clientCapabilities"].clone()).unwrap();
        assert!(!caps.fs.read_text_file);
        assert!(!caps.fs.write_text_file);
        assert!(!caps.terminal);
    }

    #[test]
    fn selects_version_before_parsing_capabilities() {
        let (version, caps, _, _) = negotiated(json!({"protocolVersion": 1,
            "agentCapabilities": {"sessionCapabilities": {"fork": {}}}
        }))
        .unwrap();
        assert_eq!(version, Version::V1);
        assert!(caps.session_capabilities.fork.is_some());
        assert!(caps.session_capabilities.close.is_none());
        let (version, caps, _, _) = negotiated(json!({"protocolVersion": 2,
            "info": {"name": "child", "version": "1"},
            "capabilities": {"session": {"fork": {}}}
        }))
        .unwrap();
        assert_eq!(version, Version::V2);
        assert!(caps.session_capabilities.fork.is_some());
        assert!(caps.session_capabilities.close.is_some());
        let (_, caps, _, _) = negotiated(json!({"protocolVersion": 2,
            "info": {"name": "child", "version": "1"},
            "capabilities": {"session": {}}
        }))
        .unwrap();
        assert!(caps.session_capabilities.fork.is_none());
    }

    #[test]
    fn steering_requires_v2_and_an_advertised_steer_mode() {
        for (session, expected) in [
            (json!({}), false),
            (json!({"inject": {"modes": ["steer"]}}), false),
            (json!({"prompt": {"delivery": {"queue": {}}}}), false),
            (json!({"prompt": {"delivery": {"steer": null}}}), false),
            (json!({"prompt": {"delivery": {"steer": {}}}}), true),
        ] {
            let (_, _, _, supported) = negotiated(json!({"protocolVersion": 2,
                "info": {"name": "child", "version": "1"}, "capabilities": {"session": session}
            }))
            .unwrap();
            assert_eq!(supported, expected);
        }
        let (_, _, _, supported) = negotiated(json!({"protocolVersion": 1,
            "agentCapabilities": {"sessionCapabilities": {"prompt": {"delivery": {"steer": {}}}}}
        }))
        .unwrap();
        assert!(!supported);
    }

    #[test]
    fn rejects_unsupported_or_malformed_handshakes() {
        for response in [
            json!({"protocolVersion": 99}),
            json!({}),
            json!({"protocolVersion": 2, "capabilities": {"session": {}}}),
            json!({"protocolVersion": 2, "info": {"name": "child", "version": "1"}}),
        ] {
            assert!(negotiated(response).is_err());
        }
    }

    #[test]
    fn foreground_ignores_initial_idle_and_stays_settled() {
        let mut state = Foreground::Waiting;
        assert!(!state.advance(Foreground::Idle(None)));
        assert_eq!(state, Foreground::Waiting);
        assert!(state.advance(Foreground::Running));
        assert!(state.advance(Foreground::Idle(Some(v2::StopReason::Refusal))));
        assert!(!state.advance(Foreground::Running));
        assert!(!state.advance(Foreground::Idle(Some(v2::StopReason::EndTurn))));
        assert_eq!(state, Foreground::Idle(Some(v2::StopReason::Refusal)));
    }

    #[test]
    fn foreground_running_then_pre_start_error_completes_without_accepting_stale_idle() {
        let update = |state, reason: Option<&str>| {
            let mut value = json!({"sessionId": "child", "update": {
                "sessionUpdate": "state_update", "state": state,
            }});
            if let Some(reason) = reason {
                value["update"]["stopReason"] = json!(reason);
            }
            foreground(&value).unwrap().unwrap()
        };
        let mut state = Foreground::Waiting;
        assert!(!state.advance(update("idle", Some("_error"))));
        assert!(state.advance(update("running", None)));
        assert!(state.advance(update("idle", Some("_error"))));
        let Foreground::Idle(reason) = state.clone() else {
            panic!("accepted prompt must settle");
        };
        assert!(completion(reason, None).is_err());
        assert!(!state.advance(update("idle", Some("end_turn"))));
        assert!(!state.advance(update("running", None)));
    }

    #[test]
    fn recognizes_idle_without_treating_running_as_completion() {
        let update = |state| json!({"sessionId": "child", "update": {"sessionUpdate": "state_update", "state": state}});
        assert_eq!(
            foreground(&update("idle")).unwrap(),
            Some(Foreground::Idle(None))
        );
        assert_eq!(
            foreground(&update("running")).unwrap(),
            Some(Foreground::Running)
        );
        assert!(
            foreground(
                &json!({"sessionId": "child", "update": {"sessionUpdate": "agent_message_chunk"}})
            )
            .unwrap()
            .is_none()
        );
    }
}

// Per-route state is private to one serialized turn. Only notifications write
// Running/Idle; an initial idle is ignored until that turn has started. No lock
// guard is held across request dispatch, wakeup, output recording, or await.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Foreground {
    Waiting,
    Unknown,
    Running,
    Idle(Option<v2::StopReason>),
}
impl Foreground {
    pub(super) fn advance(&mut self, next: Self) -> bool {
        if next == Self::Unknown
            || matches!(self, Self::Idle(_))
            || (*self == Self::Waiting && matches!(next, Self::Idle(_)))
        {
            return false;
        }
        *self = next;
        true
    }
}

/// Missing reasons are legal in v2; preserve normal completion in that case.
/// Unknown reasons must settle the route, but must not be reported as success.
pub(super) fn completion(
    reason: Option<v2::StopReason>,
    detail: Option<String>,
) -> Result<v1::PromptResponse, Error> {
    let failure = || {
        let message = match detail {
            Some(detail) => format!("nested agent turn failed: {detail}"),
            None => "nested agent turn failed".to_owned(),
        };
        Error::into_internal_error(std::io::Error::other(message))
    };
    let reason = match reason {
        None | Some(v2::StopReason::EndTurn) => v1::StopReason::EndTurn,
        Some(v2::StopReason::MaxTokens) => v1::StopReason::MaxTokens,
        Some(v2::StopReason::MaxTurnRequests) => v1::StopReason::MaxTurnRequests,
        Some(v2::StopReason::Refusal) => v1::StopReason::Refusal,
        Some(v2::StopReason::Cancelled) => v1::StopReason::Cancelled,
        Some(v2::StopReason::Error(_)) => {
            return Err(failure());
        }
        Some(v2::StopReason::Other(reason)) if reason.stop_reason == "_error" => {
            return Err(failure());
        }
        Some(_) => {
            return Err(Error::into_internal_error(std::io::Error::other(
                "nested agent returned an unknown stop reason",
            )));
        }
    };
    Ok(v1::PromptResponse::new(reason))
}

/// Replay is complete when resume responds, not when a historical idle arrives.
pub(super) async fn resume(
    connection: &ConnectionTo<Agent>,
    version: Version,
    session_id: v1::SessionId,
    root: std::path::PathBuf,
    additional_directories: Vec<std::path::PathBuf>,
) -> Result<v1::NewSessionResponse, Error> {
    if version == Version::V1 {
        let response = connection
            .send_request(
                v1::LoadSessionRequest::new(session_id.clone(), root)
                    .additional_directories(additional_directories),
            )
            .block_task()
            .await?;
        let mut value = serde_json::to_value(response)?;
        value["sessionId"] = serde_json::to_value(session_id)?;
        return session_response(value);
    }
    let response = connection
        .send_request(
            v2::ResumeSessionRequest::new(session_id.to_string(), root)
                .additional_directories(additional_directories)
                .replay_from(v2::ReplayFrom::Start(v2::ReplayFromStart::default())),
        )
        .block_task()
        .await?;
    let mut value = serde_json::to_value(response)?;
    value["sessionId"] = serde_json::to_value(session_id)?;
    session_response(value)
}

pub(super) fn foreground(params: &Value) -> Result<Option<Foreground>, Error> {
    if params["update"]["sessionUpdate"] != "state_update" {
        return Ok(None);
    }
    let notification = <v2::UpdateSessionNotification as Deserialize>::deserialize(params)?;
    Ok(match notification.update {
        v2::SessionUpdate::StateUpdate(v2::StateUpdate::Idle(idle)) => {
            Some(Foreground::Idle(idle.stop_reason))
        }
        // Capture only distinguishes active work from idle, including when
        // the workflow is blocked waiting for user action.
        v2::SessionUpdate::StateUpdate(
            v2::StateUpdate::Running(_) | v2::StateUpdate::RequiresAction(_),
        ) => Some(Foreground::Running),
        v2::SessionUpdate::StateUpdate(_) => Some(Foreground::Unknown),
        _ => None,
    })
}

pub(super) fn cancel(
    connection: &ConnectionTo<Agent>,
    version: Version,
    session_id: v1::SessionId,
) -> Result<(), Error> {
    match version {
        Version::V1 => connection.send_notification(v1::CancelNotification::new(session_id)),
        Version::V2 => {
            connection.send_notification(v2::CancelSessionNotification::new(session_id.to_string()))
        }
    }
}
