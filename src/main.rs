// Production policy is deliberately non-overridable. Test-only scopes below
// retain assertions and unwrap ergonomics; placeholder lints remain denied.
#![cfg_attr(
    not(test),
    forbid(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented,
        clippy::disallowed_methods,
        clippy::disallowed_macros
    )
)]

use std::{
    collections::BTreeMap,
    env,
    future::Future,
    io::{self, Write},
    path::{Path, PathBuf},
};

mod update;

use clap::ValueEnum;
use futures_util::future::{Either, select};
use kit::resilient_fs as fs;
use kit::tools::CredentialStorage;
use serde::Deserialize;

struct Cli {
    #[cfg(feature = "tui")]
    replayable: bool,
    request_budget_seconds: Option<kit::request_budget::RequestBudget>,
    telemetry: TelemetryArgs,

    openrouter: OpenRouterArgs,

    command: Command,
}

const OTEL_ENDPOINT_ENV: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
const OTEL_PROTOCOL_ENV: &str = "OTEL_EXPORTER_OTLP_PROTOCOL";
const OTEL_TRACES_PROTOCOL_ENV: &str = "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL";
const OTEL_CAPTURE_MESSAGE_CONTENT_ENV: &str = "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT";
const OPENROUTER_API_KEY_ENV: &str = "OPENROUTER_API_KEY";

struct OpenRouterArgs {
    /// OpenRouter API key (prefer the environment or stored credentials to keep it out of argv).
    openrouter_api_key: Option<kit::provider::OpenRouterApiKey>,
}

fn resolve_openrouter_api_key(
    cli: Option<kit::provider::OpenRouterApiKey>,
    env: impl Fn(&str) -> Option<String>,
) -> Option<(
    kit::provider::OpenRouterApiKey,
    kit::provider::OpenRouterApiKeySource,
)> {
    cli.map(|key| (key, kit::provider::OpenRouterApiKeySource::Flag))
        .or_else(|| {
            env(OPENROUTER_API_KEY_ENV)
                .and_then(kit::provider::OpenRouterApiKey::non_empty)
                .map(|key| (key, kit::provider::OpenRouterApiKeySource::Environment))
        })
}

struct TelemetryArgs {
    /// Resolved local diagnostic setting inherited by built-in Kit children.
    internal_capture_error_spans: Option<bool>,
    /// OTLP collector endpoint for OpenTelemetry trace export.
    otel_endpoint: Option<String>,
    /// OTLP trace transport: grpc, http/protobuf, or http/json.
    otel_protocol: Option<kit::telemetry::Protocol>,
    /// Capture structured GenAI input and output messages in exported spans.
    otel_capture_message_content: Option<bool>,
    /// Maximum captured messages per GenAI input or output attribute.
    otel_message_content_max_messages: Option<usize>,
    /// Maximum captured UTF-8 bytes per GenAI input or output attribute.
    otel_message_content_max_bytes: Option<usize>,
}

struct CredentialArgs {
    /// Credential storage backend (defaults to config or memory).
    credential_store: Option<CredentialStoreKind>,
    /// Private directory for file-backed credentials.
    credential_dir: Option<PathBuf>,
}

impl CredentialArgs {
    fn storage(&self, config: &Config) -> io::Result<CredentialStorage> {
        let kind = self
            .credential_store
            .or(config.credential_store)
            .unwrap_or(CredentialStoreKind::Memory);
        let directory = match self.credential_store {
            Some(CredentialStoreKind::Memory | CredentialStoreKind::Keychain) => {
                self.credential_dir.as_ref()
            }
            Some(CredentialStoreKind::File) | None => self
                .credential_dir
                .as_ref()
                .or(config.credential_dir.as_ref()),
        };
        match (kind, directory) {
            (CredentialStoreKind::Memory, None) => Ok(CredentialStorage::Memory),
            (CredentialStoreKind::Keychain, None) => Ok(CredentialStorage::Keychain),
            (CredentialStoreKind::File, Some(path)) => {
                Ok(CredentialStorage::Filesystem(path.clone()))
            }
            (CredentialStoreKind::File, None) => Err(io::Error::other(
                "credential_dir is required when credential_store is file",
            )),
            (_, Some(_)) => Err(io::Error::other(
                "credential_dir requires credential_store to be file",
            )),
        }
    }
}

struct McpArgs {
    /// Highest-precedence MCP server configuration.
    mcp_config: Option<PathBuf>,
    /// Resolved config.toml MCP path inherited by built-in Kit children.
    configured_mcp_config: Option<PathBuf>,
    /// Preserve inherited layered configuration without a configured source.
    no_configured_mcp_config: bool,
    /// Preserve legacy single-file MCP behavior in built-in Kit children.
    legacy_mcp_config: bool,

    credentials: CredentialArgs,
}

impl McpArgs {
    fn config_paths(&self, config: &Config) -> io::Result<(Option<PathBuf>, Option<PathBuf>)> {
        fn launch_path(path: &Path) -> io::Result<PathBuf> {
            if path.is_absolute() {
                Ok(path.to_path_buf())
            } else {
                Ok(env::current_dir()?.join(path))
            }
        }

        if self.no_configured_mcp_config && self.configured_mcp_config.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "inherited MCP configuration cannot be both present and absent",
            ));
        }
        let configured = if self.no_configured_mcp_config {
            None
        } else {
            self.configured_mcp_config
                .as_deref()
                .or(config.mcp_config.as_deref())
                .map(launch_path)
                .transpose()?
        };
        Ok((
            configured,
            self.mcp_config.as_deref().map(launch_path).transpose()?,
        ))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum CredentialStoreKind {
    Memory,
    Keychain,
    File,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct ReasoningEffortArg(Option<kit::ReasoningEffort>);

fn reasoning_effort_arg() -> clap::Arg {
    clap::Arg::new("reasoning_effort")
        .long("reasoning-effort")
        .value_name("REASONING_EFFORT")
        .value_parser(|id: &str| kit::ReasoningEffort::from_id(id).map(ReasoningEffortArg))
        .action(clap::ArgAction::Set)
        .help(
            "Model-supported effort, `auto` for mode hints, or `default` for the provider default",
        )
}

#[derive(Clone, Copy, Debug, Default)]
struct ExecutionModeArgs {
    ultra: Option<bool>,
    persistent: Option<bool>,
}

impl ExecutionModeArgs {
    fn augment_command(command: clap::Command) -> clap::Command {
        let flag = |name: &'static str, help: &'static str| {
            clap::Arg::new(name)
                .long(name)
                .value_name("BOOL")
                .value_parser(clap::value_parser!(bool))
                .action(clap::ArgAction::Set)
                .num_args(0..=1)
                .require_equals(true)
                .default_missing_value("true")
                .help(help)
        };
        command
            .arg(flag(
                "ultra",
                "Enable Ultra mode (override config with --ultra=false)",
            ))
            .arg(flag(
                "persistent",
                "Enable Persistent mode (override config with --persistent=false)",
            ))
    }

    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        Ok(Self {
            ultra: optional_arg(matches, "ultra")?,
            persistent: optional_arg(matches, "persistent")?,
        })
    }

    fn overrides(self) -> kit::ExecutionModeOverrides {
        kit::ExecutionModeOverrides {
            ultra: self.ultra,
            persistent: self.persistent,
        }
    }
}

impl Config {
    fn mode_defaults(&self) -> kit::ExecutionModes {
        kit::ExecutionModes {
            ultra: self.ultra,
            persistent: self.persistent,
        }
    }
}

// Keep Clap's public builder and fallible accessors here: derive-generated lint
// allowances conflict with this binary's non-overridable production policy.
fn optional_arg<T: Clone + Send + Sync + 'static>(
    matches: &clap::ArgMatches,
    name: &str,
) -> Result<Option<T>, clap::Error> {
    matches
        .try_get_one::<T>(name)
        .map(|value| value.cloned())
        .map_err(|error| clap::Error::raw(clap::error::ErrorKind::InvalidValue, error))
}

fn required_arg<T: Clone + Send + Sync + 'static>(
    matches: &clap::ArgMatches,
    name: &str,
) -> Result<T, clap::Error> {
    optional_arg(matches, name)?.ok_or_else(|| {
        clap::Error::raw(
            clap::error::ErrorKind::MissingRequiredArgument,
            format!("missing required argument {name}"),
        )
    })
}

fn required_subcommand(
    matches: &clap::ArgMatches,
) -> Result<(&str, &clap::ArgMatches), clap::Error> {
    matches.subcommand().ok_or_else(|| {
        clap::Error::raw(
            clap::error::ErrorKind::MissingSubcommand,
            "missing required subcommand",
        )
    })
}

impl Cli {
    fn command() -> clap::Command {
        let command = clap::Command::new(env!("CARGO_PKG_NAME"))
            .version(env!("CARGO_PKG_VERSION"))
            .about("Coding agent runtime and terminal client");
        let command = command.group(clap::ArgGroup::new("Cli").multiple(true));
        let command = command.arg(
            clap::Arg::new("request_budget_seconds")
                .long("request-budget-seconds")
                .global(true)
                .value_parser(clap::value_parser!(kit::request_budget::RequestBudget))
                .help("Total inference budget in seconds (1-3600 or unbounded; default unbounded)"),
        );
        let command = TelemetryArgs::augment_command(command);
        let command = OpenRouterArgs::augment_command(command);
        Command::augment_command(command)
            .subcommand_required(true)
            .arg_required_else_help(true)
    }

    fn try_parse_from<I, T>(args: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let mut command = Self::command();
        let matches = command.try_get_matches_from_mut(args)?;
        Self::from_matches(&matches).map_err(|error| error.format(&mut command))
    }

    fn parse() -> Self {
        Self::try_parse_from(env::args_os()).unwrap_or_else(|error| error.exit())
    }

    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        // Fail closed on any new CLI overrides. The restore command represents
        // only root and session; --force is a one-time stale-lock override.
        #[cfg(feature = "tui")]
        let replayable = matches.subcommand_matches("tui").is_some_and(|tui| {
            // Global options are propagated to the subcommand by Clap.
            tui.ids().all(|id| {
                matches!(id.as_str(), "root" | "resume" | "fork" | "force")
                    || tui.value_source(id.as_str()) != Some(clap::parser::ValueSource::CommandLine)
            })
        });
        Ok(Self {
            #[cfg(feature = "tui")]
            replayable,
            request_budget_seconds: optional_arg(matches, "request_budget_seconds")?,
            telemetry: TelemetryArgs::from_matches(matches)?,
            openrouter: OpenRouterArgs::from_matches(matches)?,
            command: Command::from_matches(matches)?,
        })
    }
}

impl OpenRouterArgs {
    fn augment_command(command: clap::Command) -> clap::Command {
        let command = command.group(
            clap::ArgGroup::new("OpenRouterArgs")
                .multiple(true)
                .args(["openrouter_api_key"]),
        );
        command.arg(clap::Arg::new("openrouter_api_key").long("openrouter-api-key").value_name("KEY").value_parser(clap::value_parser!(kit::provider::OpenRouterApiKey)).action(clap::ArgAction::Set).help("OpenRouter API key (prefer the environment or stored credentials to keep it out of argv)").global(true))
    }
    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        Ok(Self {
            openrouter_api_key: optional_arg(matches, "openrouter_api_key")?,
        })
    }
}

impl TelemetryArgs {
    fn augment_command(command: clap::Command) -> clap::Command {
        let command = command.group(clap::ArgGroup::new("TelemetryArgs").multiple(true).args([
            "internal_capture_error_spans",
            "otel_endpoint",
            "otel_protocol",
            "otel_capture_message_content",
            "otel_message_content_max_messages",
            "otel_message_content_max_bytes",
        ]));
        let command = command.arg(
            clap::Arg::new("internal_capture_error_spans")
                .long("internal-capture-error-spans")
                .value_name("BOOL")
                .value_parser(clap::value_parser!(bool))
                .action(clap::ArgAction::Set)
                .help("Resolved local diagnostic setting inherited by built-in Kit children")
                .hide(true)
                .global(true),
        );
        let command = command.arg(
            clap::Arg::new("otel_endpoint")
                .long("otel-endpoint")
                .value_name("OTEL_ENDPOINT")
                .value_parser(clap::value_parser!(String))
                .action(clap::ArgAction::Set)
                .help("OTLP collector endpoint for OpenTelemetry trace export")
                .global(true),
        );
        let command = command.arg(
            clap::Arg::new("otel_protocol")
                .long("otel-protocol")
                .value_name("OTEL_PROTOCOL")
                .value_parser(clap::value_parser!(kit::telemetry::Protocol))
                .action(clap::ArgAction::Set)
                .help("OTLP trace transport: grpc, http/protobuf, or http/json")
                .global(true),
        );
        let command = command.arg(
            clap::Arg::new("otel_capture_message_content")
                .long("otel-capture-message-content")
                .value_name("BOOL")
                .value_parser(clap::value_parser!(bool))
                .action(clap::ArgAction::Set)
                .help("Capture structured GenAI input and output messages in exported spans")
                .global(true),
        );
        let command = command.arg(
            clap::Arg::new("otel_message_content_max_messages")
                .long("otel-message-content-max-messages")
                .value_name("OTEL_MESSAGE_CONTENT_MAX_MESSAGES")
                .value_parser(clap::value_parser!(usize))
                .action(clap::ArgAction::Set)
                .help("Maximum captured messages per GenAI input or output attribute")
                .global(true),
        );
        command.arg(
            clap::Arg::new("otel_message_content_max_bytes")
                .long("otel-message-content-max-bytes")
                .value_name("OTEL_MESSAGE_CONTENT_MAX_BYTES")
                .value_parser(clap::value_parser!(usize))
                .action(clap::ArgAction::Set)
                .help("Maximum captured UTF-8 bytes per GenAI input or output attribute")
                .global(true),
        )
    }
    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        Ok(Self {
            internal_capture_error_spans: optional_arg(matches, "internal_capture_error_spans")?,
            otel_endpoint: optional_arg(matches, "otel_endpoint")?,
            otel_protocol: optional_arg(matches, "otel_protocol")?,
            otel_capture_message_content: optional_arg(matches, "otel_capture_message_content")?,
            otel_message_content_max_messages: optional_arg(
                matches,
                "otel_message_content_max_messages",
            )?,
            otel_message_content_max_bytes: optional_arg(
                matches,
                "otel_message_content_max_bytes",
            )?,
        })
    }
}

impl CredentialArgs {
    fn augment_command(command: clap::Command) -> clap::Command {
        let command = command.group(
            clap::ArgGroup::new("CredentialArgs")
                .multiple(true)
                .args(["credential_store", "credential_dir"]),
        );
        let command = command.arg(
            clap::Arg::new("credential_store")
                .long("credential-store")
                .value_name("CREDENTIAL_STORE")
                .value_parser(clap::value_parser!(CredentialStoreKind))
                .action(clap::ArgAction::Set)
                .help("Credential storage backend (defaults to config or memory)")
                .global(true),
        );
        command.arg(
            clap::Arg::new("credential_dir")
                .long("credential-dir")
                .value_name("CREDENTIAL_DIR")
                .value_parser(clap::value_parser!(PathBuf))
                .action(clap::ArgAction::Set)
                .help("Private directory for file-backed credentials")
                .global(true),
        )
    }
    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        Ok(Self {
            credential_store: optional_arg(matches, "credential_store")?,
            credential_dir: optional_arg(matches, "credential_dir")?,
        })
    }
}

impl McpArgs {
    fn augment_command(command: clap::Command) -> clap::Command {
        let command = command.group(clap::ArgGroup::new("McpArgs").multiple(true));
        let command = command.arg(
            clap::Arg::new("mcp_config")
                .long("mcp-config")
                .value_name("MCP_CONFIG")
                .value_parser(clap::value_parser!(PathBuf))
                .action(clap::ArgAction::Set)
                .help("Highest-precedence MCP server configuration"),
        );
        let command = command.arg(
            clap::Arg::new("configured_mcp_config")
                .long("internal-mcp-config")
                .value_name("CONFIGURED_MCP_CONFIG")
                .value_parser(clap::value_parser!(PathBuf))
                .action(clap::ArgAction::Set)
                .help("Resolved config.toml MCP path inherited by built-in Kit children")
                .hide(true),
        );
        let command = command.arg(
            clap::Arg::new("no_configured_mcp_config")
                .long("internal-no-mcp-config")
                .value_name("NO_CONFIGURED_MCP_CONFIG")
                .value_parser(clap::value_parser!(bool))
                .action(clap::ArgAction::SetTrue)
                .help("Preserve inherited layered configuration without a configured source")
                .hide(true),
        );
        let command = command.arg(
            clap::Arg::new("legacy_mcp_config")
                .long("internal-mcp-legacy")
                .value_name("LEGACY_MCP_CONFIG")
                .value_parser(clap::value_parser!(bool))
                .action(clap::ArgAction::SetTrue)
                .help("Preserve legacy single-file MCP behavior in built-in Kit children")
                .hide(true),
        );
        CredentialArgs::augment_command(command)
    }
    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        Ok(Self {
            mcp_config: optional_arg(matches, "mcp_config")?,
            configured_mcp_config: optional_arg(matches, "configured_mcp_config")?,
            no_configured_mcp_config: required_arg(matches, "no_configured_mcp_config")?,
            legacy_mcp_config: required_arg(matches, "legacy_mcp_config")?,
            credentials: CredentialArgs::from_matches(matches)?,
        })
    }
}

impl HooksAction {
    fn augment_command(command: clap::Command) -> clap::Command {
        let command = command.subcommand(
            clap::Command::new("list")
                .about("List configured agent hook backends and their authentication status"),
        );
        let command = command.subcommand({
            let command = clap::Command::new("login")
                .about("Authenticate an HTTP agent hook backend via OAuth 2.1 (PKCE S256)");
            command
                .arg(
                    clap::Arg::new("hook_id")
                        .value_name("HOOK_ID")
                        .value_parser(clap::value_parser!(String))
                        .action(clap::ArgAction::Set)
                        .required(true)
                        .help("Registered hook backend ID"),
                )
                .arg(
                    clap::Arg::new("client_id")
                        .long("client-id")
                        .value_name("CLIENT_ID")
                        .value_parser(clap::value_parser!(String))
                        .action(clap::ArgAction::Set)
                        .help("Pre-registered OAuth client ID (for unbound hooks)"),
                )
                .arg(
                    clap::Arg::new("client_metadata_url")
                        .long("client-metadata-url")
                        .value_name("URL")
                        .value_parser(clap::value_parser!(String))
                        .action(clap::ArgAction::Set)
                        .help("HTTPS URL of a Client ID Metadata Document (CIMD)"),
                )
                .arg(
                    clap::Arg::new("dynamic_registration")
                        .long("dynamic-registration")
                        .action(clap::ArgAction::SetTrue)
                        .help("Use RFC 7591 dynamic client registration instead of CIMD"),
                )
                .arg(
                    clap::Arg::new("scope")
                        .long("scope")
                        .value_name("SCOPE")
                        .value_parser(clap::value_parser!(String))
                        .action(clap::ArgAction::Append)
                        .help("OAuth scope to request (repeatable)"),
                )
                .arg(
                    clap::Arg::new("token_auth_method")
                        .long("token-auth-method")
                        .value_name("METHOD")
                        .value_parser(clap::value_parser!(String))
                        .action(clap::ArgAction::Set)
                        .help("Token endpoint auth method for confidential clients (`client_secret_basic` or `client_secret_post`)"),
                )
                .arg(
                    clap::Arg::new("no_browser")
                        .long("no-browser")
                        .action(clap::ArgAction::SetTrue)
                        .help("Print the authorization URL without opening a browser"),
                )
        });
        let command = command.subcommand({
            let command = clap::Command::new("status")
                .about("Show authentication status for one or all configured agent hooks");
            command.arg(
                clap::Arg::new("hook_id")
                    .value_name("HOOK_ID")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help("Registered hook backend ID (omit to show all hooks)"),
            )
        });
        command.subcommand({
            let command = clap::Command::new("logout")
                .about("Remove stored OAuth credentials for an agent hook backend");
            command.arg(
                clap::Arg::new("hook_id")
                    .value_name("HOOK_ID")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .required(true)
                    .help("Registered hook backend ID"),
            )
        })
    }

    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        let (name, matches) = required_subcommand(matches)?;
        match name {
            "list" => Ok(Self::List),
            "login" => Ok(Self::Login {
                hook_id: required_arg(matches, "hook_id")?,
                options: kit::ahp::auth::HookLoginOptions {
                    client_id: optional_arg(matches, "client_id")?,
                    client_metadata_url: optional_arg(matches, "client_metadata_url")?,
                    dynamic_registration: required_arg(matches, "dynamic_registration")?,
                    scopes: matches
                        .get_many::<String>("scope")
                        .map(|values| values.cloned().collect())
                        .unwrap_or_default(),
                    token_auth_method: optional_arg(matches, "token_auth_method")?,
                    no_browser: required_arg(matches, "no_browser")?,
                },
            }),
            "status" => Ok(Self::Status {
                hook_id: optional_arg(matches, "hook_id")?,
            }),
            "logout" => Ok(Self::Logout {
                hook_id: required_arg(matches, "hook_id")?,
            }),
            _ => Err(clap::Error::raw(
                clap::error::ErrorKind::InvalidSubcommand,
                format!("unknown subcommand {name}"),
            )),
        }
    }
}

impl AuthAction {
    fn augment_command(command: clap::Command) -> clap::Command {
        let command = command.subcommand({
            let command = clap::Command::new("login")
                .about("Authenticate a service in the configured credential store");
            let command = command.group(
                clap::ArgGroup::new("Login")
                    .multiple(true)
                    .args(["provider"]),
            );
            command.arg(
                clap::Arg::new("provider")
                    .value_name("PROVIDER")
                    .value_parser(clap::value_parser!(AuthProvider))
                    .action(clap::ArgAction::Set)
                    .required(true),
            )
        });
        let command = command.subcommand({
            let command = clap::Command::new("status").about("Show service authentication status");
            let command = command.group(
                clap::ArgGroup::new("Status")
                    .multiple(true)
                    .args(["provider"]),
            );
            command.arg(
                clap::Arg::new("provider")
                    .value_name("PROVIDER")
                    .value_parser(clap::value_parser!(AuthProvider))
                    .action(clap::ArgAction::Set)
                    .required(true),
            )
        });
        command.subcommand({
            let command = clap::Command::new("logout")
                .about("Remove service credentials, revoking them when supported");
            let command = command.group(
                clap::ArgGroup::new("Logout")
                    .multiple(true)
                    .args(["provider", "local_only"]),
            );
            let command = command.arg(
                clap::Arg::new("provider")
                    .value_name("PROVIDER")
                    .value_parser(clap::value_parser!(AuthProvider))
                    .action(clap::ArgAction::Set)
                    .required(true),
            );
            command.arg(
                clap::Arg::new("local_only")
                    .long("local-only")
                    .value_name("LOCAL_ONLY")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Remove local credentials without attempting remote revocation"),
            )
        })
    }
    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        let (name, matches) = required_subcommand(matches)?;
        match name {
            "login" => Ok(Self::Login {
                provider: required_arg(matches, "provider")?,
            }),
            "status" => Ok(Self::Status {
                provider: required_arg(matches, "provider")?,
            }),
            "logout" => Ok(Self::Logout {
                provider: required_arg(matches, "provider")?,
                local_only: required_arg(matches, "local_only")?,
            }),
            _ => Err(clap::Error::raw(
                clap::error::ErrorKind::InvalidSubcommand,
                format!("unknown subcommand {name}"),
            )),
        }
    }
}

impl SessionsAction {
    fn augment_command(command: clap::Command) -> clap::Command {
        let session_id = clap::Arg::new("session_id")
            .value_name("SESSION_ID")
            .value_parser(clap::value_parser!(String))
            .action(clap::ArgAction::Set)
            .required(true)
            .help("Durable session ID");
        let command = command.subcommand({
            let command =
                clap::Command::new("rename").about("Set or clear a session's custom display name");
            let command = command.group(clap::ArgGroup::new("Rename").multiple(true).args([
                "session_id",
                "name",
                "clear",
            ]));
            let command = command.arg(session_id.clone());
            let command = command.arg(
                clap::Arg::new("name")
                    .value_name("NAME")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help("New display name")
                    .required_unless_present("clear")
                    .conflicts_with("clear"),
            );
            command.arg(
                clap::Arg::new("clear")
                    .long("clear")
                    .value_name("CLEAR")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Clear the custom name and restore the generated title"),
            )
        });
        command.subcommand(
            clap::Command::new("prepare-cursor-downgrade")
                .about("Preserve fork cursor IDs before opening a closed session in an older Kit version")
                .arg(session_id),
        )
    }
    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        let (name, matches) = required_subcommand(matches)?;
        match name {
            "prepare-cursor-downgrade" => Ok(Self::PrepareCursorDowngrade {
                session_id: required_arg(matches, "session_id")?,
            }),
            "rename" => Ok(Self::Rename {
                session_id: required_arg(matches, "session_id")?,
                name: optional_arg(matches, "name")?,
                clear: required_arg(matches, "clear")?,
            }),
            _ => Err(clap::Error::raw(
                clap::error::ErrorKind::InvalidSubcommand,
                format!("unknown subcommand {name}"),
            )),
        }
    }
}

const CONFIG_HELP: &str =
    "Keys use TOML dotted paths; quote components containing dots, for example
plugins.\"my.plugin\".source. Unknown and future settings are supported.
Get fails when KEY is missing; unset leaves absent settings unchanged.
Values accept plain strings or TOML values (booleans, numbers, arrays, inline
tables, and quoted strings). Use --string to force literal string input.

Root settings:
  root                              Working directory and project context
  model                             Default model ID
  provider                          Model provider: openai-subscription, openrouter, speakeasy, anthropic, gemini
  reasoning_effort                  Model-supported reasoning effort; unset for automatic mode hints, `default` for provider default
  ultra                             Enable Ultra mode (default: false)
  persistent                        Enable Persistent mode (default: false)
  a2a                               A2A listener bind address (e.g. 127.0.0.1:7331)
  mcp_config                        MCP server configuration path
  credential_store                  Credential backend: memory, keychain, file
  credential_dir                    Directory for the file credential backend
  capture_error_spans                Capture error spans
  otel_endpoint                     OTLP trace export endpoint URL
  otel_protocol                     OTLP transport: grpc, http/protobuf, http/json
  otel_capture_message_content      Capture message contents in telemetry
  otel_message_content_max_messages  Maximum captured message count
  otel_message_content_max_bytes     Maximum captured message bytes

Dynamic settings:
  plugins.<name>.source              path, archive, or git
  plugins.<name>.path                Local plugin directory (path source)
  plugins.<name>.url                 Archive or Git URL
  plugins.<name>.sha256              Required SHA-256 checksum (archive source)
  plugins.<name>.rev                 Optional Git revision (git source)
  plugins.<name>.subdir              Optional archive or Git subdirectory
  acp.<name>.command                 ACP harness executable
  acp.<name>.args                    ACP harness argument array
  acp.<name>.permissions             Permission policy: deny or cancel
  subagent.harness                   Default subagent harness
  subagent.harnesses.<name>.models.<alias>
                                    Model alias mapping
  subagent.harnesses.<name>.allow_model_overrides
                                    Allowed explicit model override array
  subagent.harnesses.<name>.config_options.<id>
                                    Initial ACP select string or boolean

These commands edit the file directly without authentication, networking,
runtime validation, configuration loading, or migrations.";

enum ConfigAction {
    Get {
        key: Option<String>,
    },
    Set {
        key: String,
        value: String,
        string: bool,
    },
    Unset {
        key: String,
    },
}

impl ConfigAction {
    fn augment_command(command: clap::Command) -> clap::Command {
        let key = || {
            clap::Arg::new("key")
                .value_name("KEY")
                .help("TOML dotted or quoted key path")
        };
        command
            .subcommand(
                clap::Command::new("get")
                    .about("Print a setting, or the whole config when KEY is omitted")
                    .after_help(CONFIG_HELP)
                    .arg(key()),
            )
            .subcommand(
                clap::Command::new("set")
                    .about("Set a setting to a plain string or TOML value")
                    .after_help(CONFIG_HELP)
                    .arg(key().required(true))
                    .arg(
                        clap::Arg::new("value")
                            .value_name("VALUE")
                            .required(true)
                            .allow_hyphen_values(true)
                            .help("Plain string or TOML value"),
                    )
                    .arg(
                        clap::Arg::new("string")
                            .long("string")
                            .action(clap::ArgAction::SetTrue)
                            .help("Store VALUE as a literal string, even if it looks like TOML"),
                    ),
            )
            .subcommand(
                clap::Command::new("unset")
                    .about("Remove a setting; absent settings are a no-op")
                    .after_help(CONFIG_HELP)
                    .arg(key().required(true)),
            )
    }

    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        let (name, matches) = required_subcommand(matches)?;
        match name {
            "get" => Ok(Self::Get {
                key: optional_arg(matches, "key")?,
            }),
            "set" => Ok(Self::Set {
                key: required_arg(matches, "key")?,
                value: required_arg(matches, "value")?,
                string: required_arg(matches, "string")?,
            }),
            "unset" => Ok(Self::Unset {
                key: required_arg(matches, "key")?,
            }),
            _ => Err(clap::Error::raw(
                clap::error::ErrorKind::InvalidSubcommand,
                format!("unknown subcommand {name}"),
            )),
        }
    }
}

impl Command {
    fn augment_command(command: clap::Command) -> clap::Command {
        let command = command.subcommand(kit::gateway::Args::command());
        let command = command.subcommand(
            clap::Command::new("update")
                .about("Update Kit using its detected installation method")
                .arg(
                    clap::Arg::new("dry_run")
                        .long("dry-run")
                        .action(clap::ArgAction::SetTrue)
                        .help("Show the update plan without downloading or changing files"),
                ),
        );
        let command = command.subcommand({
            clap::Command::new("init")
                .about("Write the recommended configuration to ~/.kit/config.toml")
        });
        let command = command.subcommand(ConfigAction::augment_command(
            clap::Command::new("config")
                .about("Get, set, or unset settings in ~/.kit/config.toml")
                .after_help(CONFIG_HELP)
                .subcommand_required(true)
                .arg_required_else_help(true),
        ));
        let command = command.subcommand(CredentialArgs::augment_command(
            clap::Command::new("usage")
                .about("Show provider usage and quota without starting a model prompt")
                .arg(
                    clap::Arg::new("provider")
                        .value_name("PROVIDER")
                        .value_parser(["openai", "openai-subscription", "openrouter"]),
                ),
        ));
        let command = command.subcommand({
            let command = clap::Command::new("auth")
                .about("Manage provider authentication without starting a runtime");
            let command = command.group(clap::ArgGroup::new("Auth").multiple(true));
            let command = AuthAction::augment_command(command)
                .subcommand_required(true)
                .arg_required_else_help(true);
            CredentialArgs::augment_command(command)
        });
        let command = command.subcommand({
            let command = clap::Command::new("hooks")
                .about("Manage Agent Hooks Protocol (AHP) authentication");
            let command = HooksAction::augment_command(command)
                .subcommand_required(true)
                .arg_required_else_help(true)
                .arg(
                    clap::Arg::new("root")
                        .long("root")
                        .value_name("ROOT")
                        .value_parser(clap::value_parser!(PathBuf))
                        .action(clap::ArgAction::Set)
                        .help("Working directory and project context (defaults to config or `.`)")
                        .global(true),
                );
            CredentialArgs::augment_command(command)
        });
        let command = command.subcommand({
            let command = clap::Command::new("sessions")
                .about("List and manage durable sessions for a workspace");
            let command = command.group(
                clap::ArgGroup::new("Sessions")
                    .multiple(true)
                    .args(["root"]),
            );
            let command = SessionsAction::augment_command(command);
            command.arg(
                clap::Arg::new("root")
                    .long("root")
                    .value_name("ROOT")
                    .value_parser(clap::value_parser!(PathBuf))
                    .action(clap::ArgAction::Set)
                    .help("Working directory and project context (defaults to config or `.`)")
                    .global(true),
            )
        });
        let command = command.subcommand({
            let command = clap::Command::new("serve")
                .about("Serve ACP on stdio with A2A, remote ACP, or both over HTTP");
            let command = command.group(clap::ArgGroup::new("Serve").multiple(true));
            let command = command.arg(
                clap::Arg::new("root")
                    .long("root")
                    .value_name("ROOT")
                    .value_parser(clap::value_parser!(PathBuf))
                    .action(clap::ArgAction::Set)
                    .help("Working directory and project context (defaults to config or `.`)"),
            );
            let command = command.arg(
                clap::Arg::new("model")
                    .long("model")
                    .value_name("MODEL")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help("Model name (defaults to config or `gpt-5.4`)"),
            );
            let command = command.arg(
                clap::Arg::new("provider")
                    .long("provider")
                    .value_name("PROVIDER")
                    .value_parser(clap::value_parser!(kit::ProviderKind))
                    .action(clap::ArgAction::Set)
                    .help("Model provider (defaults to config or `openai-subscription`)"),
            );
            let command = ExecutionModeArgs::augment_command(command.arg(reasoning_effort_arg()));
            let command = command.arg(
                clap::Arg::new("a2a")
                    .long("a2a")
                    .value_name("A2A")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help(
                        "HTTP listen address. An available loopback port is selected when omitted",
                    )
                    .visible_alias("http"),
            );
            let command = command.arg(
                clap::Arg::new("remote_acp")
                    .long("remote-acp")
                    .value_name("REMOTE_ACP")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Expose ACP over HTTP/SSE and WebSocket at `/acp`"),
            );
            let command = command.arg(
                clap::Arg::new("structured_completion")
                    .long("structured-completion")
                    .action(clap::ArgAction::SetTrue)
                    .help("Wait for background tools and follow-up turns before completing client ACP prompts"),
            );
            let command = command
                .arg(clap::Arg::new("http_health").long("http-health")
                    .action(clap::ArgAction::SetTrue).requires("remote_acp")
                    .help("Expose authenticated GET /health for remote ACP"))
                .arg(clap::Arg::new("http_allowed_origin").long("http-allowed-origin")
                    .value_name("ORIGIN").action(clap::ArgAction::Append).requires("remote_acp")
                    .help("Allow this exact browser origin for remote ACP (repeatable; no wildcard)"));
            let command = command.arg(
                clap::Arg::new("no_a2a")
                    .long("no-a2a")
                    .value_name("NO_A2A")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Do not expose A2A on the HTTP listener")
                    .requires("remote_acp"),
            );
            let command = command.arg(
                clap::Arg::new("no_stdio")
                    .long("no-stdio")
                    .value_name("NO_STDIO")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Do not serve ACP on stdio. Requires remote ACP over HTTP")
                    .requires("remote_acp"),
            );
            let command = command.arg(
                clap::Arg::new("prefer_session_model")
                    .long("prefer-session-model")
                    .action(clap::ArgAction::SetTrue)
                    .help("Treat --model and --provider as defaults for resumed sessions")
                    .hide(true),
            );
            let command = command.arg(
                clap::Arg::new("stdio_protocol_version")
                    .long("stdio-protocol-version")
                    .value_name("STDIO_PROTOCOL_VERSION")
                    .value_parser(clap::value_parser!(AcpProtocolVersion))
                    .action(clap::ArgAction::Set)
                    .help("ACP wire version for stdio (defaults to v1 for compatibility)")
                    .default_value("1")
                    .hide(true),
            );
            let command = command.arg(
                clap::Arg::new("server_credential_file")
                    .long("server-credential-file")
                    .value_name("PATH")
                    .value_parser(clap::value_parser!(PathBuf))
                    .action(clap::ArgAction::Set)
                    .help("Require this file's bearer token on every HTTP request"),
            );
            let command = McpArgs::augment_command(command);
            let command = command.arg(
                clap::Arg::new("terminal_auth_login")
                    .long("terminal-auth-login")
                    .value_name("TERMINAL_AUTH_LOGIN")
                    .value_parser(clap::value_parser!(AuthProvider))
                    .action(clap::ArgAction::Set)
                    .help("Provider login requested by ACP terminal authentication")
                    .hide(true),
            );
            let command = command.arg(
                clap::Arg::new("session_id")
                    .long("session-id")
                    .value_name("SESSION_ID")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help("Persistent session id selected by the hosting client"),
            );
            let command = command.arg(
                clap::Arg::new("resume")
                    .long("resume")
                    .value_name("RESUME")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Load session_id instead of creating it")
                    .requires("session_id"),
            );
            command.arg(
                clap::Arg::new("force")
                    .long("force")
                    .value_name("FORCE")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Override a stale session lock")
                    .requires("resume"),
            )
        });
        let command = command.subcommand({
            let command =
                clap::Command::new("acp").about("Serve only the Agent Client Protocol on stdio");
            let command = command.group(clap::ArgGroup::new("Acp").multiple(true));
            let command = command.arg(
                clap::Arg::new("protocol_version")
                    .long("protocol-version")
                    .value_name("PROTOCOL_VERSION")
                    .value_parser(clap::value_parser!(AcpProtocolVersion))
                    .action(clap::ArgAction::Set)
                    .help("ACP wire protocol version")
                    .default_value("1"),
            );
            let command = command.arg(
                clap::Arg::new("root")
                    .long("root")
                    .value_name("ROOT")
                    .value_parser(clap::value_parser!(PathBuf))
                    .action(clap::ArgAction::Set)
                    .help("Working directory and project context (defaults to config or `.`)"),
            );
            let command = command.arg(
                clap::Arg::new("model")
                    .long("model")
                    .value_name("MODEL")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set),
            );
            let command = command.arg(
                clap::Arg::new("provider")
                    .long("provider")
                    .value_name("PROVIDER")
                    .value_parser(clap::value_parser!(kit::ProviderKind))
                    .action(clap::ArgAction::Set),
            );
            let command = ExecutionModeArgs::augment_command(command.arg(reasoning_effort_arg()));
            let command = McpArgs::augment_command(command);
            let command = command.arg(
                clap::Arg::new("session_id")
                    .long("session-id")
                    .value_name("SESSION_ID")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set),
            );
            let command = command.arg(
                clap::Arg::new("terminal_auth_login")
                    .long("terminal-auth-login")
                    .value_name("TERMINAL_AUTH_LOGIN")
                    .value_parser(clap::value_parser!(AuthProvider))
                    .action(clap::ArgAction::Set)
                    .help("Provider login requested by ACP terminal authentication")
                    .hide(true),
            );
            let command = command.arg(
                clap::Arg::new("resume")
                    .long("resume")
                    .value_name("RESUME")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .requires("session_id"),
            );
            let command = command.arg(
                clap::Arg::new("force")
                    .long("force")
                    .value_name("FORCE")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .requires("resume"),
            );
            let command = command.arg(
                clap::Arg::new("subagent_depth")
                    .long("subagent-depth")
                    .value_name("SUBAGENT_DEPTH")
                    .value_parser(clap::value_parser!(usize))
                    .action(clap::ArgAction::Set)
                    .default_value("0")
                    .hide(true),
            );
            let command = command.arg(
                clap::Arg::new("subagent_parent_id")
                    .long("subagent-parent-id")
                    .value_name("SUBAGENT_PARENT_ID")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .hide(true)
                    .requires("subagent_parent_name"),
            );
            let command = command.arg(
                clap::Arg::new("subagent_parent_name")
                    .long("subagent-parent-name")
                    .value_name("SUBAGENT_PARENT_NAME")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .hide(true)
                    .requires("subagent_parent_id"),
            );
            command.arg(
                clap::Arg::new("ahp_parent_event_id")
                    .long("ahp-parent-event-id")
                    .value_name("AHP_PARENT_EVENT_ID")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .hide(true),
            )
        });
        let command = command.subcommand({
            let command = clap::Command::new("prompt")
                .about("Run one persisted prompt, print its answer and session id, then exit");
            let command = command.group(clap::ArgGroup::new("Prompt").multiple(true));
            let command = command.arg(
                clap::Arg::new("root")
                    .long("root")
                    .value_name("ROOT")
                    .value_parser(clap::value_parser!(PathBuf))
                    .action(clap::ArgAction::Set)
                    .help("Working directory and project context (defaults to config or `.`)"),
            );
            let command = command.arg(
                clap::Arg::new("model")
                    .long("model")
                    .value_name("MODEL")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help("Model name (defaults to config or `gpt-5.4`)"),
            );
            let command = command.arg(
                clap::Arg::new("provider")
                    .long("provider")
                    .value_name("PROVIDER")
                    .value_parser(clap::value_parser!(kit::ProviderKind))
                    .action(clap::ArgAction::Set)
                    .help("Model provider (defaults to config or `openai-subscription`)"),
            );
            let command = ExecutionModeArgs::augment_command(command.arg(reasoning_effort_arg()));
            let command = McpArgs::augment_command(command);
            let command = command.arg(
                clap::Arg::new("resume")
                    .long("resume")
                    .value_name("RESUME")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help("Resume this persisted session id"),
            );
            let command = command.arg(
                clap::Arg::new("force")
                    .long("force")
                    .value_name("FORCE")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Override the resumed session's stale lock")
                    .requires("resume"),
            );
            command.arg(
                clap::Arg::new("prompt")
                    .value_name("PROMPT")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .required(true)
                    .help("Prompt text; quote it when it contains spaces"),
            )
        });
        #[cfg(feature = "tui")]
        let command = command.subcommand({
            let command = clap::Command::new("tui").about("Start the ACP-backed terminal client");
            let command = command.group(clap::ArgGroup::new("Tui").multiple(true));
            let command = command
                .arg(clap::Arg::new("remote").long("remote").value_name("URL")
                    .requires_all(["remote_credential_file", "root"])
                    .conflicts_with_all(["resume", "fork", "force", "model", "provider", "reasoning_effort", "ultra", "persistent", "a2a"])
                    .help("Connect to a remote Kit gateway"))
                .arg(clap::Arg::new("remote_credential_file").long("remote-credential-file")
                    .value_name("FILE").value_parser(clap::value_parser!(PathBuf)).requires("remote"))
                .arg(clap::Arg::new("remote_session").long("remote-session")
                    .value_name("ID").requires("remote"))
                .arg(clap::Arg::new("remote_no_replay").long("remote-no-replay")
                    .action(clap::ArgAction::SetTrue)
                    .requires_all(["remote", "remote_session"])
                    .help("Attach without transcript history using the authoritative current snapshot"));
            let command = command.arg(
                clap::Arg::new("root")
                    .long("root")
                    .value_name("ROOT")
                    .value_parser(clap::value_parser!(PathBuf))
                    .action(clap::ArgAction::Set)
                    .help("Working directory and project context (defaults to config or `.`)"),
            );
            let command = command.arg(
                clap::Arg::new("model")
                    .long("model")
                    .value_name("MODEL")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help("Model name (defaults to config or `gpt-5.4`)"),
            );
            let command = command.arg(
                clap::Arg::new("provider")
                    .long("provider")
                    .value_name("PROVIDER")
                    .value_parser(clap::value_parser!(kit::ProviderKind))
                    .action(clap::ArgAction::Set)
                    .help("Model provider (defaults to config or `openai-subscription`)"),
            );
            let command = ExecutionModeArgs::augment_command(command.arg(reasoning_effort_arg()));
            let command = command.arg(
                clap::Arg::new("a2a")
                    .long("a2a")
                    .value_name("A2A")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .help(
                        "A2A listen address. An available loopback port is selected when omitted",
                    ),
            );
            let command = McpArgs::augment_command(command);
            let command = command.arg(
                clap::Arg::new("resume")
                    .long("resume")
                    .value_name("RESUME")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .num_args(0..=1)
                    .help("Resume a persisted session by ID, or open the session picker without an ID"),
            );
            let command = command.arg(
                clap::Arg::new("fork")
                    .long("fork")
                    .value_name("SESSION_ID")
                    .value_parser(clap::value_parser!(String))
                    .action(clap::ArgAction::Set)
                    .num_args(0..=1)
                    .conflicts_with_all(["resume", "force"])
                    .help("Fork a persisted session by ID, or open the session picker without an ID"),
            );
            command.arg(
                clap::Arg::new("force")
                    .long("force")
                    .value_name("FORCE")
                    .value_parser(clap::value_parser!(bool))
                    .action(clap::ArgAction::SetTrue)
                    .help("Override the resumed session's stale lock")
                    .requires("resume"),
            )
        });
        command
    }
    fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        let (name, matches) = required_subcommand(matches)?;
        match name {
            "init" => Ok(Self::Init),
            "update" => Ok(Self::Update {
                dry_run: required_arg(matches, "dry_run")?,
            }),
            "config" => Ok(Self::Config {
                action: ConfigAction::from_matches(matches)?,
            }),
            "usage" => Ok(Self::Usage {
                provider: matches.get_one::<String>("provider").cloned(),
                credentials: CredentialArgs::from_matches(matches)?,
            }),
            "auth" => Ok(Self::Auth {
                action: AuthAction::from_matches(matches)?,
                credentials: CredentialArgs::from_matches(matches)?,
            }),
            "hooks" => Ok(Self::Hooks {
                action: HooksAction::from_matches(matches)?,
                root: optional_arg(matches, "root")?,
                credentials: CredentialArgs::from_matches(matches)?,
            }),
            "sessions" => Ok(Self::Sessions {
                action: if matches.subcommand().is_some() {
                    Some(SessionsAction::from_matches(matches)?)
                } else {
                    None
                },
                root: optional_arg(matches, "root")?,
            }),
            "gateway" => Ok(Self::Gateway(kit::gateway::Args::from_matches(matches)?)),
            "serve" => Ok(Self::Serve {
                root: optional_arg(matches, "root")?,
                model: optional_arg(matches, "model")?,
                provider: optional_arg(matches, "provider")?,
                reasoning_effort: optional_arg(matches, "reasoning_effort")?,
                execution_modes: ExecutionModeArgs::from_matches(matches)?,
                a2a: optional_arg(matches, "a2a")?,
                remote_acp: required_arg(matches, "remote_acp")?,
                structured_completion: required_arg(matches, "structured_completion")?,
                http_health: required_arg(matches, "http_health")?,
                http_allowed_origins: matches
                    .get_many::<String>("http_allowed_origin")
                    .map(|values| values.cloned().collect())
                    .unwrap_or_default(),
                no_a2a: required_arg(matches, "no_a2a")?,
                no_stdio: required_arg(matches, "no_stdio")?,
                stdio_protocol_version: required_arg(matches, "stdio_protocol_version")?,
                prefer_session_model: required_arg(matches, "prefer_session_model")?,
                server_credential_file: optional_arg(matches, "server_credential_file")?,
                mcp: McpArgs::from_matches(matches)?,
                terminal_auth_login: optional_arg(matches, "terminal_auth_login")?,
                session_id: optional_arg(matches, "session_id")?,
                resume: required_arg(matches, "resume")?,
                force: required_arg(matches, "force")?,
            }),
            "acp" => Ok(Self::Acp {
                protocol_version: required_arg(matches, "protocol_version")?,
                root: optional_arg(matches, "root")?,
                model: optional_arg(matches, "model")?,
                provider: optional_arg(matches, "provider")?,
                reasoning_effort: optional_arg(matches, "reasoning_effort")?,
                execution_modes: ExecutionModeArgs::from_matches(matches)?,
                mcp: McpArgs::from_matches(matches)?,
                session_id: optional_arg(matches, "session_id")?,
                terminal_auth_login: optional_arg(matches, "terminal_auth_login")?,
                resume: required_arg(matches, "resume")?,
                force: required_arg(matches, "force")?,
                subagent_depth: required_arg(matches, "subagent_depth")?,
                subagent_parent_id: optional_arg(matches, "subagent_parent_id")?,
                subagent_parent_name: optional_arg(matches, "subagent_parent_name")?,
                ahp_parent_event_id: optional_arg(matches, "ahp_parent_event_id")?,
            }),
            "prompt" => Ok(Self::Prompt {
                root: optional_arg(matches, "root")?,
                model: optional_arg(matches, "model")?,
                provider: optional_arg(matches, "provider")?,
                reasoning_effort: optional_arg(matches, "reasoning_effort")?,
                execution_modes: ExecutionModeArgs::from_matches(matches)?,
                mcp: McpArgs::from_matches(matches)?,
                resume: optional_arg(matches, "resume")?,
                force: required_arg(matches, "force")?,
                prompt: required_arg(matches, "prompt")?,
            }),
            #[cfg(feature = "tui")]
            "tui" => Ok(Self::Tui {
                remote: optional_arg(matches, "remote")?,
                remote_credential_file: optional_arg(matches, "remote_credential_file")?,
                remote_session: optional_arg(matches, "remote_session")?,
                remote_no_replay: required_arg(matches, "remote_no_replay")?,
                root: optional_arg(matches, "root")?,
                model: optional_arg(matches, "model")?,
                provider: optional_arg(matches, "provider")?,
                reasoning_effort: optional_arg(matches, "reasoning_effort")?,
                execution_modes: ExecutionModeArgs::from_matches(matches)?,
                a2a: optional_arg(matches, "a2a")?,
                mcp: McpArgs::from_matches(matches)?,
                resume: matches
                    .contains_id("resume")
                    .then(|| optional_arg(matches, "resume"))
                    .transpose()?,
                fork: matches
                    .contains_id("fork")
                    .then(|| optional_arg(matches, "fork"))
                    .transpose()?,
                force: required_arg(matches, "force")?,
            }),
            _ => Err(clap::Error::raw(
                clap::error::ErrorKind::InvalidSubcommand,
                format!("unknown subcommand {name}"),
            )),
        }
    }
}

impl ValueEnum for CredentialStoreKind {
    fn value_variants<'a>() -> &'a [Self] {
        &[Self::Memory, Self::Keychain, Self::File]
    }
    fn to_possible_value(&self) -> Option<clap::builder::PossibleValue> {
        Some(clap::builder::PossibleValue::new(match self {
            Self::Memory => "memory",
            Self::Keychain => "keychain",
            Self::File => "file",
        }))
    }
}

impl ValueEnum for AcpProtocolVersion {
    fn value_variants<'a>() -> &'a [Self] {
        &[Self::V1, Self::V2]
    }
    fn to_possible_value(&self) -> Option<clap::builder::PossibleValue> {
        Some(clap::builder::PossibleValue::new(match self {
            Self::V1 => "1",
            Self::V2 => "2",
        }))
    }
}

impl ValueEnum for AuthProvider {
    fn value_variants<'a>() -> &'a [Self] {
        &[
            Self::Openai,
            Self::Openrouter,
            Self::Speakeasy,
            Self::Typesafe,
            Self::Anthropic,
            Self::Gemini,
        ]
    }
    fn to_possible_value(&self) -> Option<clap::builder::PossibleValue> {
        Some(clap::builder::PossibleValue::new(match self {
            Self::Openai => "openai",
            Self::Openrouter => "openrouter",
            Self::Speakeasy => "speakeasy",
            Self::Typesafe => "typesafe",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
        }))
    }
}

struct ConfigMigration {
    apply: fn(&mut toml::Table),
}

// Migrations are shape-driven and must be idempotent because hand-written config
// files do not carry a schema version. Add one migration for every schema change
// so typed deserialization only ever sees the latest config shape.
const CONFIG_MIGRATIONS: &[ConfigMigration] = &[
    ConfigMigration {
        apply: migrate_credentials_to_shared_store,
    },
    ConfigMigration {
        apply: migrate_compaction_policy,
    },
    ConfigMigration {
        apply: migrate_ask_user,
    },
    ConfigMigration {
        apply: migrate_skill_poll_interval,
    },
    ConfigMigration {
        apply: migrate_subagent_harness,
    },
    ConfigMigration {
        apply: migrate_execution_modes,
    },
    ConfigMigration {
        apply: migrate_titles,
    },
    ConfigMigration {
        apply: migrate_fork_subagents,
    },
];

fn migrate_fork_subagents(config: &mut toml::Table) {
    config
        .entry("fork_subagents")
        .or_insert(toml::Value::Boolean(false));
}

fn migrate_titles(config: &mut toml::Table) {
    config
        .entry("titles")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
}

fn migrate_execution_modes(config: &mut toml::Table) {
    for key in ["ultra", "persistent"] {
        config.entry(key).or_insert(toml::Value::Boolean(false));
    }
}

fn migrate_subagent_harness(config: &mut toml::Table) {
    if let Some(subagent) = config
        .get_mut("subagent")
        .and_then(toml::Value::as_table_mut)
    {
        subagent
            .entry("harness")
            .or_insert_with(|| toml::Value::String(kit::BUILTIN_HARNESS.into()));
    }
}

fn migrate_skill_poll_interval(config: &mut toml::Table) {
    config
        .entry("skill_poll_interval_seconds")
        .or_insert(toml::Value::Integer(5));
}

fn migrate_ask_user(config: &mut toml::Table) {
    config
        .entry("ask_user")
        .or_insert(toml::Value::Boolean(true));
}

// Additive policy: preserve explicit values and malformed shapes for validation.
// This migration only changes the in-memory document, never the user's file.
fn migrate_compaction_policy(config: &mut toml::Table) {
    config
        .entry("compaction")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
}

fn migrate_credentials_to_shared_store(config: &mut toml::Table) {
    for (old, new) in [
        ("mcp_credential_store", "credential_store"),
        ("mcp_credential_dir", "credential_dir"),
    ] {
        if let Some(value) = config.remove(old) {
            config.entry(new).or_insert(value);
        }
    }
}

fn absolute_parent(path: &Path) -> io::Result<PathBuf> {
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()?.join(path)
    };
    Ok(path.parent().unwrap_or(Path::new(".")).to_path_buf())
}

fn migrate_config(mut config: toml::Table) -> toml::Table {
    for migration in CONFIG_MIGRATIONS {
        (migration.apply)(&mut config);
    }
    config
}

#[derive(Debug, Default, Deserialize)]
struct Config {
    ask_user: Option<bool>,
    #[serde(default)]
    fork_subagents: bool,
    skill_poll_interval_seconds: Option<u64>,
    #[serde(default)]
    compaction: kit::compaction::policy::CompactionConfig,
    #[serde(default)]
    titles: kit::runtime::TitleConfig,
    #[serde(default, deserialize_with = "deserialize_experimental_config")]
    experimental: ExperimentalConfig,
    request_budget_seconds: Option<kit::request_budget::RequestBudget>,
    root: Option<PathBuf>,
    model: Option<String>,
    provider: Option<kit::ProviderKind>,
    #[serde(default)]
    inference_providers: BTreeMap<String, kit::provider::inference::Config>,
    #[serde(default, deserialize_with = "deserialize_reasoning_effort")]
    reasoning_effort: Option<kit::ReasoningEffort>,
    #[serde(default)]
    ultra: bool,
    #[serde(default)]
    persistent: bool,
    a2a: Option<String>,
    capture_error_spans: Option<bool>,
    otel_endpoint: Option<String>,
    otel_protocol: Option<kit::telemetry::Protocol>,
    otel_capture_message_content: Option<bool>,
    otel_message_content_max_messages: Option<usize>,
    otel_message_content_max_bytes: Option<usize>,
    mcp_config: Option<PathBuf>,
    #[allow(dead_code)]
    #[serde(default)]
    plugins: BTreeMap<String, kit::plugins::PluginConfig>,
    credential_store: Option<CredentialStoreKind>,
    credential_dir: Option<PathBuf>,
    #[serde(default)]
    acp: BTreeMap<String, kit::AcpHarnessProfile>,
    subagent: Option<SubagentConfig>,
    #[serde(skip)]
    config_dir: PathBuf,
    #[serde(skip)]
    config_path: Option<PathBuf>,
}

fn deserialize_reasoning_effort<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<kit::ReasoningEffort>, D::Error> {
    kit::ReasoningEffort::from_id(&String::deserialize(deserializer)?)
        .map_err(serde::de::Error::custom)
}

fn deserialize_experimental_config<'de, D>(deserializer: D) -> Result<ExperimentalConfig, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let table = toml::Table::deserialize(deserializer)?;
    table.try_into().map_err(serde::de::Error::custom)
}

#[derive(Debug, Default, Deserialize)]
struct ExperimentalConfig {
    #[serde(default)]
    eval: bool,
}

#[derive(Debug, Deserialize)]
struct SubagentConfig {
    harness: String,
    #[serde(default)]
    harnesses: BTreeMap<String, kit::SubagentHarnessPolicy>,
}

impl Config {
    fn load_default() -> io::Result<Self> {
        let Some(home) = env::var_os("HOME").filter(|home| !home.is_empty()) else {
            return Ok(Self::default());
        };
        Self::load(&PathBuf::from(home).join(".kit/config.toml"))
    }

    fn load(path: &Path) -> io::Result<Self> {
        let config_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            env::current_dir()?.join(path)
        };
        let config_dir = absolute_parent(&config_path)?;
        let contents = match kit::config_files::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Self {
                    config_dir,
                    config_path: Some(config_path),
                    ..Self::default()
                });
            }
            Err(error) => {
                return Err(io::Error::new(
                    error.kind(),
                    format!("could not read config {}: {error}", path.display()),
                ));
            }
        };
        let mut explicit_poll_interval = false;
        let mut missing_subagent_harness = false;
        let parsed = toml::from_str::<toml::Table>(&contents)
            .map_err(|error| format!("could not parse TOML: {error}"))
            .map(|config| {
                explicit_poll_interval = config.contains_key("skill_poll_interval_seconds");
                missing_subagent_harness = config
                    .get("subagent")
                    .and_then(toml::Value::as_table)
                    .is_some_and(|subagent| !subagent.contains_key("harness"));
                migrate_config(config)
            })
            .and_then(|config| {
                if config
                    .get("subagent")
                    .and_then(toml::Value::as_table)
                    .is_some_and(|subagent| subagent.contains_key("names"))
                {
                    return Err(
                        "could not parse config: unknown field `names` in `subagent`".into(),
                    );
                }
                toml::Value::Table(config)
                    .try_into()
                    .map_err(|error| format!("could not parse config: {error}"))
            });
        let mut config: Self = parsed.map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid config {}: {error}", path.display()),
            )
        })?;
        if missing_subagent_harness {
            eprintln!(
                "Warning: {}: subagent.harness is missing; using built-in {}. Set your preferred harness with `kit config set subagent.harness acp.kit` (or another configured ACP harness).",
                path.display(),
                kit::BUILTIN_HARNESS,
            );
        }
        // The polling-era migration materializes five seconds. Preserve explicit
        // intervals (including zero), but let native watchers use the runtime
        // reconciliation default when the original file omitted the key.
        if !explicit_poll_interval {
            config.skill_poll_interval_seconds = None;
        }
        config.config_dir = config_dir;
        config.config_path = Some(config_path);
        Ok(config)
    }

    async fn plugin_runtime(
        &self,
        runtime_root: &Path,
    ) -> Result<Option<kit::plugins::PluginRuntime>, String> {
        let Some(config_path) = &self.config_path else {
            return Ok(None);
        };
        Ok(Some(
            kit::plugins::PluginRuntime::load(
                config_path.clone(),
                runtime_root.to_path_buf(),
                self.config_dir.join("plugin-cache"),
                self.config_dir.join("plugin-data"),
            )
            .await?,
        ))
    }

    fn root(&self, value: Option<PathBuf>) -> PathBuf {
        value
            .or_else(|| self.root.clone())
            .unwrap_or_else(|| ".".into())
    }

    fn model(&self, value: Option<String>) -> String {
        value
            .or_else(|| self.model.clone())
            .unwrap_or_else(|| "gpt-5.4".into())
    }

    fn provider(&self, value: Option<kit::ProviderKind>) -> kit::ProviderKind {
        value.or(self.provider).unwrap_or_default()
    }

    fn reasoning_effort(&self, value: Option<ReasoningEffortArg>) -> Option<kit::ReasoningEffort> {
        value.map_or(self.reasoning_effort, |arg| arg.0)
    }

    fn a2a(&self, value: Option<String>) -> Option<String> {
        value.or_else(|| self.a2a.clone())
    }

    fn otel_endpoint(&self, value: Option<String>, environment: Option<String>) -> Option<String> {
        value
            .or_else(|| self.otel_endpoint.clone())
            .or(environment)
            .filter(|endpoint| !endpoint.is_empty())
    }

    fn telemetry_settings(
        &self,
        args: &TelemetryArgs,
        endpoint_environment: Option<String>,
        capture_environment: Option<String>,
        traces_protocol_environment: Option<String>,
        protocol_environment: Option<String>,
    ) -> io::Result<kit::telemetry::Settings> {
        let protocol = if let Some(value) = args.otel_protocol.or(self.otel_protocol) {
            value
        } else if let Some(value) = traces_protocol_environment {
            parse_otel_protocol(OTEL_TRACES_PROTOCOL_ENV, &value)?
        } else if let Some(value) = protocol_environment {
            parse_otel_protocol(OTEL_PROTOCOL_ENV, &value)?
        } else {
            kit::telemetry::Protocol::default()
        };
        let capture_message_content = if let Some(value) = args.otel_capture_message_content {
            value
        } else if let Some(value) = self.otel_capture_message_content {
            value
        } else {
            capture_environment
                .map(|value| parse_otel_boolean(OTEL_CAPTURE_MESSAGE_CONTENT_ENV, &value))
                .transpose()?
                .unwrap_or(false)
        };
        let max_messages = args
            .otel_message_content_max_messages
            .or(self.otel_message_content_max_messages)
            .unwrap_or(kit::telemetry::DEFAULT_MESSAGE_CONTENT_MAX_MESSAGES);
        let max_bytes = args
            .otel_message_content_max_bytes
            .or(self.otel_message_content_max_bytes)
            .unwrap_or(kit::telemetry::DEFAULT_MESSAGE_CONTENT_MAX_BYTES);
        kit::telemetry::Settings::try_new_with_protocol(
            self.otel_endpoint(args.otel_endpoint.clone(), endpoint_environment),
            protocol,
            capture_message_content,
            max_messages,
            max_bytes,
        )
        .map(|mut settings| {
            settings.capture_error_spans = args
                .internal_capture_error_spans
                .or(self.capture_error_spans)
                .unwrap_or(false);
            settings
        })
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
    }

    fn harnesses(&self) -> Result<(kit::AcpHarnesses, String), String> {
        let policies = self
            .subagent
            .as_ref()
            .map(|value| value.harnesses.clone())
            .unwrap_or_default();
        let harnesses = kit::AcpHarnesses::new(self.acp.clone())?.with_model_policies(policies)?;
        let selected = self
            .subagent
            .as_ref()
            .map(|value| value.harness.clone())
            .unwrap_or_else(|| kit::BUILTIN_HARNESS.into());
        if !harnesses.contains(&selected) {
            return Err(format!("unknown subagent ACP harness {selected:?}"));
        }
        Ok((harnesses, selected))
    }
}

fn parse_otel_protocol(name: &str, value: &str) -> io::Result<kit::telemetry::Protocol> {
    value.parse().map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid {name}: {error}"),
        )
    })
}

fn parse_otel_boolean(name: &str, value: &str) -> io::Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be true or false, got {value:?}"),
        )),
    }
}

#[derive(Clone, Copy, Debug)]
enum AcpProtocolVersion {
    V1,

    V2,
}

#[derive(Clone, Copy, Debug)]
enum AuthProvider {
    Openai,
    Openrouter,
    Speakeasy,
    Typesafe,
    Anthropic,
    Gemini,
}

enum HooksAction {
    /// List configured agent hook backends and their authentication status.
    List,
    /// Authenticate an HTTP agent hook backend via OAuth 2.1 (PKCE S256).
    Login {
        hook_id: String,
        options: kit::ahp::auth::HookLoginOptions,
    },
    /// Show authentication status for one or all configured agent hooks.
    Status { hook_id: Option<String> },
    /// Remove stored OAuth credentials for an agent hook backend.
    Logout { hook_id: String },
}

enum AuthAction {
    /// Authenticate a service in the configured credential store.
    Login { provider: AuthProvider },
    /// Show service authentication status.
    Status { provider: AuthProvider },
    /// Remove service credentials, revoking them when supported.
    Logout {
        provider: AuthProvider,
        /// Remove local credentials without attempting remote revocation.
        local_only: bool,
    },
}

enum SessionsAction {
    /// Set or clear a session's custom display name.
    Rename {
        /// Durable session ID.
        session_id: String,
        /// New display name.
        name: Option<String>,
        /// Clear the custom name and restore the generated title.
        clear: bool,
    },
    /// Preserve fork cursor IDs before downgrading Kit.
    PrepareCursorDowngrade { session_id: String },
}

enum Command {
    Gateway(kit::gateway::Args),
    Usage {
        provider: Option<String>,
        credentials: CredentialArgs,
    },
    Update {
        dry_run: bool,
    },
    /// Write the recommended configuration to ~/.kit/config.toml.
    Init,
    /// Edit global configuration without loading runtime settings.
    Config {
        action: ConfigAction,
    },
    /// Manage provider authentication without starting a runtime.
    Auth {
        action: AuthAction,

        credentials: CredentialArgs,
    },
    /// Manage Agent Hooks Protocol (AHP) authentication.
    Hooks {
        action: HooksAction,
        root: Option<PathBuf>,
        credentials: CredentialArgs,
    },
    /// List and manage durable sessions for a workspace.
    Sessions {
        action: Option<SessionsAction>,
        /// Working directory and project context (defaults to config or `.`).
        root: Option<PathBuf>,
    },
    /// Serve ACP on stdio with A2A, remote ACP, or both over HTTP.
    Serve {
        /// Working directory and project context (defaults to config or `.`).
        root: Option<PathBuf>,
        /// Model name (defaults to config or `gpt-5.4`).
        model: Option<String>,
        /// Model provider (defaults to config or `openai-subscription`).
        provider: Option<kit::ProviderKind>,
        /// Reasoning effort (defaults to config or automatic).
        reasoning_effort: Option<ReasoningEffortArg>,
        execution_modes: ExecutionModeArgs,
        /// HTTP listen address. An available loopback port is selected when omitted.
        a2a: Option<String>,
        /// Expose ACP over HTTP/SSE and WebSocket at `/acp`.
        remote_acp: bool,
        structured_completion: bool,
        http_health: bool,
        http_allowed_origins: Vec<String>,
        /// Do not expose A2A on the HTTP listener.
        no_a2a: bool,
        /// Do not serve ACP on stdio. Requires remote ACP over HTTP.
        no_stdio: bool,
        /// ACP wire version for stdio (defaults to v1 for compatibility).
        stdio_protocol_version: AcpProtocolVersion,
        /// Internal: `--model` and `--provider` are only defaults for resumed sessions.
        prefer_session_model: bool,
        /// Require this file's bearer token on every HTTP request.
        server_credential_file: Option<PathBuf>,

        mcp: McpArgs,
        /// Provider login requested by ACP terminal authentication.
        terminal_auth_login: Option<AuthProvider>,
        /// Persistent session id selected by the hosting client.
        session_id: Option<String>,
        /// Load session_id instead of creating it.
        resume: bool,
        /// Override a stale session lock.
        force: bool,
    },
    /// Serve only the Agent Client Protocol on stdio.
    Acp {
        /// ACP wire protocol version.
        protocol_version: AcpProtocolVersion,
        /// Working directory and project context (defaults to config or `.`).
        root: Option<PathBuf>,

        model: Option<String>,

        provider: Option<kit::ProviderKind>,

        reasoning_effort: Option<ReasoningEffortArg>,
        execution_modes: ExecutionModeArgs,

        mcp: McpArgs,

        session_id: Option<String>,
        /// Provider login requested by ACP terminal authentication.
        terminal_auth_login: Option<AuthProvider>,

        resume: bool,

        force: bool,

        subagent_depth: usize,

        subagent_parent_id: Option<String>,

        subagent_parent_name: Option<String>,

        ahp_parent_event_id: Option<String>,
    },
    /// Run one persisted prompt, print its answer and session id, then exit.
    Prompt {
        /// Working directory and project context (defaults to config or `.`).
        root: Option<PathBuf>,
        /// Model name (defaults to config or `gpt-5.4`).
        model: Option<String>,
        /// Model provider (defaults to config or `openai-subscription`).
        provider: Option<kit::ProviderKind>,

        reasoning_effort: Option<ReasoningEffortArg>,
        execution_modes: ExecutionModeArgs,

        mcp: McpArgs,
        /// Resume this persisted session id.
        resume: Option<String>,
        /// Override the resumed session's stale lock.
        force: bool,
        /// Prompt text; quote it when it contains spaces.
        prompt: String,
    },
    /// Start the ACP-backed terminal client.
    #[cfg(feature = "tui")]
    Tui {
        remote: Option<String>,
        remote_credential_file: Option<PathBuf>,
        remote_session: Option<String>,
        remote_no_replay: bool,
        /// Working directory and project context (defaults to config or `.`).
        root: Option<PathBuf>,
        /// Model name (defaults to config or `gpt-5.4`).
        model: Option<String>,
        /// Model provider (defaults to config or `openai-subscription`).
        provider: Option<kit::ProviderKind>,

        reasoning_effort: Option<ReasoningEffortArg>,
        execution_modes: ExecutionModeArgs,
        /// A2A listen address. An available loopback port is selected when omitted.
        a2a: Option<String>,

        mcp: McpArgs,
        /// Resume by ID, or open the workspace session picker without an ID.
        resume: Option<Option<String>>,
        /// Fork by ID, or open the workspace session picker without an ID.
        fork: Option<Option<String>>,
        /// Override the resumed session's stale lock.
        force: bool,
    },
}

impl Command {
    fn terminal_auth_login(&self) -> Option<(AuthProvider, &CredentialArgs)> {
        match self {
            Self::Serve {
                terminal_auth_login: Some(provider),
                mcp,
                ..
            }
            | Self::Acp {
                terminal_auth_login: Some(provider),
                mcp,
                ..
            } => Some((*provider, &mcp.credentials)),
            _ => None,
        }
    }
}

fn initial_config(home: &Path) -> String {
    let kit_dir = home.join(".kit");
    let mcp_config = toml::Value::String(kit_dir.join("mcp.json").to_string_lossy().into());
    let credential_dir = toml::Value::String(kit_dir.join("credentials").to_string_lossy().into());
    format!(
        "model = \"gpt-5.6-sol\"\nmcp_config = {mcp_config}\ncredential_store = \"file\"\ncredential_dir = {credential_dir}\n\n[plugins]\n"
    )
}

fn format_sessions(entries: &[kit::session::CatalogEntry]) -> String {
    let mut output = String::from("UPDATED\tID\tTITLE\tPREVIEW\n");
    for entry in entries {
        output.push_str(&entry.updated_at_rfc3339());
        output.push('\t');
        output.push_str(&entry.id);
        output.push('\t');
        output.push_str(entry.title.as_deref().unwrap_or("-"));
        output.push('\t');
        output.push_str(entry.preview.as_deref().unwrap_or("-"));
        output.push('\n');
    }
    output
}

fn write_if_missing(path: &Path, contents: &[u8]) -> io::Result<()> {
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => file.write_all(contents),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

fn init_config(home: &Path) -> io::Result<PathBuf> {
    let kit_dir = home.join(".kit");
    fs::create_dir_all(&kit_dir)?;
    write_if_missing(&kit_dir.join("mcp.json"), b"{\n  \"mcpServers\": {}\n}\n")?;
    let path = kit_dir.join("config.toml");
    write_if_missing(&path, initial_config(home).as_bytes())?;
    Ok(path)
}

fn init_default_config() -> io::Result<PathBuf> {
    let home = env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .ok_or_else(|| io::Error::other("HOME is not set; cannot initialize global config"))?;
    init_config(Path::new(&home))
}

fn validate_auth_storage(action: &AuthAction, storage: &CredentialStorage) -> io::Result<()> {
    if matches!(action, AuthAction::Login { .. }) && matches!(storage, CredentialStorage::Memory) {
        return Err(io::Error::other(
            "provider login cannot use memory credential storage; select --credential-store file --credential-dir <private-directory> or --credential-store keychain",
        ));
    }
    Ok(())
}

async fn execute_auth(
    action: &AuthAction,
    storage: CredentialStorage,
    openrouter_api_key: Option<(
        kit::provider::OpenRouterApiKey,
        kit::provider::OpenRouterApiKeySource,
    )>,
) -> Result<(), io::Error> {
    enum Execution {
        OpenAi(kit::provider::OpenAiAuthCommand),
        OpenRouter(kit::provider::OpenRouterAuthCommand),
        Speakeasy(kit::provider::SpeakeasyAuthCommand),
        TypeSafe(kit::provider::TypeSafeAuthCommand),
        Anthropic(kit::provider::AnthropicAuthCommand),
        Gemini(kit::provider::GeminiAuthCommand),
        Logout(kit::ProviderKind, bool),
    }
    let command = match action {
        AuthAction::Login { provider } => match provider {
            AuthProvider::Openai => Execution::OpenAi(kit::provider::OpenAiAuthCommand::Login),
            AuthProvider::Anthropic => {
                Execution::Anthropic(kit::provider::AnthropicAuthCommand::Login)
            }
            AuthProvider::Gemini => Execution::Gemini(kit::provider::GeminiAuthCommand::Login),
            AuthProvider::Openrouter => {
                Execution::OpenRouter(kit::provider::OpenRouterAuthCommand::Login)
            }
            AuthProvider::Speakeasy => {
                Execution::Speakeasy(kit::provider::SpeakeasyAuthCommand::Login)
            }
            AuthProvider::Typesafe => {
                Execution::TypeSafe(kit::provider::TypeSafeAuthCommand::Login)
            }
        },
        AuthAction::Status { provider } => match provider {
            AuthProvider::Openai => Execution::OpenAi(kit::provider::OpenAiAuthCommand::Status),
            AuthProvider::Anthropic => {
                Execution::Anthropic(kit::provider::AnthropicAuthCommand::Status)
            }
            AuthProvider::Gemini => Execution::Gemini(kit::provider::GeminiAuthCommand::Status),
            AuthProvider::Openrouter => {
                Execution::OpenRouter(kit::provider::OpenRouterAuthCommand::Status)
            }
            AuthProvider::Speakeasy => {
                Execution::Speakeasy(kit::provider::SpeakeasyAuthCommand::Status)
            }
            AuthProvider::Typesafe => {
                Execution::TypeSafe(kit::provider::TypeSafeAuthCommand::Status)
            }
        },
        AuthAction::Logout {
            provider,
            local_only,
        } => match provider {
            AuthProvider::Openai => {
                Execution::Logout(kit::ProviderKind::OpenAiSubscription, *local_only)
            }
            AuthProvider::Openrouter => {
                Execution::Logout(kit::ProviderKind::OpenRouter, *local_only)
            }
            AuthProvider::Anthropic => Execution::Logout(kit::ProviderKind::Anthropic, *local_only),
            AuthProvider::Gemini => Execution::Logout(kit::ProviderKind::Gemini, *local_only),
            AuthProvider::Speakeasy => Execution::Logout(kit::ProviderKind::Speakeasy, *local_only),
            AuthProvider::Typesafe => {
                Execution::TypeSafe(kit::provider::TypeSafeAuthCommand::Logout {
                    local_only: *local_only,
                })
            }
        },
    };
    let output = tokio::task::spawn_blocking(move || match command {
        Execution::OpenAi(command) => kit::provider::execute_openai_auth(command, &storage),
        Execution::OpenRouter(command) => kit::provider::execute_openrouter_auth(
            command,
            &storage,
            openrouter_api_key
                .as_ref()
                .map(|(key, source)| (key, *source)),
        ),
        Execution::Speakeasy(command) => kit::provider::execute_speakeasy_auth(command, &storage),
        Execution::Anthropic(command) => kit::provider::execute_anthropic_auth(command, &storage),
        Execution::Gemini(command) => kit::provider::execute_gemini_auth(command, &storage),
        Execution::TypeSafe(command) => kit::provider::execute_typesafe_auth(command, &storage),
        Execution::Logout(provider, local_only) => kit::provider::execute_provider_logout(
            provider,
            &storage,
            local_only,
            openrouter_api_key
                .as_ref()
                .map(|(key, source)| (key, *source)),
        ),
    })
    .await
    .map_err(io::Error::other)?
    .map_err(io::Error::other)?;
    print!("{output}");
    Ok(())
}

async fn termination_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        // This race runs once: either signal may end supervision when both
        // are ready, and there is no repeated polling order to cause starvation.
        match select(
            std::pin::pin!(tokio::signal::ctrl_c()),
            std::pin::pin!(terminate.recv()),
        )
        .await
        {
            Either::Left((result, _)) => result,
            Either::Right((_, _)) => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

async fn supervise_serve(
    runtime: std::sync::Arc<kit::Runtime>,
    sessions: kit::protocols::acp::SessionRegistry,
    no_stdio: bool,
    stdio_protocol_version: AcpProtocolVersion,
    http: kit::protocols::http::HttpServer,
) -> Result<(), Box<dyn std::error::Error>> {
    supervise_serve_with_trigger(
        runtime,
        sessions,
        no_stdio,
        stdio_protocol_version,
        http,
        termination_signal(),
    )
    .await
}

async fn supervise_serve_with_trigger(
    runtime: std::sync::Arc<kit::Runtime>,
    sessions: kit::protocols::acp::SessionRegistry,
    no_stdio: bool,
    stdio_protocol_version: AcpProtocolVersion,
    mut http: kit::protocols::http::HttpServer,
    termination: impl Future<Output = io::Result<()>>,
) -> Result<(), Box<dyn std::error::Error>> {
    enum Exit {
        Stdio(Result<(), agentkit_acp::AcpRuntimeError>),
        Http(io::Result<()>),
        Signal(io::Result<()>),
    }

    let exit = {
        let stdio_sessions = sessions.clone();
        let stdio = async move {
            if no_stdio {
                std::future::pending::<Result<(), agentkit_acp::AcpRuntimeError>>().await
            } else {
                match stdio_protocol_version {
                    AcpProtocolVersion::V1 => {
                        kit::protocols::acp::serve_with_registry(runtime, stdio_sessions).await
                    }
                    AcpProtocolVersion::V2 => {
                        kit::protocols::acp::v2::serve_with_registry(runtime, stdio_sessions).await
                    }
                }
            }
        };
        let shutdown = fs::shutdown_token();
        // This is a one-shot exit decision, not a work-dispatch loop. Any ready
        // exit may win; fixed polling order cannot starve another iteration.
        // All losing futures (including the borrow of http) are dropped at the
        // end of this scope, before session retirement and HTTP cleanup.
        match select(
            std::pin::pin!(select(
                std::pin::pin!(shutdown.cancelled()),
                std::pin::pin!(stdio),
            )),
            std::pin::pin!(select(
                std::pin::pin!(http.join()),
                std::pin::pin!(termination),
            )),
        )
        .await
        {
            Either::Left((Either::Left(((), _)), _)) => Exit::Signal(Ok(())),
            Either::Left((Either::Right((result, _)), _)) => Exit::Stdio(result),
            Either::Right((Either::Left((result, _)), _)) => Exit::Http(result),
            Either::Right((Either::Right((result, _)), _)) => Exit::Signal(result),
        }
    };

    match exit {
        Exit::Http(result) => {
            sessions.shutdown().await;
            result?;
            Err(io::Error::other("HTTP server stopped unexpectedly").into())
        }
        Exit::Stdio(result) => {
            http.stop_accepting().await;
            sessions.shutdown().await;
            http.shutdown_connections();
            http.join().await?;
            result?;
            Ok(())
        }
        Exit::Signal(result) => {
            http.stop_accepting().await;
            sessions.shutdown().await;
            http.shutdown_connections();
            http.join().await?;
            result?;
            Ok(())
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Keep the terminal's signing token out of child processes, including
    // ACP servers and tools. Do this before starting Tokio or any workers.
    let token = std::env::var_os("OSC7577_TOKEN");
    if token.is_some() {
        // SAFETY: main is still single-threaded at process entry.
        unsafe { std::env::remove_var("OSC7577_TOKEN") };
    }
    // Parse CLI arguments before constructing the multi-thread Tokio runtime and
    // spawning background workers so `--version`, `--help`, and invalid flags
    // exit without thread-pool startup overhead.
    let cli = Cli::parse();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async {
            kit::resilient_fs::start_recovery_worker();
            #[cfg(feature = "tui")]
            if let Some(token) = token.and_then(|t| t.into_string().ok()) {
                kit::tui::set_program_resume_token(token, cli.replayable);
            }
            let result = run_cli(cli).await;
            kit::flush_retry_log();
            // Finish synchronously: a detached task can be terminated with the process,
            // and timing out spawn_blocking would still make runtime teardown wait.
            kit::resilient_fs::finish_best_effort_recovery(kit::resilient_fs::best_effort_global());
            let recovery = kit::resilient_fs::finish_recovery(kit::resilient_fs::global());
            // Always attempt recovery, but preserve the original command error. The
            // recovery helper separately warns if accepted data remains undurable.
            result?;
            recovery?;
            Ok(())
        })
}

async fn run_cli(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    // Only auth and runtime commands poll this future. Init must not load the
    // config. Config commands edit TOML directly; sessions must not resolve
    // credentials or initialize telemetry.
    let initialize = async {
        let config = tokio::task::spawn_blocking(Config::load_default).await??;
        cli.request_budget_seconds
            .or(config.request_budget_seconds)
            .unwrap_or_default()
            .initialize()?;
        let openrouter_api_key =
            resolve_openrouter_api_key(cli.openrouter.openrouter_api_key.clone(), |name| {
                env::var(name).ok()
            });
        let telemetry_settings = config.telemetry_settings(
            &cli.telemetry,
            env::var(OTEL_ENDPOINT_ENV).ok(),
            env::var(OTEL_CAPTURE_MESSAGE_CONTENT_ENV).ok(),
            env::var(OTEL_TRACES_PROTOCOL_ENV).ok(),
            env::var(OTEL_PROTOCOL_ENV).ok(),
        )?;
        let _telemetry = kit::telemetry::init(&telemetry_settings)?;
        Ok::<_, Box<dyn std::error::Error>>((
            config,
            telemetry_settings,
            _telemetry,
            openrouter_api_key,
        ))
    };
    let terminal_auth_provider = cli
        .command
        .terminal_auth_login()
        .map(|(provider, _)| provider);
    match cli.command {
        Command::Gateway(args) => kit::gateway::run(args).await?,
        Command::Update { dry_run } => update::run(dry_run)?,
        Command::Init => {
            tokio::task::spawn_blocking(init_default_config).await??;
            if fs::global().status().pending_operations > 0 {
                eprintln!(
                    "Config initialized in memory only; persistence is pending and will not survive process termination."
                );
            }
            println!(
                "Kit {}\n\nlog in with your OpenAI, OpenRouter, or Speakeasy account, or set OPENROUTER_API_KEY to get started",
                env!("CARGO_PKG_VERSION")
            );
        }
        Command::Config { action } => {
            let output = tokio::task::spawn_blocking(move || {
                let home = env::var_os("HOME")
                    .filter(|home| !home.is_empty())
                    .ok_or_else(|| {
                        io::Error::other("HOME is not set; cannot access global config")
                    })?;
                let path = PathBuf::from(home).join(".kit/config.toml");
                match action {
                    ConfigAction::Get { key } => {
                        kit::config_editor::get(&path, key.as_deref()).map(Some)
                    }
                    ConfigAction::Set { key, value, string } => {
                        let value = if string {
                            toml::Value::String(value).to_string()
                        } else {
                            value
                        };
                        kit::config_editor::set(&path, &key, &value)?;
                        // One-shot edits cannot succeed with only an in-memory copy.
                        fs::finish_recovery(fs::global())?;
                        Ok(None)
                    }
                    ConfigAction::Unset { key } => {
                        kit::config_editor::unset(&path, &key)?;
                        fs::finish_recovery(fs::global())?;
                        Ok(None)
                    }
                }
            })
            .await??;
            if let Some(output) = output {
                print!("{output}");
                if !output.ends_with('\n') && !output.is_empty() {
                    println!();
                }
            }
        }
        Command::Sessions { action, root } => {
            let config = tokio::task::spawn_blocking(Config::load_default).await??;
            let root = config.root(root);
            match action {
                None => print!("{}", format_sessions(&kit::session::catalog(&root)?)),
                Some(SessionsAction::PrepareCursorDowngrade { session_id }) => {
                    kit::session::prepare_cursor_downgrade(&root, &session_id)?;
                    println!("Fork cursors for session {session_id} are ready for downgrade");
                }
                Some(SessionsAction::Rename {
                    session_id,
                    name,
                    clear,
                }) => {
                    let display_name = if clear { None } else { name.as_deref() };
                    kit::session::set_display_name(&root, &session_id, display_name)?;
                    if clear {
                        println!("Cleared name for session {session_id}");
                    } else if let Some(name) = name {
                        println!("Renamed session {session_id} to \"{}\"", name.trim());
                    }
                }
            }
        }
        Command::Usage {
            provider,
            credentials,
        } => {
            let (config, _settings, _telemetry, openrouter_api_key) = initialize.await?;
            let storage = credentials.storage(&config)?;
            let output = tokio::task::spawn_blocking(move || {
                kit::provider::usage::fetch_usage(
                    provider.as_deref(),
                    &storage,
                    openrouter_api_key.as_ref().map(|(key, _)| key),
                )
            })
            .await?
            .map_err(io::Error::other)?;
            println!("{output}");
        }
        Command::Auth {
            action,
            credentials,
        } => {
            let (config, _settings, _telemetry, openrouter_api_key) = initialize.await?;
            let storage = credentials.storage(&config)?;
            validate_auth_storage(&action, &storage)?;
            execute_auth(&action, storage, openrouter_api_key).await?;
        }
        Command::Hooks {
            action,
            root,
            credentials,
        } => {
            let (config, _settings, _telemetry, _openrouter_api_key) = initialize.await?;
            let storage = credentials.storage(&config)?;
            if matches!(action, HooksAction::Login { .. })
                && matches!(storage, CredentialStorage::Memory)
            {
                return Err(Box::new(io::Error::other(
                    "hook login cannot use memory credential storage; select --credential-store file --credential-dir <private-directory> or --credential-store keychain",
                )));
            }
            let root = config.root(root);
            let output = match action {
                HooksAction::List => kit::ahp::auth::list_hooks(&root, &storage).await,
                HooksAction::Status { hook_id } => {
                    kit::ahp::auth::hook_status(&root, hook_id.as_deref(), &storage).await
                }
                HooksAction::Login { hook_id, options } => {
                    kit::ahp::auth::hook_login(&root, &hook_id, &storage, options).await
                }
                HooksAction::Logout { hook_id } => {
                    kit::ahp::auth::hook_logout(&root, &hook_id, &storage).await
                }
            }
            .map_err(io::Error::other)?;
            print!("{output}");
        }
        Command::Serve {
            root,
            model,
            provider,
            reasoning_effort,
            execution_modes,
            a2a,
            remote_acp,
            structured_completion,
            http_health,
            http_allowed_origins,
            no_a2a,
            no_stdio,
            stdio_protocol_version,
            prefer_session_model,
            server_credential_file,
            mcp,
            terminal_auth_login: _,
            session_id,
            resume,
            force,
        } => {
            let (config, telemetry_settings, _telemetry, openrouter_api_key) = initialize.await?;
            if let Some(provider) = terminal_auth_provider {
                let action = AuthAction::Login { provider };
                let storage = mcp.credentials.storage(&config)?;
                validate_auth_storage(&action, &storage)?;
                execute_auth(&action, storage, openrouter_api_key).await?;
                return Ok(());
            }
            let root = config.root(root);
            let model_override = (model.is_some() || provider.is_some()) && !prefer_session_model;
            let model = config.model(model);
            let provider = config.provider(provider);
            let reasoning_effort = config.reasoning_effort(reasoning_effort);
            let a2a = config.a2a(a2a);
            let credential_storage = mcp.credentials.storage(&config)?;
            let (configured_mcp, explicit_mcp) = mcp.config_paths(&config)?;
            let plugins = config.plugin_runtime(&root).await?;
            let runtime = match session_id {
                Some(id) => {
                    kit::Runtime::with_session_provider_credentials_effort_and_openrouter_key(
                        &root,
                        model,
                        provider,
                        kit::runtime::SessionRequest { id, resume, force },
                        credential_storage.clone(),
                        reasoning_effort,
                        openrouter_api_key.as_ref().map(|(key, _)| key.clone()),
                    )?
                }
                None => kit::Runtime::new_with_provider_credentials_effort_and_openrouter_key(
                    &root,
                    model,
                    provider,
                    credential_storage.clone(),
                    reasoning_effort,
                    openrouter_api_key.as_ref().map(|(key, _)| key.clone()),
                )?,
            };
            let runtime = kit::Runtime::with_inference_providers(
                runtime,
                config.inference_providers.clone(),
            )?;
            let runtime = kit::Runtime::with_model_override(runtime, model_override)?;
            let runtime = kit::Runtime::with_execution_modes(
                runtime,
                config.mode_defaults(),
                execution_modes.overrides(),
            )?;
            let runtime = kit::Runtime::with_structured_completion(runtime, structured_completion)?;
            let runtime = kit::Runtime::with_compaction(runtime, config.compaction)?;
            let runtime = kit::Runtime::with_titles(runtime, config.titles)?;
            let runtime = match config.skill_poll_interval_seconds {
                Some(seconds) => kit::Runtime::with_skill_poll_interval(
                    runtime,
                    std::time::Duration::from_secs(seconds),
                )?,
                None => runtime,
            };
            let runtime = kit::Runtime::with_eval(runtime, config.experimental.eval)?;
            let runtime = kit::Runtime::with_ask_user(runtime, config.ask_user.unwrap_or(true))?;
            let runtime = kit::Runtime::with_fork_subagents(runtime, config.fork_subagents)?;
            let runtime = kit::Runtime::with_hooks(runtime)?;
            let runtime = kit::Runtime::with_plugin_runtime(runtime, plugins)?;
            let runtime = kit::Runtime::with_telemetry(runtime, telemetry_settings.clone())?;
            let (harnesses, default_harness) = config.harnesses()?;
            let runtime = kit::Runtime::with_acp_harnesses(runtime, harnesses, default_harness)?;
            let runtime = kit::Runtime::with_lazy_mcp_initialization(runtime)?;
            let runtime = if mcp.legacy_mcp_config {
                kit::Runtime::with_mcp_config(
                    runtime,
                    explicit_mcp.as_deref(),
                    Vec::new(),
                    true,
                    credential_storage,
                )
                .await?
            } else {
                kit::Runtime::with_mcp_sources(
                    runtime,
                    configured_mcp.as_deref(),
                    explicit_mcp.as_deref(),
                    Vec::new(),
                    true,
                    credential_storage,
                )
                .await?
            };
            let address = a2a.unwrap_or_else(|| "127.0.0.1:0".into());
            let serve_a2a = !no_a2a;
            let sessions = kit::protocols::acp::SessionRegistry::new();
            let http = kit::protocols::http::start_with_options(
                runtime.clone(),
                address,
                serve_a2a,
                remote_acp,
                server_credential_file.as_deref(),
                sessions.clone(),
                kit::protocols::http::HttpOptions {
                    health_endpoint: http_health,
                    allowed_origins: http_allowed_origins,
                },
            )
            .await?;
            let bound = http.address();
            if serve_a2a {
                eprintln!("A2A listening on {bound}");
            }
            if remote_acp {
                eprintln!("ACP v1/v2 listening on http://{bound}/acp");
                eprintln!("ACP v2 listening on http://{bound}/acp/v2");
            }
            supervise_serve(runtime, sessions, no_stdio, stdio_protocol_version, http).await?;
        }
        Command::Acp {
            protocol_version,
            root,
            model,
            provider,
            reasoning_effort,
            execution_modes,
            mcp,
            session_id,
            terminal_auth_login: _,
            resume,
            force,
            subagent_depth,
            subagent_parent_id,
            subagent_parent_name,
            ahp_parent_event_id,
        } => {
            let (config, telemetry_settings, _telemetry, openrouter_api_key) = initialize.await?;
            if let Some(provider) = terminal_auth_provider {
                let action = AuthAction::Login { provider };
                let storage = mcp.credentials.storage(&config)?;
                validate_auth_storage(&action, &storage)?;
                execute_auth(&action, storage, openrouter_api_key).await?;
                return Ok(());
            }
            let root = config.root(root);
            let model_override = model.is_some() || provider.is_some();
            let model = config.model(model);
            let provider = config.provider(provider);
            let reasoning_effort = config.reasoning_effort(reasoning_effort);
            let credential_storage = mcp.credentials.storage(&config)?;
            let (configured_mcp, explicit_mcp) = mcp.config_paths(&config)?;
            let plugins = config.plugin_runtime(&root).await?;
            let runtime = match session_id {
                Some(id) => {
                    kit::Runtime::with_session_provider_credentials_effort_and_openrouter_key(
                        &root,
                        model,
                        provider,
                        kit::runtime::SessionRequest { id, resume, force },
                        credential_storage.clone(),
                        reasoning_effort,
                        openrouter_api_key.as_ref().map(|(key, _)| key.clone()),
                    )?
                }
                None => kit::Runtime::new_with_provider_credentials_effort_and_openrouter_key(
                    &root,
                    model,
                    provider,
                    credential_storage.clone(),
                    reasoning_effort,
                    openrouter_api_key.as_ref().map(|(key, _)| key.clone()),
                )?,
            };
            let runtime = kit::Runtime::with_inference_providers(
                runtime,
                config.inference_providers.clone(),
            )?;
            let runtime = kit::Runtime::with_model_override(runtime, model_override)?;
            // Built-in subagents reload the same TOML file as their parent.
            let runtime = if subagent_depth == 0 {
                kit::Runtime::with_execution_modes(
                    runtime,
                    config.mode_defaults(),
                    execution_modes.overrides(),
                )?
            } else {
                runtime
            };
            let runtime = kit::Runtime::with_compaction(runtime, config.compaction)?;
            let runtime = kit::Runtime::with_titles(runtime, config.titles)?;
            let runtime = match config.skill_poll_interval_seconds {
                Some(seconds) => kit::Runtime::with_skill_poll_interval(
                    runtime,
                    std::time::Duration::from_secs(seconds),
                )?,
                None => runtime,
            };
            let runtime = kit::Runtime::with_eval(runtime, config.experimental.eval)?;
            let runtime = kit::Runtime::with_ask_user(runtime, config.ask_user.unwrap_or(true))?;
            let runtime = kit::Runtime::with_fork_subagents(runtime, config.fork_subagents)?;
            let runtime = kit::Runtime::with_hooks(runtime)?;
            let runtime = kit::Runtime::with_plugin_runtime(runtime, plugins)?;
            let runtime = kit::Runtime::with_telemetry(runtime, telemetry_settings.clone())?;
            let runtime = kit::Runtime::with_depth(runtime, subagent_depth)?;
            let runtime = kit::Runtime::with_subagent_parent_context(
                runtime,
                subagent_parent_id.zip(subagent_parent_name),
            )?;
            let runtime = kit::Runtime::with_hook_parent_event(runtime, ahp_parent_event_id)?;
            let (harnesses, default_harness) = config.harnesses()?;
            let runtime = kit::Runtime::with_acp_harnesses(runtime, harnesses, default_harness)?;
            let runtime = kit::Runtime::with_lazy_mcp_initialization(runtime)?;
            let runtime = if mcp.legacy_mcp_config {
                kit::Runtime::with_mcp_config(
                    runtime,
                    explicit_mcp.as_deref(),
                    Vec::new(),
                    true,
                    credential_storage,
                )
                .await?
            } else {
                kit::Runtime::with_mcp_sources(
                    runtime,
                    configured_mcp.as_deref(),
                    explicit_mcp.as_deref(),
                    Vec::new(),
                    true,
                    credential_storage,
                )
                .await?
            };
            match protocol_version {
                AcpProtocolVersion::V1 => kit::protocols::acp::serve(runtime).await?,
                AcpProtocolVersion::V2 => kit::protocols::acp::v2::serve(runtime).await?,
            }
        }
        Command::Prompt {
            root,
            model,
            provider,
            reasoning_effort,
            execution_modes,
            mcp,
            resume,
            force,
            prompt,
        } => {
            let (config, telemetry_settings, _telemetry, openrouter_api_key) = initialize.await?;
            let root = config.root(root);
            let model_override = model.is_some() || provider.is_some();
            let model = config.model(model);
            let provider = config.provider(provider);
            let reasoning_effort = config.reasoning_effort(reasoning_effort);
            let credential_storage = mcp.credentials.storage(&config)?;
            let (configured_mcp, explicit_mcp) = mcp.config_paths(&config)?;
            let plugins = config.plugin_runtime(&root).await?;
            let session_id = resume.clone().unwrap_or_else(kit::session::new_id);
            let runtime =
                kit::Runtime::with_session_provider_credentials_effort_and_openrouter_key(
                    &root,
                    model,
                    provider,
                    kit::runtime::SessionRequest {
                        id: session_id.clone(),
                        resume: resume.is_some(),
                        force,
                    },
                    credential_storage.clone(),
                    reasoning_effort,
                    openrouter_api_key.as_ref().map(|(key, _)| key.clone()),
                )?;
            let runtime = kit::Runtime::with_inference_providers(
                runtime,
                config.inference_providers.clone(),
            )?;
            let runtime = kit::Runtime::with_model_override(runtime, model_override)?;
            let runtime = kit::Runtime::with_execution_modes(
                runtime,
                config.mode_defaults(),
                execution_modes.overrides(),
            )?;
            let runtime = kit::Runtime::with_compaction(runtime, config.compaction)?;
            let runtime = kit::Runtime::with_titles(runtime, config.titles)?;
            let runtime = match config.skill_poll_interval_seconds {
                Some(seconds) => kit::Runtime::with_skill_poll_interval(
                    runtime,
                    std::time::Duration::from_secs(seconds),
                )?,
                None => runtime,
            };
            let runtime = kit::Runtime::with_eval(runtime, config.experimental.eval)?;
            let runtime = kit::Runtime::with_ask_user(runtime, config.ask_user.unwrap_or(true))?;
            let runtime = kit::Runtime::with_fork_subagents(runtime, config.fork_subagents)?;
            let runtime = kit::Runtime::with_hooks(runtime)?;
            let runtime = kit::Runtime::with_plugin_runtime(runtime, plugins)?;
            let runtime = kit::Runtime::with_telemetry(runtime, telemetry_settings.clone())?;
            let (harnesses, default_harness) = config.harnesses()?;
            let runtime = kit::Runtime::with_acp_harnesses(runtime, harnesses, default_harness)?;
            let runtime = kit::Runtime::with_lazy_mcp_initialization(runtime)?;
            let runtime = if mcp.legacy_mcp_config {
                kit::Runtime::with_mcp_config(
                    runtime,
                    explicit_mcp.as_deref(),
                    Vec::new(),
                    false,
                    credential_storage,
                )
                .await?
            } else {
                kit::Runtime::with_mcp_sources(
                    runtime,
                    configured_mcp.as_deref(),
                    explicit_mcp.as_deref(),
                    Vec::new(),
                    false,
                    credential_storage,
                )
                .await?
            };
            let cancellation = agentkit_core::CancellationController::new();
            let run = std::pin::pin!(
                runtime.run_persistent_interruptible(prompt, Some(cancellation.handle()),)
            );
            // Install the existing platform-specific signal listener only for
            // this CLI operation. Keep polling the owner through its cleanup.
            let signal = std::pin::pin!(termination_signal());
            let output = match select(signal, run).await {
                Either::Left((signal, run)) => {
                    cancellation.interrupt();
                    if signal.is_ok() {
                        eprintln!(
                            "Cancellation requested; waiting for owned work and credential/storage cleanup."
                        );
                    }
                    let result = run.await;
                    signal?;
                    result?
                }
                Either::Right((result, _)) => result?,
            };
            println!("{output}");
            println!("session_id: {session_id}");
        }
        #[cfg(feature = "tui")]
        Command::Tui {
            remote,
            remote_credential_file,
            remote_session,
            remote_no_replay,
            root,
            model,
            provider,
            reasoning_effort,
            execution_modes,
            a2a,
            mcp,
            resume,
            fork,
            force,
        } => {
            if let Some(url) = remote {
                let root = root.ok_or("--remote requires --root")?;
                let remote = kit::gateway::Remote {
                    url,
                    credential_file: remote_credential_file
                        .ok_or("--remote requires --remote-credential-file")?,
                    session: remote_session,
                    no_replay: remote_no_replay,
                };
                return kit::tui::run_remote(&root, &remote, &mut kit::tui::Stop::new()?).await;
            }
            let (config, telemetry_settings, _telemetry, openrouter_api_key) = initialize.await?;
            // The TUI child reloads this config, but validate profile names and
            // the selected reference before starting that subprocess.
            let _ = config.harnesses()?;
            let root = config.root(root);
            let mut stop = kit::tui::Stop::new()?;
            let initial_session = match (resume, fork) {
                (Some(None), None) => match kit::tui::pick_session(&root, &mut stop).await? {
                    Some(id) => kit::tui::InitialSession::Resume(id),
                    None => return Ok(()),
                },
                (Some(Some(id)), None) => kit::tui::InitialSession::Resume(id),
                (None, Some(None)) => match kit::tui::pick_session_with_mode(
                    &root,
                    kit::tui::StartupPickerMode::Fork,
                    &mut stop,
                )
                .await?
                {
                    Some(id) => kit::tui::InitialSession::Fork(id),
                    None => return Ok(()),
                },
                (None, Some(Some(id))) => kit::tui::InitialSession::Fork(id),
                (None, None) => kit::tui::InitialSession::New,
                (Some(_), Some(_)) => {
                    return Err("--resume and --fork cannot be used together".into());
                }
            };
            let model_override = model.is_some() || provider.is_some();
            let model = config.model(model);
            let provider = config.provider(provider);
            let reasoning_effort = config.reasoning_effort(reasoning_effort);
            let a2a = config.a2a(a2a);
            let credential_storage = mcp.credentials.storage(&config)?;
            let (_, explicit_mcp) = mcp.config_paths(&config)?;
            let prepared = stop
                .until(async {
                    let config_path = config.config_path.clone();
                    tokio::task::spawn_blocking(move || {
                        if let Some(path) = config_path {
                            fs::global().require_disk(path)?;
                        }
                        Ok::<_, io::Error>(())
                    })
                    .await??;
                    Ok::<_, Box<dyn std::error::Error>>(())
                })
                .await;
            let Some(prepared) = prepared else {
                return Ok(());
            };
            prepared?;
            kit::tui::run_with_initial_session(
                &root,
                &model,
                provider,
                reasoning_effort,
                a2a.as_deref(),
                explicit_mcp.as_deref(),
                &credential_storage,
                &telemetry_settings,
                openrouter_api_key.as_ref().map(|(key, _)| key),
                initial_session,
                force,
                model_override,
                &mut stop,
                execution_modes.overrides(),
            )
            .await?
        }
    }
    Ok(())
}

// Real disk fault boundary, compiled only for tests.
#[cfg(test)]
#[path = "../tests/support/capacity.rs"]
mod capacity;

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
    use std::{fs, io, path::PathBuf, sync::Arc, time::Duration};

    use kit::tools::CredentialStorage;

    use super::{
        AuthAction, AuthProvider, Cli, Command, Config, CredentialArgs, CredentialStoreKind,
        McpArgs, OTEL_CAPTURE_MESSAGE_CONTENT_ENV, OTEL_TRACES_PROTOCOL_ENV, ReasoningEffortArg,
        SessionsAction, format_sessions, init_config, resolve_openrouter_api_key,
        supervise_serve_with_trigger, validate_auth_storage,
    };

    #[test]
    fn usage_command_accepts_optional_provider_and_credential_overrides() {
        for provider in [
            None,
            Some("openai"),
            Some("openrouter"),
            Some("openai-subscription"),
        ] {
            let mut args = vec!["kit", "usage"];
            if let Some(provider) = provider {
                args.push(provider);
            }
            args.extend([
                "--credential-store",
                "file",
                "--credential-dir",
                "/tmp/usage-credentials",
            ]);
            let cli = Cli::try_parse_from(args).unwrap();
            let Command::Usage {
                provider: parsed,
                credentials,
            } = cli.command
            else {
                panic!("expected usage command");
            };
            assert_eq!(parsed.as_deref(), provider);
            assert!(matches!(
                credentials.storage(&Config::default()).unwrap(),
                CredentialStorage::Filesystem(path) if path == std::path::Path::new("/tmp/usage-credentials")
            ));
        }
        assert!(Cli::try_parse_from(["kit", "usage", "openai", "extra"]).is_err());
        assert!(Cli::try_parse_from(["kit", "usage", "typesafe"]).is_err());
    }

    #[cfg(feature = "tui")]
    #[test]
    fn remote_tui_requires_explicit_gateway_credentials_and_root() {
        let base = [
            "kit",
            "tui",
            "--remote",
            "https://gateway.example",
            "--remote-credential-file",
            "/client/credential",
            "--root",
            "/server/project",
        ];
        let mut args = base.to_vec();
        args.extend(["--remote-session", "s-remote"]);
        let cli = Cli::try_parse_from(args).unwrap();
        let Command::Tui {
            remote,
            remote_credential_file,
            remote_session,
            remote_no_replay,
            root,
            resume,
            ..
        } = cli.command
        else {
            panic!("expected tui command");
        };
        assert_eq!(remote.as_deref(), Some("https://gateway.example"));
        assert_eq!(
            remote_credential_file.as_deref(),
            Some(std::path::Path::new("/client/credential"))
        );
        assert_eq!(remote_session.as_deref(), Some("s-remote"));
        assert!(!remote_no_replay);
        assert_eq!(
            root.as_deref(),
            Some(std::path::Path::new("/server/project"))
        );
        assert!(resume.is_none());
        for flag in ["--remote-credential-file", "--root"] {
            let mut args = base.to_vec();
            let index = args.iter().position(|arg| *arg == flag).unwrap();
            args.drain(index..index + 2);
            assert!(Cli::try_parse_from(args).is_err());
        }
        for extra in [
            vec!["--resume"],
            vec!["--model", "local-model"],
            vec!["--provider", "openai"],
            vec!["--ultra"],
            vec!["--persistent=false"],
        ] {
            let mut args = base.to_vec();
            args.extend(extra);
            assert!(Cli::try_parse_from(args).is_err());
        }
        assert!(Cli::try_parse_from(["kit", "tui", "--remote-session", "s-remote"]).is_err());
    }

    #[cfg(feature = "tui")]
    #[test]
    fn remote_no_replay_requires_an_explicit_remote_session() {
        let base = [
            "kit",
            "tui",
            "--remote",
            "https://gateway.example",
            "--remote-credential-file",
            "/client/credential",
            "--root",
            "/server/project",
        ];
        for args in [vec!["kit", "tui"], base.to_vec()] {
            let cli = Cli::try_parse_from(args).unwrap();
            let Command::Tui {
                remote_no_replay, ..
            } = cli.command
            else {
                panic!("expected tui command");
            };
            assert!(!remote_no_replay);
        }
        for extra in [
            vec!["--remote-no-replay"],
            vec!["--remote-session", "s-remote", "--remote-no-replay"],
        ] {
            let mut args = vec!["kit", "tui"];
            args.extend(extra);
            assert!(Cli::try_parse_from(args).is_err());
        }
        let mut args = base.to_vec();
        args.push("--remote-no-replay");
        assert!(Cli::try_parse_from(args.clone()).is_err());
        args.extend(["--remote-session", "s-remote"]);
        let cli = Cli::try_parse_from(args).unwrap();
        let Command::Tui {
            remote_no_replay,
            remote_session,
            ..
        } = cli.command
        else {
            panic!("expected tui command");
        };
        assert!(remote_no_replay);
        assert_eq!(remote_session.as_deref(), Some("s-remote"));
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tui_resume_only_replays_supported_launches() {
        for args in [
            vec!["--credential-store", "file", "--credential-dir", "keys"],
            vec!["--mcp-config", "servers.json"],
            vec!["--model", "custom"],
            vec!["--openrouter-api-key", "private"],
        ] {
            let cli = Cli::try_parse_from(["kit", "tui"].into_iter().chain(args)).unwrap();
            assert!(!cli.replayable);
        }
        assert!(
            !Cli::try_parse_from(["kit", "--request-budget-seconds", "20", "tui"])
                .unwrap()
                .replayable
        );
        assert!(
            Cli::try_parse_from(["kit", "tui", "--root", "/tmp", "--resume=-draft"])
                .unwrap()
                .replayable
        );
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tui_resume_forms_preserve_direct_and_normal_startup() {
        for (args, expected, expected_force) in [
            (vec!["kit", "tui"], None, false),
            (vec!["kit", "tui", "--resume"], Some(None), false),
            (
                vec!["kit", "tui", "--resume=-draft"],
                Some(Some("-draft".to_string())),
                false,
            ),
            (vec!["kit", "tui", "--resume", "--force"], Some(None), true),
            (
                vec!["kit", "tui", "--resume", "s-example"],
                Some(Some("s-example".to_string())),
                false,
            ),
            (
                vec!["kit", "tui", "--resume", "s-example", "--force"],
                Some(Some("s-example".to_string())),
                true,
            ),
        ] {
            let cli = Cli::try_parse_from(args).unwrap();
            let Command::Tui { resume, force, .. } = cli.command else {
                panic!("expected TUI")
            };
            assert_eq!(resume, expected);
            assert_eq!(force, expected_force);
        }
        assert!(Cli::try_parse_from(["kit", "tui", "--force"]).is_err());
        assert!(Cli::try_parse_from(["kit", "prompt", "hello", "--resume"]).is_err());
        let help = Cli::try_parse_from(["kit", "tui", "--help"])
            .err()
            .unwrap()
            .to_string();
        assert!(help.contains("--resume [<RESUME>]"));
        assert!(help.contains("--fork [<SESSION_ID>]"));
        assert!(help.contains("session picker without an ID"));
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tui_fork_flag_supports_picker_and_id_and_rejects_conflicts() {
        for (args, expected) in [
            (vec!["kit", "tui", "--fork"], Some(None)),
            (
                vec!["kit", "tui", "--fork", "session-1"],
                Some(Some("session-1".to_string())),
            ),
            (
                vec!["kit", "tui", "--fork=-draft"],
                Some(Some("-draft".to_string())),
            ),
        ] {
            let cli = Cli::try_parse_from(args).unwrap();
            assert!(cli.replayable);
            let Command::Tui { fork, resume, .. } = cli.command else {
                panic!("expected TUI");
            };
            assert_eq!(fork, expected);
            assert!(resume.is_none());
        }
        for conflicting in [
            vec!["kit", "tui", "--fork", "s1", "--resume", "s2"],
            vec!["kit", "tui", "--fork", "s1", "--force"],
            vec![
                "kit",
                "tui",
                "--fork",
                "s1",
                "--remote",
                "https://gateway.example",
                "--remote-credential-file",
                "/tmp/cred",
                "--root",
                "/tmp",
            ],
        ] {
            assert!(Cli::try_parse_from(conflicting).is_err());
        }
    }

    #[test]
    fn config_titles_defaults_migration_and_writer() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        for text in ["", "model = 'gpt-5.4'", "[titles]"] {
            fs::write(&path, text).unwrap();
            let config = Config::load(&path).unwrap();
            assert!(config.titles.enabled);
            assert!(!config.titles.cross_provider_fallback);
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert_eq!(super::migrate_config(migrated.clone()), migrated);
        }
        kit::config_editor::set(&path, "titles.cross_provider_fallback", "true").unwrap();
        assert!(Config::load(&path).unwrap().titles.enabled);
        kit::config_editor::set(&path, "titles.enabled", "false").unwrap();
        let config = Config::load(&path).unwrap();
        assert!(!config.titles.enabled);
        assert!(config.titles.cross_provider_fallback);
        kit::config_editor::unset(&path, "titles.enabled").unwrap();
        assert!(Config::load(&path).unwrap().titles.enabled);
        for text in [
            "titles = false",
            "[titles]\nenabled = 1",
            "[titles]\ncross_provider_fallback = 'true'",
            "[titles]\nenable = false",
        ] {
            fs::write(&path, text).unwrap();
            assert!(Config::load(&path).is_err(), "{text}");
        }
    }

    #[test]
    fn config_compaction_defaults_migration_and_writer() {
        use kit::compaction::policy::CompactionConfig;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        assert_eq!(Config::default().compaction, CompactionConfig::default());
        assert_eq!(
            Config::load(&path).unwrap().compaction,
            CompactionConfig::default()
        );
        for text in [
            "",
            "model = 'gpt-5.4'",
            "[compaction]",
            "mcp_credential_store = 'file'\ncredential_store = 'memory'\n[compaction]\nthreshold_percent = 55\nmax_context_tokens = 200000",
        ] {
            fs::write(&path, text).unwrap();
            let config = Config::load(&path).unwrap();
            let expected = if text.contains("55") { 55 } else { 80 };
            assert_eq!(config.compaction.threshold_percent, expected);
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert_eq!(super::migrate_config(migrated.clone()), migrated);
            if expected == 55 {
                assert_eq!(config.compaction.max_context_tokens, Some(200_000));
                assert!(matches!(
                    config.credential_store,
                    Some(CredentialStoreKind::Memory)
                ));
            }
        }
        kit::config_editor::set(&path, "compaction.threshold_percent", "60").unwrap();
        let config = Config::load(&path).unwrap();
        assert_eq!(config.compaction.threshold_percent, 60);
        assert_eq!(config.compaction.max_context_tokens, Some(200_000));
        kit::config_editor::unset(&path, "compaction.threshold_percent").unwrap();
        assert_eq!(
            Config::load(&path).unwrap().compaction.threshold_percent,
            80
        );
        kit::config_editor::unset(&path, "compaction").unwrap();
        assert_eq!(
            Config::load(&path).unwrap().compaction,
            CompactionConfig::default()
        );
        fs::write(&path, super::initial_config(directory.path())).unwrap();
        assert_eq!(
            Config::load(&path).unwrap().compaction,
            CompactionConfig::default()
        );
    }

    #[test]
    fn config_compaction_ignores_and_preserves_unknown_keys() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        let text = "[compaction]\nthreshold_percent = 55\nfuture = { enabled = true }\n";
        fs::write(&path, text).unwrap();
        assert_eq!(
            Config::load(&path).unwrap().compaction.threshold_percent,
            55
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), text);
        kit::config_editor::set(&path, "compaction.threshold_percent", "60").unwrap();
        let edited = fs::read_to_string(&path).unwrap();
        let document: toml::Value = toml::from_str(&edited).unwrap();
        assert_eq!(
            document["compaction"]["future"]["enabled"].as_bool(),
            Some(true)
        );
        assert_eq!(
            Config::load(&path).unwrap().compaction.threshold_percent,
            60
        );
        let invalid = text.replace("55", "0");
        fs::write(&path, &invalid).unwrap();
        assert!(Config::load(&path).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), invalid);
    }

    #[test]
    fn config_compaction_rejects_invalid_policy_without_rewriting() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        for text in [
            "compaction = 1",
            "compaction = []",
            "[compaction]\nthreshold_percent = 0",
            "[compaction]\nthreshold_percent = 100",
            "[compaction]\nmax_context_tokens = 0",
            "[compaction]\nprecompute_margin_percent = 101",
            "[compaction]\nprecompute_margin_tokens = -1",
        ] {
            fs::write(&path, text).unwrap();
            assert!(toml::from_str::<Config>(text).is_err(), "{text}");
            let error = Config::load(&path).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
        }
    }

    #[test]
    fn config_experimental_eval_defaults_strict_and_writer() {
        assert!(!Config::default().experimental.eval);
        for (text, expected) in [
            ("", false),
            ("[experimental]", false),
            ("[experimental]\neval = true", true),
            ("[experimental]\neval = false", false),
            ("[experimental]\nfuture = true", false),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("config.toml");
            std::fs::write(&path, text).unwrap();
            assert_eq!(Config::load(&path).unwrap().experimental.eval, expected);
            kit::config_editor::set(&path, "experimental.eval", "true").unwrap();
            assert!(Config::load(&path).unwrap().experimental.eval);
            kit::config_editor::unset(&path, "experimental.eval").unwrap();
            assert!(!Config::load(&path).unwrap().experimental.eval);
        }
        for value in ["'true'", "1", "[]", "{}"] {
            let text = format!("[experimental]\neval = {value}");
            assert!(toml::from_str::<Config>(&text).is_err());
        }
    }

    #[test]
    fn config_skill_poll_interval_defaults_and_strict_integer() {
        assert_eq!(Config::default().skill_poll_interval_seconds, None);
        for (text, expected) in [
            ("", 5),
            ("skill_poll_interval_seconds = 5", 5),
            ("skill_poll_interval_seconds = 0", 0),
            ("skill_poll_interval_seconds = 60", 60),
        ] {
            let config: Config = toml::from_str(text).unwrap();
            assert_eq!(config.skill_poll_interval_seconds.unwrap_or(5), expected);
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("config.toml");
            fs::write(&path, text).unwrap();
            assert_eq!(
                Config::load(&path).unwrap().skill_poll_interval_seconds,
                config.skill_poll_interval_seconds
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert_eq!(
                migrated["skill_poll_interval_seconds"].as_integer(),
                Some(expected as i64)
            );
            assert_eq!(super::migrate_config(migrated.clone()), migrated);
        }
        for value in ["-1", "'5'", "5.0", "true", "[]", "{}"] {
            let text = format!("skill_poll_interval_seconds = {value}");
            assert!(toml::from_str::<Config>(&text).is_err(), "{text}");
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("config.toml");
            fs::write(&path, &text).unwrap();
            assert!(Config::load(&path).is_err(), "{text}");
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
        }
    }

    #[test]
    fn config_skill_poll_interval_writer_preserves_settings() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        fs::write(
            &path,
            "# preserved\nfuture = 'keep'\nskill_poll_interval_seconds = 0 # disabled\n",
        )
        .unwrap();
        kit::config_editor::set(&path, "model", "'new'").unwrap();
        assert!(
            fs::read_to_string(&path)
                .unwrap()
                .contains("skill_poll_interval_seconds = 0 # disabled")
        );
        for seconds in [0, 5, 60] {
            kit::config_editor::set(&path, "skill_poll_interval_seconds", &seconds.to_string())
                .unwrap();
            assert_eq!(
                Config::load(&path).unwrap().skill_poll_interval_seconds,
                Some(seconds)
            );
        }
        kit::config_editor::unset(&path, "skill_poll_interval_seconds").unwrap();
        assert_eq!(
            Config::load(&path).unwrap().skill_poll_interval_seconds,
            None
        );
        let updated = fs::read_to_string(&path).unwrap();
        assert!(!updated.contains("skill_poll_interval_seconds"));
        assert!(updated.starts_with("# preserved\n"));
        assert!(updated.contains("future = 'keep'"));
    }

    #[test]
    fn config_ask_user_defaults_and_strict_boolean() {
        assert!(Config::default().ask_user.unwrap_or(true));
        for (text, expected) in [
            ("", true),
            ("ask_user = true", true),
            ("ask_user = false", false),
        ] {
            let config: Config = toml::from_str(text).unwrap();
            assert_eq!(config.ask_user.unwrap_or(true), expected);
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("config.toml");
            fs::write(&path, text).unwrap();
            assert_eq!(
                Config::load(&path).unwrap().ask_user.unwrap_or(true),
                expected
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert_eq!(migrated["ask_user"].as_bool(), Some(expected));
            assert_eq!(super::migrate_config(migrated.clone()), migrated);
        }
        for value in ["'true'", "1", "0.0", "[]", "{}"] {
            let text = format!("ask_user = {value}");
            assert!(toml::from_str::<Config>(&text).is_err(), "{text}");
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("config.toml");
            fs::write(&path, &text).unwrap();
            assert!(Config::load(&path).is_err(), "{text}");
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
        }
    }

    #[test]
    fn config_fork_subagents_defaults_off_and_requires_a_boolean() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        assert!(!Config::default().fork_subagents);
        for (text, expected) in [
            ("", false),
            ("fork_subagents = false", false),
            ("fork_subagents = true", true),
        ] {
            fs::write(&path, text).unwrap();
            assert_eq!(Config::load(&path).unwrap().fork_subagents, expected);
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert_eq!(super::migrate_config(migrated.clone()), migrated);
        }
        fs::write(&path, "fork_subagents = 'true'").unwrap();
        assert!(Config::load(&path).is_err());
    }

    #[test]
    fn config_ask_user_writer_preserves_settings() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        fs::write(
            &path,
            "# preserved\nask_user = false # opt out\nmodel = 'old'\nfuture = 'keep'\n",
        )
        .unwrap();
        kit::config_editor::set(&path, "model", "'new'").unwrap();
        let updated = fs::read_to_string(&path).unwrap();
        assert!(updated.contains("ask_user = false # opt out"));
        assert!(updated.starts_with("# preserved\n"));
        assert!(!Config::load(&path).unwrap().ask_user.unwrap_or(true));
        kit::config_editor::set(&path, "ask_user", "true").unwrap();
        assert!(Config::load(&path).unwrap().ask_user.unwrap_or(true));
        kit::config_editor::set(&path, "ask_user", "false").unwrap();
        assert!(!Config::load(&path).unwrap().ask_user.unwrap_or(true));
        kit::config_editor::unset(&path, "ask_user").unwrap();
        assert!(Config::load(&path).unwrap().ask_user.unwrap_or(true));
        let updated = fs::read_to_string(&path).unwrap();
        assert!(!updated.contains("ask_user"));
        assert!(updated.contains("future = 'keep'"));
        assert!(updated.contains("model = 'new'"));
    }

    #[test]
    fn config_experimental_ignores_legacy_voice_key() {
        for text in [
            "",
            "[experimental]",
            "[experimental]\nvoice = true",
            "[experimental]\nvoice = false",
            "[experimental]\nfuture = true",
        ] {
            let config: Config = toml::from_str(text).unwrap();
            assert!(!config.experimental.eval);
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("config.toml");
            fs::write(&path, text).unwrap();
            assert!(!Config::load(&path).unwrap().experimental.eval);
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert_eq!(super::migrate_config(migrated.clone()), migrated);
        }
        for text in ["experimental = true", "experimental = []"] {
            assert!(toml::from_str::<Config>(text).is_err(), "{text}");
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("config.toml");
            fs::write(&path, text).unwrap();
            assert!(Config::load(&path).is_err(), "{text}");
        }
    }

    #[test]
    fn request_budget_cli_and_config() {
        assert!(
            Cli::try_parse_from(["kit", "prompt", "hello"])
                .unwrap()
                .request_budget_seconds
                .is_none()
        );
        let cli =
            Cli::try_parse_from(["kit", "prompt", "--request-budget-seconds", "300", "hello"])
                .unwrap();
        assert_eq!(cli.request_budget_seconds.unwrap().seconds(), 300);
        for invalid in ["0", "3601", "-1", "abc", "1.5"] {
            assert!(
                Cli::try_parse_from([
                    "kit",
                    "prompt",
                    "--request-budget-seconds",
                    invalid,
                    "hello"
                ])
                .is_err()
            );
            assert!(
                toml::from_str::<Config>(&format!("request_budget_seconds = {invalid}")).is_err()
            );
        }
        let config: Config = toml::from_str("request_budget_seconds = 300").unwrap();
        assert_eq!(config.request_budget_seconds.unwrap().seconds(), 300);
        assert!(Config::default().request_budget_seconds.is_none());
    }

    #[test]
    fn cli_builder_preserves_help_version_and_hidden_flags() {
        for path in [
            vec![],
            vec!["init"],
            vec!["config"],
            vec!["config", "get"],
            vec!["config", "set"],
            vec!["config", "unset"],
            vec!["auth"],
            vec!["auth", "login"],
            vec!["auth", "status"],
            vec!["auth", "logout"],
            vec!["sessions"],
            vec!["sessions", "rename"],
            vec!["sessions", "prepare-cursor-downgrade"],
            vec!["serve"],
            vec!["acp"],
            vec!["prompt"],
            #[cfg(feature = "tui")]
            vec!["tui"],
        ] {
            for flag in ["--help", "-h"] {
                let args = std::iter::once("kit")
                    .chain(path.iter().copied())
                    .chain([flag]);
                let error = Cli::try_parse_from(args).err().unwrap();
                assert_eq!(error.kind(), clap::error::ErrorKind::DisplayHelp);
                let help = error.to_string();
                assert!(!help.contains("--internal-"));
                assert!(!help.contains("--terminal-auth-login"));
                assert!(!help.contains("--subagent-"));
                assert!(!help.contains("--stdio-protocol-version"));
            }
        }
        for flag in ["--version", "-V"] {
            let error = Cli::try_parse_from(["kit", flag]).err().unwrap();
            assert_eq!(error.kind(), clap::error::ErrorKind::DisplayVersion);
            assert_eq!(
                error.to_string(),
                format!("kit {}\n", env!("CARGO_PKG_VERSION"))
            );
        }
        assert_eq!(
            Cli::try_parse_from(["kit", "--invalid-flag"])
                .err()
                .unwrap()
                .kind(),
            clap::error::ErrorKind::UnknownArgument,
        );
    }

    #[test]
    fn cli_builder_preserves_defaults_and_alias_values() {
        let cli = Cli::try_parse_from(["kit", "serve", "--http", "127.0.0.1:0"]).unwrap();
        let Command::Serve {
            a2a,
            stdio_protocol_version,
            prefer_session_model,
            remote_acp,
            structured_completion,
            no_a2a,
            no_stdio,
            resume,
            force,
            mcp,
            ..
        } = cli.command
        else {
            panic!("expected serve command");
        };
        assert_eq!(a2a.as_deref(), Some("127.0.0.1:0"));
        assert!(matches!(
            stdio_protocol_version,
            super::AcpProtocolVersion::V1
        ));
        assert!(!remote_acp && !no_a2a && !no_stdio && !resume && !force);
        assert!(!structured_completion);
        let structured = Cli::try_parse_from(["kit", "serve", "--structured-completion"]).unwrap();
        assert!(matches!(
            structured.command,
            Command::Serve {
                structured_completion: true,
                ..
            }
        ));
        assert!(!prefer_session_model);
        assert!(!mcp.no_configured_mcp_config && !mcp.legacy_mcp_config);
        assert!(mcp.credentials.credential_store.is_none());
        let cli = Cli::try_parse_from(["kit", "acp"]).unwrap();
        let Command::Acp {
            protocol_version,
            subagent_depth,
            ..
        } = cli.command
        else {
            panic!("expected acp command");
        };
        assert!(matches!(protocol_version, super::AcpProtocolVersion::V1));
        assert_eq!(subagent_depth, 0);
    }

    #[test]
    fn cli_extraction_rejects_missing_required_values() {
        let command = Cli::command();
        let mut matches = command
            .try_get_matches_from(["kit", "prompt", "hello"])
            .unwrap();
        let (_, mut prompt) = matches.remove_subcommand().unwrap();
        assert_eq!(
            prompt
                .try_remove_one::<String>("prompt")
                .unwrap()
                .as_deref(),
            Some("hello")
        );
        let error = super::required_arg::<String>(&prompt, "prompt").unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );
        assert_eq!(
            Command::from_matches(&matches).err().unwrap().kind(),
            clap::error::ErrorKind::MissingSubcommand,
        );
        assert!(error.to_string().contains("prompt"));

        let matches = clap::Command::new("kit")
            .arg(clap::Arg::new("prompt").value_parser(clap::value_parser!(usize)))
            .try_get_matches_from(["kit", "1"])
            .unwrap();
        assert_eq!(
            super::required_arg::<String>(&matches, "prompt")
                .unwrap_err()
                .kind(),
            clap::error::ErrorKind::InvalidValue
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn config_symlink_loads_and_initializes_plugins() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("settings.toml");
        let link = directory.path().join("config.toml");
        fs::write(&target, "model = \"gpt-5.6-sol\"\n[plugins]\n").unwrap();
        std::os::unix::fs::symlink("settings.toml", &link).unwrap();
        let config = Config::load(&link).unwrap();
        assert_eq!(config.config_path.as_deref(), Some(link.as_path()));
        assert!(
            config
                .plugin_runtime(directory.path())
                .await
                .unwrap()
                .is_some()
        );
        fs::write(&target, "invalid TOML [").unwrap();
        assert!(Config::load(&link).is_err());
        assert!(config.plugin_runtime(directory.path()).await.is_err());
    }

    #[test]
    fn partial_subagent_config_defaults_without_rewriting_or_losing_policies() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        let source = "[acp.claude]\ncommand = 'true'\n[subagent.harnesses.\"acp.claude\".models]\nfable = 'example-model'\n";
        fs::write(&path, source).unwrap();
        let config = Config::load(&path).unwrap();
        assert_eq!(config.harnesses().unwrap().1, kit::BUILTIN_HARNESS);
        assert_eq!(
            config.subagent.unwrap().harnesses["acp.claude"].models["fable"],
            "example-model"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), source);
        let table: toml::Table = toml::from_str(source).unwrap();
        let migrated = super::migrate_config(table);
        assert_eq!(super::migrate_config(migrated.clone()), migrated);

        kit::config_editor::set(&path, "subagent.harness", "acp.claude").unwrap();
        let repaired = Config::load(&path).unwrap();
        assert_eq!(repaired.harnesses().unwrap().1, "acp.claude");
        assert_eq!(
            repaired.subagent.unwrap().harnesses["acp.claude"].models["fable"],
            "example-model"
        );
        kit::config_editor::unset(&path, "subagent.harness").unwrap();
        assert_eq!(
            Config::load(&path).unwrap().harnesses().unwrap().1,
            kit::BUILTIN_HARNESS
        );
        fs::write(&path, "[subagent]\n").unwrap();
        assert_eq!(
            Config::load(&path).unwrap().harnesses().unwrap().1,
            kit::BUILTIN_HARNESS
        );
    }

    #[test]
    fn partial_subagent_config_preserves_malformed_config_errors() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        for source in [
            "subagent = 42",
            "[subagent]\nharness = 42",
            "[subagent]\nharnesses = 42",
            "[subagent]\nnames = ['Scout']",
            "[subagent.harnesses.\"acp.kit\".models]\nfable = 42",
            "model = 42\n[subagent]",
            "[acp.claude]\ncommand = 42\n[subagent]",
            "[subagent",
        ] {
            fs::write(&path, source).unwrap();
            assert_eq!(
                Config::load(&path).unwrap_err().kind(),
                io::ErrorKind::InvalidData,
                "{source}"
            );
        }
        fs::write(&path, "[subagent]\nharness = 'acp.missing'").unwrap();
        assert!(Config::load(&path).unwrap().harnesses().is_err());
        fs::write(&path, "[subagent.harnesses.\"acp.kit\"]\nallow_model_overrides = ['sonnet']\nmodels = {review = 'opus'}").unwrap();
        assert!(Config::load(&path).unwrap().harnesses().is_err());
    }

    #[test]
    fn subagent_names_are_rejected_as_unknown_configuration() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        fs::write(
            &path,
            "[subagent]\nharness = \"acp.kit\"\nnames = [\"Scout\"]\n",
        )
        .unwrap();

        let error = Config::load(&path).expect_err("removed names key must fail config loading");
        assert!(error.to_string().contains("unknown field `names`"));
    }

    #[tokio::test]
    async fn missing_config_path_can_start_empty_and_reload_plugins_later() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("missing-config.toml");
        let config = Config::load(&path).unwrap();
        assert_eq!(config.config_path.as_deref(), Some(path.as_path()));
        let plugins = config
            .plugin_runtime(directory.path())
            .await
            .unwrap()
            .expect("an exact missing config path still supports live reload");
        assert!(plugins.snapshot().package_roots.is_empty());
    }

    #[test]
    fn config_accepts_anthropic_without_changing_existing_provider_defaults() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        for provider in [
            "openai-subscription",
            "openrouter",
            "speakeasy",
            "anthropic",
        ] {
            fs::write(
                &path,
                format!("provider = {provider:?}\nmodel = \"claude-sonnet-4-6\"\n"),
            )
            .unwrap();
            let config = Config::load(&path).unwrap();
            assert_eq!(config.provider(None).as_str(), provider);
        }
        fs::write(&path, "provider = \"unknown\"\n").unwrap();
        assert!(Config::load(&path).is_err());
        fs::write(&path, "").unwrap();
        assert_eq!(
            Config::load(&path).unwrap().provider(None),
            kit::ProviderKind::OpenAiSubscription
        );
    }

    #[test]
    fn execution_modes_use_independent_boolean_defaults() {
        let args = super::ExecutionModeArgs::default();
        for (text, ultra, persistent) in [
            ("", false, false),
            ("ultra = true", true, false),
            ("persistent = true", false, true),
            ("ultra = false\npersistent = true", false, true),
        ] {
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert_eq!(super::migrate_config(migrated.clone()), migrated);
            let config: Config = migrated.try_into().unwrap();
            assert_eq!(
                args.overrides().apply(config.mode_defaults()),
                kit::ExecutionModes { ultra, persistent }
            );
        }
        for text in [r#"ultra = "true""#, "persistent = 1"] {
            let migrated = super::migrate_config(toml::from_str(text).unwrap());
            assert!(migrated.try_into::<Config>().is_err());
        }
    }

    #[test]
    fn execution_mode_flags_override_config_without_consuming_the_prompt() {
        let config: Config = toml::from_str("ultra = true\npersistent = true").unwrap();
        let defaults = Config::default();
        for command in [
            "serve",
            "acp",
            "prompt",
            #[cfg(feature = "tui")]
            "tui",
        ] {
            for (config, flags, ultra, persistent) in [
                (&config, vec![], true, true),
                (&config, vec!["--ultra=false"], false, true),
                (&config, vec!["--persistent=false"], true, false),
                (&defaults, vec!["--ultra", "--persistent"], true, true),
            ] {
                let mut argv = vec!["kit", command, "--reasoning-effort", "high"];
                argv.extend(flags);
                if command == "prompt" {
                    argv.push("hello");
                }
                let cli = Cli::try_parse_from(argv).unwrap();
                let modes = match cli.command {
                    Command::Serve {
                        execution_modes, ..
                    }
                    | Command::Acp {
                        execution_modes, ..
                    }
                    | Command::Prompt {
                        execution_modes, ..
                    } => execution_modes,
                    #[cfg(feature = "tui")]
                    Command::Tui {
                        execution_modes, ..
                    } => execution_modes,
                    _ => panic!("unexpected command"),
                };
                assert_eq!(
                    modes.overrides().apply(config.mode_defaults()),
                    kit::ExecutionModes { ultra, persistent }
                );
            }
        }
        assert!(Cli::try_parse_from(["kit", "serve", "--ultra=bad"]).is_err());
    }

    #[test]
    fn reasoning_effort_accepts_model_ids_and_explicit_default() {
        let config: Config = toml::from_str(r#"reasoning_effort = "xhigh""#).unwrap();
        assert_eq!(config.reasoning_effort(None).unwrap().as_str(), "xhigh");
        for (id, expected) in [
            ("new_level", Some("new_level")),
            ("default", Some("default")),
            ("auto", None),
        ] {
            let cli = Cli::try_parse_from(["kit", "serve", "--reasoning-effort", id]).unwrap();
            let Command::Serve {
                reasoning_effort, ..
            } = cli.command
            else {
                panic!("expected serve command");
            };
            let resolved = config.reasoning_effort(reasoning_effort);
            let saved: Config = toml::from_str(&format!("reasoning_effort = '{id}'")).unwrap();
            assert_eq!(saved.reasoning_effort(None), resolved);
            assert_eq!(
                resolved.as_ref().map(kit::ReasoningEffort::as_str),
                expected
            );
        }
        for id in ["bad id", "persistent", "ultra"] {
            assert!(Cli::try_parse_from(["kit", "serve", "--reasoning-effort", id]).is_err());
        }
    }

    #[test]
    fn config_file_supplies_defaults_and_cli_values_win() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        fs::write(
            &path,
            r#"
root = "/configured/root"
model = "configured-model"
provider = "openrouter"
reasoning_effort = "medium"
a2a = "127.0.0.1:7331"
otel_endpoint = "http://configured:4317"
otel_protocol = "http/protobuf"
otel_capture_message_content = true
otel_message_content_max_messages = 20
otel_message_content_max_bytes = 200
mcp_config = "/configured/mcp.json"
credential_store = "file"
credential_dir = "/configured/credentials"
"#,
        )
        .unwrap();

        let config = Config::load(&path).unwrap();
        assert_eq!(config.root(None), PathBuf::from("/configured/root"));
        assert_eq!(
            config.root(Some("/cli/root".into())),
            PathBuf::from("/cli/root")
        );
        assert_eq!(config.model(None), "configured-model");
        assert_eq!(config.model(Some("cli-model".into())), "cli-model");
        assert_eq!(config.provider(None), kit::ProviderKind::OpenRouter);
        assert_eq!(
            config.provider(Some(kit::ProviderKind::OpenAiSubscription)),
            kit::ProviderKind::OpenAiSubscription
        );
        assert_eq!(
            config.reasoning_effort(None),
            Some(kit::ReasoningEffort::Medium)
        );
        assert_eq!(
            config.reasoning_effort(Some(ReasoningEffortArg(Some(kit::ReasoningEffort::High)))),
            Some(kit::ReasoningEffort::High)
        );
        assert_eq!(
            config.reasoning_effort(Some(ReasoningEffortArg(None))),
            None
        );
        assert_eq!(config.a2a(None).as_deref(), Some("127.0.0.1:7331"));
        assert_eq!(
            config.otel_endpoint(None, Some("http://environment:4317".into())),
            Some("http://configured:4317".into())
        );
        assert_eq!(
            config.otel_endpoint(
                Some("http://cli:4317".into()),
                Some("http://environment:4317".into())
            ),
            Some("http://cli:4317".into())
        );
        let cli = Cli::try_parse_from([
            "kit",
            "prompt",
            "--otel-protocol",
            "http/json",
            "--otel-capture-message-content",
            "false",
            "--otel-message-content-max-messages",
            "5",
            "--otel-message-content-max-bytes",
            "100",
            "hello",
        ])
        .unwrap();
        let telemetry = config
            .telemetry_settings(
                &cli.telemetry,
                Some("http://environment:4317".into()),
                Some("invalid-but-overridden".into()),
                None,
                None,
            )
            .unwrap();
        assert_eq!(
            telemetry.endpoint.as_deref(),
            Some("http://configured:4317/v1/traces")
        );
        assert_eq!(telemetry.protocol, kit::telemetry::Protocol::HttpJson);
        assert!(!telemetry.capture_message_content);
        assert_eq!(telemetry.message_content_max_messages, 5);
        assert_eq!(telemetry.message_content_max_bytes, 100);

        let mcp = McpArgs {
            mcp_config: None,
            configured_mcp_config: None,
            no_configured_mcp_config: false,
            legacy_mcp_config: false,
            credentials: CredentialArgs {
                credential_store: None,
                credential_dir: None,
            },
        };
        assert_eq!(
            mcp.config_paths(&config).unwrap(),
            (Some(PathBuf::from("/configured/mcp.json")), None)
        );
        let cli_mcp = McpArgs {
            mcp_config: Some(PathBuf::from("/cli/mcp.json")),
            configured_mcp_config: None,
            no_configured_mcp_config: false,
            legacy_mcp_config: false,
            credentials: CredentialArgs {
                credential_store: None,
                credential_dir: None,
            },
        };
        assert_eq!(
            cli_mcp.config_paths(&config).unwrap(),
            (
                Some(PathBuf::from("/configured/mcp.json")),
                Some(PathBuf::from("/cli/mcp.json")),
            )
        );

        let inherited_mcp = McpArgs {
            mcp_config: None,
            configured_mcp_config: Some(PathBuf::from("/parent/configured.json")),
            no_configured_mcp_config: false,
            legacy_mcp_config: false,
            credentials: CredentialArgs {
                credential_store: None,
                credential_dir: None,
            },
        };
        assert_eq!(
            inherited_mcp.config_paths(&config).unwrap(),
            (Some(PathBuf::from("/parent/configured.json")), None)
        );
        let inherited_without_config = McpArgs {
            mcp_config: None,
            configured_mcp_config: None,
            no_configured_mcp_config: true,
            legacy_mcp_config: false,
            credentials: CredentialArgs {
                credential_store: None,
                credential_dir: None,
            },
        };
        assert_eq!(
            inherited_without_config.config_paths(&config).unwrap(),
            (None, None)
        );
        let conflicting_inherited_mcp = McpArgs {
            configured_mcp_config: Some(PathBuf::from("/parent/configured.json")),
            ..inherited_without_config
        };
        assert_eq!(
            conflicting_inherited_mcp
                .config_paths(&config)
                .unwrap_err()
                .to_string(),
            "inherited MCP configuration cannot be both present and absent"
        );

        let storage = mcp.credentials.storage(&config).unwrap();
        assert_eq!(storage.cli_name(), "file");
        assert_eq!(
            storage.directory(),
            Some(std::path::Path::new("/configured/credentials"))
        );

        let override_mcp = McpArgs {
            mcp_config: None,
            configured_mcp_config: None,
            no_configured_mcp_config: false,
            legacy_mcp_config: false,
            credentials: CredentialArgs {
                credential_store: Some(CredentialStoreKind::Memory),
                credential_dir: None,
            },
        };
        let storage = override_mcp.credentials.storage(&config).unwrap();
        assert_eq!(storage.cli_name(), "memory");
    }

    #[test]
    fn legacy_mcp_credentials_are_migrated_before_parsing() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        fs::write(
            &path,
            r#"
mcp_credential_store = "file"
mcp_credential_dir = "/legacy/credentials"
"#,
        )
        .unwrap();

        let config = Config::load(&path).unwrap();
        assert_eq!(config.credential_store, Some(CredentialStoreKind::File));
        assert_eq!(
            config.credential_dir.as_deref(),
            Some(std::path::Path::new("/legacy/credentials"))
        );
    }

    #[test]
    fn current_config_values_win_over_legacy_values() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        fs::write(
            &path,
            r#"
mcp_credential_store = "file"
credential_store = "keychain"
"#,
        )
        .unwrap();

        let config = Config::load(&path).unwrap();
        assert_eq!(config.credential_store, Some(CredentialStoreKind::Keychain));
    }

    #[test]
    fn missing_config_uses_builtin_defaults() {
        let directory = tempfile::tempdir().unwrap();
        let config = Config::load(&directory.path().join("missing.toml")).unwrap();
        assert_eq!(config.root(None), PathBuf::from("."));
        assert_eq!(config.model(None), "gpt-5.4");
        assert_eq!(config.provider(None), kit::ProviderKind::OpenAiSubscription);
        assert_eq!(config.reasoning_effort(None), None);
        assert_eq!(config.a2a(None), None);
        assert_eq!(
            config.otel_endpoint(None, Some("http://environment:4317".into())),
            Some("http://environment:4317".into())
        );
    }

    #[test]
    fn endpoint_precedence_allows_each_higher_priority_source_to_disable_export() {
        let environment = Some("http://environment:4317".into());
        let configured: Config =
            toml::from_str("otel_endpoint = 'http://configured:4317'").unwrap();
        assert_eq!(
            configured
                .otel_endpoint(None, environment.clone())
                .as_deref(),
            Some("http://configured:4317")
        );
        assert_eq!(
            configured
                .otel_endpoint(Some("http://cli:4317".into()), environment.clone())
                .as_deref(),
            Some("http://cli:4317")
        );
        assert_eq!(
            Config::default()
                .otel_endpoint(None, environment.clone())
                .as_deref(),
            Some("http://environment:4317")
        );
        let disabled_cli =
            Cli::try_parse_from(["kit", "--otel-endpoint", "", "prompt", "hello"]).unwrap();
        assert_eq!(
            configured
                .telemetry_settings(
                    &disabled_cli.telemetry,
                    environment.clone(),
                    None,
                    None,
                    None,
                )
                .unwrap()
                .endpoint,
            None
        );

        let configured_disabled: Config = toml::from_str("otel_endpoint = ''").unwrap();
        assert_eq!(configured_disabled.otel_endpoint(None, environment), None);
        assert_eq!(Config::default().otel_endpoint(None, None), None);
    }

    #[test]
    fn protocol_precedence_is_cli_then_toml_then_trace_env_then_generic_env() {
        let default_cli = Cli::try_parse_from(["kit", "prompt", "hello"]).unwrap();
        let defaults = Config::default();
        assert_eq!(
            defaults
                .telemetry_settings(
                    &default_cli.telemetry,
                    None,
                    None,
                    None,
                    Some("http/json".into()),
                )
                .unwrap()
                .protocol,
            kit::telemetry::Protocol::HttpJson
        );
        assert_eq!(
            defaults
                .telemetry_settings(
                    &default_cli.telemetry,
                    None,
                    None,
                    Some("http/protobuf".into()),
                    Some("http/json".into()),
                )
                .unwrap()
                .protocol,
            kit::telemetry::Protocol::HttpProtobuf
        );

        let configured: Config = toml::from_str("otel_protocol = 'grpc'").unwrap();
        assert_eq!(
            configured
                .telemetry_settings(
                    &default_cli.telemetry,
                    None,
                    None,
                    Some("invalid".into()),
                    Some("invalid".into()),
                )
                .unwrap()
                .protocol,
            kit::telemetry::Protocol::Grpc
        );
        let cli = Cli::try_parse_from(["kit", "prompt", "--otel-protocol", "http/json", "hello"])
            .unwrap();
        assert_eq!(
            configured
                .telemetry_settings(
                    &cli.telemetry,
                    None,
                    None,
                    Some("invalid".into()),
                    Some("invalid".into()),
                )
                .unwrap()
                .protocol,
            kit::telemetry::Protocol::HttpJson
        );

        let error = defaults
            .telemetry_settings(
                &default_cli.telemetry,
                None,
                None,
                Some("http".into()),
                None,
            )
            .unwrap_err();
        assert!(error.to_string().contains(OTEL_TRACES_PROTOCOL_ENV));
        assert!(toml::from_str::<Config>("otel_protocol = 'http'").is_err());
    }

    #[test]
    fn inherited_error_capture_overrides_config_without_rewriting_it() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("config.toml");
        for inherited in [false, true] {
            let text = format!(
                "# User-owned settings\ncapture_error_spans = {}\n",
                !inherited
            );
            fs::write(&path, &text).unwrap();
            let config = Config::load(&path).unwrap();
            let cli = Cli::try_parse_from([
                "kit",
                "prompt",
                "--internal-capture-error-spans",
                &inherited.to_string(),
                "hello",
            ])
            .unwrap();
            let settings = config
                .telemetry_settings(&cli.telemetry, None, None, None, None)
                .unwrap();
            assert_eq!(settings.capture_error_spans, inherited);
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
        }
    }

    #[test]
    fn error_span_capture_defaults_off_and_is_independent_of_export() {
        let cli = Cli::try_parse_from(["kit", "prompt", "hello"]).unwrap();
        for (text, expected) in [
            ("", false),
            ("capture_error_spans = false", false),
            ("capture_error_spans = true", true),
        ] {
            let config: Config = toml::from_str(text).unwrap();
            for endpoint in [None, Some("http://localhost:4317".to_owned())] {
                let settings = config
                    .telemetry_settings(
                        &cli.telemetry,
                        endpoint.clone(),
                        Some("true".into()),
                        None,
                        None,
                    )
                    .unwrap();
                assert_eq!(settings.capture_error_spans, expected);
                assert_eq!(settings.endpoint, endpoint);
                assert!(settings.capture_message_content);
            }
        }
        assert!(toml::from_str::<Config>("capture_error_spans = 'true'").is_err());
        assert!(toml::from_str::<Config>("capture_error_spans = 1").is_err());
    }

    #[test]
    fn telemetry_environment_is_strict_and_settings_are_bounded() {
        let config = Config::default();
        let cli = Cli::try_parse_from(["kit", "prompt", "hello"]).unwrap();
        let enabled = config
            .telemetry_settings(&cli.telemetry, None, Some("TrUe".into()), None, None)
            .unwrap();
        assert!(enabled.capture_message_content);
        let error = config
            .telemetry_settings(&cli.telemetry, None, Some("yes".into()), None, None)
            .unwrap_err();
        assert!(error.to_string().contains(OTEL_CAPTURE_MESSAGE_CONTENT_ENV));

        let invalid = Cli::try_parse_from([
            "kit",
            "prompt",
            "--otel-message-content-max-messages",
            "0",
            "hello",
        ])
        .unwrap();
        assert!(
            config
                .telemetry_settings(&invalid.telemetry, None, None, None, None)
                .is_err()
        );

        let configured_false: Config =
            toml::from_str("otel_capture_message_content = false").unwrap();
        let disabled = configured_false
            .telemetry_settings(&cli.telemetry, None, Some("true".into()), None, None)
            .unwrap();
        assert!(!disabled.capture_message_content);
        assert!(
            Cli::try_parse_from([
                "kit",
                "prompt",
                "--otel-capture-message-content",
                "yes",
                "hello",
            ])
            .is_err()
        );
    }

    #[test]
    fn plugin_configuration_is_typed_and_forward_compatible() {
        let configured: Config = toml::from_str(&format!(
            r#"
[plugins.local-plugin]
source = "path"
path = "./plugins/local"
future_option = true

[plugins.remote-plugin]
source = "archive"
url = "https://example.com/plugin.tar.gz"
sha256 = "{}"
subdir = "packages/plugin"

[plugins.git-plugin]
source = "git"
url = "https://example.com/repo"
future_option = true
"#,
            "ab".repeat(32)
        ))
        .unwrap();
        assert_eq!(configured.plugins.len(), 3);
        assert!(matches!(
            configured.plugins["local-plugin"],
            kit::plugins::PluginConfig::Path { .. }
        ));
        assert!(matches!(
            configured.plugins["remote-plugin"],
            kit::plugins::PluginConfig::Archive { .. }
        ));
        assert!(matches!(
            configured.plugins["git-plugin"],
            kit::plugins::PluginConfig::Git { rev: None, .. }
        ));
        assert!(Config::default().plugins.is_empty());

        for invalid in [
            "[plugins.bad]\nsource = 'git'\nrev = 'main'",
            "[plugins.bad]\nsource = 'archive'\nurl = 'https://example.com/plugin.zip'",
        ] {
            assert!(toml::from_str::<Config>(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn file_credentials_require_an_explicit_directory() {
        let missing = McpArgs {
            mcp_config: None,
            configured_mcp_config: None,
            no_configured_mcp_config: false,
            legacy_mcp_config: false,
            credentials: CredentialArgs {
                credential_store: Some(CredentialStoreKind::File),
                credential_dir: None,
            },
        };
        assert!(missing.credentials.storage(&Config::default()).is_err());

        let stray = McpArgs {
            mcp_config: None,
            configured_mcp_config: None,
            no_configured_mcp_config: false,
            legacy_mcp_config: false,
            credentials: CredentialArgs {
                credential_store: Some(CredentialStoreKind::Memory),
                credential_dir: Some("credentials".into()),
            },
        };
        assert!(stray.credentials.storage(&Config::default()).is_err());
    }

    #[test]
    fn named_acp_profiles_ignore_unknown_fields_and_remain_selectable() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        fs::write(
            &path,
            r#"
future_option = true

[acp.alpha]
command = "agent-a"
args = ["--stdio"]
permissions = "cancel"
env = { TOKEN = "secret" }

[acp.beta]
command = "agent-b"

[subagent]
harness = "acp.beta"
future_option = true

[subagent.harnesses."acp.beta"]
future_option = true
"#,
        )
        .unwrap();
        let config = Config::load(&path).unwrap();
        let (harnesses, selected) = config.harnesses().unwrap();
        assert!(harnesses.contains("acp.alpha"));
        assert!(harnesses.contains("acp.beta"));
        assert!(!harnesses.contains("beta"));
        assert!(harnesses.contains(kit::BUILTIN_HARNESS));
        assert_eq!(selected, "acp.beta");
        assert_eq!(
            config.acp["alpha"].permissions,
            kit::AcpPermissionPolicy::Cancel
        );
        assert_eq!(
            config.acp["beta"].permissions,
            kit::AcpPermissionPolicy::Allow
        );

        fs::write(
            &path,
            "[acp.bad]\ncommand = 'agent'\npermissions = 'invalid'\n",
        )
        .unwrap();
        assert!(Config::load(&path).is_err());
    }

    #[test]
    fn sessions_command_accepts_a_workspace_root_and_formats_catalog_rows() {
        let cli = Cli::try_parse_from(["kit", "sessions", "--root", "/tmp/project"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Sessions { action: None, root: Some(root) }
                if root.as_path() == std::path::Path::new("/tmp/project")
        ));

        let output = format_sessions(&[kit::session::CatalogEntry {
            additional_directories: Vec::new(),
            id: "session-1".into(),
            title: Some("OAuth token bug".into()),
            preview: Some("Fix tests in the catalog".into()),
            is_subagent: false,
            updated_at: 0,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        }]);
        assert_eq!(
            output,
            "UPDATED\tID\tTITLE\tPREVIEW\n1970-01-01T00:00:00.000Z\tsession-1\tOAuth token bug\tFix tests in the catalog\n"
        );
    }

    #[test]
    fn sessions_prepare_cursor_downgrade_requires_session_id_and_accepts_root() {
        let cli = Cli::try_parse_from([
            "kit",
            "sessions",
            "prepare-cursor-downgrade",
            "s-abc123",
            "--root",
            "/tmp/project",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Sessions {
                action: Some(SessionsAction::PrepareCursorDowngrade { session_id }),
                root: Some(root),
            } if session_id == "s-abc123" && root == std::path::Path::new("/tmp/project")
        ));
        assert!(Cli::try_parse_from(["kit", "sessions", "prepare-cursor-downgrade"]).is_err());
    }

    #[test]
    fn sessions_rename_accepts_names_clear_and_root_in_either_position() {
        let named = Cli::try_parse_from([
            "kit",
            "sessions",
            "rename",
            "s-abc123",
            "OAuth token bug",
            "--root",
            "/tmp/project",
        ])
        .unwrap();
        assert!(matches!(
            named.command,
            Command::Sessions {
                action: Some(SessionsAction::Rename {
                    session_id,
                    name: Some(name),
                    clear: false,
                }),
                root: Some(root),
            } if session_id == "s-abc123"
                && name == "OAuth token bug"
                && root == std::path::Path::new("/tmp/project")
        ));

        let cleared = Cli::try_parse_from([
            "kit",
            "sessions",
            "--root",
            "/tmp/project",
            "rename",
            "s-abc123",
            "--clear",
        ])
        .unwrap();
        assert!(matches!(
            cleared.command,
            Command::Sessions {
                action: Some(SessionsAction::Rename {
                    session_id,
                    name: None,
                    clear: true,
                }),
                root: Some(root),
            } if session_id == "s-abc123"
                && root == std::path::Path::new("/tmp/project")
        ));

        assert!(Cli::try_parse_from(["kit", "sessions", "rename", "s-abc123"]).is_err());
        assert!(
            Cli::try_parse_from(["kit", "sessions", "rename", "s-abc123", "name", "--clear",])
                .is_err()
        );
    }

    #[test]
    fn otel_trace_settings_are_global_command_line_options() {
        let cli = Cli::try_parse_from([
            "kit",
            "prompt",
            "--otel-endpoint",
            "http://collector:4317",
            "--otel-protocol",
            "http/protobuf",
            "--otel-capture-message-content",
            "true",
            "--otel-message-content-max-messages",
            "12",
            "--otel-message-content-max-bytes",
            "4096",
            "hello",
        ])
        .unwrap();
        assert_eq!(
            cli.telemetry.otel_endpoint.as_deref(),
            Some("http://collector:4317")
        );
        assert_eq!(
            cli.telemetry.otel_protocol,
            Some(kit::telemetry::Protocol::HttpProtobuf)
        );
        assert_eq!(cli.telemetry.otel_capture_message_content, Some(true));
        assert_eq!(cli.telemetry.otel_message_content_max_messages, Some(12));
        assert_eq!(cli.telemetry.otel_message_content_max_bytes, Some(4096));
        assert!(
            Cli::try_parse_from(["kit", "prompt", "--otel-protocol", "http", "hello",]).is_err()
        );
    }

    #[test]
    fn openrouter_key_is_global_redacted_and_uses_cli_then_environment_precedence() {
        let cli = Cli::try_parse_from([
            "kit",
            "prompt",
            "hello",
            "--openrouter-api-key",
            "flag-secret",
        ])
        .unwrap();
        assert_eq!(
            format!("{:?}", cli.openrouter.openrouter_api_key),
            "Some(OpenRouterApiKey([REDACTED]))"
        );
        let (key, source) = resolve_openrouter_api_key(cli.openrouter.openrouter_api_key, |_| {
            Some("environment-secret".into())
        })
        .unwrap();
        assert_eq!(key.as_str(), "flag-secret");
        assert_eq!(source, kit::provider::OpenRouterApiKeySource::Flag);

        assert!(
            Cli::try_parse_from(["kit", "prompt", "hello", "--openrouter-api-key", "",]).is_err()
        );
        assert!(resolve_openrouter_api_key(None, |_| Some(String::new())).is_none());

        for command in [
            "serve",
            "acp",
            #[cfg(feature = "tui")]
            "tui",
        ] {
            assert!(
                Cli::try_parse_from(["kit", command, "--openrouter-api-key", "secret"]).is_ok()
            );
        }
        assert!(
            Cli::try_parse_from([
                "kit",
                "auth",
                "status",
                "openrouter",
                "--openrouter-api-key",
                "secret",
            ])
            .is_ok()
        );
    }

    #[test]
    fn init_writes_recommended_global_config() {
        let home = tempfile::tempdir().unwrap();
        let path = init_config(home.path()).unwrap();
        let kit_dir = home.path().join(".kit");
        assert_eq!(path, kit_dir.join("config.toml"));
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            format!(
                "model = \"gpt-5.6-sol\"\nmcp_config = \"{}\"\ncredential_store = \"file\"\ncredential_dir = \"{}\"\n\n[plugins]\n",
                kit_dir.join("mcp.json").display(),
                kit_dir.join("credentials").display(),
            )
        );
        let mcp_path = kit_dir.join("mcp.json");
        assert_eq!(
            fs::read_to_string(&mcp_path).unwrap(),
            "{\n  \"mcpServers\": {}\n}\n"
        );
        fs::write(&path, "existing config\n").unwrap();
        fs::write(&mcp_path, "existing mcp config\n").unwrap();
        init_config(home.path()).unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "existing config\n");
        assert_eq!(
            fs::read_to_string(mcp_path).unwrap(),
            "existing mcp config\n"
        );
        assert!(Cli::try_parse_from(["kit", "init"]).is_ok());
    }

    #[test]
    fn config_cli_parses_paths_values_and_required_arguments() {
        use super::ConfigAction;
        assert!(matches!(
            Cli::try_parse_from(["kit", "config", "get"])
                .unwrap()
                .command,
            Command::Config {
                action: ConfigAction::Get { key: None }
            }
        ));
        let key = r#"plugins."my.plugin".source"#;
        assert!(matches!(
            Cli::try_parse_from(["kit", "config", "get", key]).unwrap().command,
            Command::Config { action: ConfigAction::Get { key: Some(value) } } if value == key
        ));
        for value in ["vendor/model", "true", "-42", "[1, 2]", "{ x = true }"] {
            assert!(matches!(
                Cli::try_parse_from(["kit", "config", "set", key, value]).unwrap().command,
                Command::Config { action: ConfigAction::Set { key: parsed, value: actual, string: false } }
                    if parsed == key && actual == value
            ));
        }
        assert!(matches!(
            Cli::try_parse_from(["kit", "config", "set", "--string", "model", "true"])
                .unwrap()
                .command,
            Command::Config {
                action: ConfigAction::Set { string: true, .. }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["kit", "config", "unset", key]).unwrap().command,
            Command::Config { action: ConfigAction::Unset { key: parsed } } if parsed == key
        ));
        for args in [
            vec!["kit", "config"],
            vec!["kit", "config", "set"],
            vec!["kit", "config", "set", "model"],
            vec!["kit", "config", "unset"],
            vec!["kit", "default-model", "old"],
        ] {
            assert!(Cli::try_parse_from(args).is_err());
        }
        for action in ["get", "set", "unset"] {
            let help = Cli::try_parse_from(["kit", "config", action, "--help"])
                .err()
                .unwrap();
            assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
            for setting in [
                "Default model ID",
                "Model provider: openai-subscription, openrouter, speakeasy, anthropic, gemini",
                "Model-supported reasoning effort; unset for automatic mode hints, `default` for provider default",
                "A2A listener bind address (e.g. 127.0.0.1:7331)",
                "Credential backend: memory, keychain, file",
                "Directory for the file credential backend",
                "OTLP trace export endpoint URL",
                "OTLP transport: grpc, http/protobuf, http/json",
                "plugins.<name>",
                "acp.<name>",
                "subagent.harnesses",
            ] {
                assert!(help.to_string().contains(setting), "{setting}: {help}");
            }
        }
    }

    #[tokio::test]
    async fn config_edits_require_disk_before_success() -> Result<(), Box<dyn std::error::Error>> {
        const CHILD: &str = "KIT_TEST_CONFIG_DISK_CHILD";
        let Ok(case) = std::env::var(CHILD) else {
            for case in ["set", "unset", "missing-key", "missing-file"] {
                let home = tempfile::tempdir().unwrap();
                let path = home.path().join(".kit/config.toml");
                let original = "# preserved\r\nmodel = 'old'\r\n";
                if case != "missing-file" {
                    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                    std::fs::write(&path, original).unwrap();
                }
                let output = tokio::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "tests::config_edits_require_disk_before_success",
                        "--nocapture",
                    ])
                    .env(CHILD, case)
                    .env("HOME", home.path())
                    .output()
                    .await
                    .unwrap();
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert_eq!(
                    output.status.success(),
                    case.starts_with("missing-"),
                    "{case}: {stderr}\n{}",
                    String::from_utf8_lossy(&output.stdout)
                );
                if !case.starts_with("missing-") {
                    assert!(
                        stderr.contains("could not be persisted before exit"),
                        "{stderr}"
                    );
                }
                assert!(!stderr.contains("Config updated in memory only"));
                if case == "missing-file" {
                    assert!(!home.path().join(".kit").exists());
                } else {
                    assert_eq!(std::fs::read_to_string(path).unwrap(), original);
                }
            }
            return Ok(());
        };
        let home = PathBuf::from(std::env::var_os("HOME").unwrap());
        let backend = std::sync::Arc::new(crate::capacity::Capacity {
            exhausted: std::sync::atomic::AtomicBool::new(true),
            exhaust_on_write: std::sync::atomic::AtomicBool::new(false),
            repaired: home.join("capacity-repaired"),
        });
        super::fs::initialize_global(super::fs::Fs::new(std::sync::Arc::new(
            crate::capacity::CapacityDisk(backend),
        )))
        .unwrap();
        let args = match case.as_str() {
            "set" => vec!["kit", "config", "set", "model", "new"],
            "unset" => vec!["kit", "config", "unset", "model"],
            _ => vec!["kit", "config", "unset", "absent"],
        };
        // Return the real dispatch error to the subprocess test runner: an
        // accepted memory-only edit must be an unsuccessful process result.
        super::run_cli(Cli::try_parse_from(args).unwrap()).await
    }

    #[tokio::test]
    async fn command_dispatch_preserves_initialization_boundaries() {
        const CHILD: &str = "KIT_TEST_COMMAND_DISPATCH_CHILD";
        let Ok(case) = std::env::var(CHILD) else {
            for case in ["bypass", "login"] {
                let home = tempfile::tempdir().unwrap();
                let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
                command
                    .args([
                        "--exact",
                        "tests::command_dispatch_preserves_initialization_boundaries",
                        "--nocapture",
                    ])
                    .env(CHILD, case)
                    .env("HOME", home.path())
                    .env_remove(super::OTEL_ENDPOINT_ENV)
                    .env_remove(super::OTEL_TRACES_PROTOCOL_ENV)
                    .env_remove(super::OTEL_CAPTURE_MESSAGE_CONTENT_ENV)
                    .env_remove(super::OTEL_PROTOCOL_ENV)
                    .stdin(std::process::Stdio::null())
                    .kill_on_drop(true);
                if case == "bypass" {
                    command.env(super::OTEL_PROTOCOL_ENV, "invalid-protocol");
                }
                let output = command.output().await.unwrap();
                assert!(
                    output.status.success(),
                    "{case}: {}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        };
        let home = PathBuf::from(std::env::var_os("HOME").unwrap());
        let config_path = home.join(".kit/config.toml");
        fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        if case == "bypass" {
            fs::write(&config_path, "invalid TOML [").unwrap();
            super::run_cli(Cli::try_parse_from(["kit", "init"]).unwrap())
                .await
                .unwrap();
            assert_eq!(fs::read_to_string(&config_path).unwrap(), "invalid TOML [");
            let error = super::run_cli(Cli::try_parse_from(["kit", "sessions"]).unwrap())
                .await
                .unwrap_err();
            assert!(error.to_string().contains("invalid config"), "{error}");
        }
        // Runtime setup would reject this harness. Sessions and provider login
        // must finish before runtime configuration is validated.
        fs::write(&config_path, "[subagent]\nharness = \"missing-harness\"\n").unwrap();
        if case == "bypass" {
            // Invalid typed settings and legacy keys must not trigger loading or migration.
            fs::write(&config_path, "model = 42\ncredential_storage = 'file'\n[subagent]\nharness = 'missing-harness'\n").unwrap();
            for args in [
                vec!["kit", "config", "get"],
                vec!["kit", "config", "get", "model"],
                vec!["kit", "config", "set", "model", "vendor/future"],
                vec!["kit", "config", "set", "capture_error_spans", "true"],
                vec!["kit", "config", "set", "--string", "future.literal", "true"],
                vec!["kit", "config", "set", r#"future."dotted.key""#, "[1, 2]"],
                vec!["kit", "config", "get"],
                vec!["kit", "config", "get", "model"],
                vec!["kit", "config", "unset", "absent.key"],
                vec!["kit", "config", "unset", "capture_error_spans"],
            ] {
                super::run_cli(Cli::try_parse_from(args).unwrap())
                    .await
                    .unwrap();
            }
            let contents = fs::read_to_string(&config_path).unwrap();
            let values: toml::Value = toml::from_str(&contents).unwrap();
            assert_eq!(values["model"].as_str(), Some("vendor/future"));
            assert_eq!(values["future"]["literal"].as_str(), Some("true"));
            assert_eq!(values["future"]["dotted.key"].as_array().unwrap().len(), 2);
            assert!(values.get("capture_error_spans").is_none());
            assert!(values.get("credential_storage").is_some());
            assert!(values.get("credential_store").is_none());
            let error = super::run_cli(
                Cli::try_parse_from(["kit", "config", "get", "absent.key"]).unwrap(),
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::NotFound
            );
            super::run_cli(
                Cli::try_parse_from(["kit", "sessions", "--root", home.to_str().unwrap()]).unwrap(),
            )
            .await
            .unwrap();
        }
        for args in [
            vec![
                "kit",
                "auth",
                "login",
                "openai",
                "--credential-store",
                "memory",
            ],
            vec![
                "kit",
                "acp",
                "--terminal-auth-login",
                "openai",
                "--credential-store",
                "memory",
            ],
            vec![
                "kit",
                "serve",
                "--terminal-auth-login",
                "openai",
                "--credential-store",
                "memory",
            ],
        ] {
            let error = super::run_cli(Cli::try_parse_from(args).unwrap())
                .await
                .unwrap_err();
            let expected = if case == "bypass" {
                "invalid OTEL_EXPORTER_OTLP_PROTOCOL"
            } else {
                "provider login cannot use memory credential storage"
            };
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn auth_commands_parse_without_runtime_arguments() {
        assert!(
            Cli::try_parse_from(["kit", "auth", "logout", "anthropic", "--local-only"]).is_ok()
        );
        assert!(Cli::try_parse_from(["kit", "auth", "logout", "gemini", "--local-only"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "kit",
                "acp",
                "--provider",
                "anthropic",
                "--model",
                "claude-sonnet-4-6"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "kit",
                "acp",
                "--provider",
                "gemini",
                "--model",
                "gemini-2.5-pro"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["kit", "auth", "login", "anthropic", "--api-key", "secret"])
                .is_err()
        );
        assert!(
            Cli::try_parse_from(["kit", "auth", "login", "gemini", "--api-key", "secret"]).is_err()
        );
        for action in ["login", "status", "logout"] {
            assert!(Cli::try_parse_from(["kit", "auth", action, "anthropic"]).is_ok());
            assert!(Cli::try_parse_from(["kit", "auth", action, "gemini"]).is_ok());
            assert!(Cli::try_parse_from(["kit", "auth", action, "typesafe"]).is_ok());
        }
        assert!(Cli::try_parse_from(["kit", "auth", "logout", "typesafe", "--local-only"]).is_ok());
        assert!(
            Cli::try_parse_from(["kit", "auth", "login", "typesafe", "--api-key", "secret"])
                .is_err()
        );
        assert!(Cli::try_parse_from(["kit", "prompt", "--provider", "typesafe", "hello"]).is_err());
        assert!(Cli::try_parse_from(["kit", "auth", "login", "openai"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "kit",
                "auth",
                "login",
                "openai",
                "--credential-store",
                "keychain"
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["kit", "auth", "status", "openai"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "login", "speakeasy"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "status", "speakeasy"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "logout", "speakeasy"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "logout", "openai", "--local-only"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "login", "openrouter"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "status", "openrouter"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "logout", "openrouter"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "auth", "logout", "--local-only"]).is_err());
        for command in ["acp", "serve"] {
            let cli =
                Cli::try_parse_from(["kit", command, "--terminal-auth-login", "openai"]).unwrap();
            assert!(matches!(
                cli.command.terminal_auth_login(),
                Some((AuthProvider::Openai, _))
            ));
        }
        #[cfg(feature = "tui")]
        {
            assert!(Cli::try_parse_from(["kit", "tui", "--credential-store", "memory"]).is_ok());
            assert!(
                Cli::try_parse_from(["kit", "tui", "--mcp-credential-store", "memory"]).is_err()
            );
        }
    }

    #[test]
    fn standalone_provider_login_rejects_memory_storage() {
        for provider in [
            AuthProvider::Openai,
            AuthProvider::Openrouter,
            AuthProvider::Speakeasy,
            AuthProvider::Typesafe,
            AuthProvider::Anthropic,
            AuthProvider::Gemini,
        ] {
            let login = AuthAction::Login { provider };
            assert!(validate_auth_storage(&login, &CredentialStorage::Memory).is_err());
            assert!(validate_auth_storage(&login, &CredentialStorage::Keychain).is_ok());
        }
    }

    #[test]
    fn serve_selects_remote_protocols_without_changing_stdio_acp() {
        assert!(Cli::try_parse_from(["kit", "serve", "--http-health"]).is_err());
        assert!(
            Cli::try_parse_from([
                "kit",
                "serve",
                "--http-allowed-origin",
                "https://example.com"
            ])
            .is_err()
        );
        let cli = Cli::try_parse_from([
            "kit",
            "serve",
            "--remote-acp",
            "--http-health",
            "--http-allowed-origin",
            "https://one.example",
            "--http-allowed-origin",
            "https://two.example",
        ])
        .unwrap();
        assert!(
            matches!(cli.command, Command::Serve { http_health: true, http_allowed_origins, .. } if http_allowed_origins == ["https://one.example", "https://two.example"])
        );
        assert!(
            Cli::try_parse_from(["kit", "acp", "--root", ".", "--provider", "openrouter",]).is_ok()
        );
        assert!(
            Cli::try_parse_from(["kit", "acp", "--root", ".", "--provider", "speakeasy",]).is_ok()
        );
        assert!(Cli::try_parse_from(["kit", "acp", "--provider", "unknown"]).is_err());
        assert!(Cli::try_parse_from(["kit", "acp", "--protocol-version", "2"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "acp", "--protocol-version", "3"]).is_err());
        for command in [
            "serve",
            "acp",
            #[cfg(feature = "tui")]
            "tui",
        ] {
            assert!(Cli::try_parse_from(["kit", command, "--reasoning-effort", "high"]).is_ok());
        }
        assert!(
            Cli::try_parse_from(["kit", "prompt", "--reasoning-effort", "default", "hello",])
                .is_ok()
        );
        assert!(Cli::try_parse_from(["kit", "acp", "--reasoning-effort", "extreme"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "acp", "--reasoning-effort", "bad id"]).is_err());
        assert!(Cli::try_parse_from(["kit", "serve", "--no-a2a"]).is_err());
        assert!(Cli::try_parse_from(["kit", "serve", "--no-stdio"]).is_err());
        assert!(Cli::try_parse_from(["kit", "serve", "--remote-acp"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "serve", "--stdio-protocol-version", "2"]).is_ok());
        assert!(Cli::try_parse_from(["kit", "serve", "--stdio-protocol-version", "3"]).is_err());
        assert!(Cli::try_parse_from(["kit", "serve", "--remote-acp", "--no-a2a"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "kit",
                "serve",
                "--remote-acp",
                "--no-a2a",
                "--no-stdio",
                "--http",
                "0.0.0.0:8081",
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["kit", "serve", "--http", "127.0.0.1:0"]).is_ok());
        assert!(
            Cli::try_parse_from(["kit", "serve", "--server-credential-file", "token.txt",]).is_ok()
        );
    }

    #[tokio::test]
    async fn stdio_eof_stops_a2a_and_completes_supervision() {
        const CHILD: &str = "KIT_TEST_STDIO_EOF_CHILD";
        if std::env::var_os(CHILD).is_none() {
            for version in ["1", "2"] {
                let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
                command
                    .args([
                        "--exact",
                        "tests::stdio_eof_stops_a2a_and_completes_supervision",
                        "--nocapture",
                    ])
                    .env(CHILD, version)
                    .stdin(std::process::Stdio::null())
                    .kill_on_drop(true);
                let output = tokio::time::timeout(Duration::from_secs(5), command.output())
                    .await
                    .expect("ACP EOF must stop serve even with an A2A listener")
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let runtime = kit::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let sessions = kit::protocols::acp::SessionRegistry::new();
        let http = kit::protocols::http::start_with_registry(
            Arc::clone(&runtime),
            "127.0.0.1:0".into(),
            true,
            false,
            None,
            sessions.clone(),
        )
        .await
        .unwrap();
        let address = http.address();
        supervise_serve_with_trigger(
            runtime,
            sessions,
            false,
            if std::env::var(CHILD).unwrap() == "1" {
                super::AcpProtocolVersion::V1
            } else {
                super::AcpProtocolVersion::V2
            },
            http,
            std::future::pending(),
        )
        .await
        .unwrap();
        // The final recovery in main can now run; no listener keeps serve alive.
        let _rebound = tokio::net::TcpListener::bind(address).await.unwrap();
    }

    #[tokio::test]
    async fn injected_shutdown_stops_no_stdio_supervisor() {
        let root = tempfile::tempdir().unwrap();
        let runtime = kit::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let sessions = kit::protocols::acp::SessionRegistry::new();
        let http = kit::protocols::http::start_with_registry(
            Arc::clone(&runtime),
            "127.0.0.1:0".into(),
            true,
            false,
            None,
            sessions.clone(),
        )
        .await
        .unwrap();
        let (trigger, triggered) = tokio::sync::oneshot::channel();
        trigger.send(()).unwrap();

        tokio::time::timeout(
            Duration::from_secs(2),
            supervise_serve_with_trigger(
                runtime,
                sessions,
                true,
                super::AcpProtocolVersion::V1,
                http,
                async move {
                    triggered
                        .await
                        .map_err(|_| io::Error::other("test shutdown trigger dropped"))
                },
            ),
        )
        .await
        .expect("supervisor shutdown timed out")
        .unwrap();
    }

    #[tokio::test]
    async fn injected_shutdown_error_still_releases_http_listener() {
        let root = tempfile::tempdir().unwrap();
        let runtime = kit::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let sessions = kit::protocols::acp::SessionRegistry::new();
        let http = kit::protocols::http::start_with_registry(
            Arc::clone(&runtime),
            "127.0.0.1:0".into(),
            true,
            false,
            None,
            sessions.clone(),
        )
        .await
        .unwrap();
        let address = http.address();
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            supervise_serve_with_trigger(
                runtime,
                sessions,
                true,
                super::AcpProtocolVersion::V1,
                http,
                std::future::ready(Err(io::Error::other("termination signal failed"))),
            ),
        )
        .await
        .expect("supervisor shutdown timed out")
        .unwrap_err();
        assert_eq!(error.to_string(), "termination signal failed");
        let _rebound = tokio::net::TcpListener::bind(address).await.unwrap();
    }

    #[test]
    fn inference_provider_configuration_parses_documented_examples() {
        let docs = include_str!("../docs/user/workload-inference.md");
        let mut count = 0;
        for block in docs.split("```toml\n").skip(1) {
            let example = block.split("```").next().unwrap();
            if !example.contains("[inference_providers.") {
                continue;
            }
            let config: Config = toml::from_str(example).unwrap();
            assert_eq!(config.inference_providers.len(), 1);
            let provider = config.provider.unwrap();
            let inference = config.inference_providers.get(provider.as_str()).unwrap();
            inference.workload.as_ref().unwrap().validate().unwrap();
            assert!(inference.endpoint.ends_with("/chat/completions"));
            count += 1;
        }
        assert_eq!(count, 3);
    }

    #[test]
    fn subscription_proxy_configuration_parses_documented_example() {
        let docs = include_str!("../docs/user/subscription-proxy.md");
        let mut count = 0;
        for block in docs.split("```toml\n").skip(1) {
            let example = block.split("```").next().unwrap();
            if !example.contains("[inference_providers.") {
                continue;
            }
            let config: Config = toml::from_str(example).unwrap();
            let provider = config.provider.unwrap();
            assert_eq!(provider.as_str(), "openai-subscription");
            let inference = config.inference_providers.get(provider.as_str()).unwrap();
            assert!(inference.workload.is_none());
            assert!(inference.token_command.is_some());
            assert!(inference.endpoint.ends_with("/responses"));
            count += 1;
        }
        assert_eq!(count, 1);
    }

    #[test]
    fn subagent_model_policies_are_scoped_and_validated_per_harness() {
        let configured: Config = toml::from_str(
            r#"
[subagent]
harness = "acp.kit"

[subagent.harnesses."acp.kit"]
allow_model_overrides = ["sonnet"]

[subagent.harnesses."acp.kit".models]
review = "sonnet"
"#,
        )
        .unwrap();
        configured.harnesses().unwrap();
        let policy = &configured.subagent.unwrap().harnesses["acp.kit"];
        assert_eq!(policy.models["review"], "sonnet");
        assert_eq!(
            policy.allow_model_overrides.as_deref(),
            Some(["sonnet".to_string()].as_slice())
        );

        let invalid: Config = toml::from_str(
            r#"
[subagent]
harness = "acp.kit"

[subagent.harnesses."acp.kit"]
allow_model_overrides = ["sonnet"]

[subagent.harnesses."acp.kit".models]
review = "opus"
"#,
        )
        .unwrap();
        assert!(
            invalid
                .harnesses()
                .unwrap_err()
                .contains("not in allow_model_overrides")
        );
    }

    #[test]
    fn acp_accepts_hidden_inherited_context() {
        let cli = Cli::try_parse_from([
            "kit",
            "acp",
            "--internal-mcp-config",
            "/resolved/configured.json",
            "--subagent-parent-id",
            "s-parent",
            "--subagent-parent-name",
            "偵察 🦀",
            "--ahp-parent-event-id",
            "ahp-1-2-kit-3",
        ])
        .unwrap();
        let Command::Acp {
            mcp,
            subagent_parent_id,
            subagent_parent_name,
            ahp_parent_event_id,
            ..
        } = cli.command
        else {
            panic!("expected acp command");
        };
        assert_eq!(
            mcp.configured_mcp_config.as_deref(),
            Some(std::path::Path::new("/resolved/configured.json"))
        );
        assert_eq!(subagent_parent_id.as_deref(), Some("s-parent"));
        assert_eq!(subagent_parent_name.as_deref(), Some("偵察 🦀"));
        assert_eq!(ahp_parent_event_id.as_deref(), Some("ahp-1-2-kit-3"));

        let cli = Cli::try_parse_from(["kit", "acp", "--internal-no-mcp-config"]).unwrap();
        let Command::Acp { mcp, .. } = cli.command else {
            panic!("expected acp command");
        };
        assert!(mcp.no_configured_mcp_config);
        assert!(
            mcp.config_paths(&Config {
                mcp_config: Some("/child/configured.json".into()),
                ..Config::default()
            })
            .unwrap()
            .0
            .is_none()
        );

        let cli = Cli::try_parse_from([
            "kit",
            "acp",
            "--internal-mcp-legacy",
            "--mcp-config",
            "/legacy/explicit.json",
        ])
        .unwrap();
        let Command::Acp { mcp, .. } = cli.command else {
            panic!("expected acp command");
        };
        assert!(mcp.legacy_mcp_config);
        assert_eq!(
            mcp.mcp_config.as_deref(),
            Some(std::path::Path::new("/legacy/explicit.json"))
        );
    }

    #[test]
    fn acp_kit_is_the_kit_profile_with_or_without_explicit_launch_argv() {
        let config = Config::default();
        let (_, selected) = config.harnesses().unwrap();
        assert_eq!(selected, kit::BUILTIN_HARNESS);

        let mut profiles = std::collections::BTreeMap::new();
        profiles.insert(
            "kit".into(),
            kit::AcpHarnessProfile {
                command: "other".into(),
                args: Vec::new(),
                permissions: kit::AcpPermissionPolicy::Deny,
            },
        );
        let harnesses = kit::AcpHarnesses::new(profiles).unwrap();
        assert!(harnesses.is_kit(kit::BUILTIN_HARNESS));

        let configured: Config = toml::from_str(
            "[acp.kit]\ncommand = 'kit'\nargs = ['acp']\n[subagent]\nharness = 'acp.kit'\n",
        )
        .unwrap();
        let (harnesses, selected) = configured.harnesses().unwrap();
        assert_eq!(selected, "acp.kit");
        assert!(harnesses.is_kit(&selected));
    }

    #[test]
    fn hooks_subcommand_parses_list_login_status_and_logout() {
        use super::HooksAction;
        let cli = Cli::try_parse_from(["kit", "hooks", "list", "--root", "/tmp/proj"]).unwrap();
        let Command::Hooks { action, root, .. } = cli.command else {
            panic!("expected hooks command");
        };
        assert!(matches!(action, HooksAction::List));
        assert_eq!(root.as_deref(), Some(std::path::Path::new("/tmp/proj")));

        let cli = Cli::try_parse_from([
            "kit",
            "hooks",
            "login",
            "org.example.hook",
            "--client-id",
            "cid-1",
            "--scope",
            "hooks:read",
            "--scope",
            "hooks:write",
            "--no-browser",
            "--credential-store",
            "file",
            "--credential-dir",
            "/tmp/creds",
        ])
        .unwrap();
        let Command::Hooks {
            action: HooksAction::Login { hook_id, options },
            credentials,
            ..
        } = cli.command
        else {
            panic!("expected hooks login command");
        };
        assert_eq!(hook_id, "org.example.hook");
        assert_eq!(options.client_id.as_deref(), Some("cid-1"));
        assert_eq!(options.scopes, vec!["hooks:read", "hooks:write"]);
        assert!(options.no_browser);
        assert!(!options.dynamic_registration);
        assert!(matches!(
            credentials.storage(&Config::default()).unwrap(),
            CredentialStorage::Filesystem(path) if path == std::path::Path::new("/tmp/creds")
        ));

        let cli = Cli::try_parse_from(["kit", "hooks", "status", "org.example.hook"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Hooks {
                action: HooksAction::Status {
                    hook_id: Some(ref id)
                },
                ..
            } if id == "org.example.hook"
        ));

        let cli = Cli::try_parse_from(["kit", "hooks", "logout", "org.example.hook"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Hooks {
                action: HooksAction::Logout { ref hook_id },
                ..
            } if hook_id == "org.example.hook"
        ));
    }
}
