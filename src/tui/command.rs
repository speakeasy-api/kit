//! Slash commands understood by the terminal client.
//!
//! Parsing lives here so submission behavior and prompt highlighting use the
//! same command registry and token-boundary rules.

use std::ops::Range;

#[derive(Clone, Copy)]
enum Kind {
    Usage,
    New,
    Clear,
    Fork,
    Branch,
    Resume,
    Sessions,
    Close,
    Model,
    Effort,
    Pursue,
    ExecutionMode,
    Agents,
    Login,

    Voice,
}

struct Spec {
    token: &'static str,
    description: &'static str,
    kind: Kind,
}

/// Slash command advertised by the active agent session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    pub name: String,
    pub description: String,
}

impl Command {
    pub fn new(name: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
        }
    }
}

impl From<&str> for Command {
    fn from(name: &str) -> Self {
        Self::new(name, "")
    }
}

// Agent-advertised commands remain ordinary prompts. Only these commands are
// interpreted by the client itself.
const LOCAL_COMMANDS: &[Spec] = &[
    Spec {
        token: "/voice",
        description: "Voice: on connects/listens (billable subscription); mute pauses; off ends (headphones)",
        kind: Kind::Voice,
    },
    Spec {
        token: "/new",
        description: "Start a new session",
        kind: Kind::New,
    },
    Spec {
        token: "/clear",
        description: "Clear conversation context and start a new session",
        kind: Kind::Clear,
    },
    Spec {
        token: "/fork",
        description: "Fork the current session into a new independent session",
        kind: Kind::Fork,
    },
    Spec {
        token: "/branch",
        description: "Branch from an earlier point in this conversation",
        kind: Kind::Branch,
    },
    Spec {
        token: "/resume",
        description: "Resume a session by ID",
        kind: Kind::Resume,
    },
    Spec {
        token: "/sessions",
        description: "Browse saved sessions",
        kind: Kind::Sessions,
    },
    Spec {
        token: "/close",
        description: "Close the current session",
        kind: Kind::Close,
    },
    Spec {
        token: "/model",
        description: "Choose a model",
        kind: Kind::Model,
    },
    Spec {
        token: "/effort",
        description: "Set the reasoning effort",
        kind: Kind::Effort,
    },
    Spec {
        token: "/ultra",
        description: "Toggle Ultra mode [on|off]",
        kind: Kind::ExecutionMode,
    },
    Spec {
        token: "/pursue",
        description: "Pursue [goal] or continue the current conversation",
        kind: Kind::Pursue,
    },
    Spec {
        token: "/persistent",
        description: "Toggle Persistent mode [on|off]; /persistent off ends pursuit",
        kind: Kind::ExecutionMode,
    },
    Spec {
        token: "/agents",
        description: "Show the agent roster",
        kind: Kind::Agents,
    },
    Spec {
        token: "/login",
        description: "Authenticate with the agent",
        kind: Kind::Login,
    },
    Spec {
        token: "/usage",
        description: "Show provider usage and quota",
        kind: Kind::Usage,
    },
];

#[derive(Debug, PartialEq, Eq)]
pub enum Parsed<'a> {
    Usage { provider: Option<&'a str> },
    New { prompt: Option<&'a str> },
    Clear { prompt: Option<&'a str> },
    Fork { prompt: Option<&'a str> },
    Branch { query: Option<&'a str> },
    Resume { session_id: Option<&'a str> },
    Sessions,
    Close,
    Model { query: Option<&'a str> },
    Effort { value: Option<&'a str> },
    Pursue { goal: Option<&'a str> },
    ExecutionMode(&'static str, Option<&'a str>),
    Agents,
    Login { method_id: Option<&'a str> },

    Voice { control: Option<&'a str> },
    Prompt(&'a str),
}

fn token(input: &str) -> (&str, usize) {
    let token_end = input
        .char_indices()
        .find_map(|(index, character)| character.is_whitespace().then_some(index))
        .unwrap_or(input.len());
    (&input[..token_end], token_end)
}

fn recognized_local(input: &str, login_available: bool) -> Option<(&Spec, usize)> {
    let (token, token_end) = token(input);
    LOCAL_COMMANDS
        .iter()
        .filter(|spec| login_available || !matches!(spec.kind, Kind::Login))
        .find(|spec| spec.token == token)
        .map(|spec| (spec, token_end))
}

pub fn parse(input: &str, login_available: bool) -> Parsed<'_> {
    let Some((spec, token_end)) = recognized_local(input, login_available) else {
        return Parsed::Prompt(input);
    };
    let remainder = input[token_end..].trim_start();
    let prompt = (!remainder.is_empty()).then_some(remainder);
    match spec.kind {
        Kind::Usage => Parsed::Usage {
            provider: prompt.map(str::trim),
        },
        Kind::Voice => Parsed::Voice {
            control: prompt.map(str::trim),
        },
        Kind::New => Parsed::New { prompt },
        Kind::Clear => Parsed::Clear { prompt },
        Kind::Fork => Parsed::Fork { prompt },
        Kind::Branch => Parsed::Branch { query: prompt },
        Kind::Resume => Parsed::Resume { session_id: prompt },
        Kind::Sessions => Parsed::Sessions,
        Kind::Close => Parsed::Close,
        Kind::Model => Parsed::Model { query: prompt },
        Kind::Effort => Parsed::Effort { value: prompt },
        Kind::Pursue => Parsed::Pursue { goal: prompt },
        Kind::ExecutionMode => {
            Parsed::ExecutionMode(spec.token.trim_start_matches('/'), prompt.map(str::trim))
        }
        Kind::Agents if prompt.is_none() => Parsed::Agents,
        Kind::Agents => Parsed::Prompt(input),
        Kind::Login => Parsed::Login {
            method_id: prompt.map(str::trim),
        },
    }
}

/// Byte range of a local or agent-advertised command token.
pub fn known_token(
    input: &str,
    advertised: &[Command],
    login_available: bool,
) -> Option<Range<usize>> {
    if let Some((spec, token_end)) = recognized_local(input, login_available) {
        if matches!(spec.kind, Kind::Agents) && !input[token_end..].trim().is_empty() {
            return None;
        }
        return Some(0..token_end);
    }
    let (token, token_end) = token(input);
    let name = token.strip_prefix('/')?;
    advertised
        .iter()
        .any(|command| {
            let advertised = command.name.strip_prefix('/').unwrap_or(&command.name);
            !advertised.is_empty() && advertised == name
        })
        .then_some(0..token_end)
}

/// Commands matching the initial slash token at `cursor`.
///
/// Completion is deliberately limited to a prompt containing only its first
/// token. Once arguments or leading whitespace are present, normal editing
/// and history navigation take over.
pub fn completion_prefix(input: &str, cursor: usize) -> Option<&str> {
    if cursor > input.len()
        || !input.is_char_boundary(cursor)
        || input.chars().any(char::is_whitespace)
    {
        return None;
    }
    let prefix = &input[..cursor];
    prefix.starts_with('/').then_some(prefix)
}

pub fn completions(
    input: &str,
    cursor: usize,
    advertised: &[Command],
    login_available: bool,
    voice_enabled: bool,
) -> Vec<Command> {
    let Some(prefix) = completion_prefix(input, cursor) else {
        return Vec::new();
    };

    let mut matches: Vec<Command> = LOCAL_COMMANDS
        .iter()
        .filter(|spec| login_available || !matches!(spec.kind, Kind::Login))
        .filter(|spec| voice_enabled || !matches!(spec.kind, Kind::Voice))
        .filter(|spec| spec.token.starts_with(prefix))
        .map(|spec| Command::new(spec.token, spec.description))
        .collect();
    for command in advertised {
        let name = command.name.strip_prefix('/').unwrap_or(&command.name);
        if name.is_empty() || (!voice_enabled && name == "voice") {
            continue;
        }
        let token = format!("/{name}");
        if token.starts_with(prefix) && !matches.iter().any(|candidate| candidate.name == token) {
            matches.push(Command::new(token, command.description.clone()));
        }
    }
    matches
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
    use super::{
        Command, Parsed, completions as complete_commands, known_token as find_known_token,
        parse as parse_command,
    };

    fn parse(input: &str) -> Parsed<'_> {
        parse_command(input, false)
    }

    fn known_token(input: &str, advertised: &[Command]) -> Option<std::ops::Range<usize>> {
        find_known_token(input, advertised, false)
    }

    fn completions(input: &str, cursor: usize, advertised: &[Command]) -> Vec<Command> {
        complete_commands(input, cursor, advertised, false, true)
    }

    #[test]
    fn branch_command_parses_and_completes() {
        assert_eq!(parse("/branch"), Parsed::Branch { query: None });
        assert_eq!(
            parse("/branch   retry tests"),
            Parsed::Branch {
                query: Some("retry tests")
            }
        );
        let matches = completions("/br", 3, &[]);
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].name, "/branch");
    }

    #[test]
    fn disabled_voice_is_hidden_even_when_advertised_by_agent() {
        let advertised = [Command::new("voice", "remote voice")];
        assert!(complete_commands("/voi", 4, &advertised, false, false).is_empty());
        assert_eq!(
            complete_commands("/voi", 4, &advertised, false, true).len(),
            1
        );
        // Still reserve the local command so it cannot become an agent prompt.
        assert!(matches!(parse("/voice on"), Parsed::Voice { .. }));
    }

    #[test]
    fn usage_is_local_and_requires_an_exact_token() {
        assert_eq!(parse("/usage"), Parsed::Usage { provider: None });
        assert_eq!(
            parse("/usage  openrouter  "),
            Parsed::Usage {
                provider: Some("openrouter")
            }
        );
        assert_eq!(parse("/usages"), Parsed::Prompt("/usages"));
        assert_eq!(completions("/usa", 4, &[])[0].name, "/usage");
    }

    #[test]
    fn voice_controls_are_local_and_require_an_exact_token() {
        for control in ["on", "off", "mute"] {
            let input = format!("/voice {control}");
            assert_eq!(
                parse(&input),
                Parsed::Voice {
                    control: Some(control)
                }
            );
        }
        assert_eq!(parse("/voice"), Parsed::Voice { control: None });
        assert_eq!(parse("/voices on"), Parsed::Prompt("/voices on"));
        assert_eq!(completions("/voi", 4, &[])[0].name, "/voice");
    }

    #[test]
    fn clear_starts_a_fresh_session_and_uses_exact_token_boundaries() {
        assert_eq!(parse("/clear"), Parsed::Clear { prompt: None });
        assert_eq!(parse("/clear  "), Parsed::Clear { prompt: None });
        assert_eq!(
            parse("/clear next task"),
            Parsed::Clear {
                prompt: Some("next task")
            }
        );
        for input in ["/clearer", "/clear/path", " /clear", "/Clear"] {
            assert_eq!(parse(input), Parsed::Prompt(input));
        }
        assert_eq!(known_token("/clear", &[]), Some(0..6));
        let matches = completions("/cle", 4, &[Command::new("clear", "Agent clear")]);
        assert_eq!(
            matches,
            [Command::new(
                "/clear",
                "Clear conversation context and start a new session"
            )]
        );
    }

    #[test]
    fn parses_commands_with_or_without_a_following_prompt() {
        assert_eq!(parse("/new"), Parsed::New { prompt: None });
        assert_eq!(
            parse("/resume session-1"),
            Parsed::Resume {
                session_id: Some("session-1")
            }
        );
        assert_eq!(parse("/sessions"), Parsed::Sessions);
        assert_eq!(parse("/close"), Parsed::Close);
        assert_eq!(parse("/model"), Parsed::Model { query: None });
        assert_eq!(parse("/effort"), Parsed::Effort { value: None });
        assert_eq!(
            parse("/effort high"),
            Parsed::Effort {
                value: Some("high")
            }
        );
        assert_eq!(
            parse("/model   sonnet"),
            Parsed::Model {
                query: Some("sonnet")
            }
        );
        assert_eq!(
            parse("/new   start here"),
            Parsed::New {
                prompt: Some("start here")
            }
        );
        assert_eq!(
            parse("/new\nfirst line\nsecond line"),
            Parsed::New {
                prompt: Some("first line\nsecond line")
            }
        );
    }

    #[test]
    fn requires_an_exact_command_token_and_preserves_unknown_commands() {
        for input in ["/newer", "/new/path", "/models", " /new", "/unknown arg"] {
            assert_eq!(parse(input), Parsed::Prompt(input));
            assert_eq!(known_token(input, &[]), None);
        }
        assert_eq!(known_token("/new prompt", &[]), Some(0..4));
        assert_eq!(known_token("/sessions", &[]), Some(0..9));
        assert_eq!(known_token("/model sonnet", &[]), Some(0..6));
        assert_eq!(known_token("/effort high", &[]), Some(0..7));
    }

    #[test]
    fn agents_is_an_exact_highlighted_local_command() {
        assert_eq!(parse("/agents"), Parsed::Agents);
        assert_eq!(known_token("/agents", &[]), Some(0..7));
        for input in ["/agents now", "/agentsx", " /agents"] {
            assert_eq!(parse(input), Parsed::Prompt(input));
        }
        assert_eq!(
            known_token("/agents now", &[Command::new("agents", "")]),
            None
        );
    }

    #[test]
    fn advertised_commands_are_discovered_but_not_parsed_locally() {
        let advertised = vec![Command::new("compact", ""), Command::new("new", "")];
        assert_eq!(known_token("/compact next", &advertised), Some(0..8));
        assert_eq!(parse("/compact next"), Parsed::Prompt("/compact next"));
        assert_eq!(
            parse("/new next"),
            Parsed::New {
                prompt: Some("next")
            }
        );
    }

    #[test]
    fn login_is_local_only_when_terminal_auth_is_available() {
        assert_eq!(parse("/login"), Parsed::Prompt("/login"));
        assert_eq!(known_token("/login", &[]), None);
        assert!(completions("/log", 4, &[]).is_empty());

        for input in ["/login openai", "/login openai ", "/login openai\t"] {
            assert_eq!(
                parse_command(input, true),
                Parsed::Login {
                    method_id: Some("openai")
                }
            );
        }
        assert_eq!(
            parse_command("/new keep trailing ", true),
            Parsed::New {
                prompt: Some("keep trailing ")
            }
        );
        assert_eq!(find_known_token("/login", &[], true), Some(0..6));
        assert_eq!(
            complete_commands("/log", 4, &[], true, false),
            [Command::new("/login", "Authenticate with the agent")]
        );
    }

    #[test]
    fn completes_local_and_advertised_commands_with_local_precedence() {
        let advertised = vec![
            Command::new("compact", "Compact context"),
            Command::new("new", "Agent new"),
            Command::new("", "Ignored"),
        ];
        let matches = completions("/", 1, &advertised);
        assert_eq!(
            matches
                .iter()
                .map(|command| command.name.as_str())
                .collect::<Vec<_>>(),
            [
                "/voice",
                "/new",
                "/clear",
                "/fork",
                "/branch",
                "/resume",
                "/sessions",
                "/close",
                "/model",
                "/effort",
                "/ultra",
                "/pursue",
                "/persistent",
                "/agents",
                "/usage",
                "/compact",
            ]
        );
        assert_eq!(
            matches
                .iter()
                .find(|command| command.name == "/new")
                .unwrap()
                .description,
            "Start a new session"
        );
        assert_eq!(matches.last().unwrap().description, "Compact context");
    }

    #[test]
    fn fork_uses_exact_token_boundaries_and_optional_prompt() {
        assert_eq!(parse("/fork"), Parsed::Fork { prompt: None });
        assert_eq!(parse("/fork  "), Parsed::Fork { prompt: None });
        assert_eq!(
            parse("/fork try approach B"),
            Parsed::Fork {
                prompt: Some("try approach B")
            }
        );
        for input in ["/forked", "/fork/path", " /fork", "/Fork"] {
            assert_eq!(parse(input), Parsed::Prompt(input));
        }
        assert_eq!(known_token("/fork", &[]), Some(0..5));
        let matches = completions("/fo", 3, &[Command::new("fork", "Agent fork")]);
        assert_eq!(
            matches,
            [Command::new(
                "/fork",
                "Fork the current session into a new independent session"
            )]
        );
    }

    #[test]
    fn completion_uses_the_cursor_prefix_and_stops_at_whitespace() {
        assert_eq!(completions("/mo", 3, &[])[0].name, "/model");
        assert_eq!(completions("/model", 3, &[])[0].name, "/model");
        for (input, cursor) in [(" /mo", 4), ("/mo arg", 3), ("plain", 5)] {
            assert!(completions(input, cursor, &[]).is_empty());
        }
    }
}
