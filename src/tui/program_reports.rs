//! Terminal program identity and activity (OSC 7501) and local resume (OSC 7577).
use std::io::{IsTerminal, Write};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

use super::{App, app::Phase};

static TOKEN: OnceLock<String> = OnceLock::new();

/// Install the terminal token captured before the CLI started its workers.
pub fn set_program_resume_token(token: String) {
    if (22..=64).contains(&token.len())
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        let _ = TOKEN.set(token);
    }
}

pub(super) struct ProgramReports {
    token: Option<&'static str>,
    resume_active: bool,
    status_enabled: bool,
    last_status: Option<&'static str>,
}

impl ProgramReports {
    pub(super) fn new(remote: bool) -> Self {
        let terminal = std::io::stdout().is_terminal();
        Self {
            token: TOKEN
                .get()
                .filter(|_| !remote && terminal)
                .map(String::as_str),
            resume_active: false,
            status_enabled: terminal
                && (TOKEN.get().is_some() || std::env::var_os("REX_BLOCK").is_some()),
            last_status: None,
        }
    }

    pub(super) fn status(&mut self, app: &App) {
        if !self.status_enabled {
            return;
        }
        let state = match app.phase {
            _ if !app.elicitations.is_empty() => "blocked",
            Phase::Idle => "idle",
            Phase::Working | Phase::Cancelling => "working",
            Phase::Blocked => "blocked",
        };
        if self.last_status != Some(state) {
            emit(&format!("\x1b]7501;state={state}:app=kit:id=kit\x1b\\"));
            self.last_status = Some(state);
        }
    }

    pub(super) fn clear_status(&mut self) {
        if self.last_status.take().is_some() {
            emit("\x1b]7501;state=clear:id=kit\x1b\\");
        }
    }

    pub(super) fn resume(&mut self, app: &App) {
        let Some(token) = self.token else { return };
        let sequence = app
            .root
            .to_str()
            .zip(app.session_id.as_deref())
            .and_then(|target| encode(token, std::process::id(), now(), Some(target)));
        if let Some(sequence) = sequence {
            self.resume_active = true;
            emit(&sequence);
        } else {
            self.clear_resume();
        }
    }

    // Only clear on explicit exit. On terminal loss the record must survive.
    pub(super) fn clear_resume(&mut self) {
        if self.resume_active
            && let Some(token) = self.token
            && let Some(sequence) = encode(token, std::process::id(), now(), None)
        {
            emit(&sequence);
            self.resume_active = false;
        }
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn emit(sequence: &str) {
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(sequence.as_bytes());
    let _ = out.flush();
}

fn encode(token: &str, pid: u32, time: u64, target: Option<(&str, &str)>) -> Option<String> {
    if time == 0 || pid == 0 {
        return None;
    }
    let mut body = format!("pid={pid}:time={time}:");
    if let Some((root, id)) = target {
        if !std::path::Path::new(root).is_absolute()
            || root.contains(char::is_control)
            || id.contains(char::is_control)
        {
            return None;
        }
        let argv = ["kit", "tui", "--root", root, "--resume", id].map(|arg| STANDARD.encode(arg));
        body.push_str("argv=");
        body.push_str(&argv.join(","));
        body.push_str(":cwd=");
        body.push_str(&argv[3]);
    } else {
        body.push_str("clear=1");
    }
    let mac = Sha256::new()
        .chain_update(&body)
        .chain_update(b":")
        .chain_update(token)
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let sequence = format!("\x1b]7577;{body}:mac={mac}\x1b\\");
    (sequence.len() <= 2048).then_some(sequence)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;

    #[test]
    #[cfg(unix)]
    fn signs_argv_and_cwd_without_shell_quoting() {
        assert_eq!(
            encode("test", 42, 123, Some(("/a b", "s-1"))).unwrap(),
            "\x1b]7577;pid=42:time=123:argv=a2l0,dHVp,LS1yb290,L2EgYg==,LS1yZXN1bWU=,cy0x:cwd=L2EgYg==:mac=0de95a75e8c6bf4fc933b515109791ed3235239bacc0cc1bee861ea909016e7d\x1b\\"
        );
    }

    #[test]
    fn clears_without_disclosing_token_or_command() {
        let clear = encode("private", 42, 123, None).unwrap();
        assert!(clear.starts_with("\x1b]7577;pid=42:time=123:clear=1:mac="));
        assert!(!clear.contains("private"));
        assert!(!clear.contains("argv"));
    }

    #[test]
    fn rejects_invalid_targets() {
        for root in ["relative", "/bad\npath", &format!("/{}", "x".repeat(1000))] {
            assert!(encode("test", 42, 123, Some((root, "s-1"))).is_none());
        }
    }
}
