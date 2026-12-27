//! Terminal program identity and activity (OSC 7501) and local resume (OSC 7577).
use std::io::{IsTerminal, Write};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

use super::{App, app::Phase};

static TOKEN: OnceLock<String> = OnceLock::new();

/// Install the terminal token captured before the CLI started its workers.
pub fn set_program_resume_token(token: String, replayable: bool) {
    if replayable
        && (22..=64).contains(&token.len())
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        let _ = TOKEN.set(token);
    }
}

pub(super) struct ProgramReports {
    launch: Option<Launch>,
    resume_active: bool,
    status_enabled: bool,
    last_status: Option<&'static str>,
}

impl ProgramReports {
    pub(super) fn new(remote: bool) -> Self {
        Self::from_terminal(
            std::io::stdout().is_terminal(),
            remote,
            TOKEN.get().map(String::as_str),
        )
    }

    fn from_terminal(terminal: bool, remote: bool, token: Option<&'static str>) -> Self {
        Self {
            launch: token
                .filter(|_| terminal && !remote)
                .and_then(Launch::capture),
            resume_active: false,
            // OSC 7501 permits unsolicited reports independently of OSC 7577.
            status_enabled: terminal,
            last_status: None,
        }
    }

    pub(super) fn status(&mut self, app: &App) {
        self.set_status(reported_state(app));
    }

    pub(super) fn authentication(&mut self) {
        self.set_status("blocked:kind=auth");
    }

    #[cfg(unix)]
    pub(super) fn continued_signal(&self) -> Option<tokio::signal::unix::Signal> {
        use tokio::signal::unix::{SignalKind, signal};
        if !self.status_enabled {
            return None;
        }
        signal(SignalKind::from_raw(libc::SIGCONT)).ok()
    }

    #[cfg(unix)]
    pub(super) fn continued(&mut self, app: &App) {
        // SAFETY: these calls only read process-group identifiers for stdout.
        if unsafe { libc::tcgetpgrp(libc::STDOUT_FILENO) == libc::getpgrp() } {
            // A shell prompt may have discarded the previous status record.
            self.last_status = None;
            self.status(app);
            self.resume(app);
        }
    }

    fn set_status(&mut self, state: &'static str) {
        if self.status_enabled && self.last_status != Some(state) {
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
        let Some(launch) = &self.launch else { return };
        let sequence = app.session_id.as_deref().and_then(|id| {
            let target = launch.target(&app.root, id);
            encode(launch.token, std::process::id(), now(), Some(target))
        });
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
            && let Some(launch) = &self.launch
            && let Some(sequence) = encode(launch.token, std::process::id(), now(), None)
        {
            emit(&sequence);
            self.resume_active = false;
        }
    }
}

// Login can exit before the main session loop reaches normal cleanup.
impl Drop for ProgramReports {
    fn drop(&mut self) {
        self.clear_status();
    }
}

fn reported_state(app: &App) -> &'static str {
    if !app.elicitations.is_empty() {
        return "blocked:kind=question";
    }
    if app.phase == Phase::Blocked {
        return "blocked";
    }
    if let Some(switch) = &app.model_switch {
        return if switch.warning.is_some() {
            "blocked:kind=question"
        } else {
            "working"
        };
    }
    if app.phase == Phase::Idle {
        "idle"
    } else {
        "working"
    }
}

struct Launch {
    token: &'static str,
    executable: std::path::PathBuf,
    cwd: std::path::PathBuf,
}

impl Launch {
    // After an atomic update, Linux can append " (deleted)" to current_exe().
    // Keep the original install path and launch directory across session switches.
    fn capture(token: &'static str) -> Option<Self> {
        Some(Self {
            token,
            executable: std::env::current_exe().ok()?,
            cwd: std::env::current_dir().ok()?,
        })
    }

    fn target<'a>(&'a self, root: &'a std::path::Path, id: &'a str) -> Target<'a> {
        Target {
            executable: &self.executable,
            cwd: &self.cwd,
            root,
            id,
        }
    }
}

struct Target<'a> {
    executable: &'a std::path::Path,
    cwd: &'a std::path::Path,
    root: &'a std::path::Path,
    id: &'a str,
}

fn report_path(path: &std::path::Path) -> Option<String> {
    let text = path.to_str()?;
    if !path.is_absolute() || text.contains(char::is_control) {
        return None;
    }
    #[cfg(windows)]
    return windows_path(text);
    #[cfg(not(windows))]
    Some(text.to_owned())
}

// OSC 7577 accepts drive and UNC paths, not Win32 device namespaces.
#[cfg(any(windows, test))]
fn windows_path(path: &str) -> Option<String> {
    let path = path.replace('/', r"\");
    let path = if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{unc}")
    } else if let Some(drive) = path.strip_prefix(r"\\?\") {
        drive.to_owned()
    } else {
        path
    };
    if let Some(unc) = path.strip_prefix(r"\\") {
        let mut components = unc.split('\\');
        if matches!(components.next()?, "" | "." | "?") || components.next()?.is_empty() {
            return None;
        }
    } else if !matches!(
        path.as_bytes(),
        [b'a'..=b'z' | b'A'..=b'Z', b':', b'\\', ..]
    ) {
        return None;
    }
    Some(path)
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

fn encode(token: &str, pid: u32, time: u64, target: Option<Target<'_>>) -> Option<String> {
    if time == 0 || pid == 0 {
        return None;
    }
    let mut body = format!("pid={pid}:time={time}:");
    if let Some(target) = target {
        let executable = report_path(target.executable)?;
        let root = report_path(target.root)?;
        let cwd = report_path(target.cwd)?;
        kit_core::session::validate_id(target.id).ok()?;
        let resume = format!("--resume={}", target.id);
        let argv =
            [executable.as_str(), "tui", "--root", &root, &resume].map(|arg| STANDARD.encode(arg));
        body.push_str("argv=");
        body.push_str(&argv.join(","));
        body.push_str(":cwd=");
        body.push_str(&STANDARD.encode(cwd));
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
    fn remote_sessions_only_report_status_and_redirects_report_nothing() {
        let remote = ProgramReports::from_terminal(true, true, Some("test"));
        assert!(remote.status_enabled);
        assert!(remote.launch.is_none());

        let redirected = ProgramReports::from_terminal(false, false, Some("test"));
        assert!(!redirected.status_enabled);
        assert!(redirected.launch.is_none());
    }

    #[test]
    fn switched_session_uses_original_launch_paths() {
        let launch = Launch {
            token: "test",
            executable: "/original/kit".into(),
            cwd: "/original/work".into(),
        };
        let target = launch.target("/project".as_ref(), "s-new");
        assert_eq!(target.executable, launch.executable);
        assert_eq!(target.cwd, launch.cwd);
        assert_eq!(target.id, "s-new");
    }

    #[test]
    fn maps_windows_paths_without_device_prefixes() {
        for (input, expected) in [
            (r"\\?\C:\code\app", r"C:\code\app"),
            (r"\\?\UNC\server\share\app", r"\\server\share\app"),
        ] {
            assert_eq!(windows_path(input).as_deref(), Some(expected));
        }
        for invalid in ["C:code", r"\code", r"\\.\pipe\kit", r"\\?\Volume{123}\app"] {
            assert!(windows_path(invalid).is_none());
        }
    }

    #[test]
    fn model_switch_waits_for_confirmation() {
        let mut app = App::new(
            "/tmp".into(),
            "provider".into(),
            "model".into(),
            String::new(),
        );
        assert_eq!(reported_state(&app), "idle");
        app.begin_model_switch(
            super::super::app::ModelChoice {
                id: "provider:target".into(),
                provider: "provider".into(),
                model: "target".into(),
            },
            false,
        )
        .unwrap();
        assert_eq!(reported_state(&app), "working");
        app.model_switch.as_mut().unwrap().warning =
            Some(kit_core::protocols::acp::model_switch::Warning {
                token: 42,
                guarded_tokens: "120000".into(),
                target_window: 150000,
            });
        assert_eq!(reported_state(&app), "blocked:kind=question");
    }

    #[cfg(unix)]
    fn target(root: &str) -> Target<'_> {
        Target {
            executable: "/bin/kit".as_ref(),
            cwd: "/work".as_ref(),
            root: root.as_ref(),
            id: "-draft",
        }
    }

    #[test]
    #[cfg(unix)]
    fn signs_executable_root_flag_like_id_and_distinct_launch_directory() {
        assert_eq!(
            encode("test", 42, 123, Some(target("/a b"))).unwrap(),
            "\x1b]7577;pid=42:time=123:argv=L2Jpbi9raXQ=,dHVp,LS1yb290,L2EgYg==,LS1yZXN1bWU9LWRyYWZ0:cwd=L3dvcms=:mac=fad7feeedeeae8eed78f34c818f6f3d18ee94151f79973be1eefbe5f58264051\x1b\\"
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
    #[cfg(unix)]
    fn rejects_invalid_targets() {
        for root in ["relative", "/bad\npath", &format!("/{}", "x".repeat(2048))] {
            assert!(encode("test", 42, 123, Some(target(root))).is_none());
        }
    }
}
