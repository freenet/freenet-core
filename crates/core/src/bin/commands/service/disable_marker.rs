//! Which daemon-disabled marker a `freenet service` command acts on, and as
//! which user.
//!
//! The node looks for the marker in its OWN config directory (see
//! `commands::daemon_control`). For a user service that is the config directory
//! of whoever runs the command. A `--system` service on Linux runs the node as
//! another account, while the command runs as root under `sudo`: there the
//! marker belongs in the service account's config directory, or the node never
//! sees it and `service disable` merely restarts it.
//!
//! Root never touches the marker itself in that case. The directory is under
//! the service account's control, so a root process following its symlinks
//! could be sent elsewhere, and a directory root created there would be closed
//! to the node (the process umask is `077`). A child process that has dropped
//! to the service account (`freenet service disable-marker`) does the write.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

use crate::commands::daemon_control;

/// The account a system-wide service runs its node as.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SystemNode {
    pub(super) uid: u32,
    pub(super) gid: u32,
    /// `HOME` as the node sees it.
    pub(super) home: PathBuf,
    /// The setting, if any, that puts the node's config directory somewhere
    /// other than under `home`.
    pub(super) moved_by: Option<String>,
}

/// How this process can change the marker.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Access {
    /// Write it in this process.
    Direct,
    /// This process is root and the node is not: write it from a child running
    /// as the node's account.
    #[cfg(target_os = "linux")]
    AsNode(SystemNode),
    /// This process is neither root nor the node's account (this uid).
    #[cfg(target_os = "linux")]
    NeedsRoot(u32),
}

/// The daemon-disabled marker of one node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MarkerSite {
    config_dir: PathBuf,
    access: Access,
    /// Whether this is the system-wide service's node.
    system: bool,
    /// Whether the caller named `config_dir`, so that a suggested command has
    /// to name it too.
    named: bool,
}

impl MarkerSite {
    /// The marker in `config_dir`, written by this process.
    pub(super) fn own(config_dir: PathBuf) -> Self {
        Self {
            config_dir,
            access: Access::Direct,
            system: false,
            named: false,
        }
    }

    /// The marker of the system service whose node runs as `node`, for
    /// `service <subcommand>` running with effective uid `euid`. `named_dir` is
    /// the config directory the caller named, if any.
    #[cfg(target_os = "linux")]
    fn of_system_node(
        node: SystemNode,
        named_dir: Option<&Path>,
        euid: u32,
        subcommand: &str,
    ) -> Result<Self> {
        let own_dir = super::purge::linux_config_dir(&node.home);
        // The child does not share this process's working directory.
        let named_dir = named_dir
            .map(|dir| {
                std::path::absolute(dir)
                    .with_context(|| format!("could not resolve {}", dir.display()))
            })
            .transpose()?;
        let (config_dir, named) = match (named_dir, &node.moved_by) {
            (None, None) => (own_dir, false),
            (None, Some(setting)) => anyhow::bail!(
                "the system service may choose its own config directory ({setting}). \
                 Name the directory that holds the node's config.toml: \
                 sudo freenet --config-dir <DIR> service {subcommand} --system"
            ),
            (Some(dir), None) => {
                if !same_dir(&dir, &own_dir) {
                    anyhow::bail!(
                        "the system service's config directory is {}, not {}",
                        own_dir.display(),
                        dir.display()
                    );
                }
                (own_dir, false)
            }
            (Some(dir), Some(_)) => {
                // A node writes its config file when it starts, before it looks
                // for the marker, so a directory without one is not the node's.
                let missing = |file: &str| matches!(dir.join(file).try_exists(), Ok(false));
                if missing("config.toml") && missing("config.json") {
                    anyhow::bail!(
                        "{} holds no config.toml, so it is not the config directory of a node \
                         that has run",
                        dir.display()
                    );
                }
                (dir, true)
            }
        };
        let access = if euid == node.uid {
            Access::Direct
        } else if euid == 0 {
            Access::AsNode(node)
        } else {
            Access::NeedsRoot(node.uid)
        };
        Ok(Self {
            config_dir,
            access,
            system: true,
            named,
        })
    }

    /// `sudo freenet service <subcommand> --system` for this node.
    fn system_command(&self, subcommand: &str) -> String {
        let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("freenet"));
        let named_dir = self.named.then_some(self.config_dir.as_path());
        super::linux::system_service_command_in(&exe, named_dir, subcommand)
    }

    /// The command that undoes a `service disable` of this node.
    pub(super) fn enable_command(&self) -> String {
        if self.system {
            self.system_command("enable")
        } else {
            "freenet service enable".to_string()
        }
    }

    /// The config directory that holds the marker.
    pub(super) fn config_dir(&self) -> &Path {
        &self.config_dir
    }

    pub(super) fn path(&self) -> PathBuf {
        daemon_control::disabled_marker_path(&self.config_dir)
    }

    /// Whether the marker is there. Fails if this process may not look.
    pub(super) fn is_disabled(&self) -> std::io::Result<bool> {
        self.path().try_exists()
    }

    /// Write the marker. Returns whether the daemon was already disabled.
    pub(super) fn disable(&self) -> Result<bool> {
        self.change(MarkerAction::Set).with_context(|| {
            format!(
                "failed to write daemon-disabled marker in {}",
                self.config_dir.display()
            )
        })
    }

    /// Remove the marker. Returns whether the daemon was disabled.
    pub(super) fn enable(&self) -> Result<bool> {
        self.change(MarkerAction::Clear).with_context(|| {
            format!(
                "failed to remove daemon-disabled marker in {}",
                self.config_dir.display()
            )
        })
    }

    fn change(&self, action: MarkerAction) -> Result<bool> {
        match &self.access {
            Access::Direct => Ok(action.apply(&self.config_dir)?),
            #[cfg(target_os = "linux")]
            Access::AsNode(node) => {
                let exe = std::env::current_exe().context("Failed to get current executable")?;
                let mut cmd = marker_command(&exe, action, &self.config_dir, &node.home);
                // With `uid` set and this process root, std also clears the
                // supplementary groups.
                std::os::unix::process::CommandExt::uid(&mut cmd, node.uid);
                std::os::unix::process::CommandExt::gid(&mut cmd, node.gid);
                run_marker_command(cmd)
                    .with_context(|| format!("as the service account (uid {})", node.uid))
            }
            #[cfg(target_os = "linux")]
            Access::NeedsRoot(uid) => {
                let subcommand = match action {
                    MarkerAction::Set => "disable",
                    MarkerAction::Clear => "enable",
                };
                anyhow::bail!(
                    "the system service runs as another account (uid {uid}), so this needs root; \
                     try:\n  {}",
                    self.system_command(subcommand)
                )
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn same_dir(a: &Path, b: &Path) -> bool {
    a == b || matches!((a.canonicalize(), b.canonicalize()), (Ok(a), Ok(b)) if a == b)
}

/// The marker site of the system-wide service, or `None` outside system mode,
/// where the command acts on the invoking user's own config directory.
#[cfg(target_os = "linux")]
pub(super) fn system_marker_site(
    system_mode: bool,
    named_dir: Option<&Path>,
    euid: u32,
    subcommand: &str,
    system_node: impl FnOnce() -> Result<SystemNode>,
) -> Option<Result<MarkerSite>> {
    system_mode.then(|| MarkerSite::of_system_node(system_node()?, named_dir, euid, subcommand))
}

/// What `freenet service disable-marker` does to the marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum MarkerAction {
    /// Write it.
    Set,
    /// Remove it.
    Clear,
}

impl MarkerAction {
    /// Returns whether the marker was there before.
    fn apply(self, config_dir: &Path) -> std::io::Result<bool> {
        match self {
            MarkerAction::Set => daemon_control::write_disabled_marker(config_dir),
            MarkerAction::Clear => daemon_control::remove_disabled_marker(config_dir),
        }
    }
}

/// What the child prints when the marker was there before, and when not.
#[cfg(target_os = "linux")]
const WAS_PRESENT: &str = "marker was present";
#[cfg(target_os = "linux")]
const WAS_ABSENT: &str = "marker was absent";

/// `freenet service disable-marker`: the child half of [`Access::AsNode`].
#[cfg(target_os = "linux")]
pub(super) fn run_as_child(action: MarkerAction, config_dir: &Path) -> Result<()> {
    let was_present = action.apply(config_dir)?;
    println!("{}", if was_present { WAS_PRESENT } else { WAS_ABSENT });
    Ok(())
}

/// The child command, without the account it runs as. It gets a clean
/// environment: root's is not the service account's to read.
#[cfg(target_os = "linux")]
fn marker_command(
    exe: &Path,
    action: MarkerAction,
    config_dir: &Path,
    home: &Path,
) -> std::process::Command {
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["service", "disable-marker"])
        .arg(match action {
            MarkerAction::Set => "set",
            MarkerAction::Clear => "clear",
        })
        .arg(config_dir)
        .env_clear()
        .env("HOME", home)
        .current_dir("/")
        .stdin(std::process::Stdio::null());
    cmd
}

/// Run the child and read back whether the marker was there before. Anything
/// but a clean, understood answer is an error: the caller must not go on to
/// restart a node whose marker may be missing.
#[cfg(target_os = "linux")]
fn run_marker_command(mut cmd: std::process::Command) -> Result<bool> {
    let output = cmd
        .output()
        .with_context(|| format!("could not run {}", cmd.get_program().to_string_lossy()))?;
    if !output.status.success() {
        // Relayed rather than inherited: the child must not hold the
        // administrator's terminal, nor send control characters to it.
        let stderr: String = String::from_utf8_lossy(&output.stderr)
            .trim()
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        anyhow::bail!("the marker command failed ({}): {stderr}", output.status);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    match stdout.trim() {
        WAS_PRESENT => Ok(true),
        WAS_ABSENT => Ok(false),
        other => anyhow::bail!("unexpected answer from the marker command: {other:?}"),
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    fn node(uid: u32, home: &Path) -> SystemNode {
        SystemNode {
            uid,
            gid: uid,
            home: home.to_path_buf(),
            moved_by: None,
        }
    }

    /// Regression: `sudo freenet service disable --system` put the marker in
    /// root's config directory, which the service's node never reads, and then
    /// restarted the node.
    #[test]
    fn system_marker_goes_to_the_service_account_not_the_invoking_root() {
        let alice = node(1000, Path::new("/home/alice"));
        let site = system_marker_site(true, None, 0, "disable", || Ok(alice.clone()))
            .expect("system mode must not use the invoking user's config directory")
            .unwrap();
        assert_eq!(
            site.path(),
            Path::new("/home/alice/.config/freenet/daemon-disabled")
        );
        assert_eq!(site.access, Access::AsNode(alice), "root must not write it");
    }

    #[test]
    fn user_mode_does_not_look_up_the_system_service() {
        let unused = || -> Result<SystemNode> { panic!("must not look up the system service") };
        assert!(system_marker_site(false, None, 1000, "disable", unused).is_none());
    }

    /// A node whose config directory is elsewhere never sees a marker under its
    /// home, so guessing would report a running node as off.
    #[test]
    fn a_moved_config_dir_must_be_named_and_is_still_written_as_the_node() {
        let mut alice = node(1000, Path::new("/home/alice"));
        alice.moved_by = Some("--config-dir in ExecStart=".into());
        let site = |dir, euid, subcommand| {
            system_marker_site(true, dir, euid, subcommand, || Ok(alice.clone())).unwrap()
        };

        for subcommand in ["disable", "enable", "status"] {
            let err = format!("{:#}", site(None, 0, subcommand).unwrap_err());
            assert!(err.contains("--config-dir in ExecStart="), "{err}");
            let example = format!("sudo freenet --config-dir <DIR> service {subcommand} --system");
            assert!(err.contains(&example), "{err}");
            assert!(!err.contains("  "), "runs of spaces: {err}");
        }

        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("a b");
        // A mistyped directory must not be created and reported as success.
        assert!(site(Some(&dir), 0, "disable").is_err());
        std::fs::create_dir(&dir).unwrap();
        assert!(site(Some(&dir), 0, "disable").is_err());
        std::fs::write(dir.join("config.toml"), "").unwrap();
        let named = site(Some(&dir), 0, "disable").unwrap();
        assert_eq!(named.path(), dir.join("daemon-disabled"));
        assert_eq!(named.access, Access::AsNode(alice.clone()));

        // Suggested commands work only if they name the directory too.
        let flag = format!(" --config-dir '{}' service enable --system", dir.display());
        assert!(named.enable_command().ends_with(&flag));
        let unrelated = site(Some(&dir), 1001, "enable").unwrap();
        let err = format!("{:#}", unrelated.enable().unwrap_err());
        assert!(err.contains(&flag), "{err}");

        // The child does not share this process's working directory.
        let cwd = std::env::current_dir().unwrap();
        let here = tempfile::tempdir_in(&cwd).unwrap();
        std::fs::write(here.path().join("config.toml"), "").unwrap();
        let name = Path::new(here.path().file_name().unwrap());
        let relative = site(Some(name), 0, "disable").unwrap();
        assert_eq!(relative.path(), cwd.join(name).join("daemon-disabled"));

        // An unrelated user's `status` must not answer for a mistyped one.
        assert!(site(Some(&temp.path().join("typo")), 1001, "status").is_err());
    }

    /// Naming some other node's directory must not report this one as off.
    #[test]
    fn a_named_dir_that_is_not_the_services_is_refused() {
        let temp = tempfile::tempdir().unwrap();
        let own = super::super::purge::linux_config_dir(&temp.path().join("alice"));
        let other = temp.path().join("other");
        for dir in [&own, &other] {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(dir.join("config.toml"), "").unwrap();
        }
        let site = |dir: &Path| {
            let alice = node(1000, &temp.path().join("alice"));
            MarkerSite::of_system_node(alice, Some(dir), 0, "disable")
        };
        let err = format!("{:#}", site(&other).unwrap_err());
        assert!(err.contains(own.to_str().unwrap()), "{err}");
        assert_eq!(site(&own).unwrap().path(), own.join("daemon-disabled"));
        // Another name for the same directory is fine.
        let link = temp.path().join("link");
        std::os::unix::fs::symlink(&own, &link).unwrap();
        assert!(site(&link).is_ok());
    }

    #[test]
    fn enable_command_fits_the_service() {
        let alice = node(1000, Path::new("/home/alice"));
        let system = MarkerSite::of_system_node(alice, None, 0, "disable").unwrap();
        let command = system.enable_command();
        assert!(
            command.starts_with("sudo ") && command.ends_with(" service enable --system"),
            "{command}"
        );
        assert_eq!(
            MarkerSite::own("/x".into()).enable_command(),
            "freenet service enable"
        );
    }

    #[test]
    fn an_unresolvable_system_service_is_an_error_not_a_fallback() {
        let site = system_marker_site(true, None, 0, "disable", || anyhow::bail!("no unit"));
        assert!(site.expect("must not fall back").is_err());
    }

    #[test]
    fn the_service_account_and_a_root_node_need_no_child() {
        let alice = node(1000, Path::new("/home/alice"));
        assert_eq!(
            MarkerSite::of_system_node(alice, None, 1000, "disable")
                .unwrap()
                .access,
            Access::Direct
        );
        let root =
            MarkerSite::of_system_node(node(0, Path::new("/root")), None, 0, "disable").unwrap();
        assert_eq!(root.access, Access::Direct);
        assert_eq!(
            root.path(),
            Path::new("/root/.config/freenet/daemon-disabled")
        );
    }

    /// An unrelated user used to get a marker in their own config directory
    /// and a success message.
    #[test]
    fn an_unrelated_user_is_told_to_use_sudo_and_nothing_is_written() {
        let home = tempfile::tempdir().unwrap();
        for node_uid in [0, 1000] {
            let site =
                MarkerSite::of_system_node(node(node_uid, home.path()), None, 1001, "disable")
                    .unwrap();
            assert!(!site.is_disabled().unwrap());
            for (result, subcommand) in [(site.disable(), "disable"), (site.enable(), "enable")] {
                let err = format!("{:#}", result.unwrap_err());
                assert!(err.contains("sudo "), "{err}");
                assert!(
                    err.contains(&format!("service {subcommand} --system")),
                    "{err}"
                );
            }
            assert!(std::fs::read_dir(home.path()).unwrap().next().is_none());
        }
    }

    #[test]
    fn own_site_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let site = MarkerSite::own(dir.path().join("config"));
        assert!(!site.is_disabled().unwrap());
        assert!(!site.disable().unwrap());
        assert!(site.is_disabled().unwrap());
        assert!(site.disable().unwrap());
        assert!(site.enable().unwrap());
        assert!(!site.enable().unwrap());
        assert!(!site.is_disabled().unwrap());
    }

    /// A child that fails or answers something else must stop the command
    /// before it restarts the node.
    #[test]
    fn only_an_understood_answer_from_the_child_counts() {
        let sh = |script: &str| {
            let mut cmd = std::process::Command::new("/bin/sh");
            cmd.args(["-c", script]);
            run_marker_command(cmd)
        };
        assert!(sh(&format!("echo '{WAS_PRESENT}'")).unwrap());
        assert!(!sh(&format!("echo '{WAS_ABSENT}'")).unwrap());
        assert!(sh(&format!("echo '{WAS_ABSENT}'; exit 1")).is_err());
        assert!(sh("echo something else").is_err());
        let err = format!(
            "{:#}",
            sh(r"printf 'no\033[2J way' >&2; exit 1").unwrap_err()
        );
        assert!(err.contains("way") && !err.contains('\u{1b}'), "{err:?}");
        assert!(sh("true").is_err());
        assert!(run_marker_command(std::process::Command::new("/nonexistent/freenet")).is_err());
    }

    /// The child's arguments must parse as the hidden subcommand, for a config
    /// directory with any name, and it must not inherit root's environment.
    #[test]
    fn child_command_parses_and_has_a_clean_environment() {
        use crate::commands::service::ServiceCommand;
        #[derive(clap::Parser)]
        struct Probe {
            #[command(subcommand)]
            service: Service,
        }
        #[derive(clap::Subcommand)]
        enum Service {
            #[command(subcommand)]
            Service(ServiceCommand),
        }
        for (action, dir) in [
            (MarkerAction::Set, "/home/al ice/.config/freenet"),
            (MarkerAction::Clear, "/home/bob/.config/freenet"),
        ] {
            let cmd = marker_command(
                Path::new("/bin/freenet"),
                action,
                Path::new(dir),
                Path::new("/home/x"),
            );
            let argv = std::iter::once(cmd.get_program()).chain(cmd.get_args());
            let Service::Service(parsed) = <Probe as clap::Parser>::try_parse_from(argv)
                .unwrap_or_else(|e| panic!("{e}"))
                .service;
            let ServiceCommand::DisableMarker {
                action: parsed_action,
                config_dir,
            } = parsed
            else {
                panic!("parsed as {parsed:?}");
            };
            assert_eq!(parsed_action, action);
            assert_eq!(config_dir, Path::new(dir));
            let envs: Vec<_> = cmd.get_envs().collect();
            assert_eq!(
                envs,
                [("HOME".as_ref(), Some("/home/x".as_ref()))],
                "only HOME is passed on"
            );
        }
    }
}
