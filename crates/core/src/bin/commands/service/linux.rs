// Most items in this module are `#[cfg(target_os = "linux")]`, so gate Linux-only
// imports (`anyhow`) while keeping `Path` ungated for cross-platform unit-tested
// helpers such as `system_service_command`.
#[cfg(target_os = "linux")]
use anyhow::{Context, Result};
use std::path::Path;

#[cfg(target_os = "linux")]
use super::disable_marker::SystemNode;

/// Path to the system-wide systemd service file.
#[cfg(target_os = "linux")]
const SYSTEM_SERVICE_PATH: &str = "/etc/systemd/system/freenet.service";

/// Standard permissions for root-owned system systemd unit files and sidecars
/// under `/etc/systemd/system/`. Explicit `chmod` is required because `main()`
/// tightens the process umask to `0o077` for secret files (#4196).
#[cfg(target_os = "linux")]
pub(crate) const SYSTEM_UNIT_FILE_MODE: u32 = 0o644;

/// Mode for newly created XDG parent directories (`~/.local`, `~/.local/state`)
/// when `sudo freenet service install --system` creates them for the service user.
#[cfg(target_os = "linux")]
const XDG_PARENT_DIR_MODE: u32 = 0o755;

/// Mode for Freenet's own state/log directory (`~/.local/state/freenet`).
#[cfg(target_os = "linux")]
const LOG_DIR_MODE: u32 = 0o700;

/// The `ExecStartPre` orphan reaper shared VERBATIM by the user and system
/// units (#3967, #5187). The reap conditions and the escaping rules are
/// documented in the user unit template, next to where it is rendered. It is
/// substituted as a `format!` ARGUMENT, so its braces are literal and its `$$`
/// is the systemd escape that collapses to one `$` for `/bin/sh`.
#[cfg(target_os = "linux")]
const ORPHAN_REAP_PREFLIGHT: &str = concat!(
    "ExecStartPre=-/bin/sh -c '",
    "self=$$$$; mycg=$$(cat /proc/$$self/cgroup 2>/dev/null); v=\"\"; ",
    "for pid in $$(pgrep -f -u \"$$(id -u)\" \"freenet network\" 2>/dev/null); do ",
    "[ \"$$pid\" = \"$$self\" ] && continue; ",
    "[ \"$$pid\" = \"1\" ] && continue; ",
    "ppid=$$(sed \"s/.*) //\" /proc/$$pid/stat 2>/dev/null | cut -d\" \" -f2); ",
    "[ \"$$ppid\" = \"1\" ] || continue; ",
    "comm=$$(cat /proc/$$pid/comm 2>/dev/null); ",
    "case \"$$comm\" in *freenet*) ;; *) continue ;; esac; ",
    "args=$$(ps -ww -o args= -p \"$$pid\" 2>/dev/null); ",
    "case \"$$args\" in \"\"|*--ws-api-port*|*--config-dir*) continue ;; esac; ",
    "grep -qaE \"(^|[^A-Z_])(WS_API_PORT|CONFIG_DIR)=\" /proc/$$pid/environ 2>/dev/null; ",
    "[ $$? -eq 1 ] || continue; ",
    "cg=$$(cat /proc/$$pid/cgroup 2>/dev/null); ",
    "[ -n \"$$cg\" ] || continue; ",
    "if [ \"$$cg\" != \"$$mycg\" ]; then ",
    "s=0; ",
    "for u in $$(grep -oE \"[^/]*[.]service(/|$$)\" /proc/$$pid/cgroup 2>/dev/null | cut -d/ -f1 | sort -u); do ",
    "mp=$$(timeout 5 systemctl show -p MainPID \"$$u\" 2>/dev/null | cut -d= -f2); ",
    "{ [ -z \"$$mp\" ] || [ \"$$mp\" = \"$$pid\" ]; } && s=1; ",
    "done; ",
    "[ $$s = 1 ] && continue; ",
    "fi; ",
    "echo \"freenet pre-flight: stopping orphaned node $$pid\" >&2; ",
    "kill -TERM \"$$pid\" 2>/dev/null && v=\"$$v $$pid\"; ",
    "done; ",
    "w=0; while [ -n \"$$v\" ] && [ $$w -lt 45 ]; do ",
    "a=\"\"; for p in $$v; do kill -0 \"$$p\" 2>/dev/null && a=\"$$a $$p\"; done; v=$$a; ",
    "[ -z \"$$v\" ] && break; sleep 1; w=$$((w+1)); ",
    "done; ",
    "for p in $$v; do ",
    "case \"$$(cat /proc/$$p/comm 2>/dev/null)\" in *freenet*) kill -KILL \"$$p\" 2>/dev/null ;; esac; ",
    "done; ",
    "w=0; while [ -n \"$$v\" ] && [ $$w -lt 5 ]; do ",
    "a=\"\"; for p in $$v; do kill -0 \"$$p\" 2>/dev/null && a=\"$$a $$p\"; done; v=$$a; ",
    "[ -z \"$$v\" ] && break; sleep 1; w=$$((w+1)); ",
    "done",
    "'"
);

/// Check if a system-wide Freenet service is installed.
#[cfg(target_os = "linux")]
fn has_system_service() -> bool {
    Path::new(SYSTEM_SERVICE_PATH).exists()
}

/// Check if a user-level Freenet service is installed.
#[cfg(target_os = "linux")]
fn has_user_service() -> bool {
    dirs::home_dir()
        .map(|h| user_unit(&h).exists())
        .unwrap_or(false)
}

/// The systemd unit of the per-user service of the user with this home.
#[cfg(target_os = "linux")]
fn user_unit(home: &Path) -> std::path::PathBuf {
    home.join(".config/systemd/user/freenet.service")
}

/// Validate a Linux service username before using it in `getent`, systemd unit
/// templates, or path fallbacks. Rejects empty strings, `root`, `.`/`..`,
/// leading `-` (option injection), `:` (`chown` group separator), `/` or `\`
/// (path traversal), and whitespace/control bytes (unit directive injection).
#[cfg(target_os = "linux")]
fn validate_service_username(username: &str) -> Result<()> {
    if username == "root" {
        anyhow::bail!(
            "Refusing to install system service running as root.\n\
             Run with sudo from a non-root user account so SUDO_USER is set,\n\
             or set the USER environment variable to the desired service user."
        );
    }
    if username.is_empty()
        || username == "."
        || username == ".."
        || username.starts_with('-')
        || !username
            .bytes()
            .all(|b| b > 0x20 && b < 0x7f && b != b':' && b != b'/' && b != b'\\')
    {
        anyhow::bail!(
            "Invalid service username {username:?}. Must be a non-empty Unix account name \
             without leading '-', ':', '/', whitespace, or control characters."
        );
    }
    Ok(())
}

/// Parse `(uid, gid, home_dir)` from a single colon-delimited `/etc/passwd`
/// line (`username:x:uid:gid:gecos:home:shell`), requiring field 0 to match
/// `expected_username` exactly so multi-line output or numeric UIDs cannot
/// alias another account (such as `root`).
#[cfg(target_os = "linux")]
fn parse_passwd_entry(
    line: &str,
    expected_username: &str,
) -> Option<(u32, u32, std::path::PathBuf)> {
    let mut fields = line.trim_end_matches(['\r', '\n']).split(':');
    let user = fields.next()?;
    if user != expected_username {
        return None;
    }
    let _passwd = fields.next()?;
    let uid = fields.next()?.parse::<u32>().ok()?;
    let gid = fields.next()?.parse::<u32>().ok()?;
    let _gecos = fields.next()?;
    let home = fields.next()?.trim();
    if home.is_empty() {
        return None;
    }
    Some((uid, gid, std::path::PathBuf::from(home)))
}

/// Look up `(uid, gid, home_dir)` for `username` via `getent passwd --`,
/// falling back to scanning `/etc/passwd` line-by-line if `getent` is
/// unavailable.
#[cfg(target_os = "linux")]
fn lookup_passwd_entry(username: &str) -> Option<(u32, u32, std::path::PathBuf)> {
    if validate_service_username(username).is_err() {
        return None;
    }
    query_passwd(username)
}

/// [`lookup_passwd_entry`] without the check on `username`, which must be
/// `root` or have passed [`validate_service_username`].
#[cfg(target_os = "linux")]
fn query_passwd(username: &str) -> Option<(u32, u32, std::path::PathBuf)> {
    if let Ok(output) = std::process::Command::new("getent")
        .args(["passwd", "--", username])
        .output()
    {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if let Some(first_line) = stdout.lines().next() {
                if let Some(entry) = parse_passwd_entry(first_line, username) {
                    return Some(entry);
                }
            }
        }
    }
    if let Ok(passwd) = std::fs::read_to_string("/etc/passwd") {
        for line in passwd.lines() {
            if let Some(entry) = parse_passwd_entry(line, username) {
                return Some(entry);
            }
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn osstr_to_cstring(s: &std::ffi::OsStr) -> Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    std::ffi::CString::new(s.as_bytes())
        .with_context(|| format!("Path contains interior NUL byte: {:?}", s))
}

#[cfg(target_os = "linux")]
fn open_dir_at_raw(
    parent_fd: libc::c_int,
    name: &std::ffi::CStr,
    nofollow: bool,
) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::FromRawFd;

    let mut flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
    if nofollow {
        flags |= libc::O_NOFOLLOW;
    }
    // SAFETY: `name` is a valid NUL-terminated C string; `openat` returns either
    // a new file descriptor owned by this caller or -1 with errno set.
    let fd = unsafe { libc::openat(parent_fd, name.as_ptr(), flags) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd >= 0` is a freshly opened descriptor owned exclusively here.
    Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
fn mkdirat_dir(
    parent_fd: &std::os::fd::OwnedFd,
    name: &std::ffi::CStr,
    mode: u32,
) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd;

    // SAFETY: `parent_fd` is an open directory fd and `name` is NUL-terminated.
    let rc = unsafe { libc::mkdirat(parent_fd.as_raw_fd(), name.as_ptr(), mode as libc::mode_t) };
    if rc == 0 {
        Ok(true)
    } else {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::AlreadyExists {
            Ok(false)
        } else {
            Err(err)
        }
    }
}

#[cfg(target_os = "linux")]
fn fstat_fd(fd: &std::os::fd::OwnedFd) -> std::io::Result<libc::stat> {
    use std::os::fd::AsRawFd;

    // SAFETY: `libc::stat` is a plain C POD struct where all-zeroes is valid.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor and `st` is a valid writable pointer.
    let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut st) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(st)
}

#[cfg(target_os = "linux")]
fn fstatat_nofollow(parent_fd: libc::c_int, name: &std::ffi::CStr) -> std::io::Result<libc::stat> {
    // SAFETY: `libc::stat` is a plain C POD struct where all-zeroes is valid.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `parent_fd` is an open directory fd, `name` is NUL-terminated,
    // and `st` is a valid writable pointer.
    let rc = unsafe { libc::fstatat(parent_fd, name.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(st)
}

#[cfg(target_os = "linux")]
fn fchmod_fd(fd: &std::os::fd::OwnedFd, mode: u32) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: `fd` is an open file/directory descriptor.
    let rc = unsafe { libc::fchmod(fd.as_raw_fd(), mode as libc::mode_t) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn fchown_fd(fd: &std::os::fd::OwnedFd, uid: u32, gid: u32) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: `fd` is an open file/directory descriptor.
    let rc = unsafe { libc::fchown(fd.as_raw_fd(), uid as libc::uid_t, gid as libc::gid_t) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn dup_fd(fd: &std::os::fd::OwnedFd) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::{AsRawFd, FromRawFd};

    // SAFETY: `fd` is an open descriptor; `fcntl(F_DUPFD_CLOEXEC)` returns a
    // freshly duplicated descriptor with FD_CLOEXEC set or -1 on error.
    let dup = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `dup >= 0` is a new descriptor owned exclusively by this caller.
    Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(dup) })
}

#[cfg(target_os = "linux")]
struct DirGuard(*mut libc::DIR);

#[cfg(target_os = "linux")]
impl Drop for DirGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was returned by `fdopendir` and is closed once here.
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn open_reg_at_nofollow(
    parent_fd: libc::c_int,
    name: &std::ffi::CStr,
) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::FromRawFd;

    let flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC;
    // SAFETY: `parent_fd` is an open directory fd and `name` is NUL-terminated.
    let fd = unsafe { libc::openat(parent_fd, name.as_ptr(), flags) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd >= 0` is a freshly opened descriptor owned exclusively here.
    Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
}

/// FD-relative ownership repair for a directory (and optionally its
/// descendants). Uses `openat(O_DIRECTORY | O_NOFOLLOW)`, `open_reg_at_nofollow`,
/// `fstat`, and `fchown` on open descriptors so concurrent symlink swaps inside
/// a user-owned home directory cannot redirect root `chown` outside `dir_fd`.
///
/// Only entries currently owned by `repair_uid` (0 in production) whose
/// `(uid, gid)` differs from `(uid, gid)` are chowned, avoiding `EPERM` on
/// already-owned files under NFS `root_squash` or bind-mounts. Symlinks,
/// hardlinked regular files (`st_nlink > 1`), non-regular/non-directory nodes,
/// and entries that vanish during concurrent log rotation (`ENOENT`) are
/// skipped safely.
#[cfg(target_os = "linux")]
fn fchown_dir_tree(
    dir_fd: &std::os::fd::OwnedFd,
    uid: u32,
    gid: u32,
    repair_uid: u32,
    recursive: bool,
) -> Result<()> {
    fchown_dir_tree_with(
        dir_fd,
        uid,
        gid,
        repair_uid,
        recursive,
        |fd, label, u, g| {
            fchown_fd(fd, u, g)
                .with_context(|| format!("Failed to set ownership of {label} to {u}:{g}"))
        },
    )
}

#[cfg(target_os = "linux")]
fn fchown_dir_tree_with<F>(
    dir_fd: &std::os::fd::OwnedFd,
    uid: u32,
    gid: u32,
    repair_uid: u32,
    recursive: bool,
    mut chown_one: F,
) -> Result<()>
where
    F: FnMut(&std::os::fd::OwnedFd, &str, u32, u32) -> Result<()>,
{
    use std::ffi::CStr;
    use std::os::fd::IntoRawFd;

    let root_st = fstat_fd(dir_fd).context("Failed to stat directory for ownership update")?;
    if root_st.st_uid == repair_uid && (root_st.st_uid != uid || root_st.st_gid != gid) {
        chown_one(dir_fd, "<root>", uid, gid)?;
    }

    if !recursive {
        return Ok(());
    }

    let mut stack = vec![dup_fd(dir_fd).context("Failed to dup directory fd for traversal")?];
    while let Some(cur_fd) = stack.pop() {
        let raw_fd = cur_fd.into_raw_fd();
        // SAFETY: `raw_fd` is a valid open directory fd transferred exclusively
        // to `fdopendir`; if `fdopendir` fails we close `raw_fd` immediately.
        let dir_ptr = unsafe { libc::fdopendir(raw_fd) };
        if dir_ptr.is_null() {
            let err = std::io::Error::last_os_error();
            // SAFETY: `fdopendir` failed, so ownership of `raw_fd` stays with us.
            unsafe {
                libc::close(raw_fd);
            }
            return Err(err).context("Failed to open directory stream for ownership repair");
        }
        let guard = DirGuard(dir_ptr);
        // SAFETY: `guard.0` is a valid non-null `DIR*` for the loop lifetime.
        let cur_dirfd = unsafe { libc::dirfd(guard.0) };

        loop {
            // SAFETY: `__errno_location` returns the thread-local errno pointer
            // on Linux; resetting it before `readdir` distinguishes EOF from error.
            unsafe {
                *libc::__errno_location() = 0;
            }
            // SAFETY: `guard.0` is a valid `DIR*` owned exclusively by this loop.
            let entry = unsafe { libc::readdir(guard.0) };
            if entry.is_null() {
                // SAFETY: reading thread-local errno after `readdir` returned NULL.
                let errno = unsafe { *libc::__errno_location() };
                if errno != 0 {
                    return Err(std::io::Error::from_raw_os_error(errno))
                        .context("Failed reading directory entries during ownership repair");
                }
                break;
            }
            // SAFETY: `entry` is non-null and `d_name` is NUL-terminated.
            let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
            if name.to_bytes() == b"." || name.to_bytes() == b".." {
                continue;
            }

            let st = match fstatat_nofollow(cur_dirfd, name) {
                Ok(st) => st,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "Failed to inspect entry {:?} during ownership repair",
                            name.to_string_lossy()
                        )
                    });
                }
            };

            let ftype = st.st_mode & libc::S_IFMT;
            if ftype == libc::S_IFDIR {
                match open_dir_at_raw(cur_dirfd, name, true) {
                    Ok(sub_fd) => {
                        let sub_st = fstat_fd(&sub_fd)
                            .context("Failed to stat subdirectory during ownership repair")?;
                        if sub_st.st_uid == repair_uid
                            && (sub_st.st_uid != uid || sub_st.st_gid != gid)
                        {
                            chown_one(&sub_fd, &name.to_string_lossy(), uid, gid)?;
                        }
                        stack.push(sub_fd);
                    }
                    Err(e)
                        if matches!(
                            e.raw_os_error(),
                            Some(libc::ENOENT | libc::ELOOP | libc::ENOTDIR)
                        ) =>
                    {
                        continue;
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!(
                                "Failed to open subdirectory {:?} during ownership repair",
                                name.to_string_lossy()
                            )
                        });
                    }
                }
            } else if ftype == libc::S_IFREG {
                // Fast-path skip before opening; re-verified on the open fd
                // below via `fstat` to eliminate `fstatat` -> `fchown` TOCTOU.
                if st.st_nlink > 1
                    || st.st_uid != repair_uid
                    || (st.st_uid == uid && st.st_gid == gid)
                {
                    continue;
                }
                let file_fd = match open_reg_at_nofollow(cur_dirfd, name) {
                    Ok(fd) => fd,
                    Err(e)
                        if matches!(
                            e.raw_os_error(),
                            Some(libc::ENOENT | libc::ELOOP | libc::ENXIO | libc::EISDIR)
                        ) =>
                    {
                        continue;
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!(
                                "Failed to open file {:?} during ownership repair",
                                name.to_string_lossy()
                            )
                        });
                    }
                };
                let fd_st = fstat_fd(&file_fd).with_context(|| {
                    format!(
                        "Failed to stat open file {:?} during ownership repair",
                        name.to_string_lossy()
                    )
                })?;
                if (fd_st.st_mode & libc::S_IFMT) != libc::S_IFREG
                    || fd_st.st_nlink != 1
                    || fd_st.st_uid != repair_uid
                    || (fd_st.st_uid == uid && fd_st.st_gid == gid)
                {
                    continue;
                }
                chown_one(&file_fd, &name.to_string_lossy(), uid, gid)?;
            }
        }
    }

    Ok(())
}

/// Strip trailing `/` bytes from `home_dir` while preserving `"/"`, so
/// `openat(..., O_NOFOLLOW)` and `symlink_metadata` inspect the final path
/// component itself rather than following a symlink via trailing slash.
#[cfg(target_os = "linux")]
fn strip_trailing_slashes(path: &Path) -> std::path::PathBuf {
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    let trimmed = match bytes.iter().rposition(|&b| b != b'/') {
        Some(idx) => &bytes[..=idx],
        None => b"/",
    };
    std::path::PathBuf::from(std::ffi::OsStr::from_bytes(trimmed))
}

/// Open `home_dir` as a directory fd, creating missing ancestor directories
/// (`0o755`, root-owned) and a missing `home_dir` (`0o755`, chowned to the
/// service user) step-by-step using `mkdirat`/`openat`/`fchmod`, and repairing
/// a pre-existing non-symlink `home_dir` left root-owned `0o700` by a prior
/// install.
#[cfg(target_os = "linux")]
fn open_or_create_home_dir_fd<F>(
    home_dir: &Path,
    repair_uid: u32,
    expected_creator_uid: u32,
    chown_fn: &mut F,
) -> Result<std::os::fd::OwnedFd>
where
    F: FnMut(&std::os::fd::OwnedFd, &Path, bool) -> Result<()>,
{
    use std::io::ErrorKind;
    use std::path::{Component, PathBuf};

    if !home_dir.is_absolute() {
        anyhow::bail!(
            "User home directory must be an absolute path: {}",
            home_dir.display()
        );
    }

    let normalized_home = strip_trailing_slashes(home_dir);
    if normalized_home == Path::new("/") {
        anyhow::bail!("Refusing to use '/' as service user home directory");
    }
    let home_cstr = osstr_to_cstring(normalized_home.as_os_str())?;

    // Try opening with `O_NOFOLLOW` first: if that succeeds, `home_fd` is
    // atomically guaranteed to be a real directory (never a symlink), making
    // root-owned `0o700` repair completely TOCTOU-free.
    match open_dir_at_raw(libc::AT_FDCWD, &home_cstr, true) {
        Ok(home_fd) => {
            let st = fstat_fd(&home_fd).with_context(|| {
                format!(
                    "Failed to stat user home directory {}",
                    normalized_home.display()
                )
            })?;
            if st.st_uid == repair_uid && (st.st_mode & 0o011) == 0 {
                fchmod_fd(&home_fd, XDG_PARENT_DIR_MODE).with_context(|| {
                    format!(
                        "Failed to set permissions on user home directory {}",
                        normalized_home.display()
                    )
                })?;
                chown_fn(&home_fd, &normalized_home, false)?;
            }
            return Ok(home_fd);
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) if matches!(e.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) => {
            let is_symlink = std::fs::symlink_metadata(&normalized_home)
                .is_ok_and(|m| m.file_type().is_symlink());
            if is_symlink {
                // Valid symlinked home directories (e.g. `/home/user ->
                // /var/home/user` on OSTree) are opened without repairing the
                // target directory's permissions or ownership.
                return match open_dir_at_raw(libc::AT_FDCWD, &home_cstr, false) {
                    Ok(home_fd) => Ok(home_fd),
                    Err(err)
                        if err.kind() == ErrorKind::NotFound
                            || err.raw_os_error() == Some(libc::ELOOP) =>
                    {
                        anyhow::bail!(
                            "User home directory {} is a dangling symlink",
                            normalized_home.display()
                        );
                    }
                    Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => {
                        anyhow::bail!(
                            "Expected user home directory to be a directory: {}",
                            normalized_home.display()
                        );
                    }
                    Err(err) => Err(err).with_context(|| {
                        format!(
                            "Failed to open user home directory {}",
                            normalized_home.display()
                        )
                    }),
                };
            }
            anyhow::bail!(
                "Expected user home directory to be a directory: {}",
                normalized_home.display()
            );
        }
        Err(e) => {
            return Err(e).with_context(|| {
                format!(
                    "Failed to open user home directory {}",
                    normalized_home.display()
                )
            });
        }
    }

    // Create missing ancestors and `home_dir` component-by-component so no
    // intermediate ancestor is left at 0o700 under umask(0o077).
    let mut components = Vec::new();
    for comp in home_dir.components() {
        match comp {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(name) => components.push(name),
            Component::ParentDir | Component::Prefix(_) => {
                anyhow::bail!(
                    "Refusing to create home directory with non-canonical path: {}",
                    home_dir.display()
                );
            }
        }
    }
    if components.is_empty() {
        anyhow::bail!("Refusing to use '/' as service user home directory");
    }

    let root_cstr = std::ffi::CString::new("/").expect("static '/' has no NUL");
    let mut parent_fd =
        open_dir_at_raw(libc::AT_FDCWD, &root_cstr, false).context("Failed to open '/'")?;
    let mut current_path = PathBuf::from("/");

    for (idx, comp) in components.iter().enumerate() {
        let is_home = idx + 1 == components.len();
        current_path.push(comp);
        let comp_cstr = osstr_to_cstring(comp)?;

        let created = mkdirat_dir(&parent_fd, &comp_cstr, XDG_PARENT_DIR_MODE)
            .with_context(|| format!("Failed to create directory {}", current_path.display()))?;
        // For newly created directories, require O_NOFOLLOW so a concurrent
        // symlink swap cannot redirect fchmod/fchown. Existing system ancestors
        // (e.g. `/home -> /var/home` on OSTree) may legitimately be symlinks.
        let child_fd = {
            use std::os::fd::AsRawFd;
            open_dir_at_raw(parent_fd.as_raw_fd(), &comp_cstr, created)
        }
        .map_err(|e| {
            use std::os::fd::AsRawFd;
            match e.raw_os_error() {
                Some(libc::ELOOP) => anyhow::anyhow!(
                    "Refusing to follow symlink at newly created directory {}",
                    current_path.display()
                ),
                Some(libc::ENOTDIR)
                    if created
                        && fstatat_nofollow(parent_fd.as_raw_fd(), &comp_cstr)
                            .is_ok_and(|st| (st.st_mode & libc::S_IFMT) == libc::S_IFLNK) =>
                {
                    anyhow::anyhow!(
                        "Refusing to follow symlink at newly created directory {}",
                        current_path.display()
                    )
                }
                Some(_) | None => anyhow::Error::new(e).context(format!(
                    "Failed to open directory {}",
                    current_path.display()
                )),
            }
        })?;

        if created {
            let st = fstat_fd(&child_fd)
                .with_context(|| format!("Failed to stat {}", current_path.display()))?;
            if st.st_uid != expected_creator_uid {
                anyhow::bail!(
                    "Directory {} changed ownership concurrently during creation (expected uid {}, got {})",
                    current_path.display(),
                    expected_creator_uid,
                    st.st_uid
                );
            }
            fchmod_fd(&child_fd, XDG_PARENT_DIR_MODE).with_context(|| {
                format!("Failed to set permissions on {}", current_path.display())
            })?;
            if is_home {
                chown_fn(&child_fd, &current_path, false)?;
            }
        }
        parent_fd = child_fd;
    }

    Ok(parent_fd)
}

/// Ensure `<home_dir>/.local/state/freenet` exists with correct permissions and
/// ownership for the service user using FD-relative `mkdirat`/`openat`/`fstat`/
/// `fchmod` calls (eliminating symlink TOCTOU races). Parameterized on
/// `repair_uid`, `expected_creator_uid`, and `chown_fn` so creation, repair,
/// and symlink rejection can be unit-tested without root privileges.
#[cfg(target_os = "linux")]
fn ensure_system_log_dir_with<F>(
    home_dir: &Path,
    repair_uid: u32,
    expected_creator_uid: u32,
    mut chown_fn: F,
) -> Result<std::path::PathBuf>
where
    F: FnMut(&std::os::fd::OwnedFd, &Path, bool) -> Result<()>,
{
    use std::os::fd::AsRawFd;

    let mut parent_fd =
        open_or_create_home_dir_fd(home_dir, repair_uid, expected_creator_uid, &mut chown_fn)?;

    let mut current = home_dir.to_path_buf();
    for (component, mode, is_leaf) in [
        (".local", XDG_PARENT_DIR_MODE, false),
        ("state", XDG_PARENT_DIR_MODE, false),
        ("freenet", LOG_DIR_MODE, true),
    ] {
        current.push(component);
        let comp_cstr = std::ffi::CString::new(component).expect("static component has no NUL");

        let created = mkdirat_dir(&parent_fd, &comp_cstr, mode)
            .with_context(|| format!("Failed to create directory {}", current.display()))?;

        let child_fd = open_dir_at_raw(parent_fd.as_raw_fd(), &comp_cstr, true).map_err(|e| {
            match e.raw_os_error() {
                Some(libc::ELOOP) => anyhow::anyhow!(
                    "Refusing to modify symlink while preparing log directory: {}",
                    current.display()
                ),
                // On Linux, `openat(..., O_DIRECTORY | O_NOFOLLOW)` returns
                // ENOTDIR (rather than ELOOP) when the entry is a symlink;
                // check `fstatat(..., AT_SYMLINK_NOFOLLOW)` to report a
                // clear cause.
                Some(libc::ENOTDIR) => {
                    let is_symlink = fstatat_nofollow(parent_fd.as_raw_fd(), &comp_cstr)
                        .is_ok_and(|st| (st.st_mode & libc::S_IFMT) == libc::S_IFLNK);
                    if is_symlink {
                        anyhow::anyhow!(
                            "Refusing to modify symlink while preparing log directory: {}",
                            current.display()
                        )
                    } else {
                        anyhow::anyhow!(
                            "Expected directory while preparing log directory: {}",
                            current.display()
                        )
                    }
                }
                Some(_) | None => anyhow::Error::new(e)
                    .context(format!("Failed to open directory {}", current.display())),
            }
        })?;

        let st = fstat_fd(&child_fd)
            .with_context(|| format!("Failed to stat directory {}", current.display()))?;

        if created {
            if st.st_uid != expected_creator_uid {
                anyhow::bail!(
                    "Directory {} changed ownership concurrently during creation (expected uid {}, got {})",
                    current.display(),
                    expected_creator_uid,
                    st.st_uid
                );
            }
            fchmod_fd(&child_fd, mode)
                .with_context(|| format!("Failed to set permissions on {}", current.display()))?;
            chown_fn(&child_fd, &current, is_leaf)?;
        } else if is_leaf {
            if st.st_uid == repair_uid {
                fchmod_fd(&child_fd, mode).with_context(|| {
                    format!("Failed to set permissions on {}", current.display())
                })?;
            }
            chown_fn(&child_fd, &current, true)?;
        } else if st.st_uid == repair_uid {
            // Repair root-owned intermediate XDG directories left behind by an
            // earlier `sudo freenet service install --system` run under
            // umask(0o077). Non-recursive so unrelated subdirs under `~/.local`
            // are untouched.
            fchmod_fd(&child_fd, mode)
                .with_context(|| format!("Failed to set permissions on {}", current.display()))?;
            chown_fn(&child_fd, &current, false)?;
        }

        parent_fd = child_fd;
    }

    Ok(current)
}

/// Write `content` to a regular file at `path` without following symlinks
/// (`O_NOFOLLOW | O_CLOEXEC`). Verifies the opened fd is a regular file before
/// truncating or writing, and optionally sets its permissions via `fchmod` on
/// the open file descriptor.
///
/// Prevents a masked systemd unit (`/etc/systemd/system/freenet.service ->
/// /dev/null`) or planted symlink from being written or `chmod`ded.
#[cfg(target_os = "linux")]
pub(crate) fn write_regular_file_nofollow(
    path: &Path,
    content: &[u8],
    mode: Option<u32>,
) -> Result<()> {
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                anyhow::anyhow!(
                    "Refusing to write through symlink at {} (if the systemd unit is masked, unmask it first)",
                    path.display()
                )
            } else {
                anyhow::Error::new(e).context(format!("Failed to open {}", path.display()))
            }
        })?;

    let meta = file
        .metadata()
        .with_context(|| format!("Failed to inspect {}", path.display()))?;
    if !meta.file_type().is_file() {
        anyhow::bail!("Refusing to write non-regular file at {}", path.display());
    }

    if let Some(m) = mode {
        // When tightening to an owner-only mode (e.g. 0o600 backups), fchmod
        // BEFORE writing so an existing world-readable destination never
        // exposes newly written private contents even transiently.
        if m & 0o077 == 0 {
            file.set_permissions(std::fs::Permissions::from_mode(m))
                .with_context(|| format!("Failed to set permissions on {}", path.display()))?;
        }
    }

    file.set_len(0)
        .with_context(|| format!("Failed to truncate {}", path.display()))?;
    file.write_all(content)
        .with_context(|| format!("Failed to write {}", path.display()))?;

    if let Some(m) = mode {
        if m & 0o077 != 0 {
            file.set_permissions(std::fs::Permissions::from_mode(m))
                .with_context(|| format!("Failed to set permissions on {}", path.display()))?;
        }
    }

    Ok(())
}

/// Copy a regular file `src` to `dst` without following symlinks at either end
/// (`O_NOFOLLOW | O_CLOEXEC`), tightening `dst` to `0o600` before writing so an
/// existing world-readable backup cannot expose private unit contents.
#[cfg(target_os = "linux")]
pub(crate) fn copy_regular_file_nofollow(src: &Path, dst: &Path) -> Result<()> {
    use std::fs::OpenOptions;
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;

    let mut src_file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(src)
        .with_context(|| format!("Failed to open {} for backup", src.display()))?;
    if !src_file
        .metadata()
        .with_context(|| format!("Failed to inspect {}", src.display()))?
        .file_type()
        .is_file()
    {
        anyhow::bail!("Refusing to back up non-regular file {}", src.display());
    }
    let mut bytes = Vec::new();
    src_file
        .read_to_end(&mut bytes)
        .with_context(|| format!("Failed to read {} for backup", src.display()))?;

    write_regular_file_nofollow(dst, &bytes, Some(0o600))
}

/// Best-effort repair of overly restrictive (`0o600`/`0o640`) permissions on a
/// regular file (unit or sidecar) when `euid == 0`. Uses `O_NOFOLLOW` +
/// `is_file()` + fd-based `fchmod` so masked/symlinked units (e.g. `-> /dev/null`)
/// are never touched. Returns `Ok(true)` if permissions were updated.
#[cfg(target_os = "linux")]
pub(crate) fn ensure_regular_file_readable_for_euid(
    path: &Path,
    euid: u32,
) -> std::io::Result<bool> {
    use std::fs::OpenOptions;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    if euid != 0 {
        return Ok(false);
    }

    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
    {
        Ok(f) => f,
        Err(e)
            if e.kind() == std::io::ErrorKind::NotFound
                || e.raw_os_error() == Some(libc::ELOOP) =>
        {
            return Ok(false);
        }
        Err(e) => return Err(e),
    };

    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Ok(false);
    }
    if meta.permissions().mode() & 0o044 != 0o044 {
        file.set_permissions(std::fs::Permissions::from_mode(SYSTEM_UNIT_FILE_MODE))?;
        return Ok(true);
    }
    Ok(false)
}

/// Write the system systemd unit file and its SHA-256 sidecar with readable
/// permissions (`SYSTEM_UNIT_FILE_MODE` = `0o644`) via `O_NOFOLLOW` + `fchmod`,
/// defeating `umask(0o077)` while refusing symlinks such as a masked unit.
#[cfg(target_os = "linux")]
fn write_system_service_files(
    service_path: &Path,
    service_content: &str,
    hash_path: &Path,
    unit_hash: &str,
) -> Result<()> {
    write_regular_file_nofollow(
        service_path,
        service_content.as_bytes(),
        Some(SYSTEM_UNIT_FILE_MODE),
    )
    .with_context(|| {
        let exe = std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("freenet"));
        format!(
            "Failed to write service file to {}. \
             Are you running as root? Try: {}",
            service_path.display(),
            system_service_command(&exe, "install")
        )
    })?;

    let sidecar_bytes = format!("{unit_hash}\n");
    if let Err(e) = write_regular_file_nofollow(
        hash_path,
        sidecar_bytes.as_bytes(),
        Some(SYSTEM_UNIT_FILE_MODE),
    ) {
        eprintln!(
            "Warning: failed to write service hash sidecar at {}: {}.",
            hash_path.display(),
            e
        );
    }

    Ok(())
}

/// Look up a user's home directory from /etc/passwd via `getent passwd --`.
/// Falls back to `/home/{username}` if lookup is unavailable.
#[cfg(target_os = "linux")]
pub(super) fn home_dir_for_user(username: &str) -> std::path::PathBuf {
    if let Some((_, _, home)) = lookup_passwd_entry(username) {
        return home;
    }
    std::path::PathBuf::from(format!("/home/{username}"))
}

/// Resolve whether to use system or user mode.
/// If `--system` is passed, use system mode. An installed runit or OpenRC
/// service is always system-wide (#5125). Otherwise auto-detect based on which service
/// file exists, defaulting to user mode; root's own unit does not hide a
/// system-wide one, because `sudo freenet service install` without `--system`
/// fails but leaves such a unit behind.
#[cfg(target_os = "linux")]
pub(crate) fn use_system_mode(system_flag: bool) -> bool {
    system_mode_from(
        system_flag,
        runit_host().is_some_and(|layout| layout.installed())
            || openrc_host().is_some_and(|layout| layout.installed()),
        has_system_service(),
        has_user_service(),
        is_root(),
    )
}

/// [`use_system_mode`] for an uninstall. It leaves a runit service that the
/// user wrote alone, so without root, which that service would need, it cleans
/// up after the user who runs it, as if there were no service.
#[cfg(target_os = "linux")]
fn uninstall_system_mode(system_flag: bool) -> bool {
    uninstall_system_mode_from(
        system_flag,
        use_system_mode(system_flag),
        runit_host().is_some_and(|layout| layout.is_foreign()),
        is_root(),
    )
}

#[cfg(target_os = "linux")]
fn uninstall_system_mode_from(
    system_flag: bool,
    detected: bool,
    foreign_runit_service: bool,
    is_root: bool,
) -> bool {
    system_flag || (detected && (is_root || !foreign_runit_service))
}

/// [`use_system_mode`]'s decision. Only an installed runit or OpenRC service
/// counts: such a host without one (a node run by hand) keeps the per-user
/// cleanup.
#[cfg(target_os = "linux")]
fn system_mode_from(
    system_flag: bool,
    non_systemd_service: bool,
    has_system_unit: bool,
    has_user_unit: bool,
    is_root: bool,
) -> bool {
    system_flag || non_systemd_service || (has_system_unit && (is_root || !has_user_unit))
}

#[cfg(target_os = "linux")]
fn is_root() -> bool {
    // SAFETY: `geteuid(2)` is always safe and touches no memory.
    unsafe { libc::geteuid() == 0 }
}

/// Run a systemctl command, using --user or not based on system mode.
#[cfg(target_os = "linux")]
fn systemctl(system_mode: bool, args: &[&str]) -> Result<std::process::ExitStatus> {
    let mut cmd = std::process::Command::new("systemctl");
    if !system_mode {
        cmd.arg("--user");
    }
    cmd.args(args);
    let status = cmd.status().context("Failed to run systemctl")?;
    Ok(status)
}

/// Run a systemctl command with helpful error on user-session failures.
#[cfg(target_os = "linux")]
fn systemctl_with_hint(system_mode: bool, args: &[&str], action: &str) -> Result<()> {
    let status = systemctl(system_mode, args)?;
    if status.success() {
        return Ok(());
    }

    if system_mode {
        anyhow::bail!("Failed to {action}");
    }

    // Check if this looks like a user session bus issue
    let hint = std::process::Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .stderr(std::process::Stdio::piped())
        .output()
        .ok()
        .and_then(|out| {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("bus")
                || stderr.contains("XDG_RUNTIME_DIR")
                || stderr.contains("Failed to connect")
            {
                let exe =
                    std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("freenet"));
                Some(format!(
                    "\n\nHint: User systemd session not available (common in containers/LXC).\n\
                     Try: {}",
                    system_service_command(&exe, "install")
                ))
            } else {
                None
            }
        })
        .unwrap_or_default();

    anyhow::bail!("Failed to {action}{hint}");
}

/// The runit layout when runit, not systemd, runs this host (#5125). Every
/// service command checks this first; on a systemd host it is `None` and
/// nothing below changes.
#[cfg(target_os = "linux")]
fn runit_host() -> Option<super::runit::RunitLayout> {
    super::runit::host_layout(Path::new("/"))
}

/// The OpenRC layout when OpenRC, not systemd or runit, runs this host (#5125).
#[cfg(target_os = "linux")]
fn openrc_host() -> Option<super::openrc::OpenrcLayout> {
    super::openrc::host_layout(Path::new("/"))
}

#[cfg(target_os = "linux")]
pub(super) fn install_service(system: bool, no_linger: bool) -> Result<()> {
    if let Some(layout) = runit_host() {
        // runit has only system-wide services, so `--system` is implied.
        return super::runit::install(&layout);
    }
    if let Some(layout) = openrc_host() {
        // Freenet supports only system-wide OpenRC services.
        return super::openrc::install(&layout);
    }
    if system {
        // A system service runs at boot independent of any login session, so
        // lingering does not apply to it; `no_linger` is ignored here.
        install_system_service(resolve_system_service_account()?)
    } else {
        install_user_service(no_linger)
    }
}

/// The lingering action implied by the install flags. Pure decision split out
/// from the side-effecting install so the policy can be unit-tested:
/// a system service never lingers (it starts at boot); a user service enables
/// lingering by default and skips it only on `--no-linger`.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LingerAction {
    /// System service: lingering is irrelevant (runs at boot regardless).
    SystemService,
    /// User service: enable lingering so it survives logout (the default).
    EnableForUser,
    /// User service with `--no-linger`: keep the service login-scoped.
    SkipForUser,
}

#[cfg(target_os = "linux")]
fn linger_action(system: bool, no_linger: bool) -> LingerAction {
    if system {
        LingerAction::SystemService
    } else if no_linger {
        LingerAction::SkipForUser
    } else {
        LingerAction::EnableForUser
    }
}

/// Resolve the current login name, for enabling systemd lingering on a user
/// service. Prefers `$USER`/`$LOGNAME`, falling back to `id -un`.
#[cfg(target_os = "linux")]
fn current_username() -> Option<String> {
    for var in ["USER", "LOGNAME"] {
        if let Ok(value) = std::env::var(var) {
            let value = value.trim();
            if !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    std::process::Command::new("id")
        .arg("-un")
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .filter(|name| !name.is_empty())
}

/// Whether systemd lingering is already enabled for `username`.
#[cfg(target_os = "linux")]
fn linger_enabled(username: &str) -> bool {
    std::process::Command::new("loginctl")
        .args(["show-user", username, "--property=Linger", "--value"])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).trim() == "yes")
        .unwrap_or(false)
}

/// Enable systemd "lingering" for `username` so their `--user` services keep
/// running without an active login session.
///
/// This is ESSENTIAL for a headless server: without lingering, a `--user`
/// service is bound to the user's login session and is stopped at logout, so
/// it never restarts on boot and never catches the node's exit-42 "update
/// needed" signal — the node silently stops auto-updating. Enabling lingering
/// is the user-service counterpart to a `--system` service starting at boot.
///
/// Best-effort: a failure only weakens auto-update across logout, so we warn
/// (with a remediation hint) rather than aborting the install. Idempotent: a
/// no-op when lingering is already enabled.
#[cfg(target_os = "linux")]
fn enable_linger(username: &str) {
    if linger_enabled(username) {
        println!("systemd lingering already enabled for user '{username}'.");
        return;
    }
    match std::process::Command::new("loginctl")
        .args(["enable-linger", username])
        .status()
    {
        Ok(status) if status.success() => {
            println!(
                "Enabled systemd lingering for user '{username}' \
                 (the service runs without an active login session, so it \
                 auto-updates on a headless server)."
            );
        }
        _ => {
            let exe =
                std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("freenet"));
            eprintln!(
                "Warning: could not enable systemd lingering for user '{username}'.\n\
                 The user service will run ONLY while you are logged in, so it will\n\
                 NOT auto-update on a headless server. Enable it manually with:\n  \
                 sudo loginctl enable-linger {username}\n\
                 Or reinstall as a system service:\n  \
                 {}",
                system_service_command(&exe, "install")
            );
        }
    }
}

#[cfg(target_os = "linux")]
fn install_user_service(no_linger: bool) -> Result<()> {
    use std::fs;

    let exe_path = std::env::current_exe().context("Failed to get current executable path")?;
    let home_dir = dirs::home_dir().context("Failed to get home directory")?;

    let service_dir = home_dir.join(".config/systemd/user");
    fs::create_dir_all(&service_dir).context("Failed to create systemd user directory")?;

    // Create log directory - use ~/.local/state/freenet for XDG compliance
    let log_dir = home_dir.join(".local/state/freenet");
    fs::create_dir_all(&log_dir).context("Failed to create log directory")?;

    let service_content = generate_user_service_file(&exe_path, &log_dir);
    let service_path = service_dir.join("freenet.service");

    fs::write(&service_path, &service_content).context("Failed to write service file")?;

    // Sidecar records the unit's SHA-256 so a later `freenet update` can
    // distinguish "Freenet's unit" from a hand-edited one before
    // overwriting (#4287). A failed sidecar write only weakens future
    // user-modification protection — warn and continue.
    let hash_path = service_path.with_extension("service.hash");
    let unit_hash = super::super::update::wrapper_content_hash(&service_content);
    if let Err(e) = super::super::update::write_wrapper_hash_sidecar(&hash_path, &unit_hash) {
        eprintln!(
            "Warning: failed to write service hash sidecar at {}: {}.",
            hash_path.display(),
            e
        );
    }

    // Reload systemd user daemon
    systemctl_with_hint(false, &["daemon-reload"], "reload systemd daemon")?;

    // Enable the service
    systemctl_with_hint(false, &["enable", "freenet"], "enable service")?;

    // Enable lingering by default so the service runs without an active login
    // session (the headless-server auto-update requirement). Opt out with
    // `--no-linger` to keep the service login-scoped.
    //
    // install_user_service is only reached for a user install, so the
    // SystemService arm is unreachable here, but matching exhaustively keeps
    // the policy in one place.
    let action = linger_action(false, no_linger);
    let username = current_username();
    let lingering = match action {
        LingerAction::EnableForUser => match &username {
            Some(user) => {
                enable_linger(user);
                linger_enabled(user)
            }
            None => {
                eprintln!(
                    "Warning: could not determine the current username to enable \
                     systemd lingering. The user service will run only while you are \
                     logged in (no auto-update across logout). Enable it manually with:\n  \
                     sudo loginctl enable-linger <your-user>"
                );
                false
            }
        },
        LingerAction::SkipForUser | LingerAction::SystemService => false,
    };

    let user_label = username.as_deref().unwrap_or("<your-user>");

    println!("Freenet user service installed successfully.");
    println!();
    println!("To start the service now:");
    println!("  freenet service start");
    println!();
    if lingering {
        println!("The service will start automatically on login and on boot");
        println!("(systemd lingering is enabled, so it keeps running when you log out).");
    } else if matches!(action, LingerAction::SkipForUser) {
        // The operator explicitly opted out, so don't nag with a remediation;
        // just state the consequence plainly.
        println!("The service will start automatically on login.");
        println!("Lingering is disabled (--no-linger): the service stops at logout, so it");
        println!("will not auto-update on a headless server. Re-enable it any time with:");
        println!("  sudo loginctl enable-linger {user_label}");
    } else {
        println!("The service will start automatically on login.");
        println!("NOTE: lingering could NOT be enabled, so the service stops at logout and");
        println!("      will not auto-update on a headless server. Enable it with:");
        println!("        sudo loginctl enable-linger {user_label}");
    }
    println!("Logs will be written to: {}", log_dir.display());

    // Register freenet:// links for desktop environments (a no-op on headless
    // servers without xdg-open). For `--system` desktop installs, install.sh
    // and node self-registration handle registration as the non-root user.
    super::super::url_handler::register_for_install();

    Ok(())
}

/// Build the shell command to run `freenet service <subcommand> --system` via `sudo`.
///
/// Uses the binary's full path because `sudo`'s `secure_path` usually excludes
/// `~/.local/bin`, where `install.sh` places `freenet` (so a bare
/// `sudo freenet` fails with `command not found`). Quotes the path when it
/// contains whitespace or shell metacharacters, and inserts `--` if the path
/// begins with `-`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn system_service_command(exe_path: &Path, subcommand: &str) -> String {
    system_service_command_in(exe_path, None, subcommand)
}

/// [`system_service_command`] with `--config-dir`, if one is given.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn system_service_command_in(
    exe_path: &Path,
    config_dir: Option<&Path>,
    subcommand: &str,
) -> String {
    let word = |path: &Path| {
        let raw = path.to_string_lossy();
        let plain = !raw.is_empty()
            && raw.bytes().all(|b| {
                b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-' | b'+' | b':')
            });
        if plain {
            raw.into_owned()
        } else {
            format!("'{}'", raw.replace('\'', "'\\''"))
        }
    };
    let exe = word(exe_path);
    let dash_sep = if exe_path.to_string_lossy().starts_with('-') {
        "-- "
    } else {
        ""
    };
    let config_dir = config_dir
        .map(|dir| format!(" --config-dir {}", word(dir)))
        .unwrap_or_default();
    format!("sudo {dash_sep}{exe}{config_dir} service {subcommand} --system")
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn system_service_start_command(exe_path: &Path) -> String {
    system_service_command(exe_path, "start")
}

/// The user who ran this command: under sudo or doas, `USER` is root.
#[cfg(target_os = "linux")]
fn invoking_username(var: impl Fn(&str) -> Option<String>) -> Option<String> {
    sudo_or_doas_user(&var).or_else(|| ["USER", "LOGNAME"].into_iter().find_map(&var))
}

#[cfg(target_os = "linux")]
fn sudo_or_doas_user(var: impl Fn(&str) -> Option<String>) -> Option<String> {
    ["SUDO_USER", "DOAS_USER"].into_iter().find_map(var)
}

/// The non-root account a system-wide service runs as, resolved for
/// `freenet service install --system`: `SUDO_USER` or `DOAS_USER` (the user who
/// ran sudo or doas, Alpine's usual one), else `USER` / `LOGNAME`. Returns
/// `(username, uid, gid, home_dir)` and fails closed if the account does not
/// exist or is UID 0. Shared by the systemd unit and the runit and OpenRC
/// services (#5125) so all run the node as the same account.
#[cfg(target_os = "linux")]
pub(super) fn resolve_system_service_account() -> Result<(String, u32, u32, std::path::PathBuf)> {
    let username = invoking_username(|name| std::env::var(name).ok()).context(
        "Could not determine username. Set the USER environment variable \
         or run with sudo or doas (which set SUDO_USER or DOAS_USER).",
    )?;
    service_account(username)
}

/// `username` with its `(uid, gid, home_dir)`, unless it is no account a
/// system-wide service may run as.
#[cfg(target_os = "linux")]
fn service_account(username: String) -> Result<(String, u32, u32, std::path::PathBuf)> {
    validate_service_username(&username)?;

    // Resolve the service account's (uid, gid, home_dir) up front and fail
    // closed if the account does not exist or resolves to UID 0.
    // When running with sudo, dirs::home_dir() returns /root which is wrong.
    let (uid, gid, home_dir) = lookup_passwd_entry(&username).with_context(|| {
        format!(
            "Could not look up service user '{username}' in passwd database. \
             Create the user first or set USER / SUDO_USER to an existing non-root account."
        )
    })?;
    if uid == 0 {
        anyhow::bail!(
            "Refusing to install system service for UID 0 account '{username}'. \
             Use a non-root service account."
        );
    }
    Ok((username, uid, gid, home_dir))
}

/// Create the service user's log directory and hand it to that user, via
/// fd-relative syscalls: the installer runs as root (via sudo), but the service
/// runs as `uid`/`gid`.
#[cfg(target_os = "linux")]
pub(super) fn prepare_system_log_dir(
    home_dir: &Path,
    uid: u32,
    gid: u32,
) -> Result<std::path::PathBuf> {
    // SAFETY: `geteuid(2)` is always safe and touches no memory.
    let current_euid = unsafe { libc::geteuid() };
    ensure_system_log_dir_with(home_dir, 0, current_euid, |dir_fd, _path, recursive| {
        fchown_dir_tree(dir_fd, uid, gid, 0, recursive)
    })
}

/// Point the service at the current binary, for `freenet service doctor`.
/// `system_mode` is what [`use_system_mode`] detected, not the `--system` flag.
///
/// Unlike `service install --system`, it keeps the account an installed systemd
/// service runs as: the caller may be another administrator, or root itself.
#[cfg(target_os = "linux")]
pub(super) fn retemplate_service(system_mode: bool) -> Result<()> {
    if !system_mode || runit_host().is_some() || openrc_host().is_some() {
        // no_linger=false: a recovered headless user install must keep
        // auto-updating across logout (enabling lingering is idempotent).
        return install_service(system_mode, false);
    }
    if !is_root() {
        let exe = std::env::current_exe().unwrap_or_else(|_| "freenet".into());
        anyhow::bail!(
            "The Freenet service is system-wide, so repairing it needs root. Run:\n  {}",
            system_service_command(&exe, "doctor")
        );
    }
    let account = match installed_service_username(Path::new(SYSTEM_SERVICE_PATH))? {
        Some(username) => service_account(username.clone()).with_context(|| {
            let exe = std::env::current_exe().unwrap_or_else(|_| "freenet".into());
            format!(
                "{SYSTEM_SERVICE_PATH} runs Freenet as '{username}', which doctor cannot keep. \
                 To run it as another user instead, run this as that user:\n  {}",
                system_service_command(&exe, "install")
            )
        })?,
        None => resolve_system_service_account()?,
    };
    install_system_service(account)
}

/// The `User=` of the unit at `unit_path`, or `None` if there is no unit or it
/// names no user.
#[cfg(target_os = "linux")]
fn installed_service_username(unit_path: &Path) -> Result<Option<String>> {
    match std::fs::read_to_string(unit_path) {
        Ok(unit) => Ok(parse_unit_user(&unit).map(str::to_owned)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("Failed to read {}", unit_path.display())),
    }
}

#[cfg(target_os = "linux")]
fn install_system_service(
    (username, uid, gid, home_dir): (String, u32, u32, std::path::PathBuf),
) -> Result<()> {
    let exe_path = std::env::current_exe().context("Failed to get current executable path")?;

    let log_dir = prepare_system_log_dir(&home_dir, uid, gid)?;

    let service_content = generate_system_service_file(&exe_path, &log_dir, &username, &home_dir);

    // Sidecar records the unit's SHA-256 so a later `freenet update` can
    // distinguish "Freenet's unit" from a hand-edited one before
    // overwriting (#4287). Lives next to the root-owned unit and is
    // written by the same root process, so root owns it too. Both files must
    // be 0o644 so systemd and non-root `freenet update` can read them despite
    // the process umask(0o077).
    let system_service_path = Path::new(SYSTEM_SERVICE_PATH);
    let system_hash_path = system_service_path.with_extension("service.hash");
    let unit_hash = super::super::update::wrapper_content_hash(&service_content);
    write_system_service_files(
        system_service_path,
        &service_content,
        &system_hash_path,
        &unit_hash,
    )?;

    // Reload systemd daemon (system-level, no --user)
    let status = systemctl(true, &["daemon-reload"])?;
    if !status.success() {
        anyhow::bail!("Failed to reload systemd daemon");
    }

    // Enable the service
    let status = systemctl(true, &["enable", "freenet"])?;
    if !status.success() {
        anyhow::bail!("Failed to enable service");
    }

    println!("Freenet system service installed successfully.");
    println!("  Service runs as user: {username}");
    println!();
    println!("To start the service now:");
    println!("  {}", system_service_start_command(&exe_path));
    println!("  (equivalently: sudo systemctl start freenet)");
    println!();
    println!("The service will start automatically on boot.");
    println!("Logs will be written to: {}", log_dir.display());

    Ok(())
}

/// The `MemoryMax=` value the service units set for a host with `mem_total`
/// bytes of physical RAM: 3/4 of it, at least 2 GiB and at most 4 GiB,
/// rounded down to a multiple of 128 MiB. Unknown RAM gets 2 GiB. The rounding
/// keeps the value, and so the unit's bytes, stable when `MemTotal` moves by a
/// few MiB across kernel updates.
///
/// 4 GiB leaves room for `compile-isolation`'s bounded worker beside the
/// node. The 3/4 share keeps the limit below physical RAM on hosts under
/// 5.33 GiB, so a runaway node is stopped inside its own cgroup instead of
/// by the kernel's global OOM killer, which may pick another process. The
/// 2 GiB floor is the value units had before, so small hosts are unchanged.
///
/// Pure, so the updater renders the same value as the installer on the same
/// host and the unit's sidecar hash stays stable.
#[cfg(target_os = "linux")]
pub(crate) fn unit_memory_max(mem_total: Option<u64>) -> String {
    const MIB: u64 = 1 << 20;
    const STEP: u64 = 128 * MIB;
    const FLOOR: u64 = 2 << 30;
    const CEILING: u64 = 4 << 30;
    let bytes = mem_total.map_or(FLOOR, |total| (total / 4 * 3).clamp(FLOOR, CEILING));
    format!("{}M", bytes / STEP * STEP / MIB)
}

/// Physical RAM from `/proc/meminfo` `MemTotal`, in bytes. Deliberately not
/// the cgroup limit: the updater runs inside the service's own cgroup, so
/// reading the limit would make each unit reproduce the previous one's value.
#[cfg(target_os = "linux")]
fn host_mem_total_bytes() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    parse_mem_total_bytes(&meminfo)
}

/// `MemTotal` (KiB) from `/proc/meminfo` text, in bytes.
#[cfg(target_os = "linux")]
fn parse_mem_total_bytes(meminfo: &str) -> Option<u64> {
    meminfo
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)
}

/// [`unit_memory_max`] for this host.
#[cfg(target_os = "linux")]
pub(crate) fn host_unit_memory_max() -> String {
    unit_memory_max(host_mem_total_bytes())
}

/// The user unit for this host: what `freenet service install` writes and
/// what the updater compares the installed unit against. Both go through
/// here, so they render the same `MemoryMax` on the same host.
#[cfg(target_os = "linux")]
pub fn generate_user_service_file(binary_path: &Path, log_dir: &Path) -> String {
    generate_user_service_file_with_memory_max(binary_path, log_dir, &host_unit_memory_max())
}

/// The system unit for this host; see [`generate_user_service_file`].
#[cfg(target_os = "linux")]
pub fn generate_system_service_file(
    binary_path: &Path,
    log_dir: &Path,
    username: &str,
    home_dir: &Path,
) -> String {
    generate_system_service_file_with_memory_max(
        binary_path,
        log_dir,
        username,
        home_dir,
        &host_unit_memory_max(),
    )
}

/// The user unit with `MemoryMax={memory_max}`.
///
/// `Restart=always` relies on the default `RestartMode=normal` (do not set
/// `RestartMode=` here): every restart starts a new unit run with a fresh
/// `INVOCATION_ID`, which `rollback::take_running_node_record_at` uses to tell
/// the stopped process's record from an earlier one (#6700). Measured on
/// systemd 255 for user and system units; `RestartMode=direct` also gave a
/// fresh ID there. This note is a Rust comment, not a `#` line in the unit,
/// because any change to the unit text rewrites every deployed unit on its
/// next update.
#[cfg(target_os = "linux")]
pub(crate) fn generate_user_service_file_with_memory_max(
    binary_path: &Path,
    log_dir: &Path,
    memory_max: &str,
) -> String {
    format!(
        r#"[Unit]
Description=Freenet Node
Documentation=https://freenet.org
After=network-online.target
Wants=network-online.target
# Crash-loop rate limiting (issue #4551). StartLimitBurst / StartLimitIntervalSec
# are [Unit]-section directives (#4570 moved them here from [Service], where systemd
# SILENTLY IGNORES them — which had disabled the limiter entirely, so with
# Restart=always + RestartSec=10 a crashing node restarted every ~10s forever).
#
# Only a RAPID loop trips this: more than 5 starts within 120s. A legitimate
# single restart (auto-update, an occasional reboot, a one-off crash) is nowhere
# near 5-in-120s and is never penalised. The limit counts every start, whatever
# the exit code. A boot-wedge / fast crash exits 45 within its first minute (a
# failure: 45 is kept out of SuccessExitStatus in [Service]), so a tight no-fix
# loop of those trips the limiter and the unit stops. A node that ran healthily
# first exits 42 (see crate::node::p2p_impl), which is not a failure; it ran a
# minute or more, so a loop of those stays under the limit. BOTH 42 and 45 still
# fire the ExecStopPost `freenet update` self-heal in [Service], so a boot-crash
# that a newer release fixes recovers even though exit 45 is counted.
#
# StartLimitAction=none (the default, made explicit) STOPS the unit on trip (it
# enters "failed") rather than rebooting the host — the desired terminal state
# for a crash loop: better than looping forever, and loud to the operator.
# Recover with `systemctl reset-failed freenet && systemctl start freenet` (the
# lockout also clears on the next reboot / `freenet update`).
StartLimitBurst=5
StartLimitIntervalSec=120
StartLimitAction=none

[Service]
Type=simple
# Mark the node as supervised (issue #4580): tells `freenet network` that exit
# code 42 (update needed) will be applied by ExecStopPost below, so it logs an
# informational message instead of a loud "no supervisor" error on update exit.
# systemd also sets INVOCATION_ID for every service, which the node detects as a
# fallback; this makes the intent explicit and robust.
Environment=FREENET_SUPERVISED=1
# #4551: advertise to the node that THIS unit understands the fast-crash exit code
# 45 — it keeps 45 out of SuccessExitStatus (so 45 counts toward StartLimitBurst),
# sets StartLimitAction=none, and runs `freenet update` on exit 42 OR 45. The node
# emits 45 only when it sees this marker, so a binary running under an OLD unit
# (auto-updated but not reinstalled) or the mac/Windows wrapper keeps emitting the
# self-healing exit 42 instead of a 45 the supervisor would mishandle.
Environment={fast_crash_marker}=1
# Orphan self-heal (issues #3967, #5187): RestartPreventExitStatus=43 below
# means an exit 43 ("another instance already running") never restarts the
# unit. That is correct for a legitimate second instance, but an init-adopted
# ORPHANED `freenet network` (PPID==1, e.g. one that outlived a dead login
# session) holding the port wedges the unit permanently: ExecStart exits 43, the
# unit reports success-but-dead, and the orphan runs UNSUPERVISED forever (no
# Restart= on crash, no systemctl control, no auto-update). This pre-flight runs
# before every start and reaps such an orphan REGARDLESS of its version: an
# earlier revision spared a current-version orphan, which is exactly that wedge.
# A process is reaped only when ALL of these hold:
#   * its PPID is 1 (init adopted it). A `freenet network` still parented by a
#     live shell or terminal is left alone; it wins the port and this unit
#     stands down via exit 43 as designed. Note that `nohup`/`disown` followed
#     by a logout DOES reparent to PID 1, so a detached default node with no
#     supervisor is reaped: starting this unit means this unit should own it.
#     (Under the user manager, which is a child subreaper, a leftover from this
#     unit's own cgroup has the manager as parent and is never reached here.)
#   * its comm (executable name) contains "freenet", so a `screen`/`tmux`
#     server or a wrapper shell whose argv merely mentions "freenet network" is
#     never killed.
#   * neither its command line nor its environment sets the WS API port or
#     the config dir (--ws-api-port / WS_API_PORT, --config-dir / CONFIG_DIR).
#     A node with its own WS port or config dir is a deliberately separate
#     instance (a developer's test node, a second peer), not this unit's node;
#     killing it on every start and every auto-update restart would be wrong.
#     If such a node does hold this unit's port, the unit stands down via exit
#     43 as before. A node set apart only by other settings (e.g. a different
#     --network-port) still uses the default WS port and config, so it is
#     treated as this unit's node.
#   * it is not the main process of ANOTHER systemd service. Under the SYSTEM
#     manager PID 1 forks a Type=simple service directly, so a healthy node
#     supervised by the system unit (or by any other service) also has PPID 1.
#     For a process in a different cgroup, the pre-flight asks the SYSTEM
#     manager (only it can be the parent of a PPID==1 service process) for the
#     MainPID of EVERY `.service` named in its cgroup path (so a service that
#     delegates a sub-cgroup, even one itself named `*.service`, still counts)
#     and spares the process if any of them is this process, or if the manager
#     cannot be asked within 5s. An orphan left behind in some other
#     service's cgroup (e.g. started from cron), whose unit reports another
#     MainPID or none (0), is still reaped. Under the system unit a leftover in
#     this unit's own cgroup also has PPID 1 and is reaped. An unreadable /proc
#     entry, or no procps `ps`, means "skip": this path errs towards not killing.
# Each victim's PID is logged to the journal before it is signalled (not its
# command line, which may hold secrets and, under dash, backslash escapes).
# Known limit: the user manager is the child subreaper for processes it
# spawned itself (e.g. a desktop terminal), so a node orphaned under one of
# those gets the manager, not PID 1, as parent and is not reaped. #5187 was an
# SSH session (PPID 1). A process under a scope whose own spawner has PPID 1
# (e.g. a tmux server) does reach PID 1 and is reaped like a session orphan.
# Every victim gets SIGTERM, then up to 45s to exit (the same budget as
# TimeoutStopSec below, which covers the node's shutdown drain) before SIGKILL
# (re-checking the comm first, so a recycled PID is not killed), then up to 5s
# more for the kernel to release the port before ExecStart binds. Worst case is
# ~50s plus up to 5s per MainPID query, which stays inside the TimeoutStartSec
# set below unless more than a dozen such queries are needed.
#
# systemd performs its own $VAR/${{VAR}} expansion on Exec* lines BEFORE handing
# the string to /bin/sh, so every dollar the SHELL must see is written as $$
# here (systemd collapses $$ -> a single $ for sh); systemd also expands
# %-specifiers, so the body uses no '%'. Self-match guards: the pre-flight sh's
# OWN argv contains the literal "freenet network" (it is the substring
# `pgrep -f` matches), so the pre-flight excludes its own PID ($$$$ -> the sh's
# $$) and PID 1 from the holder loop. PPID is read after the final ')' in
# /proc/PID/stat (comm is parenthesized) so a comm containing whitespace can't
# shift the field; `cut` (not awk) extracts the field so the line carries no
# backslash escapes for journald to warn about. The '-' prefix means a failure
# here never blocks the start.
{orphan_reap_preflight}
ExecStart={binary} network
# systemd applies this to ExecStartPre commands too, and the orphan pre-flight
# above can take ~50s. A start timeout fails the start and runs an unplanned
# ExecStopPost `freenet update` (an empty $EXIT_STATUS is not counted as a
# crash), so leave headroom instead of relying on the distribution's
# DefaultTimeoutStartSec.
TimeoutStartSec=120
Restart=always
# Wait 10 seconds before restart to avoid rapid restart loops. The actual
# crash-loop cap (StartLimit*) lives in the [Unit] section above (#4551).
RestartSec=10
# Restart backoff (#4073): grow the inter-restart delay from RestartSec up to
# RestartMaxDelaySec over RestartSteps restarts, so a residual crash/exit loop
# slows down (=> up to 300s between restarts) instead of reconnecting to the
# gateway every ~10s -- gentler on the gateways, and it keeps the node trying for
# a fix instead of hammering.
#
# DELIBERATE tradeoff with the #4551 crash-loop limiter (StartLimitBurst=5 /
# StartLimitIntervalSec=120, StartLimitAction=none in [Unit]). The growing delay
# changes WHICH crashes reach #4551's terminal "failed-state stop":
#   * A TRUE fast crash (sub-second startup wedge) still clusters its first ~5
#     restarts well inside the 120s window while the delay is still small, so it
#     STILL trips StartLimitBurst and the unit terminal-stops. The #4551
#     brick-loop guarantee is preserved for the case it was designed for.
#   * A MEDIUM-runtime crash (node dies tens of seconds in) can, once the delay
#     has grown toward 300s, be spaced PAST the 120s burst window, so it no
#     longer trips StartLimitBurst and instead slow-flaps at <=300s rather than
#     terminal-stopping. This is accepted: such a node is not a tight brick-loop,
#     the slow cadence is easy on the gateways, and continuing to restart lets a
#     later fixed release (via the ExecStopPost `freenet update` below) heal it.
#     A bad UPDATE that crash-loops is still disarmed within its probation window
#     by the #4073/#4591 auto-rollback regardless of this cadence.
#
# These directives require systemd >= 254; OLDER systemd silently IGNORES unknown
# directives (they are not parse errors), so the unit degrades gracefully to the
# fixed RestartSec=10 above (and #4551's limiter then behaves exactly as before).
RestartSteps=10
RestartMaxDelaySec=300
# Allow 45 seconds for graceful shutdown before SIGKILL.
# The node handles SIGTERM by (1) waiting up to `shutdown-drain-secs`
# (default 30s) for in-flight client PUT/GET/UPDATE/SUBSCRIBE drivers
# to finish, then (2) closing peer connections. The 15s headroom over
# the default drain covers peer-connection teardown + spawn-task
# cleanup. If you raise `shutdown-drain-secs`, raise this in lockstep, and
# the orphan pre-flight's 45s SIGTERM wait above with it.
TimeoutStopSec=45

# Auto-update / crash-loop rollback / boot-crash self-heal: run `freenet update`
# before systemd restarts the service on ANY non-graceful exit — every
# $EXIT_STATUS except 0 (graceful), 43 (another instance), and 47 (port in use).
# That covers the voluntary update-needed exit 42, the fast-crash code 45
# (#4551), AND the crash codes the listener watchdog never produces: panics
# (101), SIGABRT/SIGKILL/SIGSEGV (134/137/139, which systemd may pass as signal
# NAMES like ABRT/KILL/SEGV), and early-startup errors (1). `freenet update`
# then either steps forward (42 / a newer release) or, for a crash of a
# freshly-installed version still on probation, counts it and — once it keeps
# crashing — rolls back to the previous binary (#4073). `freenet update` is a
# SEPARATE process that can succeed even when `freenet network` crashes at
# startup, preserving the #4549 self-heal.
# This does NOT exempt crash codes from the limiter: ExecStopPost runs AFTER the
# process exits (the '-' prefix means its own result never affects restart) and
# 45 / 1 / 101 / signals stay OUT of SuccessExitStatus below, so a no-fix tight
# loop still trips StartLimitBurst and the unit stops. A `case` (not `&&`/`||`)
# avoids shell-precedence pitfalls. $$EXIT_STATUS is doubled so systemd passes a
# literal $EXIT_STATUS through to sh. {post_stop_env} forwards that status to
# `freenet update` so #4073 can tell a post-stop restart from a manual update
# and classify the crash; an OLD binary (e.g. one we rolled back TO) ignores the
# unknown env var.
#
# A DELIBERATE STOP IS NOT A CRASH (#5227). The leading guard skips the hook when
# systemd reports the unit's $SERVICE_RESULT as "success" AND $EXIT_CODE as
# "killed" — i.e. systemd itself considers this a clean stop and the process died
# from a signal rather than by exiting. Per `man systemd.exec` ($SERVICE_RESULT
# table) that combination is precisely "killed by HUP/INT/TERM/PIPE under the
# default disposition", which is what happens when a `systemctl stop` lands
# BEFORE the node has installed its own SIGTERM handler (it is installed after
# the redb open and contract-store load, which on a large gateway is not brief).
# systemd then passes $EXIT_STATUS as the signal NAME "TERM"; the $EXIT_STATUS
# case below has no arm for names, so it fell through to `*)` and rollback.rs
# scored a clean stop as a post-update probation crash.
#
# The guard is narrow ON PURPOSE. This hook is not only the self-heal — it is
# also what COUNTS crashes for the #4073 rollback, so an over-broad skip would
# silently disarm rollback, which is worse than the bug it fixes. Every other
# $SERVICE_RESULT still reaches `freenet update` and is still counted:
#   "exit-code"       panic 101, fast-crash 45, early-startup error 1
#   "signal"          ABRT/KILL etc. NOT sent as part of a stop job
#   "core-dump"       SEGV, ABRT with a core
#   "oom-kill"        $EXIT_CODE IS "killed", but the result is not "success"
#   "timeout"         a stop that hung past TimeoutStopSec and was escalated
#   "exec-condition"  ExecCondition= failed
#   "protocol", "start-limit-hit", "resources"
# ("watchdog" is also unaffected but is UNREACHABLE for these units: neither sets
# WatchdogSec=. Do not cite it as evidence that the guard is narrow.)
# The voluntary update exit 42 also still runs the updater: SuccessExitStatus=42
# does make its $SERVICE_RESULT "success", but its $EXIT_CODE is "exited", not
# "killed", so the guard does not match. On systemd < 232 $SERVICE_RESULT is unset,
# the guard can never match, and the unit degrades to exactly the old behaviour.
#
# TWO CONSEQUENCES TO KEEP IN MIND BEFORE CHANGING ANYTHING NEARBY:
#
# 1. The node must NEVER die by SIGTERM/SIGINT/SIGHUP/SIGPIPE as a way of
#    reporting a FAULT. systemd cannot tell who sent a signal, so all four are
#    indistinguishable from an operator's stop and are now uncounted. There is
#    no such path today (the fatal-listener and redb-poison aborts use
#    `process::exit`, and Rust's runtime sets SIGPIPE to SIG_IGN). If you add
#    one — `libc::raise`, restoring the default SIGPIPE disposition, an abort
#    routed through TERM — that fault becomes permanently invisible to rollback.
#    Exit with a CODE instead.
#
# 2. A release that HANGS in this pre-handler window (rather than crashing) no
#    longer produces any rollback signal at all: it never exits, so
#    StartLimitBurst never trips, and an operator's `systemctl stop` is now
#    (correctly) not counted. That rescue path was an accident of the very
#    ambiguity that caused #5227 and cannot be kept without reinstating the bug.
#    Detecting a startup HANG needs a real mechanism — WatchdogSec=, or
#    installing the signal handler before the heavy startup work — not this hook.
ExecStopPost=-/bin/sh -c 'case "$$SERVICE_RESULT $$EXIT_CODE" in "success killed") exit 0 ;; esac; case "$$EXIT_STATUS" in 0|43|47) ;; *) {post_stop_env}="$$EXIT_STATUS" {binary} update --quiet ;; esac'
# Exit 42 (auto-update) and 43 (another instance) are clean exits, so they are
# not counted as failures — without this, rapid update cycles (exit 42 →
# ExecStopPost → restart) could exhaust the burst limit and kill the service.
# Exit 45 (fast-crash / boot-wedge, #4551) is deliberately NOT whitelisted here:
# it must COUNT toward StartLimitBurst so a tight crash loop trips the [Unit]
# limiter and the unit stops — even though the ExecStopPost above still runs
# `freenet update` for it. Counting (StartLimit) and self-heal (ExecStopPost) are
# independent: the former bounds a no-fix loop, the latter rescues a boot-crash a
# newer release fixes. (44 is the internal bundle-update-staged code, never
# emitted by `freenet network`.)
SuccessExitStatus=42 43
# Exit code 43 = another Freenet instance is already running on the port (stand down).
# Exit code 47 = another (non-Freenet) process holds the client API port: kept
# out of SuccessExitStatus (so conflicts surface as non-success) and skipped by
# ExecStopPost above (no update/rollback). Left out of RestartPreventExitStatus
# so a brief transient port holder gets ~5 retries under StartLimitBurst=5 /
# StartLimitIntervalSec=120 (~1-2 min) before systemd stops the unit in failed
# state cleanly without triggering rollback (recover with `systemctl reset-failed`).
RestartPreventExitStatus=43

# Logging
# - The node's tracing layer writes its own size-capped, hourly-rotated
#   logs to {log_dir}/freenet.YYYY-MM-DD-HH.log (LOG_RETENTION_HOURS +
#   LOG_DIR_MAX_BYTES; see crates/core/src/tracing.rs).
# - systemd's StandardOutput/StandardError previously appended to a fixed
#   freenet.log / freenet.error.log that the time-based cleanup never
#   pruned (mtime stayed fresh while the file was being written), so they
#   grew without bound on long-running nodes (issue #4251).
# - Routing both to the journal lets journald handle rotation, and panics
#   or pre-tracing-init output remain queryable via
#   `journalctl --user-unit freenet`.
StandardOutput=journal
StandardError=journal
SyslogIdentifier=freenet

# Resource limits to prevent runaway resource consumption
# File descriptors needed for network connections
LimitNOFILE=65536
# Memory limit (hard): 3/4 of this host's RAM, at least 2G and at most 4G
# (unit_memory_max). `compile-isolation` runs a bounded worker beside the node
# and needs headroom under it: below about 2.49 GiB (2.35 to 2.78 GiB by CPU
# quota) its startup check fails and compiles are not bounded; above that,
# while headroom is short, `enforce` refuses new contract code for the moment.
MemoryMax={memory_max}
# CPU quota (200% = 2 cores max)
CPUQuota=200%
# Do not stop the unit when a process other than the main process is
# OOM-killed. The default (stop) stops and restarts the whole unit, and the
# restart counts toward StartLimitBurst and the post-update rollback logic.
# OOMPolicy= requires systemd >= 243; older systemd logs and ignores it.
OOMPolicy=continue

[Install]
WantedBy=default.target
"#,
        binary = binary_path.display(),
        log_dir = log_dir.display(),
        fast_crash_marker = super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR,
        post_stop_env = super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR,
        orphan_reap_preflight = ORPHAN_REAP_PREFLIGHT,
    )
}

/// The system unit with `MemoryMax={memory_max}`.
///
/// `Restart=always` relies on the default `RestartMode=normal`, as for the
/// user unit: see the note on [`generate_user_service_file_with_memory_max`]
/// (#6700).
#[cfg(target_os = "linux")]
pub(crate) fn generate_system_service_file_with_memory_max(
    binary_path: &Path,
    log_dir: &Path,
    username: &str,
    home_dir: &Path,
    memory_max: &str,
) -> String {
    format!(
        r#"[Unit]
Description=Freenet Node
Documentation=https://freenet.org
After=network-online.target
Wants=network-online.target
# Crash-loop rate limiting (issue #4551) — see the matching comment in the user
# unit. StartLimit* live in [Unit] (#4570); systemd silently ignores them in
# [Service]. Only a rapid loop (>5 starts / 120s) trips, and every start counts,
# whatever the exit code; a fast crash exits 45 (a failure), while a
# healthy-then-died node exits 42 (not a failure) after a minute or more.
# StartLimitAction=none stops the unit (it does NOT reboot the host) on trip.
StartLimitBurst=5
StartLimitIntervalSec=120
StartLimitAction=none

[Service]
Type=simple
User={username}
Environment=HOME={home}
# Mark the node as supervised (issue #4580): see the matching comment in the
# user unit. Tells `freenet network` that exit code 42 (update needed) will be
# applied by ExecStopPost below, so it logs an informational message instead of
# a loud "no supervisor" error on update exit.
Environment=FREENET_SUPERVISED=1
# #4551 fast-crash-aware marker — see the matching comment in the user unit. The
# node emits exit 45 only when this is present (this unit handles 45); otherwise it
# keeps the self-healing exit 42.
Environment={fast_crash_marker}=1
# Orphan self-heal (issues #3967, #5187): the SAME pre-flight as the user unit
# (generated from one constant, so the two cannot drift); see the comment there
# for the reap conditions and the systemd $$ / % escaping. The cgroup condition
# matters here because under the system manager EVERY service's main process
# has PPID 1: another system service running a node as this user (e.g. a hosted
# node) must be told apart from an orphan by its MainPID. (This unit's own node
# does not exist yet when the pre-flight runs; a leftover in this unit's own
# cgroup, normally already killed by KillMode=control-group, is reaped.)
{orphan_reap_preflight}
ExecStart={binary} network
# systemd applies this to ExecStartPre commands too, and the orphan pre-flight
# above can take ~50s. A start timeout fails the start and runs an unplanned
# ExecStopPost `freenet update` (an empty $EXIT_STATUS is not counted as a
# crash), so leave headroom instead of relying on the distribution's
# DefaultTimeoutStartSec.
TimeoutStartSec=120
Restart=always
# Wait 10 seconds before restart to avoid rapid restart loops. The actual
# crash-loop cap (StartLimit*) lives in the [Unit] section above (#4551).
RestartSec=10
# Restart backoff (#4073): grow the inter-restart delay from RestartSec up to
# RestartMaxDelaySec over RestartSteps restarts, so a residual crash/exit loop
# slows down (=> up to 300s between restarts) instead of reconnecting to the
# gateway every ~10s -- gentler on the gateways, and it keeps the node trying for
# a fix instead of hammering.
#
# DELIBERATE tradeoff with the #4551 crash-loop limiter (StartLimitBurst=5 /
# StartLimitIntervalSec=120, StartLimitAction=none in [Unit]). The growing delay
# changes WHICH crashes reach #4551's terminal "failed-state stop":
#   * A TRUE fast crash (sub-second startup wedge) still clusters its first ~5
#     restarts well inside the 120s window while the delay is still small, so it
#     STILL trips StartLimitBurst and the unit terminal-stops. The #4551
#     brick-loop guarantee is preserved for the case it was designed for.
#   * A MEDIUM-runtime crash (node dies tens of seconds in) can, once the delay
#     has grown toward 300s, be spaced PAST the 120s burst window, so it no
#     longer trips StartLimitBurst and instead slow-flaps at <=300s rather than
#     terminal-stopping. This is accepted: such a node is not a tight brick-loop,
#     the slow cadence is easy on the gateways, and continuing to restart lets a
#     later fixed release (via the ExecStopPost `freenet update` below) heal it.
#     A bad UPDATE that crash-loops is still disarmed within its probation window
#     by the #4073/#4591 auto-rollback regardless of this cadence.
#
# These directives require systemd >= 254; OLDER systemd silently IGNORES unknown
# directives (they are not parse errors), so the unit degrades gracefully to the
# fixed RestartSec=10 above (and #4551's limiter then behaves exactly as before).
RestartSteps=10
RestartMaxDelaySec=300
# Allow 45 seconds for graceful shutdown before SIGKILL.
# The node handles SIGTERM by (1) waiting up to `shutdown-drain-secs`
# (default 30s) for in-flight client PUT/GET/UPDATE/SUBSCRIBE drivers
# to finish, then (2) closing peer connections. The 15s headroom over
# the default drain covers peer-connection teardown + spawn-task
# cleanup. If you raise `shutdown-drain-secs`, raise this in lockstep, and
# the orphan pre-flight's 45s SIGTERM wait above with it.
TimeoutStopSec=45

# Auto-update / crash-loop rollback / boot-crash self-heal: run `freenet update`
# before systemd restarts the service on ANY non-graceful exit — every
# $EXIT_STATUS except 0 (graceful), 43 (another instance), and 47 (port in use).
# That covers the voluntary update-needed exit 42, the fast-crash code 45
# (#4551), AND the crash codes the listener watchdog never produces: panics
# (101), SIGABRT/SIGKILL/SIGSEGV (134/137/139, which systemd may pass as signal
# NAMES like ABRT/KILL/SEGV), and early-startup errors (1). `freenet update`
# then either steps forward (42 / a newer release) or, for a crash of a
# freshly-installed version still on probation, counts it and — once it keeps
# crashing — rolls back to the previous binary (#4073). `freenet update` is a
# SEPARATE process that can succeed even when `freenet network` crashes at
# startup, preserving the #4549 self-heal.
# This does NOT exempt crash codes from the limiter: ExecStopPost runs AFTER the
# process exits (the '-' prefix means its own result never affects restart) and
# 45 / 1 / 101 / signals stay OUT of SuccessExitStatus below, so a no-fix tight
# loop still trips StartLimitBurst and the unit stops. A `case` (not `&&`/`||`)
# avoids shell-precedence pitfalls. $$EXIT_STATUS is doubled so systemd passes a
# literal $EXIT_STATUS through to sh. {post_stop_env} forwards that status to
# `freenet update` so #4073 can tell a post-stop restart from a manual update
# and classify the crash; an OLD binary (e.g. one we rolled back TO) ignores the
# unknown env var.
#
# A DELIBERATE STOP IS NOT A CRASH (#5227). The leading guard skips the hook when
# systemd reports the unit's $SERVICE_RESULT as "success" AND $EXIT_CODE as
# "killed" — i.e. systemd itself considers this a clean stop and the process died
# from a signal rather than by exiting. Per `man systemd.exec` ($SERVICE_RESULT
# table) that combination is precisely "killed by HUP/INT/TERM/PIPE under the
# default disposition", which is what happens when a `systemctl stop` lands
# BEFORE the node has installed its own SIGTERM handler (it is installed after
# the redb open and contract-store load, which on a large gateway is not brief).
# systemd then passes $EXIT_STATUS as the signal NAME "TERM"; the $EXIT_STATUS
# case below has no arm for names, so it fell through to `*)` and rollback.rs
# scored a clean stop as a post-update probation crash.
#
# The guard is narrow ON PURPOSE. This hook is not only the self-heal — it is
# also what COUNTS crashes for the #4073 rollback, so an over-broad skip would
# silently disarm rollback, which is worse than the bug it fixes. Every other
# $SERVICE_RESULT still reaches `freenet update` and is still counted:
#   "exit-code"       panic 101, fast-crash 45, early-startup error 1
#   "signal"          ABRT/KILL etc. NOT sent as part of a stop job
#   "core-dump"       SEGV, ABRT with a core
#   "oom-kill"        $EXIT_CODE IS "killed", but the result is not "success"
#   "timeout"         a stop that hung past TimeoutStopSec and was escalated
#   "exec-condition"  ExecCondition= failed
#   "protocol", "start-limit-hit", "resources"
# ("watchdog" is also unaffected but is UNREACHABLE for these units: neither sets
# WatchdogSec=. Do not cite it as evidence that the guard is narrow.)
# The voluntary update exit 42 also still runs the updater: SuccessExitStatus=42
# does make its $SERVICE_RESULT "success", but its $EXIT_CODE is "exited", not
# "killed", so the guard does not match. On systemd < 232 $SERVICE_RESULT is unset,
# the guard can never match, and the unit degrades to exactly the old behaviour.
#
# TWO CONSEQUENCES TO KEEP IN MIND BEFORE CHANGING ANYTHING NEARBY:
#
# 1. The node must NEVER die by SIGTERM/SIGINT/SIGHUP/SIGPIPE as a way of
#    reporting a FAULT. systemd cannot tell who sent a signal, so all four are
#    indistinguishable from an operator's stop and are now uncounted. There is
#    no such path today (the fatal-listener and redb-poison aborts use
#    `process::exit`, and Rust's runtime sets SIGPIPE to SIG_IGN). If you add
#    one — `libc::raise`, restoring the default SIGPIPE disposition, an abort
#    routed through TERM — that fault becomes permanently invisible to rollback.
#    Exit with a CODE instead.
#
# 2. A release that HANGS in this pre-handler window (rather than crashing) no
#    longer produces any rollback signal at all: it never exits, so
#    StartLimitBurst never trips, and an operator's `systemctl stop` is now
#    (correctly) not counted. That rescue path was an accident of the very
#    ambiguity that caused #5227 and cannot be kept without reinstating the bug.
#    Detecting a startup HANG needs a real mechanism — WatchdogSec=, or
#    installing the signal handler before the heavy startup work — not this hook.
ExecStopPost=-/bin/sh -c 'case "$$SERVICE_RESULT $$EXIT_CODE" in "success killed") exit 0 ;; esac; case "$$EXIT_STATUS" in 0|43|47) ;; *) {post_stop_env}="$$EXIT_STATUS" {binary} update --quiet ;; esac'
# Exit 42 (auto-update) and 43 (another instance) are clean exits, so they are
# not counted as failures — without this, rapid update cycles (exit 42 →
# ExecStopPost → restart) could exhaust the burst limit and kill the service.
# Exit 45 (fast-crash / boot-wedge, #4551) is deliberately NOT whitelisted here:
# it must COUNT toward StartLimitBurst so a tight crash loop trips the [Unit]
# limiter and the unit stops — even though the ExecStopPost above still runs
# `freenet update` for it. Counting (StartLimit) and self-heal (ExecStopPost) are
# independent: the former bounds a no-fix loop, the latter rescues a boot-crash a
# newer release fixes. (44 is the internal bundle-update-staged code, never
# emitted by `freenet network`.)
SuccessExitStatus=42 43
# Exit code 43 = another Freenet instance is already running on the port (stand down).
# Exit code 47 = another (non-Freenet) process holds the client API port: kept
# out of SuccessExitStatus (so conflicts surface as non-success) and skipped by
# ExecStopPost above (no update/rollback). Left out of RestartPreventExitStatus
# so a brief transient port holder gets ~5 retries under StartLimitBurst=5 /
# StartLimitIntervalSec=120 (~1-2 min) before systemd stops the unit in failed
# state cleanly without triggering rollback (recover with `systemctl reset-failed`).
RestartPreventExitStatus=43

# Logging
# - The node's tracing layer writes its own size-capped, hourly-rotated
#   logs to {log_dir}/freenet.YYYY-MM-DD-HH.log (LOG_RETENTION_HOURS +
#   LOG_DIR_MAX_BYTES; see crates/core/src/tracing.rs).
# - systemd's StandardOutput/StandardError previously appended to a fixed
#   freenet.log / freenet.error.log that the time-based cleanup never
#   pruned (mtime stayed fresh while the file was being written), so they
#   grew without bound on long-running nodes (issue #4251).
# - Routing both to the journal lets journald handle rotation, and panics
#   or pre-tracing-init output remain queryable via
#   `journalctl -u freenet`.
StandardOutput=journal
StandardError=journal
SyslogIdentifier=freenet

# Resource limits to prevent runaway resource consumption
# File descriptors needed for network connections
LimitNOFILE=65536
# Memory limit (hard): 3/4 of this host's RAM, at least 2G and at most 4G
# (unit_memory_max). `compile-isolation` runs a bounded worker beside the node
# and needs headroom under it: below about 2.49 GiB (2.35 to 2.78 GiB by CPU
# quota) its startup check fails and compiles are not bounded; above that,
# while headroom is short, `enforce` refuses new contract code for the moment.
MemoryMax={memory_max}
# CPU quota (200% = 2 cores max)
CPUQuota=200%
# Do not stop the unit when a process other than the main process is
# OOM-killed. The default (stop) stops and restarts the whole unit, and the
# restart counts toward StartLimitBurst and the post-update rollback logic.
# OOMPolicy= requires systemd >= 243; older systemd logs and ignores it.
OOMPolicy=continue

[Install]
WantedBy=multi-user.target
"#,
        binary = binary_path.display(),
        log_dir = log_dir.display(),
        username = username,
        home = home_dir.display(),
        fast_crash_marker = super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR,
        post_stop_env = super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR,
        orphan_reap_preflight = ORPHAN_REAP_PREFLIGHT,
    )
}

/// Stop, disable, and remove the Freenet service file. Does not purge data.
/// Returns true if a service was found and removed. Fails, with nothing
/// removed, if the service may still be running.
#[cfg(target_os = "linux")]
fn stop_and_remove_service(system: bool) -> Result<bool> {
    if let Some(layout) = runit_host() {
        return super::runit::remove(&layout);
    }
    if let Some(layout) = openrc_host() {
        return super::openrc::remove(&layout);
    }

    let system_mode = use_system_mode(system);

    let service_path = if system_mode {
        std::path::PathBuf::from(SYSTEM_SERVICE_PATH)
    } else {
        user_unit(&dirs::home_dir().context("Failed to get home directory")?)
    };
    if !system_mode && home_of_another_user().is_some() {
        // `systemctl --user` would reach root's own service instead.
        // `refuse_another_users_home` has checked that this one is not running.
        return remove_unit_file(&service_path);
    }

    remove_systemd_service(&service_path, system_mode, Path::new("/run"), |args| {
        systemctl(system_mode, args).ok()?.code()
    })
}

/// Returns false if there is no such file.
#[cfg(target_os = "linux")]
fn remove_unit_file(service_path: &Path) -> Result<bool> {
    if !service_path.exists() {
        return Ok(false);
    }
    std::fs::remove_file(service_path).context("Failed to remove service file")?;
    Ok(true)
}

/// Exit status of `systemctl stop` for a unit that systemd has not loaded.
#[cfg(target_os = "linux")]
const SYSTEMCTL_NOT_LOADED: i32 = 5;

/// [`stop_and_remove_service`] on a systemd host. `systemctl` runs one command
/// and returns its exit status, or `None` if it has none.
#[cfg(target_os = "linux")]
fn remove_systemd_service(
    service_path: &Path,
    system_mode: bool,
    run_dir: &Path,
    systemctl: impl Fn(&[&str]) -> Option<i32>,
) -> Result<bool> {
    if !service_path.exists() {
        return Ok(false);
    }

    // `systemctl stop` also succeeds for a service that is not running. If it
    // fails, the node may still run, and nothing may be deleted under it.
    let stop = systemctl(&["stop", "freenet"]);
    if stop != Some(0) {
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        let euid = unsafe { libc::geteuid() };
        // systemd answered that it runs no such service, for example because
        // the unit file is broken or not where it looks.
        let not_loaded = stop == Some(SYSTEMCTL_NOT_LOADED);
        if !not_loaded && systemd_may_run(run_dir, system_mode, euid) {
            anyhow::bail!(cannot_stop_message(system_mode, euid));
        }
    }

    // Best effort: it may already be disabled.
    systemctl(&["disable", "freenet"]);

    let removed = remove_unit_file(service_path)?;

    // Best effort: not fatal during uninstall.
    systemctl(&["daemon-reload"]);

    Ok(removed)
}

/// Whether the systemd that would run the service may be up: the system's, or
/// the one of user `owner`. Without it the service does not run either, and an
/// uninstall must still work, for example in a container without user sessions.
#[cfg(target_os = "linux")]
fn systemd_may_run(run_dir: &Path, system_mode: bool, owner: u32) -> bool {
    let dir = if system_mode {
        run_dir.join("systemd/system")
    } else {
        run_dir.join(format!("user/{owner}/systemd"))
    };
    // An error means we may not look, so it may be there.
    dir.try_exists().unwrap_or(true)
}

#[cfg(target_os = "linux")]
fn cannot_stop_message(system_mode: bool, euid: u32) -> String {
    let advice = if system_mode && euid != 0 {
        "Stopping a system-wide service needs root. Run this command again with sudo.".to_string()
    } else if system_mode {
        "Stop it with `systemctl stop freenet`, then run this command again.".to_string()
    } else {
        format!(
            "If systemctl could not connect to the bus (as after `su` or in cron), log in as \
             this user, for example over SSH, and run this command again. Or first run:\n  \
             export XDG_RUNTIME_DIR=/run/user/{euid}"
        )
    };
    format!("Could not stop the Freenet service, so nothing was removed.\n{advice}")
}

/// Parse the `User=` directive from a systemd unit file, returning `None` if
/// absent or empty.
#[cfg(target_os = "linux")]
fn parse_unit_user(unit_contents: &str) -> Option<&str> {
    unit_contents
        .lines()
        .map(str::trim)
        .find_map(|line| line.strip_prefix("User="))
        .map(str::trim)
        .filter(|u| !u.is_empty())
}

/// Resolve and validate the non-root service username from `unit_path`
/// (`User=...`), falling back to `sudo_user` when the unit is absent or lacks
/// a `User=` directive. Rejects invalid usernames (including `root`).
#[cfg(target_os = "linux")]
fn resolve_system_service_username(unit_path: &Path, sudo_user: Option<&str>) -> Option<String> {
    let from_unit = std::fs::read_to_string(unit_path)
        .ok()
        .and_then(|c| parse_unit_user(&c).map(str::to_owned));
    let username = from_unit.or_else(|| {
        sudo_user
            .map(str::trim)
            .filter(|u| !u.is_empty())
            .map(str::to_owned)
    })?;
    if validate_service_username(&username).is_err() {
        return None;
    }
    Some(username)
}

/// Resolve the non-root `(uid, gid, home_dir)` of the Linux `--system` service
/// user from `/etc/systemd/system/freenet.service` (falling back to
/// `SUDO_USER`), so uninstalling a `--system` desktop install can clean up
/// that user's `freenet://` handler without touching `/root`.
#[cfg(target_os = "linux")]
pub(crate) fn system_service_user_account() -> Option<(u32, u32, std::path::PathBuf)> {
    // A runit or OpenRC service names its account in its script (#5125).
    if let Some(user) = runit_host()
        .and_then(|layout| super::runit::service_user(&layout))
        .or_else(|| openrc_host().and_then(|layout| super::openrc::service_user(&layout)))
    {
        if validate_service_username(&user).is_ok() {
            if let Some(account) = lookup_passwd_entry(&user) {
                return Some(account);
            }
        }
    }
    let sudo_user = sudo_or_doas_user(|name| std::env::var(name).ok());
    let username =
        resolve_system_service_username(Path::new(SYSTEM_SERVICE_PATH), sudo_user.as_deref())?;
    lookup_passwd_entry(&username)
}

/// The account the installed system-wide service runs its node as, and where
/// that node keeps its config, so `service disable --system` can reach it.
/// Unlike [`system_service_user_account`] this never guesses from `SUDO_USER`,
/// and it accepts a service that runs as root: acting on the wrong account here
/// means reporting a node as off while it runs.
///
/// It cannot see variables the service manager itself passes on (systemd's
/// `DefaultEnvironment=`, runsvdir's environment, `/etc/rc.conf`), another view of the file
/// system (`RootDirectory=`), nor into a wrapper that is itself named `freenet`.
#[cfg(target_os = "linux")]
pub(super) fn system_service_node() -> Result<SystemNode> {
    if let Some(layout) = runit_host() {
        super::runit::require_installed(&layout)?;
        let run = layout.service_dir.join("run");
        let script = std::fs::read_to_string(&run)
            .with_context(|| format!("could not read {}", run.display()))?;
        let user = super::runit::service_user(&layout)
            .with_context(|| format!("could not find the service account in {}", run.display()))?;
        return system_node_from_run_script(&user, &script, lookup_node_account);
    }
    if let Some(layout) = openrc_host() {
        super::openrc::require_runnable(&layout)?;
        return system_node_from_openrc(&layout, Path::new(OPENRC_CONF_D), lookup_node_account);
    }
    // systemd's own view of the service: it includes drop-ins (`systemctl edit
    // freenet`, which docs/client-api-exposure.md recommends) and is what the
    // restart will use, even if the files changed without a daemon-reload.
    let output = std::process::Command::new("systemctl")
        .args(["show", "freenet.service"])
        .args(["-p", "LoadState", "-p", "User", "-p", "Environment"])
        .args(["-p", "EnvironmentFiles", "-p", "PassEnvironment"])
        .args(["-p", "ExecStart"])
        .output()
        .context("could not run systemctl to look up the system service")?;
    if !output.status.success() {
        anyhow::bail!(
            "systemctl could not show the system service: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    system_node_from_show(
        &String::from_utf8_lossy(&output.stdout),
        lookup_node_account,
    )
}

#[cfg(target_os = "linux")]
fn lookup_node_account(username: &str) -> Option<(u32, u32, std::path::PathBuf)> {
    if username == "root" {
        query_passwd(username)
    } else {
        lookup_passwd_entry(username)
    }
}

/// The environment variables a node finds its config directory with.
#[cfg(target_os = "linux")]
const CONFIG_DIR_VARS: &[&str] = &["HOME", "CONFIG_DIR", "XDG_CONFIG_HOME"];

/// The setting in a node's command line that moves its config directory, if any.
#[cfg(target_os = "linux")]
fn moves_config_dir(command: &str) -> Option<&'static str> {
    // `--id` also begins other flags, such as `--identity-handoff-source`.
    let has_id = command.match_indices("--id").any(|(at, flag)| {
        !command[at + flag.len()..].starts_with(|c: char| c == '-' || c.is_ascii_alphanumeric())
    });
    ["--config-dir", "CONFIG_DIR=", "XDG_CONFIG_HOME="]
        .into_iter()
        .find(|setting| command.contains(setting))
        .or(has_id.then_some("--id"))
}

/// `program` for a message, unless it is `freenet` itself.
#[cfg(target_os = "linux")]
fn wrapper(program: &Path) -> Option<std::path::Display<'_>> {
    (program.file_name() != Some("freenet".as_ref())).then(|| program.display())
}

/// Why the node started by this `ExecStart=`, as `systemctl show` prints it,
/// may keep its config somewhere else. Only a direct call of `freenet` with
/// literal arguments is understood: a wrapper can set anything, and systemd
/// prints `$VAR` unexpanded.
#[cfg(target_os = "linux")]
fn exec_start_moves_config_dir(exec_start: &str) -> Option<String> {
    let field = |name: &str| {
        let (_, rest) = exec_start.split_once(name)?;
        Some(rest.split_once(" ; ")?.0)
    };
    let (Some(path), Some(argv)) = (field("{ path="), field(" argv[]=")) else {
        return Some("an ExecStart= this command cannot read".into());
    };
    if let Some(setting) = moves_config_dir(argv) {
        Some(format!("{setting} in ExecStart="))
    } else if let Some(path) = wrapper(Path::new(path)) {
        Some(format!("possibly in {path}, which ExecStart= runs"))
    } else if argv.contains('$') {
        Some("possibly a variable in ExecStart=".into())
    } else {
        None
    }
}

/// [`system_service_node`] from the output of `systemctl show`.
#[cfg(target_os = "linux")]
fn system_node_from_show(
    show: &str,
    lookup: impl FnOnce(&str) -> Option<(u32, u32, std::path::PathBuf)>,
) -> Result<SystemNode> {
    let property = |name: &str| {
        show.lines()
            .filter_map(|line| line.strip_prefix(name)?.strip_prefix('='))
            .map(str::trim)
            .find(|value| !value.is_empty())
    };
    let load_state = property("LoadState").unwrap_or("unknown");
    if load_state != "loaded" {
        anyhow::bail!("systemd has no usable freenet service (it is {load_state})");
    }
    // A system unit without `User=` runs as root.
    let mut node = system_node_for(property("User").unwrap_or("root"), lookup)?;

    node.moved_by = exec_start_moves_config_dir(property("ExecStart").unwrap_or_default())
        .or_else(|| {
            property("EnvironmentFiles").map(|file| format!("possibly EnvironmentFile={file}"))
        })
        .or_else(|| {
            property("PassEnvironment")?
                .split_whitespace()
                .find(|name| CONFIG_DIR_VARS.contains(name))
                .map(|name| format!("possibly PassEnvironment={name}"))
        });
    let Some(environment) = split_show_environment(property("Environment").unwrap_or_default())
    else {
        node.moved_by = Some("possibly an Environment= setting this command cannot read".into());
        return Ok(node);
    };
    for assignment in &environment {
        match assignment.split_once('=') {
            Some(("HOME", home)) if home.starts_with('/') => node.home = home.into(),
            Some((name, _)) if CONFIG_DIR_VARS.contains(&name) => {
                node.moved_by = Some(format!("Environment={name}="));
            }
            _ => {}
        }
    }
    Ok(node)
}

/// Split the assignments `systemctl show -p Environment` prints: separated by
/// spaces, and in double quotes with backslash escapes where needed. `None` for
/// quoting it does not use here (`$'...'`, for control characters).
#[cfg(target_os = "linux")]
fn split_show_environment(value: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut quoted = false;
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                quoted = !quoted;
                word.get_or_insert_default();
            }
            '\\' => word.get_or_insert_default().push(chars.next()?),
            '\'' if !quoted => return None,
            c if c.is_whitespace() && !quoted => words.extend(word.take()),
            c => word.get_or_insert_default().push(c),
        }
    }
    words.extend(word);
    (!quoted).then_some(words)
}

/// [`system_service_node`] from a runit `run` script.
#[cfg(target_os = "linux")]
fn system_node_from_run_script(
    user: &str,
    script: &str,
    lookup: impl FnOnce(&str) -> Option<(u32, u32, std::path::PathBuf)>,
) -> Result<SystemNode> {
    let mut node = system_node_for(user, lookup)?;
    let Some(command) = super::runit::node_command(script) else {
        node.moved_by = Some("possibly an edit to the run script".into());
        return Ok(node);
    };
    node.home = command.home;
    node.moved_by = if let Some(setting) = moves_config_dir(&command.flags) {
        Some(format!("{setting} in the run script"))
    } else {
        wrapper(&command.binary)
            .map(|path| format!("possibly in {path}, which the run script runs"))
    };
    Ok(node)
}

/// Settings OpenRC sources before the init script; an `export` there reaches
/// the node.
#[cfg(target_os = "linux")]
const OPENRC_CONF_D: &str = "/etc/conf.d/freenet";

/// [`system_service_node`] from the OpenRC init and supervisor scripts.
#[cfg(target_os = "linux")]
fn system_node_from_openrc(
    layout: &super::openrc::OpenrcLayout,
    conf_d: &Path,
    lookup: impl FnOnce(&str) -> Option<(u32, u32, std::path::PathBuf)>,
) -> Result<SystemNode> {
    let read = |path: &Path| {
        std::fs::read_to_string(path).with_context(|| format!("could not read {}", path.display()))
    };
    let supervisor = read(&layout.supervisor_script)?;
    let init = read(&layout.init_script)?;
    let user = super::openrc::service_user(layout).with_context(|| {
        format!(
            "could not find the service account in {}",
            layout.supervisor_script.display()
        )
    })?;
    // OpenRC runs the node as the init script's account, so with another one
    // there the marker would go to the wrong user.
    let account = format!("command_user='{user}'");
    if !init.lines().any(|line| line.trim() == account) {
        anyhow::bail!(
            "{} and {} name different service accounts",
            layout.init_script.display(),
            layout.supervisor_script.display()
        );
    }
    let mut node = system_node_for(&user, lookup)?;
    let Some((binary, home)) = super::openrc::node_command(&supervisor) else {
        node.moved_by = Some("possibly an edit to the supervisor script".into());
        return Ok(node);
    };
    node.home = home;
    node.moved_by = if !super::openrc::init_script_unedited(layout, &init, &user) {
        Some("possibly an edit to the init script".into())
    } else if conf_d.exists() {
        Some(format!("possibly in {}", conf_d.display()))
    } else {
        wrapper(&binary).map(|path| format!("possibly in {path}, which the supervisor script runs"))
    };
    Ok(node)
}

#[cfg(target_os = "linux")]
fn system_node_for(
    user: &str,
    lookup: impl FnOnce(&str) -> Option<(u32, u32, std::path::PathBuf)>,
) -> Result<SystemNode> {
    let (uid, gid, home) =
        lookup(user).with_context(|| format!("could not look up the service account {user:?}"))?;
    Ok(SystemNode {
        uid,
        gid,
        home,
        moved_by: None,
    })
}

/// What a Linux uninstall acts on, decided while the unit file still existed.
///
/// Both auto-detection (`use_system_mode`) and the service user (`User=` in
/// the system unit) are read from the unit file, which removal deletes. A
/// caller that re-derives either after removal sees user mode and purges the
/// invoking user's directories, root's under `sudo`, instead of the service
/// user's. Get one only from [`resolve_and_remove_service`], which fixes that
/// order.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UninstallTarget {
    pub(crate) system_mode: bool,
    pub(crate) system_account: Option<(u32, u32, std::path::PathBuf)>,
}

#[cfg(target_os = "linux")]
impl UninstallTarget {
    /// Home whose XDG dirs a purge must remove, or `None` for the invoking
    /// user's own `ProjectDirs`. See `purge::linux_purge_home`.
    pub(crate) fn purge_home(&self) -> Option<std::path::PathBuf> {
        super::purge::linux_purge_home(
            self.system_mode,
            self.system_account
                .as_ref()
                .map(|(_, _, home)| home.as_path()),
            || sudo_or_doas_user(|name| std::env::var(name).ok()).map(|u| home_dir_for_user(&u)),
        )
    }
}

/// Resolve the [`UninstallTarget`], then stop and remove the service. Returns
/// the target and whether a service was removed.
#[cfg(target_os = "linux")]
pub(crate) fn resolve_and_remove_service(
    system: bool,
    keep_data: bool,
    deletes_program: bool,
) -> Result<(UninstallTarget, bool)> {
    refuse_to_miss_sudo_user(system, keep_data, deletes_program)?;
    refuse_another_users_home(system, keep_data, deletes_program)?;
    resolve_and_remove_service_with(
        system,
        uninstall_system_mode,
        system_service_user_account,
        stop_and_remove_service,
    )
}

/// Refuse an uninstall run with sudo or doas that would miss the Freenet of the
/// user who ran it. Root's systemd and home directory know nothing of it, so the
/// command would find nothing to do, delete the program and report success while
/// the node keeps running. A root shell that names no such user is not covered,
/// except with that user's `HOME`: see [`refuse_another_users_home`].
#[cfg(target_os = "linux")]
fn refuse_to_miss_sudo_user(system: bool, keep_data: bool, deletes_program: bool) -> Result<()> {
    if !is_root() {
        return Ok(());
    }
    let Some(user) = sudo_or_doas_user(|name| std::env::var(name).ok()) else {
        return Ok(());
    };
    // `None` for root itself, which misses nothing.
    let Some((_, _, user_home)) = lookup_passwd_entry(&user) else {
        return Ok(());
    };
    let (runit, openrc) = (runit_host(), openrc_host());
    let system_installed = has_system_service()
        || runit.as_ref().is_some_and(|layout| layout.installed())
        || openrc.as_ref().is_some_and(|layout| layout.installed());
    let run = SudoUninstall {
        system_flag: system,
        keep_data,
        deletes_program,
        systemd: runit.is_none() && openrc.is_none(),
        system_installed,
        shares_home: dirs::home_dir().as_deref() == Some(user_home.as_path()),
    };
    let or_system = if system { " or --system" } else { "" };
    match run.misses(&user_home) {
        None => Ok(()),
        Some(Missed::Service(unit)) if system_installed => anyhow::bail!(
            "Besides the system-wide Freenet service, {user} has their own ({}), which this \
             command cannot remove under sudo. Nothing was removed.\n\
             First run `freenet service uninstall --keep-data` as {user}, without sudo. Then \
             run this command again.\n\
             To remove only the system-wide service: {} --keep-data",
            unit.display(),
            system_service_command(
                &std::env::current_exe().unwrap_or_else(|_| "freenet".into()),
                "uninstall"
            )
        ),
        Some(Missed::Service(unit)) => anyhow::bail!(
            "{user} has their own Freenet service ({}), which this command cannot remove \
             under sudo. Nothing was removed.\n\
             Run it again as {user}, without sudo{or_system}.",
            unit.display()
        ),
        Some(Missed::Data(dir)) => anyhow::bail!(
            "There is no system-wide Freenet service, and {user} has Freenet files of their \
             own ({}), which this command would miss under sudo. Nothing was removed.\n\
             Run it again as {user}, without sudo. To keep those files and remove the rest, \
             add --keep-data.",
            dir.display()
        ),
    }
}

/// Refuse an uninstall that root runs with the `HOME` of another user who has
/// their own service, as after `su -m`. `systemctl --user` would stop root's
/// service, and the rest would delete that user's files under their running node.
#[cfg(target_os = "linux")]
fn refuse_another_users_home(system: bool, keep_data: bool, deletes_program: bool) -> Result<()> {
    // Takes nothing from `HOME`.
    if system && keep_data && !deletes_program {
        return Ok(());
    }
    match home_of_another_user() {
        Some((home, owners)) => refuse_another_users_service(&home, &owners, Path::new("/run")),
        None => Ok(()),
    }
}

#[cfg(target_os = "linux")]
fn refuse_another_users_service(home: &Path, owners: &[u32], run_dir: &Path) -> Result<()> {
    let unit = user_unit(home);
    if !unit.exists() {
        return Ok(());
    }
    if let Some(owner) = owners
        .iter()
        .find(|owner| systemd_may_run(run_dir, false, **owner))
    {
        anyhow::bail!(
            "HOME is {}, and the Freenet service there ({}) belongs to the user with ID {owner}. \
             Root cannot stop it from here. Nothing was removed.\n\
             To remove it, run this command as that user, without sudo. To remove root's own or \
             a system-wide Freenet, first set HOME to root's home directory.",
            home.display(),
            unit.display()
        );
    }
    Ok(())
}

/// If root runs this with another user's `HOME`: that home and its [`other_owners`].
#[cfg(target_os = "linux")]
fn home_of_another_user() -> Option<(std::path::PathBuf, Vec<u32>)> {
    if !is_root() {
        return None;
    }
    let home = dirs::home_dir()?;
    let roots_home = query_passwd("root").map(|(_, _, home)| home);
    let owners = other_owners(&home, &user_unit(&home), roots_home.as_deref());
    (!owners.is_empty()).then_some((home, owners))
}

/// The users other than root who own `home` or the `unit` in it: normally the
/// same one twice. None for root's own home, whoever owns it.
#[cfg(target_os = "linux")]
fn other_owners(home: &Path, unit: &Path, roots_home: Option<&Path>) -> Vec<u32> {
    use std::os::unix::fs::MetadataExt;

    if roots_home == Some(home) {
        return Vec::new();
    }
    [std::fs::metadata(home), std::fs::symlink_metadata(unit)]
        .into_iter()
        .flatten()
        .map(|metadata| metadata.uid())
        .filter(|uid| *uid != 0)
        .collect()
}

/// What an uninstall run with sudo would leave behind without saying so.
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
enum Missed {
    Service(std::path::PathBuf),
    Data(std::path::PathBuf),
}

/// An uninstall run with sudo or doas, for [`refuse_to_miss_sudo_user`].
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy)]
struct SudoUninstall {
    system_flag: bool,
    keep_data: bool,
    /// `freenet uninstall`, not `freenet service uninstall`.
    deletes_program: bool,
    /// systemd runs this machine, so a systemd user unit means something.
    systemd: bool,
    /// A system-wide service of any kind is installed.
    system_installed: bool,
    /// sudo kept the user's `HOME`, so root's purge finds the user's files.
    shares_home: bool,
}

#[cfg(target_os = "linux")]
impl SudoUninstall {
    /// What this run would miss of the user with this home directory.
    fn misses(&self, user_home: &Path) -> Option<Missed> {
        // The one command that may leave the user's service: it says that it
        // removes the other one, and takes neither the program nor the data.
        let only_system_service =
            self.system_flag && self.system_installed && self.keep_data && !self.deletes_program;
        let unit = user_unit(user_home);
        if self.systemd && !only_system_service && unit.exists() {
            return Some(Missed::Service(unit));
        }
        // A purge takes the system-wide service's data or, with `--system` or
        // the user's `HOME`, this user's.
        if self.keep_data || self.system_installed || self.system_flag || self.shares_home {
            return None;
        }
        super::purge::linux_system_purge_dirs(user_home)
            .into_iter()
            .map(|(_, dir)| dir)
            .find(|dir| dir.exists())
            .map(Missed::Data)
    }
}

/// [`resolve_and_remove_service`] with its unit-file reads and the removal
/// injected, so the resolve-before-remove order is testable.
#[cfg(target_os = "linux")]
fn resolve_and_remove_service_with(
    system: bool,
    detect_system_mode: impl FnOnce(bool) -> bool,
    service_account: impl FnOnce() -> Option<(u32, u32, std::path::PathBuf)>,
    remove_service: impl FnOnce(bool) -> Result<bool>,
) -> Result<(UninstallTarget, bool)> {
    let system_mode = detect_system_mode(system);
    let system_account = if system_mode { service_account() } else { None };
    let removed = remove_service(system)?;
    Ok((
        UninstallTarget {
            system_mode,
            system_account,
        },
        removed,
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn uninstall_service(system: bool, purge: bool, keep_data: bool) -> Result<()> {
    let (target, removed) = resolve_and_remove_service(system, keep_data, false)?;

    if removed {
        println!("Freenet service uninstalled.");
    } else {
        println!("No Freenet service was installed.");
    }

    if !target.system_mode {
        super::super::url_handler::unregister_for_uninstall();
    } else if let Some((uid, gid, home)) = &target.system_account {
        super::super::url_handler::unregister_for_system_uninstall(*uid, *gid, home);
    }

    if super::purge::should_purge(purge, keep_data)? {
        super::purge::purge_data_dirs(target.purge_home().as_deref())?;
        println!("All Freenet data, config, and logs removed.");
    }

    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn service_status(system: bool) -> Result<()> {
    if let Some(layout) = runit_host() {
        return super::runit::status(&layout);
    }
    if let Some(layout) = openrc_host() {
        return super::openrc::status(&layout);
    }
    let system_mode = use_system_mode(system);
    let status = systemctl(system_mode, &["status", "freenet"])?;
    std::process::exit(status.code().unwrap_or(1));
}

#[cfg(target_os = "linux")]
pub(super) fn start_service(system: bool) -> Result<()> {
    if let Some(layout) = runit_host() {
        super::runit::start(&layout)?;
        println!("Freenet service started.");
        println!("Open http://127.0.0.1:7509/ in your browser to view your Freenet dashboard.");
        return Ok(());
    }
    if let Some(layout) = openrc_host() {
        super::openrc::start(&layout)?;
        println!("Freenet service started.");
        println!("Open http://127.0.0.1:7509/ in your browser to view your Freenet dashboard.");
        return Ok(());
    }
    let system_mode = use_system_mode(system);
    systemctl_with_hint(system_mode, &["start", "freenet"], "start service")?;
    println!("Freenet service started.");
    println!("Open http://127.0.0.1:7509/ in your browser to view your Freenet dashboard.");
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn stop_service(system: bool) -> Result<()> {
    if let Some(layout) = runit_host() {
        super::runit::stop(&layout)?;
        println!("Freenet service stopped.");
        return Ok(());
    }
    if let Some(layout) = openrc_host() {
        super::openrc::stop(&layout)?;
        println!("Freenet service stopped.");
        return Ok(());
    }
    let system_mode = use_system_mode(system);
    systemctl_with_hint(system_mode, &["stop", "freenet"], "stop service")?;
    println!("Freenet service stopped.");
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn restart_service(system: bool) -> Result<()> {
    restart_service_quiet(system)?;
    println!("Freenet service restarted.");
    println!("Open http://127.0.0.1:7509/ in your browser to view your Freenet dashboard.");
    Ok(())
}

/// `restart_service` without the user-facing success banner, for callers that
/// know the node will not actually come up — `service disable` restarts the
/// unit only so it re-reads the disable marker and parks idle, so announcing
/// a dashboard URL that nothing is listening on would be a lie.
#[cfg(target_os = "linux")]
pub(super) fn restart_service_quiet(system: bool) -> Result<()> {
    if let Some(layout) = runit_host() {
        return super::runit::restart(&layout);
    }
    if let Some(layout) = openrc_host() {
        return super::openrc::restart(&layout);
    }
    let system_mode = use_system_mode(system);
    systemctl_with_hint(system_mode, &["restart", "freenet"], "restart service")?;
    Ok(())
}

/// What became of the service after `freenet update` replaced the program.
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum UpdatedService {
    NotRunning,
    Restarted,
    /// It may still run the old version. This command restarts it.
    RestartWith(String),
}

/// Restart the service that `freenet service restart` would, if it runs, so that
/// it runs the program just installed at `exe`.
#[cfg(target_os = "linux")]
pub(crate) fn restart_updated_service(exe: &Path) -> UpdatedService {
    let is_root = is_root();
    let host = ServiceHost {
        non_systemd_service: runit_host().is_some_and(|layout| layout.installed())
            || openrc_host().is_some_and(|layout| layout.installed()),
        system_mode: use_system_mode(false),
        user_unit: has_user_service(),
        is_root,
        sudo_user: sudo_or_doas_user(|name| std::env::var(name).ok()).filter(|user| {
            is_root
                && lookup_passwd_entry(user).is_some_and(|(_, _, home)| user_unit(&home).exists())
        }),
    };
    restart_updated_service_with(exe, &host, |system_mode, args| {
        let mut cmd = std::process::Command::new("systemctl");
        if !system_mode {
            cmd.arg("--user");
        }
        if args[0] == "is-active" {
            // Under sudo there is usually no user session to ask.
            cmd.stderr(std::process::Stdio::null());
        }
        cmd.args(args).status().ok()?.code()
    })
}

/// The host as [`restart_updated_service`] finds it.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Default)]
struct ServiceHost {
    /// A runit or OpenRC service is installed.
    non_systemd_service: bool,
    /// See [`use_system_mode`].
    system_mode: bool,
    /// The caller's home has a systemd user unit.
    user_unit: bool,
    is_root: bool,
    /// The user behind sudo or doas, if they have a systemd user unit.
    sudo_user: Option<String>,
}

/// [`restart_updated_service`] with `systemctl` injected: it gets the system
/// mode and the arguments, and returns the exit status.
#[cfg(target_os = "linux")]
fn restart_updated_service_with(
    exe: &Path,
    host: &ServiceHost,
    mut systemctl: impl FnMut(bool, &[&str]) -> Option<i32>,
) -> UpdatedService {
    let restart_command = if host.system_mode {
        system_service_command(exe, "restart")
    } else {
        "freenet service restart".to_owned()
    };
    if host.non_systemd_service {
        return UpdatedService::RestartWith(restart_command);
    }
    // `is-active` exits with 3 for a unit that is not active and 4 for one that
    // does not exist. Anything else means that systemd could not be asked.
    match systemctl(host.system_mode, &["is-active", "--quiet", "freenet"]) {
        Some(0) if host.system_mode && !host.is_root => {
            UpdatedService::RestartWith(restart_command)
        }
        Some(0) => {
            println!("Restarting Freenet service...");
            match systemctl(host.system_mode, &["restart", "freenet"]) {
                Some(0) => UpdatedService::Restarted,
                _ => UpdatedService::RestartWith(restart_command),
            }
        }
        status => match &host.sudo_user {
            Some(user) if !host.system_mode => {
                UpdatedService::RestartWith(format!("{restart_command}  # as {user}, without sudo"))
            }
            _ if matches!(status, Some(3 | 4)) => UpdatedService::NotRunning,
            _ if host.system_mode || host.user_unit => UpdatedService::RestartWith(restart_command),
            _ => UpdatedService::NotRunning,
        },
    }
}

#[cfg(target_os = "linux")]
pub(super) fn service_logs(error_only: bool) -> Result<()> {
    let log_dir = dirs::home_dir()
        .context("Failed to get home directory")?
        .join(".local/state/freenet");

    let base_name = if error_only {
        "freenet.error"
    } else {
        "freenet"
    };

    super::log_utils::tail_with_rotation(&log_dir, base_name)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    #[test]
    fn system_mode_from_counts_only_an_installed_non_systemd_service() {
        // A runit or OpenRC service is always system-wide (#5125)...
        assert!(super::system_mode_from(false, true, false, false, false));
        // ...but such a host without one keeps the per-user default, so a
        // hand-run node's uninstall still unregisters the user's handler.
        assert!(!super::system_mode_from(false, false, false, false, false));
        // The systemd rules are unchanged.
        assert!(super::system_mode_from(true, false, false, false, false));
        assert!(super::system_mode_from(false, false, true, false, false));
        assert!(!super::system_mode_from(false, false, true, true, false));
        assert!(!super::system_mode_from(false, false, false, true, false));
    }

    /// Run `restart_updated_service_with` where `systemctl is-active` and
    /// `systemctl restart` exit with these statuses. Returns the systemctl
    /// commands it ran, too.
    fn restart_updated(
        host: ServiceHost,
        is_active: Option<i32>,
        restart: Option<i32>,
    ) -> (UpdatedService, Vec<String>) {
        let mut ran = Vec::new();
        let exe = Path::new("/home/al/.local/bin/freenet");
        let outcome = super::restart_updated_service_with(exe, &host, |system_mode, args| {
            let scope = if system_mode { "" } else { "--user " };
            ran.push(format!("{scope}{}", args.join(" ")));
            if args[0] == "restart" {
                restart
            } else {
                is_active
            }
        });
        (outcome, ran)
    }

    const RESTART_SYSTEM: &str = "sudo /home/al/.local/bin/freenet service restart --system";
    const RESTART_USER: &str = "freenet service restart";

    fn restart_with(command: &str) -> UpdatedService {
        UpdatedService::RestartWith(command.to_owned())
    }

    /// Regression: `sudo freenet update` asked only root's own systemd, so a
    /// system-wide service kept running the old version and nothing said so.
    #[test]
    fn update_restarts_the_system_wide_service_as_root_or_says_how() {
        let host = |is_root| ServiceHost {
            system_mode: true,
            is_root,
            ..Default::default()
        };
        let is_active = "is-active --quiet freenet";

        let (outcome, ran) = restart_updated(host(true), Some(0), Some(0));
        assert_eq!(outcome, UpdatedService::Restarted);
        assert_eq!(ran, [is_active, "restart freenet"]);

        for failed in [Some(1), None] {
            let (outcome, _) = restart_updated(host(true), Some(0), failed);
            assert_eq!(outcome, restart_with(RESTART_SYSTEM));
        }

        // Without root it can only say how.
        let (outcome, ran) = restart_updated(host(false), Some(0), Some(0));
        assert_eq!(outcome, restart_with(RESTART_SYSTEM));
        assert_eq!(ran, [is_active]);

        // A stopped service stays stopped.
        for is_root in [true, false] {
            let (outcome, ran) = restart_updated(host(is_root), Some(3), Some(0));
            assert_eq!(outcome, UpdatedService::NotRunning);
            assert_eq!(ran, [is_active]);
        }

        // Systemd did not answer.
        let (outcome, _) = restart_updated(host(true), Some(1), Some(0));
        assert_eq!(outcome, restart_with(RESTART_SYSTEM));
    }

    #[test]
    fn update_restarts_the_users_own_service_or_says_how() {
        let host = ServiceHost {
            user_unit: true,
            ..Default::default()
        };
        let (outcome, ran) = restart_updated(host.clone(), Some(0), Some(0));
        assert_eq!(outcome, UpdatedService::Restarted);
        assert_eq!(
            ran,
            ["--user is-active --quiet freenet", "--user restart freenet"]
        );

        let (outcome, _) = restart_updated(host.clone(), Some(0), Some(1));
        assert_eq!(outcome, restart_with(RESTART_USER));
        let (outcome, _) = restart_updated(host.clone(), Some(3), Some(0));
        assert_eq!(outcome, UpdatedService::NotRunning);
        // No user session, as in a `su` shell.
        let (outcome, _) = restart_updated(host, Some(1), Some(0));
        assert_eq!(outcome, restart_with(RESTART_USER));

        // No service at all, with systemd or without.
        for is_active in [Some(4), Some(3), Some(1), None] {
            let (outcome, _) = restart_updated(ServiceHost::default(), is_active, Some(0));
            assert_eq!(outcome, UpdatedService::NotRunning);
        }
    }

    /// Root's systemd knows nothing of the service of the user who ran sudo.
    #[test]
    fn update_with_sudo_says_how_to_restart_the_users_own_service() {
        let mut host = ServiceHost {
            is_root: true,
            sudo_user: Some("al".to_owned()),
            ..Default::default()
        };
        for is_active in [Some(1), Some(3), Some(4), None] {
            let (outcome, _) = restart_updated(host.clone(), is_active, Some(0));
            assert_eq!(
                outcome,
                restart_with("freenet service restart  # as al, without sudo")
            );
        }
        // Beside a system-wide service, that one decides.
        host.system_mode = true;
        let (outcome, _) = restart_updated(host.clone(), Some(0), Some(0));
        assert_eq!(outcome, UpdatedService::Restarted);
        let (outcome, _) = restart_updated(host, Some(3), Some(0));
        assert_eq!(outcome, UpdatedService::NotRunning);
    }

    #[test]
    fn update_says_how_to_restart_a_runit_or_openrc_service() {
        for is_root in [true, false] {
            let host = ServiceHost {
                non_systemd_service: true,
                system_mode: true,
                is_root,
                ..Default::default()
            };
            let (outcome, ran) = restart_updated(host, None, None);
            assert_eq!(outcome, restart_with(RESTART_SYSTEM));
            assert!(ran.is_empty(), "there is no systemctl: {ran:?}");
        }
    }

    /// Regression: a unit that a failed `sudo freenet service install` left in
    /// root's home made `sudo freenet uninstall --purge` remove that unit and
    /// the program, leave the system-wide service, and report success.
    #[test]
    fn system_mode_from_prefers_the_system_wide_service_for_root() {
        assert!(super::system_mode_from(false, false, true, true, true));
        assert!(!super::system_mode_from(false, false, false, true, true));
        assert!(!super::system_mode_from(false, false, false, false, true));
    }

    use super::{
        LingerAction, Missed, ServiceHost, SudoUninstall, UninstallTarget, UpdatedService,
        cannot_stop_message, generate_system_service_file,
        generate_system_service_file_with_memory_max, generate_user_service_file,
        generate_user_service_file_with_memory_max, linger_action, lookup_node_account,
        other_owners, parse_mem_total_bytes, parse_unit_user, refuse_another_users_service,
        remove_systemd_service, resolve_and_remove_service_with, resolve_system_service_username,
        split_show_environment, system_node_from_run_script, system_node_from_show,
        unit_memory_max,
    };
    use std::path::{Path, PathBuf};

    #[test]
    fn uninstall_without_root_ignores_a_hand_written_runit_service() {
        use super::uninstall_system_mode_from as mode;

        // (system_flag, detected, foreign_runit_service, is_root)
        assert!(!mode(false, true, true, false));
        // With sudo, it cleans up after the user who ran sudo.
        assert!(mode(false, true, true, true));
        assert!(mode(true, true, true, false));
        // Without such a service, detection decides.
        assert!(mode(false, true, false, false));
        assert!(!mode(false, false, false, true));
    }

    /// Regression: `sudo freenet uninstall --purge` (and `sudo freenet service
    /// uninstall --purge`) without `--system`, on a system-service install,
    /// purged root's data dirs instead of the service user's. Both paths let
    /// the purge decide its mode after the unit file was removed, when
    /// auto-detection reports user mode. The target must be resolved while the
    /// unit still exists and must survive its removal.
    #[test]
    fn resolve_and_remove_service_decides_before_removing_unit() {
        let tmp = tempfile::tempdir().unwrap();
        let unit = tmp.path().join("freenet.service");
        std::fs::write(&unit, "[Service]\nUser=alice\n").unwrap();
        let alice = PathBuf::from("/home/alice");

        // Auto-detection as `use_system_mode` does it: system mode iff the
        // system unit exists (no user unit here) or `--system` was passed.
        let (target, removed) = resolve_and_remove_service_with(
            false,
            |flag| flag || unit.exists(),
            // Like `system_service_user_account`, readable only while the
            // unit exists, so a lookup moved after removal yields `None`.
            || unit.exists().then(|| (1000, 1000, alice.clone())),
            |_| {
                std::fs::remove_file(&unit)?;
                Ok(true)
            },
        )
        .unwrap();

        assert!(removed);
        assert!(!unit.exists(), "removal must still happen");
        assert_eq!(
            target,
            UninstallTarget {
                system_mode: true,
                system_account: Some((1000, 1000, alice.clone())),
            },
            "mode and service user must be decided while the unit exists",
        );
        assert_eq!(target.purge_home(), Some(alice));
    }

    /// `--system` with no unit on disk: system mode is kept even though the
    /// service user cannot be read (so `purge_home` will fall back to
    /// `SUDO_USER`, not asserted here because it reads the environment); and
    /// a failed removal is propagated, so the caller never reaches the purge.
    #[test]
    fn resolve_and_remove_service_explicit_system_and_removal_error() {
        let (target, _) =
            resolve_and_remove_service_with(true, |flag| flag, || None, |_| Ok(false)).unwrap();
        assert_eq!(
            target,
            UninstallTarget {
                system_mode: true,
                system_account: None,
            }
        );

        let err = resolve_and_remove_service_with(
            true,
            |flag| flag,
            || None,
            |_| Err(anyhow::anyhow!("Failed to remove service file")),
        );
        assert!(err.is_err(), "a removal failure must be returned");
    }

    /// With no system unit, the target is user mode, the service user is
    /// never looked up, and the purge falls through to the invoking user's
    /// own `ProjectDirs`.
    #[test]
    fn resolve_and_remove_service_user_mode_purges_own_dirs() {
        let (target, removed) = resolve_and_remove_service_with(
            false,
            |flag| flag,
            || panic!("user mode must not resolve the system service user"),
            |_| Ok(false),
        )
        .unwrap();
        assert!(!removed);
        assert_eq!(
            target,
            UninstallTarget {
                system_mode: false,
                system_account: None,
            }
        );
        assert_eq!(target.purge_home(), None);
    }

    /// Run `remove_systemd_service` on a unit file of this user. `systemd_up`:
    /// whether the systemd that runs it is up. `stop`: exit status of `systemctl
    /// stop`. Returns the result, whether the unit file is left, and the
    /// systemctl commands that were run.
    fn try_remove(
        system_mode: bool,
        systemd_up: bool,
        stop: Option<i32>,
    ) -> (anyhow::Result<bool>, bool, Vec<String>) {
        let tmp = tempfile::tempdir().unwrap();
        let unit = tmp.path().join("freenet.service");
        std::fs::write(&unit, "[Service]\n").unwrap();
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        let euid = unsafe { libc::geteuid() };
        if systemd_up {
            let dir = if system_mode {
                "systemd/system".to_string()
            } else {
                format!("user/{euid}/systemd")
            };
            std::fs::create_dir_all(tmp.path().join(dir)).unwrap();
        }
        let commands = std::cell::RefCell::new(Vec::new());
        let result = remove_systemd_service(&unit, system_mode, tmp.path(), |args| {
            commands.borrow_mut().push(args.join(" "));
            if args[0] == "stop" { stop } else { Some(0) }
        });
        (result, unit.exists(), commands.into_inner())
    }

    /// Regression: without a user session bus (`su`, cron) `systemctl --user
    /// stop` fails. The uninstall ignored that, deleted the unit file and, with
    /// `--purge`, the data of the node that still ran, and reported success.
    #[test]
    fn failed_stop_removes_nothing_while_systemd_runs() {
        for system_mode in [false, true] {
            // `None`: systemctl was killed, or could not be run.
            for stop in [Some(1), None] {
                let (result, unit_left, commands) = try_remove(system_mode, true, stop);
                let err = result.expect_err("a service that was not stopped must be an error");
                assert!(err.to_string().contains("nothing was removed"), "{err}");
                assert!(unit_left);
                assert_eq!(commands, ["stop freenet"], "it must stay enabled too");
            }
        }
    }

    #[test]
    fn service_is_removed_once_stopped_or_when_its_systemd_is_not_running() {
        for system_mode in [false, true] {
            // Exit status 5: systemd is up and has no such service loaded.
            for (systemd_up, stop) in [(true, 0), (true, 5), (false, 1)] {
                let (result, unit_left, commands) = try_remove(system_mode, systemd_up, Some(stop));
                assert!(result.unwrap());
                assert!(!unit_left);
                assert_eq!(
                    commands,
                    ["stop freenet", "disable freenet", "daemon-reload"]
                );
            }
        }
    }

    #[test]
    fn removing_a_service_that_is_not_installed_runs_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("freenet.service");
        let removed = remove_systemd_service(&missing, false, tmp.path(), |_| {
            panic!("must not call systemctl")
        });
        assert!(!removed.unwrap());
    }

    #[test]
    fn cannot_stop_message_says_what_to_do() {
        let own = cannot_stop_message(false, 1000);
        assert!(own.contains("log in as this user"), "{own}");
        assert!(own.contains("XDG_RUNTIME_DIR=/run/user/1000"), "{own}");
        assert!(cannot_stop_message(true, 1000).contains("with sudo"));
        assert!(cannot_stop_message(true, 0).contains("systemctl stop freenet"));
    }

    /// Regression: root with another user's `HOME` stopped root's own service,
    /// deleted that user's unit file and, with `--purge`, the data of their
    /// running node, and reported success.
    #[test]
    fn root_does_not_remove_another_users_running_service() {
        let run = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(run.path().join("user/1000/systemd")).unwrap();

        let alice = home_with(&[USER_UNIT, USER_DATA]);
        let err = refuse_another_users_service(alice.path(), &[1000, 1000], run.path())
            .expect_err("a service that may run must be refused")
            .to_string();
        assert!(err.contains("ID 1000"), "{err}");
        assert!(err.contains("Nothing was removed"), "{err}");
        // The home belongs to someone else than the unit.
        let err = refuse_another_users_service(alice.path(), &[1001, 1000], run.path())
            .expect_err("either owner's systemd may run it")
            .to_string();
        assert!(err.contains("ID 1000"), "{err}");

        // Their systemd is not running, so neither is the service.
        assert!(refuse_another_users_service(alice.path(), &[1001], run.path()).is_ok());
        let no_service = home_with(&[USER_DATA]);
        assert!(refuse_another_users_service(no_service.path(), &[1000], run.path()).is_ok());
    }

    #[test]
    fn other_owners_tells_another_users_home_from_roots() {
        let home = home_with(&[USER_UNIT]);
        let unit = home.path().join(USER_UNIT);
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        let mut user = unsafe { libc::geteuid() };
        if user == 0 {
            assert!(other_owners(home.path(), &unit, None).is_empty());
            user = 12345;
            for path in [home.path(), &unit] {
                std::os::unix::fs::chown(path, Some(user), None).unwrap();
            }
        }
        let root = Some(Path::new("/root"));
        assert_eq!(other_owners(home.path(), &unit, root), [user, user]);
        assert_eq!(other_owners(home.path(), &unit, None), [user, user]);
        // Root owns `/`, but not the unit.
        assert_eq!(other_owners(Path::new("/"), &unit, root), [user]);
        assert!(
            other_owners(home.path(), &unit, Some(home.path())).is_empty(),
            "root's own home"
        );
    }

    /// A home directory with these files in it.
    fn home_with(files: &[&str]) -> tempfile::TempDir {
        let home = tempfile::tempdir().unwrap();
        for file in files {
            let path = home.path().join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "").unwrap();
        }
        home
    }

    const USER_UNIT: &str = ".config/systemd/user/freenet.service";
    const USER_DATA: &str = ".local/share/freenet/db";

    /// Every way to run the two uninstall commands with sudo on systemd.
    fn sudo_uninstalls() -> impl Iterator<Item = SudoUninstall> {
        (0..32u8).map(|bits| SudoUninstall {
            system_flag: bits & 1 != 0,
            keep_data: bits & 2 != 0,
            deletes_program: bits & 4 != 0,
            system_installed: bits & 8 != 0,
            shares_home: bits & 16 != 0,
            systemd: true,
        })
    }

    /// Regression: with a per-user service, `sudo freenet uninstall --purge`
    /// looked in root's home, found nothing, deleted the program and reported
    /// success while the node kept running. It must not do that beside a
    /// system-wide service either; only a command to remove just that service,
    /// and nothing the user's own needs, may leave the user's.
    #[test]
    fn sudo_uninstall_does_not_miss_the_users_service() {
        let alice = home_with(&[USER_UNIT, USER_DATA]);
        let unit = Some(Missed::Service(alice.path().join(USER_UNIT)));
        let mut allowed = 0;
        for run in sudo_uninstalls() {
            let only_system_service =
                run.system_flag && run.keep_data && !run.deletes_program && run.system_installed;
            if only_system_service {
                allowed += 1;
                assert_eq!(run.misses(alice.path()), None, "{run:?}");
            } else {
                assert_eq!(run.misses(alice.path()), unit, "{run:?}");
            }
        }
        assert_eq!(allowed, 2, "with and without the user's HOME");
    }

    /// Without any service, root's purge would report the user's data as gone.
    /// `--system` or the user's `HOME` makes it purge that data. `--keep-data`
    /// purges nothing, and is the way to delete a program file only root can.
    #[test]
    fn sudo_uninstall_does_not_miss_the_users_data() {
        for file in [
            USER_DATA,
            ".config/freenet/config.toml",
            ".cache/freenet/x",
            ".local/state/freenet/freenet.log",
        ] {
            let alice = home_with(&[file]);
            let dir = alice.path().join(file).parent().unwrap().to_path_buf();
            for run in sudo_uninstalls() {
                let misses =
                    !(run.system_flag || run.keep_data || run.system_installed || run.shares_home);
                assert_eq!(
                    run.misses(alice.path()),
                    misses.then(|| Missed::Data(dir.clone())),
                    "{file}, {run:?}"
                );
            }
        }
    }

    #[test]
    fn sudo_uninstall_goes_ahead_when_the_user_has_no_freenet() {
        let alice = home_with(&[]);
        for run in sudo_uninstalls() {
            assert_eq!(run.misses(alice.path()), None, "{run:?}");
        }
    }

    /// Where runit or OpenRC runs the services, a systemd unit file is a stray:
    /// nothing runs it, and refusing would leave no way to uninstall.
    #[test]
    fn sudo_uninstall_ignores_a_user_unit_without_systemd() {
        let alice = home_with(&[USER_UNIT, USER_DATA]);
        for run in sudo_uninstalls().filter(|run| run.system_installed) {
            let run = SudoUninstall {
                systemd: false,
                ..run
            };
            assert_eq!(run.misses(alice.path()), None, "{run:?}");
        }
    }

    #[test]
    fn parse_unit_user_extracts_generated_system_user() {
        let unit = generate_system_service_file(
            Path::new("/home/alice/.local/bin/freenet"),
            Path::new("/home/alice/.local/state/freenet"),
            "alice",
            Path::new("/home/alice"),
        );
        assert_eq!(parse_unit_user(&unit), Some("alice"));
        assert_eq!(parse_unit_user("[Service]\n# User=bob\n"), None);
        assert_eq!(parse_unit_user("[Service]\nUser=\n"), None);
        assert_eq!(
            parse_unit_user("[Service]\n  User=carol  \n"),
            Some("carol")
        );
    }

    /// The lookup the node tests use: `alice` and `root` exist.
    fn passwd(user: &str) -> Option<(u32, u32, std::path::PathBuf)> {
        match user {
            "alice" => Some((1000, 1001, "/home/alice".into())),
            "root" => Some((0, 0, "/root".into())),
            _ => None,
        }
    }

    /// What `systemctl show` prints for the unit `service install --system`
    /// writes, captured from systemd 255 with the account renamed to alice.
    const SHOWN: &str = "ExecStart={ path=/home/alice/.local/bin/freenet ; argv[]=/home/alice/.local/bin/freenet network ; ignore_errors=no ; start_time=[n/a] ; stop_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }\nEnvironment=HOME=/home/alice FREENET_SUPERVISED=1 FREENET_SYSTEMD_FAST_CRASH=1\nUser=alice\nLoadState=loaded\n";

    #[test]
    fn system_node_is_the_account_systemd_reports() {
        let node = system_node_from_show(SHOWN, passwd).unwrap();
        assert_eq!((node.uid, node.gid), (1000, 1001));
        assert_eq!(node.home, Path::new("/home/alice"));
        assert_eq!(node.moved_by, None);
    }

    /// `HOME` in the service's environment wins over passwd, wherever it is on
    /// the line and however it is quoted.
    #[test]
    fn system_node_home_is_the_services_own() {
        for (environment, home) in [
            ("HOME=/srv/a", "/srv/a"),
            ("FOO=1 HOME=/srv/a", "/srv/a"),
            (r#""FOO=x HOME=/no" "HOME=/srv/a b" BAR=2"#, "/srv/a b"),
            ("XHOME=/no", "/home/alice"),
            ("", "/home/alice"),
        ] {
            let shown = SHOWN.replace(
                "HOME=/home/alice FREENET_SUPERVISED=1 FREENET_SYSTEMD_FAST_CRASH=1",
                environment,
            );
            let node = system_node_from_show(&shown, passwd).unwrap();
            assert_eq!(node.home, Path::new(home), "{environment}");
            assert_eq!(node.moved_by, None, "{environment}");
        }
    }

    /// The value is as systemd 255 printed it for a drop-in with these three.
    #[test]
    fn split_show_environment_reads_systemds_quoting() {
        assert_eq!(
            split_show_environment(r#"HOME=/home/a "A=x y" "B=q\"d" "C=\$d""#).unwrap(),
            ["HOME=/home/a", "A=x y", "B=q\"d", "C=$d"]
        );
        assert_eq!(split_show_environment("").unwrap(), [""; 0]);
        assert_eq!(split_show_environment("\"A=unclosed"), None);
        assert_eq!(split_show_environment("$'A=x\\ty'"), None);
    }

    #[test]
    fn system_node_without_user_is_root_and_an_unknown_user_is_an_error() {
        for user in ["", "User=\n", "User=root\n"] {
            let shown = format!("LoadState=loaded\n{user}");
            let node = system_node_from_show(&shown, passwd).unwrap();
            assert_eq!((node.uid, node.home), (0, "/root".into()));
        }
        assert!(system_node_from_show("LoadState=loaded\nUser=ghost\n", passwd).is_err());
    }

    #[test]
    fn system_node_needs_a_loaded_unit() {
        for state in ["LoadState=not-found\n", "LoadState=masked\n", ""] {
            let shown = format!("{state}User=alice\n");
            assert!(system_node_from_show(&shown, passwd).is_err(), "{state}");
        }
    }

    /// Whatever might move the node's config directory must be noticed: missing
    /// it means the marker goes where the node does not look.
    #[test]
    fn system_node_notices_a_moved_config_dir() {
        let exec = |argv: &str| {
            let path = argv.split(' ').next().unwrap();
            format!("ExecStart={{ path={path} ; argv[]={argv} ; ignore_errors=no ; pid=0 }}\n")
        };
        let plain = exec("/b/freenet network");
        for lines in [
            exec("/b/freenet network --config-dir /etc/f"),
            exec("/b/freenet network --config-dir=/etc/f"),
            exec("/b/freenet network --id x"),
            exec("/b/freenet network --id=x"),
            exec("/bin/env HOME=/x /b/freenet network"),
            // systemd prints variables unexpanded.
            exec("/b/freenet network $FREENET_OPTS"),
            exec("/b/freenet network ${FREENET_OPTS}"),
            // A wrapper script can do anything.
            exec("/usr/local/bin/run-freenet"),
            format!("{plain}Environment=FOO=1 CONFIG_DIR=/etc/f\n"),
            format!("{plain}Environment=XDG_CONFIG_HOME=/etc\n"),
            format!("{plain}Environment=HOME=relative\n"),
            format!("{plain}Environment=$'FOO=a\\nb' CONFIG_DIR=/x\n"),
            format!("{plain}EnvironmentFiles=/etc/default/freenet (ignore_errors=yes)\n"),
            format!("{plain}PassEnvironment=LANG CONFIG_DIR\n"),
            String::new(),
        ] {
            let shown = format!("LoadState=loaded\nUser=alice\n{lines}");
            let node = system_node_from_show(&shown, passwd).unwrap();
            assert!(node.moved_by.is_some(), "{lines}");
        }
        // The drop-in docs/client-api-exposure.md describes moves nothing, nor
        // do flags that merely start like `--id`.
        for lines in [
            exec("/b/freenet network --ws-api-address 0.0.0.0"),
            exec("/b/freenet network --identity-handoff-source /x"),
            format!("{plain}PassEnvironment=LANG\n"),
        ] {
            let shown = format!("LoadState=loaded\nUser=alice\n{lines}");
            let node = system_node_from_show(&shown, passwd).unwrap();
            assert_eq!(node.moved_by, None, "{lines}");
        }
    }

    #[test]
    fn invoking_username_prefers_the_user_behind_sudo_or_doas() {
        let user = |vars: &[(&str, &str)]| {
            super::invoking_username(|name| {
                let (_, value) = vars.iter().find(|(var, _)| *var == name)?;
                Some(value.to_string())
            })
        };
        let root = ("USER", "root");
        assert_eq!(user(&[root, ("SUDO_USER", "al")]).as_deref(), Some("al"));
        assert_eq!(user(&[root, ("DOAS_USER", "al")]).as_deref(), Some("al"));
        assert_eq!(user(&[("LOGNAME", "al")]).as_deref(), Some("al"));
        assert_eq!(user(&[]), None);
    }

    #[test]
    fn system_node_from_openrc_uses_its_home_and_notices_edits() {
        use super::super::openrc;
        let root = tempfile::tempdir().unwrap();
        for dir in ["run/openrc", "etc/init.d", "etc/freenet", "etc/conf.d"] {
            std::fs::create_dir_all(root.path().join(dir)).unwrap();
        }
        let layout = openrc::host_layout(root.path()).unwrap();
        let conf_d = root.path().join("etc/conf.d/freenet");
        // A home that differs from passwd's proves the script's is used.
        let sup = openrc::installed_supervisor_script(
            Path::new("/home/alice/.local/bin/freenet"),
            "alice",
            Path::new("/srv/o'l d"),
        );
        let init = openrc::generate_init_script(
            &layout.supervisor_script,
            "alice",
            openrc::STATE_DIR,
            openrc::LOG_DIR,
        );
        let node = |sup: &str, init: &str| {
            std::fs::write(&layout.supervisor_script, sup).unwrap();
            std::fs::write(&layout.init_script, init).unwrap();
            super::system_node_from_openrc(&layout, &conf_d, passwd)
        };
        let plain = node(&sup, &init).unwrap();
        assert_eq!(plain.home, Path::new("/srv/o'l d"));
        assert_eq!(plain.moved_by, None);
        // Comments move nothing.
        assert_eq!(node(&format!("{sup}# hi\n"), &init).unwrap().moved_by, None);

        for (sup, init) in [
            (
                sup.replace(" network ", " network --config-dir /x "),
                init.clone(),
            ),
            (
                sup.replace("cd / || :", "export CONFIG_DIR=/x"),
                init.clone(),
            ),
            (sup.replace("/bin/freenet'", "/bin/run-node'"), init.clone()),
            (sup.clone(), format!("{init}export CONFIG_DIR=/x\n")),
        ] {
            assert!(node(&sup, &init).unwrap().moved_by.is_some());
        }
        // Another account in the init script: refuse, rather than mark the
        // wrong user's directory.
        let other = init.replace("command_user='alice'", "command_user='bob'");
        assert_ne!(other, init);
        assert!(node(&sup, &other).is_err());

        std::fs::write(&conf_d, "export CONFIG_DIR=/x\n").unwrap();
        assert!(node(&sup, &init).unwrap().moved_by.is_some());
    }

    #[test]
    fn system_node_from_a_run_script_uses_its_home() {
        let script = |home: &str| {
            super::super::runit::generate_run_script(
                Path::new("/home/alice/.local/bin/freenet"),
                "alice",
                Path::new(home),
                super::super::runit::STATE_DIR,
            )
        };
        // Homes that differ from passwd's prove the script's is used.
        for home in ["/srv/old", "/srv/o'l d"] {
            let node = system_node_from_run_script("alice", &script(home), passwd).unwrap();
            assert_eq!(node.home, Path::new(home));
            assert_eq!(node.moved_by, None);
        }
        let old = script("/srv/old");
        let before_cd = |line: &str| old.replace("cd /\n", &format!("{line}\ncd /\n"));
        let command_end = |end: &str| old.replace("/bin/freenet' network\n", &format!("{end}\n"));
        for edited in [
            before_cd(". ./conf"),
            before_cd("[ -r ./conf ] && . ./conf"),
            before_cd("if [ -r ./conf ]; then . ./conf; fi"),
            before_cd("set -a; . ./conf; set +a"),
            before_cd("test -r /e && source /e"),
            before_cd("eval \"$(cat /e)\""),
            before_cd("export CONFIG_DIR=/x"),
            before_cd("/usr/local/bin/run-node; exit"),
            command_end("/bin/freenet' network $OPTS"),
            command_end("/bin/freenet' network \"$@\""),
            command_end("/bin/freenet' network $(cat /e)"),
            command_end("/bin/freenet' network `cat /e`"),
            command_end("/bin/freenet' network --config-dir /x"),
            command_end("/bin/freenet' network --id x"),
            command_end("/bin/freenet' --config-dir /x network"),
            command_end("/bin/run-node' network"),
            old.replace("exec chpst ", "exec chpst -e ./env "),
            old.replace("exec chpst ", "exec chpst -e./env "),
            old.replace("exec chpst ", "exec envdir ./env chpst "),
            old.replace("LOGNAME=", "XDG_CONFIG_HOME=/x LOGNAME="),
            format!("{old}{old}"),
            String::new(),
        ] {
            assert_ne!(edited, old);
            let node = system_node_from_run_script("alice", &edited, passwd).unwrap();
            assert!(node.moved_by.is_some(), "{edited}");
        }
        // Literal flags that move nothing are fine, as they are for systemd.
        let flags = command_end("/bin/freenet' network --ws-api-address 0.0.0.0");
        assert_ne!(flags, old);
        let node = system_node_from_run_script("alice", &flags, passwd).unwrap();
        assert_eq!(
            (node.home.as_path(), node.moved_by),
            (Path::new("/srv/old"), None)
        );
        // The old command kept as a comment above an edited one.
        let exec = &old[old.find("exec chpst").unwrap()..];
        let commented = exec
            .lines()
            .fold(String::new(), |all, l| all + "# " + l + "\n");
        let edited = old.replace(
            exec,
            &format!("{commented}{}", exec.replace("/srv/old", "/srv/new")),
        );
        let node = system_node_from_run_script("alice", &edited, passwd).unwrap();
        assert_eq!(
            (node.home.as_path(), node.moved_by),
            (Path::new("/srv/new"), None)
        );
        let node = system_node_from_run_script("alice", "exec freenet network\n", passwd).unwrap();
        assert!(node.moved_by.is_some(), "an unreadable HOME is not a guess");
    }

    #[test]
    fn lookup_node_account_finds_root_and_rejects_bad_names() {
        assert_eq!(lookup_node_account("root").map(|(uid, _, _)| uid), Some(0));
        assert_eq!(lookup_node_account("-s"), None);
        assert_eq!(lookup_node_account("../root"), None);
    }

    /// Regression: `freenet service doctor` took the account from `SUDO_USER` or
    /// `USER`, so in a root login it could not repair a system-wide service, and
    /// under another administrator's sudo it moved the node to their account.
    #[test]
    fn installed_service_username_is_the_units_user() {
        let dir = tempfile::tempdir().unwrap();
        let unit_path = dir.path().join("freenet.service");
        assert_eq!(super::installed_service_username(&unit_path).unwrap(), None);

        let unit = super::generate_system_service_file(
            Path::new("/home/alice/.local/bin/freenet"),
            Path::new("/home/alice/.local/state/freenet"),
            "alice",
            Path::new("/home/alice"),
        );
        std::fs::write(&unit_path, unit).unwrap();
        assert_eq!(
            super::installed_service_username(&unit_path)
                .unwrap()
                .as_deref(),
            Some("alice")
        );

        // Not guessed when the unit cannot be read.
        assert!(super::installed_service_username(dir.path()).is_err());
    }

    #[test]
    fn resolve_system_service_username_prefers_unit_falls_back_to_sudo_and_rejects_invalid() {
        let dir = tempfile::tempdir().unwrap();
        let unit_path = dir.path().join("freenet.service");

        assert_eq!(
            resolve_system_service_username(&unit_path, Some("bob")),
            Some("bob".to_string())
        );
        assert_eq!(resolve_system_service_username(&unit_path, None), None);
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("  ")),
            None
        );

        std::fs::write(&unit_path, "[Service]\nUser=alice\n").unwrap();
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("bob")),
            Some("alice".to_string())
        );

        std::fs::write(&unit_path, "[Service]\nExecStart=/bin/freenet network\n").unwrap();
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("carol")),
            Some("carol".to_string())
        );

        std::fs::write(&unit_path, "[Service]\nUser=root\n").unwrap();
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("bob")),
            None
        );
        std::fs::write(&unit_path, "[Service]\nUser=bad:user\n").unwrap();
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("bob")),
            None
        );
        std::fs::write(&unit_path, "[Service]\nUser=-flag\n").unwrap();
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("bob")),
            None
        );
        std::fs::remove_file(&unit_path).unwrap();
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("root")),
            None
        );
        assert_eq!(
            resolve_system_service_username(&unit_path, Some("../evil")),
            None
        );
    }

    #[test]
    fn mem_total_parses_kib_and_refuses_what_it_cannot_read() {
        assert_eq!(
            parse_mem_total_bytes("MemTotal:       16331752 kB\nMemFree: 1 kB\n"),
            Some(16_331_752 * 1024)
        );
        assert_eq!(
            parse_mem_total_bytes("MemFree: 1 kB\nMemTotal: 4 kB\n"),
            Some(4096)
        );
        assert_eq!(parse_mem_total_bytes(""), None);
        assert_eq!(parse_mem_total_bytes("MemFree: 1 kB\n"), None);
        assert_eq!(parse_mem_total_bytes("MemTotal:\n"), None);
        assert_eq!(parse_mem_total_bytes("MemTotal: lots kB\n"), None);
        assert_eq!(parse_mem_total_bytes("MemTotal: -5 kB\n"), None);
        // KiB * 1024 overflowing u64 is refused, not wrapped.
        assert_eq!(
            parse_mem_total_bytes(&format!("MemTotal: {} kB\n", u64::MAX / 1000)),
            None
        );
        // Unreadable meminfo renders the old 2 GiB.
        assert_eq!(unit_memory_max(parse_mem_total_bytes("")), "2048M");
    }

    /// The value passed in is the value written, once, in `[Service]`, for
    /// both units; independent of the host this test runs on.
    #[test]
    fn the_given_memory_max_lands_once_in_service() {
        let bin = Path::new("/usr/local/bin/freenet");
        let log_dir = Path::new("/tmp/logs");
        for value in ["2048M", "3072M", "4096M"] {
            let units = [
                (
                    "user",
                    generate_user_service_file_with_memory_max(bin, log_dir, value),
                ),
                (
                    "system",
                    generate_system_service_file_with_memory_max(
                        bin,
                        log_dir,
                        "freenet",
                        Path::new("/home/freenet"),
                        value,
                    ),
                ),
            ];
            for (kind, unit) in units {
                let mut section = "";
                let found: Vec<(&str, &str)> = unit
                    .lines()
                    .filter_map(|line| {
                        if line.starts_with('[') && line.ends_with(']') {
                            section = line;
                            None
                        } else {
                            line.strip_prefix("MemoryMax=").map(|v| (section, v))
                        }
                    })
                    .collect();
                assert_eq!(found, vec![("[Service]", value)], "{kind} unit");
            }
        }
    }

    /// Policy pin (issue #4073): a system service never lingers (it starts at
    /// boot regardless), a user service enables lingering by default so it
    /// survives logout on a headless server, and `--no-linger` keeps a user
    /// service login-scoped. Lingering is the user-service counterpart to a
    /// system service's boot start; without it a `--user` node stops at logout
    /// and silently never auto-updates.
    #[test]
    fn linger_action_matches_policy() {
        // System service: `no_linger` is irrelevant.
        assert_eq!(linger_action(true, false), LingerAction::SystemService);
        assert_eq!(linger_action(true, true), LingerAction::SystemService);
        // User service defaults to enabling lingering.
        assert_eq!(linger_action(false, false), LingerAction::EnableForUser);
        // User service with --no-linger stays login-scoped.
        assert_eq!(linger_action(false, true), LingerAction::SkipForUser);
    }

    /// Byte offset of the section header line (a line whose trimmed content is
    /// exactly `[name]`). Matches by LINE, not a naive substring search, so a
    /// bracketed section name mentioned inside a comment (e.g. "...ignored in
    /// `[Service]`" inside the `[Unit]` section, #4551) is never mistaken for the
    /// real section header.
    fn section_header_offset(unit: &str, name: &str) -> usize {
        let header = format!("[{name}]");
        let mut offset = 0usize;
        for line in unit.split_inclusive('\n') {
            if line.trim() == header {
                return offset;
            }
            offset += line.len();
        }
        panic!("unit must contain a {header} section header line");
    }

    /// Body of the `[name]` section: everything between that section's header line
    /// and the next section header line. Header lines are matched by line (a
    /// comment containing a bracketed name is ignored), so this is robust to
    /// `[Service]`/`[Unit]` being referenced inside comments.
    fn section<'a>(unit: &'a str, name: &str) -> &'a str {
        let header = format!("[{name}]");
        let mut offset = 0usize;
        let mut body_start: Option<usize> = None;
        for line in unit.split_inclusive('\n') {
            let trimmed = line.trim();
            match body_start {
                None => {
                    if trimmed == header {
                        body_start = Some(offset + line.len());
                    }
                }
                Some(start) => {
                    if trimmed.starts_with('[') && trimmed.ends_with(']') && !trimmed.contains(' ')
                    {
                        return &unit[start..offset];
                    }
                }
            }
            offset += line.len();
        }
        match body_start {
            Some(start) => &unit[start..],
            None => panic!("unit must contain {header} section"),
        }
    }

    fn assert_start_limit_directives_are_in_unit_section(unit_name: &str, unit: &str) {
        let unit_header = section_header_offset(unit, "Unit");
        let service_header = section_header_offset(unit, "Service");
        let unit_section = section(unit, "Unit");
        let service_section = section(unit, "Service");

        for directive in ["StartLimitBurst=5", "StartLimitIntervalSec=120"] {
            let occurrences = unit.lines().filter(|line| line.trim() == directive).count();
            assert_eq!(
                occurrences, 1,
                "{unit_name} unit must emit exactly one {directive}"
            );

            let directive_offset = unit
                .find(directive)
                .unwrap_or_else(|| panic!("{unit_name} unit must contain {directive}"));
            assert!(
                directive_offset > unit_header && directive_offset < service_header,
                "{directive} must appear after [Unit] and before [Service] in {unit_name} unit"
            );
            assert!(
                unit_section.lines().any(|line| line.trim() == directive),
                "{directive} must be in [Unit] for {unit_name} unit"
            );
            assert!(
                !service_section.lines().any(|line| line.trim() == directive),
                "{directive} must not be in [Service] for {unit_name} unit"
            );
        }
    }

    #[test]
    fn user_unit_places_start_limit_directives_in_unit_section() {
        let unit = generate_user_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
        );

        assert_start_limit_directives_are_in_unit_section("user", &unit);
    }

    #[test]
    fn system_unit_places_start_limit_directives_in_unit_section() {
        let unit = generate_system_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
            "testuser",
            Path::new("/home/test"),
        );

        assert_start_limit_directives_are_in_unit_section("system", &unit);
    }

    #[test]
    fn systemd_units_have_restart_backoff() {
        // #4073: both units must add escalating restart backoff
        // (RestartSteps + RestartMaxDelaySec) on top of RestartSec so a residual
        // loop that doesn't trip StartLimitBurst still slows down (fewer gateway
        // reconnects). These are systemd >= 254 directives that older systemd
        // ignores; we only assert they are emitted in [Service].
        let user_unit = generate_user_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
        );
        let system_unit = generate_system_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
            "testuser",
            Path::new("/home/test"),
        );
        for (name, unit) in [("user", &user_unit), ("system", &system_unit)] {
            let service = section(unit, "Service");
            assert!(
                service.lines().any(|l| l.trim() == "RestartSec=10"),
                "{name} unit must keep the base RestartSec"
            );
            assert!(
                service.lines().any(|l| l.trim() == "RestartSteps=10"),
                "{name} unit must emit RestartSteps in [Service]"
            );
            assert!(
                service
                    .lines()
                    .any(|l| l.trim() == "RestartMaxDelaySec=300"),
                "{name} unit must emit RestartMaxDelaySec in [Service]"
            );
        }
    }

    #[test]
    fn systemd_units_keep_auto_update_success_exit_status() {
        let user_unit = generate_user_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
        );
        let system_unit = generate_system_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
            "testuser",
            Path::new("/home/test"),
        );

        assert!(user_unit.contains("SuccessExitStatus=42"));
        assert!(system_unit.contains("SuccessExitStatus=42"));
    }

    #[test]
    fn systemd_units_pass_node_exit_code_to_post_stop_update() {
        // #4073 crash-loop auto-rollback: ExecStopPost must (a) fire on any
        // non-graceful exit — every status except 0 and 43, and, since #5227,
        // except a deliberate stop identified by $SERVICE_RESULT (see
        // `exec_stop_post_counts_crashes_and_skips_deliberate_stops` for the
        // full decision matrix) — so panics / signals / early errors are
        // covered, and (b) forward the node's stop status to `freenet update`
        // via the env var so the updater can classify the crash. systemd
        // escapes `$$` to a literal `$`.
        let env = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        // Skip 0 and 43; run update (with the status forwarded) for everything
        // else that gets past the #5227 deliberate-stop guard.
        let expected = format!(r#"case "$$EXIT_STATUS" in 0|43|47) ;; *) {env}="$$EXIT_STATUS""#);
        let user_unit = generate_user_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
        );
        let system_unit = generate_system_service_file(
            Path::new("/usr/local/bin/freenet"),
            Path::new("/home/test/.local/state/freenet"),
            "testuser",
            Path::new("/home/test"),
        );
        for (name, unit) in [("user", &user_unit), ("system", &system_unit)] {
            assert!(
                unit.contains(&expected),
                "{name} unit must fire the post-stop update on any non-graceful exit and \
                 forward {env} (#4073)"
            );
            // Regression guard: the OLD narrow `42|45)` form must be gone.
            assert!(
                !unit.contains("42|45)"),
                "{name} unit still uses the narrow 42|45 ExecStopPost guard, missing \
                 panic/signal/early-error crashes (#4073 M1)"
            );
            // #5227: the deliberate-stop variables must ALSO be doubled. A
            // single-`$` revert is invisible to the decision-matrix test — it
            // un-doubles `$$` before running the script, so both spellings
            // produce identical text there — which is exactly why the doubling
            // is pinned here, on the raw template, alongside $$EXIT_STATUS.
            for var in ["$$SERVICE_RESULT", "$$EXIT_CODE"] {
                assert!(
                    unit.contains(var),
                    "{name} unit must use the doubled {var} so systemd passes a literal \
                     ${} through to sh (a single-$ revert makes the guard compare empty \
                     strings, so a deliberate stop is counted as a crash again, #5227)",
                    var.trim_start_matches('$')
                );
            }
        }
    }

    // ── ExecStopPost decision matrix, executed against a real /bin/sh ──────
    //
    // The hook does TWO jobs: it self-heals (#4549) and it COUNTS crashes for
    // the #4073 post-update rollback. So the interesting property is not "a
    // deliberate stop is skipped" on its own — a test pinning only that would
    // stay green if someone disabled crash counting outright. Every case below
    // asserts the decision in BOTH directions, and the crash cases are the
    // load-bearing half.
    //
    // Rather than string-matching the template we extract the script systemd
    // would hand to `/bin/sh`, undo systemd's `$$` escaping, and actually run it
    // with the environment systemd documents for each scenario. That exercises
    // the real shell quoting/`case` semantics; only systemd's own choice of
    // variable VALUES is modelled, and those come straight from the
    // `$SERVICE_RESULT` table in `man systemd.exec`.

    /// Extract the `/bin/sh -c '<script>'` body from a unit's `ExecStopPost=`
    /// line, undoing systemd's `$$` → `$` escaping.
    fn exec_stop_post_script(unit: &str) -> String {
        let line = unit
            .lines()
            .find(|l| l.starts_with("ExecStopPost="))
            .expect("unit must contain an ExecStopPost= line");
        let start = line
            .find('\'')
            .expect("ExecStopPost must single-quote its script for systemd");
        let end = line
            .rfind('\'')
            .expect("ExecStopPost script must be closed by a single quote");
        assert!(end > start, "ExecStopPost script must not be empty");
        line[start + 1..end].replace("$$", "$")
    }

    /// One row of the systemd `$SERVICE_RESULT` table (`man systemd.exec`).
    struct StopPostCase {
        /// What produced this combination on a real node.
        scenario: &'static str,
        /// `None` models systemd < 232, where the variable is not set at all.
        service_result: Option<&'static str>,
        /// `None` models the results for which systemd sets neither $EXIT_CODE
        /// nor $EXIT_STATUS, because it never identified a main process
        /// ("protocol", "start-limit-hit").
        exit_code: Option<&'static str>,
        exit_status: Option<&'static str>,
        /// Must `freenet update` run (i.e. must this stop be counted / healed)?
        expect_update: bool,
    }

    /// Run the extracted hook under `/bin/sh` with one scenario's environment.
    /// Returns whether the hook invoked the (faked) `freenet update`, and the
    /// `$EXIT_STATUS` it forwarded through the env var when it did.
    fn run_hook(script: &str, dir: &Path, case: &StopPostCase) -> (bool, String) {
        let marker = dir.join("update-ran");
        // Not `let _ =`: a marker left behind by the previous scenario would make
        // the NEXT one report `freenet update` as having run when it did not, so
        // every "must skip" row would pass while measuring the wrong thing. The
        // absent case is the normal one and is the only tolerated error.
        match std::fs::remove_file(&marker) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!(
                "could not clear the {} marker between scenarios ({e}); a stale \
                 marker would make this matrix report skipped hooks as having run",
                marker.display()
            ),
        }

        let mut cmd = std::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(script);
        // systemd sets exactly these three; start from a known-clean slate so an
        // inherited value from the test runner cannot mask a missing guard.
        cmd.env_remove("SERVICE_RESULT");
        cmd.env_remove("EXIT_CODE");
        cmd.env_remove("EXIT_STATUS");
        if let Some(v) = case.service_result {
            cmd.env("SERVICE_RESULT", v);
        }
        if let Some(v) = case.exit_code {
            cmd.env("EXIT_CODE", v);
        }
        if let Some(v) = case.exit_status {
            cmd.env("EXIT_STATUS", v);
        }

        let status = cmd.status().expect("failed to spawn /bin/sh");
        assert!(
            status.success(),
            "ExecStopPost script exited {status} for scenario {:?}. A shell syntax error \
             here would make systemd skip the hook (and thus crash counting) on every \
             stop. Status 126 instead means the stand-in binary could not be executed \
             (a noexec $TMPDIR), which is an environment problem, not a template bug.",
            case.scenario
        );

        match std::fs::read_to_string(&marker) {
            Ok(forwarded) => (true, forwarded.trim().to_string()),
            Err(_) => (false, String::new()),
        }
    }

    /// Write a stand-in for the `freenet` binary that records that it ran and
    /// which `$EXIT_STATUS` the hook forwarded to it.
    fn write_fake_binary(dir: &Path) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let bin = dir.join("freenet");
        let marker = dir.join("update-ran");
        // Read the forwarded status through the SAME constant the template
        // interpolates, so a rename cannot leave this test silently checking a
        // variable nothing sets.
        let env = super::super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR;
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nprintf '%s' \"${env}\" > '{}'\n",
                marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        bin
    }

    /// #5227 / #4073. A deliberate `systemctl stop` must NOT be counted as a
    /// crash even when the SIGTERM lands before the node installs its own
    /// handler (so the process dies under the default disposition and systemd
    /// reports `$EXIT_STATUS` as the signal NAME "TERM") — while every genuine
    /// fault MUST still reach `freenet update`, because that hook is what counts
    /// crashes for the post-update rollback.
    #[test]
    fn exec_stop_post_counts_crashes_and_skips_deliberate_stops() {
        let cases = [
            // ── Deliberate stops: must NOT be counted ──────────────────────
            StopPostCase {
                scenario: "systemctl stop, node handled SIGTERM and exited 0",
                service_result: Some("success"),
                exit_code: Some("exited"),
                exit_status: Some("0"),
                expect_update: false,
            },
            StopPostCase {
                // The #5227 regression: SIGTERM before the handler is installed.
                scenario: "systemctl stop during startup, killed by SIGTERM (default disposition)",
                service_result: Some("success"),
                exit_code: Some("killed"),
                exit_status: Some("TERM"),
                expect_update: false,
            },
            StopPostCase {
                scenario: "Ctrl+C / SIGINT before the handler is installed",
                service_result: Some("success"),
                exit_code: Some("killed"),
                exit_status: Some("INT"),
                expect_update: false,
            },
            // HUP and PIPE complete the "success"/"killed" cell of the
            // $SERVICE_RESULT table, so the guard covers them too. Recorded
            // explicitly rather than left implicit: this IS a widening of what
            // counts as a deliberate stop, and it is only safe while the node
            // never dies by one of these signals to report a fault (see the
            // "TWO CONSEQUENCES" note on the ExecStopPost line). Neither is
            // reachable today — systemd sends TERM, and Rust sets SIGPIPE to
            // SIG_IGN — but if that changes, this decision must be revisited.
            StopPostCase {
                scenario: "killed by SIGHUP under the default disposition",
                service_result: Some("success"),
                exit_code: Some("killed"),
                exit_status: Some("HUP"),
                expect_update: false,
            },
            StopPostCase {
                scenario: "killed by SIGPIPE under the default disposition",
                service_result: Some("success"),
                exit_code: Some("killed"),
                exit_status: Some("PIPE"),
                expect_update: false,
            },
            StopPostCase {
                scenario: "another instance already holds the port (exit 43)",
                service_result: Some("success"),
                exit_code: Some("exited"),
                exit_status: Some("43"),
                expect_update: false,
            },
            StopPostCase {
                scenario: "a non-Freenet process holds the client API port (exit 47)",
                service_result: Some("exit-code"),
                exit_code: Some("exited"),
                exit_status: Some("47"),
                expect_update: false,
            },
            // ── Faults and the voluntary update: MUST still run the hook ───
            StopPostCase {
                // Load-bearing: SuccessExitStatus=42 makes systemd call this
                // result "success" too, so a guard keyed on $SERVICE_RESULT
                // ALONE would silently disable auto-update entirely.
                scenario: "voluntary update-needed exit 42",
                service_result: Some("success"),
                exit_code: Some("exited"),
                exit_status: Some("42"),
                expect_update: true,
            },
            StopPostCase {
                scenario: "panic (exit 101)",
                service_result: Some("exit-code"),
                exit_code: Some("exited"),
                exit_status: Some("101"),
                expect_update: true,
            },
            StopPostCase {
                scenario: "fast crash / boot wedge (exit 45, #4551)",
                service_result: Some("exit-code"),
                exit_code: Some("exited"),
                exit_status: Some("45"),
                expect_update: true,
            },
            StopPostCase {
                scenario: "early startup error (exit 1)",
                service_result: Some("exit-code"),
                exit_code: Some("exited"),
                exit_status: Some("1"),
                expect_update: true,
            },
            StopPostCase {
                scenario: "SIGSEGV with core dump",
                service_result: Some("core-dump"),
                exit_code: Some("dumped"),
                exit_status: Some("SEGV"),
                expect_update: true,
            },
            StopPostCase {
                scenario: "SIGABRT",
                service_result: Some("signal"),
                exit_code: Some("killed"),
                exit_status: Some("ABRT"),
                expect_update: true,
            },
            StopPostCase {
                // $EXIT_CODE is "killed" here too — proof the guard needs BOTH
                // variables and cannot key on the disposition alone.
                scenario: "OOM killer",
                service_result: Some("oom-kill"),
                exit_code: Some("killed"),
                exit_status: Some("KILL"),
                expect_update: true,
            },
            StopPostCase {
                // Likewise "killed", but a hung shutdown is a fault. systemd
                // documents both TERM and KILL for a timeout; a local systemd
                // 255 probe produced KILL, so both are covered.
                scenario: "shutdown hung past TimeoutStopSec, escalated to SIGKILL",
                service_result: Some("timeout"),
                exit_code: Some("killed"),
                exit_status: Some("KILL"),
                expect_update: true,
            },
            StopPostCase {
                scenario: "shutdown timed out while systemd was still on SIGTERM",
                service_result: Some("timeout"),
                exit_code: Some("killed"),
                exit_status: Some("TERM"),
                expect_update: true,
            },
            StopPostCase {
                // Unreachable for these units (neither sets WatchdogSec=), kept
                // so that adding WatchdogSec= later does not silently land in
                // an untested arm.
                scenario: "watchdog keep-alive deadline missed",
                service_result: Some("watchdog"),
                exit_code: Some("killed"),
                exit_status: Some("TERM"),
                expect_update: true,
            },
            StopPostCase {
                scenario: "ExecCondition= failed",
                service_result: Some("exec-condition"),
                exit_code: Some("exited"),
                exit_status: Some("1"),
                expect_update: true,
            },
            // ── Results for which systemd identifies no main process, so it
            // sets NEITHER $EXIT_CODE nor $EXIT_STATUS. The hook still fires and
            // forwards an EMPTY status; `rollback::post_stop_status_from_env`
            // maps empty to None, so nothing is counted. That is pre-existing
            // behaviour, unchanged here — pinned so the guard cannot quietly
            // start swallowing these instead.
            StopPostCase {
                scenario: "protocol violation (no main process identified)",
                service_result: Some("protocol"),
                exit_code: None,
                exit_status: None,
                expect_update: true,
            },
            StopPostCase {
                scenario: "start limit hit (#4551 terminal stop)",
                service_result: Some("start-limit-hit"),
                exit_code: None,
                exit_status: None,
                expect_update: true,
            },
            // ── systemd < 232 has no $SERVICE_RESULT: degrade to the old rule ──
            StopPostCase {
                scenario: "legacy systemd (<232), no $SERVICE_RESULT, clean exit 0",
                service_result: None,
                exit_code: None,
                exit_status: Some("0"),
                expect_update: false,
            },
            StopPostCase {
                scenario: "legacy systemd (<232), no $SERVICE_RESULT, panic",
                service_result: None,
                exit_code: None,
                exit_status: Some("101"),
                expect_update: true,
            },
            StopPostCase {
                // The #5227 case as an OLD systemd would report it: no
                // $SERVICE_RESULT means the guard cannot fire, so the stop is
                // still (wrongly) counted. Pinned to keep the degradation
                // honest rather than implying <232 is covered.
                scenario: "legacy systemd (<232), no $SERVICE_RESULT, killed by SIGTERM",
                service_result: None,
                exit_code: None,
                exit_status: Some("TERM"),
                expect_update: true,
            },
        ];

        for unit_kind in ["user", "system"] {
            let tmp = tempfile::tempdir().unwrap();
            let bin = write_fake_binary(tmp.path());
            let log_dir = tmp.path().join("logs");

            let unit = match unit_kind {
                "user" => generate_user_service_file(&bin, &log_dir),
                _ => generate_system_service_file(&bin, &log_dir, "testuser", tmp.path()),
            };
            let script = exec_stop_post_script(&unit);

            for case in &cases {
                let (ran, forwarded) = run_hook(&script, tmp.path(), case);
                assert_eq!(
                    ran,
                    case.expect_update,
                    "{unit_kind} unit, scenario {:?} (SERVICE_RESULT={:?} EXIT_CODE={:?} \
                     EXIT_STATUS={:?}): expected `freenet update` to {}, but it {}. \
                     Skipping a genuine fault silently disarms the #4073 crash-loop rollback.",
                    case.scenario,
                    case.service_result,
                    case.exit_code,
                    case.exit_status,
                    if case.expect_update {
                        "run"
                    } else {
                        "be skipped"
                    },
                    if ran { "ran" } else { "was skipped" },
                );
                if ran {
                    // When systemd identified no main process it sets no
                    // $EXIT_STATUS, and the hook forwards an empty string;
                    // `rollback::post_stop_status_from_env` maps that to None.
                    assert_eq!(
                        forwarded,
                        case.exit_status.unwrap_or(""),
                        "{unit_kind} unit, scenario {:?}: the hook must forward the node's \
                         stop status to `freenet update` so #4073 can classify it",
                        case.scenario
                    );
                }
            }
        }
    }

    #[test]
    fn validate_service_username_rejects_unsafe_names_and_accepts_valid_accounts() {
        for valid in ["freenet", "svc_node", "alice.smith", "svc-1", "svc$"] {
            assert!(
                super::validate_service_username(valid).is_ok(),
                "{valid:?} should be accepted"
            );
        }
        for invalid in [
            "",
            "root",
            ".",
            "..",
            "--",
            "-s",
            "alice:root",
            "a/b",
            "a\\b",
            "alice\nExecStart=/bin/sh",
            "alice bob",
        ] {
            assert!(
                super::validate_service_username(invalid).is_err(),
                "{invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn parse_passwd_entry_requires_exact_username_match() {
        let freenet_line = "freenet:x:1001:1002:Freenet:/home/freenet:/bin/sh\n";
        assert_eq!(
            super::parse_passwd_entry(freenet_line, "freenet"),
            Some((1001, 1002, std::path::PathBuf::from("/home/freenet")))
        );
        // Must reject numeric UID alias or option-injection mismatches against root.
        let root_line = "root:x:0:0:root:/root:/bin/bash\n";
        assert_eq!(super::parse_passwd_entry(root_line, "--"), None);
        assert_eq!(super::parse_passwd_entry(root_line, "0"), None);
        assert_eq!(
            super::parse_passwd_entry("malformed:line", "malformed"),
            None
        );
        assert_eq!(
            super::parse_passwd_entry("freenet:x:notnum:1002::/home/freenet:/bin/sh", "freenet"),
            None
        );
    }

    #[test]
    fn ensure_system_log_dir_creates_and_chowns_parent_dirs_under_tight_umask() {
        use std::os::unix::fs::PermissionsExt;

        let _umask = crate::tests::ScopedUmask::new(0o077);
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        let euid = unsafe { libc::geteuid() };

        let mut chowned: Vec<(std::path::PathBuf, bool)> = Vec::new();
        let log_dir = super::ensure_system_log_dir_with(
            home,
            euid.wrapping_add(1),
            euid,
            |_fd, path, recursive| {
                chowned.push((path.to_path_buf(), recursive));
                Ok(())
            },
        )
        .expect("ensure_system_log_dir_with should succeed");

        // Reject '/' as a service user home directory up front.
        assert!(
            super::ensure_system_log_dir_with(
                Path::new("/"),
                euid.wrapping_add(1),
                euid,
                |_, _, _| Ok(()),
            )
            .is_err(),
            "root filesystem '/' must be rejected as a service user home directory"
        );

        let local_dir = home.join(".local");
        let state_dir = local_dir.join("state");
        assert_eq!(log_dir, state_dir.join("freenet"));

        assert_eq!(
            chowned,
            vec![
                (local_dir.clone(), false),
                (state_dir.clone(), false),
                (log_dir.clone(), true),
            ]
        );

        let local_mode = std::fs::metadata(&local_dir).unwrap().permissions().mode() & 0o777;
        let state_mode = std::fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777;
        let log_mode = std::fs::metadata(&log_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(local_mode, super::XDG_PARENT_DIR_MODE);
        assert_eq!(state_mode, super::XDG_PARENT_DIR_MODE);
        assert_eq!(log_mode, super::LOG_DIR_MODE);
    }

    #[test]
    fn ensure_system_log_dir_creates_missing_home_and_ancestors_under_tight_umask() {
        use std::os::unix::fs::PermissionsExt;

        let _umask = crate::tests::ScopedUmask::new(0o077);
        let tmp = tempfile::tempdir().unwrap();
        let missing_ancestor = tmp.path().join("srv");
        let home = missing_ancestor.join("freenet-home");
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        let euid = unsafe { libc::geteuid() };

        let mut chowned: Vec<(std::path::PathBuf, bool)> = Vec::new();
        let log_dir = super::ensure_system_log_dir_with(&home, 0, euid, |_fd, path, recursive| {
            chowned.push((path.to_path_buf(), recursive));
            Ok(())
        })
        .expect("missing home and ancestor should be created cleanly");

        // Missing ancestor must be 0o755 (traversable) and NOT chowned to the user;
        // home_dir itself must be 0o755 and chowned non-recursively.
        assert_eq!(
            std::fs::metadata(&missing_ancestor)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            super::XDG_PARENT_DIR_MODE
        );
        assert_eq!(
            std::fs::metadata(&home).unwrap().permissions().mode() & 0o777,
            super::XDG_PARENT_DIR_MODE
        );
        assert_eq!(
            chowned,
            vec![
                (home.clone(), false),
                (home.join(".local"), false),
                (home.join(".local/state"), false),
                (log_dir, true),
            ]
        );
    }

    #[test]
    fn ensure_system_log_dir_repairs_root_owned_dirs_and_leaves_user_owned_alone() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home-user");
        let local_dir = home.join(".local");
        let state_dir = local_dir.join("state");
        let log_dir = state_dir.join("freenet");
        std::fs::create_dir_all(&log_dir).unwrap();
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&local_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        let current_uid = std::fs::metadata(&local_dir).unwrap().uid();

        // Case 1: existing dirs owned by the service user (uid != repair_uid)
        // must keep their modes and must NOT chown home, .local, or state.
        let mut user_owned_chowned = Vec::new();
        super::ensure_system_log_dir_with(
            &home,
            current_uid.wrapping_add(1),
            current_uid,
            |_fd, path, recursive| {
                user_owned_chowned.push((path.to_path_buf(), recursive));
                Ok(())
            },
        )
        .expect("user-owned dirs should succeed");
        assert_eq!(
            user_owned_chowned,
            vec![(log_dir.clone(), true)],
            "must not chown already user-owned home/parent directories"
        );
        assert_eq!(
            std::fs::metadata(&home).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&local_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&log_dir).unwrap().permissions().mode() & 0o777,
            0o755,
            "must preserve custom mode on already user-owned log_dir"
        );

        // Case 2: existing dirs owned by root (simulated via repair_uid == current_uid)
        // from a prior buggy install must be repaired to 0o755 (home/.local/state)
        // and 0o700 (freenet).
        let mut repaired_chowned = Vec::new();
        super::ensure_system_log_dir_with(
            &home,
            current_uid,
            current_uid,
            |_fd, path, recursive| {
                repaired_chowned.push((path.to_path_buf(), recursive));
                Ok(())
            },
        )
        .expect("root-owned dirs should be repaired");
        assert_eq!(
            repaired_chowned,
            vec![
                (home.clone(), false),
                (local_dir.clone(), false),
                (state_dir.clone(), false),
                (log_dir.clone(), true),
            ]
        );
        assert_eq!(
            std::fs::metadata(&home).unwrap().permissions().mode() & 0o777,
            super::XDG_PARENT_DIR_MODE
        );
        assert_eq!(
            std::fs::metadata(&local_dir).unwrap().permissions().mode() & 0o777,
            super::XDG_PARENT_DIR_MODE
        );
        assert_eq!(
            std::fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777,
            super::XDG_PARENT_DIR_MODE
        );
        assert_eq!(
            std::fs::metadata(&log_dir).unwrap().permissions().mode() & 0o777,
            super::LOG_DIR_MODE,
            "root-owned leaf log_dir must be tightened to 0o700 on repair"
        );
    }

    #[test]
    fn ensure_system_log_dir_rejects_symlinks_and_non_dirs_at_every_component() {
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        let euid = unsafe { libc::geteuid() };

        // 1. Symlink at `.local`, `.local/state`, and `.local/state/freenet`.
        for symlink_rel in [".local", ".local/state", ".local/state/freenet"] {
            let tmp = tempfile::tempdir().unwrap();
            let home = tmp.path().join("home");
            let outside = tmp.path().join("outside");
            std::fs::create_dir_all(&home).unwrap();
            std::fs::create_dir_all(&outside).unwrap();
            let target_path = home.join(symlink_rel);
            if let Some(parent) = target_path.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::os::unix::fs::symlink(&outside, &target_path).unwrap();

            let mut called = Vec::new();
            let err = super::ensure_system_log_dir_with(
                &home,
                euid.wrapping_add(1),
                euid,
                |_fd, path, recursive| {
                    called.push((path.to_path_buf(), recursive));
                    Ok(())
                },
            )
            .expect_err("symlink component must be rejected");
            assert!(
                err.to_string().contains("symlink"),
                "unexpected error for {symlink_rel}: {err:#}"
            );
            assert!(
                called.is_empty(),
                "chown must not run when {symlink_rel} is a symlink, got {called:?}"
            );
        }

        // 2. Regular file at `.local` and at `home_dir`.
        let tmp = tempfile::tempdir().unwrap();
        let file_home = tmp.path().join("not-a-dir");
        std::fs::write(&file_home, b"x").unwrap();
        assert!(
            super::ensure_system_log_dir_with(&file_home, 0, euid, |_, _, _| Ok(())).is_err(),
            "regular file home_dir must be rejected"
        );

        let home2 = tmp.path().join("home2");
        std::fs::create_dir_all(&home2).unwrap();
        std::fs::write(home2.join(".local"), b"x").unwrap();
        assert!(
            super::ensure_system_log_dir_with(&home2, 0, euid, |_, _, _| Ok(())).is_err(),
            "regular file .local must be rejected"
        );

        // 3. Dangling symlink at `home_dir` produces a clear error; valid symlinked
        // `home_dir` (e.g. Silverblue `/home/user -> /var/home/user`) succeeds.
        let dangling_home = tmp.path().join("dangling-home");
        std::os::unix::fs::symlink(tmp.path().join("does-not-exist"), &dangling_home).unwrap();
        let err = super::ensure_system_log_dir_with(&dangling_home, 0, euid, |_, _, _| Ok(()))
            .expect_err("dangling symlink home_dir must fail");
        assert!(
            err.to_string().contains("dangling symlink"),
            "unexpected error: {err:#}"
        );

        let real_home = tmp.path().join("var-home");
        std::fs::create_dir_all(&real_home).unwrap();
        let linked_home = tmp.path().join("linked-home");
        std::os::unix::fs::symlink(&real_home, &linked_home).unwrap();
        let log_dir = super::ensure_system_log_dir_with(&linked_home, 0, euid, |_, _, _| Ok(()))
            .expect("valid symlinked home_dir must succeed");
        assert!(log_dir.is_dir());
        // Trailing-slash symlink home_dir pointing at a 0o700 "root-owned"
        // target must NOT repair or chown the symlink target.
        use std::os::unix::fs::PermissionsExt;
        let secret_target = tmp.path().join("secret-root-dir");
        std::fs::create_dir_all(&secret_target).unwrap();
        std::fs::set_permissions(&secret_target, std::fs::Permissions::from_mode(0o700)).unwrap();
        let slash_link = tmp.path().join("slash-home");
        std::os::unix::fs::symlink(&secret_target, &slash_link).unwrap();
        let mut slash_with_trailing = slash_link.into_os_string();
        slash_with_trailing.push("/");
        let slash_path = std::path::PathBuf::from(slash_with_trailing);
        let mut slash_chowned = Vec::new();
        super::ensure_system_log_dir_with(&slash_path, euid, euid, |_fd, path, recursive| {
            slash_chowned.push((path.to_path_buf(), recursive));
            Ok(())
        })
        .expect("valid symlinked home_dir with trailing slash should open");
        assert_eq!(
            std::fs::metadata(&secret_target)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700,
            "symlinked home_dir target must never be chmodded even with a trailing slash"
        );
        assert!(
            !slash_chowned
                .iter()
                .any(|(p, _)| p == &secret_target || p == &slash_path),
            "symlinked home_dir must never be chowned: {slash_chowned:?}"
        );
    }

    #[test]
    fn fchown_dir_tree_skips_symlinks_and_hardlinks_without_looping_or_escalating() {
        use std::os::unix::fs::MetadataExt;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("log-dir");
        let sub = root.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        let regular = sub.join("freenet.log");
        std::fs::write(&regular, b"log").unwrap();
        let hard_src = tmp.path().join("outside-file");
        std::fs::write(&hard_src, b"shared").unwrap();
        std::fs::hard_link(&hard_src, root.join("hardlinked.log")).unwrap();
        // Symlink to a root-owned file and a symlink back to parent directory:
        // following either would attempt to chown outside `root` or loop.
        std::os::unix::fs::symlink("/etc/passwd", root.join("passwd-link")).unwrap();
        std::os::unix::fs::symlink("..", sub.join("loop-link")).unwrap();

        let meta = std::fs::metadata(&root).unwrap();
        let root_cstr = super::osstr_to_cstring(root.as_os_str()).unwrap();
        let root_fd = super::open_dir_at_raw(libc::AT_FDCWD, &root_cstr, true).unwrap();

        // Use a distinct target uid so the repair predicate actually fires on
        // eligible entries, proving regular files and subdirs ARE chowned while
        // symlinks and hardlinks (`st_nlink > 1`) are skipped.
        let target_uid = meta.uid().wrapping_add(1);
        let target_gid = meta.gid().wrapping_add(1);
        let mut chowned: Vec<String> = Vec::new();
        super::fchown_dir_tree_with(
            &root_fd,
            target_uid,
            target_gid,
            meta.uid(),
            true,
            |_fd, label, u, g| {
                assert_eq!((u, g), (target_uid, target_gid));
                chowned.push(label.to_string());
                Ok(())
            },
        )
        .expect("fd-relative recursive walk must skip symlinks and hardlinks cleanly");
        chowned.sort();
        assert_eq!(
            chowned,
            vec!["<root>", "freenet.log", "sub"],
            "must chown only root, subdirs, and single-link regular files (never symlinks or hardlinks)"
        );
    }

    #[test]
    fn write_system_service_files_sets_world_readable_mode_and_refuses_symlinks() {
        use std::os::unix::fs::PermissionsExt;

        let _umask = crate::tests::ScopedUmask::new(0o077);
        let tmp = tempfile::tempdir().unwrap();
        let service_path = tmp.path().join("freenet.service");
        let hash_path = service_path.with_extension("service.hash");
        let content = "[Unit]\nDescription=Freenet\n";
        let hash = super::super::super::update::wrapper_content_hash(content);

        // Fresh write under umask(0o077) must land at 0o644, not 0o600.
        super::write_system_service_files(&service_path, content, &hash_path, &hash)
            .expect("write_system_service_files should succeed");
        let service_mode = std::fs::metadata(&service_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        let hash_mode = std::fs::metadata(&hash_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(service_mode, super::SYSTEM_UNIT_FILE_MODE);
        assert_eq!(hash_mode, super::SYSTEM_UNIT_FILE_MODE);

        // Overwriting pre-existing 0o600 files (from an older buggy install)
        // must also upgrade both files to 0o644.
        std::fs::set_permissions(&service_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(&hash_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        super::write_system_service_files(&service_path, content, &hash_path, &hash)
            .expect("re-writing system service files should succeed");
        assert_eq!(
            std::fs::metadata(&service_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            super::SYSTEM_UNIT_FILE_MODE
        );
        assert_eq!(
            std::fs::metadata(&hash_path).unwrap().permissions().mode() & 0o777,
            super::SYSTEM_UNIT_FILE_MODE
        );

        // Masked unit symlink (e.g. `/etc/systemd/system/freenet.service -> /dev/null`)
        // must be refused without touching the target's content or permissions.
        let target = tmp.path().join("fake-dev-null");
        std::fs::write(&target, b"original").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o666)).unwrap();
        let masked_service = tmp.path().join("masked.service");
        let masked_hash = masked_service.with_extension("service.hash");
        std::os::unix::fs::symlink(&target, &masked_service).unwrap();
        let err = super::write_system_service_files(&masked_service, content, &masked_hash, &hash)
            .expect_err("masked symlink unit must be refused");
        assert!(
            format!("{err:#}").contains("symlink"),
            "unexpected error: {err:#}"
        );
        assert_eq!(std::fs::read(&target).unwrap(), b"original");
        assert_eq!(
            std::fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o666,
            "masked symlink target mode must not be altered"
        );
    }
}
