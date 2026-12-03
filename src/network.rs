//! Native network restriction hooks.

#[cfg(target_os = "linux")]
use std::collections::BTreeMap;
#[cfg(target_os = "linux")]
use std::io;
#[cfg(target_os = "linux")]
use std::os::unix::process::CommandExt;
#[cfg(target_os = "linux")]
use tokio::process::Command;

#[cfg(target_os = "linux")]
pub(crate) fn prepare_command(command: &mut Command, mode: crate::NetworkMode) -> io::Result<()> {
    match mode {
        crate::NetworkMode::Host => return Ok(()),
        crate::NetworkMode::Loopback => {
            // The namespace (see prepare_namespace) holds only loopback; an
            // inherited host socket is the one way around it.
            unsafe {
                command.as_std_mut().pre_exec(|| {
                    for fd in 3..1024 {
                        // SAFETY: closing an unowned descriptor in the child is
                        // the purpose of this hook; EBADF is harmless.
                        libc::close(fd);
                    }
                    Ok(())
                });
            }
            return Ok(());
        }
        crate::NetworkMode::Disabled => {}
    }

    let filter = build_filter()?;
    unsafe {
        command.as_std_mut().pre_exec(move || {
            // Only the standard streams are intentionally inherited by the
            // supervisor. Closing the rest prevents an already-open IP socket
            // from bypassing the socket(2) filter.
            for fd in 3..1024 {
                // SAFETY: closing an unowned descriptor in the child is exactly
                // the purpose of this pre-exec hook; EBADF is harmless.
                libc::close(fd);
            }
            // Seccomp filters require no_new_privs for an unprivileged process.
            // SAFETY: this only makes privilege escalation harder for the child.
            let result = libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0);
            if result != 0 {
                return Err(io::Error::last_os_error());
            }
            seccompiler::apply_filter(&filter)
                .map_err(|error| io::Error::other(format!("install network filter: {error}")))
        });
    }
    Ok(())
}

/// Put a `Loopback` child in network and user namespaces of its own before
/// it runs. The new network namespace has only a loopback interface, brought
/// up here, so the child can listen and connect on 127.0.0.1 and ::1 while
/// no other host exists for it: a server bound to 0.0.0.0 is still reachable
/// from this namespace only. The user namespace maps the caller's own uid and
/// gid, so files keep their owner, and lets an unprivileged caller create the
/// network namespace; the child keeps no capabilities after `exec`. This hook
/// must run before Landlock, which would refuse the /proc writes, and after
/// the cgroup placement. A host that forbids user namespaces refuses the
/// command instead of running it with more network than it asked for.
#[cfg(target_os = "linux")]
pub(crate) fn prepare_namespace(command: &mut Command, mode: crate::NetworkMode) {
    if mode != crate::NetworkMode::Loopback {
        return;
    }
    // SAFETY: getuid and getgid cannot fail.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    // Built before fork: the child must not allocate.
    let uid_map = format!("{uid} {uid} 1\n").into_bytes();
    let gid_map = format!("{gid} {gid} 1\n").into_bytes();
    unsafe {
        command
            .as_std_mut()
            .pre_exec(move || enter_loopback_namespace(&uid_map, &gid_map));
    }
}

#[cfg(target_os = "linux")]
fn enter_loopback_namespace(uid_map: &[u8], gid_map: &[u8]) -> io::Result<()> {
    // Only async-signal-safe calls: this runs in a forked child. An error
    // carries just its errno back to the parent (std drops anything else),
    // so callers learn why through loopback_namespace_available instead.
    // SAFETY: unshare affects only this (single-threaded, forked) child.
    if unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNET) } == 0 {
        write_proc(b"/proc/self/setgroups\0", b"deny")?;
        write_proc(b"/proc/self/uid_map\0", uid_map)?;
        write_proc(b"/proc/self/gid_map\0", gid_map)?;
    } else if unsafe { libc::unshare(libc::CLONE_NEWNET) } != 0 {
        // A privileged caller (root in a container that forbids nested user
        // namespaces) can still create the network namespace directly.
        return Err(io::Error::last_os_error());
    }
    bring_up_loopback()
}

/// Whether this host lets a child enter a loopback-only namespace: user
/// namespaces may be turned off or stripped of capabilities (Ubuntu's
/// `kernel.apparmor_restrict_unprivileged_userns`, container seccomp
/// profiles). Probed once in a forked child and cached; the error is its
/// errno.
#[cfg(target_os = "linux")]
pub(crate) fn loopback_namespace_available() -> Result<(), i32> {
    static PROBE: std::sync::OnceLock<Result<(), i32>> = std::sync::OnceLock::new();
    *PROBE.get_or_init(probe_loopback_namespace)
}

#[cfg(target_os = "linux")]
fn probe_loopback_namespace() -> Result<(), i32> {
    // SAFETY: getuid and getgid cannot fail.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    let uid_map = format!("{uid} {uid} 1\n").into_bytes();
    let gid_map = format!("{gid} {gid} 1\n").into_bytes();
    // SAFETY: the child makes only async-signal-safe calls, then _exit.
    unsafe {
        let pid = libc::fork();
        if pid < 0 {
            return Err(io::Error::last_os_error().raw_os_error().unwrap_or(0));
        }
        if pid == 0 {
            let code = match enter_loopback_namespace(&uid_map, &gid_map) {
                Ok(()) => 0,
                Err(error) => error.raw_os_error().unwrap_or(255).clamp(1, 255),
            };
            libc::_exit(code);
        }
        let mut status = 0;
        while libc::waitpid(pid, &mut status, 0) < 0 {
            if io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                return Err(io::Error::last_os_error().raw_os_error().unwrap_or(0));
            }
        }
        if libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0 {
            Ok(())
        } else if libc::WIFEXITED(status) {
            Err(libc::WEXITSTATUS(status))
        } else {
            Err(0)
        }
    }
}

#[cfg(target_os = "linux")]
fn write_proc(path: &[u8], bytes: &[u8]) -> io::Result<()> {
    // SAFETY: path is NUL-terminated; the descriptor is closed on every path.
    unsafe {
        let fd = libc::open(path.as_ptr().cast(), libc::O_WRONLY | libc::O_CLOEXEC);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let written = libc::write(fd, bytes.as_ptr().cast(), bytes.len());
        let error = io::Error::last_os_error();
        libc::close(fd);
        if written != bytes.len() as isize {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn bring_up_loopback() -> io::Result<()> {
    // SAFETY: a zeroed ifreq is valid; the socket is closed on every path.
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut request: libc::ifreq = std::mem::zeroed();
        request.ifr_name[0] = b'l' as libc::c_char;
        request.ifr_name[1] = b'o' as libc::c_char;
        let mut result = libc::ioctl(fd, libc::SIOCGIFFLAGS as _, &mut request);
        if result == 0 {
            request.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short;
            result = libc::ioctl(fd, libc::SIOCSIFFLAGS as _, &request);
        }
        let error = io::Error::last_os_error();
        libc::close(fd);
        if result != 0 {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn prepare_namespace(_command: &mut tokio::process::Command, _mode: crate::NetworkMode) {
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn prepare_command(
    _command: &mut tokio::process::Command,
    _mode: crate::NetworkMode,
) -> std::io::Result<()> {
    Ok(())
}

#[cfg(target_os = "linux")]
fn build_filter() -> io::Result<seccompiler::BpfProgram> {
    use seccompiler::{
        SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
        SeccompRule, TargetArch,
    };

    // AF_UNIX is the only family needed for local IPC. Deny every other
    // family so newly-added Linux families cannot silently bypass the policy.
    let non_local_family = SeccompRule::new(vec![SeccompCondition::new(
        0,
        SeccompCmpArgLen::Dword,
        SeccompCmpOp::Ne,
        libc::AF_UNIX as u64,
    )
    .map_err(|error| io::Error::other(error.to_string()))?])
    .map_err(|error| io::Error::other(error.to_string()))?;
    #[allow(clippy::unnecessary_cast)]
    let socket_syscall = libc::SYS_socket as i64;
    #[allow(clippy::unnecessary_cast)]
    let socketpair_syscall = libc::SYS_socketpair as i64;
    let rules = BTreeMap::from([
        (socket_syscall, vec![non_local_family.clone()]),
        (socketpair_syscall, vec![non_local_family]),
    ]);
    let arch: TargetArch = std::env::consts::ARCH
        .try_into()
        .map_err(|error| io::Error::other(format!("{error:?}")))?;
    SeccompFilter::new(
        rules,
        SeccompAction::Allow,
        SeccompAction::Errno(libc::EPERM as u32),
        arch,
    )
    .map_err(|error| io::Error::other(error.to_string()))?
    .try_into()
    .map_err(|error: seccompiler::BackendError| io::Error::other(error.to_string()))
}
