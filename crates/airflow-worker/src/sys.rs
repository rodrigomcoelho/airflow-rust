//! Thin POSIX helpers (the workspace keeps `unsafe` denied elsewhere).

#![allow(unsafe_code)]

use std::io;
use std::mem::size_of;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::Duration;

pub fn effective_uid() -> u32 {
    unsafe { libc::geteuid() as u32 }
}

pub fn kill(pid: u32, signal: i32) -> io::Result<()> {
    let rc = unsafe { libc::kill(pid as libc::pid_t, signal) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn killpg(pgid: u32, signal: i32) -> io::Result<()> {
    let rc = unsafe { libc::killpg(pgid as i32, signal) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn signal_name(signal: i32) -> &'static str {
    match signal {
        libc::SIGINT => "SIGINT",
        libc::SIGTERM => "SIGTERM",
        libc::SIGKILL => "SIGKILL",
        libc::SIGSEGV => "SIGSEGV",
        libc::SIGABRT => "SIGABRT",
        libc::SIGHUP => "SIGHUP",
        libc::SIGQUIT => "SIGQUIT",
        libc::SIGBUS => "SIGBUS",
        libc::SIGALRM => "SIGALRM",
        other => {
            let _ = other;
            "UNKNOWN"
        }
    }
}

/// Prevent same-UID processes from reading `/proc/<pid>/mem` (Linux `PR_SET_DUMPABLE=0`).
pub fn make_process_nondumpable() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let rc = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Adopt orphaned grandchildren (task children whose zygote died) so waitpid can reap them.
pub fn make_child_subreaper() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let rc = unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

pub enum WaitResult {
    Exited(i32),
    Running,
    NotChild,
}

pub fn waitpid_nohang(pid: u32) -> WaitResult {
    let mut status = 0;
    loop {
        let rc = unsafe { libc::waitpid(pid as libc::pid_t, &mut status, libc::WNOHANG) };
        if rc > 0 {
            return WaitResult::Exited(decode_wait_status(status));
        }
        if rc == 0 {
            return WaitResult::Running;
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return if err.raw_os_error() == Some(libc::ECHILD) {
            WaitResult::NotChild
        } else {
            WaitResult::Running
        };
    }
}

pub enum AnyChild {
    Exited(u32, i32),
    NoChildren,
}

/// `waitpid(-1, 0)` for the process-wide child reaper thread.
pub fn waitpid_any() -> AnyChild {
    let mut status = 0;
    loop {
        let rc = unsafe { libc::waitpid(-1, &mut status, 0) };
        if rc > 0 {
            return AnyChild::Exited(rc as u32, decode_wait_status(status));
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if err.raw_os_error() == Some(libc::ECHILD) {
            return AnyChild::NoChildren;
        }
        return AnyChild::NoChildren;
    }
}

pub fn decode_wait_status(status: i32) -> i32 {
    if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else if libc::WIFSIGNALED(status) {
        -libc::WTERMSIG(status)
    } else {
        1
    }
}

/// Linux pidfd (opened right after a fork reply); None on other platforms or if the pid is gone.
pub fn pidfd_open(pid: u32) -> Option<OwnedFd> {
    #[cfg(target_os = "linux")]
    {
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
        if fd >= 0 {
            return Some(unsafe { OwnedFd::from_raw_fd(fd as RawFd) });
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        None
    }
}

/// Block until the pidfd is readable (process exited) or the timeout expires.
pub fn wait_pidfd(pidfd: &OwnedFd, timeout: Duration) -> bool {
    let mut pfd = libc::pollfd {
        fd: pidfd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let millis = timeout.as_millis().min(i32::MAX as u128) as i32;
    loop {
        let rc = unsafe { libc::poll(&mut pfd, 1, millis) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return false;
        }
        if rc == 0 {
            return false;
        }
        return (pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0;
    }
}

pub fn pid_alive(pid: u32) -> bool {
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// A narrow local IPv4 address for host-harness TCP task channels (docker0/br-* on Linux).
pub fn docker_bridge_ipv4() -> Option<std::net::Ipv4Addr> {
    #[cfg(target_os = "linux")]
    {
        let mut ifap: *mut libc::ifaddrs = std::ptr::null_mut();
        if unsafe { libc::getifaddrs(&mut ifap) } != 0 {
            return None;
        }
        let mut compose_bridge = None;
        let mut docker_bridge = None;
        let mut fallback = None;
        let mut cursor = ifap;
        while !cursor.is_null() {
            let ifa = unsafe { &*cursor };
            if !ifa.ifa_addr.is_null()
                && (unsafe { (*ifa.ifa_addr).sa_family } as i32) == libc::AF_INET
            {
                let name = if ifa.ifa_name.is_null() {
                    String::new()
                } else {
                    unsafe { std::ffi::CStr::from_ptr(ifa.ifa_name) }
                        .to_string_lossy()
                        .into_owned()
                };
                let sockaddr = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in) };
                let ip = std::net::Ipv4Addr::from(sockaddr.sin_addr.s_addr.to_ne_bytes());
                if name.starts_with("br-") {
                    compose_bridge = Some(ip);
                    break;
                }
                if name == "docker0" {
                    docker_bridge = Some(ip);
                }
                let octets = ip.octets();
                if fallback.is_none()
                    && !ip.is_loopback()
                    && octets[0] == 172
                    && (16..32).contains(&octets[1])
                {
                    fallback = Some(ip);
                }
            }
            cursor = ifa.ifa_next;
        }
        unsafe { libc::freeifaddrs(ifap) };
        compose_bridge.or(docker_bridge).or(fallback)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Move the protocol pipes out of the process's stdin/stdout: duplicate them to private
/// close-on-exec descriptors, then point stdout at stderr and stdin at /dev/null. Logs, the
/// Python child and user code keep fd 0/1 and can neither break nor forge a protocol line.
pub fn private_protocol_pipes() -> io::Result<(OwnedFd, OwnedFd)> {
    unsafe {
        let input = libc::fcntl(libc::STDIN_FILENO, libc::F_DUPFD_CLOEXEC, 3);
        if input < 0 {
            return Err(io::Error::last_os_error());
        }
        let output = libc::fcntl(libc::STDOUT_FILENO, libc::F_DUPFD_CLOEXEC, 3);
        if output < 0 {
            return Err(io::Error::last_os_error());
        }
        if libc::dup2(libc::STDERR_FILENO, libc::STDOUT_FILENO) < 0 {
            return Err(io::Error::last_os_error());
        }
        let devnull = libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY);
        if devnull < 0 {
            return Err(io::Error::last_os_error());
        }
        let rc = libc::dup2(devnull, libc::STDIN_FILENO);
        libc::close(devnull);
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((OwnedFd::from_raw_fd(input), OwnedFd::from_raw_fd(output)))
    }
}

pub fn unix_socketpair() -> io::Result<(UnixStream, UnixStream)> {
    let mut fds = [0 as libc::c_int; 2];
    let rc = unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    for fd in fds {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags >= 0 {
            unsafe {
                libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
        }
    }
    let first = unsafe { UnixStream::from_raw_fd(fds[0]) };
    let second = unsafe { UnixStream::from_raw_fd(fds[1]) };
    Ok((first, second))
}

/// Send `data` over a Unix stream and attach `fd` with SCM_RIGHTS to its first byte.
pub fn unix_send_fd(stream: &UnixStream, data: &[u8], fd: RawFd) -> io::Result<()> {
    if data.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cannot send an empty frame with a file descriptor",
        ));
    }
    let mut iov = libc::iovec {
        iov_base: data.as_ptr() as *mut libc::c_void,
        iov_len: data.len(),
    };
    let cmsg_space = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) as usize };
    let mut cmsg_buf = vec![0u8; cmsg_space];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr() as *mut libc::c_void;
    msg.msg_controllen = cmsg_space as _;
    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        if cmsg.is_null() {
            return Err(io::Error::other("no control message header"));
        }
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as _;
        std::ptr::copy_nonoverlapping(
            &fd as *const RawFd as *const u8,
            libc::CMSG_DATA(cmsg),
            size_of::<RawFd>(),
        );
    }
    let socket_fd = stream.as_raw_fd();
    let mut sent = 0usize;
    let first = loop {
        let rc = unsafe { libc::sendmsg(socket_fd, &msg, 0) };
        if rc >= 0 {
            break rc as usize;
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    };
    sent += first.min(data.len());
    while sent < data.len() {
        let rc = unsafe {
            libc::send(
                socket_fd,
                data.as_ptr().add(sent) as *const libc::c_void,
                data.len() - sent,
                0,
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero));
        }
        sent += rc as usize;
    }
    Ok(())
}

/// The pid at the other end of an accepted Unix socket (`SO_PEERCRED` on Linux, `LOCAL_PEERPID`
/// on macOS).
pub fn unix_peer_pid(stream: &UnixStream) -> io::Result<u32> {
    let raw = stream.as_raw_fd();
    #[cfg(target_os = "linux")]
    {
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                raw,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                &mut cred as *mut libc::ucred as *mut libc::c_void,
                &mut len,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        if cred.pid <= 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "socket peer has no pid",
            ));
        }
        Ok(cred.pid as u32)
    }
    #[cfg(target_os = "macos")]
    {
        const SOL_LOCAL: libc::c_int = 0;
        const LOCAL_PEERPID: libc::c_int = 0x002;
        let mut pid: libc::c_int = 0;
        let mut len = size_of::<libc::c_int>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                raw,
                SOL_LOCAL,
                LOCAL_PEERPID,
                &mut pid as *mut libc::c_int as *mut libc::c_void,
                &mut len,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        if pid <= 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "socket peer has no pid",
            ));
        }
        Ok(pid as u32)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = raw;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "peer pid lookup is not supported on this platform",
        ))
    }
}

static SIGNAL_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

/// Set by the first SIGINT of the local executor: stop taking work, let running tasks end.
static LOCAL_END: AtomicBool = AtomicBool::new(false);

extern "C" fn local_sigint_handler(_signal: libc::c_int) {
    if LOCAL_END.swap(true, Ordering::SeqCst) {
        // Second signal: force stop, like `LocalExecutor.terminate`. The task children share
        // this process group and receive the same signal; this process dies now.
        unsafe {
            libc::signal(libc::SIGINT, libc::SIG_DFL);
            libc::raise(libc::SIGINT);
        }
    }
}

/// First SIGINT: running tasks finish (`LocalExecutor.end`); second: die (`terminate`).
/// Installed after the zygote started, so task children keep their own SIGINT handling.
pub fn install_local_sigint() -> io::Result<()> {
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = local_sigint_handler as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut action.sa_mask);
        action.sa_flags = libc::SA_RESTART;
        if libc::sigaction(libc::SIGINT, &action, std::ptr::null_mut()) != 0 {
            return Err(io::Error::last_os_error());
        }
        if libc::sigaction(libc::SIGTERM, &action, std::ptr::null_mut()) != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Ask the kernel to deliver SIGTERM to this process if its parent dies (Linux only).
pub fn set_parent_death_signal() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    unsafe {
        if libc::prctl(
            libc::PR_SET_PDEATHSIG,
            libc::SIGTERM as libc::c_ulong,
            0,
            0,
            0,
        ) != 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Whether the first SIGINT asked the local executor to stop taking work.
pub fn local_end_requested() -> bool {
    LOCAL_END.load(Ordering::SeqCst)
}

extern "C" fn shutdown_signal_handler(signal: libc::c_int) {
    let fd = SIGNAL_WRITE_FD.load(Ordering::Relaxed);
    if fd >= 0 {
        let byte = signal as u8;
        unsafe {
            libc::write(fd, &byte as *const u8 as *const libc::c_void, 1);
        }
    }
}

/// Install SIGTERM/SIGINT/SIGQUIT handlers that write to a CLOEXEC self-pipe; returns its read
/// end. SIGQUIT is Celery's cold shutdown, SIGTERM/SIGINT start the warm one.
pub fn install_shutdown_signal_pipe() -> io::Result<OwnedFd> {
    let mut fds = [0 as libc::c_int; 2];
    let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    for fd in fds {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags >= 0 {
            unsafe {
                libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
        }
    }
    let read_end = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    SIGNAL_WRITE_FD.store(fds[1], Ordering::SeqCst);
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = shutdown_signal_handler as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut action.sa_mask);
        action.sa_flags = libc::SA_RESTART;
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGQUIT] {
            if libc::sigaction(signal, &action, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(read_end)
}

/// Spawn the local-executor supervisor process with a private pipe pair and a process group,
/// setting the parent-death signal on Linux so it cannot outlive this process.
pub fn spawn_local_supervisor(
    worker_bin: &str,
    parallelism: i64,
) -> std::io::Result<SpawnedLocalSupervisor> {
    let mut command = std::process::Command::new(worker_bin);
    command
        .arg("--local-executor")
        .arg("--slots")
        .arg(parallelism.to_string())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command.spawn()?;
    let pgid = child.id() as i32;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| std::io::Error::other("local executor supervisor has no stdin"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::other("local executor supervisor has no stdout"))?;
    Ok(SpawnedLocalSupervisor {
        pgid,
        stdin,
        stdout,
        child,
    })
}

#[derive(Debug)]
pub struct SpawnedLocalSupervisor {
    pub pgid: i32,
    pub stdin: std::process::ChildStdin,
    pub stdout: std::process::ChildStdout,
    pub child: std::process::Child,
}
