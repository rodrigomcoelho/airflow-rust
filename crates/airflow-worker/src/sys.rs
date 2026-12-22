//! Thin POSIX helpers (the workspace keeps `unsafe` denied elsewhere).

#[allow(unsafe_code)]
pub fn killpg(pgid: u32, signal: i32) -> std::io::Result<()> {
    let rc = unsafe { libc::killpg(pgid as i32, signal) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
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
