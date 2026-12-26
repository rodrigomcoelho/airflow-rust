//! `[core] hostname_callable`: the name the reference writes into job rows (`Job.hostname`),
//! Celery node names and kombu origins (`airflow/utils/net.py:29-60`, `get_hostname`).

use std::ffi::{CStr, CString};
use std::net::Ipv4Addr;
use std::sync::OnceLock;

/// `socket.gethostname()`: the kernel name, never the environment (`HOSTNAME` is only the last
/// resort when neither the proc file nor the binary is there).
fn hostname_short() -> String {
    for path in ["/proc/sys/kernel/hostname", "/etc/hostname"] {
        if let Ok(text) = std::fs::read_to_string(path) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    if let Some(name) = hostname_command(None) {
        return name;
    }
    std::env::var("HOSTNAME")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

fn hostname_command(flag: Option<&str>) -> Option<String> {
    let mut command = std::process::Command::new("hostname");
    if let Some(flag) = flag {
        command.arg(flag);
    }
    let output = command.output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim().to_string();
    (!trimmed.is_empty()).then_some(trimmed)
}

/// `socket.getaddrinfo(name, None, 0, SOCK_DGRAM, 0, AI_CANONNAME)`, first canonical name.
fn canonical_name(name: &str) -> Option<String> {
    let name = CString::new(name).ok()?;
    let mut hints: libc::addrinfo = unsafe { std::mem::zeroed() };
    hints.ai_family = libc::AF_UNSPEC;
    hints.ai_socktype = libc::SOCK_DGRAM;
    hints.ai_flags = libc::AI_CANONNAME;
    let mut result: *mut libc::addrinfo = std::ptr::null_mut();
    let status = unsafe { libc::getaddrinfo(name.as_ptr(), std::ptr::null(), &hints, &mut result) };
    if status != 0 {
        return None;
    }
    let mut found = None;
    let mut current = result;
    while !current.is_null() {
        let info = unsafe { &*current };
        if !info.ai_canonname.is_null() {
            let canon = unsafe { CStr::from_ptr(info.ai_canonname) }
                .to_string_lossy()
                .to_string();
            if !canon.is_empty() {
                found = Some(canon);
                break;
            }
        }
        current = info.ai_next;
    }
    unsafe { libc::freeaddrinfo(result) };
    found
}

/// `airflow.utils.net.getfqdn(name)`: the patched `socket.getfqdn`.
fn fqdn_of(name: &str) -> String {
    let mut name = name.trim().to_string();
    if name.is_empty() || name == "0.0.0.0" {
        name = hostname_short();
    }
    canonical_name(&name).unwrap_or(name)
}

/// `getfqdn()` is `@cache`d in the reference: a slow DNS lookup must cost once per process.
fn fqdn() -> &'static str {
    static FQDN: OnceLock<String> = OnceLock::new();
    FQDN.get_or_init(|| fqdn_of(""))
}

/// `get_host_ip_address()`: `socket.gethostbyname(getfqdn())`, the IPv4 of the name. It is
/// `gethostbyname`, not `getaddrinfo`: a name that only the latter resolves is no address here
/// either.
fn host_ip_address() -> Option<Ipv4Addr> {
    // Not in the libc crate's bindings, but the function socket.gethostbyname calls.
    unsafe extern "C" {
        fn gethostbyname(name: *const libc::c_char) -> *mut libc::hostent;
    }
    let name = CString::new(fqdn()).ok()?;
    let host = unsafe { gethostbyname(name.as_ptr()) };
    if host.is_null() {
        return None;
    }
    let host = unsafe { &*host };
    if host.h_addrtype != libc::AF_INET || host.h_length != 4 || host.h_addr_list.is_null() {
        return None;
    }
    let first = unsafe { *host.h_addr_list };
    if first.is_null() {
        return None;
    }
    let mut octets = [0u8; 4];
    unsafe { std::ptr::copy_nonoverlapping(first as *const u8, octets.as_mut_ptr(), 4) };
    Some(Ipv4Addr::from(octets))
}

/// `conf.getimport("core", "hostname_callable", fallback=getfqdn)()`: the configured callable's
/// value. A callable that is not one of the built-ins is user Python code, run once with the
/// Python of the process; when it cannot be loaded the daemon refuses to start, as 3.4.1 does.
pub fn get_hostname() -> Result<String, String> {
    match crate::get("core", "hostname_callable").as_deref() {
        None | Some("") | Some("airflow.utils.net.getfqdn") => Ok(fqdn().to_string()),
        Some("socket.gethostname") => Ok(hostname_short()),
        Some("airflow.utils.net.get_host_ip_address") => {
            host_ip_address().map(|ip| ip.to_string()).ok_or_else(|| {
                format!(
                    "socket.gaierror: the host name {:?} does not resolve to an address",
                    fqdn()
                )
            })
        }
        Some(path) => user_callable(path),
    }
}

fn unloadable(path: &str) -> String {
    format!(
        "The object could not be loaded. Please check \"hostname_callable\" key in \"core\" \
         section. Current value: \"{path}\"."
    )
}

/// The interpreter that would run the callable: the one the native process already uses for
/// its Python children.
fn python() -> String {
    for variable in [
        "RUST_TRIGGERER_PYTHON",
        "RUST_WORKER_PYTHON",
        "RUST_SCHEDULER_PYTHON",
    ] {
        if let Ok(value) = std::env::var(variable)
            && !value.trim().is_empty()
        {
            return value;
        }
    }
    "python3".to_string()
}

fn python_callable(path: &str) -> Result<String, String> {
    let (module, attribute) = path.rsplit_once('.').ok_or_else(|| unloadable(path))?;
    // The value goes behind a marker: a module that prints on import must not become part of
    // the host name.
    let marker = "__hostname_callable__";
    let code = format!(
        "import importlib, sys\n\
         sys.path.extend(sys.argv[1:])\n\
         value = getattr(importlib.import_module({module:?}), {attribute:?})()\n\
         sys.stdout.write({marker:?} + str(value) + \"\\n\")\n"
    );
    // `settings.prepare_syspath_for_config_and_plugins` APPENDS the Airflow config folder and
    // the plugins folder to sys.path. Prepending them (for instance through PYTHONPATH) would
    // let a plugin such as secrets.py shadow the standard module.
    let mut command = std::process::Command::new(python());
    command
        .arg("-c")
        .arg(code)
        .arg(std::path::PathBuf::from(crate::airflow_home()).join("config"));
    if let Some(plugins) = crate::get("core", "plugins_folder") {
        command.arg(plugins);
    }
    let output = command.output().map_err(|_| unloadable(path))?;
    if !output.status.success() {
        eprintln!(
            "airflow-config: hostname_callable {path}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
        return Err(unloadable(path));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let value = stdout
        .lines()
        .filter_map(|line| line.strip_prefix(marker))
        .next_back()
        .unwrap_or_default()
        .trim()
        .to_string();
    (!value.is_empty())
        .then_some(value)
        .ok_or_else(|| unloadable(path))
}

/// A custom callable is run once per process: its value is fixed for the process's lifetime.
fn user_callable(path: &str) -> Result<String, String> {
    static CACHE: OnceLock<(String, Result<String, String>)> = OnceLock::new();
    if let Some((cached, value)) = CACHE.get()
        && cached == path
    {
        return value.clone();
    }
    let value = python_callable(path);
    let _ = CACHE.set((path.to_string(), value.clone()));
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hostname_is_read_from_the_machine() {
        let name = hostname_short();
        assert!(!name.is_empty());
        assert!(!fqdn().is_empty());
    }

    #[test]
    fn a_custom_callable_runs_in_python_and_a_broken_one_is_refused() {
        let name = python_callable("socket.gethostname").expect("callable");
        assert!(!name.is_empty());
        let error = python_callable("no.such.module").expect_err("broken callable");
        assert!(error.contains("The object could not be loaded"), "{error}");
    }

    /// A plugin that shadows a standard module must not win: the folders are appended.
    #[test]
    fn the_plugins_folder_is_appended_after_the_standard_library() {
        let dir = std::env::temp_dir().join(format!("aft-plugins-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("secrets.py"), "").expect("shadow");
        std::fs::write(
            dir.join("probe.py"),
            "def value():\n    import secrets\n    return \"ok\" if hasattr(secrets, \"token_hex\") else \"shadowed\"\n",
        )
        .expect("probe");
        // SAFETY: no other test depends on this variable's value.
        unsafe { std::env::set_var("AIRFLOW__CORE__PLUGINS_FOLDER", &dir) };
        let value = python_callable("probe.value");
        unsafe { std::env::remove_var("AIRFLOW__CORE__PLUGINS_FOLDER") };
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(value.expect("callable"), "ok");
    }

    /// The three built-in names against the reference in the same process environment (same
    /// `/etc/hosts`), including a name that has to be resolved with and without a domain.
    #[test]
    #[ignore = "compares with the reference Airflow in .venv"]
    fn the_builtin_names_match_the_original() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        // The reference may fail to resolve the name (no OSError-free gethostbyname); that is
        // compared as "None" too.
        let script = r#"import socket
from airflow.utils.net import getfqdn, get_host_ip_address

def show(function):
    try:
        print(function())
    except OSError:
        print("None")

show(getfqdn)
show(lambda: getfqdn("localhost"))
show(get_host_ip_address)
show(socket.gethostname)"#;
        let output = std::process::Command::new(root.join(".venv/bin/python"))
            .arg("-c")
            .arg(script)
            .output()
            .expect("run the reference");
        assert!(output.status.success(), "{output:?}");
        let reference = String::from_utf8_lossy(&output.stdout);
        let reference: Vec<&str> = reference.lines().collect();
        assert_eq!(reference[0], fqdn());
        assert_eq!(reference[1], fqdn_of("localhost"));
        assert_eq!(
            reference[2],
            host_ip_address().map_or("None".to_string(), |ip| ip.to_string())
        );
        assert_eq!(reference[3], hostname_short());
    }
}
