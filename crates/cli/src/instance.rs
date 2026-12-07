//! Named instances, like SQL Server LocalDB's: each has its own folder, port and data file.
//!
//! Layout: `<home>/instances/<name>/{instance.json, data.redb, localmongo.pid, logs/localmongo.log}`
//! where `<home>` is `$LOCALMONGO_HOME` or the platform's local data folder
//! (`%LOCALAPPDATA%\localmongo` on Windows).

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

use crate::client::WireClient;

pub const DEFAULT_INSTANCE: &str = "default";
pub const DEFAULT_PORT: u16 = 27017;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceConfig {
    pub name: String,
    pub port: u16,
    #[serde(default = "default_bind")]
    pub bind: String,
    pub created: String,
}

fn default_bind() -> String {
    "127.0.0.1".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PidFile {
    pub pid: u32,
    pub port: u16,
}

pub struct Home {
    root: PathBuf,
}

pub struct Instance {
    pub config: InstanceConfig,
    pub dir: PathBuf,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Status {
    Running { pid: Option<u32> },
    Stopped,
}

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 64 || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        bail!("invalid instance name '{name}': use letters, digits, '-' or '_' (max 64 characters)");
    }
    Ok(())
}

impl Home {
    pub fn locate() -> Result<Home> {
        if let Some(h) = std::env::var_os("LOCALMONGO_HOME") {
            return Ok(Home { root: PathBuf::from(h) });
        }
        let base = directories::BaseDirs::new().ok_or_else(|| anyhow!("cannot determine the local data directory"))?;
        Ok(Home { root: base.data_local_dir().join("localmongo") })
    }

    pub fn instances_dir(&self) -> PathBuf {
        self.root.join("instances")
    }

    pub fn instance_dir(&self, name: &str) -> PathBuf {
        self.instances_dir().join(name)
    }

    pub fn exists(&self, name: &str) -> bool {
        self.instance_dir(name).join("instance.json").exists()
    }

    pub fn load(&self, name: &str) -> Result<Instance> {
        validate_name(name)?;
        let dir = self.instance_dir(name);
        let path = dir.join("instance.json");
        let text = std::fs::read_to_string(&path)
            .map_err(|_| anyhow!("instance '{name}' does not exist (create it with `localmongo create {name}`)"))?;
        let config: InstanceConfig =
            serde_json::from_str(&text).with_context(|| format!("corrupt {}", path.display()))?;
        Ok(Instance { config, dir })
    }

    pub fn list(&self) -> Result<Vec<Instance>> {
        let dir = self.instances_dir();
        if !dir.exists() {
            return Ok(vec![]);
        }
        let mut out = Vec::new();
        for e in std::fs::read_dir(&dir)?.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if let Ok(i) = self.load(&name) {
                out.push(i);
            }
        }
        out.sort_by(|a, b| a.config.name.cmp(&b.config.name));
        Ok(out)
    }

    pub fn create(&self, name: &str, port: Option<u16>) -> Result<Instance> {
        validate_name(name)?;
        if self.exists(name) {
            bail!("instance '{name}' already exists");
        }
        let used: Vec<u16> = self.list()?.iter().map(|i| i.config.port).collect();
        let port = match port {
            Some(p) => {
                if let Some(other) = self.list()?.into_iter().find(|i| i.config.port == p) {
                    bail!("port {p} is already assigned to instance '{}'", other.config.name);
                }
                p
            }
            None if name == DEFAULT_INSTANCE && !used.contains(&DEFAULT_PORT) => DEFAULT_PORT,
            None => (DEFAULT_PORT + 1..u16::MAX)
                .find(|p| !used.contains(p) && port_is_free(*p))
                .ok_or_else(|| anyhow!("no free port found"))?,
        };
        let dir = self.instance_dir(name);
        std::fs::create_dir_all(dir.join("logs")).with_context(|| format!("cannot create {}", dir.display()))?;
        let config = InstanceConfig {
            name: name.to_string(),
            port,
            bind: default_bind(),
            created: bson::DateTime::now().try_to_rfc3339_string().unwrap_or_default(),
        };
        std::fs::write(dir.join("instance.json"), serde_json::to_string_pretty(&config)?)?;
        Ok(Instance { config, dir })
    }
}

pub fn port_is_free(port: u16) -> bool {
    TcpListener::bind(("127.0.0.1", port)).is_ok()
}

impl Instance {
    pub fn data_file(&self) -> PathBuf {
        self.dir.join("data.redb")
    }

    pub fn pid_file(&self) -> PathBuf {
        self.dir.join("localmongo.pid")
    }

    pub fn log_file(&self) -> PathBuf {
        self.dir.join("logs").join("localmongo.log")
    }

    pub fn address(&self) -> String {
        format!("{}:{}", self.config.bind, self.config.port)
    }

    pub fn uri(&self) -> String {
        format!("mongodb://{}/", self.address())
    }

    pub fn read_pid(&self) -> Option<PidFile> {
        std::fs::read_to_string(self.pid_file()).ok().and_then(|t| serde_json::from_str(&t).ok())
    }

    /// Running means the port answers `ping` and a pid file says it is ours.
    pub fn status(&self) -> Status {
        let pid = self.read_pid();
        if pid.is_none() {
            return Status::Stopped;
        }
        match WireClient::connect(&self.address(), Duration::from_millis(300)).and_then(|mut c| c.ping()) {
            Ok(()) => Status::Running { pid: pid.map(|p| p.pid) },
            Err(_) => Status::Stopped,
        }
    }

    pub fn data_size(&self) -> u64 {
        std::fs::metadata(self.data_file()).map(|m| m.len()).unwrap_or(0)
    }
}

#[cfg(windows)]
mod win {
    use std::ffi::c_void;

    const STD_HANDLES: [u32; 3] = [-10i32 as u32, -11i32 as u32, -12i32 as u32]; // stdin, stdout, stderr
    const HANDLE_FLAG_INHERIT: u32 = 1;

    unsafe extern "system" {
        fn GetStdHandle(std_handle: u32) -> *mut c_void;
        fn GetHandleInformation(handle: *mut c_void, flags: *mut u32) -> i32;
        fn SetHandleInformation(handle: *mut c_void, mask: u32, flags: u32) -> i32;
    }

    /// While alive, this process's own standard handles are not inherited by child processes.
    /// Windows hands every inheritable handle to a new process, even when its stdio is redirected.
    pub struct NoStdHandleInheritance(Vec<*mut c_void>);

    impl NoStdHandleInheritance {
        pub fn new() -> Self {
            let mut changed = Vec::new();
            for id in STD_HANDLES {
                // SAFETY: plain Win32 calls on handles owned by this process; failures are ignored.
                unsafe {
                    let handle = GetStdHandle(id);
                    let mut flags = 0u32;
                    if !handle.is_null()
                        && handle as isize != -1
                        && GetHandleInformation(handle, &mut flags) != 0
                        && flags & HANDLE_FLAG_INHERIT != 0
                        && SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) != 0
                    {
                        changed.push(handle);
                    }
                }
            }
            Self(changed)
        }
    }

    impl Drop for NoStdHandleInheritance {
        fn drop(&mut self) {
            for &handle in &self.0 {
                // SAFETY: restores the flag on a handle this process still owns.
                unsafe {
                    SetHandleInformation(handle, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT);
                }
            }
        }
    }
}

/// Starts `localmongo serve --instance <name>` as a detached background process.
pub fn spawn_background(instance: &Instance) -> Result<u32> {
    let exe = std::env::current_exe().context("cannot locate the localmongo executable")?;
    std::fs::create_dir_all(instance.log_file().parent().unwrap())?;
    let log = std::fs::OpenOptions::new().create(true).append(true).open(instance.log_file())?;
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["serve", "--instance", &instance.config.name])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(log);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    // Keep the caller's stdout/stderr pipes out of the detached server: otherwise
    // `localmongo start | tool` and test harnesses that capture output wait for the server to exit.
    #[cfg(windows)]
    let _no_inherit = win::NoStdHandleInheritance::new();
    let mut child = cmd.spawn().context("cannot start the background server")?;
    #[cfg(windows)]
    drop(_no_inherit);
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait()? {
            bail!("the server exited during startup ({status}); see {}", instance.log_file().display());
        }
        if WireClient::connect(&instance.address(), Duration::from_millis(200)).and_then(|mut c| c.ping()).is_ok() {
            return Ok(child.id());
        }
        if started.elapsed() > Duration::from_secs(15) {
            bail!("the server did not answer within 15 seconds; see {}", instance.log_file().display());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Stops a running instance: `{shutdown: 1}` first, killing the process as a fallback.
pub fn stop(instance: &Instance) -> Result<bool> {
    if instance.status() == Status::Stopped {
        let _ = std::fs::remove_file(instance.pid_file());
        return Ok(false);
    }
    let pid = instance.read_pid().map(|p| p.pid);
    if let Ok(mut c) = WireClient::connect(&instance.address(), Duration::from_secs(1)) {
        let mut cmd = bson::doc! { "shutdown": 1 };
        let _ = c.command_raw("admin", &mut cmd);
    }
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(10) {
        if port_is_free(instance.config.port) && !pid_file_present(&instance.pid_file()) {
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if let Some(pid) = pid {
        kill_process(pid);
    }
    let _ = std::fs::remove_file(instance.pid_file());
    Ok(true)
}

fn pid_file_present(p: &Path) -> bool {
    p.exists()
}

fn kill_process(pid: u32) {
    #[cfg(windows)]
    let _ = std::process::Command::new("taskkill").args(["/PID", &pid.to_string(), "/F"]).output();
    #[cfg(unix)]
    let _ = std::process::Command::new("kill").args(["-9", &pid.to_string()]).output();
}
