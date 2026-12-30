//! Supervised child process for an externally provided static-lane fleet.
//!
//! The Go daemon spawns one `warp-router -pool-backend` worker per slot
//! (`internal/pool/pool.go:575-598`) and guarantees no orphans with a
//! per-manager kill-on-close Job Object (`internal/pool/pool.go:81-134`). The
//! Rust dataplane runs WARP in-process, but the live pool also consumes static
//! mihomo listeners; this module owns *one* optional provider process (for
//! example one mihomo instance) with the same honesty properties:
//!
//! * single instance — a lock file plus a live-PID check refuses to spawn a
//!   second copy of the same child;
//! * supervised — stdout/stderr are appended to a log file and the exit is
//!   observed, never silently dropped;
//! * no orphans — Windows: the child is assigned to a kill-on-close Job
//!   Object, so process exit (including a taskkill of the daemon) kills it;
//!   Linux: the child runs in its own process group and is killed as a group;
//! * restart with exponential backoff, bounded by `max_restarts`.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Configuration for the optional supervised child. Unknown keys are ignored
/// by serde, matching the rest of the config loader.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChildSpec {
    /// Stable name used in the lock/log file names and the status payload.
    pub name: String,
    /// Executable path or command name.
    pub command: String,
    pub args: Vec<String>,
    /// Extra environment variables (`KEY=value` map).
    pub env: BTreeMap<String, String>,
    /// Log file. Relative paths resolve under the pool data root.
    pub log: String,
    /// First restart delay (doubles after every fast exit).
    pub restart_backoff_ms: u64,
    /// Backoff ceiling.
    pub max_backoff_ms: u64,
    /// Maximum restarts; `0` means unlimited.
    pub max_restarts: u32,
    /// Uptime after which a running child resets the backoff.
    pub stable_after_ms: u64,
    /// How long `stop` waits for the child to exit after the kill.
    pub stop_timeout_ms: u64,
}

impl ChildSpec {
    pub fn named(name: impl Into<String>, command: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            command: command.into(),
            restart_backoff_ms: 1_000,
            max_backoff_ms: 30_000,
            stable_after_ms: 10_000,
            stop_timeout_ms: 5_000,
            ..Self::default()
        }
    }

    /// True when the spec can actually spawn something.
    pub fn is_configured(&self) -> bool {
        !self.command.trim().is_empty()
    }

    fn effective_name(&self) -> String {
        let name = self.name.trim();
        if name.is_empty() {
            "child".to_string()
        } else {
            sanitize_name(name)
        }
    }

    fn log_name(&self) -> String {
        let log = self.log.trim();
        if log.is_empty() {
            format!("{}.log", self.effective_name())
        } else {
            log.to_string()
        }
    }
}

fn sanitize_name(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

/// Observable state of the supervised child.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ChildStatus {
    pub name: String,
    pub configured: bool,
    pub running: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    pub restarts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_exit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub log: String,
    pub single_instance: bool,
}

impl ChildStatus {
    /// Status for a configured child that is not running (start failed or
    /// the pool is stopped), so the operator always sees the error.
    pub fn stopped(spec: &ChildSpec, error: Option<String>) -> Self {
        Self {
            name: spec.effective_name(),
            configured: spec.is_configured(),
            running: false,
            restarts: 0,
            last_error: error,
            log: spec.log_name(),
            ..Self::default()
        }
    }
}

struct Inner {
    spec: ChildSpec,
    base_dir: PathBuf,
    log_path: PathBuf,
    lock_path: PathBuf,
    lock: Option<File>,
    child: Option<Child>,
    pid: Option<u32>,
    started_at: Option<i64>,
    restarts: u32,
    last_exit: Option<String>,
    last_error: Option<String>,
    stop: bool,
    /// Backoff for the next spawn, doubled on every fast exit.
    backoff: Duration,
    /// Windows kill-on-close containment for every child of this supervisor.
    #[cfg(windows)]
    job: Option<win::Job>,
}

impl Inner {
    fn log_line(&self, line: &str) {
        if let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
        {
            let _ = writeln!(
                file,
                "{} {}",
                crate::control::rfc3339_now(),
                line.trim_end()
            );
        }
    }

    fn spawn(&mut self) -> Result<(), String> {
        let spec = self.spec.clone();
        let mut command = Command::new(&spec.command);
        command
            .args(&spec.args)
            .stdin(Stdio::null())
            .envs(&spec.env)
            .current_dir(&self.base_dir);
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
            .map_err(|err| format!("open child log {}: {err}", self.log_path.display()))?;
        let stderr = log
            .try_clone()
            .map_err(|err| format!("clone child log: {err}"))?;
        command.stdout(Stdio::from(log)).stderr(Stdio::from(stderr));
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            // CREATE_NO_WINDOW: the provider must never flash a console.
            command.creation_flags(0x0800_0000);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            // Own process group so stop() can kill the whole subtree.
            command.process_group(0);
            // Kill the child if the daemon dies without running Drop.
            unsafe {
                command.pre_exec(|| {
                    arm_parent_death_signal();
                    Ok(())
                });
            }
        }
        let child = command
            .spawn()
            .map_err(|err| format!("spawn {:?}: {err}", spec.command))?;
        let pid = child.id();
        if let Err(err) = self.adopt(&child) {
            self.last_error = Some(err.clone());
            self.log_line(&format!("warning: {err}"));
        }
        self.pid = Some(pid);
        self.started_at = Some(crate::now_ms() / 1000);
        self.child = Some(child);
        self.log_line(&format!(
            "started pid={pid} command={:?} args={:?}",
            spec.command, spec.args
        ));
        Ok(())
    }

    #[cfg(windows)]
    fn adopt(&mut self, child: &Child) -> Result<(), String> {
        if self.job.is_none() {
            self.job = win::Job::create();
        }
        let job = self.job.as_ref().ok_or_else(|| {
            "CreateJobObject failed; child has no kill-on-close containment".to_string()
        })?;
        win::assign_to_job(job, child.id())
    }

    #[cfg(unix)]
    fn adopt(&mut self, _child: &Child) -> Result<(), String> {
        Ok(())
    }

    #[cfg(not(any(windows, unix)))]
    fn adopt(&mut self, _child: &Child) -> Result<(), String> {
        Ok(())
    }

    fn kill_child(&mut self) {
        let Some(mut child) = self.child.take() else {
            self.pid = None;
            return;
        };
        let pid = child.id();
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            job.terminate();
        }
        #[cfg(unix)]
        unix::kill_group(pid);
        let _ = child.kill();
        let _ = child.wait();
        let timeout = Duration::from_millis(self.spec.stop_timeout_ms.max(1));
        let deadline = Instant::now() + timeout;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    self.last_exit = Some(status.to_string());
                    break;
                }
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(None) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    self.last_exit = Some("killed".to_string());
                    break;
                }
                Err(err) => {
                    self.last_error = Some(format!("wait child {pid}: {err}"));
                    break;
                }
            }
        }
        self.pid = None;
        self.started_at = None;
        self.log_line(&format!("stopped pid={pid}"));
    }
}

struct Monitor {
    inner: Mutex<Inner>,
    wake: Condvar,
}

/// A running supervisor. Dropping it stops the child and releases the lock.
pub struct ChildSupervisor {
    shared: std::sync::Arc<Monitor>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    stopped: AtomicBool,
}

impl std::fmt::Debug for ChildSupervisor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChildSupervisor")
            .field("status", &self.status())
            .finish()
    }
}

impl ChildSupervisor {
    /// Start supervising `spec` with runtime files under `base_dir`.
    ///
    /// Fails when the same child is already supervised by a live process
    /// (single-instance contract). A stale lock from a crashed supervisor is
    /// reclaimed after checking the recorded PID.
    pub fn start(spec: ChildSpec, base_dir: impl AsRef<Path>) -> Result<Self, String> {
        if !spec.is_configured() {
            return Err("child.command is empty".to_string());
        }
        let base_dir = base_dir.as_ref().to_path_buf();
        fs::create_dir_all(&base_dir)
            .map_err(|err| format!("create child dir {}: {err}", base_dir.display()))?;
        let name = spec.effective_name();
        let lock_path = base_dir.join(format!("{name}.lock"));
        let lock = acquire_single_instance(&lock_path, &name)?;
        let log_path = {
            let raw = PathBuf::from(spec.log_name());
            if raw.is_absolute() {
                raw
            } else {
                base_dir.join(raw)
            }
        };
        let initial_backoff = Duration::from_millis(spec.restart_backoff_ms.max(1));
        let supervisor = Self {
            shared: std::sync::Arc::new(Monitor {
                inner: Mutex::new(Inner {
                    spec,
                    base_dir,
                    log_path: log_path.clone(),
                    lock_path,
                    lock: Some(lock),
                    child: None,
                    pid: None,
                    started_at: None,
                    restarts: 0,
                    last_exit: None,
                    last_error: None,
                    stop: false,
                    backoff: initial_backoff,
                    #[cfg(windows)]
                    job: None,
                }),
                wake: Condvar::new(),
            }),
            thread: Mutex::new(None),
            stopped: AtomicBool::new(false),
        };
        let mut inner = supervisor
            .shared
            .inner
            .lock()
            .map_err(|_| "child supervisor lock poisoned".to_string())?;
        if let Err(err) = inner.spawn() {
            inner.log_line(&format!("spawn failed: {err}"));
            inner.last_error = Some(err.clone());
            drop(inner);
            return Err(err);
        }
        drop(inner);
        let handle = std::thread::Builder::new()
            .name(format!("child-{name}"))
            .spawn({
                let shared = supervisor.shared.clone();
                move || supervise_loop(shared)
            })
            .map_err(|err| format!("child monitor thread: {err}"))?;
        *supervisor
            .thread
            .lock()
            .map_err(|_| "child supervisor thread lock poisoned".to_string())? = Some(handle);
        Ok(supervisor)
    }

    pub fn status(&self) -> ChildStatus {
        let inner = match self.shared.inner.lock() {
            Ok(inner) => inner,
            Err(poison) => poison.into_inner(),
        };
        ChildStatus {
            name: inner.spec.effective_name(),
            configured: inner.spec.is_configured(),
            running: inner.child.is_some(),
            pid: inner.pid,
            restarts: inner.restarts,
            started_at: inner.started_at,
            last_exit: inner.last_exit.clone(),
            last_error: inner.last_error.clone(),
            log: inner.log_path.display().to_string(),
            single_instance: inner.lock.is_some(),
        }
    }

    /// Stop the child, wait for it to exit, join the monitor and release the
    /// single-instance lock. Idempotent.
    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        {
            let mut inner = match self.shared.inner.lock() {
                Ok(inner) => inner,
                Err(poison) => poison.into_inner(),
            };
            inner.stop = true;
            inner.kill_child();
            let lock_path = inner.lock_path.clone();
            drop(inner);
            let _ = fs::remove_file(lock_path);
        }
        self.shared.wake.notify_all();
        if let Ok(mut slot) = self.thread.lock() {
            if let Some(handle) = slot.take() {
                let _ = handle.join();
            }
        }
        // Release the file handle only after the lock file is gone, so a
        // concurrent starter cannot observe the stale file with our PID.
        if let Ok(mut inner) = self.shared.inner.lock() {
            inner.lock = None;
        }
    }
}

impl Drop for ChildSupervisor {
    fn drop(&mut self) {
        self.stop();
    }
}

fn supervise_loop(shared: std::sync::Arc<Monitor>) {
    loop {
        if shared.inner.try_lock().map(|g| g.stop).unwrap_or(false) {
            return;
        }
        let wait = {
            let mut guard = match shared.inner.lock() {
                Ok(guard) => guard,
                Err(poison) => poison.into_inner(),
            };
            if guard.stop {
                return;
            }
            if let Some(child) = guard.child.as_mut() {
                match child.try_wait() {
                    Ok(Some(status)) => {
                        let pid = guard.pid.unwrap_or(0);
                        guard.child = None;
                        guard.pid = None;
                        guard.last_exit = Some(status.to_string());
                        guard.last_error = None;
                        guard.log_line(&format!("exited pid={pid} status={status}"));
                        let spec = guard.spec.clone();
                        let stable = guard
                            .started_at
                            .map(|at| (crate::now_ms() / 1000 - at) * 1000)
                            .unwrap_or(0)
                            .max(0) as u64;
                        guard.started_at = None;
                        if spec.max_restarts > 0 && guard.restarts >= spec.max_restarts {
                            guard.log_line("restart budget exhausted; child left stopped");
                            return;
                        }
                        if stable >= spec.stable_after_ms {
                            guard.backoff = Duration::from_millis(spec.restart_backoff_ms.max(1));
                        }
                        let delay = guard.backoff;
                        guard.backoff = Duration::from_millis(
                            (delay.as_millis() as u64)
                                .saturating_mul(2)
                                .min(spec.max_backoff_ms.max(1)),
                        );
                        guard.log_line(&format!(
                            "restarting in {}ms (restart {})",
                            delay.as_millis(),
                            guard.restarts + 1
                        ));
                        delay
                    }
                    Ok(None) => Duration::from_millis(200),
                    Err(err) => {
                        guard.last_error = Some(format!("try_wait: {err}"));
                        guard.log_line(&format!("try_wait: {err}"));
                        Duration::from_millis(500)
                    }
                }
            } else {
                // No child: wait out the backoff, then spawn.
                let delay = guard.backoff;
                guard.backoff = Duration::from_millis(
                    (delay.as_millis() as u64)
                        .saturating_mul(2)
                        .min(guard.spec.max_backoff_ms.max(1)),
                );
                delay
            }
        };
        if wait > Duration::from_millis(0) {
            let guard = match shared.inner.lock() {
                Ok(guard) => guard,
                Err(poison) => poison.into_inner(),
            };
            let _ = shared.wake.wait_timeout(guard, wait);
        }
        let mut guard = match shared.inner.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        if guard.stop {
            return;
        }
        if guard.child.is_none() {
            match guard.spawn() {
                Ok(()) => {
                    guard.restarts = guard.restarts.saturating_add(1);
                    let restarts = guard.restarts;
                    let pid = guard.pid.unwrap_or(0);
                    guard.log_line(&format!("respawned pid={pid} restart={restarts}"));
                }
                Err(err) => {
                    guard.last_error = Some(err.clone());
                    guard.log_line(&format!("respawn failed: {err}"));
                }
            }
        }
    }
}

/// Claim the single-instance lock. A pre-existing lock is accepted only when
/// its PID is no longer alive (crash recovery); otherwise this returns a
/// conflict that the daemon surfaces in logs and `/pool/stats`.
fn acquire_single_instance(path: &Path, name: &str) -> Result<File, String> {
    for _ in 0..4 {
        match OpenOptions::new().write(true).create_new(true).open(path) {
            Ok(mut file) => {
                let _ = writeln!(file, "{}", std::process::id());
                let _ = file.sync_all();
                return Ok(file);
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                let recorded = fs::read_to_string(path)
                    .ok()
                    .and_then(|raw| raw.trim().parse::<u32>().ok());
                if let Some(pid) = recorded {
                    if process_alive(pid) {
                        return Err(format!(
                            "child {name:?} is already supervised by pid {pid} (lock {})",
                            path.display()
                        ));
                    }
                }
                // Stale lock: reclaim it. A racing starter still loses the
                // create_new below.
                let _ = fs::remove_file(path);
            }
            Err(err) => {
                return Err(format!("create child lock {}: {err}", path.display()));
            }
        }
    }
    Err(format!(
        "could not claim child lock {} after stale-lock recovery",
        path.display()
    ))
}

pub fn process_alive(pid: u32) -> bool {
    #[cfg(windows)]
    {
        win::process_alive(pid)
    }
    #[cfg(unix)]
    {
        unix::process_alive(pid)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = pid;
        false
    }
}

#[cfg(unix)]
fn arm_parent_death_signal() {
    #[cfg(target_os = "linux")]
    {
        extern "C" {
            fn prctl(option: i32, arg2: usize, arg3: usize, arg4: usize, arg5: usize) -> i32;
        }
        const PR_SET_PDEATHSIG: i32 = 1;
        const SIGKILL: usize = 9;
        // Runs in the forked child before exec; prctl is async-signal-safe.
        unsafe {
            prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0);
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        // Other Unixes rely on the process-group kill in stop().
    }
}

#[cfg(unix)]
mod unix {
    use std::path::Path;

    pub fn process_alive(pid: u32) -> bool {
        Path::new(&format!("/proc/{pid}")).exists()
    }

    pub fn kill_group(pid: u32) {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        // The child was spawned with process_group(0), so its PGID == PID.
        unsafe {
            kill(-(pid as i32), 9);
        }
    }
}

#[cfg(windows)]
mod win {
    use std::ffi::c_void;

    type Handle = *mut c_void;

    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const PROCESS_SET_QUOTA: u32 = 0x0100;
    const PROCESS_TERMINATE: u32 = 0x0001;
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const STILL_ACTIVE: u32 = 259;
    const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
    const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;

    #[repr(C)]
    struct JobObjectBasicLimitInformation {
        per_process_user_time_limit: i64,
        per_job_user_time_limit: i64,
        limit_flags: u32,
        minimum_working_set_size: usize,
        maximum_working_set_size: usize,
        active_process_limit: u32,
        affinity: usize,
        priority_class: u32,
        scheduling_class: u32,
    }

    #[repr(C)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[repr(C)]
    struct JobObjectExtendedLimitInformation {
        basic_limit_information: JobObjectBasicLimitInformation,
        io_info: IoCounters,
        process_memory_limit: usize,
        job_memory_limit: usize,
        peak_process_memory_used: usize,
        peak_job_memory_used: usize,
    }

    extern "system" {
        fn CreateJobObjectW(attributes: *mut c_void, name: *const u16) -> Handle;
        fn SetInformationJobObject(job: Handle, class: i32, info: *mut c_void, length: u32) -> i32;
        fn AssignProcessToJobObject(job: Handle, process: Handle) -> i32;
        fn TerminateJobObject(job: Handle, exit_code: u32) -> i32;
        fn CloseHandle(handle: Handle) -> i32;
        fn OpenProcess(access: u32, inherit: i32, pid: u32) -> Handle;
        fn GetExitCodeProcess(process: Handle, code: *mut u32) -> i32;
    }

    pub struct Job(Handle);
    unsafe impl Send for Job {}
    unsafe impl Sync for Job {}

    impl Job {
        pub fn create() -> Option<Job> {
            unsafe {
                let job = CreateJobObjectW(std::ptr::null_mut(), std::ptr::null());
                if job.is_null() {
                    return None;
                }
                let mut info: JobObjectExtendedLimitInformation = std::mem::zeroed();
                info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                let ok = SetInformationJobObject(
                    job,
                    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                    &mut info as *mut _ as *mut c_void,
                    std::mem::size_of::<JobObjectExtendedLimitInformation>() as u32,
                );
                if ok == 0 {
                    let _ = CloseHandle(job);
                    return None;
                }
                Some(Job(job))
            }
        }

        pub fn terminate(&self) {
            unsafe {
                let _ = TerminateJobObject(self.0, 1);
            }
        }
    }

    impl Drop for Job {
        fn drop(&mut self) {
            unsafe {
                // KILL_ON_JOB_CLOSE: closing the last handle kills the tree.
                let _ = CloseHandle(self.0);
            }
        }
    }

    pub fn assign_to_job(job: &Job, pid: u32) -> Result<(), String> {
        unsafe {
            let process = OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE | SYNCHRONIZE, 0, pid);
            if process.is_null() {
                return Err(format!("OpenProcess(pid={pid}) failed"));
            }
            let ok = AssignProcessToJobObject(job.0, process);
            let _ = CloseHandle(process);
            if ok == 0 {
                return Err(format!("AssignProcessToJobObject(pid={pid}) failed"));
            }
        }
        Ok(())
    }

    pub fn process_alive(pid: u32) -> bool {
        unsafe {
            let process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid);
            if process.is_null() {
                return false;
            }
            let mut code = 0u32;
            let ok = GetExitCodeProcess(process, &mut code);
            let _ = CloseHandle(process);
            ok != 0 && code == STILL_ACTIVE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn scratch(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("rr-child-{label}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(windows)]
    fn sleeper(seconds: u32) -> ChildSpec {
        let mut spec = ChildSpec::named("mock", "cmd.exe");
        spec.args = vec![
            "/Q".into(),
            "/C".into(),
            format!("echo child-out & echo child-err 1>&2 & ping -n {seconds} 127.0.0.1 >nul"),
        ];
        spec
    }

    #[cfg(unix)]
    fn sleeper(seconds: u32) -> ChildSpec {
        let mut spec = ChildSpec::named("mock", "sh");
        spec.args = vec![
            "-c".into(),
            format!("echo child-out; echo child-err >&2; sleep {seconds}"),
        ];
        spec
    }

    #[test]
    fn logs_both_streams_and_stops_without_orphan() {
        let dir = scratch("stop");
        let spec = sleeper(30);
        let log = dir.join("mock.log");
        let supervisor = ChildSupervisor::start(spec, &dir).unwrap();
        let status = supervisor.status();
        assert!(status.running);
        assert!(status.single_instance);
        let pid = status.pid.expect("pid");
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let text = fs::read_to_string(&log).unwrap_or_default();
            if text.contains("child-out") && text.contains("child-err") {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let text = fs::read_to_string(&log).unwrap_or_default();
        assert!(text.contains("child-out"), "stdout not logged: {text}");
        assert!(text.contains("child-err"), "stderr not logged: {text}");
        supervisor.stop();
        assert!(!process_alive(pid), "child {pid} survived stop");
        assert!(!supervisor.status().running);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn second_supervisor_is_refused_while_the_first_is_live() {
        let dir = scratch("single");
        let first = ChildSupervisor::start(sleeper(30), &dir).unwrap();
        let err = ChildSupervisor::start(sleeper(30), &dir).unwrap_err();
        assert!(err.contains("already supervised"), "{err}");
        first.stop();
        // The lock is released once the first child stops.
        let second = ChildSupervisor::start(sleeper(30), &dir);
        assert!(second.is_ok(), "{:?}", second.err());
        second.unwrap().stop();
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn quick_exit_is_restarted_with_backoff() {
        let dir = scratch("restart");
        #[cfg(windows)]
        let mut spec = ChildSpec::named("mock", "cmd.exe");
        #[cfg(windows)]
        {
            spec.args = vec!["/Q".into(), "/C".into(), "echo once & exit /b 3".into()];
        }
        #[cfg(unix)]
        let mut spec = ChildSpec::named("mock", "sh");
        #[cfg(unix)]
        {
            spec.args = vec!["-c".into(), "echo once; exit 3".into()];
        }
        spec.restart_backoff_ms = 20;
        spec.max_backoff_ms = 40;
        spec.max_restarts = 2;
        let supervisor = ChildSupervisor::start(spec, &dir).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let status = supervisor.status();
            if !status.running && status.restarts >= 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let status = supervisor.status();
        assert!(status.restarts >= 2, "restarts={status:?}");
        let text = fs::read_to_string(dir.join("mock.log")).unwrap_or_default();
        assert_eq!(text.matches("started pid=").count(), 3, "log: {text}");
        assert_eq!(text.matches("respawned pid=").count(), 2, "log: {text}");
        let exit_marker = if cfg!(windows) {
            "exit code: 3"
        } else {
            "exit status: 3"
        };
        assert!(
            text.contains(exit_marker),
            "exit status not observed: {text}"
        );
        supervisor.stop();
        let _ = fs::remove_dir_all(dir);
    }
}
