// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! `NativeSimBackend`: supervises Zephyr `native_sim` processes over their
//! pseudo-terminal shell and handles FOTA reboots, device reboots, and crash backoff.

use crate::backend::{DeviceBackend, DeviceMode, DeviceSpec, EndpointSnapshot, TelemetrySample};
use crate::config::parse_server_uri;
use crate::error::FleetSimError;
use crate::logs::{LogRotationConfig, SharedLogWriter};
use async_trait::async_trait;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{oneshot, Mutex, Notify, RwLock};
use tokio::time::{sleep, timeout, Instant};

const DEFAULT_PROMPT: &str = "uart:~$ ";
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const CMD_TIMEOUT: Duration = Duration::from_secs(10);
const START_CMD_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONSECUTIVE_CRASH_RESTARTS: u32 = 5;
const HEALTHY_UPTIME_RESET_SECS: u64 = 60;
const MAX_BACKOFF_SECS: u64 = 30;
const PTY_COLS: u16 = 512;
const PTY_ROWS: u16 = 24;

/// Configuration for `NativeSimBackend`.
#[derive(Debug, Clone)]
pub struct NativeSimBackendConfig {
    pub online_binary: PathBuf,
    pub queue_binary: PathBuf,
    pub shell_prefix: String,
    pub run_dir: PathBuf,
    pub state_dir: PathBuf,
    pub log_rotation: LogRotationConfig,
}

/// Process-backed LwM2M device backend using Zephyr `native_sim` binaries.
pub struct NativeSimBackend {
    cfg: NativeSimBackendConfig,
    stopping: Arc<AtomicBool>,
    order: RwLock<Vec<String>>,
    nodes: RwLock<HashMap<String, Arc<NativeSimNode>>>,
}

struct NativeSimNode {
    spec: DeviceSpec,
    binary: PathBuf,
    state_dir: PathBuf,
    resolved_server_uri: String,
    shell_prefix: String,
    process_log: SharedLogWriter,
    shell_log: SharedLogWriter,
    /// Serializes shell commands and process restarts for this endpoint.
    shell_lock: Mutex<Option<Arc<NativeSimShell>>>,
    pid: StdMutex<Option<u32>>,
    alive: Arc<AtomicBool>,
    registered: Arc<AtomicBool>,
    net_down: Arc<AtomicBool>,
    fota_reboot_pending: Arc<AtomicBool>,
    device_reboot_pending: Arc<AtomicBool>,
    fota_reboots: Arc<AtomicU64>,
    crashes: Arc<AtomicU64>,
    telemetry_sent: Arc<AtomicU64>,
    telemetry_failed: Arc<AtomicU64>,
    supports_combined_telemetry: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
}

struct SpawnedInstance {
    child: Child,
    shell: Arc<NativeSimShell>,
}

impl NativeSimBackend {
    pub fn new(cfg: NativeSimBackendConfig) -> Self {
        Self {
            cfg,
            stopping: Arc::new(AtomicBool::new(false)),
            order: RwLock::new(Vec::new()),
            nodes: RwLock::new(HashMap::new()),
        }
    }

    async fn get_node(&self, endpoint: &str) -> Option<Arc<NativeSimNode>> {
        self.nodes.read().await.get(endpoint).cloned()
    }
}

#[async_trait]
impl DeviceBackend for NativeSimBackend {
    fn name(&self) -> &'static str {
        "native_sim"
    }

    async fn start_device(&self, spec: DeviceSpec, server_uri: &str) -> Result<(), FleetSimError> {
        let resolved_uri = resolve_server_uri_ipv4(server_uri).await?;
        let binary = match spec.mode {
            DeviceMode::U => self.cfg.online_binary.clone(),
            DeviceMode::UQ => self.cfg.queue_binary.clone(),
        };

        let state_dir = self.cfg.state_dir.join(&spec.endpoint);
        fs::create_dir_all(&state_dir)?;

        let process_log = SharedLogWriter::new(
            self.cfg.run_dir.join(format!("{}.log", spec.endpoint)),
            self.cfg.log_rotation,
        )?;
        let shell_log = SharedLogWriter::new(
            self.cfg
                .run_dir
                .join(format!("{}-shell.log", spec.endpoint)),
            self.cfg.log_rotation,
        )?;

        let node = Arc::new(NativeSimNode {
            spec: spec.clone(),
            binary,
            state_dir,
            resolved_server_uri: resolved_uri,
            shell_prefix: self.cfg.shell_prefix.clone(),
            process_log,
            shell_log,
            shell_lock: Mutex::new(None),
            pid: StdMutex::new(None),
            alive: Arc::new(AtomicBool::new(false)),
            registered: Arc::new(AtomicBool::new(false)),
            net_down: Arc::new(AtomicBool::new(false)),
            fota_reboot_pending: Arc::new(AtomicBool::new(false)),
            device_reboot_pending: Arc::new(AtomicBool::new(false)),
            fota_reboots: Arc::new(AtomicU64::new(0)),
            crashes: Arc::new(AtomicU64::new(0)),
            telemetry_sent: Arc::new(AtomicU64::new(0)),
            telemetry_failed: Arc::new(AtomicU64::new(0)),
            supports_combined_telemetry: Arc::new(AtomicBool::new(true)),
            stopping: Arc::clone(&self.stopping),
        });

        // Register node before spawning so even a failed start is visible in snapshots (B6).
        {
            let mut map = self.nodes.write().await;
            map.insert(spec.endpoint.clone(), Arc::clone(&node));
        }
        {
            let mut order = self.order.write().await;
            order.push(spec.endpoint.clone());
        }

        let spawned = spawn_and_start_instance(&node, 1).await?;
        {
            let mut guard = node.shell_lock.lock().await;
            *guard = Some(Arc::clone(&spawned.shell));
        }

        let sup_node = Arc::clone(&node);
        tokio::spawn(async move {
            supervise_node(sup_node, spawned.child).await;
        });

        Ok(())
    }

    async fn send_telemetry(
        &self,
        endpoint: &str,
        sample: TelemetrySample,
    ) -> Result<bool, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Ok(false);
        };
        if node.net_down.load(Ordering::Acquire) || !node.alive.load(Ordering::Acquire) {
            return Ok(false);
        }

        let guard = node.shell_lock.lock().await;
        if node.net_down.load(Ordering::Acquire) || !node.alive.load(Ordering::Acquire) {
            return Ok(false);
        }
        let Some(shell) = guard.as_ref() else {
            return Ok(false);
        };

        match send_telemetry_over_shell(&node, shell, sample).await {
            Ok(()) => {
                node.telemetry_sent.fetch_add(1, Ordering::AcqRel);
                Ok(true)
            }
            Err(err) => {
                node.telemetry_failed.fetch_add(1, Ordering::AcqRel);
                Err(err)
            }
        }
    }

    async fn queue_wakeup(
        &self,
        endpoint: &str,
        sample: Option<TelemetrySample>,
    ) -> Result<bool, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Ok(false);
        };
        if node.spec.mode != DeviceMode::UQ
            || node.net_down.load(Ordering::Acquire)
            || !node.alive.load(Ordering::Acquire)
        {
            return Ok(false);
        }

        let guard = node.shell_lock.lock().await;
        if node.net_down.load(Ordering::Acquire) || !node.alive.load(Ordering::Acquire) {
            return Ok(false);
        }
        let Some(shell) = guard.as_ref() else {
            return Ok(false);
        };

        shell.command("lwm2m update", CMD_TIMEOUT, true).await?;
        if let Some(s) = sample {
            match send_telemetry_over_shell(&node, shell, s).await {
                Ok(()) => {
                    node.telemetry_sent.fetch_add(1, Ordering::AcqRel);
                }
                Err(err) => {
                    node.telemetry_failed.fetch_add(1, Ordering::AcqRel);
                    return Err(err);
                }
            }
        }
        Ok(true)
    }

    async fn set_network_down(&self, endpoint: &str, down: bool) -> Result<bool, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Ok(false);
        };
        if !node.alive.load(Ordering::Acquire) {
            if !down {
                node.net_down.store(false, Ordering::Release);
            }
            return Ok(false);
        }

        let guard = node.shell_lock.lock().await;
        if !node.alive.load(Ordering::Acquire) {
            if !down {
                node.net_down.store(false, Ordering::Release);
            }
            return Ok(false);
        }
        let Some(shell) = guard.as_ref() else {
            return Ok(false);
        };

        let cmd = if down {
            format!("{} net down", node.shell_prefix)
        } else {
            format!("{} net up", node.shell_prefix)
        };
        shell.command(&cmd, CMD_TIMEOUT, true).await?;
        node.net_down.store(down, Ordering::Release);
        if down {
            // B2: immediately reflect loss of registration when network goes down.
            node.registered.store(false, Ordering::Release);
        }
        Ok(true)
    }

    async fn snapshots(&self) -> Vec<EndpointSnapshot> {
        let order = self.order.read().await;
        let nodes = self.nodes.read().await;
        order
            .iter()
            .filter_map(|ep| nodes.get(ep))
            .map(|n| EndpointSnapshot {
                endpoint: n.spec.endpoint.clone(),
                mode: n.spec.mode,
                cohort: n.spec.cohort.clone(),
                tags: n.spec.tags.clone(),
                alive: n.alive.load(Ordering::Acquire),
                registered: n.registered.load(Ordering::Acquire),
                net_down: n.net_down.load(Ordering::Acquire),
                fw_version: read_persisted_fw_version(&n.state_dir),
                fota_reboots: n.fota_reboots.load(Ordering::Acquire),
                crashes: n.crashes.load(Ordering::Acquire),
                telemetry_sent: n.telemetry_sent.load(Ordering::Acquire),
                telemetry_failed: n.telemetry_failed.load(Ordering::Acquire),
            })
            .collect()
    }

    async fn stop_all(&self) -> Result<(), FleetSimError> {
        self.stopping.store(true, Ordering::SeqCst);

        let all_nodes: Vec<Arc<NativeSimNode>> = {
            let nodes = self.nodes.read().await;
            nodes.values().cloned().collect()
        };

        for node in &all_nodes {
            if let Ok(guard) = node.pid.lock() {
                if let Some(pid) = *guard {
                    send_signal(pid, libc::SIGTERM);
                }
            }
        }

        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if all_nodes.iter().all(|n| !n.alive.load(Ordering::Acquire)) {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }

        for node in &all_nodes {
            if node.alive.load(Ordering::Acquire) {
                if let Ok(mut guard) = node.pid.lock() {
                    if let Some(pid) = guard.take() {
                        send_signal(pid, libc::SIGKILL);
                    }
                }
            } else if let Ok(mut guard) = node.pid.lock() {
                *guard = None;
            }
            node.alive.store(false, Ordering::Release);
            node.registered.store(false, Ordering::Release);
            let mut shell_guard = node.shell_lock.lock().await;
            if let Some(shell) = shell_guard.take() {
                shell.notify.notify_waiters();
            }
        }

        Ok(())
    }
}

async fn send_telemetry_over_shell(
    node: &NativeSimNode,
    shell: &NativeSimShell,
    sample: TelemetrySample,
) -> Result<(), FleetSimError> {
    if node.supports_combined_telemetry.load(Ordering::Acquire) {
        let cmd = format!(
            "{} telemetry {:.2} {:.2}",
            node.shell_prefix, sample.temperature_c, sample.humidity_pct
        );
        match shell.command(&cmd, CMD_TIMEOUT, true).await {
            Ok(_) => return Ok(()),
            Err(FleetSimError::Backend { ref message, .. })
                if is_unsupported_telemetry_cmd(message) =>
            {
                node.supports_combined_telemetry
                    .store(false, Ordering::Release);
            }
            Err(err) => return Err(err),
        }
    }

    // Fallback for external binaries that only implement standard lwm2m shell commands.
    shell
        .command(
            &format!("lwm2m write 3303/0/5700 -f {:.2}", sample.temperature_c),
            CMD_TIMEOUT,
            true,
        )
        .await?;
    shell
        .command(
            &format!("lwm2m write 3304/0/5700 -f {:.2}", sample.humidity_pct),
            CMD_TIMEOUT,
            true,
        )
        .await?;
    shell
        .command("lwm2m send 3303/0/5700 3304/0/5700", CMD_TIMEOUT, true)
        .await?;
    Ok(())
}

fn is_unsupported_telemetry_cmd(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("command not found")
        || lower.contains("unknown command")
        || lower.contains("subcommand not found")
}

fn read_persisted_fw_version(state_dir: &Path) -> String {
    let path = state_dir.join("fota_state.txt");
    let Ok(content) = fs::read_to_string(path) else {
        return "1.0.0".to_string();
    };
    for line in content.lines() {
        if let Some(ver) = line.strip_prefix("fw_version=") {
            let trimmed = ver.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    "1.0.0".to_string()
}

fn clear_node_process_state(node: &NativeSimNode) {
    node.alive.store(false, Ordering::Release);
    node.registered.store(false, Ordering::Release);
    if let Ok(mut guard) = node.pid.lock() {
        *guard = None;
    }
}

async fn cleanup_failed_child(node: &NativeSimNode, mut child: Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
    clear_node_process_state(node);
}

async fn spawn_and_start_instance(
    node: &Arc<NativeSimNode>,
    boot_count: u32,
) -> Result<SpawnedInstance, FleetSimError> {
    let cwd = node
        .binary
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    // Derive a unique seed per boot (B18).
    let boot_seed = node
        .spec
        .seed
        .wrapping_add(boot_count.saturating_sub(1).wrapping_mul(2654435761))
        .max(1);

    let mut cmd = Command::new(&node.binary);
    cmd.arg(format!("--seed={boot_seed}"))
        .current_dir(cwd)
        .env("FN_FLEETSIM_STATE_DIR", &node.state_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    // B3: Ensure child receives SIGTERM if parent dies unexpectedly.
    unsafe {
        cmd.pre_exec(|| {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = cmd.spawn().map_err(|e| {
        clear_node_process_state(node);
        FleetSimError::Backend {
            endpoint: node.spec.endpoint.clone(),
            message: format!("failed to spawn {}: {e}", node.binary.display()),
        }
    })?;

    let pid = child.id();
    if let Ok(mut guard) = node.pid.lock() {
        *guard = pid;
    }
    node.alive.store(true, Ordering::Release);
    node.registered.store(false, Ordering::Release);
    node.net_down.store(false, Ordering::Release);
    node.fota_reboot_pending.store(false, Ordering::Release);
    node.device_reboot_pending.store(false, Ordering::Release);

    let stdout = match child.stdout.take() {
        Some(s) => s,
        None => {
            cleanup_failed_child(node, child).await;
            return Err(FleetSimError::Backend {
                endpoint: node.spec.endpoint.clone(),
                message: "child stdout pipe unavailable".into(),
            });
        }
    };
    let stderr = child.stderr.take();

    let (pty_tx, pty_rx) = oneshot::channel::<String>();
    let (init_tx, init_rx) = oneshot::channel::<()>();

    // B14: Read stderr as raw bytes and decode lossily.
    if let Some(stderr_pipe) = stderr {
        let log = node.process_log.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr_pipe);
            let mut buf = Vec::new();
            loop {
                buf.clear();
                match reader.read_until(b'\n', &mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let line = String::from_utf8_lossy(&buf);
                        let trimmed = line.trim_end_matches(['\r', '\n']);
                        log.write_line_async(trimmed).await;
                    }
                }
            }
        });
    }

    // B2/B12/B14: Read stdout as raw bytes and decode lossily; track all lifecycle markers.
    {
        let log = node.process_log.clone();
        let registered = Arc::clone(&node.registered);
        let fota_pending = Arc::clone(&node.fota_reboot_pending);
        let device_reboot_pending = Arc::clone(&node.device_reboot_pending);
        let endpoint = node.spec.endpoint.clone();
        let mut pty_tx = Some(pty_tx);
        let mut init_tx = Some(init_tx);

        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut buf = Vec::new();
            loop {
                buf.clear();
                match reader.read_until(b'\n', &mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let raw = String::from_utf8_lossy(&buf);
                        let line = raw.trim_end_matches(['\r', '\n']);
                        log.write_line_async(line).await;

                        if pty_tx.is_some() {
                            if let Some(pty_path) = extract_pty_path(line) {
                                if let Some(tx) = pty_tx.take() {
                                    let _ = tx.send(pty_path);
                                }
                            }
                        }
                        if init_tx.is_some() && line.contains("Client initialized") {
                            if let Some(tx) = init_tx.take() {
                                let _ = tx.send(());
                            }
                        }
                        if line.contains("Registration complete") {
                            registered.store(true, Ordering::Release);
                        } else if line.contains("Registration failed")
                            || line.contains("Registration disconnected")
                            || line.contains("Registration deregistered")
                            || line.contains("Network error")
                        {
                            registered.store(false, Ordering::Release);
                        }
                        if line.contains("FOTA reboot requested") {
                            fota_pending.store(true, Ordering::SeqCst);
                            log.write_line_async(&format!(
                                "[fn_fleetsim] {endpoint}: FOTA reboot requested, will restart on exit"
                            ))
                            .await;
                        }
                        if line.contains("Device reboot requested") {
                            device_reboot_pending.store(true, Ordering::SeqCst);
                            log.write_line_async(&format!(
                                "[fn_fleetsim] {endpoint}: device reboot requested, will restart on exit"
                            ))
                            .await;
                        }
                    }
                }
            }
        });
    }

    let pty_path = match timeout(BOOT_TIMEOUT, pty_rx).await {
        Ok(Ok(path)) => path,
        Ok(Err(_)) => {
            cleanup_failed_child(node, child).await;
            return Err(FleetSimError::Backend {
                endpoint: node.spec.endpoint.clone(),
                message: "process exited before announcing pseudotty".into(),
            });
        }
        Err(_) => {
            cleanup_failed_child(node, child).await;
            return Err(FleetSimError::Backend {
                endpoint: node.spec.endpoint.clone(),
                message: "timed out waiting for pseudotty announcement".into(),
            });
        }
    };

    let shell = match NativeSimShell::open(
        &node.spec.endpoint,
        &pty_path,
        node.shell_log.clone(),
        Arc::clone(&node.alive),
    ) {
        Ok(s) => Arc::new(s),
        Err(err) => {
            cleanup_failed_child(node, child).await;
            return Err(err);
        }
    };

    match timeout(BOOT_TIMEOUT, init_rx).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            cleanup_failed_child(node, child).await;
            return Err(FleetSimError::Backend {
                endpoint: node.spec.endpoint.clone(),
                message: "process exited before 'Client initialized'".into(),
            });
        }
        Err(_) => {
            cleanup_failed_child(node, child).await;
            return Err(FleetSimError::Backend {
                endpoint: node.spec.endpoint.clone(),
                message: "timed out waiting for 'Client initialized'".into(),
            });
        }
    }

    if let Err(err) = shell.command("", BOOT_TIMEOUT, false).await {
        cleanup_failed_child(node, child).await;
        return Err(err);
    }

    let rng_skip =
        ((node.spec.rng_skip as u64 + (boot_count.saturating_sub(1) as u64) * 16) % 1024).max(1);
    let start_cmd = format!(
        "{} start {} {} {}",
        node.shell_prefix, node.spec.endpoint, node.resolved_server_uri, rng_skip
    );
    if let Err(err) = shell.command(&start_cmd, START_CMD_TIMEOUT, true).await {
        cleanup_failed_child(node, child).await;
        return Err(err);
    }

    Ok(SpawnedInstance { child, shell })
}

async fn supervise_node(node: Arc<NativeSimNode>, mut child: Child) {
    let mut boot_count: u32 = 1;
    let mut consecutive_crashes: u32 = 0;
    let mut started_at = Instant::now();

    loop {
        let exit_status = child.wait().await;
        // B4: Immediately clear alive/registered/PID on process exit.
        clear_node_process_state(&node);

        {
            let mut shell_guard = node.shell_lock.lock().await;
            if let Some(shell) = shell_guard.take() {
                shell.notify.notify_waiters();
            }
        }

        if node.stopping.load(Ordering::Acquire) {
            return;
        }

        let is_fota = node.fota_reboot_pending.swap(false, Ordering::SeqCst);
        let is_device_reboot = node.device_reboot_pending.swap(false, Ordering::SeqCst);

        let restart_reason = if is_fota {
            consecutive_crashes = 0;
            node.fota_reboots.fetch_add(1, Ordering::AcqRel);
            "FOTA reboot"
        } else if is_device_reboot {
            consecutive_crashes = 0;
            "device reboot (3/0/4)"
        } else {
            // B5: Unexpected exit — log status, count crash, and apply bounded backoff.
            if started_at.elapsed() >= Duration::from_secs(HEALTHY_UPTIME_RESET_SECS) {
                consecutive_crashes = 0;
            }
            consecutive_crashes = consecutive_crashes.saturating_add(1);
            let total_crashes = node.crashes.fetch_add(1, Ordering::AcqRel) + 1;
            let status_desc = match exit_status {
                Ok(st) => format!("{st}"),
                Err(e) => format!("wait error: {e}"),
            };
            let msg = format!(
                "[crash] {}: unexpected exit ({status_desc}), total_crashes={total_crashes}",
                node.spec.endpoint
            );
            eprintln!("{msg}");
            node.process_log.write_line_async(&msg).await;

            if consecutive_crashes > MAX_CONSECUTIVE_CRASH_RESTARTS {
                let give_up = format!(
                    "[crash] {}: exceeded max consecutive crash restarts ({MAX_CONSECUTIVE_CRASH_RESTARTS}), giving up",
                    node.spec.endpoint
                );
                eprintln!("{give_up}");
                node.process_log.write_line_async(&give_up).await;
                return;
            }

            let backoff_secs = (1u64 << (consecutive_crashes - 1)).min(MAX_BACKOFF_SECS);
            if wait_stopping(&node.stopping, Duration::from_secs(backoff_secs)).await {
                return;
            }
            "crash recovery"
        };

        if (is_fota || is_device_reboot)
            && wait_stopping(&node.stopping, Duration::from_millis(100)).await
        {
            return;
        }

        boot_count = boot_count.saturating_add(1);
        let mut shell_guard = node.shell_lock.lock().await;
        *shell_guard = None;
        match spawn_and_start_instance(&node, boot_count).await {
            Ok(restarted) => {
                *shell_guard = Some(Arc::clone(&restarted.shell));
                drop(shell_guard);
                started_at = Instant::now();
                node.process_log
                    .write_line_async(&format!(
                        "[fn_fleetsim] {}: restarted after {restart_reason} (boot #{boot_count})",
                        node.spec.endpoint
                    ))
                    .await;
                child = restarted.child;
            }
            Err(err) => {
                drop(shell_guard);
                clear_node_process_state(&node);
                let msg = format!(
                    "[fn_fleetsim] {}: failed to restart after {restart_reason}: {err}",
                    node.spec.endpoint
                );
                eprintln!("{msg}");
                node.process_log.write_line_async(&msg).await;
                return;
            }
        }
    }
}

async fn wait_stopping(stopping: &AtomicBool, dur: Duration) -> bool {
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        if stopping.load(Ordering::Acquire) {
            return true;
        }
        let step = (deadline - Instant::now()).min(Duration::from_millis(50));
        sleep(step).await;
    }
    stopping.load(Ordering::Acquire)
}

/// Interactive shell driver attached to a `native_sim` UART PTY.
struct NativeSimShell {
    endpoint: String,
    writer: StdMutex<File>,
    buffer: Arc<StdMutex<String>>,
    notify: Arc<Notify>,
    alive: Arc<AtomicBool>,
    prompt: String,
}

impl NativeSimShell {
    fn open(
        endpoint: &str,
        pty_path: &str,
        shell_log: SharedLogWriter,
        alive: Arc<AtomicBool>,
    ) -> Result<Self, FleetSimError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOCTTY)
            .open(pty_path)
            .map_err(|e| FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: format!("failed to open PTY {pty_path}: {e}"),
            })?;

        configure_pty(file.as_raw_fd()).map_err(|e| FleetSimError::Backend {
            endpoint: endpoint.to_string(),
            message: format!("failed to configure raw PTY {pty_path}: {e}"),
        })?;

        let mut reader = file.try_clone().map_err(|e| FleetSimError::Backend {
            endpoint: endpoint.to_string(),
            message: format!("failed to clone PTY handle: {e}"),
        })?;

        let buffer = Arc::new(StdMutex::new(String::new()));
        let notify = Arc::new(Notify::new());

        let buf_clone = Arc::clone(&buffer);
        let notify_clone = Arc::clone(&notify);
        std::thread::Builder::new()
            .name(format!("pty-{endpoint}"))
            .spawn(move || {
                let mut chunk = [0u8; 4096];
                let mut stripper = AnsiStripper::new();
                loop {
                    match reader.read(&mut chunk) {
                        Ok(0) | Err(_) => {
                            notify_clone.notify_waiters();
                            break;
                        }
                        Ok(n) => {
                            let raw = String::from_utf8_lossy(&chunk[..n]);
                            let cleaned = stripper.push(&raw);
                            if !cleaned.is_empty() {
                                shell_log.write_text(&cleaned);
                                if let Ok(mut buf) = buf_clone.lock() {
                                    buf.push_str(&cleaned);
                                }
                                notify_clone.notify_waiters();
                            }
                        }
                    }
                }
            })
            .map_err(|e| FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: format!("failed to spawn PTY reader thread: {e}"),
            })?;

        Ok(Self {
            endpoint: endpoint.to_string(),
            writer: StdMutex::new(file),
            buffer,
            notify,
            alive,
            prompt: DEFAULT_PROMPT.to_string(),
        })
    }

    async fn command(
        &self,
        cmd: &str,
        cmd_timeout: Duration,
        check_errors: bool,
    ) -> Result<Vec<String>, FleetSimError> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(FleetSimError::Backend {
                endpoint: self.endpoint.clone(),
                message: format!("process exited before running '{cmd}'"),
            });
        }

        if let Ok(mut buf) = self.buffer.lock() {
            buf.clear();
        }

        {
            let mut w = self.writer.lock().map_err(|_| FleetSimError::Backend {
                endpoint: self.endpoint.clone(),
                message: "PTY writer mutex poisoned".into(),
            })?;
            w.write_all(cmd.as_bytes())
                .map_err(|e| FleetSimError::Backend {
                    endpoint: self.endpoint.clone(),
                    message: format!("PTY write failed for '{cmd}': {e}"),
                })?;
            w.write_all(b"\n").map_err(|e| FleetSimError::Backend {
                endpoint: self.endpoint.clone(),
                message: format!("PTY write newline failed for '{cmd}': {e}"),
            })?;
            let _ = w.flush();
        }

        let deadline = Instant::now() + cmd_timeout;
        let response = loop {
            if let Ok(buf) = self.buffer.lock() {
                if let Some(resp) = extract_response(&buf, cmd, &self.prompt) {
                    break resp;
                }
            }
            if !self.alive.load(Ordering::Acquire) {
                return Err(FleetSimError::Backend {
                    endpoint: self.endpoint.clone(),
                    message: format!("process exited while running '{cmd}'"),
                });
            }
            let now = Instant::now();
            if now >= deadline {
                let snapshot = self.buffer.lock().map(|b| b.clone()).unwrap_or_default();
                return Err(FleetSimError::Backend {
                    endpoint: self.endpoint.clone(),
                    message: format!("timed out waiting for prompt after '{cmd}': {snapshot:?}"),
                });
            }
            let wait_for = (deadline - now).min(Duration::from_millis(100));
            let _ = timeout(wait_for, self.notify.notified()).await;
        };

        let lines: Vec<String> = response
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && *l != cmd)
            .map(str::to_string)
            .collect();

        if check_errors && lines.iter().any(|l| is_shell_error(l)) {
            return Err(FleetSimError::Backend {
                endpoint: self.endpoint.clone(),
                message: format!("shell command '{cmd}' failed: {lines:?}"),
            });
        }
        Ok(lines)
    }
}

/// Extract command output up to the shell prompt without depending on exact command echo (B8).
fn extract_response(buffer: &str, command: &str, prompt: &str) -> Option<String> {
    if command.is_empty() {
        let end = buffer.find(prompt)?;
        return Some(buffer[..end].to_string());
    }
    // Wait for at least one newline (end of echoed input line or response) before matching prompt.
    let first_nl = buffer.find('\n')?;
    let after_nl = &buffer[first_nl + 1..];
    let end = after_nl.find(prompt)?;
    Some(after_nl[..end].to_string())
}

fn is_shell_error(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    lower.contains("failed")
        || lower.contains("no lwm2m context")
        || lower.contains("wrong parameter count")
        || lower.contains("command not found")
        || lower.contains("unknown command")
        || lower.contains("subcommand not found")
}

/// Extract `/dev/pts/<N>` from Zephyr's `connected to pseudotty: /dev/pts/N` log line.
pub fn extract_pty_path(line: &str) -> Option<String> {
    let marker = "connected to pseudotty: ";
    let idx = line.find(marker)?;
    let rest = line[idx + marker.len()..].trim();
    let token = rest.split_whitespace().next()?;
    if token.starts_with("/dev/pts/") {
        Some(token.to_string())
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AnsiState {
    Normal,
    EscSeen,
    InCsi,
}

/// Stateful ANSI CSI escape and carriage-return stripper safe across arbitrary PTY read boundaries.
#[derive(Debug, Default)]
pub struct AnsiStripper {
    state: Option<AnsiState>,
}

impl AnsiStripper {
    pub fn new() -> Self {
        Self {
            state: Some(AnsiState::Normal),
        }
    }

    pub fn push(&mut self, input: &str) -> String {
        let mut state = self.state.unwrap_or(AnsiState::Normal);
        let mut out = String::with_capacity(input.len());

        for ch in input.chars() {
            match state {
                AnsiState::Normal => {
                    if ch == '\x1b' {
                        state = AnsiState::EscSeen;
                    } else if ch != '\r' {
                        out.push(ch);
                    }
                }
                AnsiState::EscSeen => {
                    if ch == '[' {
                        state = AnsiState::InCsi;
                    } else if ch == '\x1b' {
                        state = AnsiState::EscSeen;
                    } else {
                        state = AnsiState::Normal;
                    }
                }
                AnsiState::InCsi => {
                    if ('@'..='~').contains(&ch) {
                        state = AnsiState::Normal;
                    }
                }
            }
        }

        self.state = Some(state);
        out
    }
}

/// Strip ANSI CSI escape sequences and carriage returns from terminal output.
pub fn strip_ansi_and_cr(input: &str) -> String {
    AnsiStripper::new().push(input)
}

/// Resolve the hostname in `server_uri` to an IPv4 address because Zephyr's
/// `native_sim` client has no DNS resolver enabled.
pub async fn resolve_server_uri_ipv4(server_uri: &str) -> Result<String, FleetSimError> {
    let parsed = parse_server_uri(server_uri)?;
    if parsed.host.parse::<Ipv4Addr>().is_ok() {
        return Ok(format!(
            "{}://{}:{}",
            parsed.scheme, parsed.host, parsed.port
        ));
    }

    let addrs = tokio::net::lookup_host((parsed.host.as_str(), parsed.port))
        .await
        .map_err(|source| FleetSimError::DnsResolution {
            host: parsed.host.clone(),
            source,
        })?;

    for addr in addrs {
        if let SocketAddr::V4(v4) = addr {
            return Ok(format!("{}://{}:{}", parsed.scheme, v4.ip(), parsed.port));
        }
    }

    Err(FleetSimError::DnsResolution {
        host: parsed.host,
        source: std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "no IPv4 address found",
        ),
    })
}

fn configure_pty(fd: i32) -> std::io::Result<()> {
    unsafe {
        let mut termios: libc::termios = std::mem::zeroed();
        if libc::tcgetattr(fd, &mut termios) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        libc::cfmakeraw(&mut termios);
        if libc::tcsetattr(fd, libc::TCSANOW, &termios) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // B8: Widen PTY to 512 columns so long endpoint commands do not line-wrap.
        let ws = libc::winsize {
            ws_row: PTY_ROWS,
            ws_col: PTY_COLS,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let _ = libc::ioctl(fd, libc::TIOCSWINSZ, &ws);
    }
    Ok(())
}

fn send_signal(pid: u32, sig: i32) {
    unsafe {
        let _ = libc::kill(pid as libc::pid_t, sig);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_pty_path_from_zephyr_announcement() {
        assert_eq!(
            extract_pty_path("uart_0 connected to pseudotty: /dev/pts/14"),
            Some("/dev/pts/14".to_string())
        );
        assert_eq!(extract_pty_path("unrelated line"), None);
    }

    #[test]
    fn strips_ansi_escapes_and_cr() {
        let raw = "\x1b[1;32muart:~$ \x1b[mhello\r\n";
        assert_eq!(strip_ansi_and_cr(raw), "uart:~$ hello\n");
    }

    #[test]
    fn strips_ansi_escapes_split_across_chunks() {
        let mut stripper = AnsiStripper::new();
        let chunks = [
            "\x1b",
            "[1",
            ";32muart:~$ \x1b[",
            "msim start\r",
            "\n\x1b[0;32",
            "muart:~$ ",
        ];
        let mut combined = String::new();
        for c in chunks {
            combined.push_str(&stripper.push(c));
        }
        assert_eq!(combined, "uart:~$ sim start\nuart:~$ ");
    }

    #[test]
    fn extract_response_handles_wrapped_or_long_echo() {
        let long_cmd =
            "sim start very-long-endpoint-name-0123456789-abcdef0123456789 coap://127.0.0.1:5683 1";
        // Simulate 80-column wrapped echo where exact command string never appears contiguously.
        let buf = "sim start very-long-endpoint-name-0123456789-abcdef0123456789 coap://127.0.0.\n1:5683 1\nOK\nuart:~$ ";
        let resp = extract_response(buf, long_cmd, DEFAULT_PROMPT).expect("should match prompt");
        assert!(resp.contains("OK"));
    }

    #[tokio::test]
    async fn resolves_localhost_to_ipv4() {
        let resolved = resolve_server_uri_ipv4("coap://localhost:5683")
            .await
            .unwrap();
        assert_eq!(resolved, "coap://127.0.0.1:5683");

        let passthrough = resolve_server_uri_ipv4("coap://127.0.0.1:5683")
            .await
            .unwrap();
        assert_eq!(passthrough, "coap://127.0.0.1:5683");
    }
}
