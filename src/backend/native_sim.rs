// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! `NativeSimBackend`: supervises Zephyr `native_sim` processes over their
//! pseudo-terminal shell via a single per-endpoint supervisor task.

use crate::backend::{
    DeviceBackend, DeviceMode, DeviceSpec, EndpointSnapshot, ExecResult, NetOwner,
};
use crate::config::parse_server_uri;
use crate::error::FleetSimError;
use crate::events::{EventCategory, EventLog, EventPhase};
use crate::faults::FaultEngine;
use crate::logs::{LogRotationConfig, SharedLogWriter};
use crate::proxy::UdpFaultProxy;
use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use serde_json::json;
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
use tokio::sync::{mpsc, oneshot, Mutex, Notify, RwLock};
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
#[derive(Clone)]
pub struct NativeSimBackendConfig {
    pub online_binary: PathBuf,
    pub queue_binary: PathBuf,
    pub shell_prefix: String,
    pub run_dir: PathBuf,
    pub state_dir: PathBuf,
    pub certs_dir: Option<PathBuf>,
    pub tls_server_name: Option<String>,
    pub log_rotation: LogRotationConfig,
    pub event_log: EventLog,
    pub fault_engine: Option<FaultEngine>,
    pub udp_proxy: Option<Arc<UdpFaultProxy>>,
}

enum SupervisorCmd {
    Restart,
    Stop,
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
    cert_dir: Option<PathBuf>,
    tls_server_name: StdMutex<Option<String>>,
    log_path: PathBuf,
    resolved_server_uri: StdMutex<String>,
    shell_prefix: String,
    process_log: SharedLogWriter,
    shell_log: SharedLogWriter,
    event_log: EventLog,
    fault_engine: Option<FaultEngine>,
    /// Serializes shell commands and process restarts for this endpoint.
    shell_lock: Mutex<Option<Arc<NativeSimShell>>>,
    /// Last applied M2c-3 firmware fault shell commands on the live process (`None` = unknown, B75).
    applied_fw_faults: StdMutex<Option<Vec<String>>>,
    /// Latched `fota_rollback` fault ID captured at `FOTA reboot requested` and preserved across reboot (B79).
    pending_rollback_fault_id: StdMutex<Option<String>>,
    /// Command channel to this endpoint's single supervisor task (B20).
    cmd_tx: StdMutex<Option<mpsc::UnboundedSender<SupervisorCmd>>>,
    pid: StdMutex<Option<u32>>,
    /// Owner of current simulated network-down state (B32).
    net_owner: StdMutex<Option<NetOwner>>,
    /// Fault ID of an injected `crash_loop` kill so it does not exhaust crash retries (B39, B41).
    injected_kill_fault_id: StdMutex<Option<String>>,
    last_ack_at: StdMutex<Option<String>>,
    starting: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
    registered: Arc<AtomicBool>,
    net_down: Arc<AtomicBool>,
    fota_reboot_pending: Arc<AtomicBool>,
    device_reboot_pending: Arc<AtomicBool>,
    fota_reboots: Arc<AtomicU64>,
    crashes: Arc<AtomicU64>,
    telemetry_queued: Arc<AtomicU64>,
    telemetry_acked: Arc<AtomicU64>,
    telemetry_rejected: Arc<AtomicU64>,
    telemetry_timed_out: Arc<AtomicU64>,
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

    fn create_node(
        &self,
        spec: DeviceSpec,
        server_uri: String,
    ) -> Result<Arc<NativeSimNode>, FleetSimError> {
        let binary = match spec.mode {
            DeviceMode::U => self.cfg.online_binary.clone(),
            DeviceMode::UQ => self.cfg.queue_binary.clone(),
        };
        let state_dir = self.cfg.state_dir.join(&spec.endpoint);
        fs::create_dir_all(&state_dir)?;

        let cert_dir = self
            .cfg
            .certs_dir
            .as_ref()
            .map(|root| root.join(&spec.endpoint));

        let log_path = self.cfg.run_dir.join(format!("{}.log", spec.endpoint));
        let process_log = SharedLogWriter::new(log_path.clone(), self.cfg.log_rotation)?;
        let shell_log = SharedLogWriter::new(
            self.cfg
                .run_dir
                .join(format!("{}-shell.log", spec.endpoint)),
            self.cfg.log_rotation,
        )?;

        Ok(Arc::new(NativeSimNode {
            spec,
            binary,
            state_dir,
            cert_dir,
            tls_server_name: StdMutex::new(self.cfg.tls_server_name.clone()),
            log_path,
            resolved_server_uri: StdMutex::new(server_uri),
            shell_prefix: self.cfg.shell_prefix.clone(),
            process_log,
            shell_log,
            event_log: self.cfg.event_log.clone(),
            fault_engine: self.cfg.fault_engine.clone(),
            shell_lock: Mutex::new(None),
            applied_fw_faults: StdMutex::new(Some(Vec::new())),
            pending_rollback_fault_id: StdMutex::new(None),
            cmd_tx: StdMutex::new(None),
            pid: StdMutex::new(None),
            net_owner: StdMutex::new(None),
            injected_kill_fault_id: StdMutex::new(None),
            last_ack_at: StdMutex::new(None),
            starting: Arc::new(AtomicBool::new(true)),
            alive: Arc::new(AtomicBool::new(false)),
            registered: Arc::new(AtomicBool::new(false)),
            net_down: Arc::new(AtomicBool::new(false)),
            fota_reboot_pending: Arc::new(AtomicBool::new(false)),
            device_reboot_pending: Arc::new(AtomicBool::new(false)),
            fota_reboots: Arc::new(AtomicU64::new(0)),
            crashes: Arc::new(AtomicU64::new(0)),
            telemetry_queued: Arc::new(AtomicU64::new(0)),
            telemetry_acked: Arc::new(AtomicU64::new(0)),
            telemetry_rejected: Arc::new(AtomicU64::new(0)),
            telemetry_timed_out: Arc::new(AtomicU64::new(0)),
            telemetry_failed: Arc::new(AtomicU64::new(0)),
            supports_combined_telemetry: Arc::new(AtomicBool::new(true)),
            stopping: Arc::clone(&self.stopping),
        }))
    }
}

#[async_trait]
impl DeviceBackend for NativeSimBackend {
    fn name(&self) -> &'static str {
        "native_sim"
    }

    /// B21: Pre-populate all configured endpoints in `starting` state before launch.
    async fn pre_register_endpoints(&self, specs: &[DeviceSpec]) -> Result<(), FleetSimError> {
        let mut nodes = self.nodes.write().await;
        let mut order = self.order.write().await;
        for spec in specs {
            if !nodes.contains_key(&spec.endpoint) {
                let node = self.create_node(spec.clone(), String::new())?;
                nodes.insert(spec.endpoint.clone(), node);
                order.push(spec.endpoint.clone());
            }
        }
        Ok(())
    }

    async fn start_device(&self, spec: DeviceSpec, server_uri: &str) -> Result<(), FleetSimError> {
        let (resolved_uri, effective_tls_name) = if let Some(ref proxy) = self.cfg.udp_proxy {
            let parsed = parse_server_uri(server_uri)?;
            let local_port = proxy.register_endpoint(&spec.endpoint).await?;
            // B19 preservation: when proxying coaps:// over 127.0.0.1:<local_port>,
            // ensure FN_FLEETSIM_TLS_SERVER_NAME is set to the real server hostname.
            let tls_name = if parsed.scheme == "coaps" {
                self.cfg
                    .tls_server_name
                    .clone()
                    .or_else(|| Some(parsed.host.clone()))
            } else {
                self.cfg.tls_server_name.clone()
            };
            (
                format!("{}://127.0.0.1:{local_port}", parsed.scheme),
                tls_name,
            )
        } else {
            (
                resolve_server_uri_for_client(server_uri).await?,
                self.cfg.tls_server_name.clone(),
            )
        };

        let node = match self.get_node(&spec.endpoint).await {
            Some(existing) => {
                if let Ok(mut u) = existing.resolved_server_uri.lock() {
                    *u = resolved_uri;
                }
                if let Ok(mut sni) = existing.tls_server_name.lock() {
                    *sni = effective_tls_name;
                }
                existing
            }
            None => {
                let created = self.create_node(spec.clone(), resolved_uri)?;
                if let Ok(mut sni) = created.tls_server_name.lock() {
                    *sni = effective_tls_name;
                }
                {
                    let mut map = self.nodes.write().await;
                    map.insert(spec.endpoint.clone(), Arc::clone(&created));
                }
                {
                    let mut order = self.order.write().await;
                    order.push(spec.endpoint.clone());
                }
                created
            }
        };

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        if let Ok(mut guard) = node.cmd_tx.lock() {
            *guard = Some(cmd_tx);
        }

        let spawn_res = spawn_and_start_instance(&node, 1).await;
        node.starting.store(false, Ordering::Release);

        match spawn_res {
            Ok(spawned) => {
                {
                    let mut guard = node.shell_lock.lock().await;
                    *guard = Some(Arc::clone(&spawned.shell));
                }
                node.event_log.record(
                    Some(&spec.endpoint),
                    EventCategory::Lifecycle,
                    EventPhase::Applied,
                    json!({"event": "endpoint_started", "mode": format!("{:?}", spec.mode), "cohort": spec.cohort}),
                );

                // B20: Single supervisor task owns all subsequent restarts & backoff.
                let sup_node = Arc::clone(&node);
                tokio::spawn(async move {
                    supervise_node(sup_node, Some(spawned.child), cmd_rx).await;
                });
                Ok(())
            }
            Err(err) => {
                // Still spawn the idle supervisor so a later manual `restart` uses the same single owner.
                let sup_node = Arc::clone(&node);
                tokio::spawn(async move {
                    supervise_node(sup_node, None, cmd_rx).await;
                });
                Err(err)
            }
        }
    }

    async fn send_telemetry(
        &self,
        endpoint: &str,
        readings: &[(&str, f64)],
    ) -> Result<bool, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Ok(false);
        };
        if node.net_down.load(Ordering::Acquire)
            || !node.alive.load(Ordering::Acquire)
            || !node.registered.load(Ordering::Acquire)
        {
            return Ok(false);
        }

        let guard = node.shell_lock.lock().await;
        if node.net_down.load(Ordering::Acquire)
            || !node.alive.load(Ordering::Acquire)
            || !node.registered.load(Ordering::Acquire)
        {
            return Ok(false);
        }
        let Some(shell) = guard.as_ref() else {
            return Ok(false);
        };

        match send_readings_over_shell(&node, shell, readings).await {
            Ok(()) => {
                node.telemetry_queued.fetch_add(1, Ordering::AcqRel);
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
        readings: Option<&[(&str, f64)]>,
    ) -> Result<bool, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Ok(false);
        };
        if node.spec.mode != DeviceMode::UQ
            || node.net_down.load(Ordering::Acquire)
            || !node.alive.load(Ordering::Acquire)
            || !node.registered.load(Ordering::Acquire)
        {
            return Ok(false);
        }

        let guard = node.shell_lock.lock().await;
        if node.net_down.load(Ordering::Acquire)
            || !node.alive.load(Ordering::Acquire)
            || !node.registered.load(Ordering::Acquire)
        {
            return Ok(false);
        }
        let Some(shell) = guard.as_ref() else {
            return Ok(false);
        };

        shell.command("lwm2m update", CMD_TIMEOUT, true).await?;
        if let Some(items) = readings {
            match send_readings_over_shell(&node, shell, items).await {
                Ok(()) => {
                    node.telemetry_queued.fetch_add(1, Ordering::AcqRel);
                }
                Err(err) => {
                    node.telemetry_failed.fetch_add(1, Ordering::AcqRel);
                    return Err(err);
                }
            }
        }
        Ok(true)
    }

    /// B32: Track desired network state owner (`Churn` vs `Manual`) so neither clobbers the other.
    async fn set_network_down(
        &self,
        endpoint: &str,
        down: bool,
        owner: NetOwner,
    ) -> Result<bool, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Err(FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "unknown endpoint".into(),
            });
        };

        // Check owner policy before touching the shell.
        {
            let cur_owner = node.net_owner.lock().ok().and_then(|g| *g);
            if owner == NetOwner::Churn {
                if cur_owner == Some(NetOwner::Manual) {
                    return Ok(false);
                }
                if !down && cur_owner != Some(NetOwner::Churn) {
                    return Ok(false);
                }
            }
        }

        if !node.alive.load(Ordering::Acquire) {
            if owner == NetOwner::Manual {
                if let Ok(mut g) = node.net_owner.lock() {
                    *g = if down { Some(NetOwner::Manual) } else { None };
                }
                // B46: Queuing manual `net down` on a dead endpoint succeeds (applies at next start).
                return Ok(down);
            } else if !down {
                node.net_down.store(false, Ordering::Release);
                if let Ok(mut g) = node.net_owner.lock() {
                    if *g == Some(NetOwner::Churn) {
                        *g = None;
                    }
                }
            }
            return Ok(false);
        }

        let guard = node.shell_lock.lock().await;
        if !node.alive.load(Ordering::Acquire) {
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
        if let Ok(mut g) = node.net_owner.lock() {
            *g = if down { Some(owner) } else { None };
        }
        if down {
            // B24: Emit registration cleared event whenever registered transitions true -> false.
            clear_registered(&node, "net_down");
        }
        Ok(true)
    }

    /// B20: Route all manual restarts through the endpoint's single supervisor channel.
    async fn restart_endpoint(&self, endpoint: &str) -> Result<(), FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Err(FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "unknown endpoint".into(),
            });
        };
        let tx = node
            .cmd_tx
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .ok_or_else(|| FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "endpoint is still starting; retry after startup completes".into(),
            })?;
        tx.send(SupervisorCmd::Restart)
            .map_err(|_| FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "endpoint supervisor is no longer running".into(),
            })?;
        Ok(())
    }

    async fn kill_endpoint(
        &self,
        endpoint: &str,
        fault_id: Option<&str>,
    ) -> Result<bool, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Err(FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "unknown endpoint".into(),
            });
        };
        if !node.alive.load(Ordering::Acquire) {
            return Ok(false);
        }
        if let Ok(mut g) = node.injected_kill_fault_id.lock() {
            *g = fault_id.map(str::to_string);
        }
        if let Ok(guard) = node.pid.lock() {
            if let Some(pid) = *guard {
                send_signal(pid, libc::SIGKILL);
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn exec_command(
        &self,
        endpoint: &str,
        command: &str,
    ) -> Result<ExecResult, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Err(FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "unknown endpoint".into(),
            });
        };
        if !node.alive.load(Ordering::Acquire) {
            return Err(FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "endpoint is not alive".into(),
            });
        }
        let guard = node.shell_lock.lock().await;
        let Some(shell) = guard.as_ref() else {
            return Err(FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "endpoint shell unavailable".into(),
            });
        };
        let lines = shell.command(command, CMD_TIMEOUT, false).await?;
        let ok = !lines.iter().any(|l| is_shell_error(l));
        Ok(ExecResult { ok, lines })
    }

    async fn read_logs(&self, endpoint: &str, lines: usize) -> Result<Vec<String>, FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Err(FleetSimError::Backend {
                endpoint: endpoint.to_string(),
                message: "unknown endpoint".into(),
            });
        };
        let content = fs::read_to_string(&node.log_path).unwrap_or_default();
        let all_lines: Vec<String> = content.lines().map(str::to_string).collect();
        if lines == 0 || all_lines.len() <= lines {
            Ok(all_lines)
        } else {
            Ok(all_lines[all_lines.len() - lines..].to_vec())
        }
    }

    async fn sync_firmware_faults(
        &self,
        endpoint: &str,
        desired_cmds: &[String],
    ) -> Result<(), FleetSimError> {
        let Some(node) = self.get_node(endpoint).await else {
            return Ok(());
        };
        if !node.alive.load(Ordering::Acquire) {
            return Ok(());
        }
        let already_matches = node
            .applied_fw_faults
            .lock()
            .ok()
            .is_some_and(|g| g.as_deref() == Some(desired_cmds));
        if already_matches {
            return Ok(());
        }

        let guard = node.shell_lock.lock().await;
        if !node.alive.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(shell) = guard.as_ref() else {
            return Ok(());
        };

        // B75: Snapshot previous state and immediately mark unknown (`None`) before sending any
        // shell command so any error/timeout leaves state unknown and forces a clear+reapply.
        let prev_opt = {
            let mut g = node
                .applied_fw_faults
                .lock()
                .map_err(|_| FleetSimError::Backend {
                    endpoint: endpoint.to_string(),
                    message: "applied_fw_faults lock poisoned".into(),
                })?;
            if g.as_deref() == Some(desired_cmds) {
                return Ok(());
            }
            g.take()
        };

        // B74: If previous state is known and `desired_cmds` is a superset of `prev` (no fault
        // removed or modified), send only the newly added commands (plus any later same-slot
        // command to preserve last-ID precedence) — NEVER `fault clear`.
        let is_superset = prev_opt
            .as_ref()
            .is_some_and(|prev| prev.iter().all(|p| desired_cmds.contains(p)));

        if let (true, Some(prev)) = (is_superset, prev_opt.as_ref()) {
            let mut touched_slots: Vec<&str> = Vec::new();
            for subcmd in desired_cmds {
                let slot = firmware_fault_slot(subcmd);
                let is_new = !prev.contains(subcmd);
                if is_new || touched_slots.contains(&slot) {
                    let full_cmd = format!("{} {subcmd}", node.shell_prefix);
                    shell.command(&full_cmd, CMD_TIMEOUT, true).await?;
                    if is_new && !touched_slots.contains(&slot) {
                        touched_slots.push(slot);
                    }
                }
            }
        } else {
            // B75: Unknown state (`None`) or a removal/modification -> always clear first.
            let clear_cmd = format!("{} fault clear", node.shell_prefix);
            shell.command(&clear_cmd, CMD_TIMEOUT, true).await?;
            for subcmd in desired_cmds {
                let full_cmd = format!("{} {subcmd}", node.shell_prefix);
                shell.command(&full_cmd, CMD_TIMEOUT, true).await?;
            }
        }

        if let Ok(mut g) = node.applied_fw_faults.lock() {
            *g = Some(desired_cmds.to_vec());
        }
        Ok(())
    }

    async fn snapshots(&self) -> Vec<EndpointSnapshot> {
        let order = self.order.read().await;
        let nodes = self.nodes.read().await;
        order
            .iter()
            .filter_map(|ep| nodes.get(ep))
            .map(|n| {
                let queued = n.telemetry_queued.load(Ordering::Acquire);
                EndpointSnapshot {
                    endpoint: n.spec.endpoint.clone(),
                    mode: n.spec.mode,
                    cohort: n.spec.cohort.clone(),
                    tags: n.spec.tags.clone(),
                    starting: n.starting.load(Ordering::Acquire),
                    alive: n.alive.load(Ordering::Acquire),
                    registered: n.registered.load(Ordering::Acquire),
                    net_down: n.net_down.load(Ordering::Acquire),
                    fw_version: read_persisted_fw_version(&n.state_dir),
                    fota_reboots: n.fota_reboots.load(Ordering::Acquire),
                    crashes: n.crashes.load(Ordering::Acquire),
                    telemetry_sent: queued,
                    telemetry_failed: n.telemetry_failed.load(Ordering::Acquire),
                    telemetry_queued: queued,
                    telemetry_acked: n.telemetry_acked.load(Ordering::Acquire),
                    telemetry_rejected: n.telemetry_rejected.load(Ordering::Acquire),
                    telemetry_timed_out: n.telemetry_timed_out.load(Ordering::Acquire),
                    last_ack_at: n.last_ack_at.lock().ok().and_then(|g| g.clone()),
                }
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
            if let Ok(guard) = node.cmd_tx.lock() {
                if let Some(ref tx) = *guard {
                    let _ = tx.send(SupervisorCmd::Stop);
                }
            }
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
            node.starting.store(false, Ordering::Release);
            node.alive.store(false, Ordering::Release);
            clear_registered(node, "fleet_stop");
            let mut shell_guard = node.shell_lock.lock().await;
            if let Some(shell) = shell_guard.take() {
                shell.notify.notify_waiters();
            }
        }

        Ok(())
    }
}

fn firmware_fault_slot(subcmd: &str) -> &str {
    if subcmd.starts_with("fault coap-error") {
        "coap"
    } else if subcmd.starts_with("fault fota-") {
        "fota"
    } else {
        subcmd
    }
}

fn clear_registered(node: &NativeSimNode, reason: &str) {
    if node.registered.swap(false, Ordering::AcqRel) {
        node.event_log.record(
            Some(&node.spec.endpoint),
            EventCategory::Registration,
            EventPhase::Cleared,
            json!({"reason": reason}),
        );
    }
}

fn touch_last_ack(last_ack: &StdMutex<Option<String>>) {
    if let Ok(mut guard) = last_ack.lock() {
        *guard = Some(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true));
    }
}

async fn send_readings_over_shell(
    node: &NativeSimNode,
    shell: &NativeSimShell,
    readings: &[(&str, f64)],
) -> Result<(), FleetSimError> {
    if readings.is_empty() {
        return Ok(());
    }

    if readings.len() == 2
        && readings[0].0 == "3303/0/5700"
        && readings[1].0 == "3304/0/5700"
        && node.supports_combined_telemetry.load(Ordering::Acquire)
    {
        let cmd = format!(
            "{} telemetry {:.2} {:.2}",
            node.shell_prefix, readings[0].1, readings[1].1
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

    let mut paths = Vec::with_capacity(readings.len());
    for (path, val) in readings {
        shell
            .command(
                &format!("lwm2m write {path} -f {val:.2}"),
                CMD_TIMEOUT,
                true,
            )
            .await?;
        paths.push(*path);
    }
    shell
        .command(
            &format!("lwm2m send {}", paths.join(" ")),
            CMD_TIMEOUT,
            true,
        )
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

fn clear_node_process_state(node: &NativeSimNode, reason: &str) {
    node.alive.store(false, Ordering::Release);
    clear_registered(node, reason);
    if let Ok(mut guard) = node.pid.lock() {
        *guard = None;
    }
}

async fn cleanup_failed_child(node: &NativeSimNode, mut child: Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
    clear_node_process_state(node, "start_failed");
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

    let server_uri = node
        .resolved_server_uri
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default();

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

    if let Some(ref cert_dir) = node.cert_dir {
        cmd.env("FN_FLEETSIM_CERT_DIR", cert_dir);
    }
    if let Some(tls_name) = node.tls_server_name.lock().ok().and_then(|g| g.clone()) {
        cmd.env("FN_FLEETSIM_TLS_SERVER_NAME", tls_name);
    }
    if let Some(ref model) = node.spec.model_number {
        cmd.env("FN_FLEETSIM_MODEL_NUMBER", model);
    }
    if let Some(ref hw) = node.spec.hw_version {
        cmd.env("FN_FLEETSIM_HW_VERSION", hw);
    }

    unsafe {
        cmd.pre_exec(|| {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = cmd.spawn().map_err(|e| {
        clear_node_process_state(node, "spawn_failed");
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
    if let Ok(mut g) = node.applied_fw_faults.lock() {
        *g = Some(Vec::new());
    }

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

    {
        let node_ref = Arc::clone(node);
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
                        node_ref.process_log.write_line_async(line).await;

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
                        handle_stdout_markers(&node_ref, line).await;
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

    if let Err(err) = run_startup_shell_cmd(node, &shell, &mut child, "", BOOT_TIMEOUT, false).await
    {
        cleanup_failed_child(node, child).await;
        return Err(err);
    }

    let rng_skip =
        ((node.spec.rng_skip as u64 + (boot_count.saturating_sub(1) as u64) * 16) % 1024).max(1);
    let start_cmd = format!(
        "{} start {} {} {}",
        node.shell_prefix, node.spec.endpoint, server_uri, rng_skip
    );
    if let Err(err) = run_startup_shell_cmd(
        node,
        &shell,
        &mut child,
        &start_cmd,
        START_CMD_TIMEOUT,
        true,
    )
    .await
    {
        cleanup_failed_child(node, child).await;
        return Err(err);
    }

    // B32: Re-apply manual `net down` if endpoint was manually taken down before restart.
    let manually_down = node
        .net_owner
        .lock()
        .ok()
        .map(|g| *g == Some(NetOwner::Manual))
        .unwrap_or(false);
    if manually_down {
        let down_cmd = format!("{} net down", node.shell_prefix);
        if shell.command(&down_cmd, CMD_TIMEOUT, true).await.is_ok() {
            node.net_down.store(true, Ordering::Release);
            clear_registered(node, "manual_net_down_reapplied");
        }
    }

    Ok(SpawnedInstance { child, shell })
}

/// B42: Race startup shell commands against `child.wait()` so a crash during startup
/// is detected immediately instead of waiting for the full 15s shell timeout.
async fn run_startup_shell_cmd(
    node: &NativeSimNode,
    shell: &NativeSimShell,
    child: &mut Child,
    cmd: &str,
    cmd_timeout: Duration,
    check_errors: bool,
) -> Result<Vec<String>, FleetSimError> {
    tokio::select! {
        res = shell.command(cmd, cmd_timeout, check_errors) => res,
        status = child.wait() => {
            clear_node_process_state(node, "startup_exit");
            let desc = match status {
                Ok(st) => format!("{st}"),
                Err(e) => format!("wait error: {e}"),
            };
            Err(FleetSimError::Backend {
                endpoint: node.spec.endpoint.clone(),
                message: format!("process exited ({desc}) while running startup command '{cmd}'"),
            })
        }
    }
}

async fn handle_stdout_markers(node: &NativeSimNode, raw_line: &str) {
    // B40: Strip ANSI color escapes before parsing lifecycle, telemetry, and FOTA markers.
    let clean = strip_ansi_and_cr(raw_line);
    let line = clean.as_str();
    let endpoint = &node.spec.endpoint;

    if line.contains("Registration complete") || line.contains("Registration update complete") {
        touch_last_ack(&node.last_ack_at);
        let prev = node.registered.swap(true, Ordering::AcqRel);
        if !prev {
            node.event_log.record(
                Some(endpoint),
                EventCategory::Registration,
                EventPhase::Observed,
                json!({"state": "registered"}),
            );
        }
    } else if let Some(reason) = detect_registration_loss(line) {
        clear_registered(node, reason);
    }

    // B22 & B33: Telemetry confirmation callbacks from sensors.c.
    if line.contains("Telemetry send ack") {
        node.telemetry_acked.fetch_add(1, Ordering::AcqRel);
        touch_last_ack(&node.last_ack_at);
    } else if line.contains("Telemetry send rejected") {
        node.telemetry_rejected.fetch_add(1, Ordering::AcqRel);
    } else if line.contains("Telemetry send timeout") {
        node.telemetry_timed_out.fetch_add(1, Ordering::AcqRel);
    }

    // B24: Structured FOTA lifecycle events from fota.c.
    if let Some(idx) = line.find("FOTA download started") {
        let kv = parse_kv_pairs(&line[idx + "FOTA download started".len()..]);
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fota,
            EventPhase::Applied,
            json!({"event": "download_started", "uri": kv.get("uri")}),
        );
    } else if let Some(idx) = line.find("FOTA download failed") {
        let kv = parse_kv_pairs(&line[idx + "FOTA download failed".len()..]);
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fota,
            EventPhase::Observed,
            json!({"event": "download_failed", "uri": kv.get("uri"), "result": kv.get("result")}),
        );
    } else if let Some(idx) = line.find("FOTA download complete") {
        let kv = parse_kv_pairs(&line[idx + "FOTA download complete".len()..]);
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fota,
            EventPhase::Observed,
            json!({"event": "download_complete", "uri": kv.get("uri"), "bytes": kv.get("bytes")}),
        );
    } else if let Some(idx) = line.find("FOTA update applied") {
        let kv = parse_kv_pairs(&line[idx + "FOTA update applied".len()..]);
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fota,
            EventPhase::Observed,
            json!({"event": "update_applied", "version": kv.get("version"), "result": kv.get("result")}),
        );
    }

    // M2c-3: Firmware fault observed markers (`fota-stall`, `fota-corrupt`, `fota-rollback`, `coap-error`).
    if let Some(idx) = line.find("FOTA fault triggered") {
        let kv = parse_kv_pairs(&line[idx + "FOTA fault triggered".len()..]);
        let kind_str = kv.get("kind").map(String::as_str).unwrap_or("");
        let kind_name = match kind_str {
            "stall" => "fota_stall",
            "corrupt" => "fota_corrupt",
            other => other,
        };
        let fault_id = node
            .fault_engine
            .as_ref()
            .and_then(|fe| fe.active_fault_id(endpoint, kind_name));
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fault,
            EventPhase::Observed,
            json!({
                "fault_id": fault_id,
                "action": "fota_fault_triggered",
                "kind": kind_str,
            }),
        );
    } else if let Some(idx) = line.find("FOTA rollback triggered") {
        let kv = parse_kv_pairs(&line[idx + "FOTA rollback triggered".len()..]);
        // B79: Prefer fault_id latched at `FOTA reboot requested` so attribution survives TTL expiry
        // or fw_versions selector changes across the reboot.
        let latched_id = node
            .pending_rollback_fault_id
            .lock()
            .ok()
            .and_then(|mut g| g.take());
        let fault_id = latched_id.or_else(|| {
            node.fault_engine
                .as_ref()
                .and_then(|fe| fe.active_fault_id(endpoint, "fota_rollback"))
        });
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fault,
            EventPhase::Observed,
            json!({
                "fault_id": fault_id,
                "action": "fota_rollback_triggered",
                "from": kv.get("from"),
                "to": kv.get("to"),
            }),
        );
    } else if let Some(idx) = line.find("CoAP fault triggered") {
        let kv = parse_kv_pairs(&line[idx + "CoAP fault triggered".len()..]);
        let fault_id = node
            .fault_engine
            .as_ref()
            .and_then(|fe| fe.active_fault_id(endpoint, "coap_error"));
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fault,
            EventPhase::Observed,
            json!({
                "fault_id": fault_id,
                "action": "coap_error_triggered",
                "code": kv.get("code"),
            }),
        );
    }

    if let Some(idx) = line.find("FOTA reboot requested") {
        node.fota_reboot_pending.store(true, Ordering::SeqCst);
        // B79: Latch active `fota_rollback` fault_id before the reboot starts.
        if let Some(fid) = node
            .fault_engine
            .as_ref()
            .and_then(|fe| fe.active_fault_id(endpoint, "fota_rollback"))
        {
            if let Ok(mut g) = node.pending_rollback_fault_id.lock() {
                *g = Some(fid);
            }
        }
        let kv = parse_kv_pairs(&line[idx + "FOTA reboot requested".len()..]);
        node.event_log.record(
            Some(endpoint),
            EventCategory::Fota,
            EventPhase::Observed,
            json!({
                "event": "reboot_requested",
                "old_version": kv.get("old"),
                "new_version": kv.get("new"),
            }),
        );
        node.process_log
            .write_line_async(&format!(
                "[fn_fleetsim] {endpoint}: FOTA reboot requested, will restart on exit"
            ))
            .await;
    }
    if line.contains("Device reboot requested") {
        node.device_reboot_pending.store(true, Ordering::SeqCst);
        node.event_log.record(
            Some(endpoint),
            EventCategory::Lifecycle,
            EventPhase::Observed,
            json!({"event": "device_reboot_requested"}),
        );
        node.process_log
            .write_line_async(&format!(
                "[fn_fleetsim] {endpoint}: device reboot requested, will restart on exit"
            ))
            .await;
    }
}

fn parse_kv_pairs(rest: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for token in rest.split_whitespace() {
        if let Some((k, v)) = token.split_once('=') {
            map.insert(k.to_string(), v.to_string());
        }
    }
    map
}

fn detect_registration_loss(line: &str) -> Option<&'static str> {
    if line.contains("Registration failed") {
        Some("registration_failed")
    } else if line.contains("Registration disconnected") {
        Some("disconnected")
    } else if line.contains("Registration deregistered") {
        Some("deregistered")
    } else if line.contains("Network error") {
        Some("network_error")
    } else {
        None
    }
}

/// B20 & B23: Single supervisor per endpoint owning all spawns, manual restarts, and crash backoff.
async fn supervise_node(
    node: Arc<NativeSimNode>,
    mut current_child: Option<Child>,
    mut cmd_rx: mpsc::UnboundedReceiver<SupervisorCmd>,
) {
    let mut boot_count: u32 = if current_child.is_some() { 1 } else { 0 };
    let mut consecutive_crashes: u32 = 0;
    let mut started_at = Instant::now();

    loop {
        if node.stopping.load(Ordering::Acquire) {
            return;
        }

        // Wait either for the running child to exit or for a manual Restart/Stop command.
        let mut manual_restart = false;
        let exit_status = if let Some(ref mut child) = current_child {
            tokio::select! {
                status = child.wait() => Some(status),
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(SupervisorCmd::Restart) => {
                            manual_restart = true;
                            if let Ok(guard) = node.pid.lock() {
                                if let Some(pid) = *guard {
                                    send_signal(pid, libc::SIGTERM);
                                }
                            }
                            let res = match timeout(Duration::from_secs(3), child.wait()).await {
                                Ok(s) => s,
                                Err(_) => {
                                    let _ = child.kill().await;
                                    child.wait().await
                                }
                            };
                            Some(res)
                        }
                        Some(SupervisorCmd::Stop) | None => {
                            // B43: Terminate and reap child promptly on Stop so stop_all() finishes fast.
                            if let Ok(guard) = node.pid.lock() {
                                if let Some(pid) = *guard {
                                    send_signal(pid, libc::SIGTERM);
                                }
                            }
                            if timeout(Duration::from_secs(1), child.wait()).await.is_err() {
                                let _ = child.kill().await;
                                let _ = child.wait().await;
                            }
                            clear_node_process_state(&node, "fleet_stop");
                            return;
                        }
                    }
                }
            }
        } else {
            // No child running (failed initial start or gave up after crashes): wait for manual Restart.
            match cmd_rx.recv().await {
                Some(SupervisorCmd::Restart) => {
                    manual_restart = true;
                    consecutive_crashes = 0;
                    None
                }
                Some(SupervisorCmd::Stop) | None => return,
            }
        };

        // Child has exited (or none was running).
        current_child = None;
        let is_fota = node.fota_reboot_pending.swap(false, Ordering::SeqCst);
        let is_device_reboot = node.device_reboot_pending.swap(false, Ordering::SeqCst);
        let injected_fault_id = node
            .injected_kill_fault_id
            .lock()
            .ok()
            .and_then(|mut g| g.take());

        let clear_reason = if node.stopping.load(Ordering::Acquire) {
            "fleet_stop"
        } else if is_fota {
            "fota_reboot"
        } else if is_device_reboot {
            "device_reboot"
        } else if manual_restart {
            "manual_restart"
        } else if injected_fault_id.is_some() {
            "injected_crash"
        } else {
            "crash"
        };
        clear_node_process_state(&node, clear_reason);

        {
            let mut shell_guard = node.shell_lock.lock().await;
            if let Some(shell) = shell_guard.take() {
                shell.notify.notify_waiters();
            }
        }

        if node.stopping.load(Ordering::Acquire) {
            return;
        }

        let mut restart_reason = if is_fota {
            consecutive_crashes = 0;
            node.fota_reboots.fetch_add(1, Ordering::AcqRel);
            "FOTA reboot"
        } else if is_device_reboot {
            consecutive_crashes = 0;
            "device reboot (3/0/4)"
        } else if manual_restart {
            consecutive_crashes = 0;
            "manual restart"
        } else if let Some(ref fid) = injected_fault_id {
            // B39 & B41: Injected crash_loop kills log `injected: true` + `fault_id`
            // and do NOT exhaust the consecutive crash-limit counter.
            let total_crashes = node.crashes.fetch_add(1, Ordering::AcqRel) + 1;
            let status_desc = match exit_status {
                Some(Ok(st)) => format!("{st}"),
                Some(Err(e)) => format!("wait error: {e}"),
                None => "unknown".to_string(),
            };
            node.event_log.record(
                Some(&node.spec.endpoint),
                EventCategory::Crash,
                EventPhase::Observed,
                json!({
                    "exit_status": status_desc,
                    "total_crashes": total_crashes,
                    "injected": true,
                    "fault_id": fid,
                }),
            );
            "injected crash_loop"
        } else {
            if started_at.elapsed() >= Duration::from_secs(HEALTHY_UPTIME_RESET_SECS) {
                consecutive_crashes = 0;
            }
            consecutive_crashes = consecutive_crashes.saturating_add(1);
            let total_crashes = node.crashes.fetch_add(1, Ordering::AcqRel) + 1;
            let status_desc = match exit_status {
                Some(Ok(st)) => format!("{st}"),
                Some(Err(e)) => format!("wait error: {e}"),
                None => "unknown".to_string(),
            };
            let msg = format!(
                "[crash] {}: unexpected exit ({status_desc}), total_crashes={total_crashes}",
                node.spec.endpoint
            );
            eprintln!("{msg}");
            node.process_log.write_line_async(&msg).await;
            node.event_log.record(
                Some(&node.spec.endpoint),
                EventCategory::Crash,
                EventPhase::Observed,
                json!({"exit_status": status_desc, "total_crashes": total_crashes}),
            );

            if consecutive_crashes > MAX_CONSECUTIVE_CRASH_RESTARTS {
                let give_up = format!(
                    "[crash] {}: exceeded max consecutive crash restarts ({MAX_CONSECUTIVE_CRASH_RESTARTS}), giving up",
                    node.spec.endpoint
                );
                eprintln!("{give_up}");
                node.process_log.write_line_async(&give_up).await;
                node.event_log.record(
                    Some(&node.spec.endpoint),
                    EventCategory::Crash,
                    EventPhase::Observed,
                    json!({"event": "giving_up", "max_restarts": MAX_CONSECUTIVE_CRASH_RESTARTS}),
                );
                // Park in child=None state so a manual `restart` can still revive it.
                continue;
            }

            let backoff_secs = (1u64 << (consecutive_crashes - 1)).min(MAX_BACKOFF_SECS);
            match wait_backoff_or_cmd(
                &node.stopping,
                &mut cmd_rx,
                Duration::from_secs(backoff_secs),
            )
            .await
            {
                BackoffWake::Stopped => return,
                BackoffWake::ManualRestart => {
                    consecutive_crashes = 0;
                    manual_restart = true;
                    "manual restart"
                }
                BackoffWake::Elapsed => "crash recovery",
            }
        };

        if (is_fota || is_device_reboot || manual_restart || injected_fault_id.is_some())
            && matches!(
                wait_backoff_or_cmd(&node.stopping, &mut cmd_rx, Duration::from_millis(100)).await,
                BackoffWake::Stopped
            )
        {
            return;
        }

        // Coalesce any duplicate queued Restart commands before spawning (B20).
        while let Ok(cmd) = cmd_rx.try_recv() {
            if matches!(cmd, SupervisorCmd::Stop) {
                return;
            }
        }

        // B23: Retry loop if spawning/restarting itself fails (treat as crash with backoff).
        loop {
            if node.stopping.load(Ordering::Acquire) {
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
                    let (cat, phase) = if is_fota {
                        (EventCategory::Fota, EventPhase::Applied)
                    } else if is_device_reboot || manual_restart {
                        (EventCategory::Lifecycle, EventPhase::Applied)
                    } else {
                        (EventCategory::Crash, EventPhase::Cleared)
                    };
                    node.event_log.record(
                        Some(&node.spec.endpoint),
                        cat,
                        phase,
                        json!({"event": "restarted", "reason": restart_reason, "boot_count": boot_count}),
                    );
                    current_child = Some(restarted.child);
                    break;
                }
                Err(err) => {
                    drop(shell_guard);
                    clear_node_process_state(&node, "restart_failed");
                    consecutive_crashes = consecutive_crashes.saturating_add(1);
                    let total_crashes = node.crashes.fetch_add(1, Ordering::AcqRel) + 1;
                    let msg = format!(
                        "[fn_fleetsim] {}: failed to restart after {restart_reason}: {err} (total_crashes={total_crashes})",
                        node.spec.endpoint
                    );
                    eprintln!("{msg}");
                    node.process_log.write_line_async(&msg).await;
                    node.event_log.record(
                        Some(&node.spec.endpoint),
                        EventCategory::Crash,
                        EventPhase::Observed,
                        json!({"event": "restart_failed", "reason": restart_reason, "error": err.to_string(), "total_crashes": total_crashes}),
                    );

                    if consecutive_crashes > MAX_CONSECUTIVE_CRASH_RESTARTS {
                        node.event_log.record(
                            Some(&node.spec.endpoint),
                            EventCategory::Crash,
                            EventPhase::Observed,
                            json!({"event": "giving_up", "max_restarts": MAX_CONSECUTIVE_CRASH_RESTARTS}),
                        );
                        break;
                    }

                    let backoff_secs = (1u64 << (consecutive_crashes - 1)).min(MAX_BACKOFF_SECS);
                    match wait_backoff_or_cmd(
                        &node.stopping,
                        &mut cmd_rx,
                        Duration::from_secs(backoff_secs),
                    )
                    .await
                    {
                        BackoffWake::Stopped => return,
                        BackoffWake::ManualRestart => {
                            consecutive_crashes = 0;
                            restart_reason = "manual restart";
                        }
                        BackoffWake::Elapsed => {
                            restart_reason = "crash recovery";
                        }
                    }
                }
            }
        }
    }
}

enum BackoffWake {
    Elapsed,
    ManualRestart,
    Stopped,
}

async fn wait_backoff_or_cmd(
    stopping: &AtomicBool,
    cmd_rx: &mut mpsc::UnboundedReceiver<SupervisorCmd>,
    dur: Duration,
) -> BackoffWake {
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        if stopping.load(Ordering::Acquire) {
            return BackoffWake::Stopped;
        }
        let step = (deadline - Instant::now()).min(Duration::from_millis(50));
        tokio::select! {
            _ = sleep(step) => {}
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(SupervisorCmd::Restart) => return BackoffWake::ManualRestart,
                    Some(SupervisorCmd::Stop) | None => return BackoffWake::Stopped,
                }
            }
        }
    }
    if stopping.load(Ordering::Acquire) {
        BackoffWake::Stopped
    } else {
        BackoffWake::Elapsed
    }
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

fn extract_response(buffer: &str, command: &str, prompt: &str) -> Option<String> {
    if command.is_empty() {
        let end = buffer.find(prompt)?;
        return Some(buffer[..end].to_string());
    }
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

/// B19: Preserve hostname for `coaps://` so Zephyr enables TLS peer/hostname verification;
/// resolve hostname to IPv4 for plain `coap://` (which has no DNS resolver).
pub async fn resolve_server_uri_for_client(server_uri: &str) -> Result<String, FleetSimError> {
    let parsed = parse_server_uri(server_uri)?;
    if parsed.scheme == "coaps" {
        return Ok(format!("coaps://{}:{}", parsed.host, parsed.port));
    }
    if parsed.host.parse::<Ipv4Addr>().is_ok() {
        return Ok(format!("coap://{}:{}", parsed.host, parsed.port));
    }

    let addrs = tokio::net::lookup_host((parsed.host.as_str(), parsed.port))
        .await
        .map_err(|source| FleetSimError::DnsResolution {
            host: parsed.host.clone(),
            source,
        })?;

    for addr in addrs {
        if let SocketAddr::V4(v4) = addr {
            return Ok(format!("coap://{}:{}", v4.ip(), parsed.port));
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
        let buf = "sim start very-long-endpoint-name-0123456789-abcdef0123456789 coap://127.0.0.\n1:5683 1\nOK\nuart:~$ ";
        let resp = extract_response(buf, long_cmd, DEFAULT_PROMPT).expect("should match prompt");
        assert!(resp.contains("OK"));
    }

    #[tokio::test]
    async fn resolves_coap_to_ipv4_and_preserves_coaps_hostname() {
        let resolved = resolve_server_uri_for_client("coap://localhost:5683")
            .await
            .unwrap();
        assert_eq!(resolved, "coap://127.0.0.1:5683");

        // B19: coaps:// must preserve hostname so Zephyr performs TLS peer verification.
        let coaps = resolve_server_uri_for_client("coaps://localhost:5684")
            .await
            .unwrap();
        assert_eq!(coaps, "coaps://localhost:5684");
    }
}
