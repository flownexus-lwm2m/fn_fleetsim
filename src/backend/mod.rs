// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Backend abstraction for simulated LwM2M endpoints.

pub mod native_sim;

use crate::error::FleetSimError;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// LwM2M binding mode of a simulated endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum DeviceMode {
    /// Always-online UDP binding (`U`).
    U,
    /// Queue Mode UDP binding (`UQ`).
    UQ,
}

/// Owner of an endpoint's simulated network-down state (B32).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetOwner {
    Churn,
    Manual,
}

/// Static specification for one simulated endpoint.
#[derive(Debug, Clone)]
pub struct DeviceSpec {
    pub endpoint: String,
    pub mode: DeviceMode,
    pub cohort: String,
    pub tags: BTreeMap<String, String>,
    pub model_number: Option<String>,
    pub hw_version: Option<String>,
    /// Unique deterministic seed passed to `native_sim --seed=<u32>`.
    pub seed: u32,
    pub rng_skip: u32,
    pub phase: f64,
}

/// Sensor telemetry values sent via LwM2M Send.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct TelemetrySample {
    /// Temperature in degrees Celsius (`3303/0/5700`).
    pub temperature_c: f64,
    /// Relative humidity in percent (`3304/0/5700`).
    pub humidity_pct: f64,
}

impl TelemetrySample {
    /// Convert into generalized `(lwm2m_path, value)` readings.
    pub fn to_readings(&self) -> [(&'static str, f64); 2] {
        [
            ("3303/0/5700", self.temperature_c),
            ("3304/0/5700", self.humidity_pct),
        ]
    }
}

/// Result of executing a shell command on an endpoint (B29).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecResult {
    pub ok: bool,
    pub lines: Vec<String>,
}

/// Point-in-time health and state snapshot of one endpoint.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndpointSnapshot {
    pub endpoint: String,
    pub mode: DeviceMode,
    pub cohort: String,
    pub tags: BTreeMap<String, String>,
    #[serde(default)]
    pub starting: bool,
    pub alive: bool,
    pub registered: bool,
    pub net_down: bool,
    pub fw_version: String,
    pub fota_reboots: u64,
    pub crashes: u64,
    pub telemetry_sent: u64,
    pub telemetry_failed: u64,
    #[serde(default)]
    pub telemetry_queued: u64,
    #[serde(default)]
    pub telemetry_acked: u64,
    #[serde(default)]
    pub telemetry_rejected: u64,
    #[serde(default)]
    pub telemetry_timed_out: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ack_at: Option<String>,
}

impl EndpointSnapshot {
    /// Derived human-readable state label used by `status --endpoints --state`.
    pub fn state_label(&self) -> &'static str {
        if self.starting && !self.alive {
            "starting"
        } else if !self.alive {
            "dead"
        } else if self.net_down {
            "down"
        } else if self.registered {
            "registered"
        } else {
            "alive"
        }
    }
}

/// Unified interface implemented by device simulation backends
/// (`NativeSimBackend` in Milestone 1/2, `LightweightBackend` in Milestone 3).
#[async_trait]
pub trait DeviceBackend: Send + Sync {
    /// Short backend identifier (e.g. `"native_sim"`, `"lightweight"`).
    fn name(&self) -> &'static str;

    /// Pre-populate all configured endpoints in `starting` state before launch (B21).
    async fn pre_register_endpoints(&self, _specs: &[DeviceSpec]) -> Result<(), FleetSimError> {
        Ok(())
    }

    /// Start and register a simulated endpoint against `server_uri`.
    async fn start_device(&self, spec: DeviceSpec, server_uri: &str) -> Result<(), FleetSimError>;

    /// Write and LwM2M-Send generalized `(lwm2m_path, value)` telemetry readings.
    /// Returns `Ok(true)` if queued, `Ok(false)` if skipped (e.g. down, dead, or unregistered).
    async fn send_telemetry(
        &self,
        endpoint: &str,
        readings: &[(&str, f64)],
    ) -> Result<bool, FleetSimError>;

    /// Trigger a Queue Mode (`UQ`) wakeup (`lwm2m update`) and optional telemetry send.
    async fn queue_wakeup(
        &self,
        endpoint: &str,
        readings: Option<&[(&str, f64)]>,
    ) -> Result<bool, FleetSimError>;

    /// Simulate network down (`down = true`) or recovery (`down = false`) with owner tracking (B32).
    async fn set_network_down(
        &self,
        endpoint: &str,
        down: bool,
        owner: NetOwner,
    ) -> Result<bool, FleetSimError>;

    /// Restart an individual endpoint cleanly (preserving persisted state).
    async fn restart_endpoint(&self, endpoint: &str) -> Result<(), FleetSimError>;

    /// Force-kill an endpoint's process (`SIGKILL`) to simulate an unexpected crash (M2c-1 `crash_loop`).
    /// When `fault_id` is `Some`, the kill is tracked as fault-injected (B39, B41).
    async fn kill_endpoint(
        &self,
        endpoint: &str,
        fault_id: Option<&str>,
    ) -> Result<bool, FleetSimError>;

    /// Execute a raw shell command on an endpoint and return success flag + output lines.
    async fn exec_command(
        &self,
        endpoint: &str,
        command: &str,
    ) -> Result<ExecResult, FleetSimError>;

    /// Read up to the last `lines` log lines for an endpoint.
    async fn read_logs(&self, endpoint: &str, lines: usize) -> Result<Vec<String>, FleetSimError>;

    /// Synchronize active M2c-3 firmware faults on an endpoint (`sim fault ...` / `sim fault clear`).
    async fn sync_firmware_faults(
        &self,
        _endpoint: &str,
        _desired_cmds: &[String],
    ) -> Result<(), FleetSimError> {
        Ok(())
    }

    /// Return current status snapshots for all endpoints managed by this backend.
    async fn snapshots(&self) -> Vec<EndpointSnapshot>;

    /// Gracefully stop all managed endpoints and release resources.
    async fn stop_all(&self) -> Result<(), FleetSimError>;
}
