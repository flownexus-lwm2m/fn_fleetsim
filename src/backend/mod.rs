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

/// Static specification for one simulated endpoint.
#[derive(Debug, Clone)]
pub struct DeviceSpec {
    pub endpoint: String,
    pub mode: DeviceMode,
    pub cohort: String,
    pub tags: BTreeMap<String, String>,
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

/// Point-in-time health and state snapshot of one endpoint.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndpointSnapshot {
    pub endpoint: String,
    pub mode: DeviceMode,
    pub cohort: String,
    pub tags: BTreeMap<String, String>,
    pub alive: bool,
    pub registered: bool,
    pub net_down: bool,
    pub fw_version: String,
    pub fota_reboots: u64,
    pub crashes: u64,
    pub telemetry_sent: u64,
    pub telemetry_failed: u64,
}

impl EndpointSnapshot {
    /// Derived human-readable state label used by `status --endpoints --state`.
    pub fn state_label(&self) -> &'static str {
        if !self.alive {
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
/// (`NativeSimBackend` in Milestone 1, `LightweightBackend` in Milestone 3).
#[async_trait]
pub trait DeviceBackend: Send + Sync {
    /// Short backend identifier (e.g. `"native_sim"`, `"lightweight"`).
    fn name(&self) -> &'static str;

    /// Start and register a simulated endpoint against `server_uri`.
    async fn start_device(&self, spec: DeviceSpec, server_uri: &str) -> Result<(), FleetSimError>;

    /// Write and LwM2M-Send sensor telemetry from an online endpoint.
    /// Returns `Ok(true)` if sent, `Ok(false)` if skipped (e.g. down or not alive).
    async fn send_telemetry(
        &self,
        endpoint: &str,
        sample: TelemetrySample,
    ) -> Result<bool, FleetSimError>;

    /// Trigger a Queue Mode (`UQ`) wakeup (`lwm2m update`) and optional telemetry send.
    async fn queue_wakeup(
        &self,
        endpoint: &str,
        sample: Option<TelemetrySample>,
    ) -> Result<bool, FleetSimError>;

    /// Simulate network down (`down = true`) or recovery (`down = false`) for churn.
    async fn set_network_down(&self, endpoint: &str, down: bool) -> Result<bool, FleetSimError>;

    /// Return current status snapshots for all endpoints managed by this backend.
    async fn snapshots(&self) -> Vec<EndpointSnapshot>;

    /// Gracefully stop all managed endpoints and release resources.
    async fn stop_all(&self) -> Result<(), FleetSimError>;
}
