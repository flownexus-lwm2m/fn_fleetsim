// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Deterministic runner-layer (M2c-1) and UDP-proxy network (M2c-2) fault engine.
//!
//! Uses portable FNV-1a 64-bit hashing + `ChaCha8Rng` (B49), strict unknown-field
//! rejection (B35), duration caps (B34), dynamic `fw_versions` matching (B37),
//! atomic batch insertion (B44), and full Ground-Truth `events.jsonl` logging (B39).

use crate::backend::{DeviceMode, EndpointSnapshot};
use crate::error::FleetSimError;
use crate::events::{EventCategory, EventLog, EventPhase};
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const DEFAULT_SENSOR_PATH: &str = "3303/0/5700";
/// Supported LwM2M telemetry resource paths (B36).
pub const SUPPORTED_TELEMETRY_PATHS: &[&str] = &["3303/0/5700", "3304/0/5700"];
/// Maximum allowed fault duration / delay / interval (365 days, B34).
pub const MAX_DURATION_SECONDS: f64 = 31_536_000.0;
/// Maximum allowed UDP latency / jitter in milliseconds (300s, B51).
pub const MAX_LATENCY_MS: u64 = 300_000;
/// Maximum allowed `fota_stall` abort delay in milliseconds (1 hour, M2c-3).
pub const MAX_FOTA_STALL_MS: u64 = 3_600_000;

fn default_sensor_path() -> String {
    DEFAULT_SENSOR_PATH.to_string()
}

fn default_prob_one() -> f64 {
    1.0
}

/// Traffic direction for UDP proxy network faults (M2c-2).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TrafficDirection {
    #[default]
    Both,
    Uplink,
    Downlink,
}

impl TrafficDirection {
    pub fn matches(self, is_uplink: bool) -> bool {
        match self {
            TrafficDirection::Both => true,
            TrafficDirection::Uplink => is_uplink,
            TrafficDirection::Downlink => !is_uplink,
        }
    }
}

/// Decision returned by `FaultEngine::evaluate_packet` for the UDP proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketAction {
    Forward,
    Drop,
    Delay(Duration),
}

/// Runner-layer (M2c-1) and UDP-proxy network (M2c-2) fault kinds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FaultKind {
    SensorDrift {
        #[serde(default = "default_sensor_path")]
        path: String,
        rate_per_tick: f64,
        #[serde(default)]
        max_offset: Option<f64>,
    },
    StuckValue {
        #[serde(default = "default_sensor_path")]
        path: String,
        #[serde(default)]
        value: Option<f64>,
    },
    Spikes {
        #[serde(default = "default_sensor_path")]
        path: String,
        delta: f64,
        probability: f64,
    },
    MissedWakeup {
        #[serde(default = "default_prob_one")]
        probability: f64,
    },
    CrashLoop {
        interval_seconds: f64,
    },
    PacketLoss {
        probability: f64,
        #[serde(default)]
        direction: TrafficDirection,
    },
    Latency {
        delay_ms: u64,
        #[serde(default)]
        jitter_ms: u64,
        #[serde(default)]
        direction: TrafficDirection,
    },
    Blackout {
        #[serde(default)]
        direction: TrafficDirection,
    },
    SourcePortChange {
        #[serde(default)]
        interval_seconds: Option<f64>,
    },
    FotaStall {
        #[serde(default)]
        abort_after_ms: u64,
    },
    FotaCorrupt,
    FotaRollback,
    CoapError {
        code: u16,
    },
}

impl FaultKind {
    pub fn kind_name(&self) -> &'static str {
        match self {
            FaultKind::SensorDrift { .. } => "sensor_drift",
            FaultKind::StuckValue { .. } => "stuck_value",
            FaultKind::Spikes { .. } => "spikes",
            FaultKind::MissedWakeup { .. } => "missed_wakeup",
            FaultKind::CrashLoop { .. } => "crash_loop",
            FaultKind::PacketLoss { .. } => "packet_loss",
            FaultKind::Latency { .. } => "latency",
            FaultKind::Blackout { .. } => "blackout",
            FaultKind::SourcePortChange { .. } => "source_port_change",
            FaultKind::FotaStall { .. } => "fota_stall",
            FaultKind::FotaCorrupt => "fota_corrupt",
            FaultKind::FotaRollback => "fota_rollback",
            FaultKind::CoapError { .. } => "coap_error",
        }
    }

    /// Returns `true` for UDP-proxy network faults that require `udp_proxy: true` (B52).
    pub fn requires_udp_proxy(&self) -> bool {
        matches!(
            self,
            FaultKind::PacketLoss { .. }
                | FaultKind::Latency { .. }
                | FaultKind::Blackout { .. }
                | FaultKind::SourcePortChange { .. }
        )
    }

    /// Returns the firmware shell subcommand (without `<prefix>`) for M2c-3 firmware faults.
    pub fn firmware_shell_cmd(&self) -> Option<String> {
        match self {
            FaultKind::FotaStall { abort_after_ms } => {
                Some(format!("fault fota-stall {abort_after_ms}"))
            }
            FaultKind::FotaCorrupt => Some("fault fota-corrupt".to_string()),
            FaultKind::FotaRollback => Some("fault fota-rollback".to_string()),
            FaultKind::CoapError { code } => Some(format!("fault coap-error {code}")),
            _ => None,
        }
    }
}

/// Combinable endpoint selector for targeting faults.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct FaultSelector {
    #[serde(default)]
    pub cohorts: Vec<String>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
    #[serde(default)]
    pub fw_versions: Vec<String>,
    #[serde(default)]
    pub modes: Vec<DeviceMode>,
    #[serde(default)]
    pub endpoints: Vec<String>,
    #[serde(default)]
    pub percent: Option<f64>,
}

/// Declarative fault specification used in YAML configs, recipes, and `POST /faults`.
///
/// Uses strict unknown-field rejection (B35) via a non-flattened intermediate representation.
#[derive(Debug, Clone, PartialEq)]
pub struct FaultSpec {
    pub id: Option<String>,
    pub kind: FaultKind,
    pub selector: FaultSelector,
    pub delay_seconds: Option<f64>,
    pub duration_seconds: Option<f64>,
    pub start_tick: Option<u64>,
    pub duration_ticks: Option<u64>,
    pub allow_empty: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFaultSpec {
    #[serde(default)]
    id: Option<String>,
    #[serde(rename = "type")]
    fault_type: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    rate_per_tick: Option<f64>,
    #[serde(default)]
    max_offset: Option<f64>,
    #[serde(default)]
    value: Option<f64>,
    #[serde(default)]
    delta: Option<f64>,
    #[serde(default)]
    probability: Option<f64>,
    #[serde(default)]
    interval_seconds: Option<f64>,
    #[serde(default)]
    delay_ms: Option<u64>,
    #[serde(default)]
    jitter_ms: Option<u64>,
    #[serde(default)]
    direction: Option<TrafficDirection>,
    #[serde(default)]
    abort_after_ms: Option<u64>,
    #[serde(default)]
    code: Option<u16>,
    #[serde(default)]
    selector: FaultSelector,
    #[serde(default)]
    delay_seconds: Option<f64>,
    #[serde(default)]
    duration_seconds: Option<f64>,
    #[serde(default)]
    start_tick: Option<u64>,
    #[serde(default)]
    duration_ticks: Option<u64>,
    #[serde(default)]
    allow_empty: bool,
}

#[derive(Serialize)]
struct SerFaultSpec<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: &'a Option<String>,
    #[serde(flatten)]
    kind: &'a FaultKind,
    selector: &'a FaultSelector,
    #[serde(skip_serializing_if = "Option::is_none")]
    delay_seconds: &'a Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_seconds: &'a Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_tick: &'a Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ticks: &'a Option<u64>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    allow_empty: bool,
}

impl Serialize for FaultSpec {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        SerFaultSpec {
            id: &self.id,
            kind: &self.kind,
            selector: &self.selector,
            delay_seconds: &self.delay_seconds,
            duration_seconds: &self.duration_seconds,
            start_tick: &self.start_tick,
            duration_ticks: &self.duration_ticks,
            allow_empty: self.allow_empty,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for FaultSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawFaultSpec::deserialize(deserializer)?;
        let kind = match raw.fault_type.as_str() {
            "sensor_drift" => {
                reject_extra_fields(
                    "sensor_drift",
                    &[
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                let rate_per_tick = raw
                    .rate_per_tick
                    .ok_or_else(|| serde::de::Error::missing_field("rate_per_tick"))?;
                FaultKind::SensorDrift {
                    path: raw.path.unwrap_or_else(default_sensor_path),
                    rate_per_tick,
                    max_offset: raw.max_offset,
                }
            }
            "stuck_value" => {
                reject_extra_fields(
                    "stuck_value",
                    &[
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                FaultKind::StuckValue {
                    path: raw.path.unwrap_or_else(default_sensor_path),
                    value: raw.value,
                }
            }
            "spikes" => {
                reject_extra_fields(
                    "spikes",
                    &[
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                let delta = raw
                    .delta
                    .ok_or_else(|| serde::de::Error::missing_field("delta"))?;
                let probability = raw
                    .probability
                    .ok_or_else(|| serde::de::Error::missing_field("probability"))?;
                FaultKind::Spikes {
                    path: raw.path.unwrap_or_else(default_sensor_path),
                    delta,
                    probability,
                }
            }
            "missed_wakeup" => {
                reject_extra_fields(
                    "missed_wakeup",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                FaultKind::MissedWakeup {
                    probability: raw.probability.unwrap_or_else(default_prob_one),
                }
            }
            "crash_loop" => {
                reject_extra_fields(
                    "crash_loop",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                let interval_seconds = raw
                    .interval_seconds
                    .ok_or_else(|| serde::de::Error::missing_field("interval_seconds"))?;
                FaultKind::CrashLoop { interval_seconds }
            }
            "packet_loss" => {
                reject_extra_fields(
                    "packet_loss",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                let probability = raw
                    .probability
                    .ok_or_else(|| serde::de::Error::missing_field("probability"))?;
                FaultKind::PacketLoss {
                    probability,
                    direction: raw.direction.unwrap_or_default(),
                }
            }
            "latency" => {
                reject_extra_fields(
                    "latency",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                let delay_ms = raw
                    .delay_ms
                    .ok_or_else(|| serde::de::Error::missing_field("delay_ms"))?;
                FaultKind::Latency {
                    delay_ms,
                    jitter_ms: raw.jitter_ms.unwrap_or(0),
                    direction: raw.direction.unwrap_or_default(),
                }
            }
            "blackout" => {
                reject_extra_fields(
                    "blackout",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                FaultKind::Blackout {
                    direction: raw.direction.unwrap_or_default(),
                }
            }
            "source_port_change" => {
                reject_extra_fields(
                    "source_port_change",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                        ("abort_after_ms", raw.abort_after_ms.is_some()),
                        ("code", raw.code.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                FaultKind::SourcePortChange {
                    interval_seconds: raw.interval_seconds,
                }
            }
            "fota_stall" => {
                reject_extra_fields(
                    "fota_stall",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                        ("code", raw.code.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                FaultKind::FotaStall {
                    abort_after_ms: raw.abort_after_ms.unwrap_or(0),
                }
            }
            "fota_corrupt" => {
                reject_extra_fields(
                    "fota_corrupt",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                        ("abort_after_ms", raw.abort_after_ms.is_some()),
                        ("code", raw.code.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                FaultKind::FotaCorrupt
            }
            "fota_rollback" => {
                reject_extra_fields(
                    "fota_rollback",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                        ("abort_after_ms", raw.abort_after_ms.is_some()),
                        ("code", raw.code.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                FaultKind::FotaRollback
            }
            "coap_error" => {
                reject_extra_fields(
                    "coap_error",
                    &[
                        ("path", raw.path.is_some()),
                        ("rate_per_tick", raw.rate_per_tick.is_some()),
                        ("max_offset", raw.max_offset.is_some()),
                        ("value", raw.value.is_some()),
                        ("delta", raw.delta.is_some()),
                        ("probability", raw.probability.is_some()),
                        ("interval_seconds", raw.interval_seconds.is_some()),
                        ("delay_ms", raw.delay_ms.is_some()),
                        ("jitter_ms", raw.jitter_ms.is_some()),
                        ("direction", raw.direction.is_some()),
                        ("abort_after_ms", raw.abort_after_ms.is_some()),
                    ],
                )
                .map_err(serde::de::Error::custom)?;
                let code = raw
                    .code
                    .ok_or_else(|| serde::de::Error::missing_field("code"))?;
                FaultKind::CoapError { code }
            }
            other => {
                return Err(serde::de::Error::custom(format!(
                    "unknown fault type '{other}'"
                )));
            }
        };

        Ok(FaultSpec {
            id: raw.id,
            kind,
            selector: raw.selector,
            delay_seconds: raw.delay_seconds,
            duration_seconds: raw.duration_seconds,
            start_tick: raw.start_tick,
            duration_ticks: raw.duration_ticks,
            allow_empty: raw.allow_empty,
        })
    }
}

fn reject_extra_fields(fault_type: &str, checks: &[(&str, bool)]) -> Result<(), String> {
    for (field, present) in checks {
        if *present {
            return Err(format!(
                "field '{field}' is not valid for fault type '{fault_type}'"
            ));
        }
    }
    Ok(())
}

fn validate_sensor_path(path: &str, fault_type: &str) -> Result<(), FleetSimError> {
    if !SUPPORTED_TELEMETRY_PATHS.contains(&path) {
        return Err(FleetSimError::Config(format!(
            "{fault_type}.path '{path}' is not supported (expected one of: {})",
            SUPPORTED_TELEMETRY_PATHS.join(", ")
        )));
    }
    Ok(())
}

fn validate_bounded_seconds(value: f64, name: &str, allow_zero: bool) -> Result<(), FleetSimError> {
    let min_ok = if allow_zero {
        value >= 0.0
    } else {
        value > 0.0
    };
    if !value.is_finite() || !min_ok || value > MAX_DURATION_SECONDS {
        return Err(FleetSimError::Config(format!(
            "{name} must be finite, {}, and <= {MAX_DURATION_SECONDS}s (365 days)",
            if allow_zero { ">= 0" } else { "> 0" }
        )));
    }
    Ok(())
}

impl FaultSpec {
    /// Validate parameters, sensor paths, probability bounds, and capped durations (B34, B36).
    pub fn validate(&self) -> Result<(), FleetSimError> {
        if let Some(ref id) = self.id {
            if id.trim().is_empty() || id.chars().any(|c| c.is_whitespace() || c == '/') {
                return Err(FleetSimError::Config(format!(
                    "invalid fault id '{id}': must be non-empty without whitespace or '/'"
                )));
            }
        }
        match &self.kind {
            FaultKind::SensorDrift {
                path,
                rate_per_tick,
                max_offset,
            } => {
                validate_sensor_path(path, "sensor_drift")?;
                if !rate_per_tick.is_finite() {
                    return Err(FleetSimError::Config(
                        "sensor_drift.rate_per_tick must be finite".into(),
                    ));
                }
                if let Some(max) = max_offset {
                    if !max.is_finite() || *max < 0.0 {
                        return Err(FleetSimError::Config(
                            "sensor_drift.max_offset must be finite and >= 0".into(),
                        ));
                    }
                }
            }
            FaultKind::StuckValue { path, value } => {
                validate_sensor_path(path, "stuck_value")?;
                if let Some(v) = value {
                    if !v.is_finite() {
                        return Err(FleetSimError::Config(
                            "stuck_value.value must be finite".into(),
                        ));
                    }
                }
            }
            FaultKind::Spikes {
                path,
                delta,
                probability,
            } => {
                validate_sensor_path(path, "spikes")?;
                if !delta.is_finite() {
                    return Err(FleetSimError::Config("spikes.delta must be finite".into()));
                }
                if !probability.is_finite() || !(0.0..=1.0).contains(probability) {
                    return Err(FleetSimError::Config(
                        "spikes.probability must be between 0.0 and 1.0".into(),
                    ));
                }
            }
            FaultKind::MissedWakeup { probability } => {
                if !probability.is_finite() || !(0.0..=1.0).contains(probability) {
                    return Err(FleetSimError::Config(
                        "missed_wakeup.probability must be between 0.0 and 1.0".into(),
                    ));
                }
            }
            FaultKind::CrashLoop { interval_seconds } => {
                validate_bounded_seconds(*interval_seconds, "crash_loop.interval_seconds", false)?;
            }
            FaultKind::PacketLoss { probability, .. } => {
                if !probability.is_finite() || !(0.0..=1.0).contains(probability) {
                    return Err(FleetSimError::Config(
                        "packet_loss.probability must be between 0.0 and 1.0".into(),
                    ));
                }
            }
            FaultKind::Latency {
                delay_ms,
                jitter_ms,
                ..
            } => {
                if *delay_ms > MAX_LATENCY_MS {
                    return Err(FleetSimError::Config(format!(
                        "latency.delay_ms ({delay_ms}) must be <= {MAX_LATENCY_MS}"
                    )));
                }
                if *jitter_ms > MAX_LATENCY_MS {
                    return Err(FleetSimError::Config(format!(
                        "latency.jitter_ms ({jitter_ms}) must be <= {MAX_LATENCY_MS}"
                    )));
                }
            }
            FaultKind::Blackout { .. } => {}
            FaultKind::SourcePortChange { interval_seconds } => {
                if let Some(secs) = interval_seconds {
                    validate_bounded_seconds(*secs, "source_port_change.interval_seconds", false)?;
                }
            }
            FaultKind::FotaStall { abort_after_ms } => {
                if *abort_after_ms > MAX_FOTA_STALL_MS {
                    return Err(FleetSimError::Config(format!(
                        "fota_stall.abort_after_ms ({abort_after_ms}) must be <= {MAX_FOTA_STALL_MS}"
                    )));
                }
            }
            FaultKind::FotaCorrupt | FaultKind::FotaRollback => {}
            FaultKind::CoapError { code } => {
                if !matches!(code, 500 | 501 | 503) {
                    return Err(FleetSimError::Config(format!(
                        "coap_error.code ({code}) must be 500, 501, or 503"
                    )));
                }
            }
        }

        if let Some(pct) = self.selector.percent {
            if !pct.is_finite() || !(0.0..=100.0).contains(&pct) {
                return Err(FleetSimError::Config(
                    "fault selector.percent must be between 0.0 and 100.0".into(),
                ));
            }
        }
        if let Some(delay) = self.delay_seconds {
            validate_bounded_seconds(delay, "fault delay_seconds", true)?;
        }
        if let Some(dur) = self.duration_seconds {
            validate_bounded_seconds(dur, "fault duration_seconds", false)?;
        }
        if self.start_tick.is_some() && self.delay_seconds.is_some() {
            return Err(FleetSimError::Config(
                "cannot specify both start_tick and delay_seconds on a fault".into(),
            ));
        }
        if self.duration_ticks.is_some() && self.duration_seconds.is_some() {
            return Err(FleetSimError::Config(
                "cannot specify both duration_ticks and duration_seconds on a fault".into(),
            ));
        }
        if self.duration_ticks == Some(0) {
            return Err(FleetSimError::Config(
                "fault duration_ticks must be >= 1".into(),
            ));
        }
        Ok(())
    }
}

/// Standalone YAML recipe file schema (`fault apply --recipe <PATH>` and `POST /faults/batch`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FaultRecipeFile {
    pub faults: Vec<FaultSpec>,
}

impl FaultRecipeFile {
    /// Load and validate a standalone fault recipe YAML file.
    pub fn load(path: &Path) -> Result<Self, FleetSimError> {
        let content =
            std::fs::read_to_string(path).map_err(|source| FleetSimError::ConfigRead {
                path: path.to_path_buf(),
                source,
            })?;
        let recipe: Self = serde_yaml::from_str(&content).map_err(|e| {
            FleetSimError::Config(format!("failed to parse fault recipe YAML: {e}"))
        })?;
        let mut seen_ids = HashSet::new();
        for fault in &recipe.faults {
            fault.validate()?;
            if let Some(ref id) = fault.id {
                if !seen_ids.insert(id.clone()) {
                    return Err(FleetSimError::Config(format!(
                        "duplicate fault id '{id}' in recipe"
                    )));
                }
            }
        }
        Ok(recipe)
    }
}

/// Public summary of a scheduled or active fault returned by `GET /faults` and `POST /faults`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FaultSummary {
    pub id: String,
    pub kind: FaultKind,
    pub selector: FaultSelector,
    pub matched_endpoints: Vec<String>,
    pub active: bool,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_tick: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_tick: Option<u64>,
}

struct FaultEntry {
    id: String,
    spec: FaultSpec,
    matched_endpoints: BTreeSet<String>,
    active: bool,
    created_at: DateTime<Utc>,
    activate_at: Instant,
    expires_at: Option<Instant>,
    expires_at_utc: Option<String>,
    activate_at_tick: Option<u64>,
    expires_at_tick: Option<u64>,
    drift_ticks: HashMap<String, u64>,
    latched_values: HashMap<String, f64>,
    last_crash_at: HashMap<String, Instant>,
    last_rebind_at: HashMap<String, Instant>,
    dropped_packets: BTreeMap<String, u64>,
    delayed_packets: BTreeMap<String, u64>,
}

impl FaultEntry {
    fn to_summary(&self) -> FaultSummary {
        FaultSummary {
            id: self.id.clone(),
            kind: self.spec.kind.clone(),
            selector: self.spec.selector.clone(),
            matched_endpoints: self.matched_endpoints.iter().cloned().collect(),
            active: self.active,
            created_at: self.created_at.to_rfc3339_opts(SecondsFormat::Millis, true),
            expires_at: self.expires_at_utc.clone(),
            start_tick: self.activate_at_tick,
            expires_at_tick: self.expires_at_tick,
        }
    }
}

struct FaultEngineState {
    seed: u64,
    next_id: u64,
    current_tick: u64,
    event_log: EventLog,
    entries: BTreeMap<String, FaultEntry>,
}

/// Thread-safe deterministic fault injection engine.
#[derive(Clone)]
pub struct FaultEngine {
    inner: Arc<Mutex<FaultEngineState>>,
}

impl FaultEngine {
    pub fn new(seed: u64, event_log: EventLog) -> Self {
        Self {
            inner: Arc::new(Mutex::new(FaultEngineState {
                seed,
                next_id: 1,
                current_tick: 0,
                event_log,
                entries: BTreeMap::new(),
            })),
        }
    }

    /// Advance the monotonic fleet tick counter and evaluate tick-scheduled fault lifecycle.
    pub fn advance_tick(&self, tick: u64) {
        {
            let Ok(mut guard) = self.inner.lock() else {
                return;
            };
            if tick > guard.current_tick {
                guard.current_tick = tick;
            }
        }
        self.tick_lifecycle();
    }

    /// Register and schedule (or immediately activate) a single fault.
    pub fn add_fault(
        &self,
        spec: FaultSpec,
        snapshots: &[EndpointSnapshot],
    ) -> Result<FaultSummary, FleetSimError> {
        let mut results = self.add_faults_batch(vec![spec], snapshots)?;
        Ok(results.remove(0))
    }

    /// Atomically validate and register a batch of faults (B34, B36, B44).
    /// If any fault fails validation, has a duplicate ID, or matches 0 endpoints
    /// (unless `allow_empty` or dynamic `fw_versions` is set), NO faults are added.
    pub fn add_faults_batch(
        &self,
        specs: Vec<FaultSpec>,
        snapshots: &[EndpointSnapshot],
    ) -> Result<Vec<FaultSummary>, FleetSimError> {
        for spec in &specs {
            spec.validate()?;
        }

        let mut guard = self
            .inner
            .lock()
            .map_err(|_| FleetSimError::Control("fault engine lock poisoned".into()))?;

        let now_inst = Instant::now();
        let now_utc = Utc::now();

        // Phase 1: Validate all specs, resolve IDs, durations, and selectors without mutating state.
        let mut planned_ids = HashSet::new();
        let mut temp_next_id = guard.next_id;
        let mut prepared = Vec::with_capacity(specs.len());

        for spec in specs {
            let id = match spec.id.clone() {
                Some(custom) => {
                    if guard.entries.contains_key(&custom) || !planned_ids.insert(custom.clone()) {
                        return Err(FleetSimError::Config(format!(
                            "fault id '{custom}' already exists"
                        )));
                    }
                    custom
                }
                None => loop {
                    let candidate = format!("fault-{temp_next_id}");
                    temp_next_id += 1;
                    if !guard.entries.contains_key(&candidate)
                        && planned_ids.insert(candidate.clone())
                    {
                        break candidate;
                    }
                },
            };

            let matched = select_endpoints(snapshots, &spec.selector, guard.seed, &id);
            if matched.is_empty() && !spec.allow_empty && spec.selector.fw_versions.is_empty() {
                return Err(FleetSimError::Config(format!(
                    "fault '{id}' selector matched 0 endpoints (pass allow_empty: true / --allow-empty to allow)"
                )));
            }

            let delay_secs = spec.delay_seconds.unwrap_or(0.0);
            let delay = Duration::try_from_secs_f64(delay_secs).map_err(|_| {
                FleetSimError::Config(format!("invalid delay_seconds '{delay_secs}'"))
            })?;
            let activate_at = now_inst.checked_add(delay).ok_or_else(|| {
                FleetSimError::Config(format!("delay_seconds '{delay_secs}' overflows clock"))
            })?;
            let activate_at_tick = spec.start_tick;
            if let Some(st) = activate_at_tick {
                if st < guard.current_tick {
                    return Err(FleetSimError::Config(format!(
                        "fault '{id}' start_tick {st} is in the past (current fleet tick is {})",
                        guard.current_tick
                    )));
                }
            }
            let active_immediately = match activate_at_tick {
                Some(st) => guard.current_tick >= st,
                None => delay.is_zero(),
            };
            let expires_at_tick = spec.duration_ticks.and_then(|dt| {
                if activate_at_tick.is_some() || active_immediately {
                    let base_tick = activate_at_tick.unwrap_or(guard.current_tick);
                    Some(base_tick.saturating_add(dt))
                } else {
                    // Deferred until delay_seconds elapses and the fault activates.
                    None
                }
            });

            let (expires_at, expires_at_utc) = match spec.duration_seconds {
                Some(dur_secs) => {
                    let d = Duration::try_from_secs_f64(dur_secs).map_err(|_| {
                        FleetSimError::Config(format!("invalid duration_seconds '{dur_secs}'"))
                    })?;
                    if activate_at_tick.is_some() && !active_immediately {
                        // Deferred until start_tick is reached and the fault activates.
                        (None, None)
                    } else {
                        let exp_inst = activate_at.checked_add(d).ok_or_else(|| {
                            FleetSimError::Config(format!(
                                "duration_seconds '{dur_secs}' overflows clock"
                            ))
                        })?;
                        let total_ms = ((delay_secs + dur_secs) * 1000.0).round() as i64;
                        let exp_utc = (now_utc + ChronoDuration::milliseconds(total_ms))
                            .to_rfc3339_opts(SecondsFormat::Millis, true);
                        (Some(exp_inst), Some(exp_utc))
                    }
                }
                None => (None, None),
            };

            prepared.push((
                id,
                spec,
                matched,
                active_immediately,
                activate_at,
                expires_at,
                expires_at_utc,
                activate_at_tick,
                expires_at_tick,
            ));
        }

        // Phase 2: Commit all prepared entries atomically and emit Ground-Truth events.
        guard.next_id = temp_next_id;
        let mut summaries = Vec::with_capacity(prepared.len());

        for (
            id,
            spec,
            matched,
            active_immediately,
            activate_at,
            expires_at,
            expires_at_utc,
            activate_at_tick,
            expires_at_tick,
        ) in prepared
        {
            guard.event_log.record(
                None,
                EventCategory::Fault,
                EventPhase::Planned,
                json!({
                    "id": id,
                    "kind": spec.kind,
                    "selector": spec.selector,
                    "delay_seconds": spec.delay_seconds,
                    "duration_seconds": spec.duration_seconds,
                    "start_tick": spec.start_tick,
                    "duration_ticks": spec.duration_ticks,
                    "matched_endpoints": matched,
                }),
            );

            if active_immediately {
                guard.event_log.record(
                    None,
                    EventCategory::Fault,
                    EventPhase::Applied,
                    json!({
                        "id": id,
                        "kind": spec.kind,
                        "matched_endpoints": matched,
                    }),
                );
            }

            let entry = FaultEntry {
                id: id.clone(),
                spec,
                matched_endpoints: matched.into_iter().collect(),
                active: active_immediately,
                created_at: now_utc,
                activate_at,
                expires_at,
                expires_at_utc,
                activate_at_tick,
                expires_at_tick,
                drift_ticks: HashMap::new(),
                latched_values: HashMap::new(),
                last_crash_at: HashMap::new(),
                last_rebind_at: HashMap::new(),
                dropped_packets: BTreeMap::new(),
                delayed_packets: BTreeMap::new(),
            };
            summaries.push(entry.to_summary());
            guard.entries.insert(id, entry);
        }

        Ok(summaries)
    }

    /// B37: Re-evaluate dynamic `fw_versions` selectors against current endpoint snapshots.
    pub fn refresh_dynamic_selectors(&self, snapshots: &[EndpointSnapshot]) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let seed = guard.seed;
        let mut events_to_emit = Vec::new();

        for entry in guard.entries.values_mut() {
            if entry.spec.selector.fw_versions.is_empty() {
                continue;
            }
            let new_vec = select_endpoints(snapshots, &entry.spec.selector, seed, &entry.id);
            let new_set: BTreeSet<String> = new_vec.into_iter().collect();
            if new_set == entry.matched_endpoints {
                continue;
            }
            let joined: Vec<String> = new_set
                .difference(&entry.matched_endpoints)
                .cloned()
                .collect();
            let left: Vec<String> = entry
                .matched_endpoints
                .difference(&new_set)
                .cloned()
                .collect();
            entry.matched_endpoints = new_set;
            if entry.active {
                let all_matched: Vec<String> = entry.matched_endpoints.iter().cloned().collect();
                if !joined.is_empty() {
                    events_to_emit.push((
                        EventPhase::Applied,
                        json!({
                            "id": entry.id,
                            "kind": entry.spec.kind,
                            "joined": joined,
                            "matched_endpoints": all_matched,
                        }),
                    ));
                }
                if !left.is_empty() {
                    events_to_emit.push((
                        EventPhase::Cleared,
                        json!({
                            "id": entry.id,
                            "kind": entry.spec.kind,
                            "left": left,
                            "reason": "selector_mismatch",
                            "matched_endpoints": all_matched,
                        }),
                    ));
                }
            }
        }

        for (phase, detail) in events_to_emit {
            guard
                .event_log
                .record(None, EventCategory::Fault, phase, detail);
        }
    }

    /// Advance scheduled activations and expire faults whose TTL has elapsed.
    pub fn tick_lifecycle(&self) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let now = Instant::now();
        let now_utc = Utc::now();
        let current_tick = guard.current_tick;
        let mut to_activate = Vec::new();
        let mut to_expire = Vec::new();

        for (id, entry) in &mut guard.entries {
            let should_activate = match entry.activate_at_tick {
                Some(st) => current_tick >= st,
                None => entry.activate_at <= now,
            };
            if !entry.active && should_activate {
                entry.active = true;
                if entry.expires_at.is_none() {
                    if let Some(dur_secs) = entry.spec.duration_seconds {
                        if let Ok(d) = Duration::try_from_secs_f64(dur_secs) {
                            entry.expires_at = now.checked_add(d);
                            let dur_ms = (dur_secs * 1000.0).round() as i64;
                            entry.expires_at_utc = Some(
                                (now_utc + ChronoDuration::milliseconds(dur_ms))
                                    .to_rfc3339_opts(SecondsFormat::Millis, true),
                            );
                        }
                    }
                }
                if entry.expires_at_tick.is_none() {
                    if let Some(dt) = entry.spec.duration_ticks {
                        entry.expires_at_tick = Some(current_tick.saturating_add(dt));
                    }
                }
                to_activate.push((
                    id.clone(),
                    entry.spec.kind.clone(),
                    entry.matched_endpoints.iter().cloned().collect::<Vec<_>>(),
                ));
            }
            if entry.active {
                let expired_by_time = entry.expires_at.is_some_and(|exp| exp <= now);
                let expired_by_tick = entry
                    .expires_at_tick
                    .is_some_and(|exp_tick| current_tick >= exp_tick);
                if expired_by_time || expired_by_tick {
                    to_expire.push((id.clone(), entry.spec.kind.clone()));
                }
            }
        }

        for (id, kind, matched) in to_activate {
            guard.event_log.record(
                None,
                EventCategory::Fault,
                EventPhase::Applied,
                json!({
                    "id": id,
                    "kind": kind,
                    "matched_endpoints": matched,
                }),
            );
        }

        for (id, _kind) in to_expire {
            if let Some(entry) = guard.entries.remove(&id) {
                emit_fault_cleared(&guard.event_log, &entry, "expired");
            }
        }
    }

    /// Remove a fault manually by ID. Returns `true` if found and removed.
    pub fn remove_fault(&self, id: &str) -> bool {
        let Ok(mut guard) = self.inner.lock() else {
            return false;
        };
        if let Some(entry) = guard.entries.remove(id) {
            emit_fault_cleared(&guard.event_log, &entry, "manual");
            true
        } else {
            false
        }
    }

    /// Clear all remaining faults on fleet shutdown.
    pub fn clear_all_on_shutdown(&self) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let remaining: Vec<FaultEntry> = std::mem::take(&mut guard.entries).into_values().collect();
        for entry in remaining {
            emit_fault_cleared(&guard.event_log, &entry, "shutdown");
        }
    }

    /// List all scheduled and active faults.
    pub fn list_faults(&self) -> Vec<FaultSummary> {
        self.tick_lifecycle();
        let Ok(guard) = self.inner.lock() else {
            return Vec::new();
        };
        guard.entries.values().map(FaultEntry::to_summary).collect()
    }

    /// Number of currently active faults.
    pub fn active_count(&self) -> usize {
        self.tick_lifecycle();
        let Ok(guard) = self.inner.lock() else {
            return 0;
        };
        guard.entries.values().filter(|e| e.active).count()
    }

    /// Apply active telemetry faults (`sensor_drift`, `stuck_value`, `spikes`) in-place
    /// in deterministic alphabetical fault-ID order (B48) and record per-sample `observed`
    /// Ground-Truth events when a reading is modified (B39).
    pub fn apply_telemetry(&self, endpoint: &str, tick: u64, readings: &mut [(&str, f64)]) {
        self.tick_lifecycle();
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let seed = guard.seed;
        let originals: Vec<f64> = readings.iter().map(|(_, v)| *v).collect();
        let mut applied_by_idx: Vec<Vec<String>> = vec![Vec::new(); readings.len()];

        for entry in guard.entries.values_mut() {
            if !entry.active || !entry.matched_endpoints.contains(endpoint) {
                continue;
            }
            match &entry.spec.kind {
                FaultKind::SensorDrift {
                    path,
                    rate_per_tick,
                    max_offset,
                } => {
                    let count = entry
                        .drift_ticks
                        .entry(endpoint.to_string())
                        .and_modify(|c| *c += 1)
                        .or_insert(1);
                    let mut offset = (*rate_per_tick) * (*count as f64);
                    if let Some(max) = max_offset {
                        offset = offset.clamp(-*max, *max);
                    }
                    for (idx, (p, val)) in readings.iter_mut().enumerate() {
                        if *p == path.as_str() {
                            *val = ((*val + offset) * 100.0).round() / 100.0;
                            applied_by_idx[idx].push(entry.id.clone());
                        }
                    }
                }
                FaultKind::StuckValue { path, value } => {
                    for (idx, (p, val)) in readings.iter_mut().enumerate() {
                        if *p == path.as_str() {
                            if let Some(fixed) = value {
                                *val = *fixed;
                            } else {
                                let latched = *entry
                                    .latched_values
                                    .entry(endpoint.to_string())
                                    .or_insert(*val);
                                *val = latched;
                            }
                            applied_by_idx[idx].push(entry.id.clone());
                        }
                    }
                }
                FaultKind::Spikes {
                    path,
                    delta,
                    probability,
                } => {
                    let mut rng = deterministic_rng(seed, &entry.id, endpoint, tick);
                    if rng.gen::<f64>() < *probability {
                        for (idx, (p, val)) in readings.iter_mut().enumerate() {
                            if *p == path.as_str() {
                                *val = ((*val + *delta) * 100.0).round() / 100.0;
                                applied_by_idx[idx].push(entry.id.clone());
                            }
                        }
                    }
                }
                FaultKind::MissedWakeup { .. }
                | FaultKind::CrashLoop { .. }
                | FaultKind::PacketLoss { .. }
                | FaultKind::Latency { .. }
                | FaultKind::Blackout { .. }
                | FaultKind::SourcePortChange { .. }
                | FaultKind::FotaStall { .. }
                | FaultKind::FotaCorrupt
                | FaultKind::FotaRollback
                | FaultKind::CoapError { .. } => {}
            }
        }

        // B39: Record observed telemetry modifications in events.jsonl.
        for (idx, (path, sent)) in readings.iter().enumerate() {
            if !applied_by_idx[idx].is_empty() {
                guard.event_log.record(
                    Some(endpoint),
                    EventCategory::Fault,
                    EventPhase::Observed,
                    json!({
                        "fault_ids": applied_by_idx[idx],
                        "tick": tick,
                        "path": path,
                        "original_value": originals[idx],
                        "sent_value": sent,
                    }),
                );
            }
        }
    }

    /// Return `true` if any active `missed_wakeup` fault deterministically skips this UQ wakeup,
    /// recording a Ground-Truth `fault` `observed` event (B39).
    pub fn should_miss_wakeup(&self, endpoint: &str, tick: u64) -> bool {
        self.tick_lifecycle();
        let Ok(guard) = self.inner.lock() else {
            return false;
        };
        let seed = guard.seed;
        for entry in guard.entries.values() {
            if !entry.active || !entry.matched_endpoints.contains(endpoint) {
                continue;
            }
            if let FaultKind::MissedWakeup { probability } = entry.spec.kind {
                let mut rng = deterministic_rng(seed, &entry.id, endpoint, tick);
                if rng.gen::<f64>() < probability {
                    guard.event_log.record(
                        Some(endpoint),
                        EventCategory::Fault,
                        EventPhase::Observed,
                        json!({
                            "fault_id": entry.id,
                            "tick": tick,
                            "action": "missed_wakeup",
                        }),
                    );
                    return true;
                }
            }
        }
        false
    }

    /// Return `(fault_id, endpoint)` pairs due for a `crash_loop` kill right now.
    pub fn due_crash_endpoints(&self) -> Vec<(String, String)> {
        self.tick_lifecycle();
        let Ok(mut guard) = self.inner.lock() else {
            return Vec::new();
        };
        let now = Instant::now();
        let mut due = Vec::new();

        for entry in guard.entries.values_mut() {
            if !entry.active {
                continue;
            }
            if let FaultKind::CrashLoop { interval_seconds } = entry.spec.kind {
                let Ok(interval) = Duration::try_from_secs_f64(interval_seconds) else {
                    continue;
                };
                let endpoints: Vec<String> = entry.matched_endpoints.iter().cloned().collect();
                for ep in endpoints {
                    let should_crash = match entry.last_crash_at.get(&ep) {
                        Some(prev) => now.duration_since(*prev) >= interval,
                        None => true,
                    };
                    if should_crash {
                        entry.last_crash_at.insert(ep.clone(), now);
                        due.push((entry.id.clone(), ep));
                    }
                }
            }
        }
        due
    }

    /// Evaluate active UDP proxy network faults (`blackout`, `packet_loss`, `latency`) for one packet.
    /// Tracks per-(fault_id, endpoint) drop/delay counts for B53 and uses saturating math for B51.
    pub fn evaluate_packet(
        &self,
        endpoint: &str,
        is_uplink: bool,
        packet_seq: u64,
    ) -> PacketAction {
        self.tick_lifecycle();
        let Ok(mut guard) = self.inner.lock() else {
            return PacketAction::Forward;
        };
        let seed = guard.seed;
        let mut total_delay_ms: u64 = 0;

        for entry in guard.entries.values_mut() {
            if !entry.active || !entry.matched_endpoints.contains(endpoint) {
                continue;
            }
            match &entry.spec.kind {
                FaultKind::Blackout { direction } if direction.matches(is_uplink) => {
                    *entry
                        .dropped_packets
                        .entry(endpoint.to_string())
                        .or_insert(0) += 1;
                    return PacketAction::Drop;
                }
                FaultKind::PacketLoss {
                    probability,
                    direction,
                } if direction.matches(is_uplink) => {
                    let mut rng = deterministic_rng(seed, &entry.id, endpoint, packet_seq);
                    if rng.gen::<f64>() < *probability {
                        *entry
                            .dropped_packets
                            .entry(endpoint.to_string())
                            .or_insert(0) += 1;
                        return PacketAction::Drop;
                    }
                }
                FaultKind::Latency {
                    delay_ms,
                    jitter_ms,
                    direction,
                } if direction.matches(is_uplink) => {
                    let base = (*delay_ms).min(MAX_LATENCY_MS) as i64;
                    let j = (*jitter_ms).min(MAX_LATENCY_MS) as i64;
                    let sample_delay = if j > 0 {
                        let mut rng = deterministic_rng(seed, &entry.id, endpoint, packet_seq);
                        base.saturating_add(rng.gen_range(-j..=j)).max(0) as u64
                    } else {
                        base as u64
                    };
                    if sample_delay > 0 {
                        *entry
                            .delayed_packets
                            .entry(endpoint.to_string())
                            .or_insert(0) += 1;
                    }
                    total_delay_ms = total_delay_ms
                        .saturating_add(sample_delay)
                        .min(MAX_LATENCY_MS);
                }
                _ => {}
            }
        }

        if total_delay_ms > 0 {
            PacketAction::Delay(Duration::from_millis(total_delay_ms))
        } else {
            PacketAction::Forward
        }
    }

    /// B58: Check whether `endpoint` is currently under an active `blackout` in `is_uplink` direction.
    pub fn is_blackout(&self, endpoint: &str, is_uplink: bool) -> bool {
        self.tick_lifecycle();
        let Ok(guard) = self.inner.lock() else {
            return false;
        };
        guard.entries.values().any(|entry| {
            entry.active
                && entry.matched_endpoints.contains(endpoint)
                && matches!(
                    entry.spec.kind,
                    FaultKind::Blackout { direction } if direction.matches(is_uplink)
                )
        })
    }

    /// B53 & B57: Record an observed `source_port_change` rebind with `old_port`/`new_port`,
    /// and auto-clear one-shot (`interval_seconds: None`) faults once all matched endpoints rebind.
    pub fn record_port_rebind(&self, fault_id: &str, endpoint: &str, old_port: u16, new_port: u16) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        guard.event_log.record(
            Some(endpoint),
            EventCategory::Fault,
            EventPhase::Observed,
            json!({
                "fault_id": fault_id,
                "action": "source_port_change",
                "old_port": old_port,
                "new_port": new_port,
            }),
        );

        let should_complete = guard.entries.get(fault_id).is_some_and(|entry| {
            matches!(
                entry.spec.kind,
                FaultKind::SourcePortChange {
                    interval_seconds: None
                }
            ) && entry
                .matched_endpoints
                .iter()
                .all(|ep| entry.last_rebind_at.contains_key(ep))
        });

        if should_complete {
            if let Some(entry) = guard.entries.remove(fault_id) {
                emit_fault_cleared(&guard.event_log, &entry, "completed");
            }
        }
    }

    /// Return `(fault_id, endpoint)` pairs due for an upstream UDP source-port rebind.
    pub fn due_port_rebind_endpoints(&self) -> Vec<(String, String)> {
        self.tick_lifecycle();
        let Ok(mut guard) = self.inner.lock() else {
            return Vec::new();
        };
        let now = Instant::now();
        let mut due = Vec::new();

        for entry in guard.entries.values_mut() {
            if !entry.active {
                continue;
            }
            if let FaultKind::SourcePortChange { interval_seconds } = entry.spec.kind {
                let endpoints: Vec<String> = entry.matched_endpoints.iter().cloned().collect();
                for ep in endpoints {
                    let should_rebind = match (entry.last_rebind_at.get(&ep), interval_seconds) {
                        (None, _) => true,
                        (Some(prev), Some(secs)) => Duration::try_from_secs_f64(secs)
                            .map(|d| now.duration_since(*prev) >= d)
                            .unwrap_or(false),
                        (Some(_), None) => false,
                    };
                    if should_rebind {
                        entry.last_rebind_at.insert(ep.clone(), now);
                        due.push((entry.id.clone(), ep));
                    }
                }
            }
        }
        due
    }

    /// Return the desired ordered list of firmware shell fault commands per endpoint (M2c-3).
    pub fn desired_firmware_faults(&self) -> BTreeMap<String, Vec<String>> {
        self.tick_lifecycle();
        let Ok(guard) = self.inner.lock() else {
            return BTreeMap::new();
        };
        let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for entry in guard.entries.values() {
            if !entry.active {
                continue;
            }
            if let Some(cmd) = entry.spec.kind.firmware_shell_cmd() {
                for ep in &entry.matched_endpoints {
                    out.entry(ep.clone()).or_default().push(cmd.clone());
                }
            }
        }
        out
    }

    /// Look up the active fault ID matching `(endpoint, kind_name)` for `events.jsonl` attribution.
    /// B78: Iterates in reverse sorted fault-ID order so attribution matches last-applied
    /// firmware fault precedence when multiple faults of the same kind overlap.
    pub fn active_fault_id(&self, endpoint: &str, kind_name: &str) -> Option<String> {
        let Ok(guard) = self.inner.lock() else {
            return None;
        };
        guard.entries.values().rev().find_map(|entry| {
            if entry.active
                && entry.spec.kind.kind_name() == kind_name
                && entry.matched_endpoints.contains(endpoint)
            {
                Some(entry.id.clone())
            } else {
                None
            }
        })
    }
}

fn emit_fault_cleared(event_log: &EventLog, entry: &FaultEntry, reason: &str) {
    let mut detail = json!({
        "id": entry.id,
        "kind": entry.spec.kind,
        "reason": reason,
    });
    if !entry.dropped_packets.is_empty() {
        detail["dropped_packets"] = json!(entry.dropped_packets);
    }
    if !entry.delayed_packets.is_empty() {
        detail["delayed_packets"] = json!(entry.delayed_packets);
    }
    event_log.record(None, EventCategory::Fault, EventPhase::Cleared, detail);
}

/// Deterministically select matching endpoints from `snapshots` for `selector`.
pub fn select_endpoints(
    snapshots: &[EndpointSnapshot],
    selector: &FaultSelector,
    seed: u64,
    fault_id: &str,
) -> Vec<String> {
    let mut matched: Vec<String> = snapshots
        .iter()
        .filter(|s| {
            if !selector.cohorts.is_empty() && !selector.cohorts.contains(&s.cohort) {
                return false;
            }
            if !selector.tags.is_empty()
                && !selector
                    .tags
                    .iter()
                    .all(|(k, v)| s.tags.get(k).map(String::as_str) == Some(v.as_str()))
            {
                return false;
            }
            if !selector.fw_versions.is_empty() && !selector.fw_versions.contains(&s.fw_version) {
                return false;
            }
            if !selector.modes.is_empty() && !selector.modes.contains(&s.mode) {
                return false;
            }
            if !selector.endpoints.is_empty() && !selector.endpoints.contains(&s.endpoint) {
                return false;
            }
            true
        })
        .map(|s| s.endpoint.clone())
        .collect();

    matched.sort();

    if let Some(pct) = selector.percent {
        let count = ((matched.len() as f64) * (pct / 100.0)).round() as usize;
        let count = count.min(matched.len());
        let mut rng = deterministic_rng(seed, fault_id, "__selector__", 0);
        matched.shuffle(&mut rng);
        matched.truncate(count);
        matched.sort();
    }

    matched
}

/// B49: Portable FNV-1a 64-bit hash feeding `ChaCha8Rng` (identical across platforms and Rust versions).
fn fnv1a_64_mix(mut state: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        state ^= b as u64;
        state = state.wrapping_mul(0x0000_0100_0000_01B3);
    }
    state
}

fn deterministic_rng(seed: u64, fault_id: &str, endpoint: &str, tick: u64) -> ChaCha8Rng {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    h = fnv1a_64_mix(h, &seed.to_le_bytes());
    h = fnv1a_64_mix(h, fault_id.as_bytes());
    h = fnv1a_64_mix(h, &[0xff]);
    h = fnv1a_64_mix(h, endpoint.as_bytes());
    h = fnv1a_64_mix(h, &[0xff]);
    h = fnv1a_64_mix(h, &tick.to_le_bytes());
    ChaCha8Rng::seed_from_u64(h)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_snapshots() -> Vec<EndpointSnapshot> {
        (1..=4)
            .map(|i| {
                let mut tags = BTreeMap::new();
                tags.insert(
                    "site".to_string(),
                    if i <= 2 {
                        "eu".to_string()
                    } else {
                        "us".to_string()
                    },
                );
                EndpointSnapshot {
                    endpoint: format!("sim-{i:02}"),
                    mode: if i == 4 {
                        DeviceMode::UQ
                    } else {
                        DeviceMode::U
                    },
                    cohort: if i <= 2 {
                        "indoor".to_string()
                    } else {
                        "outdoor".to_string()
                    },
                    tags,
                    starting: false,
                    alive: true,
                    registered: true,
                    net_down: false,
                    fw_version: if i == 1 {
                        "2.0.0".to_string()
                    } else {
                        "1.0.0".to_string()
                    },
                    fota_reboots: 0,
                    crashes: 0,
                    telemetry_sent: 0,
                    telemetry_failed: 0,
                    telemetry_queued: 0,
                    telemetry_acked: 0,
                    telemetry_rejected: 0,
                    telemetry_timed_out: 0,
                    last_ack_at: None,
                }
            })
            .collect()
    }

    #[test]
    fn rejects_huge_durations_unknown_fields_and_invalid_paths() {
        // B34: huge duration rejected without panic.
        let huge = FaultSpec {
            id: None,
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(20.0),
            },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: Some(1e19),
            start_tick: None,
            duration_ticks: None,
            allow_empty: true,
        };
        assert!(huge.validate().is_err());

        // B35: misspelled field rejected in YAML & JSON.
        let bad_yaml = "type: stuck_value\nduration_second: 1\n";
        assert!(serde_yaml::from_str::<FaultSpec>(bad_yaml).is_err());
        let bad_json = r#"{"type":"stuck_value","duration_second":1}"#;
        assert!(serde_json::from_str::<FaultSpec>(bad_json).is_err());

        // B36: leading slash or unknown sensor path rejected.
        let bad_path = FaultSpec {
            id: None,
            kind: FaultKind::StuckValue {
                path: "/3303/0/5700".into(),
                value: Some(20.0),
            },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: true,
        };
        assert!(bad_path.validate().is_err());

        // M2c-3: coap_error invalid code & fota_stall abort_after_ms cap.
        let bad_coap = FaultSpec {
            id: None,
            kind: FaultKind::CoapError { code: 502 },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: true,
        };
        assert!(bad_coap.validate().is_err());

        let bad_stall = FaultSpec {
            id: None,
            kind: FaultKind::FotaStall {
                abort_after_ms: 4_000_000,
            },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: true,
        };
        assert!(bad_stall.validate().is_err());

        let ok_coap: FaultSpec = serde_yaml::from_str("type: coap_error\ncode: 501\n").unwrap();
        ok_coap.validate().unwrap();
        assert_eq!(
            ok_coap.kind.firmware_shell_cmd().as_deref(),
            Some("fault coap-error 501")
        );
    }

    #[test]
    fn rejects_empty_selector_unless_allow_empty_or_fw_versions() {
        let snaps = sample_snapshots();
        let engine = FaultEngine::new(42, EventLog::noop());
        let empty = FaultSpec {
            id: Some("no-match".into()),
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(20.0),
            },
            selector: FaultSelector {
                endpoints: vec!["does-not-exist".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        };
        assert!(engine.add_fault(empty.clone(), &snaps).is_err());

        let mut allowed = empty;
        allowed.allow_empty = true;
        assert!(engine.add_fault(allowed, &snaps).is_ok());

        // B37: dynamic fw_versions selector allowed even if 0 endpoints match initially.
        let dyn_fw = FaultSpec {
            id: Some("fw-3".into()),
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(33.0),
            },
            selector: FaultSelector {
                fw_versions: vec!["3.0.0".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        };
        let added = engine.add_fault(dyn_fw, &snaps).unwrap();
        assert!(added.matched_endpoints.is_empty());

        // After FOTA upgrade of sim-02 to 3.0.0, refresh_dynamic_selectors matches it!
        let mut updated_snaps = snaps;
        updated_snaps[1].fw_version = "3.0.0".into();
        engine.refresh_dynamic_selectors(&updated_snaps);
        let list = engine.list_faults();
        let fw_entry = list.iter().find(|f| f.id == "fw-3").unwrap();
        assert_eq!(fw_entry.matched_endpoints, vec!["sim-02"]);
    }

    #[test]
    fn batch_apply_is_atomic_on_error() {
        let snaps = sample_snapshots();
        let engine = FaultEngine::new(42, EventLog::noop());
        let good = FaultSpec {
            id: Some("ok-1".into()),
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(20.0),
            },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        };
        let bad = FaultSpec {
            id: Some("bad-2".into()),
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(20.0),
            },
            selector: FaultSelector {
                endpoints: vec!["missing".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        };
        assert!(engine.add_faults_batch(vec![good, bad], &snaps).is_err());
        assert!(
            engine.list_faults().is_empty(),
            "failed batch must not insert partial faults (B44)"
        );
    }

    #[test]
    fn selector_filters_and_percent_is_deterministic() {
        let snaps = sample_snapshots();
        let sel_cohort = FaultSelector {
            cohorts: vec!["indoor".into()],
            ..Default::default()
        };
        assert_eq!(
            select_endpoints(&snaps, &sel_cohort, 42, "f1"),
            vec!["sim-01", "sim-02"]
        );

        let mut tags = BTreeMap::new();
        tags.insert("site".into(), "us".into());
        let sel_tag_mode = FaultSelector {
            tags,
            modes: vec![DeviceMode::UQ],
            ..Default::default()
        };
        assert_eq!(
            select_endpoints(&snaps, &sel_tag_mode, 42, "f2"),
            vec!["sim-04"]
        );

        let sel_pct = FaultSelector {
            percent: Some(50.0),
            ..Default::default()
        };
        let a = select_endpoints(&snaps, &sel_pct, 42, "f3");
        let b = select_endpoints(&snaps, &sel_pct, 42, "f3");
        assert_eq!(a.len(), 2);
        assert_eq!(a, b);
    }

    #[test]
    fn sensor_drift_stuck_value_and_spikes_transforms() {
        let snaps = sample_snapshots();
        let engine = FaultEngine::new(42, EventLog::noop());

        engine
            .add_fault(
                FaultSpec {
                    id: Some("drift".into()),
                    kind: FaultKind::SensorDrift {
                        path: "3303/0/5700".into(),
                        rate_per_tick: 1.5,
                        max_offset: Some(2.0),
                    },
                    selector: FaultSelector {
                        endpoints: vec!["sim-01".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();

        let mut r1 = [("3303/0/5700", 20.0), ("3304/0/5700", 50.0)];
        engine.apply_telemetry("sim-01", 0, &mut r1);
        assert_eq!(r1[0].1, 21.5);
        assert_eq!(r1[1].1, 50.0);

        let mut r2 = [("3303/0/5700", 20.0), ("3304/0/5700", 50.0)];
        engine.apply_telemetry("sim-01", 1, &mut r2);
        assert_eq!(r2[0].1, 22.0);

        engine
            .add_fault(
                FaultSpec {
                    id: Some("stuck".into()),
                    kind: FaultKind::StuckValue {
                        path: "3303/0/5700".into(),
                        value: None,
                    },
                    selector: FaultSelector {
                        endpoints: vec!["sim-02".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();
        let mut s1 = [("3303/0/5700", 19.25)];
        engine.apply_telemetry("sim-02", 0, &mut s1);
        assert_eq!(s1[0].1, 19.25);
        let mut s2 = [("3303/0/5700", 24.50)];
        engine.apply_telemetry("sim-02", 1, &mut s2);
        assert_eq!(s2[0].1, 19.25);

        engine
            .add_fault(
                FaultSpec {
                    id: Some("spike".into()),
                    kind: FaultKind::Spikes {
                        path: "3303/0/5700".into(),
                        delta: 15.0,
                        probability: 1.0,
                    },
                    selector: FaultSelector {
                        endpoints: vec!["sim-03".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();
        let mut sp = [("3303/0/5700", 20.0)];
        engine.apply_telemetry("sim-03", 0, &mut sp);
        assert_eq!(sp[0].1, 35.0);
    }

    #[test]
    fn missed_wakeup_and_crash_loop_and_ttl_expiry() {
        let snaps = sample_snapshots();
        let engine = FaultEngine::new(99, EventLog::noop());

        engine
            .add_fault(
                FaultSpec {
                    id: Some("miss".into()),
                    kind: FaultKind::MissedWakeup { probability: 1.0 },
                    selector: FaultSelector {
                        endpoints: vec!["sim-04".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: Some(0.05),
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();
        assert!(engine.should_miss_wakeup("sim-04", 0));
        assert!(!engine.should_miss_wakeup("sim-01", 0));

        engine
            .add_fault(
                FaultSpec {
                    id: Some("crash".into()),
                    kind: FaultKind::CrashLoop {
                        interval_seconds: 60.0,
                    },
                    selector: FaultSelector {
                        endpoints: vec!["sim-01".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();
        let due1 = engine.due_crash_endpoints();
        assert_eq!(due1, vec![("crash".to_string(), "sim-01".to_string())]);
        assert!(engine.due_crash_endpoints().is_empty());

        std::thread::sleep(Duration::from_millis(80));
        engine.tick_lifecycle();
        assert!(!engine.should_miss_wakeup("sim-04", 1));
        assert_eq!(engine.active_count(), 1);
    }

    #[test]
    fn parses_example_fault_recipe_yaml() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/fault-recipe.yaml");
        let recipe = FaultRecipeFile::load(&path).expect("example fault recipe must be valid");
        assert_eq!(recipe.faults.len(), 9);
    }

    #[test]
    fn overlapping_coap_error_uses_last_id_precedence_for_commands_and_attribution() {
        let snaps = sample_snapshots();
        let engine = FaultEngine::new(42, EventLog::noop());

        engine
            .add_fault(
                FaultSpec {
                    id: Some("aa".into()),
                    kind: FaultKind::CoapError { code: 500 },
                    selector: FaultSelector {
                        endpoints: vec!["sim-01".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();
        engine
            .add_fault(
                FaultSpec {
                    id: Some("bb".into()),
                    kind: FaultKind::CoapError { code: 503 },
                    selector: FaultSelector {
                        endpoints: vec!["sim-01".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: None,
                    duration_ticks: None,
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();

        let desired = engine.desired_firmware_faults();
        assert_eq!(
            desired.get("sim-01").map(Vec::as_slice),
            Some(
                &[
                    "fault coap-error 500".to_string(),
                    "fault coap-error 503".to_string(),
                ][..]
            )
        );
        // B78: `active_fault_id` must attribute to `"bb"` (last-applied), matching 503 on device.
        assert_eq!(
            engine.active_fault_id("sim-01", "coap_error"),
            Some("bb".to_string())
        );
    }

    #[test]
    fn tick_scheduled_fault_activates_and_expires_on_ticks() {
        let snaps = sample_snapshots();
        let engine = FaultEngine::new(42, EventLog::noop());

        let summary = engine
            .add_fault(
                FaultSpec {
                    id: Some("tick-fault".into()),
                    kind: FaultKind::StuckValue {
                        path: "3303/0/5700".into(),
                        value: Some(99.0),
                    },
                    selector: FaultSelector {
                        endpoints: vec!["sim-01".into()],
                        ..Default::default()
                    },
                    delay_seconds: None,
                    duration_seconds: None,
                    start_tick: Some(3),
                    duration_ticks: Some(2),
                    allow_empty: false,
                },
                &snaps,
            )
            .unwrap();
        assert!(
            !summary.active,
            "fault must start inactive before start_tick"
        );

        engine.advance_tick(2);
        let mut readings = [("3303/0/5700", 20.0)];
        engine.apply_telemetry("sim-01", 2, &mut readings);
        assert_eq!(readings[0].1, 20.0);

        engine.advance_tick(3);
        let mut readings = [("3303/0/5700", 20.0)];
        engine.apply_telemetry("sim-01", 3, &mut readings);
        assert_eq!(readings[0].1, 99.0);

        engine.advance_tick(5);
        assert!(
            engine.list_faults().is_empty(),
            "fault must expire at start_tick + duration_ticks"
        );
    }
}
