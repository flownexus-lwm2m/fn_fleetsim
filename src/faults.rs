// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Deterministic runner-layer fault injection engine (M2c-1).
//!
//! Supports `sensor_drift`, `stuck_value`, `spikes`, `missed_wakeup`, and `crash_loop`,
//! combinable endpoint selectors, scheduled delays, TTL auto-expiry, YAML recipes,
//! and Ground-Truth `events.jsonl` logging (`planned` -> `applied` -> `cleared`).

use crate::backend::{DeviceMode, EndpointSnapshot};
use crate::error::FleetSimError;
use crate::events::{EventCategory, EventLog, EventPhase};
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const DEFAULT_SENSOR_PATH: &str = "3303/0/5700";

fn default_sensor_path() -> String {
    DEFAULT_SENSOR_PATH.to_string()
}

fn default_prob_one() -> f64 {
    1.0
}

/// Runner-layer fault kind (M2c-1).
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
}

impl FaultKind {
    pub fn kind_name(&self) -> &'static str {
        match self {
            FaultKind::SensorDrift { .. } => "sensor_drift",
            FaultKind::StuckValue { .. } => "stuck_value",
            FaultKind::Spikes { .. } => "spikes",
            FaultKind::MissedWakeup { .. } => "missed_wakeup",
            FaultKind::CrashLoop { .. } => "crash_loop",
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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FaultSpec {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(flatten)]
    pub kind: FaultKind,
    #[serde(default)]
    pub selector: FaultSelector,
    #[serde(default)]
    pub delay_seconds: Option<f64>,
    #[serde(default)]
    pub duration_seconds: Option<f64>,
}

impl FaultSpec {
    /// Validate parameters, probability bounds, and durations.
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
                if path.trim().is_empty() {
                    return Err(FleetSimError::Config(
                        "sensor_drift.path must be non-empty".into(),
                    ));
                }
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
                if path.trim().is_empty() {
                    return Err(FleetSimError::Config(
                        "stuck_value.path must be non-empty".into(),
                    ));
                }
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
                if path.trim().is_empty() {
                    return Err(FleetSimError::Config(
                        "spikes.path must be non-empty".into(),
                    ));
                }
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
                if !interval_seconds.is_finite() || *interval_seconds <= 0.0 {
                    return Err(FleetSimError::Config(
                        "crash_loop.interval_seconds must be > 0".into(),
                    ));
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
            if !delay.is_finite() || delay < 0.0 {
                return Err(FleetSimError::Config(
                    "fault delay_seconds must be >= 0".into(),
                ));
            }
        }
        if let Some(dur) = self.duration_seconds {
            if !dur.is_finite() || dur <= 0.0 {
                return Err(FleetSimError::Config(
                    "fault duration_seconds must be > 0".into(),
                ));
            }
        }
        Ok(())
    }
}

/// Standalone YAML recipe file schema (`fault apply --recipe <PATH>`).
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
        for fault in &recipe.faults {
            fault.validate()?;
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
    drift_ticks: HashMap<String, u64>,
    latched_values: HashMap<String, f64>,
    last_crash_at: HashMap<String, Instant>,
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
        }
    }
}

struct FaultEngineState {
    seed: u64,
    next_id: u64,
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
                event_log,
                entries: BTreeMap::new(),
            })),
        }
    }

    /// Register and schedule (or immediately activate) a fault against current endpoint snapshots.
    pub fn add_fault(
        &self,
        spec: FaultSpec,
        snapshots: &[EndpointSnapshot],
    ) -> Result<FaultSummary, FleetSimError> {
        spec.validate()?;

        let mut guard = self
            .inner
            .lock()
            .map_err(|_| FleetSimError::Control("fault engine lock poisoned".into()))?;

        let id = match spec.id.clone() {
            Some(custom) => {
                if guard.entries.contains_key(&custom) {
                    return Err(FleetSimError::Config(format!(
                        "fault id '{custom}' already exists"
                    )));
                }
                custom
            }
            None => loop {
                let candidate = format!("fault-{}", guard.next_id);
                guard.next_id += 1;
                if !guard.entries.contains_key(&candidate) {
                    break candidate;
                }
            },
        };

        let matched = select_endpoints(snapshots, &spec.selector, guard.seed, &id);
        let now_inst = Instant::now();
        let now_utc = Utc::now();
        let delay = Duration::from_secs_f64(spec.delay_seconds.unwrap_or(0.0));
        let activate_at = now_inst + delay;
        let active_immediately = delay.is_zero();

        let (expires_at, expires_at_utc) = match spec.duration_seconds {
            Some(dur) => {
                let d = Duration::from_secs_f64(dur);
                let exp_inst = activate_at + d;
                let total_ms = ((spec.delay_seconds.unwrap_or(0.0) + dur) * 1000.0).round() as i64;
                let exp_utc = (now_utc + ChronoDuration::milliseconds(total_ms))
                    .to_rfc3339_opts(SecondsFormat::Millis, true);
                (Some(exp_inst), Some(exp_utc))
            }
            None => (None, None),
        };

        // Ground-Truth: always emit `planned` when fault is registered.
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
            drift_ticks: HashMap::new(),
            latched_values: HashMap::new(),
            last_crash_at: HashMap::new(),
        };
        let summary = entry.to_summary();
        guard.entries.insert(id, entry);
        Ok(summary)
    }

    /// Advance scheduled activations and expire faults whose TTL has elapsed.
    pub fn tick_lifecycle(&self) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let now = Instant::now();
        let mut to_activate = Vec::new();
        let mut to_expire = Vec::new();

        for (id, entry) in &mut guard.entries {
            if !entry.active && entry.activate_at <= now {
                entry.active = true;
                to_activate.push((
                    id.clone(),
                    entry.spec.kind.clone(),
                    entry.matched_endpoints.iter().cloned().collect::<Vec<_>>(),
                ));
            }
            if let Some(exp) = entry.expires_at {
                if exp <= now {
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

        for (id, kind) in to_expire {
            guard.entries.remove(&id);
            guard.event_log.record(
                None,
                EventCategory::Fault,
                EventPhase::Cleared,
                json!({
                    "id": id,
                    "kind": kind,
                    "reason": "expired",
                }),
            );
        }
    }

    /// Remove a fault manually by ID. Returns `true` if found and removed.
    pub fn remove_fault(&self, id: &str) -> bool {
        let Ok(mut guard) = self.inner.lock() else {
            return false;
        };
        if let Some(entry) = guard.entries.remove(id) {
            guard.event_log.record(
                None,
                EventCategory::Fault,
                EventPhase::Cleared,
                json!({
                    "id": entry.id,
                    "kind": entry.spec.kind,
                    "reason": "manual",
                }),
            );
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
            guard.event_log.record(
                None,
                EventCategory::Fault,
                EventPhase::Cleared,
                json!({
                    "id": entry.id,
                    "kind": entry.spec.kind,
                    "reason": "shutdown",
                }),
            );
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

    /// Apply active telemetry faults (`sensor_drift`, `stuck_value`, `spikes`) in-place.
    pub fn apply_telemetry(&self, endpoint: &str, tick: u64, readings: &mut [(&str, f64)]) {
        self.tick_lifecycle();
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let seed = guard.seed;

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
                    for (p, val) in readings.iter_mut() {
                        if *p == path.as_str() {
                            *val = ((*val + offset) * 100.0).round() / 100.0;
                        }
                    }
                }
                FaultKind::StuckValue { path, value } => {
                    for (p, val) in readings.iter_mut() {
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
                        for (p, val) in readings.iter_mut() {
                            if *p == path.as_str() {
                                *val = ((*val + *delta) * 100.0).round() / 100.0;
                            }
                        }
                    }
                }
                FaultKind::MissedWakeup { .. } | FaultKind::CrashLoop { .. } => {}
            }
        }
    }

    /// Return `true` if any active `missed_wakeup` fault deterministically skips this UQ wakeup.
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
                let interval = Duration::from_secs_f64(interval_seconds);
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

fn deterministic_rng(seed: u64, fault_id: &str, endpoint: &str, tick: u64) -> StdRng {
    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    fault_id.hash(&mut hasher);
    endpoint.hash(&mut hasher);
    tick.hash(&mut hasher);
    StdRng::seed_from_u64(hasher.finish())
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

        // Sensor drift with max_offset clamp.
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
        assert_eq!(r2[0].1, 22.0); // clamped at max_offset=2.0

        // Stuck value (latched from first reading when value == None).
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

        // Spikes with probability 1.0 always adds delta.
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
        assert_eq!(recipe.faults.len(), 5);
    }
}
