// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Ground-Truth JSONL event log (`<run_dir>/events.jsonl`).
//!
//! Records fleet lifecycle, endpoint registration, FOTA, crashes, churn, manual
//! control actions, and (in M2c) fault injections with UTC timestamps and seed.

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// High-level event category in `events.jsonl`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EventCategory {
    Lifecycle,
    Registration,
    Fota,
    Crash,
    Churn,
    Control,
    Fault,
}

/// Phase of an event in `events.jsonl`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EventPhase {
    Planned,
    Applied,
    Cleared,
    Observed,
}

/// One JSONL record written to `<run_dir>/events.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroundTruthEvent {
    pub ts: String,
    pub run_id: String,
    pub seed: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub category: EventCategory,
    pub phase: EventPhase,
    pub detail: Value,
}

struct EventLogInner {
    run_id: String,
    seed: u64,
    writer: Option<Mutex<BufWriter<File>>>,
}

/// Thread-safe handle for appending ground-truth events to `<run_dir>/events.jsonl`.
#[derive(Clone)]
pub struct EventLog {
    inner: Arc<EventLogInner>,
}

impl std::fmt::Debug for EventLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventLog")
            .field("run_id", &self.inner.run_id)
            .field("seed", &self.inner.seed)
            .finish()
    }
}

impl EventLog {
    /// Open or create `<run_dir>/events.jsonl`.
    pub fn open(run_dir: &Path, seed: u64) -> io::Result<Self> {
        fs::create_dir_all(run_dir)?;
        let run_id = run_dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("run")
            .to_string();
        let path = run_dir.join("events.jsonl");
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            inner: Arc::new(EventLogInner {
                run_id,
                seed,
                writer: Some(Mutex::new(BufWriter::new(file))),
            }),
        })
    }

    /// Create an in-memory no-op event log (useful in unit tests).
    pub fn noop() -> Self {
        Self {
            inner: Arc::new(EventLogInner {
                run_id: "test".to_string(),
                seed: 0,
                writer: None,
            }),
        }
    }

    /// Append one structured event line to `events.jsonl`.
    pub fn record(
        &self,
        endpoint: Option<&str>,
        category: EventCategory,
        phase: EventPhase,
        detail: Value,
    ) {
        let Some(ref mutex) = self.inner.writer else {
            return;
        };
        let event = GroundTruthEvent {
            ts: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            run_id: self.inner.run_id.clone(),
            seed: self.inner.seed,
            endpoint: endpoint.map(str::to_string),
            category,
            phase,
            detail,
        };
        if let Ok(line) = serde_json::to_string(&event) {
            if let Ok(mut w) = mutex.lock() {
                let _ = w.write_all(line.as_bytes());
                let _ = w.write_all(b"\n");
                let _ = w.flush();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    #[test]
    fn writes_valid_jsonl_records() {
        let dir = tempdir().unwrap();
        let run_dir = dir.path().join("20261228-120000");
        let log = EventLog::open(&run_dir, 42).unwrap();

        log.record(
            None,
            EventCategory::Lifecycle,
            EventPhase::Applied,
            json!({"event": "fleet_started"}),
        );
        log.record(
            Some("sim-01"),
            EventCategory::Registration,
            EventPhase::Observed,
            json!({"state": "registered"}),
        );

        let content = fs::read_to_string(run_dir.join("events.jsonl")).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2);

        let ev1: GroundTruthEvent = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(ev1.run_id, "20261228-120000");
        assert_eq!(ev1.seed, 42);
        assert_eq!(ev1.endpoint, None);
        assert_eq!(ev1.category, EventCategory::Lifecycle);
        assert_eq!(ev1.phase, EventPhase::Applied);

        let ev2: GroundTruthEvent = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(ev2.endpoint.as_deref(), Some("sim-01"));
        assert_eq!(ev2.category, EventCategory::Registration);
        assert_eq!(ev2.phase, EventPhase::Observed);
    }
}
