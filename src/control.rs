// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Local HTTP control API (`/status` JSON, `/metrics` Prometheus) and client helper.

use crate::backend::{DeviceBackend, DeviceMode, EndpointSnapshot};
use crate::error::FleetSimError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::{sleep, Instant};

/// Aggregate endpoint counts reported by `GET /status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndpointCounts {
    pub total: usize,
    pub alive: usize,
    pub registered: usize,
    pub down: usize,
    pub online_total: usize,
    pub online_alive: usize,
    pub queue_total: usize,
    pub queue_alive: usize,
}

/// Per-cohort endpoint counts reported by `GET /status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CohortCounts {
    pub total: usize,
    pub alive: usize,
    pub registered: usize,
    pub down: usize,
}

/// JSON payload returned by `GET /status`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FleetStatus {
    pub uptime_seconds: u64,
    pub target: String,
    pub server_uri: String,
    pub run_dir: String,
    pub backend: String,
    pub endpoints: EndpointCounts,
    pub fota_reboots: u64,
    pub crashes: u64,
    pub telemetry_sent: u64,
    pub telemetry_failed: u64,
    pub cohorts: BTreeMap<String, CohortCounts>,
    #[serde(default)]
    pub endpoint_details: Vec<EndpointSnapshot>,
}

/// Shared state read by the HTTP control server.
pub struct ControlState {
    pub started_at: Instant,
    pub target: String,
    pub server_uri: String,
    pub run_dir: String,
    pub backend: Arc<dyn DeviceBackend>,
}

impl ControlState {
    /// Collect a fresh `FleetStatus` snapshot from the backend.
    pub async fn snapshot(&self) -> FleetStatus {
        let snaps = self.backend.snapshots().await;
        let mut endpoints = EndpointCounts::default();
        let mut cohorts: BTreeMap<String, CohortCounts> = BTreeMap::new();
        let mut fota_reboots: u64 = 0;
        let mut crashes: u64 = 0;
        let mut telemetry_sent: u64 = 0;
        let mut telemetry_failed: u64 = 0;

        for s in &snaps {
            endpoints.total += 1;
            if s.alive {
                endpoints.alive += 1;
            }
            if s.registered {
                endpoints.registered += 1;
            }
            if s.net_down {
                endpoints.down += 1;
            }
            match s.mode {
                DeviceMode::U => {
                    endpoints.online_total += 1;
                    if s.alive {
                        endpoints.online_alive += 1;
                    }
                }
                DeviceMode::UQ => {
                    endpoints.queue_total += 1;
                    if s.alive {
                        endpoints.queue_alive += 1;
                    }
                }
            }
            fota_reboots += s.fota_reboots;
            crashes += s.crashes;
            telemetry_sent += s.telemetry_sent;
            telemetry_failed += s.telemetry_failed;

            let entry = cohorts.entry(s.cohort.clone()).or_default();
            entry.total += 1;
            if s.alive {
                entry.alive += 1;
            }
            if s.registered {
                entry.registered += 1;
            }
            if s.net_down {
                entry.down += 1;
            }
        }

        FleetStatus {
            uptime_seconds: self.started_at.elapsed().as_secs(),
            target: self.target.clone(),
            server_uri: self.server_uri.clone(),
            run_dir: self.run_dir.clone(),
            backend: self.backend.name().to_string(),
            endpoints,
            fota_reboots,
            crashes,
            telemetry_sent,
            telemetry_failed,
            cohorts,
            endpoint_details: snaps,
        }
    }
}

/// Render `FleetStatus` in Prometheus text exposition format (`0.0.4`).
pub fn render_prometheus_metrics(status: &FleetStatus) -> String {
    let mut out = String::new();
    out.push_str("# HELP fn_fleetsim_uptime_seconds Simulator uptime in seconds.\n");
    out.push_str("# TYPE fn_fleetsim_uptime_seconds gauge\n");
    out.push_str(&format!(
        "fn_fleetsim_uptime_seconds {}\n",
        status.uptime_seconds
    ));

    out.push_str("# HELP fn_fleetsim_endpoints_total Total configured endpoints.\n");
    out.push_str("# TYPE fn_fleetsim_endpoints_total gauge\n");
    out.push_str(&format!(
        "fn_fleetsim_endpoints_total {}\n",
        status.endpoints.total
    ));

    out.push_str("# HELP fn_fleetsim_endpoints_alive Currently running endpoints.\n");
    out.push_str("# TYPE fn_fleetsim_endpoints_alive gauge\n");
    out.push_str(&format!(
        "fn_fleetsim_endpoints_alive {}\n",
        status.endpoints.alive
    ));

    out.push_str("# HELP fn_fleetsim_endpoints_registered Currently registered LwM2M endpoints.\n");
    out.push_str("# TYPE fn_fleetsim_endpoints_registered gauge\n");
    out.push_str(&format!(
        "fn_fleetsim_endpoints_registered {}\n",
        status.endpoints.registered
    ));

    out.push_str("# HELP fn_fleetsim_endpoints_down Endpoints currently taken down by churn.\n");
    out.push_str("# TYPE fn_fleetsim_endpoints_down gauge\n");
    out.push_str(&format!(
        "fn_fleetsim_endpoints_down {}\n",
        status.endpoints.down
    ));

    out.push_str("# HELP fn_fleetsim_fota_reboots_total Cumulative simulated FOTA reboots.\n");
    out.push_str("# TYPE fn_fleetsim_fota_reboots_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_fota_reboots_total {}\n",
        status.fota_reboots
    ));

    out.push_str("# HELP fn_fleetsim_crashes_total Cumulative unexpected endpoint crashes.\n");
    out.push_str("# TYPE fn_fleetsim_crashes_total counter\n");
    out.push_str(&format!("fn_fleetsim_crashes_total {}\n", status.crashes));

    out.push_str("# HELP fn_fleetsim_telemetry_sent_total Cumulative telemetry sends succeeded.\n");
    out.push_str("# TYPE fn_fleetsim_telemetry_sent_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_sent_total {}\n",
        status.telemetry_sent
    ));

    out.push_str("# HELP fn_fleetsim_telemetry_failed_total Cumulative telemetry sends failed.\n");
    out.push_str("# TYPE fn_fleetsim_telemetry_failed_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_failed_total {}\n",
        status.telemetry_failed
    ));

    if !status.cohorts.is_empty() {
        out.push_str("# HELP fn_fleetsim_cohort_endpoints_total Total endpoints per cohort.\n");
        out.push_str("# TYPE fn_fleetsim_cohort_endpoints_total gauge\n");
        for (name, c) in &status.cohorts {
            let escaped = escape_prom_label(name);
            out.push_str(&format!(
                "fn_fleetsim_cohort_endpoints_total{{cohort=\"{escaped}\"}} {}\n",
                c.total
            ));
        }

        out.push_str("# HELP fn_fleetsim_cohort_endpoints_alive Alive endpoints per cohort.\n");
        out.push_str("# TYPE fn_fleetsim_cohort_endpoints_alive gauge\n");
        for (name, c) in &status.cohorts {
            let escaped = escape_prom_label(name);
            out.push_str(&format!(
                "fn_fleetsim_cohort_endpoints_alive{{cohort=\"{escaped}\"}} {}\n",
                c.alive
            ));
        }

        out.push_str(
            "# HELP fn_fleetsim_cohort_endpoints_registered Registered endpoints per cohort.\n",
        );
        out.push_str("# TYPE fn_fleetsim_cohort_endpoints_registered gauge\n");
        for (name, c) in &status.cohorts {
            let escaped = escape_prom_label(name);
            out.push_str(&format!(
                "fn_fleetsim_cohort_endpoints_registered{{cohort=\"{escaped}\"}} {}\n",
                c.registered
            ));
        }

        out.push_str("# HELP fn_fleetsim_cohort_endpoints_down Down endpoints per cohort.\n");
        out.push_str("# TYPE fn_fleetsim_cohort_endpoints_down gauge\n");
        for (name, c) in &status.cohorts {
            let escaped = escape_prom_label(name);
            out.push_str(&format!(
                "fn_fleetsim_cohort_endpoints_down{{cohort=\"{escaped}\"}} {}\n",
                c.down
            ));
        }
    }

    out
}

fn escape_prom_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Bind the HTTP control listener and spawn its accept loop until `shutdown` fires.
/// Returns the bound `SocketAddr` (useful when binding port `0` in tests).
pub async fn start_control_server(
    addr: SocketAddr,
    state: Arc<ControlState>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>), FleetSimError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| FleetSimError::Control(format!("failed to bind {addr}: {e}")))?;
    let local_addr = listener.local_addr()?;

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let st = Arc::clone(&state);
                            tokio::spawn(async move {
                                let _ = handle_connection(stream, st).await;
                            });
                        }
                        Err(err) => {
                            // B15: Never terminate the control API on transient accept errors (e.g. EMFILE).
                            eprintln!("[control] accept error (retrying): {err}");
                            sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        }
    });

    Ok((local_addr, handle))
}

async fn handle_connection(mut stream: TcpStream, state: Arc<ControlState>) -> std::io::Result<()> {
    let mut buf = [0u8; 4096];
    let n = stream.read(&mut buf).await?;
    if n == 0 {
        return Ok(());
    }

    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("");
    let path = raw_path.split('?').next().unwrap_or("");

    if method != "GET" {
        write_http_response(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            "method not allowed\n",
        )
        .await?;
        return Ok(());
    }

    match path {
        "/status" => {
            let status = state.snapshot().await;
            let body = serde_json::to_string_pretty(&status).unwrap_or_else(|_| "{}".to_string());
            write_http_response(&mut stream, "200 OK", "application/json", &body).await?;
        }
        "/metrics" => {
            let status = state.snapshot().await;
            let body = render_prometheus_metrics(&status);
            write_http_response(
                &mut stream,
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                &body,
            )
            .await?;
        }
        _ => {
            write_http_response(
                &mut stream,
                "404 Not Found",
                "text/plain; charset=utf-8",
                "not found\n",
            )
            .await?;
        }
    }

    Ok(())
}

async fn write_http_response(
    stream: &mut TcpStream,
    status_line: &str,
    content_type: &str,
    body: &str,
) -> std::io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

/// Fetch `GET /status` from a running `fn_fleetsim` control server.
pub async fn fetch_status(control_addr: &str) -> Result<FleetStatus, FleetSimError> {
    let body = http_get(control_addr, "/status").await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from /status: {e}")))
}

/// Minimal HTTP/1.1 GET helper for the local control API.
pub async fn http_get(control_addr: &str, path: &str) -> Result<String, FleetSimError> {
    let addr = control_addr.strip_prefix("http://").unwrap_or(control_addr);
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| FleetSimError::Control(format!("failed to connect to {addr}: {e}")))?;

    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| FleetSimError::Control(format!("failed to write request: {e}")))?;

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .map_err(|e| FleetSimError::Control(format!("failed to read response: {e}")))?;

    let text = String::from_utf8_lossy(&response);
    let (headers, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| FleetSimError::Control("malformed HTTP response".into()))?;
    let status_line = headers.lines().next().unwrap_or("");
    if !status_line.contains("200") {
        return Err(FleetSimError::Control(format!(
            "unexpected HTTP status: {status_line}"
        )));
    }
    Ok(body.to_string())
}
