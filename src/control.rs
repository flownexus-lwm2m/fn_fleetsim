// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Local HTTP control API powered by `axum`:
//! - TCP (`control_addr`): read-only `GET /status` and `GET /metrics` (B31)
//! - Unix domain socket (`control_socket`, mode `0600`, default under `$XDG_RUNTIME_DIR`):
//!   read + mutating endpoints (`/endpoints/{name}/{logs,restart,net,exec}`)

use crate::backend::{DeviceBackend, DeviceMode, EndpointSnapshot, NetOwner};
use crate::error::FleetSimError;
use crate::events::{EventCategory, EventLog, EventPhase};
use crate::faults::{FaultEngine, FaultRecipeFile, FaultSpec, FaultSummary};
use crate::proxy::UdpFaultProxy;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::time::Instant;

const MAX_UNIX_SOCKET_PATH_BYTES: usize = 100;

/// Aggregate endpoint counts reported by `GET /status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndpointCounts {
    pub total: usize,
    pub starting: usize,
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
    #[serde(default)]
    pub active_faults: usize,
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
    #[serde(default)]
    pub proxy_packets_forwarded: u64,
    #[serde(default)]
    pub proxy_packets_dropped: u64,
    #[serde(default)]
    pub proxy_packets_delayed: u64,
    #[serde(default)]
    pub proxy_port_rebinds: u64,
    pub cohorts: BTreeMap<String, CohortCounts>,
    #[serde(default)]
    pub endpoint_details: Vec<EndpointSnapshot>,
}

/// Response for `GET /endpoints/{name}/logs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogsResponse {
    pub endpoint: String,
    pub lines: Vec<String>,
}

/// Request body for `POST /endpoints/{name}/net`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetRequest {
    pub state: String,
}

/// Request body for `POST /endpoints/{name}/exec`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecRequest {
    pub command: String,
}

/// Response for `POST /endpoints/{name}/exec` (B29).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecResponse {
    pub ok: bool,
    pub endpoint: String,
    pub command: String,
    pub output: String,
}

/// Response for mutating control actions (`restart`, `net`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionResponse {
    pub ok: bool,
    pub endpoint: String,
    pub message: String,
}

/// Response for `POST /faults`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultAddResponse {
    pub ok: bool,
    pub id: String,
    pub matched_endpoints: Vec<String>,
    pub active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
}

/// Response for `DELETE /faults/{id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultDeleteResponse {
    pub ok: bool,
    pub id: String,
    pub message: String,
}

#[derive(Debug, Deserialize)]
struct LogsQuery {
    lines: Option<usize>,
}

/// Shared state read by the HTTP control servers.
pub struct ControlState {
    pub started_at: Instant,
    pub target: String,
    pub server_uri: String,
    pub run_dir: String,
    pub backend: Arc<dyn DeviceBackend>,
    pub event_log: EventLog,
    pub fault_engine: FaultEngine,
    pub udp_proxy: Option<Arc<UdpFaultProxy>>,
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
        let mut telemetry_queued: u64 = 0;
        let mut telemetry_acked: u64 = 0;
        let mut telemetry_rejected: u64 = 0;
        let mut telemetry_timed_out: u64 = 0;

        for s in &snaps {
            endpoints.total += 1;
            if s.starting && !s.alive {
                endpoints.starting += 1;
            }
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
            telemetry_queued += s.telemetry_queued;
            telemetry_acked += s.telemetry_acked;
            telemetry_rejected += s.telemetry_rejected;
            telemetry_timed_out += s.telemetry_timed_out;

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

        let proxy_stats = self
            .udp_proxy
            .as_ref()
            .map(|p| p.stats())
            .unwrap_or_default();

        FleetStatus {
            uptime_seconds: self.started_at.elapsed().as_secs(),
            target: self.target.clone(),
            server_uri: self.server_uri.clone(),
            run_dir: self.run_dir.clone(),
            backend: self.backend.name().to_string(),
            endpoints,
            fota_reboots,
            crashes,
            active_faults: self.fault_engine.active_count(),
            telemetry_sent,
            telemetry_failed,
            telemetry_queued,
            telemetry_acked,
            telemetry_rejected,
            telemetry_timed_out,
            proxy_packets_forwarded: proxy_stats.packets_forwarded,
            proxy_packets_dropped: proxy_stats.packets_dropped,
            proxy_packets_delayed: proxy_stats.packets_delayed,
            proxy_port_rebinds: proxy_stats.port_rebinds,
            cohorts,
            endpoint_details: snaps,
        }
    }
}

/// Read-only router served over TCP `control_addr` (B31).
fn build_readonly_router(state: Arc<ControlState>) -> Router {
    Router::new()
        .route("/status", get(handle_status))
        .route("/metrics", get(handle_metrics))
        .route("/faults", get(handle_faults_list))
        .with_state(state)
}

/// Full router (read + mutating endpoints) served over the `0600` Unix domain socket (B31).
fn build_full_router(state: Arc<ControlState>) -> Router {
    Router::new()
        .route("/status", get(handle_status))
        .route("/metrics", get(handle_metrics))
        .route("/faults", get(handle_faults_list).post(handle_faults_add))
        .route("/faults/batch", post(handle_faults_batch))
        .route("/faults/{id}", delete(handle_faults_delete))
        .route("/endpoints/{name}/logs", get(handle_endpoint_logs))
        .route("/endpoints/{name}/restart", post(handle_endpoint_restart))
        .route("/endpoints/{name}/net", post(handle_endpoint_net))
        .route("/endpoints/{name}/exec", post(handle_endpoint_exec))
        .with_state(state)
}

async fn handle_faults_list(State(state): State<Arc<ControlState>>) -> Json<Vec<FaultSummary>> {
    Json(state.fault_engine.list_faults())
}

async fn handle_faults_add(
    State(state): State<Arc<ControlState>>,
    Json(spec): Json<FaultSpec>,
) -> Response {
    // B52: Reject network faults when UDP proxy is disabled.
    if state.udp_proxy.is_none() && spec.kind.requires_udp_proxy() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": format!("network fault '{}' requires udp_proxy: true", spec.kind.kind_name())})),
        )
            .into_response();
    }
    let snapshots = state.backend.snapshots().await;
    match state.fault_engine.add_fault(spec, &snapshots) {
        Ok(summary) => Json(FaultAddResponse {
            ok: true,
            id: summary.id,
            matched_endpoints: summary.matched_endpoints,
            active: summary.active,
            expires_at: summary.expires_at,
        })
        .into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": err.to_string()})),
        )
            .into_response(),
    }
}

async fn handle_faults_batch(
    State(state): State<Arc<ControlState>>,
    Json(recipe): Json<FaultRecipeFile>,
) -> Response {
    if state.udp_proxy.is_none() {
        if let Some(net_fault) = recipe.faults.iter().find(|f| f.kind.requires_udp_proxy()) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("network fault '{}' requires udp_proxy: true", net_fault.kind.kind_name())})),
            )
                .into_response();
        }
    }
    let snapshots = state.backend.snapshots().await;
    match state
        .fault_engine
        .add_faults_batch(recipe.faults, &snapshots)
    {
        Ok(summaries) => {
            let responses: Vec<FaultAddResponse> = summaries
                .into_iter()
                .map(|s| FaultAddResponse {
                    ok: true,
                    id: s.id,
                    matched_endpoints: s.matched_endpoints,
                    active: s.active,
                    expires_at: s.expires_at,
                })
                .collect();
            Json(responses).into_response()
        }
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": err.to_string()})),
        )
            .into_response(),
    }
}

async fn handle_faults_delete(
    State(state): State<Arc<ControlState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if state.fault_engine.remove_fault(&id) {
        Json(FaultDeleteResponse {
            ok: true,
            id,
            message: "fault removed".to_string(),
        })
        .into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error": format!("unknown fault '{id}'")})),
        )
            .into_response()
    }
}

async fn handle_status(State(state): State<Arc<ControlState>>) -> Json<FleetStatus> {
    Json(state.snapshot().await)
}

async fn handle_metrics(State(state): State<Arc<ControlState>>) -> impl IntoResponse {
    let status = state.snapshot().await;
    let body = render_prometheus_metrics(&status);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

async fn handle_endpoint_logs(
    State(state): State<Arc<ControlState>>,
    AxumPath(name): AxumPath<String>,
    Query(query): Query<LogsQuery>,
) -> Response {
    let lines_count = query.lines.unwrap_or(100);
    match state.backend.read_logs(&name, lines_count).await {
        Ok(lines) => Json(LogsResponse {
            endpoint: name,
            lines,
        })
        .into_response(),
        Err(err) => error_response(&err),
    }
}

async fn handle_endpoint_restart(
    State(state): State<Arc<ControlState>>,
    AxumPath(name): AxumPath<String>,
) -> Response {
    match state.backend.restart_endpoint(&name).await {
        Ok(()) => {
            state.event_log.record(
                Some(&name),
                EventCategory::Control,
                EventPhase::Applied,
                json!({"action": "restart"}),
            );
            Json(ActionResponse {
                ok: true,
                endpoint: name,
                message: "restart initiated".to_string(),
            })
            .into_response()
        }
        Err(err) => error_response(&err),
    }
}

async fn handle_endpoint_net(
    State(state): State<Arc<ControlState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<NetRequest>,
) -> Response {
    let down = match req.state.to_ascii_lowercase().as_str() {
        "down" => true,
        "up" => false,
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("invalid net state '{other}' (expected 'up' or 'down')")})),
            )
                .into_response();
        }
    };

    let was_alive = state
        .backend
        .snapshots()
        .await
        .into_iter()
        .find(|s| s.endpoint == name)
        .map(|s| s.alive)
        .unwrap_or(false);

    match state
        .backend
        .set_network_down(&name, down, NetOwner::Manual)
        .await
    {
        Ok(applied) => {
            state.event_log.record(
                Some(&name),
                EventCategory::Control,
                EventPhase::Applied,
                json!({"action": "net", "state": if down { "down" } else { "up" }, "applied": applied, "queued": !was_alive && applied}),
            );
            let message = if applied && !was_alive && down {
                "queued: applies at next start".to_string()
            } else if applied {
                format!("network set {}", if down { "down" } else { "up" })
            } else {
                "endpoint is not alive".to_string()
            };
            Json(ActionResponse {
                ok: applied,
                endpoint: name,
                message,
            })
            .into_response()
        }
        Err(err) => error_response(&err),
    }
}

async fn handle_endpoint_exec(
    State(state): State<Arc<ControlState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<ExecRequest>,
) -> Response {
    if req.command.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "command must not be empty"})),
        )
            .into_response();
    }
    match state.backend.exec_command(&name, &req.command).await {
        Ok(result) => {
            let output = result.lines.join("\n");
            state.event_log.record(
                Some(&name),
                EventCategory::Control,
                EventPhase::Applied,
                json!({"action": "exec", "command": req.command, "ok": result.ok}),
            );
            Json(ExecResponse {
                ok: result.ok,
                endpoint: name,
                command: req.command,
                output,
            })
            .into_response()
        }
        Err(err) => error_response(&err),
    }
}

fn error_response(err: &FleetSimError) -> Response {
    let msg = err.to_string();
    let status = if msg.to_ascii_lowercase().contains("unknown endpoint") {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    (status, Json(json!({"error": msg}))).into_response()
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

    out.push_str("# HELP fn_fleetsim_endpoints_down Endpoints currently taken down by churn or manual net.\n");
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

    out.push_str("# HELP fn_fleetsim_faults_active Currently active injected faults.\n");
    out.push_str("# TYPE fn_fleetsim_faults_active gauge\n");
    out.push_str(&format!(
        "fn_fleetsim_faults_active {}\n",
        status.active_faults
    ));

    out.push_str("# HELP fn_fleetsim_telemetry_sent_total Cumulative telemetry sends queued.\n");
    out.push_str("# TYPE fn_fleetsim_telemetry_sent_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_sent_total {}\n",
        status.telemetry_sent
    ));

    out.push_str("# HELP fn_fleetsim_telemetry_queued_total Cumulative telemetry sends queued on endpoints.\n");
    out.push_str("# TYPE fn_fleetsim_telemetry_queued_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_queued_total {}\n",
        status.telemetry_queued
    ));

    out.push_str("# HELP fn_fleetsim_telemetry_acked_total Cumulative telemetry sends acknowledged by server.\n");
    out.push_str("# TYPE fn_fleetsim_telemetry_acked_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_acked_total {}\n",
        status.telemetry_acked
    ));

    out.push_str("# HELP fn_fleetsim_telemetry_rejected_total Cumulative telemetry sends rejected by server.\n");
    out.push_str("# TYPE fn_fleetsim_telemetry_rejected_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_rejected_total {}\n",
        status.telemetry_rejected
    ));

    out.push_str(
        "# HELP fn_fleetsim_telemetry_timed_out_total Cumulative telemetry sends timed out.\n",
    );
    out.push_str("# TYPE fn_fleetsim_telemetry_timed_out_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_timed_out_total {}\n",
        status.telemetry_timed_out
    ));

    out.push_str(
        "# HELP fn_fleetsim_telemetry_failed_total Cumulative telemetry shell/command failures.\n",
    );
    out.push_str("# TYPE fn_fleetsim_telemetry_failed_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_telemetry_failed_total {}\n",
        status.telemetry_failed
    ));

    out.push_str(
        "# HELP fn_fleetsim_proxy_packets_forwarded_total Cumulative UDP packets forwarded by the fault proxy.\n",
    );
    out.push_str("# TYPE fn_fleetsim_proxy_packets_forwarded_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_proxy_packets_forwarded_total {}\n",
        status.proxy_packets_forwarded
    ));

    out.push_str(
        "# HELP fn_fleetsim_proxy_packets_dropped_total Cumulative UDP packets dropped by the fault proxy.\n",
    );
    out.push_str("# TYPE fn_fleetsim_proxy_packets_dropped_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_proxy_packets_dropped_total {}\n",
        status.proxy_packets_dropped
    ));

    out.push_str(
        "# HELP fn_fleetsim_proxy_packets_delayed_total Cumulative UDP packets delayed by the fault proxy.\n",
    );
    out.push_str("# TYPE fn_fleetsim_proxy_packets_delayed_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_proxy_packets_delayed_total {}\n",
        status.proxy_packets_delayed
    ));

    out.push_str(
        "# HELP fn_fleetsim_proxy_port_rebinds_total Cumulative upstream UDP source-port rebinds.\n",
    );
    out.push_str("# TYPE fn_fleetsim_proxy_port_rebinds_total counter\n");
    out.push_str(&format!(
        "fn_fleetsim_proxy_port_rebinds_total {}\n",
        status.proxy_port_rebinds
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

/// Pre-bound TCP + Unix socket listeners (B25: bound before mutating state_dir or logs/latest).
pub struct BoundControlListeners {
    pub tcp_listener: TcpListener,
    pub tcp_addr: SocketAddr,
    pub unix_listener: UnixListener,
    pub socket_path: PathBuf,
}

/// Bind TCP `control_addr` and Unix domain socket `socket_path` (mode `0600`),
/// checking the 100-byte Unix socket path limit with a clear error (B25, B30, B31).
pub async fn bind_control_listeners(
    addr: SocketAddr,
    socket_path: PathBuf,
) -> Result<BoundControlListeners, FleetSimError> {
    if socket_path.as_os_str().len() > MAX_UNIX_SOCKET_PATH_BYTES {
        return Err(FleetSimError::Control(format!(
            "Unix socket path '{}' ({} bytes) exceeds {} bytes; set `control_socket:` in YAML to a shorter path",
            socket_path.display(),
            socket_path.as_os_str().len(),
            MAX_UNIX_SOCKET_PATH_BYTES
        )));
    }

    let tcp_listener = TcpListener::bind(addr)
        .await
        .map_err(|e| FleetSimError::Control(format!("failed to bind TCP {addr}: {e}")))?;
    let tcp_addr = tcp_listener.local_addr()?;

    if let Some(parent) = socket_path.parent() {
        fs::create_dir_all(parent)?;
    }
    if socket_path.exists() {
        let _ = fs::remove_file(&socket_path);
    }
    let unix_listener = UnixListener::bind(&socket_path).map_err(|e| {
        FleetSimError::Control(format!(
            "failed to bind Unix socket {}: {e} (hint: set `control_socket:` to a shorter writable path)",
            socket_path.display()
        ))
    })?;
    // B31: Restrict mutating Unix socket permissions to owner only (0600).
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;

    Ok(BoundControlListeners {
        tcp_listener,
        tcp_addr,
        unix_listener,
        socket_path,
    })
}

/// Handles returned by `serve_control_listeners`.
pub struct ControlServers {
    pub tcp_addr: SocketAddr,
    pub socket_path: PathBuf,
    pub tasks: Vec<tokio::task::JoinHandle<()>>,
}

/// Serve read-only routes on TCP and full (read + mutating) routes on Unix socket,
/// updating `<log_dir>/control.sock` symlink atomically.
pub fn serve_control_listeners(
    bound: BoundControlListeners,
    latest_sock_link: Option<&Path>,
    state: Arc<ControlState>,
    shutdown: watch::Receiver<bool>,
) -> Result<ControlServers, FleetSimError> {
    if let Some(link_path) = latest_sock_link {
        update_socket_symlink(link_path, &bound.socket_path)?;
    }

    let tcp_app = build_readonly_router(Arc::clone(&state));
    let tcp_shutdown = shutdown.clone();
    let tcp_task = tokio::spawn(async move {
        let _ = axum::serve(bound.tcp_listener, tcp_app)
            .with_graceful_shutdown(wait_shutdown(tcp_shutdown))
            .await;
    });

    let unix_app = build_full_router(state);
    let unix_path_cleanup = bound.socket_path.clone();
    let unix_task = tokio::spawn(async move {
        let _ = axum::serve(bound.unix_listener, unix_app)
            .with_graceful_shutdown(wait_shutdown(shutdown))
            .await;
        let _ = fs::remove_file(&unix_path_cleanup);
    });

    Ok(ControlServers {
        tcp_addr: bound.tcp_addr,
        socket_path: bound.socket_path,
        tasks: vec![tcp_task, unix_task],
    })
}

async fn wait_shutdown(mut rx: watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

#[cfg(unix)]
fn update_socket_symlink(link_path: &Path, target: &Path) -> Result<(), FleetSimError> {
    use std::os::unix::fs::symlink;

    if let Some(parent) = link_path.parent() {
        fs::create_dir_all(parent)?;
        let tmp = parent.join(format!(".control.sock.{}.tmp", std::process::id()));
        let _ = fs::remove_file(&tmp);
        symlink(target, &tmp)?;
        fs::rename(&tmp, link_path)?;
    }
    Ok(())
}

enum ControlTarget<'a> {
    Tcp(&'a str),
    Unix(&'a Path),
}

fn parse_control_target(control: &str) -> ControlTarget<'_> {
    if let Some(path) = control.strip_prefix("unix://") {
        ControlTarget::Unix(Path::new(path))
    } else if control.starts_with('/')
        || control.starts_with("./")
        || control.starts_with("../")
        || control.ends_with(".sock")
    {
        ControlTarget::Unix(Path::new(control))
    } else {
        ControlTarget::Tcp(control.strip_prefix("http://").unwrap_or(control))
    }
}

/// Fetch `GET /status` from a running `fn_fleetsim` control server (TCP or Unix socket).
pub async fn fetch_status(control: &str) -> Result<FleetStatus, FleetSimError> {
    let body = http_request(control, "GET", "/status", None).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from /status: {e}")))
}

/// Fetch `GET /endpoints/{name}/logs?lines={lines}` (Unix socket).
pub async fn fetch_logs(
    control: &str,
    endpoint: &str,
    lines: usize,
) -> Result<LogsResponse, FleetSimError> {
    let path = format!("/endpoints/{endpoint}/logs?lines={lines}");
    let body = http_request(control, "GET", &path, None).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from /logs: {e}")))
}

/// Send `POST /endpoints/{name}/restart` (Unix socket).
pub async fn post_restart(control: &str, endpoint: &str) -> Result<ActionResponse, FleetSimError> {
    let path = format!("/endpoints/{endpoint}/restart");
    let body = http_request(control, "POST", &path, Some("{}")).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from /restart: {e}")))
}

/// Send `POST /endpoints/{name}/net` with `{"state": "up"|"down"}` (Unix socket).
pub async fn post_net(
    control: &str,
    endpoint: &str,
    state: &str,
) -> Result<ActionResponse, FleetSimError> {
    let path = format!("/endpoints/{endpoint}/net");
    let payload = serde_json::to_string(&NetRequest {
        state: state.to_string(),
    })
    .map_err(|e| FleetSimError::Control(e.to_string()))?;
    let body = http_request(control, "POST", &path, Some(&payload)).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from /net: {e}")))
}

/// Send `POST /endpoints/{name}/exec` with `{"command": "..."}` (Unix socket).
pub async fn post_exec(
    control: &str,
    endpoint: &str,
    command: &str,
) -> Result<ExecResponse, FleetSimError> {
    let path = format!("/endpoints/{endpoint}/exec");
    let payload = serde_json::to_string(&ExecRequest {
        command: command.to_string(),
    })
    .map_err(|e| FleetSimError::Control(e.to_string()))?;
    let body = http_request(control, "POST", &path, Some(&payload)).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from /exec: {e}")))
}

/// Fetch `GET /faults` from a running simulator (TCP or Unix socket).
pub async fn fetch_faults(control: &str) -> Result<Vec<FaultSummary>, FleetSimError> {
    let body = http_request(control, "GET", "/faults", None).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from /faults: {e}")))
}

/// Send `POST /faults` to inject a fault (Unix socket).
pub async fn post_fault(
    control: &str,
    spec: &FaultSpec,
) -> Result<FaultAddResponse, FleetSimError> {
    let payload = serde_json::to_string(spec).map_err(|e| FleetSimError::Control(e.to_string()))?;
    let body = http_request(control, "POST", "/faults", Some(&payload)).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from POST /faults: {e}")))
}

/// Send `POST /faults/batch` to atomically apply a recipe of faults (Unix socket, B44).
pub async fn post_faults_batch(
    control: &str,
    recipe: &FaultRecipeFile,
) -> Result<Vec<FaultAddResponse>, FleetSimError> {
    let payload =
        serde_json::to_string(recipe).map_err(|e| FleetSimError::Control(e.to_string()))?;
    let body = http_request(control, "POST", "/faults/batch", Some(&payload)).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from POST /faults/batch: {e}")))
}

/// Send `DELETE /faults/{id}` to remove a fault (Unix socket).
pub async fn delete_fault(control: &str, id: &str) -> Result<FaultDeleteResponse, FleetSimError> {
    let path = format!("/faults/{id}");
    let body = http_request(control, "DELETE", &path, None).await?;
    serde_json::from_str(&body)
        .map_err(|e| FleetSimError::Control(format!("invalid JSON from DELETE /faults: {e}")))
}

/// Minimal HTTP/1.1 GET helper supporting TCP and Unix domain sockets.
pub async fn http_get(control: &str, path: &str) -> Result<String, FleetSimError> {
    http_request(control, "GET", path, None).await
}

async fn http_request(
    control: &str,
    method: &str,
    path: &str,
    json_body: Option<&str>,
) -> Result<String, FleetSimError> {
    match parse_control_target(control) {
        ControlTarget::Tcp(addr) => {
            let mut stream = TcpStream::connect(addr)
                .await
                .map_err(|e| FleetSimError::Control(format!("failed to connect to {addr}: {e}")))?;
            exchange_http(&mut stream, addr, method, path, json_body).await
        }
        ControlTarget::Unix(sock_path) => {
            let mut stream = UnixStream::connect(sock_path).await.map_err(|e| {
                FleetSimError::Control(format!(
                    "failed to connect to Unix socket {}: {e}",
                    sock_path.display()
                ))
            })?;
            exchange_http(&mut stream, "localhost", method, path, json_body).await
        }
    }
}

async fn exchange_http<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    host: &str,
    method: &str,
    path: &str,
    json_body: Option<&str>,
) -> Result<String, FleetSimError> {
    let req = if let Some(body) = json_body {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    } else {
        format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")
    };

    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| FleetSimError::Control(format!("failed to write request: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| FleetSimError::Control(format!("failed to flush request: {e}")))?;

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
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let decoded_body = if headers
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        decode_chunked(body)
    } else {
        body.to_string()
    };

    if !(200..300).contains(&status_code) {
        return Err(FleetSimError::Control(format!(
            "HTTP {status_line}: {}",
            decoded_body.trim()
        )));
    }
    Ok(decoded_body)
}

fn decode_chunked(mut input: &str) -> String {
    let mut out = String::new();
    while let Some((size_hex, rest)) = input.split_once("\r\n") {
        let Ok(size) = usize::from_str_radix(size_hex.trim(), 16) else {
            break;
        };
        if size == 0 || rest.len() < size {
            break;
        }
        out.push_str(&rest[..size]);
        input = rest[size..].strip_prefix("\r\n").unwrap_or("");
    }
    out
}
