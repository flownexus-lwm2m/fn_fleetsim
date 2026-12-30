// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! `FleetRunner`: orchestrates startup, tick-deterministic telemetry & UQ wakeups,
//! runner fault injection, churn, TCP + Unix control API, Ground-Truth JSONL events,
//! and clean teardown.

use crate::backend::{DeviceBackend, DeviceMode, DeviceSpec, NetOwner, TelemetrySample};
use crate::config::{default_control_socket_path, FleetConfig};
use crate::control::{
    bind_control_listeners, serve_control_listeners, BoundControlListeners, ControlState,
    FleetStatus,
};
use crate::error::FleetSimError;
use crate::events::{EventCategory, EventLog, EventPhase};
use crate::faults::FaultEngine;
use crate::logs::create_run_log_dir;
use crate::proxy::UdpFaultProxy;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::f64::consts::TAU;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::{watch, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, Instant};

const MAX_CONCURRENT_SHELL_OPS: usize = 64;
const ERROR_GROUP_WINDOW: Duration = Duration::from_secs(5);

struct ErrorBucket {
    window_start: Instant,
    suppressed: u64,
    last_endpoint: String,
    last_error: String,
}

/// Groups repetitive per-endpoint outage errors into periodic stderr summaries.
#[derive(Clone, Default)]
struct ErrorAggregator {
    buckets: Arc<StdMutex<HashMap<&'static str, ErrorBucket>>>,
}

impl ErrorAggregator {
    fn report(&self, category: &'static str, endpoint: &str, err: &FleetSimError) {
        let now = Instant::now();
        let Ok(mut guard) = self.buckets.lock() else {
            eprintln!("[{category}] {endpoint}: {err}");
            return;
        };
        match guard.get_mut(category) {
            None => {
                eprintln!("[{category}] {endpoint}: {err}");
                guard.insert(
                    category,
                    ErrorBucket {
                        window_start: now,
                        suppressed: 0,
                        last_endpoint: endpoint.to_string(),
                        last_error: err.to_string(),
                    },
                );
            }
            Some(bucket) => {
                if now.duration_since(bucket.window_start) >= ERROR_GROUP_WINDOW {
                    if bucket.suppressed > 0 {
                        eprintln!(
                            "[{category}] {} additional error(s) in last {}s (latest {}: {})",
                            bucket.suppressed,
                            ERROR_GROUP_WINDOW.as_secs(),
                            bucket.last_endpoint,
                            bucket.last_error
                        );
                    }
                    eprintln!("[{category}] {endpoint}: {err}");
                    bucket.window_start = now;
                    bucket.suppressed = 0;
                    bucket.last_endpoint = endpoint.to_string();
                    bucket.last_error = err.to_string();
                } else {
                    bucket.suppressed += 1;
                    bucket.last_endpoint = endpoint.to_string();
                    bucket.last_error = err.to_string();
                }
            }
        }
    }

    fn flush_expired(&self) {
        let now = Instant::now();
        let Ok(mut guard) = self.buckets.lock() else {
            return;
        };
        guard.retain(|category, bucket| {
            if now.duration_since(bucket.window_start) >= ERROR_GROUP_WINDOW {
                if bucket.suppressed > 0 {
                    eprintln!(
                        "[{category}] {} additional error(s) in last {}s (latest {}: {})",
                        bucket.suppressed,
                        ERROR_GROUP_WINDOW.as_secs(),
                        bucket.last_endpoint,
                        bucket.last_error
                    );
                }
                false
            } else {
                true
            }
        });
    }

    fn flush_all(&self) {
        let Ok(mut guard) = self.buckets.lock() else {
            return;
        };
        for (category, bucket) in guard.drain() {
            if bucket.suppressed > 0 {
                eprintln!(
                    "[{category}] {} additional error(s) before shutdown (latest {}: {})",
                    bucket.suppressed, bucket.last_endpoint, bucket.last_error
                );
            }
        }
    }
}

/// Runtime options for `FleetRunner`.
#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    /// Abort startup immediately if any endpoint fails to start.
    pub fail_fast: bool,
    /// Optional maximum run duration before automatic clean shutdown.
    pub duration: Option<Duration>,
}

/// Deterministic sine-wave temperature (°C) and humidity (%RH) sensor readings.
pub fn sine_sensor_readings(sim_time_seconds: f64, phase: f64) -> TelemetrySample {
    let angle = (TAU * sim_time_seconds / 600.0) + phase;
    let temperature_c = ((20.0 + 4.0 * angle.sin()) * 100.0).round() / 100.0;
    let humidity_pct = ((50.0 + 10.0 * (angle + 1.0).sin()) * 100.0).round() / 100.0;
    TelemetrySample {
        temperature_c,
        humidity_pct,
    }
}

/// Tick-deterministic sine-wave sensor readings independent of wall-clock jitter.
pub fn sine_sensor_readings_at_tick(
    tick: u64,
    interval_seconds: f64,
    phase: f64,
) -> TelemetrySample {
    let sim_time = (tick as f64) * interval_seconds;
    sine_sensor_readings(sim_time, phase)
}

/// Format a concise one-line status summary for stdout logging.
pub fn format_status_line(status: &FleetStatus) -> String {
    let mut parts = vec![
        format!("uptime={}s", status.uptime_seconds),
        format!(
            "U={}/{}",
            status.endpoints.online_alive, status.endpoints.online_total
        ),
        format!(
            "UQ={}/{}",
            status.endpoints.queue_alive, status.endpoints.queue_total
        ),
        format!(
            "reg={}/{}",
            status.endpoints.registered, status.endpoints.total
        ),
    ];
    if status.endpoints.down > 0 {
        parts.push(format!("down={}", status.endpoints.down));
    }
    if status.fota_reboots > 0 {
        parts.push(format!("fota_reboots={}", status.fota_reboots));
    }
    if status.crashes > 0 {
        parts.push(format!("crashes={}", status.crashes));
    }
    if status.active_faults > 0 {
        parts.push(format!("faults={}", status.active_faults));
    }
    format!("[status] {}", parts.join(" | "))
}

/// Long-running fleet lifecycle coordinator.
pub struct FleetRunner {
    config: FleetConfig,
    backend: Arc<dyn DeviceBackend>,
    run_dir: PathBuf,
    started_at: Instant,
    control_state: Arc<ControlState>,
    control_addr: SocketAddr,
    control_socket: PathBuf,
    event_log: EventLog,
    fault_engine: FaultEngine,
    udp_proxy: Option<Arc<UdpFaultProxy>>,
    error_aggregator: ErrorAggregator,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    stopped: bool,
}

impl FleetRunner {
    /// Start the control APIs (binding TCP + Unix socket), launch all configured endpoints,
    /// and spawn background per-endpoint telemetry, UQ wakeup, fault, and churn loops.
    pub async fn start(
        config: FleetConfig,
        backend: Arc<dyn DeviceBackend>,
        run_dir: PathBuf,
        event_log: EventLog,
    ) -> Result<Self, FleetSimError> {
        let fault_engine = FaultEngine::new(config.seed, event_log.clone());
        Self::start_with_faults(config, backend, run_dir, event_log, fault_engine, None).await
    }

    /// Start with an explicit `FaultEngine` and optional `UdpFaultProxy`.
    pub async fn start_with_faults(
        config: FleetConfig,
        backend: Arc<dyn DeviceBackend>,
        run_dir: PathBuf,
        event_log: EventLog,
        fault_engine: FaultEngine,
        udp_proxy: Option<Arc<UdpFaultProxy>>,
    ) -> Result<Self, FleetSimError> {
        let run_id = run_dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("run");
        let socket_path = config
            .control_socket
            .clone()
            .unwrap_or_else(|| default_control_socket_path(run_id));
        let bound = bind_control_listeners(config.control_addr, socket_path).await?;
        let (shutdown_tx, _) = watch::channel(false);
        Self::start_with_bound(
            config,
            backend,
            run_dir,
            event_log,
            fault_engine,
            udp_proxy,
            bound,
            RunOptions::default(),
            shutdown_tx,
        )
        .await
    }

    /// Start using pre-bound control listeners (B25) and an external `shutdown_tx` (B3).
    #[allow(clippy::too_many_arguments)]
    pub async fn start_with_bound(
        config: FleetConfig,
        backend: Arc<dyn DeviceBackend>,
        run_dir: PathBuf,
        event_log: EventLog,
        fault_engine: FaultEngine,
        udp_proxy: Option<Arc<UdpFaultProxy>>,
        bound: BoundControlListeners,
        options: RunOptions,
        shutdown_tx: watch::Sender<bool>,
    ) -> Result<Self, FleetSimError> {
        let started_at = Instant::now();
        let shutdown_rx = shutdown_tx.subscribe();

        // B21: Pre-register all configured endpoints in `starting` state BEFORE serving /status.
        let specs = config.build_device_specs();
        backend.pre_register_endpoints(&specs).await?;

        let control_state = Arc::new(ControlState {
            started_at,
            target: config.target_name.clone(),
            server_uri: config.server_uri.clone(),
            run_dir: run_dir.display().to_string(),
            backend: Arc::clone(&backend),
            event_log: event_log.clone(),
            fault_engine: fault_engine.clone(),
            udp_proxy: udp_proxy.clone(),
        });

        let latest_sock_link = config.log_dir.join("control.sock");
        let servers = serve_control_listeners(
            bound,
            Some(&latest_sock_link),
            Arc::clone(&control_state),
            shutdown_rx,
        )?;

        // B24: Include full fleet configuration in `fleet_started` ground-truth event.
        let endpoint_meta: Vec<serde_json::Value> = specs
            .iter()
            .map(|s| {
                json!({
                    "endpoint": s.endpoint,
                    "mode": format!("{:?}", s.mode),
                    "cohort": s.cohort,
                    "tags": s.tags,
                    "model_number": s.model_number,
                    "hw_version": s.hw_version,
                })
            })
            .collect();
        event_log.record(
            None,
            EventCategory::Lifecycle,
            EventPhase::Applied,
            json!({
                "event": "fleet_started",
                "target": config.target_name,
                "server_uri": config.server_uri,
                "tls_server_name": config.tls_server_name,
                "control_addr": servers.tcp_addr.to_string(),
                "control_socket": servers.socket_path.display().to_string(),
                "online_binary": config.native_sim.binary.display().to_string(),
                "queue_binary": config.native_sim.queue_binary.display().to_string(),
                "endpoints": endpoint_meta,
            }),
        );

        let mut runner = Self {
            config,
            backend,
            run_dir,
            started_at,
            control_state,
            control_addr: servers.tcp_addr,
            control_socket: servers.socket_path,
            event_log,
            fault_engine,
            udp_proxy,
            error_aggregator: ErrorAggregator::default(),
            shutdown_tx,
            tasks: servers.tasks,
            stopped: false,
        };

        if let Err(err) = runner.launch_fleet(&specs, options.fail_fast).await {
            runner.stop().await;
            return Err(err);
        }

        Ok(runner)
    }

    /// Create the per-run log directory from `config.log_dir`.
    pub fn prepare_run_dir(config: &FleetConfig) -> Result<PathBuf, FleetSimError> {
        create_run_log_dir(&config.log_dir)
    }

    /// Actual bound TCP address of the HTTP control API.
    pub fn control_addr(&self) -> SocketAddr {
        self.control_addr
    }

    /// Path to the Unix domain socket of the HTTP control API.
    pub fn control_socket(&self) -> &Path {
        &self.control_socket
    }

    /// Per-run log directory.
    pub fn run_dir(&self) -> &PathBuf {
        &self.run_dir
    }

    /// Current status snapshot.
    pub async fn status(&self) -> FleetStatus {
        self.control_state.snapshot().await
    }

    async fn launch_fleet(
        &mut self,
        specs: &[DeviceSpec],
        fail_fast: bool,
    ) -> Result<(), FleetSimError> {
        let spacing = self.config.native_sim.startup_spacing();
        let concurrency = self.config.native_sim.startup_concurrency.max(1);
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        println!(
            "fn_fleetsim targeting {} (target={})",
            self.config.server_uri, self.config.target_name
        );
        println!("  Run dir:     {}", self.run_dir.display());
        println!("  State dir:   {}", self.config.state_dir.display());
        println!(
            "  Latest link: {}",
            self.config.log_dir.join("latest").display()
        );
        println!("  Control TCP: http://{} (read-only)", self.control_addr);
        println!("  Control UDS: {} (0600)", self.control_socket.display());

        let sem = Arc::new(Semaphore::new(concurrency));
        let mut join_set: JoinSet<(DeviceSpec, Result<(), FleetSimError>)> = JoinSet::new();
        let mut failed_count = 0usize;
        let mut first_err: Option<FleetSimError> = None;

        for (idx, spec) in specs.iter().enumerate() {
            // Drain completed startup tasks to surface failures promptly under fail_fast.
            while let Some(joined) = join_set.try_join_next() {
                match joined {
                    Ok((done_spec, res)) => {
                        self.record_startup_result(
                            &done_spec,
                            res,
                            &mut failed_count,
                            &mut first_err,
                        );
                    }
                    Err(join_err) => {
                        failed_count += 1;
                        let err =
                            FleetSimError::Control(format!("startup task panicked: {join_err}"));
                        eprintln!("  [startup] {err}");
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
            }
            if fail_fast {
                if let Some(err) = first_err.take() {
                    join_set.abort_all();
                    return Err(err);
                }
            }
            if *shutdown_rx.borrow() {
                join_set.abort_all();
                return Ok(());
            }

            let permit = loop {
                tokio::select! {
                    p = Arc::clone(&sem).acquire_owned() => match p {
                        Ok(permit) => break permit,
                        Err(_) => {
                            join_set.abort_all();
                            return Ok(());
                        }
                    },
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            join_set.abort_all();
                            return Ok(());
                        }
                    }
                }
            };

            let backend = Arc::clone(&self.backend);
            let server_uri = self.config.server_uri.clone();
            let spec_owned = spec.clone();
            join_set.spawn(async move {
                let _permit = permit;
                let res = backend.start_device(spec_owned.clone(), &server_uri).await;
                (spec_owned, res)
            });

            if !spacing.is_zero()
                && idx + 1 < specs.len()
                && wait_or_stop(spacing, &mut shutdown_rx).await
            {
                join_set.abort_all();
                return Ok(());
            }
        }

        while !join_set.is_empty() {
            let joined = tokio::select! {
                res = join_set.join_next() => res,
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        join_set.abort_all();
                        return Ok(());
                    }
                    continue;
                }
            };
            match joined {
                Some(Ok((done_spec, res))) => {
                    self.record_startup_result(&done_spec, res, &mut failed_count, &mut first_err);
                }
                Some(Err(join_err)) => {
                    failed_count += 1;
                    let err = FleetSimError::Control(format!("startup task panicked: {join_err}"));
                    eprintln!("  [startup] {err}");
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                None => {}
            }
            if fail_fast {
                if let Some(err) = first_err.take() {
                    join_set.abort_all();
                    return Err(err);
                }
            }
        }

        if failed_count > 0 {
            eprintln!(
                "  [startup] {failed_count}/{} endpoint(s) failed to start (continuing; use --fail-fast to abort)",
                specs.len()
            );
        }

        if !*shutdown_rx.borrow() {
            // B38: Start configured fault timers AFTER fleet startup finishes.
            if !self.config.faults.is_empty() {
                let snaps = self.backend.snapshots().await;
                self.fault_engine
                    .add_faults_batch(self.config.faults.clone(), &snaps)?;
            }

            // B47: Schedule telemetry, wakeup, and churn for ALL configured endpoints
            // (so endpoints that failed initial start work normally after manual restart).
            let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_SHELL_OPS));
            self.spawn_fleet_tick_task();
            self.spawn_fault_scheduler_task();
            self.spawn_telemetry_tasks(specs, Arc::clone(&semaphore));
            self.spawn_wakeup_tasks(specs, semaphore);
            self.spawn_churn_task(specs);
        }
        Ok(())
    }

    /// Single fixed-rate fleet tick clock used by tick-scheduled faults (`start_tick`/`duration_ticks`).
    fn spawn_fleet_tick_task(&mut self) {
        let Some(period) = self.config.fleet_tick_period() else {
            return;
        };
        let fault_engine = self.fault_engine.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let handle = tokio::spawn(async move {
            let mut tick: u64 = 0;
            loop {
                if wait_or_stop(period, &mut shutdown_rx).await {
                    return;
                }
                tick = tick.wrapping_add(1);
                fault_engine.advance_tick(tick);
            }
        });
        self.tasks.push(handle);
    }

    fn record_startup_result(
        &self,
        spec: &DeviceSpec,
        res: Result<(), FleetSimError>,
        failed_count: &mut usize,
        first_err: &mut Option<FleetSimError>,
    ) {
        match res {
            Ok(()) => {
                println!(
                    "  [{}/{:?}] started {} (cohort={})",
                    self.backend.name(),
                    spec.mode,
                    spec.endpoint,
                    spec.cohort
                );
            }
            Err(err) => {
                *failed_count += 1;
                eprintln!(
                    "  [{}/{:?}] failed to start {}: {err}",
                    self.backend.name(),
                    spec.mode,
                    spec.endpoint
                );
                self.event_log.record(
                    Some(&spec.endpoint),
                    EventCategory::Lifecycle,
                    EventPhase::Observed,
                    json!({"event": "endpoint_start_failed", "error": err.to_string()}),
                );
                if first_err.is_none() {
                    *first_err = Some(err);
                }
            }
        }
    }

    fn spawn_fault_scheduler_task(&mut self) {
        let fault_engine = self.fault_engine.clone();
        let backend = Arc::clone(&self.backend);
        let udp_proxy = self.udp_proxy.clone();
        let errors = self.error_aggregator.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        // B76: Bounded concurrency + per-endpoint deduplication so a hung/slow endpoint
        // never blocks fault delivery or TTL expiry for other endpoints.
        let fault_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_SHELL_OPS));
        let in_flight_fw_sync: Arc<StdMutex<HashSet<String>>> =
            Arc::new(StdMutex::new(HashSet::new()));

        let handle = tokio::spawn(async move {
            struct InFlightGuard {
                set: Arc<StdMutex<HashSet<String>>>,
                ep: String,
            }
            impl Drop for InFlightGuard {
                fn drop(&mut self) {
                    if let Ok(mut set) = self.set.lock() {
                        set.remove(&self.ep);
                    }
                }
            }

            loop {
                if wait_or_stop(Duration::from_millis(100), &mut shutdown_rx).await {
                    return;
                }
                errors.flush_expired();
                fault_engine.tick_lifecycle();
                // B37: Re-evaluate dynamic fw_versions selectors after FOTA upgrades.
                let snaps = backend.snapshots().await;
                fault_engine.refresh_dynamic_selectors(&snaps);
                // M2c-3 + B76: Concurrently reconcile active firmware faults onto live endpoints.
                let desired_fw = fault_engine.desired_firmware_faults();
                for s in &snaps {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                    if !s.alive {
                        continue;
                    }
                    let ep = s.endpoint.clone();
                    let inserted = in_flight_fw_sync
                        .lock()
                        .map(|mut set| set.insert(ep.clone()))
                        .unwrap_or(false);
                    if !inserted {
                        continue;
                    }
                    let cmds = desired_fw.get(&ep).cloned().unwrap_or_default();
                    let backend_c = Arc::clone(&backend);
                    let sem_c = Arc::clone(&fault_sem);
                    let in_flight_c = Arc::clone(&in_flight_fw_sync);
                    let errors_c = errors.clone();
                    let shutdown_c = shutdown_rx.clone();
                    tokio::spawn(async move {
                        let _guard = InFlightGuard {
                            set: in_flight_c,
                            ep: ep.clone(),
                        };
                        let Ok(_permit) = sem_c.acquire().await else {
                            return;
                        };
                        if *shutdown_c.borrow() {
                            return;
                        }
                        if let Err(err) = backend_c.sync_firmware_faults(&ep, &cmds).await {
                            errors_c.report("fault", &ep, &err);
                        }
                    });
                }
                for (fault_id, ep) in fault_engine.due_crash_endpoints() {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                    let backend_c = Arc::clone(&backend);
                    let sem_c = Arc::clone(&fault_sem);
                    let shutdown_c = shutdown_rx.clone();
                    tokio::spawn(async move {
                        let Ok(_permit) = sem_c.acquire().await else {
                            return;
                        };
                        if *shutdown_c.borrow() {
                            return;
                        }
                        let _ = backend_c.kill_endpoint(&ep, Some(&fault_id)).await;
                    });
                }
                if let Some(ref proxy) = udp_proxy {
                    for (fault_id, ep) in fault_engine.due_port_rebind_endpoints() {
                        if *shutdown_rx.borrow() {
                            return;
                        }
                        let proxy_c = Arc::clone(proxy);
                        let fe_c = fault_engine.clone();
                        let sem_c = Arc::clone(&fault_sem);
                        let shutdown_c = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let Ok(_permit) = sem_c.acquire().await else {
                                return;
                            };
                            if *shutdown_c.borrow() {
                                return;
                            }
                            if let Some((old_port, new_port)) = proxy_c.rebind_endpoint(&ep).await {
                                fe_c.record_port_rebind(&fault_id, &ep, old_port, new_port);
                            }
                        });
                    }
                }
            }
        });
        self.tasks.push(handle);
    }

    fn spawn_telemetry_tasks(&mut self, specs: &[DeviceSpec], semaphore: Arc<Semaphore>) {
        let period_secs = self.config.telemetry_interval_seconds;
        let online_specs: Vec<DeviceSpec> = specs
            .iter()
            .filter(|s| s.mode == DeviceMode::U)
            .cloned()
            .collect();
        if period_secs <= 0.0 || online_specs.is_empty() {
            return;
        }

        let period = Duration::from_secs_f64(period_secs);
        let count = online_specs.len();
        println!(
            "  [telemetry] {count} online node(s) sending tick-deterministic sine sensor data every {period_secs:.1}s"
        );

        for (idx, spec) in online_specs.into_iter().enumerate() {
            let backend = Arc::clone(&self.backend);
            let fault_engine = self.fault_engine.clone();
            let errors = self.error_aggregator.clone();
            let mut shutdown_rx = self.shutdown_tx.subscribe();
            let sem = Arc::clone(&semaphore);
            let initial_delay = Duration::from_secs_f64((period_secs / count as f64) * idx as f64);

            let handle = tokio::spawn(async move {
                if wait_or_stop(initial_delay, &mut shutdown_rx).await {
                    return;
                }
                let mut tick: u64 = 0;
                loop {
                    let sample = sine_sensor_readings_at_tick(tick, period_secs, spec.phase);
                    let mut readings = sample.to_readings();
                    fault_engine.apply_telemetry(&spec.endpoint, tick, &mut readings);
                    if let Ok(_permit) = sem.acquire().await {
                        if *shutdown_rx.borrow() {
                            return;
                        }
                        if let Err(err) = backend.send_telemetry(&spec.endpoint, &readings).await {
                            errors.report("telemetry", &spec.endpoint, &err);
                        }
                    }
                    tick = tick.wrapping_add(1);
                    if wait_or_stop(period, &mut shutdown_rx).await {
                        return;
                    }
                }
            });
            self.tasks.push(handle);
        }
    }

    fn spawn_wakeup_tasks(&mut self, specs: &[DeviceSpec], semaphore: Arc<Semaphore>) {
        let period_secs = self.config.native_sim.queue_wakeup_seconds;
        let uq_specs: Vec<DeviceSpec> = specs
            .iter()
            .filter(|s| s.mode == DeviceMode::UQ)
            .cloned()
            .collect();
        if period_secs <= 0.0 || uq_specs.is_empty() {
            return;
        }

        let period = Duration::from_secs_f64(period_secs);
        let count = uq_specs.len();
        let send_telemetry = self.config.telemetry_interval_seconds > 0.0;

        println!(
            "  [wakeup] {count} UQ node(s) waking every {period_secs:.1}s (tick-deterministic)"
        );

        for (idx, spec) in uq_specs.into_iter().enumerate() {
            let backend = Arc::clone(&self.backend);
            let fault_engine = self.fault_engine.clone();
            let errors = self.error_aggregator.clone();
            let mut shutdown_rx = self.shutdown_tx.subscribe();
            let sem = Arc::clone(&semaphore);
            let initial_delay =
                Duration::from_secs_f64((period_secs / count as f64) * (idx + 1) as f64);

            let handle = tokio::spawn(async move {
                if wait_or_stop(initial_delay, &mut shutdown_rx).await {
                    return;
                }
                let mut tick: u64 = 0;
                loop {
                    if !fault_engine.should_miss_wakeup(&spec.endpoint, tick) {
                        let mut readings_arr = if send_telemetry {
                            let mut r = sine_sensor_readings_at_tick(tick, period_secs, spec.phase)
                                .to_readings();
                            fault_engine.apply_telemetry(&spec.endpoint, tick, &mut r);
                            Some(r)
                        } else {
                            None
                        };
                        if let Ok(_permit) = sem.acquire().await {
                            if *shutdown_rx.borrow() {
                                return;
                            }
                            let slice_opt = readings_arr.as_mut().map(|r| &r[..]);
                            if let Err(err) = backend.queue_wakeup(&spec.endpoint, slice_opt).await
                            {
                                errors.report("wakeup", &spec.endpoint, &err);
                            }
                        }
                    }
                    tick = tick.wrapping_add(1);
                    if wait_or_stop(period, &mut shutdown_rx).await {
                        return;
                    }
                }
            });
            self.tasks.push(handle);
        }
    }

    fn spawn_churn_task(&mut self, specs: &[DeviceSpec]) {
        let churn = self.config.native_sim.churn.clone();
        if !churn.enabled || churn.count == 0 || specs.is_empty() {
            return;
        }

        let endpoints: Vec<String> = specs.iter().map(|s| s.endpoint.clone()).collect();
        let backend = Arc::clone(&self.backend);
        let event_log = self.event_log.clone();
        let errors = self.error_aggregator.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        println!(
            "  [churn] {} node(s) down for {:.0}s every {:.0}s",
            churn.count, churn.down_seconds, churn.interval_seconds
        );

        let handle = tokio::spawn(async move {
            let interval = Duration::from_secs_f64(churn.interval_seconds);
            let down_dur = Duration::from_secs_f64(churn.down_seconds);
            if wait_or_stop(interval, &mut shutdown_rx).await {
                return;
            }

            let mut offset = 0usize;
            loop {
                let batch = churn.count.min(endpoints.len());
                let mut downed = Vec::with_capacity(batch);
                for i in 0..batch {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    let ep = &endpoints[(offset + i) % endpoints.len()];
                    match backend.set_network_down(ep, true, NetOwner::Churn).await {
                        Ok(true) => {
                            downed.push(ep.clone());
                            event_log.record(
                                Some(ep),
                                EventCategory::Churn,
                                EventPhase::Applied,
                                json!({"state": "down", "down_seconds": churn.down_seconds}),
                            );
                        }
                        Ok(false) => {}
                        Err(err) => errors.report("churn-down", ep, &err),
                    }
                }
                offset = (offset + batch) % endpoints.len();

                if !downed.is_empty() {
                    println!(
                        "[churn] net down: {} (for {:.0}s)",
                        downed.join(", "),
                        churn.down_seconds
                    );
                }

                if wait_or_stop(down_dur, &mut shutdown_rx).await {
                    return;
                }

                let mut brought_up = Vec::new();
                for ep in &downed {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    match backend.set_network_down(ep, false, NetOwner::Churn).await {
                        Ok(true) => {
                            brought_up.push(ep.clone());
                            event_log.record(
                                Some(ep),
                                EventCategory::Churn,
                                EventPhase::Cleared,
                                json!({"state": "up"}),
                            );
                        }
                        Ok(false) => {}
                        Err(err) => errors.report("churn-up", ep, &err),
                    }
                }
                if !brought_up.is_empty() {
                    println!("[churn] net up: {}", brought_up.join(", "));
                }

                let remaining =
                    Duration::from_secs_f64((churn.interval_seconds - churn.down_seconds).max(0.0));
                if wait_or_stop(remaining, &mut shutdown_rx).await {
                    return;
                }
            }
        });
        self.tasks.push(handle);
    }

    /// Run foreground status logging until `shutdown_tx` fires (from SIGINT/SIGTERM)
    /// or `duration` elapses, then stop all tasks and endpoints cleanly.
    pub async fn run_until_stop(mut self, duration: Option<Duration>) -> Result<(), FleetSimError> {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        if !*shutdown_rx.borrow() {
            println!("Fleet running (Press Ctrl+C to stop).");
            println!("{}", format_status_line(&self.status().await));

            let status_period = Duration::from_secs_f64(self.config.status_interval_seconds);
            let deadline = duration.map(|d| Instant::now() + d);

            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                let sleep_for = match deadline {
                    Some(dl) => {
                        let now = Instant::now();
                        if now >= dl {
                            println!("Run duration elapsed.");
                            break;
                        }
                        status_period.min(dl - now)
                    }
                    None => status_period,
                };
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = sleep(sleep_for) => {
                        if let Some(dl) = deadline {
                            if Instant::now() >= dl {
                                println!("Run duration elapsed.");
                                break;
                            }
                        }
                        println!("{}", format_status_line(&self.status().await));
                    }
                }
            }
        }

        println!("Stopping simulated fleet...");
        self.stop().await;
        println!("Simulated fleet stopped.");
        Ok(())
    }

    /// Stop background tasks, control servers, active faults, and all simulated endpoints.
    pub async fn stop(&mut self) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        let _ = self.shutdown_tx.send(true);

        let _ = self.backend.stop_all().await;

        if let Some(ref proxy) = self.udp_proxy {
            proxy.stop_all().await;
        }

        for task in self.tasks.drain(..) {
            let _ = task.await;
        }

        self.error_aggregator.flush_all();
        self.fault_engine.clear_all_on_shutdown();

        self.event_log.record(
            None,
            EventCategory::Lifecycle,
            EventPhase::Cleared,
            json!({"event": "fleet_stopped", "uptime_seconds": self.started_at.elapsed().as_secs()}),
        );
    }
}

async fn wait_or_stop(duration: Duration, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    if *shutdown_rx.borrow() {
        return true;
    }
    tokio::select! {
        _ = sleep(duration) => false,
        _ = shutdown_rx.changed() => *shutdown_rx.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sine_sensor_readings_within_expected_bounds() {
        for t in [0.0, 150.0, 300.0, 450.0, 600.0] {
            let s = sine_sensor_readings(t, 0.5);
            assert!((16.0..=24.0).contains(&s.temperature_c));
            assert!((40.0..=60.0).contains(&s.humidity_pct));
        }
    }

    #[test]
    fn tick_based_telemetry_is_deterministic() {
        let a = sine_sensor_readings_at_tick(5, 30.0, 1.23);
        let b = sine_sensor_readings_at_tick(5, 30.0, 1.23);
        assert_eq!(a.temperature_c, b.temperature_c);
        assert_eq!(a.humidity_pct, b.humidity_pct);
        let c = sine_sensor_readings_at_tick(6, 30.0, 1.23);
        assert_ne!(a.temperature_c, c.temperature_c);
    }
}
