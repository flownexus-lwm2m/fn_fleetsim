// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! `FleetRunner`: orchestrates startup, per-endpoint telemetry & UQ wakeups,
//! churn, control API, and clean `SIGINT`/`SIGTERM` teardown across any `DeviceBackend`.

use crate::backend::{DeviceBackend, DeviceMode, DeviceSpec, TelemetrySample};
use crate::config::FleetConfig;
use crate::control::{start_control_server, ControlState, FleetStatus};
use crate::error::FleetSimError;
use crate::logs::create_run_log_dir;
use std::f64::consts::TAU;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{sleep, Instant};

const MAX_CONCURRENT_SHELL_OPS: usize = 64;

/// Runtime options for `FleetRunner`.
#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    /// Abort startup immediately if any endpoint fails to start.
    pub fail_fast: bool,
    /// Optional maximum run duration before automatic clean shutdown.
    pub duration: Option<Duration>,
}

/// Deterministic sine-wave temperature (°C) and humidity (%RH) sensor readings.
pub fn sine_sensor_readings(elapsed_seconds: f64, phase: f64) -> TelemetrySample {
    let angle = (TAU * elapsed_seconds / 600.0) + phase;
    let temperature_c = ((20.0 + 4.0 * angle.sin()) * 100.0).round() / 100.0;
    let humidity_pct = ((50.0 + 10.0 * (angle + 1.0).sin()) * 100.0).round() / 100.0;
    TelemetrySample {
        temperature_c,
        humidity_pct,
    }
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
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    stopped: bool,
}

impl FleetRunner {
    /// Start the control API, launch all configured endpoints with staggering,
    /// and spawn background per-endpoint telemetry, UQ wakeup, and churn loops.
    pub async fn start(
        config: FleetConfig,
        backend: Arc<dyn DeviceBackend>,
        run_dir: PathBuf,
    ) -> Result<Self, FleetSimError> {
        let (shutdown_tx, _) = watch::channel(false);
        Self::start_with_options(config, backend, run_dir, RunOptions::default(), shutdown_tx).await
    }

    /// Start with explicit `RunOptions` and an external `shutdown_tx` (so signal
    /// handlers can be installed *before* launching endpoints — B3).
    pub async fn start_with_options(
        config: FleetConfig,
        backend: Arc<dyn DeviceBackend>,
        run_dir: PathBuf,
        options: RunOptions,
        shutdown_tx: watch::Sender<bool>,
    ) -> Result<Self, FleetSimError> {
        let started_at = Instant::now();
        let shutdown_rx = shutdown_tx.subscribe();

        let control_state = Arc::new(ControlState {
            started_at,
            target: config.target_name.clone(),
            server_uri: config.server_uri.clone(),
            run_dir: run_dir.display().to_string(),
            backend: Arc::clone(&backend),
        });

        let (control_addr, control_task) =
            start_control_server(config.control_addr, Arc::clone(&control_state), shutdown_rx)
                .await?;

        let mut runner = Self {
            config,
            backend,
            run_dir,
            started_at,
            control_state,
            control_addr,
            shutdown_tx,
            tasks: vec![control_task],
            stopped: false,
        };

        if let Err(err) = runner.launch_fleet(options.fail_fast).await {
            runner.stop().await;
            return Err(err);
        }

        Ok(runner)
    }

    /// Create the per-run log directory from `config.log_dir`.
    pub fn prepare_run_dir(config: &FleetConfig) -> Result<PathBuf, FleetSimError> {
        create_run_log_dir(&config.log_dir)
    }

    /// Actual bound address of the HTTP control API.
    pub fn control_addr(&self) -> SocketAddr {
        self.control_addr
    }

    /// Per-run log directory.
    pub fn run_dir(&self) -> &PathBuf {
        &self.run_dir
    }

    /// Current status snapshot.
    pub async fn status(&self) -> FleetStatus {
        self.control_state.snapshot().await
    }

    async fn launch_fleet(&mut self, fail_fast: bool) -> Result<(), FleetSimError> {
        let specs = self.config.build_device_specs();
        let stagger = Duration::from_secs_f64(self.config.native_sim.stagger_seconds);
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
        println!("  Control API: http://{}", self.control_addr);

        let mut started_specs = Vec::with_capacity(specs.len());
        let mut failed_count = 0usize;

        for (idx, spec) in specs.iter().enumerate() {
            if *shutdown_rx.borrow() {
                return Ok(());
            }
            let start_fut = self
                .backend
                .start_device(spec.clone(), &self.config.server_uri);
            let res = tokio::select! {
                r = start_fut => r,
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return Ok(());
                    }
                    continue;
                }
            };
            match res {
                Ok(()) => {
                    println!(
                        "  [{}/{:?}] started {} (cohort={})",
                        self.backend.name(),
                        spec.mode,
                        spec.endpoint,
                        spec.cohort
                    );
                    started_specs.push(spec.clone());
                }
                Err(err) => {
                    failed_count += 1;
                    eprintln!(
                        "  [{}/{:?}] failed to start {}: {err}",
                        self.backend.name(),
                        spec.mode,
                        spec.endpoint
                    );
                    if fail_fast {
                        return Err(err);
                    }
                }
            }
            if !stagger.is_zero()
                && idx + 1 < specs.len()
                && wait_or_stop(stagger, &mut shutdown_rx).await
            {
                return Ok(());
            }
        }

        if failed_count > 0 {
            eprintln!(
                "  [startup] {failed_count}/{} endpoint(s) failed to start (continuing; use --fail-fast to abort)",
                specs.len()
            );
        }

        if !*shutdown_rx.borrow() {
            let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_SHELL_OPS));
            self.spawn_telemetry_tasks(&started_specs, Arc::clone(&semaphore));
            self.spawn_wakeup_tasks(&started_specs, semaphore);
            self.spawn_churn_task(&started_specs);
        }
        Ok(())
    }

    /// B7: Per-endpoint scheduled telemetry tasks with bounded concurrency.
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
            "  [telemetry] {count} online node(s) sending sine sensor data every {period_secs:.1}s (per-endpoint scheduled)"
        );

        for (idx, spec) in online_specs.into_iter().enumerate() {
            let backend = Arc::clone(&self.backend);
            let started_at = self.started_at;
            let mut shutdown_rx = self.shutdown_tx.subscribe();
            let sem = Arc::clone(&semaphore);
            let stagger_delay = Duration::from_secs_f64((period_secs / count as f64) * idx as f64);
            let initial_delay = stagger_delay.min(Duration::from_secs(5))
                + Duration::from_millis((idx as u64 * 10) % 200);

            let handle = tokio::spawn(async move {
                if wait_or_stop(initial_delay, &mut shutdown_rx).await {
                    return;
                }
                loop {
                    let sample =
                        sine_sensor_readings(started_at.elapsed().as_secs_f64(), spec.phase);
                    if let Ok(_permit) = sem.acquire().await {
                        if *shutdown_rx.borrow() {
                            return;
                        }
                        if let Err(err) = backend.send_telemetry(&spec.endpoint, sample).await {
                            eprintln!("[telemetry] {}: send failed: {err}", spec.endpoint);
                        }
                    }
                    if wait_or_stop(period, &mut shutdown_rx).await {
                        return;
                    }
                }
            });
            self.tasks.push(handle);
        }
    }

    /// B7: Per-endpoint scheduled UQ wakeup tasks with bounded concurrency.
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
            "  [wakeup] {count} UQ node(s) waking every {period_secs:.1}s (per-endpoint scheduled)"
        );

        for (idx, spec) in uq_specs.into_iter().enumerate() {
            let backend = Arc::clone(&self.backend);
            let started_at = self.started_at;
            let mut shutdown_rx = self.shutdown_tx.subscribe();
            let sem = Arc::clone(&semaphore);
            let initial_delay =
                Duration::from_secs_f64((period_secs / count as f64) * (idx + 1) as f64);

            let handle = tokio::spawn(async move {
                if wait_or_stop(initial_delay, &mut shutdown_rx).await {
                    return;
                }
                loop {
                    let sample = if send_telemetry {
                        Some(sine_sensor_readings(
                            started_at.elapsed().as_secs_f64(),
                            spec.phase,
                        ))
                    } else {
                        None
                    };
                    if let Ok(_permit) = sem.acquire().await {
                        if *shutdown_rx.borrow() {
                            return;
                        }
                        if let Err(err) = backend.queue_wakeup(&spec.endpoint, sample).await {
                            eprintln!("[wakeup] {}: update failed: {err}", spec.endpoint);
                        }
                    }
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
                    match backend.set_network_down(ep, true).await {
                        Ok(true) => downed.push(ep.clone()),
                        Ok(false) => {}
                        Err(err) => eprintln!("[churn] {ep}: net down failed: {err}"),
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
                    match backend.set_network_down(ep, false).await {
                        Ok(true) => brought_up.push(ep.clone()),
                        Ok(false) => {}
                        Err(err) => eprintln!("[churn] {ep}: net up failed: {err}"),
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

    /// Stop background tasks, control server, and all simulated endpoints.
    pub async fn stop(&mut self) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        let _ = self.shutdown_tx.send(true);

        // Terminate backend processes first so any in-flight shell commands unblock promptly.
        let _ = self.backend.stop_all().await;

        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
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
}
