// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

use clap::{Args, Parser, Subcommand};
use fn_fleetsim::backend::native_sim::{NativeSimBackend, NativeSimBackendConfig};
use fn_fleetsim::backend::DeviceMode;
use fn_fleetsim::certs::{init_ca, provision_fleet_certs, ProvisionOptions};
use fn_fleetsim::config::{
    default_control_socket_path, parse_duration_arg, FleetConfig, DEFAULT_CONTROL_ADDR,
    DEFAULT_CONTROL_SOCK_LINK,
};
use fn_fleetsim::control::{
    bind_control_listeners, delete_fault, fetch_faults, fetch_logs, fetch_status, post_exec,
    post_fault, post_faults_batch, post_net, post_restart,
};
use fn_fleetsim::error::FleetSimError;
use fn_fleetsim::events::EventLog;
use fn_fleetsim::faults::{
    FaultEngine, FaultKind, FaultRecipeFile, FaultSelector, FaultSpec, TrafficDirection,
    DEFAULT_SENSOR_PATH,
};
use fn_fleetsim::logs::{
    allocate_run_id, create_named_run_log_dir, prune_old_runs, LogRetentionPolicy,
    LogRotationConfig, RunDirLock, StateDirLock,
};
use fn_fleetsim::proxy::UdpFaultProxy;
use fn_fleetsim::runner::{FleetRunner, RunOptions};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{sleep, Instant};

#[derive(Debug, Parser)]
#[command(
    name = "fn_fleetsim",
    version,
    about = "Standalone, vendor-neutral LwM2M fleet simulator"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start and supervise a simulated LwM2M fleet.
    Run {
        /// Path to the YAML fleet configuration file.
        #[arg(short, long)]
        config: PathBuf,
        /// Target name defined under `targets:` in the YAML config.
        #[arg(short, long)]
        target: Option<String>,
        /// Override the LwM2M server URI (e.g. coap://127.0.0.1:5683 or coaps://localhost:5684).
        #[arg(long)]
        server: Option<String>,
        /// Override the number of online (U) endpoints (preserves UQ count).
        #[arg(long)]
        online: Option<usize>,
        /// Override the number of queue-mode (UQ) endpoints (preserves U count).
        #[arg(long)]
        queue: Option<usize>,
        /// Stop automatically after this duration (e.g. 60s, 5m, 1h).
        #[arg(long)]
        duration: Option<String>,
        /// Abort startup immediately if any endpoint fails to start.
        #[arg(long)]
        fail_fast: bool,
        /// Clear persistent per-endpoint state subdirectories before starting.
        #[arg(long)]
        reset_state: bool,
    },
    /// Query status from a running simulator's local HTTP control API (TCP or Unix socket).
    Status {
        /// Control API target (`host:port`, `unix:///path`, or `/path/to.sock`).
        #[arg(long, default_value = DEFAULT_CONTROL_ADDR)]
        control: String,
        /// Print raw JSON response.
        #[arg(long)]
        json: bool,
        /// Display per-endpoint table (state, firmware version, crashes, last ack).
        #[arg(long)]
        endpoints: bool,
        /// Filter `--endpoints` output by cohort name.
        #[arg(long)]
        cohort: Option<String>,
        /// Filter `--endpoints` output by state (`starting`, `registered`, `alive`, `down`, `dead`).
        #[arg(long)]
        state: Option<String>,
        /// Continuously refresh status until interrupted (Ctrl-C).
        #[arg(long)]
        watch: bool,
        /// Refresh interval for `--watch` (e.g. 1s, 2s, 500ms).
        #[arg(long, default_value = "2s")]
        interval: String,
    },
    /// Wait until a target number (or all) endpoints are registered, exiting non-zero on timeout.
    Wait {
        /// Control API target (`host:port`, `unix:///path`, or `/path/to.sock`).
        #[arg(long, default_value = DEFAULT_CONTROL_ADDR)]
        control: String,
        /// Required registered count: `all` or an integer count.
        #[arg(long, default_value = "all")]
        registered: String,
        /// Maximum time to wait (e.g. 60s, 2m, or seconds).
        #[arg(long, default_value = "60s")]
        timeout: String,
    },
    /// Fetch recent log lines for one endpoint via the Unix socket control API.
    Logs {
        /// Endpoint name (e.g. sim-01).
        endpoint: String,
        /// Control Unix socket path (default: logs/control.sock).
        #[arg(long, default_value = DEFAULT_CONTROL_SOCK_LINK)]
        control: String,
        /// Number of trailing log lines to return.
        #[arg(long, default_value_t = 100)]
        lines: usize,
    },
    /// Execute a shell command on one endpoint via the Unix socket control API.
    Exec {
        /// Endpoint name (e.g. sim-01).
        endpoint: String,
        /// Control Unix socket path (default: logs/control.sock).
        #[arg(long, default_value = DEFAULT_CONTROL_SOCK_LINK)]
        control: String,
        /// Shell command and arguments to run on the endpoint.
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// Restart one endpoint cleanly via the Unix socket control API.
    Restart {
        /// Endpoint name (e.g. sim-01).
        endpoint: String,
        /// Control Unix socket path (default: logs/control.sock).
        #[arg(long, default_value = DEFAULT_CONTROL_SOCK_LINK)]
        control: String,
    },
    /// Toggle an endpoint's simulated network interface (`up` or `down`) via the Unix socket control API.
    Net {
        /// Endpoint name (e.g. sim-01).
        endpoint: String,
        /// Desired network state (`up` or `down`).
        state: String,
        /// Control Unix socket path (default: logs/control.sock).
        #[arg(long, default_value = DEFAULT_CONTROL_SOCK_LINK)]
        control: String,
    },
    /// Inject, list, remove, or apply YAML fault recipes against a running fleet.
    Fault {
        #[command(subcommand)]
        action: FaultCommand,
    },
    /// Validate a YAML fleet configuration file and verify required binaries & certificates.
    Validate {
        /// Path to the YAML fleet configuration file.
        #[arg(short, long)]
        config: PathBuf,
        /// Target name defined under `targets:` in the YAML config.
        #[arg(short, long)]
        target: Option<String>,
    },
    /// Create a local test CA or provision per-endpoint DTLS 1.2 X.509 certificates.
    Certs {
        #[command(subcommand)]
        action: CertsCommand,
    },
    /// Check host environment, file descriptor limits, runtime directories, binaries, and certs.
    Doctor {
        /// Optional YAML fleet configuration file to inspect.
        #[arg(short, long)]
        config: Option<PathBuf>,
        /// Target name defined under `targets:` in the YAML config.
        #[arg(short, long)]
        target: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum CertsCommand {
    /// Generate a self-signed ECDSA P-256 local test CA (`ca-cert.pem` and `ca-key.pem`).
    InitCa {
        /// Output directory for `ca-cert.pem` and `ca-key.pem`.
        #[arg(long)]
        out: PathBuf,
        /// Common Name (CN) for the CA certificate.
        #[arg(long, default_value = "fn_fleetsim Local Test CA")]
        cn: String,
        /// Validity period in days.
        #[arg(long, default_value_t = 365)]
        days: u32,
        /// Overwrite existing CA files.
        #[arg(long)]
        force: bool,
    },
    /// Provision per-endpoint X.509 credentials (`ca-root.pem`, `device-chain.pem`, `device.key`).
    Provision {
        /// Path to the YAML fleet configuration file.
        #[arg(short, long)]
        config: PathBuf,
        /// Target name defined under `targets:` in the YAML config.
        #[arg(short, long)]
        target: Option<String>,
        /// Override the number of online (U) endpoints.
        #[arg(long)]
        online: Option<usize>,
        /// Override the number of queue-mode (UQ) endpoints.
        #[arg(long)]
        queue: Option<usize>,
        /// Signing CA certificate PEM (leaf-first chain if intermediate CA).
        #[arg(long)]
        ca_cert: PathBuf,
        /// Signing CA private key PEM.
        #[arg(long)]
        ca_key: PathBuf,
        /// Optional root CA certificate PEM when `--ca-cert` is an intermediate CA.
        #[arg(long)]
        ca_root: Option<PathBuf>,
        /// Output directory (defaults to `certs_dir` from the YAML config).
        #[arg(long)]
        out: Option<PathBuf>,
        /// Certificate validity period in days.
        #[arg(long, default_value_t = 365)]
        days: u32,
        /// Regenerate certificates even if valid credentials already exist.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
enum FaultCommand {
    /// Inject a live fault via the Unix socket control API.
    Add {
        #[command(subcommand)]
        kind: Box<FaultAddKind>,
    },
    /// List scheduled and active faults (TCP or Unix socket).
    List {
        /// Control API target (`host:port`, `unix:///path`, or `/path/to.sock`).
        #[arg(long, default_value = DEFAULT_CONTROL_ADDR)]
        control: String,
        /// Print raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Remove an active or scheduled fault by ID via the Unix socket control API.
    Rm {
        /// Fault ID to remove.
        id: String,
        /// Control Unix socket path (default: logs/control.sock).
        #[arg(long, default_value = DEFAULT_CONTROL_SOCK_LINK)]
        control: String,
    },
    /// Apply all faults from a YAML recipe file via the Unix socket control API.
    Apply {
        /// Path to the YAML fault recipe file.
        #[arg(short, long)]
        recipe: PathBuf,
        /// Control Unix socket path (default: logs/control.sock).
        #[arg(long, default_value = DEFAULT_CONTROL_SOCK_LINK)]
        control: String,
    },
}

#[derive(Debug, Args)]
struct FaultCommonArgs {
    /// Optional explicit fault ID.
    #[arg(long)]
    id: Option<String>,
    /// Filter by cohort name (repeatable).
    #[arg(long = "cohort")]
    cohorts: Vec<String>,
    /// Filter by tag `key=value` (repeatable).
    #[arg(long = "tag")]
    tags: Vec<String>,
    /// Filter by firmware version (repeatable).
    #[arg(long = "fw-version")]
    fw_versions: Vec<String>,
    /// Filter by binding mode `u` or `uq` (repeatable).
    #[arg(long = "mode")]
    modes: Vec<String>,
    /// Filter by explicit endpoint name (repeatable).
    #[arg(long = "endpoint")]
    endpoints: Vec<String>,
    /// Deterministic percentage of matched endpoints (`0..=100`).
    #[arg(long)]
    percent: Option<f64>,
    /// Delay before activating the fault (e.g. 10s, 1m).
    #[arg(long)]
    delay: Option<String>,
    /// Fault TTL duration before automatic expiry (e.g. 60s, 5m, 1h).
    #[arg(long)]
    duration: Option<String>,
    /// Tick number at which to activate the fault (mutually exclusive with `--delay`).
    #[arg(long)]
    start_tick: Option<u64>,
    /// Lifetime in telemetry/wakeup ticks (mutually exclusive with `--duration`).
    #[arg(long)]
    duration_ticks: Option<u64>,
    /// Allow adding a fault even when the selector currently matches 0 endpoints (B36).
    #[arg(long)]
    allow_empty: bool,
    /// Control Unix socket path (default: logs/control.sock).
    #[arg(long, default_value = DEFAULT_CONTROL_SOCK_LINK)]
    control: String,
}

#[derive(Debug, Subcommand)]
enum FaultAddKind {
    /// Add cumulative drift per telemetry tick to a sensor resource.
    SensorDrift {
        /// LwM2M resource path (default: 3303/0/5700).
        #[arg(long, default_value = DEFAULT_SENSOR_PATH)]
        path: String,
        /// Drift increment added per tick.
        #[arg(long)]
        rate_per_tick: f64,
        /// Optional maximum absolute drift offset.
        #[arg(long)]
        max_offset: Option<f64>,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Freeze a sensor resource at a fixed value or its current latched reading.
    StuckValue {
        /// LwM2M resource path (default: 3303/0/5700).
        #[arg(long, default_value = DEFAULT_SENSOR_PATH)]
        path: String,
        /// Fixed sensor value (omit to latch the current reading).
        #[arg(long)]
        value: Option<f64>,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Inject deterministic probabilistic outlier spikes on a sensor resource.
    Spikes {
        /// LwM2M resource path (default: 3303/0/5700).
        #[arg(long, default_value = DEFAULT_SENSOR_PATH)]
        path: String,
        /// Spike offset added when triggered.
        #[arg(long)]
        delta: f64,
        /// Trigger probability per tick (`0.0..=1.0`).
        #[arg(long, default_value_t = 0.25)]
        probability: f64,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Deterministically skip Queue Mode (UQ) wakeups.
    MissedWakeup {
        /// Skip probability per wakeup tick (`0.0..=1.0`, default: 1.0).
        #[arg(long, default_value_t = 1.0)]
        probability: f64,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Periodically kill matched `native_sim` processes to exercise crash/restart loops.
    CrashLoop {
        /// Interval between kills (e.g. 30s, 1m).
        #[arg(long)]
        interval: String,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Drop UDP packets deterministically via the per-endpoint fault proxy.
    PacketLoss {
        /// Packet drop probability (`0.0..=1.0`).
        #[arg(long)]
        probability: f64,
        /// Traffic direction (`both`, `uplink`, `downlink`).
        #[arg(long, default_value = "both")]
        direction: String,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Inject UDP latency and jitter via the per-endpoint fault proxy.
    Latency {
        /// Base delay in milliseconds.
        #[arg(long)]
        delay_ms: u64,
        /// Optional uniform jitter in milliseconds (`[-jitter_ms, +jitter_ms]`).
        #[arg(long, default_value_t = 0)]
        jitter_ms: u64,
        /// Traffic direction (`both`, `uplink`, `downlink`).
        #[arg(long, default_value = "both")]
        direction: String,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Drop 100% of UDP packets in the selected direction while active.
    Blackout {
        /// Traffic direction (`both`, `uplink`, `downlink`).
        #[arg(long, default_value = "both")]
        direction: String,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Rebind the endpoint's upstream UDP source port immediately (and periodically if `--interval` is set).
    SourcePortChange {
        /// Optional periodic rebind interval (e.g. 30s, 1m).
        #[arg(long)]
        interval: Option<String>,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Stall (and optionally abort) FOTA downloads in the Zephyr client firmware (M2c-3).
    FotaStall {
        /// Abort with RESULT_CONNECTION_LOST (4) after this many ms (0 = stall indefinitely, max 3600000).
        #[arg(long, default_value_t = 0)]
        abort_after_ms: u64,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Fail post-download FOTA integrity check with RESULT_INTEGRITY_FAILED (5) (M2c-3).
    FotaCorrupt {
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Trigger a real 2-reboot boot-then-rollback FOTA sequence reporting RESULT_UPDATE_FAILED (8) (M2c-3).
    FotaRollback {
        #[command(flatten)]
        common: FaultCommonArgs,
    },
    /// Reject server-initiated LwM2M Write/Execute callbacks with a CoAP 5.xx error (500, 501, or 503) (M2c-3).
    CoapError {
        /// CoAP error code (`500`, `501`, or `503`).
        #[arg(long)]
        code: u16,
        #[command(flatten)]
        common: FaultCommonArgs,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run_cli(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run_cli(cli: Cli) -> Result<(), FleetSimError> {
    match cli.command {
        Commands::Run {
            config,
            target,
            server,
            online,
            queue,
            duration,
            fail_fast,
            reset_state,
        } => {
            let mut cfg = FleetConfig::load(&config, target.as_deref())?;
            cfg.apply_overrides(server.as_deref(), online, queue)?;
            let run_duration = match duration {
                Some(ref d) => Some(parse_duration_arg(d)?),
                None => None,
            };

            cfg.validate_binaries()?;
            cfg.validate_certs()?;

            let specs = cfg.build_device_specs();
            raise_nofile_limit(specs.len());

            let _state_lock = StateDirLock::acquire(&cfg.state_dir)?;
            let run_id = allocate_run_id(&cfg.log_dir);
            let socket_path = cfg
                .control_socket
                .clone()
                .unwrap_or_else(|| default_control_socket_path(&run_id));
            let bound = bind_control_listeners(cfg.control_addr, socket_path).await?;

            if reset_state {
                for spec in &specs {
                    let ep_state = cfg.state_dir.join(&spec.endpoint);
                    if ep_state.is_dir() {
                        fs::remove_dir_all(&ep_state)?;
                    }
                }
            }

            let (shutdown_tx, _) = watch::channel(false);
            spawn_signal_watcher(shutdown_tx.clone())?;

            let run_dir = create_named_run_log_dir(&cfg.log_dir, &run_id)?;
            let _run_lock = RunDirLock::acquire(&run_dir)?;
            let prune_summary = prune_old_runs(
                &cfg.log_dir,
                &run_dir,
                LogRetentionPolicy {
                    keep_runs: cfg.keep_runs,
                    max_total_bytes: cfg.max_log_dir_bytes,
                },
            )?;
            if prune_summary.removed_runs > 0 {
                println!(
                    "  [logs] pruned {} old run(s) ({} bytes reclaimed)",
                    prune_summary.removed_runs, prune_summary.reclaimed_bytes
                );
            }
            let event_log = EventLog::open(&run_dir, cfg.seed)?;
            let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
            let udp_proxy = if cfg.udp_proxy {
                Some(Arc::new(
                    UdpFaultProxy::for_server_uri(&cfg.server_uri, fault_engine.clone()).await?,
                ))
            } else {
                None
            };
            let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
                online_binary: cfg.native_sim.resolved_binary(),
                queue_binary: cfg.native_sim.resolved_queue_binary(),
                shell_prefix: cfg.native_sim.shell_prefix.clone(),
                run_dir: run_dir.clone(),
                state_dir: cfg.state_dir.clone(),
                certs_dir: cfg.certs_dir.clone(),
                tls_server_name: cfg.tls_server_name.clone(),
                log_rotation: LogRotationConfig {
                    max_bytes: cfg.log_max_bytes,
                    backup_count: cfg.log_backup_count,
                    compress: cfg.compress_rotated_logs,
                },
                event_log: event_log.clone(),
                fault_engine: Some(fault_engine.clone()),
                udp_proxy: udp_proxy.clone(),
            }));

            let options = RunOptions {
                fail_fast,
                duration: run_duration,
            };
            let runner = FleetRunner::start_with_bound(
                cfg,
                backend,
                run_dir,
                event_log,
                fault_engine,
                udp_proxy,
                bound,
                options,
                shutdown_tx,
            )
            .await?;
            runner.run_until_stop(run_duration).await
        }
        Commands::Status {
            control,
            json,
            endpoints,
            cohort,
            state,
            watch,
            interval,
        } => {
            if let Some(ref st) = state {
                if !matches!(
                    st.as_str(),
                    "starting" | "registered" | "alive" | "down" | "dead"
                ) {
                    return Err(FleetSimError::Config(format!(
                        "invalid --state '{st}' (expected: starting, registered, alive, down, dead)"
                    )));
                }
            }
            let poll_interval = if watch {
                Some(parse_duration_arg(&interval)?)
            } else {
                None
            };
            let mut iteration = 0u64;
            loop {
                if watch && !json && iteration > 0 {
                    println!("---");
                }
                let fetch_res = if watch {
                    tokio::select! {
                        r = tokio::time::timeout(Duration::from_secs(5), fetch_status(&control)) => {
                            match r {
                                Ok(inner) => inner,
                                Err(_) => Err(FleetSimError::Control("status request timed out after 5s".into())),
                            }
                        }
                        _ = tokio::signal::ctrl_c() => {
                            return Ok(());
                        }
                    }
                } else {
                    fetch_status(&control).await
                };
                match fetch_res {
                    Ok(status) => {
                        print_status(
                            &status,
                            json,
                            endpoints,
                            cohort.as_deref(),
                            state.as_deref(),
                        )?;
                    }
                    Err(err) if watch => {
                        eprintln!("warning: status fetch failed: {err}");
                    }
                    Err(err) => return Err(err),
                }
                iteration += 1;
                let Some(wait_dur) = poll_interval else {
                    return Ok(());
                };
                tokio::select! {
                    _ = sleep(wait_dur) => {}
                    _ = tokio::signal::ctrl_c() => {
                        return Ok(());
                    }
                }
            }
        }
        Commands::Wait {
            control,
            registered,
            timeout,
        } => {
            let max_wait = parse_duration_arg(&timeout)?;
            let target_count: Option<usize> = if registered.eq_ignore_ascii_case("all") {
                None
            } else {
                let n: usize = registered.parse().map_err(|_| {
                    FleetSimError::Config(format!(
                        "invalid --registered '{registered}' (expected 'all' or an integer)"
                    ))
                })?;
                Some(n)
            };

            let deadline = Instant::now() + max_wait;

            loop {
                let last_summary = match fetch_status(&control).await {
                    Ok(status) => {
                        let required = target_count.unwrap_or(status.endpoints.total);
                        if status.endpoints.total > 0 && status.endpoints.registered >= required {
                            println!(
                                "Ready: {}/{} endpoints registered",
                                status.endpoints.registered, status.endpoints.total
                            );
                            return Ok(());
                        }
                        format!(
                            "registered={}/{} (alive={}, starting={})",
                            status.endpoints.registered,
                            status.endpoints.total,
                            status.endpoints.alive,
                            status.endpoints.starting
                        )
                    }
                    Err(err) => err.to_string(),
                };

                if Instant::now() >= deadline {
                    return Err(FleetSimError::Control(format!(
                        "timed out after {} waiting for registered={registered} (last: {last_summary})",
                        timeout
                    )));
                }
                sleep(Duration::from_millis(250)).await;
            }
        }
        Commands::Logs {
            endpoint,
            control,
            lines,
        } => {
            let resp = fetch_logs(&control, &endpoint, lines).await?;
            for line in resp.lines {
                println!("{line}");
            }
            Ok(())
        }
        Commands::Exec {
            endpoint,
            control,
            command,
        } => {
            let cmd = command.join(" ");
            let resp = post_exec(&control, &endpoint, &cmd).await?;
            if !resp.output.is_empty() {
                println!("{}", resp.output);
            }
            if !resp.ok {
                return Err(FleetSimError::Control(format!(
                    "command failed on {}",
                    resp.endpoint
                )));
            }
            Ok(())
        }
        Commands::Restart { endpoint, control } => {
            let resp = post_restart(&control, &endpoint).await?;
            println!("{}: {}", resp.endpoint, resp.message);
            if !resp.ok {
                return Err(FleetSimError::Control(format!(
                    "{}: {}",
                    resp.endpoint, resp.message
                )));
            }
            Ok(())
        }
        Commands::Net {
            endpoint,
            state,
            control,
        } => {
            let resp = post_net(&control, &endpoint, &state).await?;
            println!("{}: {}", resp.endpoint, resp.message);
            if !resp.ok {
                return Err(FleetSimError::Control(format!(
                    "{}: {}",
                    resp.endpoint, resp.message
                )));
            }
            Ok(())
        }
        Commands::Fault { action } => run_fault_command(action).await,
        Commands::Validate { config, target } => {
            let cfg = FleetConfig::load(&config, target.as_deref())?;
            cfg.validate_binaries()?;
            cfg.validate_certs()?;
            let (u_count, uq_count) = cfg.endpoint_counts();
            println!("Configuration valid: {}", config.display());
            println!("  Target:       {} ({})", cfg.target_name, cfg.server_uri);
            println!(
                "  Endpoints:    {} total ({} U, {} UQ)",
                u_count + uq_count,
                u_count,
                uq_count
            );
            println!("  Seed:         {}", cfg.seed);
            println!("  Control API:  {} (TCP read-only)", cfg.control_addr);
            println!("  State dir:    {}", cfg.state_dir.display());
            if let Some(ref certs) = cfg.certs_dir {
                println!("  Certs dir:    {}", certs.display());
            }
            if let Some(ref sni) = cfg.tls_server_name {
                println!("  TLS SNI:      {sni}");
            }
            if !cfg.faults.is_empty() {
                println!("  Faults:       {} configured", cfg.faults.len());
            }
            println!(
                "  Log dir:      {} (max={}B, backups={}, gzip={})",
                cfg.log_dir.display(),
                cfg.log_max_bytes,
                cfg.log_backup_count,
                cfg.compress_rotated_logs
            );
            Ok(())
        }
        Commands::Certs { action } => run_certs_command(action),
        Commands::Doctor { config, target } => run_doctor_command(config, target),
    }
}

fn print_status(
    status: &fn_fleetsim::control::FleetStatus,
    json: bool,
    endpoints: bool,
    cohort: Option<&str>,
    state: Option<&str>,
) -> Result<(), FleetSimError> {
    if json {
        let text = serde_json::to_string_pretty(status)
            .map_err(|e| FleetSimError::Control(e.to_string()))?;
        println!("{text}");
        return Ok(());
    }

    println!(
        "target={} server={} backend={} uptime={}s active_faults={}",
        status.target,
        status.server_uri,
        status.backend,
        status.uptime_seconds,
        status.active_faults
    );
    println!(
        "endpoints: total={} alive={} registered={} down={} (U={}/{}, UQ={}/{}) fota_reboots={} crashes={} telemetry=queued:{}/ack:{}/rej:{}/tmo:{}/err:{}",
        status.endpoints.total,
        status.endpoints.alive,
        status.endpoints.registered,
        status.endpoints.down,
        status.endpoints.online_alive,
        status.endpoints.online_total,
        status.endpoints.queue_alive,
        status.endpoints.queue_total,
        status.fota_reboots,
        status.crashes,
        status.telemetry_queued,
        status.telemetry_acked,
        status.telemetry_rejected,
        status.telemetry_timed_out,
        status.telemetry_failed,
    );
    for (name, c) in &status.cohorts {
        println!(
            "  cohort {:<16} total={} alive={} registered={} down={}",
            name, c.total, c.alive, c.registered, c.down
        );
    }
    println!("run_dir: {}", status.run_dir);

    if endpoints || cohort.is_some() || state.is_some() {
        println!();
        println!(
            "{:<24} {:<4} {:<14} {:<11} {:<10} {:<7} {:<7} {:<24}",
            "ENDPOINT", "MODE", "COHORT", "STATE", "FW", "CRASHES", "REBOOTS", "LAST_ACK"
        );
        for ep in &status.endpoint_details {
            if let Some(filter_cohort) = cohort {
                if ep.cohort != filter_cohort {
                    continue;
                }
            }
            let label = ep.state_label();
            if let Some(filter_state) = state {
                if label != filter_state {
                    continue;
                }
            }
            println!(
                "{:<24} {:<4} {:<14} {:<11} {:<10} {:<7} {:<7} {:<24}",
                ep.endpoint,
                format!("{:?}", ep.mode),
                ep.cohort,
                label,
                ep.fw_version,
                ep.crashes,
                ep.fota_reboots,
                ep.last_ack_at.as_deref().unwrap_or("-")
            );
        }
    }
    Ok(())
}

fn run_doctor_command(
    config_path: Option<PathBuf>,
    target: Option<String>,
) -> Result<(), FleetSimError> {
    let mut failures = 0usize;
    let mut warnings = 0usize;

    let (soft_nofile, hard_nofile) = get_nofile_limits();
    println!("fn_fleetsim doctor");
    if let Some(runtime_dir) = std::env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
        let p = PathBuf::from(&runtime_dir);
        if p.is_dir() {
            println!("  [OK]   XDG_RUNTIME_DIR={}", p.display());
        } else {
            warnings += 1;
            println!(
                "  [WARN] XDG_RUNTIME_DIR={} does not exist (will fall back to /tmp)",
                p.display()
            );
        }
    } else {
        println!(
            "  [OK]   XDG_RUNTIME_DIR unset (control socket falls back to /tmp/fn_fleetsim-<uid>)"
        );
    }

    let mut required_fds = 1024u64;
    if let Some(cfg_path) = config_path {
        match FleetConfig::load(&cfg_path, target.as_deref()) {
            Ok(cfg) => {
                let (u_count, uq_count) = cfg.endpoint_counts();
                let total = u_count + uq_count;
                required_fds = ((total as u64) * 10 + 256).max(1024);
                println!(
                    "  [OK]   config {} (target={}, server={}, endpoints={} [{} U, {} UQ])",
                    cfg_path.display(),
                    cfg.target_name,
                    cfg.server_uri,
                    total,
                    u_count,
                    uq_count
                );
                match cfg.validate_binaries() {
                    Ok(()) => println!("  [OK]   native_sim binaries executable and compatible"),
                    Err(err) => {
                        failures += 1;
                        println!("  [FAIL] binaries: {err}");
                    }
                }
                match cfg.validate_certs() {
                    Ok(()) => {
                        if cfg.server_uri.starts_with("coaps://") {
                            println!("  [OK]   DTLS X.509 certificates valid for all {total} endpoint(s)");
                        } else {
                            println!("  [OK]   plaintext CoAP target (no DTLS certs required)");
                        }
                    }
                    Err(err) => {
                        failures += 1;
                        println!("  [FAIL] certs: {err}");
                    }
                }
                match std::net::TcpListener::bind(cfg.control_addr) {
                    Ok(_) => println!("  [OK]   control_addr {} is available", cfg.control_addr),
                    Err(err) => {
                        warnings += 1;
                        println!(
                            "  [WARN] control_addr {} currently unavailable ({err})",
                            cfg.control_addr
                        );
                    }
                }
            }
            Err(err) => {
                failures += 1;
                println!("  [FAIL] config {}: {err}", cfg_path.display());
            }
        }
    }

    if hard_nofile < required_fds {
        failures += 1;
        println!(
            "  [FAIL] RLIMIT_NOFILE soft={soft_nofile} hard={hard_nofile} (need >= {required_fds}; raise ulimit -n)"
        );
    } else if soft_nofile < required_fds {
        warnings += 1;
        println!(
            "  [WARN] RLIMIT_NOFILE soft={soft_nofile} hard={hard_nofile} (fn_fleetsim will auto-raise soft limit to {required_fds} on start)"
        );
    } else {
        println!(
            "  [OK]   RLIMIT_NOFILE soft={soft_nofile} hard={hard_nofile} (required >= {required_fds})"
        );
    }

    if failures > 0 {
        return Err(FleetSimError::Prerequisite(format!(
            "doctor found {failures} failure(s) and {warnings} warning(s)"
        )));
    }
    println!("Doctor passed ({warnings} warning(s)).");
    Ok(())
}

fn get_nofile_limits() -> (u64, u64) {
    unsafe {
        let mut rl: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) == 0 {
            (rl.rlim_cur, rl.rlim_max)
        } else {
            (0, 0)
        }
    }
}

fn run_certs_command(action: CertsCommand) -> Result<(), FleetSimError> {
    match action {
        CertsCommand::InitCa {
            out,
            cn,
            days,
            force,
        } => {
            let paths = init_ca(&out, &cn, days, force)?;
            println!("Created local test CA:");
            println!("  CA cert: {}", paths.ca_cert.display());
            println!("  CA key:  {} (0600)", paths.ca_key.display());
            Ok(())
        }
        CertsCommand::Provision {
            config,
            target,
            online,
            queue,
            ca_cert,
            ca_key,
            ca_root,
            out,
            days,
            force,
        } => {
            let mut cfg = FleetConfig::load(&config, target.as_deref())?;
            cfg.apply_overrides(None, online, queue)?;
            let out_dir = out.or(cfg.certs_dir.clone()).ok_or_else(|| {
                FleetSimError::Config(
                    "certs provision requires --out or certs_dir set in the YAML config".into(),
                )
            })?;
            let endpoints: Vec<String> = cfg
                .build_device_specs()
                .into_iter()
                .map(|s| s.endpoint)
                .collect();
            let summary = provision_fleet_certs(&ProvisionOptions {
                endpoints,
                out_dir,
                ca_cert_path: ca_cert,
                ca_key_path: ca_key,
                ca_root_path: ca_root,
                days,
                force,
            })?;
            println!(
                "Provisioned DTLS credentials in {}: generated={}, skipped={}",
                summary.out_dir.display(),
                summary.generated,
                summary.skipped
            );
            Ok(())
        }
    }
}

async fn run_fault_command(action: FaultCommand) -> Result<(), FleetSimError> {
    match action {
        FaultCommand::Add { kind } => {
            let (fault_kind, common) = match *kind {
                FaultAddKind::SensorDrift {
                    path,
                    rate_per_tick,
                    max_offset,
                    common,
                } => (
                    FaultKind::SensorDrift {
                        path,
                        rate_per_tick,
                        max_offset,
                    },
                    common,
                ),
                FaultAddKind::StuckValue {
                    path,
                    value,
                    common,
                } => (FaultKind::StuckValue { path, value }, common),
                FaultAddKind::Spikes {
                    path,
                    delta,
                    probability,
                    common,
                } => (
                    FaultKind::Spikes {
                        path,
                        delta,
                        probability,
                    },
                    common,
                ),
                FaultAddKind::MissedWakeup {
                    probability,
                    common,
                } => (FaultKind::MissedWakeup { probability }, common),
                FaultAddKind::CrashLoop { interval, common } => {
                    let dur = parse_duration_arg(&interval)?;
                    (
                        FaultKind::CrashLoop {
                            interval_seconds: dur.as_secs_f64(),
                        },
                        common,
                    )
                }
                FaultAddKind::PacketLoss {
                    probability,
                    direction,
                    common,
                } => (
                    FaultKind::PacketLoss {
                        probability,
                        direction: parse_direction(&direction)?,
                    },
                    common,
                ),
                FaultAddKind::Latency {
                    delay_ms,
                    jitter_ms,
                    direction,
                    common,
                } => (
                    FaultKind::Latency {
                        delay_ms,
                        jitter_ms,
                        direction: parse_direction(&direction)?,
                    },
                    common,
                ),
                FaultAddKind::Blackout { direction, common } => (
                    FaultKind::Blackout {
                        direction: parse_direction(&direction)?,
                    },
                    common,
                ),
                FaultAddKind::SourcePortChange { interval, common } => {
                    let interval_seconds = match interval {
                        Some(ref s) => Some(parse_duration_arg(s)?.as_secs_f64()),
                        None => None,
                    };
                    (FaultKind::SourcePortChange { interval_seconds }, common)
                }
                FaultAddKind::FotaStall {
                    abort_after_ms,
                    common,
                } => (FaultKind::FotaStall { abort_after_ms }, common),
                FaultAddKind::FotaCorrupt { common } => (FaultKind::FotaCorrupt, common),
                FaultAddKind::FotaRollback { common } => (FaultKind::FotaRollback, common),
                FaultAddKind::CoapError { code, common } => (FaultKind::CoapError { code }, common),
            };

            let selector = build_selector(&common)?;
            let delay_seconds = match common.delay {
                Some(ref d) => Some(parse_duration_arg(d)?.as_secs_f64()),
                None => None,
            };
            let duration_seconds = match common.duration {
                Some(ref d) => Some(parse_duration_arg(d)?.as_secs_f64()),
                None => None,
            };
            let spec = FaultSpec {
                id: common.id,
                kind: fault_kind,
                selector,
                delay_seconds,
                duration_seconds,
                start_tick: common.start_tick,
                duration_ticks: common.duration_ticks,
                allow_empty: common.allow_empty,
            };
            spec.validate()?;

            let resp = post_fault(&common.control, &spec).await?;
            println!(
                "fault {} ({}) matched {} endpoint(s): {}",
                resp.id,
                if resp.active { "active" } else { "scheduled" },
                resp.matched_endpoints.len(),
                resp.matched_endpoints.join(", ")
            );
            if let Some(exp) = resp.expires_at {
                println!("  expires_at: {exp}");
            }
            if !resp.ok {
                return Err(FleetSimError::Control(format!(
                    "failed to add fault {}",
                    resp.id
                )));
            }
            Ok(())
        }
        FaultCommand::List { control, json } => {
            let faults = fetch_faults(&control).await?;
            if json {
                let text = serde_json::to_string_pretty(&faults)
                    .map_err(|e| FleetSimError::Control(e.to_string()))?;
                println!("{text}");
                return Ok(());
            }
            if faults.is_empty() {
                println!("No scheduled or active faults.");
                return Ok(());
            }
            println!(
                "{:<20} {:<15} {:<10} {:<9} {:<24}",
                "ID", "TYPE", "STATE", "MATCHED", "SCHEDULE / EXPIRES"
            );
            for f in faults {
                let schedule = if let Some(exp) = f.expires_at.as_deref() {
                    exp.to_string()
                } else if f.start_tick.is_some() || f.expires_at_tick.is_some() {
                    match (f.start_tick, f.expires_at_tick) {
                        (Some(s), Some(e)) => format!("ticks {s}..{e}"),
                        (Some(s), None) => format!("from tick {s}"),
                        (None, Some(e)) => format!("until tick {e}"),
                        (None, None) => "-".to_string(),
                    }
                } else {
                    "-".to_string()
                };
                println!(
                    "{:<20} {:<15} {:<10} {:<9} {:<24}",
                    f.id,
                    f.kind.kind_name(),
                    if f.active { "active" } else { "scheduled" },
                    f.matched_endpoints.len(),
                    schedule
                );
            }
            Ok(())
        }
        FaultCommand::Rm { id, control } => {
            let resp = delete_fault(&control, &id).await?;
            println!("{}: {}", resp.id, resp.message);
            if !resp.ok {
                return Err(FleetSimError::Control(format!(
                    "{}: {}",
                    resp.id, resp.message
                )));
            }
            Ok(())
        }
        FaultCommand::Apply { recipe, control } => {
            let file = FaultRecipeFile::load(&recipe)?;
            let responses = post_faults_batch(&control, &file).await?;
            for resp in responses {
                println!(
                    "applied {} ({}) -> {} endpoint(s)",
                    resp.id,
                    if resp.active { "active" } else { "scheduled" },
                    resp.matched_endpoints.len()
                );
            }
            Ok(())
        }
    }
}

fn parse_direction(raw: &str) -> Result<TrafficDirection, FleetSimError> {
    match raw.to_ascii_lowercase().as_str() {
        "both" => Ok(TrafficDirection::Both),
        "uplink" => Ok(TrafficDirection::Uplink),
        "downlink" => Ok(TrafficDirection::Downlink),
        _ => Err(FleetSimError::Config(format!(
            "invalid --direction '{raw}' (expected: both, uplink, downlink)"
        ))),
    }
}

fn build_selector(common: &FaultCommonArgs) -> Result<FaultSelector, FleetSimError> {
    let mut tags = BTreeMap::new();
    for raw in &common.tags {
        let (k, v) = raw.split_once('=').ok_or_else(|| {
            FleetSimError::Config(format!("invalid --tag '{raw}' (expected key=value)"))
        })?;
        tags.insert(k.to_string(), v.to_string());
    }
    let mut modes = Vec::new();
    for raw in &common.modes {
        match raw.to_ascii_uppercase().as_str() {
            "U" => modes.push(DeviceMode::U),
            "UQ" => modes.push(DeviceMode::UQ),
            _ => {
                return Err(FleetSimError::Config(format!(
                    "invalid --mode '{raw}' (expected 'u' or 'uq')"
                )));
            }
        }
    }
    Ok(FaultSelector {
        cohorts: common.cohorts.clone(),
        tags,
        fw_versions: common.fw_versions.clone(),
        modes,
        endpoints: common.endpoints.clone(),
        percent: common.percent,
    })
}

fn spawn_signal_watcher(shutdown_tx: watch::Sender<bool>) -> Result<(), FleetSimError> {
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
        let _ = shutdown_tx.send(true);
    });
    Ok(())
}

/// Best-effort raise of soft `RLIMIT_NOFILE` so larger fleets do not hit the default 1024 FD cap.
fn raise_nofile_limit(endpoint_count: usize) {
    let desired = ((endpoint_count as u64) * 10 + 256).clamp(1024, 65536);
    unsafe {
        let mut rl: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) != 0 {
            return;
        }
        if rl.rlim_cur >= desired {
            return;
        }
        let target = desired.min(rl.rlim_max);
        if target > rl.rlim_cur {
            let updated = libc::rlimit {
                rlim_cur: target,
                rlim_max: rl.rlim_max,
            };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &updated) != 0 {
                eprintln!(
                    "warning: could not raise RLIMIT_NOFILE soft limit from {} toward {} (hard={})",
                    rl.rlim_cur, target, rl.rlim_max
                );
            }
        } else if rl.rlim_cur < desired {
            eprintln!(
                "warning: RLIMIT_NOFILE soft={} hard={} may be low for {} endpoints (recommended >= {})",
                rl.rlim_cur, rl.rlim_max, endpoint_count, desired
            );
        }
    }
}
