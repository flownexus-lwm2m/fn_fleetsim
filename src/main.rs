// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

use clap::{Parser, Subcommand};
use fn_fleetsim::backend::native_sim::{NativeSimBackend, NativeSimBackendConfig};
use fn_fleetsim::config::{
    default_control_socket_path, parse_duration_arg, FleetConfig, DEFAULT_CONTROL_ADDR,
    DEFAULT_CONTROL_SOCK_LINK,
};
use fn_fleetsim::control::{
    bind_control_listeners, fetch_logs, fetch_status, post_exec, post_net, post_restart,
};
use fn_fleetsim::error::FleetSimError;
use fn_fleetsim::events::EventLog;
use fn_fleetsim::logs::{
    allocate_run_id, create_named_run_log_dir, LogRotationConfig, StateDirLock,
};
use fn_fleetsim::runner::{FleetRunner, RunOptions};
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
    /// Validate a YAML fleet configuration file and verify required binaries & certificates.
    Validate {
        /// Path to the YAML fleet configuration file.
        #[arg(short, long)]
        config: PathBuf,
        /// Target name defined under `targets:` in the YAML config.
        #[arg(short, long)]
        target: Option<String>,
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

            // B25: Lock state_dir and bind control TCP + Unix socket BEFORE mutating
            // state_dir (--reset-state) or updating logs/latest!
            let _state_lock = StateDirLock::acquire(&cfg.state_dir)?;
            let run_id = allocate_run_id(&cfg.log_dir);
            let socket_path = cfg
                .control_socket
                .clone()
                .unwrap_or_else(|| default_control_socket_path(&run_id));
            let bound = bind_control_listeners(cfg.control_addr, socket_path).await?;

            // B25: On --reset-state, delete ONLY known per-endpoint subdirectories.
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
            let event_log = EventLog::open(&run_dir, cfg.seed)?;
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
        } => {
            let status = fetch_status(&control).await?;
            if json {
                let text = serde_json::to_string_pretty(&status)
                    .map_err(|e| FleetSimError::Control(e.to_string()))?;
                println!("{text}");
                return Ok(());
            }

            println!(
                "target={} server={} backend={} uptime={}s",
                status.target, status.server_uri, status.backend, status.uptime_seconds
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
                println!();
                println!(
                    "{:<24} {:<4} {:<14} {:<11} {:<10} {:<7} {:<7} {:<24}",
                    "ENDPOINT", "MODE", "COHORT", "STATE", "FW", "CRASHES", "REBOOTS", "LAST_ACK"
                );
                for ep in &status.endpoint_details {
                    if let Some(ref filter_cohort) = cohort {
                        if ep.cohort != *filter_cohort {
                            continue;
                        }
                    }
                    let label = ep.state_label();
                    if let Some(ref filter_state) = state {
                        if label != filter_state.as_str() {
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
            // B29: Exit non-zero when the device shell reports a command error.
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
            // B29: Exit non-zero if action could not be applied (e.g. dead endpoint).
            if !resp.ok {
                return Err(FleetSimError::Control(format!(
                    "{}: {}",
                    resp.endpoint, resp.message
                )));
            }
            Ok(())
        }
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
            println!(
                "  Log dir:      {} (max={}B, backups={}, gzip={})",
                cfg.log_dir.display(),
                cfg.log_max_bytes,
                cfg.log_backup_count,
                cfg.compress_rotated_logs
            );
            Ok(())
        }
    }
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
