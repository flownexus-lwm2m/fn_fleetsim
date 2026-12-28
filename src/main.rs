// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

use clap::{Parser, Subcommand};
use fn_fleetsim::backend::native_sim::{NativeSimBackend, NativeSimBackendConfig};
use fn_fleetsim::config::{parse_duration_arg, FleetConfig, DEFAULT_CONTROL_ADDR};
use fn_fleetsim::control::fetch_status;
use fn_fleetsim::error::FleetSimError;
use fn_fleetsim::logs::LogRotationConfig;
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
        /// Override the LwM2M server URI (e.g. coap://127.0.0.1:5683).
        #[arg(long)]
        server: Option<String>,
        /// Override the number of online (U) endpoints.
        #[arg(long)]
        online: Option<usize>,
        /// Override the number of queue-mode (UQ) endpoints.
        #[arg(long)]
        queue: Option<usize>,
        /// Stop automatically after this duration (e.g. 60s, 5m, 1h).
        #[arg(long)]
        duration: Option<String>,
        /// Abort startup immediately if any endpoint fails to start.
        #[arg(long)]
        fail_fast: bool,
        /// Clear persistent endpoint state directory before starting.
        #[arg(long)]
        reset_state: bool,
    },
    /// Query status from a running simulator's local HTTP control API.
    Status {
        /// Control API host:port (default: 127.0.0.1:9100).
        #[arg(long, default_value = DEFAULT_CONTROL_ADDR)]
        control: String,
        /// Print raw JSON response.
        #[arg(long)]
        json: bool,
        /// Display per-endpoint table (state, firmware version, crashes).
        #[arg(long)]
        endpoints: bool,
        /// Filter `--endpoints` output by cohort name.
        #[arg(long)]
        cohort: Option<String>,
        /// Filter `--endpoints` output by state (`registered`, `alive`, `down`, `dead`).
        #[arg(long)]
        state: Option<String>,
    },
    /// Wait until a target number (or all) endpoints are registered, exiting non-zero on timeout.
    Wait {
        /// Control API host:port (default: 127.0.0.1:9100).
        #[arg(long, default_value = DEFAULT_CONTROL_ADDR)]
        control: String,
        /// Required registered count: `all` or an integer count.
        #[arg(long, default_value = "all")]
        registered: String,
        /// Maximum time to wait (e.g. 60s, 2m, or seconds).
        #[arg(long, default_value = "60s")]
        timeout: String,
    },
    /// Validate a YAML fleet configuration file and verify required binaries.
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

            let (u_count, uq_count) = cfg.endpoint_counts();
            raise_nofile_limit(u_count + uq_count);

            if reset_state && cfg.state_dir.exists() {
                fs::remove_dir_all(&cfg.state_dir)?;
            }
            fs::create_dir_all(&cfg.state_dir)?;

            // B3: Install SIGINT/SIGTERM handlers BEFORE launching any endpoints.
            let (shutdown_tx, _) = watch::channel(false);
            spawn_signal_watcher(shutdown_tx.clone())?;

            let run_dir = FleetRunner::prepare_run_dir(&cfg)?;
            let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
                online_binary: cfg.native_sim.resolved_binary(),
                queue_binary: cfg.native_sim.resolved_queue_binary(),
                shell_prefix: cfg.native_sim.shell_prefix.clone(),
                run_dir: run_dir.clone(),
                state_dir: cfg.state_dir.clone(),
                log_rotation: LogRotationConfig {
                    max_bytes: cfg.log_max_bytes,
                    backup_count: cfg.log_backup_count,
                    compress: cfg.compress_rotated_logs,
                },
            }));

            let options = RunOptions {
                fail_fast,
                duration: run_duration,
            };
            let runner =
                FleetRunner::start_with_options(cfg, backend, run_dir, options, shutdown_tx)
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
                "endpoints: total={} alive={} registered={} down={} (U={}/{}, UQ={}/{}) fota_reboots={} crashes={} telemetry={}/{}ok",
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
                status.telemetry_sent,
                status.telemetry_sent + status.telemetry_failed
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
                    if !matches!(st.as_str(), "registered" | "alive" | "down" | "dead") {
                        return Err(FleetSimError::Config(format!(
                            "invalid --state '{st}' (expected: registered, alive, down, dead)"
                        )));
                    }
                }
                println!();
                println!(
                    "{:<24} {:<4} {:<14} {:<11} {:<10} {:<7} {:<7}",
                    "ENDPOINT", "MODE", "COHORT", "STATE", "FW", "CRASHES", "REBOOTS"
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
                        "{:<24} {:<4} {:<14} {:<11} {:<10} {:<7} {:<7}",
                        ep.endpoint,
                        format!("{:?}", ep.mode),
                        ep.cohort,
                        label,
                        ep.fw_version,
                        ep.crashes,
                        ep.fota_reboots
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
                            "registered={}/{} (alive={})",
                            status.endpoints.registered,
                            status.endpoints.total,
                            status.endpoints.alive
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
        Commands::Validate { config, target } => {
            let cfg = FleetConfig::load(&config, target.as_deref())?;
            cfg.validate_binaries()?;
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
            println!("  Control API:  {}", cfg.control_addr);
            println!("  State dir:    {}", cfg.state_dir.display());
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
