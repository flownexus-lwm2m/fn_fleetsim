// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

use fn_fleetsim::backend::native_sim::{NativeSimBackend, NativeSimBackendConfig};
use fn_fleetsim::backend::{DeviceBackend, DeviceMode, DeviceSpec};
use fn_fleetsim::config::FleetConfig;
use fn_fleetsim::control::{fetch_status, http_get};
use fn_fleetsim::logs::LogRotationConfig;
use fn_fleetsim::runner::FleetRunner;
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tokio::net::UdpSocket;
use tokio::time::sleep;

/// Create a mock `native_sim` executable (Python + real Linux PTY) implementing the shared
/// Zephyr shell contract, with optional behavior modes:
/// - `mode = "normal"`: stays alive and responds to `sim start`, `sim telemetry`, `sim net`, `lwm2m ...`
/// - `mode = "fota"`: triggers `FOTA reboot requested` + exit(0) on boot 1
/// - `mode = "device_reboot"`: triggers `Device reboot requested` + exit(0) on boot 1
/// - `mode = "crash_once"`: exits with code 1 unexpectedly on boot 1
fn write_mock_native_sim(dir: &Path, name: &str, mode: &str) -> PathBuf {
    let path = dir.join(name);
    let script = format!(
        r#"#!/usr/bin/env python3
import os, pty, select, signal, sys, time

state_dir = os.environ.get("FN_FLEETSIM_STATE_DIR", ".")
os.makedirs(state_dir, exist_ok=True)
boot_file = os.path.join(state_dir, "boot_count.txt")
cmd_log = os.path.join(state_dir, "commands.log")

boot_count = 0
if os.path.exists(boot_file):
    with open(boot_file) as f:
        boot_count = int(f.read().strip() or "0")
boot_count += 1
with open(boot_file, "w") as f:
    f.write(str(boot_count))

master_fd, slave_fd = pty.openpty()
slave_name = os.ttyname(slave_fd)

print(f"uart_0 connected to pseudotty: {{slave_name}}", flush=True)
print("Client initialized", flush=True)

running = True
def _stop(_sig, _frame):
    global running
    running = False
signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)

os.write(master_fd, b"uart:~$ ")

buf = ""
trigger_at = None
mode = "{mode}"

while running:
    if trigger_at is not None and time.monotonic() >= trigger_at:
        if mode == "fota":
            print("FOTA reboot requested", flush=True)
            sys.exit(0)
        elif mode == "device_reboot":
            print("Device reboot requested", flush=True)
            sys.exit(0)
        elif mode == "crash_once":
            sys.exit(1)

    r, _, _ = select.select([master_fd], [], [], 0.05)
    if not r:
        continue
    try:
        data = os.read(master_fd, 4096)
    except OSError:
        break
    if not data:
        break
    buf += data.decode("utf-8", errors="replace")
    while "\n" in buf:
        line, buf = buf.split("\n", 1)
        cmd = line.strip()
        if cmd:
            with open(cmd_log, "a") as f:
                f.write(f"boot={{boot_count}} {{cmd}}\n")
        resp = f"{{cmd}}\r\n"
        if cmd.startswith("sim start "):
            print("Registration complete", flush=True)
            if boot_count == 1 and mode in ("fota", "device_reboot", "crash_once"):
                trigger_at = time.monotonic() + 0.15
        elif cmd == "sim net down":
            print("Registration disconnected", flush=True)
        elif cmd == "sim net up":
            print("Registration complete", flush=True)
        resp += "uart:~$ "
        try:
            os.write(master_fd, resp.encode("utf-8"))
        except OSError:
            running = False
            break
"#
    );
    fs::write(&path, script).unwrap();
    let mut perms = fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&path, perms).unwrap();
    path
}

#[tokio::test]
async fn native_sim_fleet_runner_telemetry_churn_and_control_api() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_u.py", "normal");
    let mock_uq = write_mock_native_sim(dir.path(), "mock_uq.py", "normal");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    let yaml = format!(
        r#"
target: local
targets:
  local:
    server_uri: coap://localhost:5683
seed: 7
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
log_max_bytes: 2048
log_backup_count: 2
compress_rotated_logs: true
telemetry_interval_seconds: 0.3
status_interval_seconds: 60.0
cohorts:
  - name: indoor
    tags: {{ env: indoor }}
  - name: outdoor
    tags: {{ env: outdoor }}
native_sim:
  online_count: 2
  queue_count: 1
  endpoint_prefix: test
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
  queue_wakeup_seconds: 0.3
  churn:
    enabled: true
    count: 1
    interval_seconds: 0.4
    down_seconds: 0.15
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_uq.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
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

    let mut runner = FleetRunner::start(cfg, backend, run_dir.clone())
        .await
        .expect("runner start");

    sleep(Duration::from_millis(900)).await;

    let addr = runner.control_addr().to_string();
    let status = fetch_status(&addr).await.expect("GET /status");
    assert_eq!(status.target, "local");
    assert_eq!(status.backend, "native_sim");
    assert_eq!(status.endpoints.total, 3);
    assert_eq!(status.endpoints.alive, 3);
    assert_eq!(status.endpoints.online_total, 2);
    assert_eq!(status.endpoints.queue_total, 1);
    assert!(status.telemetry_sent >= 1);
    assert_eq!(status.endpoint_details.len(), 3);
    assert!(status.cohorts.contains_key("indoor"));
    assert!(status.cohorts.contains_key("outdoor"));

    let metrics = http_get(&addr, "/metrics").await.expect("GET /metrics");
    assert!(metrics.contains("fn_fleetsim_endpoints_total 3"));
    assert!(metrics.contains("fn_fleetsim_crashes_total 0"));
    assert!(metrics.contains("fn_fleetsim_telemetry_sent_total "));
    assert!(metrics.contains("fn_fleetsim_cohort_endpoints_total{cohort=\"indoor\"}"));

    runner.stop().await;

    // Verify persistent state_dir and single-roundtrip telemetry command (B7, B13).
    let u_cmds = fs::read_to_string(state_dir.join("test-01/commands.log")).unwrap();
    assert!(u_cmds.contains("sim start test-01 coap://127.0.0.1:5683"));
    assert!(u_cmds.contains("sim telemetry "));

    let uq_cmds = fs::read_to_string(state_dir.join("test-q01/commands.log")).unwrap();
    assert!(uq_cmds.contains("lwm2m update"));

    let latest_target = fs::read_link(log_dir.join("latest")).unwrap();
    assert_eq!(latest_target, Path::new(run_dir.file_name().unwrap()));
}

#[tokio::test]
async fn native_sim_fota_reboot_auto_restarts_with_same_state_dir() {
    let dir = tempdir().unwrap();
    let mock_fota = write_mock_native_sim(dir.path(), "mock_fota.py", "fota");
    let run_dir = dir.path().join("run");
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&run_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    let backend = NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: mock_fota.clone(),
        queue_binary: mock_fota,
        shell_prefix: "sim".to_string(),
        run_dir,
        state_dir: state_dir.clone(),
        log_rotation: LogRotationConfig {
            max_bytes: 1024 * 1024,
            backup_count: 2,
            compress: true,
        },
    });

    let spec = DeviceSpec {
        endpoint: "fota-01".to_string(),
        mode: DeviceMode::U,
        cohort: "default".to_string(),
        tags: BTreeMap::new(),
        seed: 101,
        rng_skip: 1,
        phase: 0.0,
    };

    backend
        .start_device(spec, "coap://127.0.0.1:5683")
        .await
        .expect("start_device");

    let mut rebooted = false;
    for _ in 0..40 {
        let snaps = backend.snapshots().await;
        if let Some(s) = snaps.first() {
            if s.fota_reboots >= 1 && s.crashes == 0 && s.alive && s.registered {
                rebooted = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }

    assert!(
        rebooted,
        "expected endpoint to auto-restart after FOTA reboot"
    );
    let boot_count = fs::read_to_string(state_dir.join("fota-01/boot_count.txt")).unwrap();
    assert_eq!(boot_count.trim(), "2");

    backend.stop_all().await.unwrap();
}

#[tokio::test]
async fn native_sim_device_reboot_and_crash_recovery() {
    let dir = tempdir().unwrap();
    let mock_reboot = write_mock_native_sim(dir.path(), "mock_reboot.py", "device_reboot");
    let mock_crash = write_mock_native_sim(dir.path(), "mock_crash.py", "crash_once");
    let run_dir = dir.path().join("run");
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&run_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    // B12: Device reboot (3/0/4) restarts cleanly with crashes == 0 and fota_reboots == 0.
    let backend_reboot = NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: mock_reboot.clone(),
        queue_binary: mock_reboot,
        shell_prefix: "sim".to_string(),
        run_dir: run_dir.clone(),
        state_dir: state_dir.clone(),
        log_rotation: LogRotationConfig {
            max_bytes: 1024 * 1024,
            backup_count: 1,
            compress: true,
        },
    });
    backend_reboot
        .start_device(
            DeviceSpec {
                endpoint: "reboot-01".to_string(),
                mode: DeviceMode::U,
                cohort: "default".to_string(),
                tags: BTreeMap::new(),
                seed: 202,
                rng_skip: 1,
                phase: 0.0,
            },
            "coap://127.0.0.1:5683",
        )
        .await
        .unwrap();

    let mut restarted = false;
    for _ in 0..40 {
        if let Ok(bc) = fs::read_to_string(state_dir.join("reboot-01/boot_count.txt")) {
            let snaps = backend_reboot.snapshots().await;
            if bc.trim() == "2" && snaps[0].alive && snaps[0].registered {
                assert_eq!(snaps[0].crashes, 0);
                assert_eq!(snaps[0].fota_reboots, 0);
                restarted = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        restarted,
        "expected device reboot (3/0/4) to restart cleanly"
    );
    backend_reboot.stop_all().await.unwrap();

    // B5: Unexpected crash increments `crashes` and restarts after backoff.
    let backend_crash = NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: mock_crash.clone(),
        queue_binary: mock_crash,
        shell_prefix: "sim".to_string(),
        run_dir,
        state_dir: state_dir.clone(),
        log_rotation: LogRotationConfig {
            max_bytes: 1024 * 1024,
            backup_count: 1,
            compress: true,
        },
    });
    backend_crash
        .start_device(
            DeviceSpec {
                endpoint: "crash-01".to_string(),
                mode: DeviceMode::U,
                cohort: "default".to_string(),
                tags: BTreeMap::new(),
                seed: 303,
                rng_skip: 1,
                phase: 0.0,
            },
            "coap://127.0.0.1:5683",
        )
        .await
        .unwrap();

    let mut recovered = false;
    for _ in 0..50 {
        let snaps = backend_crash.snapshots().await;
        if let Some(s) = snaps.first() {
            if s.crashes >= 1 && s.alive && s.registered {
                recovered = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        recovered,
        "expected crashed endpoint to recover with backoff"
    );
    backend_crash.stop_all().await.unwrap();
}

/// Minimal RFC 7252 in-process UDP CoAP server that accepts LwM2M Register (`POST /rd`),
/// Update (`POST /rd/01`), and Send (`POST /dp`) for real `zephyr.exe` smoke testing.
async fn spawn_minimal_coap_server() -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let port = sock.local_addr().unwrap().port();
    let received = Arc::new(AtomicUsize::new(0));
    let recv_counter = Arc::clone(&received);

    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, peer)) = sock.recv_from(&mut buf).await else {
                break;
            };
            if n < 4 {
                continue;
            }
            recv_counter.fetch_add(1, Ordering::Relaxed);
            let tkl = (buf[0] & 0x0f) as usize;
            if n < 4 + tkl {
                continue;
            }
            let msg_type = (buf[0] >> 4) & 0x03;
            let code = buf[1];
            let msg_id = [buf[2], buf[3]];
            let token = &buf[4..4 + tkl];

            // Only respond to CON (0) or NON (1) requests (class 0).
            if (code >> 5) != 0 {
                continue;
            }
            let uri_paths = parse_coap_uri_paths(&buf[4 + tkl..n]);
            let resp_type: u8 = if msg_type == 0 { 2 } else { 1 }; // ACK for CON, NON for NON
            let is_register = uri_paths.len() == 1 && uri_paths[0] == "rd";
            let resp_code: u8 = if is_register { 0x41 } else { 0x44 }; // 2.01 Created vs 2.04 Changed

            let mut resp = Vec::with_capacity(16 + tkl);
            resp.push((1 << 6) | (resp_type << 4) | (tkl as u8));
            resp.push(resp_code);
            resp.extend_from_slice(&msg_id);
            resp.extend_from_slice(token);
            if is_register {
                // Option 8 (Location-Path) = "rd", then Option 8 (delta 0) = "01"
                resp.push((8 << 4) | 2);
                resp.extend_from_slice(b"rd");
                resp.push(2);
                resp.extend_from_slice(b"01");
            }
            let _ = sock.send_to(&resp, peer).await;
        }
    });

    (port, received, handle)
}

fn parse_coap_uri_paths(mut slice: &[u8]) -> Vec<String> {
    let mut paths = Vec::new();
    let mut opt_num: u16 = 0;
    while !slice.is_empty() {
        let b = slice[0];
        if b == 0xff {
            break;
        }
        slice = &slice[1..];
        let mut delta = ((b >> 4) & 0x0f) as u16;
        let mut len = (b & 0x0f) as usize;
        if delta == 13 {
            if slice.is_empty() {
                break;
            }
            delta = 13 + slice[0] as u16;
            slice = &slice[1..];
        } else if delta == 14 {
            if slice.len() < 2 {
                break;
            }
            delta = 269 + u16::from_be_bytes([slice[0], slice[1]]);
            slice = &slice[2..];
        }
        if len == 13 {
            if slice.is_empty() {
                break;
            }
            len = 13 + slice[0] as usize;
            slice = &slice[1..];
        } else if len == 14 {
            if slice.len() < 2 {
                break;
            }
            len = 269 + u16::from_be_bytes([slice[0], slice[1]]) as usize;
            slice = &slice[2..];
        }
        if slice.len() < len {
            break;
        }
        opt_num += delta;
        let val = &slice[..len];
        slice = &slice[len..];
        if opt_num == 11 {
            paths.push(String::from_utf8_lossy(val).into_owned());
        }
    }
    paths
}

/// Real-binary smoke test against `firmware/zephyr-client/build/zephyr/zephyr.exe`
/// covering B1 (config-relative paths), B2 (registered state tracking), B7 (`sim telemetry`),
/// B8 (long 50+ char endpoint name), and B18 (`--seed=<u32>`).
#[tokio::test]
async fn real_zephyr_binary_smoke_test_with_in_process_coap_server() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let real_bin = repo_root.join("firmware/zephyr-client/build/zephyr/zephyr.exe");
    if !real_bin.is_file() {
        eprintln!(
            "skipping real_zephyr_binary_smoke_test: {} not built",
            real_bin.display()
        );
        return;
    }

    let (coap_port, coap_packets, coap_handle) = spawn_minimal_coap_server().await;
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("smoke.yaml");

    // Use a 52-char endpoint prefix to exercise B8 (long endpoint name > 48 chars).
    let long_prefix = "real-zephyr-smoke-endpoint-long-name-regression-b8";
    let yaml = format!(
        r#"
server_uri: "coap://127.0.0.1:{coap_port}"
seed: 99
control_addr: 127.0.0.1:0
log_dir: logs
state_dir: state
telemetry_interval_seconds: 1.0
status_interval_seconds: 60.0
native_sim:
  online_count: 1
  queue_count: 0
  endpoint_prefix: "{long_prefix}"
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
"#,
        real_bin.display(),
        real_bin.display()
    );
    fs::write(&cfg_path, yaml).unwrap();

    let cfg = FleetConfig::load(&cfg_path, None).unwrap();
    cfg.validate_binaries().unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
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

    let mut runner =
        FleetRunner::start(cfg, Arc::clone(&backend) as Arc<dyn DeviceBackend>, run_dir)
            .await
            .expect("real zephyr runner start");

    // Wait for registration and at least one telemetry UDP packet at our in-process CoAP server.
    let addr = runner.control_addr().to_string();
    let mut registered = false;
    for _ in 0..50 {
        let status = fetch_status(&addr).await.unwrap();
        if status.endpoints.registered == 1
            && status.telemetry_sent >= 1
            && coap_packets.load(Ordering::Relaxed) >= 2
        {
            registered = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        registered,
        "expected real zephyr.exe with 53-char endpoint name to register and send telemetry (coap_packets={})",
        coap_packets.load(Ordering::Relaxed)
    );

    // B2: Verify `net down` clears `registered` immediately.
    let ep_name = format!("{long_prefix}-01");
    assert!(backend.set_network_down(&ep_name, true).await.unwrap());
    let down_status = fetch_status(&addr).await.unwrap();
    assert_eq!(down_status.endpoints.registered, 0);
    assert_eq!(down_status.endpoints.down, 1);

    runner.stop().await;
    coap_handle.abort();
}
