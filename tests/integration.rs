// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

use fn_fleetsim::backend::native_sim::{NativeSimBackend, NativeSimBackendConfig};
use fn_fleetsim::backend::{DeviceBackend, DeviceMode, DeviceSpec, NetOwner};
use fn_fleetsim::config::FleetConfig;
use fn_fleetsim::control::{
    delete_fault, fetch_faults, fetch_logs, fetch_status, http_get, post_exec, post_fault,
    post_net, post_restart,
};
use fn_fleetsim::events::{EventCategory, EventLog, EventPhase, GroundTruthEvent};
use fn_fleetsim::faults::{FaultEngine, FaultKind, FaultSelector, FaultSpec};
use fn_fleetsim::logs::{LogRotationConfig, StateDirLock};
use fn_fleetsim::proxy::UdpFaultProxy;
use fn_fleetsim::runner::FleetRunner;
use openssl::asn1::Asn1Time;
use openssl::ec::{EcGroup, EcKey};
use openssl::hash::MessageDigest;
use openssl::nid::Nid;
use openssl::pkey::PKey;
use openssl::x509::{X509Builder, X509NameBuilder};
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
fault_err_injected = False

while running:
    if trigger_at is not None and time.monotonic() >= trigger_at:
        if mode == "fota":
            print("\x1b[0;32mFOTA download started uri=http://127.0.0.1:8000/fw.bin\x1b[0m", flush=True)
            print("\x1b[0;32mFOTA download complete uri=http://127.0.0.1:8000/fw.bin bytes=128\x1b[0m", flush=True)
            print("\x1b[0;32mFOTA reboot requested old=1.0.0 new=2.0.0\x1b[0m", flush=True)
            sys.exit(0)
        elif mode == "device_reboot":
            print("Device reboot requested", flush=True)
            sys.exit(0)
        elif mode == "crash_once":
            sys.exit(1)
        elif mode == "fota_rollback_reboot" and boot_count == 2:
            print("\x1b[0;33mFOTA rollback triggered from=2.0.0 to=1.0.0\x1b[0m", flush=True)
            trigger_at = None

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
            elif boot_count == 2 and mode == "fota":
                print("FOTA update applied version=2.0.0 result=1", flush=True)
            elif boot_count == 2 and mode == "fota_rollback_reboot":
                trigger_at = time.monotonic() + 0.35
        elif cmd.startswith("sim telemetry "):
            print("Telemetry send ack", flush=True)
        elif cmd == "sim version":
            resp += "1.0.0\r\n"
        elif cmd == "sim net down":
            print("Registration disconnected", flush=True)
        elif cmd == "sim net up":
            print("Registration update complete", flush=True)
        elif cmd == "bad_cmd":
            resp += "bad_cmd: command not found\r\n"
        elif cmd == "sim fault fota-corrupt":
            print("\x1b[0;33mFOTA fault triggered kind=corrupt\x1b[0m", flush=True)
        elif cmd == "sim fault fota-rollback":
            if mode == "fota_rollback_reboot" and boot_count == 1:
                resp += "uart:~$ "
                try:
                    os.write(master_fd, resp.encode("utf-8"))
                except OSError:
                    pass
                print("\x1b[0;32mFOTA reboot requested old=1.0.0 new=2.0.0\x1b[0m", flush=True)
                sys.exit(0)
            else:
                print("\x1b[0;33mFOTA rollback triggered from=2.0.0 to=1.0.0\x1b[0m", flush=True)
        elif cmd.startswith("sim fault coap-error "):
            if mode == "fault_error_once" and not fault_err_injected:
                fault_err_injected = True
                resp += "sim: command not found\r\n"
            else:
                if mode == "slow_first_endpoint" and state_dir.endswith("-01"):
                    time.sleep(1.5)
                code = cmd.split()[-1]
                print(f"\x1b[0;33mCoAP fault triggered code={{code}}\x1b[0m", flush=True)
        elif cmd == "sim fault clear":
            resp += "faults cleared\r\n"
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

fn generate_ec_cert_and_key() -> (Vec<u8>, Vec<u8>) {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
    let ec_key = EcKey::generate(&group).unwrap();
    let pkey = PKey::from_ec_key(ec_key).unwrap();

    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "test-device").unwrap();
    let name = name.build();

    let mut builder = X509Builder::new().unwrap();
    builder.set_version(2).unwrap();
    builder.set_subject_name(&name).unwrap();
    builder.set_issuer_name(&name).unwrap();
    builder.set_pubkey(&pkey).unwrap();
    let not_before = Asn1Time::days_from_now(0).unwrap();
    let not_after = Asn1Time::days_from_now(30).unwrap();
    builder.set_not_before(&not_before).unwrap();
    builder.set_not_after(&not_after).unwrap();
    builder.sign(&pkey, MessageDigest::sha256()).unwrap();
    let cert = builder.build();

    (
        cert.to_pem().unwrap(),
        pkey.private_key_to_pem_pkcs8().unwrap(),
    )
}

#[tokio::test]
async fn native_sim_fleet_runner_control_api_tcp_unix_and_events_jsonl() {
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
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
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
        fault_engine: None,
        udp_proxy: None,
    }));

    let mut runner = FleetRunner::start(cfg, backend, run_dir.clone(), event_log)
        .await
        .expect("runner start");

    sleep(Duration::from_millis(900)).await;

    // 1. Verify TCP control API is read-only (B31).
    let tcp_addr = runner.control_addr().to_string();
    let status = fetch_status(&tcp_addr).await.expect("GET /status TCP");
    assert_eq!(status.target, "local");
    assert_eq!(status.backend, "native_sim");
    assert_eq!(status.endpoints.total, 3);
    assert_eq!(status.endpoints.alive, 3);
    assert!(status.telemetry_queued >= 1);
    assert!(status.telemetry_acked >= 1);
    assert!(status.endpoint_details[0].last_ack_at.is_some());

    assert!(
        post_restart(&tcp_addr, "test-01").await.is_err(),
        "TCP control_addr must be read-only (B31)"
    );

    let metrics = http_get(&tcp_addr, "/metrics")
        .await
        .expect("GET /metrics TCP");
    assert!(metrics.contains("fn_fleetsim_endpoints_total 3"));
    assert!(metrics.contains("fn_fleetsim_crashes_total 0"));
    assert!(metrics.contains("fn_fleetsim_telemetry_queued_total "));
    assert!(metrics.contains("fn_fleetsim_telemetry_acked_total "));

    // 2. Verify Unix domain socket permissions are 0600 (B31).
    let sock_meta = fs::metadata(runner.control_socket()).unwrap();
    assert_eq!(sock_meta.permissions().mode() & 0o777, 0o600);

    let sock_symlink = log_dir.join("control.sock");
    assert!(sock_symlink.exists());
    let uds_target = format!("unix://{}", sock_symlink.display());
    let uds_status = fetch_status(&uds_target).await.expect("GET /status UDS");
    assert_eq!(uds_status.endpoints.total, 3);

    // 3. Test per-endpoint control endpoints (`logs`, `exec`, `net`, `restart`) over UDS.
    let logs = fetch_logs(&uds_target, "test-01", 50)
        .await
        .expect("GET /endpoints/test-01/logs");
    assert!(logs.lines.iter().any(|l| l.contains("Client initialized")));

    let exec_ok = post_exec(&uds_target, "test-01", "sim version")
        .await
        .expect("POST /endpoints/test-01/exec");
    assert!(exec_ok.ok);
    assert!(exec_ok.output.contains("1.0.0"));

    // B29: unknown command returns ok=false.
    let exec_bad = post_exec(&uds_target, "test-01", "bad_cmd")
        .await
        .expect("POST /endpoints/test-01/exec bad_cmd");
    assert!(!exec_bad.ok);

    // B32: manual `net down` persists across restart.
    let net_down = post_net(&uds_target, "test-02", "down")
        .await
        .expect("POST /endpoints/test-02/net down");
    assert!(net_down.ok);

    // B20: concurrent restarts coalesce into a single supervised restart.
    let _ = post_restart(&uds_target, "test-02").await.unwrap();
    let _ = post_restart(&uds_target, "test-02").await.unwrap();

    let mut restarted = false;
    for _ in 0..40 {
        if let Ok(bc) = fs::read_to_string(state_dir.join("test-02/boot_count.txt")) {
            if bc.trim() == "2" {
                restarted = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(restarted, "expected manual restart to boot #2");
    let post_restart_status = fetch_status(&uds_target).await.unwrap();
    assert_eq!(post_restart_status.crashes, 0);
    assert_eq!(post_restart_status.fota_reboots, 0);
    // B32: test-02 should still be manually down after restart.
    let ep2 = post_restart_status
        .endpoint_details
        .iter()
        .find(|e| e.endpoint == "test-02")
        .unwrap();
    assert!(ep2.net_down);

    let net_up = post_net(&uds_target, "test-02", "up")
        .await
        .expect("POST /endpoints/test-02/net up");
    assert!(net_up.ok);

    runner.stop().await;

    // 4. Verify Ground-Truth `events.jsonl` (B24).
    let events_raw = fs::read_to_string(run_dir.join("events.jsonl")).unwrap();
    let events: Vec<GroundTruthEvent> = events_raw
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid jsonl event"))
        .collect();
    assert!(events.iter().any(|e| {
        e.category == EventCategory::Lifecycle
            && e.detail.get("event").and_then(|v| v.as_str()) == Some("fleet_started")
            && e.detail.get("endpoints").is_some()
    }));
    assert!(events
        .iter()
        .any(|e| e.category == EventCategory::Registration && e.phase == EventPhase::Observed));
    assert!(events
        .iter()
        .any(|e| e.category == EventCategory::Registration && e.phase == EventPhase::Cleared));
    assert!(events.iter().any(|e| e.category == EventCategory::Control));
}

#[tokio::test]
async fn native_sim_fota_reboot_auto_restarts_and_emits_structured_events() {
    let dir = tempdir().unwrap();
    let mock_fota = write_mock_native_sim(dir.path(), "mock_fota.py", "fota");
    let run_dir = dir.path().join("run");
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&run_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    let event_log = EventLog::open(&run_dir, 42).unwrap();
    let backend = NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: mock_fota.clone(),
        queue_binary: mock_fota,
        shell_prefix: "sim".to_string(),
        run_dir: run_dir.clone(),
        state_dir: state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: 1024 * 1024,
            backup_count: 2,
            compress: true,
        },
        event_log,
        fault_engine: None,
        udp_proxy: None,
    });

    let spec = DeviceSpec {
        endpoint: "fota-01".to_string(),
        mode: DeviceMode::U,
        cohort: "default".to_string(),
        tags: BTreeMap::new(),
        model_number: None,
        hw_version: None,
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

    // B24 & B40: Verify structured FOTA events in events.jsonl have no ANSI escape leaks.
    let events_raw = fs::read_to_string(run_dir.join("events.jsonl")).unwrap();
    assert!(
        !events_raw.contains("\\u001b"),
        "ANSI escape leaked into events.jsonl"
    );
    assert!(events_raw.contains("\"download_started\""));
    assert!(events_raw.contains("\"download_complete\""));
    assert!(events_raw.contains("\"reboot_requested\""));
    assert!(events_raw.contains("\"update_applied\""));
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

    let backend_reboot = NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: mock_reboot.clone(),
        queue_binary: mock_reboot,
        shell_prefix: "sim".to_string(),
        run_dir: run_dir.clone(),
        state_dir: state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: 1024 * 1024,
            backup_count: 1,
            compress: true,
        },
        event_log: EventLog::noop(),
        fault_engine: None,
        udp_proxy: None,
    });
    backend_reboot
        .start_device(
            DeviceSpec {
                endpoint: "reboot-01".to_string(),
                mode: DeviceMode::U,
                cohort: "default".to_string(),
                tags: BTreeMap::new(),
                model_number: None,
                hw_version: None,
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

    let backend_crash = NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: mock_crash.clone(),
        queue_binary: mock_crash,
        shell_prefix: "sim".to_string(),
        run_dir,
        state_dir: state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: 1024 * 1024,
            backup_count: 1,
            compress: true,
        },
        event_log: EventLog::noop(),
        fault_engine: None,
        udp_proxy: None,
    });
    backend_crash
        .start_device(
            DeviceSpec {
                endpoint: "crash-01".to_string(),
                mode: DeviceMode::U,
                cohort: "default".to_string(),
                tags: BTreeMap::new(),
                model_number: None,
                hw_version: None,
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

#[test]
fn state_dir_lock_prevents_concurrent_runs() {
    let dir = tempdir().unwrap();
    let _lock1 = StateDirLock::acquire(dir.path()).expect("first lock succeeds");
    assert!(
        StateDirLock::acquire(dir.path()).is_err(),
        "second concurrent lock must fail (B25)"
    );
}

#[test]
fn validates_coaps_certs_pem_expiry_and_key_match() {
    let dir = tempdir().unwrap();
    let certs = dir.path().join("certs");
    let ep_dir = certs.join("dtls-01");
    fs::create_dir_all(&ep_dir).unwrap();

    let yaml = format!(
        r#"
server_uri: coaps://localhost:5684
certs_dir: "{}"
native_sim:
  online_count: 1
  queue_count: 0
  endpoint_prefix: dtls
"#,
        certs.display()
    );
    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();

    // B27: Garbage files must fail validation.
    fs::write(ep_dir.join("ca-root.pem"), "garbage").unwrap();
    fs::write(ep_dir.join("device-chain.pem"), "garbage").unwrap();
    fs::write(ep_dir.join("device.key"), "garbage").unwrap();
    assert!(cfg.validate_certs().is_err());

    // Valid PEM cert + matching key must pass.
    let (cert_pem, key_pem) = generate_ec_cert_and_key();
    fs::write(ep_dir.join("ca-root.pem"), &cert_pem).unwrap();
    fs::write(ep_dir.join("device-chain.pem"), &cert_pem).unwrap();
    fs::write(ep_dir.join("device.key"), &key_pem).unwrap();
    cfg.validate_certs()
        .expect("valid matching PEMs should pass");

    // Mismatched private key must fail.
    let (_other_cert, other_key) = generate_ec_cert_and_key();
    fs::write(ep_dir.join("device.key"), &other_key).unwrap();
    let err = cfg.validate_certs().unwrap_err().to_string();
    assert!(err.contains("does not match"));
}

fn require_real_binaries_in_ci() -> bool {
    std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "0" && v != "false")
        || std::env::var("FN_FLEETSIM_REQUIRE_REAL_BINARIES")
            .is_ok_and(|v| !v.is_empty() && v != "0" && v != "false")
}

#[test]
fn validates_dtls_binary_capability_marker() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let plain_bin = repo_root.join("firmware/zephyr-client/build/zephyr/zephyr.exe");
    let dtls_bin = repo_root.join("firmware/zephyr-client/build-dtls/zephyr/zephyr.exe");
    if !plain_bin.is_file() || !dtls_bin.is_file() {
        if require_real_binaries_in_ci() {
            panic!(
                "missing real Zephyr binaries under CI/FN_FLEETSIM_REQUIRE_REAL_BINARIES: {}, {}",
                plain_bin.display(),
                dtls_bin.display()
            );
        }
        eprintln!("skipping validates_dtls_binary_capability_marker: binaries not built");
        return;
    }

    // B26: Plain binary with coaps:// must be rejected by validate_binaries().
    let bad_yaml = format!(
        r#"
server_uri: coaps://localhost:5684
certs_dir: certs
native_sim:
  online_count: 1
  queue_count: 0
  binary: "{}"
"#,
        plain_bin.display()
    );
    let bad_cfg = FleetConfig::from_yaml_str(&bad_yaml, None).unwrap();
    let err = bad_cfg.validate_binaries().unwrap_err().to_string();
    assert!(err.contains("FN_FLEETSIM_CAP_DTLS=1"));

    // DTLS binary with coaps:// must pass validate_binaries().
    let good_yaml = format!(
        r#"
server_uri: coaps://localhost:5684
certs_dir: certs
native_sim:
  online_count: 1
  queue_count: 0
  binary: "{}"
"#,
        dtls_bin.display()
    );
    let good_cfg = FleetConfig::from_yaml_str(&good_yaml, None).unwrap();
    good_cfg
        .validate_binaries()
        .expect("DTLS binary should advertise FN_FLEETSIM_CAP_DTLS=1");
}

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

            if (code >> 5) != 0 {
                continue;
            }
            let uri_paths = parse_coap_uri_paths(&buf[4 + tkl..n]);
            let resp_type: u8 = if msg_type == 0 { 2 } else { 1 };
            let is_register = uri_paths.len() == 1 && uri_paths[0] == "rd";
            let resp_code: u8 = if is_register { 0x41 } else { 0x44 };

            let mut resp = Vec::with_capacity(16 + tkl);
            resp.push((1 << 6) | (resp_type << 4) | (tkl as u8));
            resp.push(resp_code);
            resp.extend_from_slice(&msg_id);
            resp.extend_from_slice(token);
            if is_register {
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

#[tokio::test]
async fn real_zephyr_binary_smoke_test_with_in_process_coap_server() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let real_u = repo_root.join("firmware/zephyr-client/build/zephyr/zephyr.exe");
    let real_uq = repo_root.join("firmware/zephyr-client/build-queue/zephyr/zephyr.exe");
    if !real_u.is_file() || !real_uq.is_file() {
        if require_real_binaries_in_ci() {
            panic!(
                "missing real Zephyr binaries under CI/FN_FLEETSIM_REQUIRE_REAL_BINARIES: {}, {}",
                real_u.display(),
                real_uq.display()
            );
        }
        eprintln!("skipping real_zephyr_binary_smoke_test: binaries not built");
        return;
    }

    let (coap_port, coap_packets, coap_handle) = spawn_minimal_coap_server().await;
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("smoke.yaml");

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
  queue_count: 1
  endpoint_prefix: "{long_prefix}"
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
  queue_wakeup_seconds: 2.0
"#,
        real_u.display(),
        real_uq.display()
    );
    fs::write(&cfg_path, yaml).unwrap();

    let cfg = FleetConfig::load(&cfg_path, None).unwrap();
    cfg.validate_binaries().unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
    let udp_proxy = Arc::new(
        UdpFaultProxy::for_server_uri(&cfg.server_uri, fault_engine.clone())
            .await
            .unwrap(),
    );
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
        udp_proxy: Some(Arc::clone(&udp_proxy)),
    }));

    let mut runner = FleetRunner::start_with_faults(
        cfg,
        Arc::clone(&backend) as Arc<dyn DeviceBackend>,
        run_dir,
        event_log,
        fault_engine,
        Some(udp_proxy),
    )
    .await
    .expect("real zephyr runner start");

    let addr = runner.control_addr().to_string();
    let uds_target = format!("unix://{}", runner.control_socket().display());
    let mut registered = false;
    for _ in 0..60 {
        let status = fetch_status(&addr).await.unwrap();
        if status.endpoints.registered == 2
            && status.telemetry_acked >= 1
            && status.proxy_packets_forwarded >= 4
            && coap_packets.load(Ordering::Relaxed) >= 3
        {
            registered = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        registered,
        "expected real U + UQ zephyr.exe to register through UDP proxy and get Telemetry send ack (coap_packets={})",
        coap_packets.load(Ordering::Relaxed)
    );

    // Trigger live source_port_change fault via Unix socket and verify proxy_port_rebinds increments.
    let ep_name = format!("{long_prefix}-01");
    let rebind_spec = FaultSpec {
        id: Some("rebind-1".into()),
        kind: FaultKind::SourcePortChange {
            interval_seconds: None,
        },
        selector: FaultSelector {
            endpoints: vec![ep_name.clone()],
            ..Default::default()
        },
        delay_seconds: None,
        duration_seconds: None,
        start_tick: None,
        duration_ticks: None,
        allow_empty: false,
    };
    post_fault(&uds_target, &rebind_spec).await.unwrap();
    let mut rebound = false;
    for _ in 0..30 {
        let st = fetch_status(&addr).await.unwrap();
        if st.proxy_port_rebinds >= 1 {
            rebound = true;
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(
        rebound,
        "expected source_port_change to increment proxy_port_rebinds"
    );
    // B57: One-shot source_port_change must auto-clear once all matched endpoints rebind.
    let mut cleared = false;
    for _ in 0..20 {
        if fetch_faults(&addr).await.unwrap().is_empty() {
            cleared = true;
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(
        cleared,
        "expected one-shot source_port_change to auto-clear (B57)"
    );
    let metrics = http_get(&addr, "/metrics").await.unwrap();
    assert!(metrics.contains("fn_fleetsim_proxy_packets_forwarded_total "));
    assert!(metrics.contains("fn_fleetsim_proxy_port_rebinds_total 1"));

    assert!(backend
        .set_network_down(&ep_name, true, NetOwner::Manual)
        .await
        .unwrap());
    let down_status = fetch_status(&addr).await.unwrap();
    assert_eq!(down_status.endpoints.registered, 1);
    assert_eq!(down_status.endpoints.down, 1);

    assert!(backend
        .set_network_down(&ep_name, false, NetOwner::Manual)
        .await
        .unwrap());
    let mut recovered_reg = false;
    for _ in 0..50 {
        let st = fetch_status(&addr).await.unwrap();
        if st.endpoints.registered == 2 && st.endpoints.down == 0 {
            recovered_reg = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        recovered_reg,
        "expected real zephyr.exe to recover registered=2 after net down -> net up"
    );

    runner.stop().await;
    coap_handle.abort();
}

#[tokio::test]
async fn fault_injection_api_ttl_telemetry_and_events_jsonl() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_u_fault.py", "normal");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    let yaml = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 123
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
telemetry_interval_seconds: 0.2
status_interval_seconds: 60.0
native_sim:
  online_count: 2
  queue_count: 0
  endpoint_prefix: flt
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg.native_sim.resolved_binary(),
        queue_binary: cfg.native_sim.resolved_queue_binary(),
        shell_prefix: cfg.native_sim.shell_prefix.clone(),
        run_dir: run_dir.clone(),
        state_dir: cfg.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg.log_max_bytes,
            backup_count: cfg.log_backup_count,
            compress: cfg.compress_rotated_logs,
        },
        event_log: event_log.clone(),
        fault_engine: None,
        udp_proxy: None,
    }));

    let mut runner = FleetRunner::start(cfg, backend, run_dir.clone(), event_log)
        .await
        .expect("runner start");

    let tcp_addr = runner.control_addr().to_string();
    let uds_target = format!("unix://{}", runner.control_socket().display());

    // 1. TCP allows GET /faults (read-only) but rejects POST /faults.
    assert!(fetch_faults(&tcp_addr).await.unwrap().is_empty());
    let stuck_spec = FaultSpec {
        id: Some("stuck-hot".into()),
        kind: FaultKind::StuckValue {
            path: "3303/0/5700".into(),
            value: Some(99.5),
        },
        selector: FaultSelector {
            endpoints: vec!["flt-01".into()],
            ..Default::default()
        },
        delay_seconds: None,
        duration_seconds: Some(0.5),
        start_tick: None,
        duration_ticks: None,
        allow_empty: false,
    };
    assert!(post_fault(&tcp_addr, &stuck_spec).await.is_err());

    // 2. Inject via Unix socket and verify GET /faults + /status + /metrics.
    let added = post_fault(&uds_target, &stuck_spec).await.unwrap();
    assert!(added.ok);
    assert_eq!(added.id, "stuck-hot");
    assert_eq!(added.matched_endpoints, vec!["flt-01"]);

    let list = fetch_faults(&tcp_addr).await.unwrap();
    assert_eq!(list.len(), 1);
    let st = fetch_status(&tcp_addr).await.unwrap();
    assert_eq!(st.active_faults, 1);
    let metrics = http_get(&tcp_addr, "/metrics").await.unwrap();
    assert!(metrics.contains("fn_fleetsim_faults_active 1"));

    // 3. Inject a second fault and delete it manually via DELETE /faults/{id}.
    let spike_spec = FaultSpec {
        id: Some("manual-rm".into()),
        kind: FaultKind::Spikes {
            path: "3303/0/5700".into(),
            delta: 10.0,
            probability: 1.0,
        },
        selector: FaultSelector {
            endpoints: vec!["flt-02".into()],
            ..Default::default()
        },
        delay_seconds: None,
        duration_seconds: None,
        start_tick: None,
        duration_ticks: None,
        allow_empty: false,
    };
    post_fault(&uds_target, &spike_spec).await.unwrap();
    let del = delete_fault(&uds_target, "manual-rm").await.unwrap();
    assert!(del.ok);
    assert!(delete_fault(&uds_target, "nonexistent").await.is_err());

    // B52: Network fault must be rejected when udp_proxy is disabled on this runner.
    let net_spec = FaultSpec {
        id: Some("no-proxy".into()),
        kind: FaultKind::Blackout {
            direction: fn_fleetsim::faults::TrafficDirection::Both,
        },
        selector: FaultSelector::default(),
        delay_seconds: None,
        duration_seconds: None,
        start_tick: None,
        duration_ticks: None,
        allow_empty: false,
    };
    assert!(post_fault(&uds_target, &net_spec).await.is_err());

    // 4. Wait for telemetry sends and TTL expiry of `stuck-hot`.
    sleep(Duration::from_millis(800)).await;
    assert!(fetch_faults(&tcp_addr).await.unwrap().is_empty());

    runner.stop().await;

    // 5. Verify modified telemetry reading `99.50` was actually sent on flt-01.
    let cmds = fs::read_to_string(state_dir.join("flt-01/commands.log")).unwrap();
    assert!(
        cmds.contains("sim telemetry 99.50 "),
        "expected stuck_value 99.50 in flt-01 commands.log, got:\n{cmds}"
    );

    // 6. Verify Ground-Truth `events.jsonl` recorded planned -> applied -> cleared (manual + expired).
    let events_raw = fs::read_to_string(run_dir.join("events.jsonl")).unwrap();
    let events: Vec<GroundTruthEvent> = events_raw
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(events
        .iter()
        .any(|e| e.category == EventCategory::Fault && e.phase == EventPhase::Planned));
    assert!(events
        .iter()
        .any(|e| e.category == EventCategory::Fault && e.phase == EventPhase::Applied));
    // B39: Verify per-sample `fault` `observed` event was recorded for modified telemetry.
    assert!(events.iter().any(|e| {
        e.category == EventCategory::Fault
            && e.phase == EventPhase::Observed
            && e.detail.get("sent_value").and_then(|v| v.as_f64()) == Some(99.5)
    }));
    assert!(events.iter().any(|e| {
        e.category == EventCategory::Fault
            && e.phase == EventPhase::Cleared
            && e.detail.get("reason").and_then(|v| v.as_str()) == Some("manual")
    }));
    assert!(events.iter().any(|e| {
        e.category == EventCategory::Fault
            && e.phase == EventPhase::Cleared
            && e.detail.get("reason").and_then(|v| v.as_str()) == Some("expired")
    }));
}

#[tokio::test]
async fn firmware_faults_sync_clear_and_log_observed_events() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_fw_fault.py", "normal");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    let yaml = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 77
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
telemetry_interval_seconds: 60.0
status_interval_seconds: 60.0
native_sim:
  online_count: 1
  queue_count: 0
  endpoint_prefix: fwf
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
    let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg.native_sim.resolved_binary(),
        queue_binary: cfg.native_sim.resolved_queue_binary(),
        shell_prefix: cfg.native_sim.shell_prefix.clone(),
        run_dir: run_dir.clone(),
        state_dir: cfg.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg.log_max_bytes,
            backup_count: cfg.log_backup_count,
            compress: cfg.compress_rotated_logs,
        },
        event_log: event_log.clone(),
        fault_engine: Some(fault_engine.clone()),
        udp_proxy: None,
    }));

    let mut runner = FleetRunner::start_with_faults(
        cfg,
        backend,
        run_dir.clone(),
        event_log,
        fault_engine,
        None,
    )
    .await
    .expect("runner start");

    let uds_target = format!("unix://{}", runner.control_socket().display());

    // Add both fota_corrupt and coap_error faults.
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("fw-corrupt".into()),
            kind: FaultKind::FotaCorrupt,
            selector: FaultSelector {
                endpoints: vec!["fwf-01".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("fw-coap503".into()),
            kind: FaultKind::CoapError { code: 503 },
            selector: FaultSelector {
                endpoints: vec!["fwf-01".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();

    sleep(Duration::from_millis(350)).await;

    // Remove one fault -> should send `sim fault clear` and re-apply the remaining fault.
    delete_fault(&uds_target, "fw-corrupt").await.unwrap();
    sleep(Duration::from_millis(250)).await;

    // Remove the second fault -> should send `sim fault clear`.
    delete_fault(&uds_target, "fw-coap503").await.unwrap();
    sleep(Duration::from_millis(250)).await;

    runner.stop().await;

    let cmds = fs::read_to_string(state_dir.join("fwf-01/commands.log")).unwrap();
    assert!(cmds.contains("sim fault fota-corrupt"), "cmds:\n{cmds}");
    assert!(cmds.contains("sim fault coap-error 503"), "cmds:\n{cmds}");
    assert!(cmds.contains("sim fault clear"), "cmds:\n{cmds}");

    let events_raw = fs::read_to_string(run_dir.join("events.jsonl")).unwrap();
    assert!(!events_raw.contains("\\u001b"));
    let events: Vec<GroundTruthEvent> = events_raw
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(events.iter().any(|e| {
        e.category == EventCategory::Fault
            && e.phase == EventPhase::Observed
            && e.detail.get("action").and_then(|v| v.as_str()) == Some("fota_fault_triggered")
            && e.detail.get("fault_id").and_then(|v| v.as_str()) == Some("fw-corrupt")
    }));
    assert!(events.iter().any(|e| {
        e.category == EventCategory::Fault
            && e.phase == EventPhase::Observed
            && e.detail.get("action").and_then(|v| v.as_str()) == Some("coap_error_triggered")
            && e.detail.get("fault_id").and_then(|v| v.as_str()) == Some("fw-coap503")
    }));
}

#[tokio::test]
async fn firmware_faults_incremental_add_skips_clear_b74() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_b74.py", "normal");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    let yaml = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 78
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
telemetry_interval_seconds: 60.0
status_interval_seconds: 60.0
native_sim:
  online_count: 1
  queue_count: 0
  endpoint_prefix: b74
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
    let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg.native_sim.resolved_binary(),
        queue_binary: cfg.native_sim.resolved_queue_binary(),
        shell_prefix: cfg.native_sim.shell_prefix.clone(),
        run_dir: run_dir.clone(),
        state_dir: cfg.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg.log_max_bytes,
            backup_count: cfg.log_backup_count,
            compress: cfg.compress_rotated_logs,
        },
        event_log: event_log.clone(),
        fault_engine: Some(fault_engine.clone()),
        udp_proxy: None,
    }));

    let mut runner =
        FleetRunner::start_with_faults(cfg, backend, run_dir, event_log, fault_engine, None)
            .await
            .expect("runner start");

    let uds_target = format!("unix://{}", runner.control_socket().display());

    // Add fota_stall first and let it sync.
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("zz-stall".into()),
            kind: FaultKind::FotaStall { abort_after_ms: 0 },
            selector: FaultSelector {
                endpoints: vec!["b74-01".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();
    sleep(Duration::from_millis(250)).await;

    // Now add an unrelated coap_error fault (even with an earlier sorted ID "aa-coap").
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("aa-coap".into()),
            kind: FaultKind::CoapError { code: 503 },
            selector: FaultSelector {
                endpoints: vec!["b74-01".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();
    sleep(Duration::from_millis(250)).await;

    runner.stop().await;

    let cmds = fs::read_to_string(state_dir.join("b74-01/commands.log")).unwrap();
    assert!(cmds.contains("sim fault fota-stall 0"), "cmds:\n{cmds}");
    assert!(cmds.contains("sim fault coap-error 503"), "cmds:\n{cmds}");
    assert!(
        !cmds.contains("sim fault clear"),
        "B74: adding an unrelated fault must NOT send `sim fault clear`; cmds:\n{cmds}"
    );
}

#[tokio::test]
async fn firmware_faults_unknown_state_after_error_forces_clear_b75() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_b75.py", "fault_error_once");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    let yaml = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 79
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
telemetry_interval_seconds: 60.0
status_interval_seconds: 60.0
native_sim:
  online_count: 1
  queue_count: 0
  endpoint_prefix: b75
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
    let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg.native_sim.resolved_binary(),
        queue_binary: cfg.native_sim.resolved_queue_binary(),
        shell_prefix: cfg.native_sim.shell_prefix.clone(),
        run_dir: run_dir.clone(),
        state_dir: cfg.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg.log_max_bytes,
            backup_count: cfg.log_backup_count,
            compress: cfg.compress_rotated_logs,
        },
        event_log: event_log.clone(),
        fault_engine: Some(fault_engine.clone()),
        udp_proxy: None,
    }));

    let mut runner =
        FleetRunner::start_with_faults(cfg, backend, run_dir, event_log, fault_engine, None)
            .await
            .expect("runner start");

    let uds_target = format!("unix://{}", runner.control_socket().display());

    // First sync attempt fails with shell error -> applied_fw_faults becomes None (unknown).
    // Short TTL (0.15s) expires right after the failed attempt so desired becomes empty.
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("err-coap".into()),
            kind: FaultKind::CoapError { code: 503 },
            selector: FaultSelector {
                endpoints: vec!["b75-01".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: Some(0.15),
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();

    sleep(Duration::from_millis(500)).await;
    runner.stop().await;

    let cmds = fs::read_to_string(state_dir.join("b75-01/commands.log")).unwrap();
    assert!(cmds.contains("sim fault coap-error 503"), "cmds:\n{cmds}");
    assert!(
        cmds.contains("sim fault clear"),
        "B75: unknown state after shell error must force `sim fault clear` even when desired is empty; cmds:\n{cmds}"
    );
}

#[tokio::test]
async fn firmware_faults_sync_concurrently_without_head_of_line_blocking_b76() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_b76.py", "slow_first_endpoint");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    let yaml = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 80
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
telemetry_interval_seconds: 60.0
status_interval_seconds: 60.0
native_sim:
  online_count: 2
  queue_count: 0
  endpoint_prefix: b76
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
    let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg.native_sim.resolved_binary(),
        queue_binary: cfg.native_sim.resolved_queue_binary(),
        shell_prefix: cfg.native_sim.shell_prefix.clone(),
        run_dir: run_dir.clone(),
        state_dir: cfg.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg.log_max_bytes,
            backup_count: cfg.log_backup_count,
            compress: cfg.compress_rotated_logs,
        },
        event_log: event_log.clone(),
        fault_engine: Some(fault_engine.clone()),
        udp_proxy: None,
    }));

    let mut runner =
        FleetRunner::start_with_faults(cfg, backend, run_dir, event_log, fault_engine, None)
            .await
            .expect("runner start");

    let uds_target = format!("unix://{}", runner.control_socket().display());
    let tcp_target = format!("http://{}", runner.control_addr());

    // Trigger coap_error on both b76-01 (stalls 1.5s) and b76-02 (fast), plus a short TTL fault.
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("coap-both".into()),
            kind: FaultKind::CoapError { code: 503 },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: None,
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("short-ttl".into()),
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(42.0),
            },
            selector: FaultSelector {
                endpoints: vec!["b76-02".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: Some(0.25),
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();

    // Well before b76-01's 1.5s stall completes, b76-02 must already have received its fault
    // AND short-ttl must have expired cleanly.
    sleep(Duration::from_millis(550)).await;

    let cmds_02 = fs::read_to_string(state_dir.join("b76-02/commands.log")).unwrap_or_default();
    assert!(
        cmds_02.contains("sim fault coap-error 503"),
        "B76: b76-02 must not be blocked behind slow b76-01; cmds_02:\n{cmds_02}"
    );
    let active_faults = fetch_faults(&tcp_target).await.unwrap();
    assert!(
        !active_faults.iter().any(|f| f.id == "short-ttl"),
        "B76: short-ttl expiry must not be delayed by slow b76-01"
    );

    runner.stop().await;
}

#[tokio::test]
async fn fota_rollback_preserves_latched_fault_id_across_reboot_b79() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_b79.py", "fota_rollback_reboot");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    let yaml = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 81
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
telemetry_interval_seconds: 60.0
status_interval_seconds: 60.0
native_sim:
  online_count: 1
  queue_count: 0
  endpoint_prefix: b79
  binary: "{}"
  queue_binary: "{}"
  shell_prefix: sim
  stagger_seconds: 0.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
    let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg.native_sim.resolved_binary(),
        queue_binary: cfg.native_sim.resolved_queue_binary(),
        shell_prefix: cfg.native_sim.shell_prefix.clone(),
        run_dir: run_dir.clone(),
        state_dir: cfg.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg.log_max_bytes,
            backup_count: cfg.log_backup_count,
            compress: cfg.compress_rotated_logs,
        },
        event_log: event_log.clone(),
        fault_engine: Some(fault_engine.clone()),
        udp_proxy: None,
    }));

    let mut runner = FleetRunner::start_with_faults(
        cfg,
        backend,
        run_dir.clone(),
        event_log,
        fault_engine,
        None,
    )
    .await
    .expect("runner start");

    let uds_target = format!("unix://{}", runner.control_socket().display());

    // Short TTL (0.25s): fault is active when `FOTA reboot requested` fires on boot 1,
    // then expires BEFORE `FOTA rollback triggered` fires on boot 2 (+0.35s after reboot).
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("rb-latched".into()),
            kind: FaultKind::FotaRollback,
            selector: FaultSelector {
                endpoints: vec!["b79-01".into()],
                ..Default::default()
            },
            delay_seconds: None,
            duration_seconds: Some(0.25),
            start_tick: None,
            duration_ticks: None,
            allow_empty: false,
        },
    )
    .await
    .unwrap();

    sleep(Duration::from_millis(1200)).await;
    runner.stop().await;

    let events_raw = fs::read_to_string(run_dir.join("events.jsonl")).unwrap();
    let events: Vec<GroundTruthEvent> = events_raw
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        events.iter().any(|e| {
            e.category == EventCategory::Fault
                && e.phase == EventPhase::Observed
                && e.detail.get("action").and_then(|v| v.as_str()) == Some("fota_rollback_triggered")
                && e.detail.get("fault_id").and_then(|v| v.as_str()) == Some("rb-latched")
        }),
        "B79: fota_rollback_triggered must preserve latched fault_id across reboot even after TTL expiry; events:\n{events_raw}"
    );
}

#[tokio::test]
async fn parallel_startup_respects_fail_fast_and_midway_shutdown() {
    use fn_fleetsim::control::bind_control_listeners;
    use fn_fleetsim::runner::RunOptions;
    use tokio::sync::watch;

    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_ok.py", "normal");
    let bad_bin = dir.path().join("nonexistent_binary");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    // 1. fail_fast must abort startup when an endpoint fails to start.
    let yaml_fail = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 11
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
native_sim:
  online_count: 1
  queue_count: 1
  endpoint_prefix: ff
  binary: "{}"
  queue_binary: "{}"
  startup_concurrency: 2
  stagger_seconds: 0.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        bad_bin.display(),
    );
    let cfg_fail = FleetConfig::from_yaml_str(&yaml_fail, None).unwrap();
    let run_dir_fail = FleetRunner::prepare_run_dir(&cfg_fail).unwrap();
    let event_log_fail = EventLog::open(&run_dir_fail, cfg_fail.seed).unwrap();
    let fault_engine_fail = FaultEngine::new(cfg_fail.seed, event_log_fail.clone());
    let backend_fail = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg_fail.native_sim.resolved_binary(),
        queue_binary: cfg_fail.native_sim.resolved_queue_binary(),
        shell_prefix: cfg_fail.native_sim.shell_prefix.clone(),
        run_dir: run_dir_fail.clone(),
        state_dir: cfg_fail.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg_fail.log_max_bytes,
            backup_count: cfg_fail.log_backup_count,
            compress: cfg_fail.compress_rotated_logs,
        },
        event_log: event_log_fail.clone(),
        fault_engine: Some(fault_engine_fail.clone()),
        udp_proxy: None,
    }));
    let bound_fail = bind_control_listeners(cfg_fail.control_addr, dir.path().join("ff.sock"))
        .await
        .unwrap();
    let (shutdown_tx_fail, _) = watch::channel(false);
    let start_res = FleetRunner::start_with_bound(
        cfg_fail,
        backend_fail,
        run_dir_fail,
        event_log_fail,
        fault_engine_fail,
        None,
        bound_fail,
        RunOptions {
            fail_fast: true,
            duration: None,
        },
        shutdown_tx_fail,
    )
    .await;
    assert!(
        start_res.is_err(),
        "fail_fast must return Err when a device fails to start"
    );

    // 2. Shutdown midway through a rate-limited startup must cancel remaining launches cleanly.
    let yaml_cancel = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 12
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
native_sim:
  online_count: 6
  queue_count: 0
  endpoint_prefix: cancel
  binary: "{}"
  queue_binary: "{}"
  startup_concurrency: 2
  startup_rate_per_second: 2.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );
    let cfg_cancel = FleetConfig::from_yaml_str(&yaml_cancel, None).unwrap();
    let run_dir_cancel = FleetRunner::prepare_run_dir(&cfg_cancel).unwrap();
    let event_log_cancel = EventLog::open(&run_dir_cancel, cfg_cancel.seed).unwrap();
    let fault_engine_cancel = FaultEngine::new(cfg_cancel.seed, event_log_cancel.clone());
    let backend_cancel = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg_cancel.native_sim.resolved_binary(),
        queue_binary: cfg_cancel.native_sim.resolved_queue_binary(),
        shell_prefix: cfg_cancel.native_sim.shell_prefix.clone(),
        run_dir: run_dir_cancel.clone(),
        state_dir: cfg_cancel.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg_cancel.log_max_bytes,
            backup_count: cfg_cancel.log_backup_count,
            compress: cfg_cancel.compress_rotated_logs,
        },
        event_log: event_log_cancel.clone(),
        fault_engine: Some(fault_engine_cancel.clone()),
        udp_proxy: None,
    }));
    let bound_cancel =
        bind_control_listeners(cfg_cancel.control_addr, dir.path().join("cancel.sock"))
            .await
            .unwrap();
    let (shutdown_tx_cancel, _) = watch::channel(false);
    let cancel_trigger = shutdown_tx_cancel.clone();
    tokio::spawn(async move {
        sleep(Duration::from_millis(250)).await;
        let _ = cancel_trigger.send(true);
    });
    let mut runner_cancel = FleetRunner::start_with_bound(
        cfg_cancel,
        backend_cancel,
        run_dir_cancel,
        event_log_cancel,
        fault_engine_cancel,
        None,
        bound_cancel,
        RunOptions::default(),
        shutdown_tx_cancel,
    )
    .await
    .expect("cancelled startup returns Ok");
    let snap = runner_cancel.status().await;
    assert!(
        snap.endpoints.alive < 6,
        "midway shutdown must stop launching remaining endpoints (alive={})",
        snap.endpoints.alive
    );
    runner_cancel.stop().await;
}

#[tokio::test]
async fn tick_scheduled_fault_uses_fixed_fleet_clock_in_mixed_u_uq_fleet() {
    let dir = tempdir().unwrap();
    let mock_u = write_mock_native_sim(dir.path(), "mock_u.py", "normal");
    let log_dir = dir.path().join("logs");
    let state_dir = dir.path().join("state");

    // Mixed U + UQ fleet with 0.25s telemetry cadence and 2.0s wakeup cadence.
    let yaml = format!(
        r#"
server_uri: coap://127.0.0.1:5683
seed: 21
control_addr: 127.0.0.1:0
log_dir: "{}"
state_dir: "{}"
telemetry_interval_seconds: 0.25
status_interval_seconds: 60.0
native_sim:
  online_count: 1
  queue_count: 1
  endpoint_prefix: mix
  binary: "{}"
  queue_binary: "{}"
  stagger_seconds: 0.0
  queue_wakeup_seconds: 2.0
"#,
        log_dir.display(),
        state_dir.display(),
        mock_u.display(),
        mock_u.display(),
    );

    let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
    let run_dir = FleetRunner::prepare_run_dir(&cfg).unwrap();
    let event_log = EventLog::open(&run_dir, cfg.seed).unwrap();
    let fault_engine = FaultEngine::new(cfg.seed, event_log.clone());
    let backend = Arc::new(NativeSimBackend::new(NativeSimBackendConfig {
        online_binary: cfg.native_sim.resolved_binary(),
        queue_binary: cfg.native_sim.resolved_queue_binary(),
        shell_prefix: cfg.native_sim.shell_prefix.clone(),
        run_dir: run_dir.clone(),
        state_dir: cfg.state_dir.clone(),
        certs_dir: None,
        tls_server_name: None,
        log_rotation: LogRotationConfig {
            max_bytes: cfg.log_max_bytes,
            backup_count: cfg.log_backup_count,
            compress: cfg.compress_rotated_logs,
        },
        event_log: event_log.clone(),
        fault_engine: Some(fault_engine.clone()),
        udp_proxy: None,
    }));

    let mut runner =
        FleetRunner::start_with_faults(cfg, backend, run_dir, event_log, fault_engine, None)
            .await
            .expect("runner start");

    let uds_target = format!("unix://{}", runner.control_socket().display());
    let tcp_target = format!("http://{}", runner.control_addr());

    // Schedule a fault for ticks 2..4 (0.5s..1.0s on the single 0.25s fleet clock).
    post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("mix-tick".into()),
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(42.0),
            },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: None,
            start_tick: Some(2),
            duration_ticks: Some(2),
            allow_empty: false,
        },
    )
    .await
    .unwrap();

    // Fault summary must expose start_tick and expires_at_tick.
    let listed = fetch_faults(&tcp_target).await.unwrap();
    let f = listed.iter().find(|f| f.id == "mix-tick").unwrap();
    assert_eq!(f.start_tick, Some(2));
    assert_eq!(f.expires_at_tick, Some(4));

    // Wait past tick 4 (~1.3s): fault must have expired cleanly, and past start_tick must be rejected.
    sleep(Duration::from_millis(1300)).await;
    let listed_after = fetch_faults(&tcp_target).await.unwrap();
    assert!(
        !listed_after.iter().any(|f| f.id == "mix-tick"),
        "mix-tick should have expired on fleet tick 4"
    );

    let past_res = post_fault(
        &uds_target,
        &FaultSpec {
            id: Some("past-tick".into()),
            kind: FaultKind::StuckValue {
                path: "3303/0/5700".into(),
                value: Some(10.0),
            },
            selector: FaultSelector::default(),
            delay_seconds: None,
            duration_seconds: None,
            start_tick: Some(0),
            duration_ticks: Some(1),
            allow_empty: false,
        },
    )
    .await;
    assert!(past_res.is_err(), "past start_tick must be rejected");

    runner.stop().await;
}
