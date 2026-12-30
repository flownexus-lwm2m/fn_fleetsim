# fn_fleetsim

`fn_fleetsim` is a standalone, vendor-neutral Lightweight M2M (LwM2M) fleet
simulator written in Rust. It runs real Zephyr `native_sim` clients against any
standard LwM2M server over CoAP or DTLS 1.2 (X.509 + Connection ID), with
deterministic telemetry, virtual-slot Firmware Over-the-Air (FOTA), and live
fault injection without containers or Renode.

![fn_fleetsim architecture](doc/source/diagrams/architecture.svg)

## Why simulate a fleet

Single-device tests and mocks hide failure modes that only appear at fleet
scale. Running hundreds of real Zephyr LwM2M stacks against a server such as
FlowNexus validates ingest throughput, backpressure, DTLS session handling,
Queue Mode (`UQ`) pacing, and FOTA state machines before production hardware is
at risk. Every run writes a deterministic `events.jsonl` ground-truth log so
load benchmarks, regressions, and diagnostic tooling can be verified
automatically.

## What you can test

- **Load and ingest scaling:** Ramp 10 to 1,000+ endpoints (`U` and `UQ`) on a
  single host (~0.4 MiB PSS per client) to measure server CPU, RAM, database
  throughput, and UI/API latency under sustained load or registration storms.
- **DTLS 1.2, X.509, and NAT rebinding:** Provision local 1-tier or 2-tier ECDSA
  P-256 certificates (`fn_fleetsim certs`), enforce strict TLS verification, and
  inject `source_port_change` events to verify Connection ID (CID) continuity
  without re-handshakes.
- **End-to-end FOTA and failure paths:** Exercise real HTTP/HTTPS (mTLS)
  firmware downloads, virtual-slot reboots, and `fota_stall`, `fota_corrupt`,
  and two-reboot `fota_rollback` faults across mixed `U` and `UQ` cohorts.
- **Network and CoAP chaos:** Inject per-endpoint `packet_loss`, `latency`,
  `blackout`, and `coap_error` (`500`/`501`/`503`) through the payload-agnostic
  UDP fault proxy without restarting the fleet.
- **Telemetry and device faults:** Trigger tick-deterministic `sensor_drift`,
  `stuck_value`, `spikes`, `missed_wakeup`, and `crash_loop` faults via YAML
  recipes or the live Unix-socket control API.
- **Long-running soak tests:** Run multi-hour fleets with gzip-rotated per-device
  logs, disk retention limits, and staggered FOTA waves to catch memory, file
  descriptor, or state leaks.
- **Automated diagnostics benchmarks:** Pair reproducible scenarios under
  `examples/scenarios/` with `events.jsonl` to score alerting, observability, or
  AI-agent root-cause analysis against known ground truth.

## Quickstart

Requires Rust (`cargo`) and a Zephyr SDK / `west` environment for building the
`native_sim` client binaries. Run `cargo run -- doctor` to verify prerequisites.

```console
$ cargo build --release
$ make build-firmware
$ target/release/fn_fleetsim validate --config examples/demo.yaml --target local
$ target/release/fn_fleetsim run --config examples/demo.yaml --target local
$ target/release/fn_fleetsim wait --registered all --timeout 60s
$ target/release/fn_fleetsim status --endpoints --watch
```

See [examples/demo.yaml](examples/demo.yaml), [examples/dtls.yaml](examples/dtls.yaml),
and [examples/scenarios/](examples/scenarios/) for sample configurations.

## Documentation

Build the Sphinx documentation locally (including interactive `mgram` diagrams):

```console
$ make docs
```

Run `make help` for build, firmware, compliance, and test targets.

## License

Apache-2.0. See [LICENSE](LICENSE).
