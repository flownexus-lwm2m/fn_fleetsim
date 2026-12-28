.. SPDX-License-Identifier: Apache-2.0

Architecture
============

``fn_fleetsim`` separates fleet orchestration from endpoint execution through
the ``DeviceBackend`` trait. A single YAML configuration drives staggered
startup, telemetry, queue-mode wakeups, network churn, and observability
across backends.

.. mgram:: diagrams/architecture.mgram
   :caption: Component structure of fn_fleetsim

DeviceBackend Trait
-------------------

The ``DeviceBackend`` trait defines the lifecycle and control operations for a
simulated Lightweight M2M (LwM2M) endpoint: spawning, registration, network
disconnect and reconnect, generalized ``(path, value)`` telemetry updates,
queue-mode wakeups, endpoint restart, shell command execution, log reading,
and graceful teardown.

- **NativeSimBackend (Milestone 1–2):** Supervises real Zephyr ``native_sim``
  OS processes over plain CoAP or DTLS 1.2 (X.509 + Connection ID). Each
  process runs the full Zephyr LwM2M stack and exposes its shell over a wide
  (512-column) PTY.
- **LightweightBackend (planned, Milestone 3):** Runs in-process async Rust
  CoAP/LwM2M endpoints targeting 20,000+ concurrent devices.

NativeSimBackend Process Supervision
------------------------------------

For each configured endpoint, ``NativeSimBackend`` spawns a ``native_sim``
process with:

- A persistent per-endpoint state directory in ``FN_FLEETSIM_STATE_DIR``
  (``<state_dir>/<endpoint>``).
- When using ``coaps://``, a per-endpoint X.509 credential directory in
  ``FN_FLEETSIM_CERT_DIR`` (``<certs_dir>/<endpoint>``) containing
  ``ca-root.pem``, ``device-chain.pem``, and ``device.key``. On boot, the
  DTLS client sets Security Object ``0/0/2 = 2`` (X.509) and exits with code
  ``1`` if any credential file is missing or unreadable. When
  ``tls_server_name`` is configured, it is passed in
  ``FN_FLEETSIM_TLS_SERVER_NAME`` to set ``ZSOCK_TLS_HOSTNAME`` with full
  peer verification even when connecting to a numeric IP address.
- A deterministic per-endpoint ``--seed=<u32>`` argument derived from the
  global ``seed`` and endpoint index.
- ``PR_SET_PDEATHSIG(SIGTERM)`` so child processes terminate if the simulator
  exits unexpectedly.

For plain ``coap://`` targets, the simulator resolves the target hostname to
an IPv4 address because the NoSec Zephyr client does not run a DNS resolver.
For ``coaps://`` targets, the simulator preserves the hostname for DNS and
TLS hostname verification (and rejects raw IP literals unless
``tls_server_name`` is set). When ``udp_proxy`` is enabled (default
``true``), each endpoint routes UDP traffic through a dedicated local
``UdpFaultProxy`` listener (``127.0.0.1:0``) and upstream UDP socket so live
network faults apply without restarting processes; for ``coaps://``, the
proxy automatically propagates ``FN_FLEETSIM_TLS_SERVER_NAME`` so strict peer
verification stays active. Signal handlers (``SIGINT`` and ``SIGTERM``) are
installed before launching endpoints so startup cancels cleanly without
orphaned children.

One supervisor task per endpoint owns all spawns, manual restarts, and crash
recovery so concurrent restarts coalesce instead of spawning duplicate
processes. Unexpected process exits and failed restarts increment ``crashes``
and trigger automatic restarts with bounded exponential backoff (1 s to 30 s,
up to 5 consecutive crashes, reset after 60 s of uptime). Intentional restarts
from ``FOTA reboot requested`` and ``Device reboot requested`` (LwM2M
``3/0/4``) restart the process cleanly without incrementing ``crashes``.
Manual ``net down`` state is tracked separately from churn ownership, so churn
never overwrites manual disconnects and manual ``net down`` is re-applied
after a restart.

Shell Contract and Objects
~~~~~~~~~~~~~~~~~~~~~~~~~~

``NativeSimBackend`` drives each Zephyr client over its PTY shell and decodes
process output lossily as UTF-8. The command prefix is configurable via
``native_sim.shell_prefix`` (default ``sim``).

The client exposes LwM2M objects Security (``0/0/*``), Server (``1/0/*``),
Device (``3/0/*``, including a per-endpoint FNV-1a serial ``SN-<16 hex>`` in
``3/0/2`` and reboot execute ``3/0/4``), Connectivity Monitoring (``4/0/*``),
Firmware Update (``5/0/*``), Temperature (``3303/0/5700``), and Humidity
(``3304/0/5700``).

.. list-table::
   :header-rows: 1
   :widths: 44 56

   * - Signal or Command
     - Behavior
   * - ``Client initialized`` (output)
     - Signals that the ``native_sim`` process has booted and accepts shell
       commands.
   * - ``Registration complete`` / ``Registration update complete`` (output)
     - Sets ``registered = true`` and updates ``last_ack_at`` (RFC 3339 UTC).
   * - ``Registration failed`` / ``Registration disconnected`` /
       ``Registration deregistered`` / ``Network error`` (output)
     - Clears ``registered = false`` and emits a ``registration`` ``cleared``
       event. Because LwM2M runs over UDP, server outages are detected after
       the next registration update or lifetime timeout unless triggered by a
       local ``net down`` or network error; inspect ``last_ack_at`` for
       recency.
   * - ``Telemetry send ack`` / ``Telemetry send rejected`` /
       ``Telemetry send timeout`` (output)
     - Updates ``telemetry_acked`` (and ``last_ack_at``),
       ``telemetry_rejected``, or ``telemetry_timed_out``.
   * - ``FOTA download started|failed|complete`` / ``FOTA reboot requested`` /
       ``FOTA update applied`` (output)
     - Recorded as structured ``fota`` events in ``events.jsonl``; ``FOTA
       reboot requested`` restarts the process with the same
       ``FN_FLEETSIM_STATE_DIR`` and increments ``fota_reboots`` (see
       :doc:`fota`).
   * - ``Device reboot requested`` (output)
     - Emitted after LwM2M ``3/0/4`` Reboot execute flushes its CoAP ``2.04``
       ACK; restarts the process with the same ``FN_FLEETSIM_STATE_DIR``
       without incrementing ``crashes`` or ``fota_reboots``.
   * - ``<prefix> start [endpoint [uri [rng_skip]]]``
     - Starts the LwM2M client with the assigned endpoint name, IPv4 server
       URI, and optional RNG offset, and sets ``3/0/2`` from the endpoint name.
   * - ``<prefix> telemetry <temp> <humidity>``
     - Atomically writes ``3303/0/5700`` and ``3304/0/5700`` and sends both in
       a single shell round trip (falls back to ``lwm2m write`` + ``lwm2m
       send`` if unsupported).
   * - ``<prefix> net down`` / ``<prefix> net up``
     - Simulates a network outage and recovery during churn cycles (``net
       down`` clears ``registered = false``).
   * - ``<prefix> version``
     - Prints the active simulated firmware version (``3/0/3``).
   * - ``<prefix> fota state <0-3>`` / ``result <0-9>`` / ``report <0-3> <0-9>``
     - Sets and sends Object 5 state (``5/0/3``) and update result
       (``5/0/5``) resources (see :doc:`fota`).
   * - ``lwm2m update``
     - Triggers a registration update for queue-mode (``UQ``) wakeups.

Fleet Loops and Scheduling
--------------------------

A single Pseudo-Random Number Generator (PRNG) ``seed`` fixes per-endpoint
``--seed`` values, sine-wave telemetry phase offsets, and fault randomness.
Each endpoint drives sine telemetry from an integer ``tick`` counter
(``sim_time = tick * telemetry_interval_seconds``) rather than wall-clock
elapsed time so identical seeds produce identical readings (see
:doc:`faults`).

- **Staggered startup:** Endpoints launch over ``stagger_seconds``. By
  default, a failed endpoint start is logged and marked dead while remaining
  endpoints continue; pass ``--fail-fast`` to abort immediately.
- **Per-endpoint telemetry and wakeups:** Each endpoint runs its own scheduled
  task bounded by a shared concurrency semaphore (64) so a slow shell never
  stalls other endpoints. Online endpoints skip periodic telemetry sends while
  unregistered and report every ``telemetry_interval_seconds`` (``0``
  disables); ``UQ`` endpoints send ``lwm2m update`` every
  ``queue_wakeup_seconds``.
- **Observability and ground truth:** The ``axum`` control server exposes
  status, metrics, and per-endpoint control over both TCP and a Unix domain
  socket, while the runner appends structured lifecycle, registration, FOTA,
  crash, churn, and control events to ``<run_dir>/events.jsonl`` (see
  :doc:`configuration`).
- **Rotating churn:** When ``native_sim.churn.enabled`` is ``true``, a
  rotating subset of ``count`` endpoints toggles ``net down`` for
  ``down_seconds`` every ``interval_seconds``.
- **Shutdown:** On ``SIGINT``, ``SIGTERM``, or ``--duration`` expiry, the
  runner stops all child processes first, then joins background tasks and
  flushes per-endpoint log files.
