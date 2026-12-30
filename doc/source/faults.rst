.. SPDX-License-Identifier: Apache-2.0

Fault Injection
===============

``fn_fleetsim`` injects deterministic runner-layer, network-layer, and
firmware-layer faults into a live fleet through the CLI, the Unix control
socket, or declarative YAML recipes. Every fault transitions through
``planned``, ``applied``, ``observed``, and ``cleared`` phases in
``<run_dir>/events.jsonl`` as ground truth.

.. mgram:: diagrams/fault_lifecycle.mgram
   :caption: Fault lifecycle phases recorded in events.jsonl across runner, UDP proxy, and firmware fault layers

Tick-Based Determinism
----------------------

Each endpoint advances an integer ``tick`` counter rather than using
wall-clock elapsed time. Online (``U``) endpoints compute
``sim_time = tick * telemetry_interval_seconds`` plus the endpoint's seeded
phase offset, while queue-mode (``UQ``) endpoints use
``sim_time = tick * queue_wakeup_seconds``. Identical seeds therefore produce
identical sensor readings regardless of wall-clock scheduling jitter.

Probabilistic fault behaviors draw from a portable deterministic Pseudo-Random
Number Generator (PRNG) built on FNV-1a 64-bit hashing and ``ChaCha8Rng``:
runner faults (``spikes``, ``missed_wakeup``, and ``selector.percent``) seed
from ``(seed, fault_id, endpoint, tick)``, while network faults
(``packet_loss`` and ``latency`` jitter) seed from
``(seed, fault_id, endpoint, packet_seq)``.

When multiple faults target the same sensor path, they apply in deterministic
alphabetical order of their fault ID.

UDP Fault Proxy
---------------

By default (``udp_proxy: true``), ``fn_fleetsim`` places a payload-agnostic
per-endpoint UDP proxy between each ``native_sim`` client and the LwM2M
server. Each endpoint gets a dedicated local listener (``127.0.0.1:0``) and a
dedicated upstream UDP socket, so live network faults work at any time
without restarting endpoints and without inspecting packet payloads.

- **Scope (UDP only):** ``blackout``, ``packet_loss``, and ``latency`` affect
  LwM2M traffic over UDP only. HTTP and HTTPS Firmware Over-the-Air (FOTA)
  downloads bypass the UDP proxy; use ``fota_stall``, ``fota_corrupt``, or
  ``fota_rollback`` for FOTA download and update faults. Network faults are
  rejected when ``udp_proxy`` is ``false``.
- **Plain CoAP and DTLS 1.2 + CID:** Because forwarding is payload-agnostic,
  network faults work identically for ``coap://`` and ``coaps://`` (including
  NAT rebinding tests via ``source_port_change`` with DTLS Connection ID).
- **Strict DTLS hostname verification:** When ``udp_proxy`` is ``true`` with
  ``coaps://``, each client connects to ``coaps://127.0.0.1:<local_port>``
  while ``fn_fleetsim`` automatically sets ``FN_FLEETSIM_TLS_SERVER_NAME`` to
  ``tls_server_name`` (or the original ``server_uri`` hostname if unset).

Fault Catalog
-------------

.. list-table::
   :header-rows: 1
   :widths: 20 34 46

   * - Type (YAML / CLI)
     - Parameters
     - Behavior
   * - ``sensor_drift`` / ``sensor-drift``
     - ``path`` (default ``3303/0/5700``), ``rate_per_tick`` (float),
       ``max_offset`` (optional float)
     - Adds a cumulative per-tick offset to the target resource reading,
       clamped to ``max_offset`` if set.
   * - ``stuck_value`` / ``stuck-value``
     - ``path`` (default ``3303/0/5700``), ``value`` (optional float)
     - Holds the target resource at ``value``; if ``value`` is omitted,
       latches the endpoint's current reading when the fault activates.
   * - ``spikes`` / ``spikes``
     - ``path`` (default ``3303/0/5700``), ``delta`` (float), ``probability``
       (default ``0.25``)
     - Adds ``delta`` to the target resource on ticks selected by the seeded
       PRNG.
   * - ``missed_wakeup`` / ``missed-wakeup``
     - ``probability`` (default ``1.0``)
     - Deterministically skips queue-mode (``UQ``) ``lwm2m update`` wakeups.
   * - ``crash_loop`` / ``crash-loop``
     - ``interval_seconds`` (float; CLI ``--interval <DUR>``)
     - Periodically terminates the endpoint's ``native_sim`` process without
       exhausting the 5-crash restart limit.
   * - ``packet_loss`` / ``packet-loss``
     - ``probability`` (``0.0``–``1.0``), ``direction`` (``both`` |
       ``uplink`` | ``downlink``, default ``both``)
     - Drops UDP datagrams deterministically in the proxy using
       ``(seed, fault_id, endpoint, packet_seq)``.
   * - ``latency`` / ``latency``
     - ``delay_ms`` (``0``–``300000``), ``jitter_ms`` (``0``–``300000``,
       default ``0``), ``direction`` (default ``both``)
     - Delays UDP datagrams by ``delay_ms`` plus deterministic jitter in
       ``[-jitter_ms, +jitter_ms]`` (clamped to ``>= 0``).
   * - ``blackout`` / ``blackout``
     - ``direction`` (``both`` | ``uplink`` | ``downlink``, default ``both``)
     - Drops 100% of UDP datagrams in the selected direction while active.
   * - ``source_port_change`` / ``source-port-change``
     - ``interval_seconds`` (optional float; CLI ``--interval <DUR>``)
     - Rebinds the endpoint's upstream UDP socket to a fresh ephemeral port
       immediately on activation, and periodically every ``interval_seconds``
       if set, to test DTLS CID and NAT rebinding. When ``interval_seconds``
       is omitted (one-shot), the fault auto-clears with
       ``reason: "completed"`` once all matched endpoints have rebound.
   * - ``fota_stall`` / ``fota-stall``
     - ``abort_after_ms`` (``0``–``3600000``, default ``0``; CLI
       ``--abort-after-ms``)
     - Stalls a FOTA HTTP(S) download mid-transfer after headers arrive. ``0``
       stalls indefinitely until ``5/0/1`` or the fault is cleared; ``> 0``
       aborts after ``abort_after_ms`` ms with ``5/0/5 = 4``
       (``RESULT_CONNECTION_LOST``).
   * - ``fota_corrupt`` / ``fota-corrupt``
     - None
     - Fails post-download FOTA integrity verification with ``5/0/3 = 0``
       (Idle) and ``5/0/5 = 5`` (``RESULT_INTEGRITY_FAILED``).
   * - ``fota_rollback`` / ``fota-rollback``
     - None
     - Performs a two-reboot rollback: boots into the new firmware version,
       waits about 2 s after ``Registration complete``, reverts to the
       previous version, and reports ``3/0/3`` = previous version with
       ``5/0/5 = 8`` (``RESULT_UPDATE_FAILED``) after the second reboot.
   * - ``coap_error`` / ``coap-error``
     - ``code`` (``500``, ``501``, or ``503``; CLI ``--code``)
     - Rejects LwM2M writes to ``3/0/14`` and ``5/0/1`` and executes of
       ``3/0/4``. A rejected write does not change the stored value or start a
       download, but Zephyr still notifies observers of the resource. ``501``
       returns CoAP ``5.01``; ``500`` and ``503`` return ``5.00``, because
       Zephyr has no mapping to ``5.03``. An execute of ``5/0/2`` returns
       ``2.04``, but the update fails (``5/0/5 = 8``).
       Writes to ``5/0/0`` and executes of ``3/0/5`` are not intercepted. The
       sensor values ``3303/0/5700`` and ``3304/0/5700`` are read-only, so
       writes to them always return ``4.05``.

Firmware Fault Reconciliation
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``NativeSimBackend`` reconciles each live endpoint's active firmware faults
concurrently via ``<prefix> fault ...`` shell commands whenever a fault
activates, an endpoint joins or leaves a dynamic ``fw_versions`` selector, an
endpoint restarts, or a fault clears:

- **Incremental add:** When a new firmware fault is added and all previously
  applied faults remain unchanged, the backend sends only the new
  ``<prefix> fault ...`` command (no ``fault clear``).
- **Clear and reapply:** When a fault is removed or modified, or when the
  applied state is unknown after a shell error or timeout, the backend sends
  ``<prefix> fault clear`` and re-applies all remaining active firmware
  faults.
- **Overlapping precedence and rollback attribution:** When multiple active
  firmware faults of the same type target one endpoint, the last fault in
  sorted fault-ID order wins for both execution and ``events.jsonl``
  ``fault_id`` attribution. For ``fota_rollback``, the active ``fault_id`` is
  latched across the first reboot so ``fota_rollback_triggered`` preserves
  attribution even if the fault TTL expired or ``fw_versions`` no longer
  matches.

Validation Rules
~~~~~~~~~~~~~~~~

Unknown or misspelled fields in YAML configs, recipe files, and ``POST
/faults`` JSON are rejected. Sensor ``path`` must match a supported telemetry
resource (``3303/0/5700`` or ``3304/0/5700``, with no leading slash). All
durations (``duration_seconds``, ``delay_seconds``, ``interval_seconds``) are
bounded to ``0.0``–``31,536,000.0`` s (365 days), ``delay_ms`` and
``jitter_ms`` are bounded to ``0``–``300,000`` ms, ``abort_after_ms`` is
bounded to ``0``–``3,600,000`` ms, and ``coap_error.code`` must be ``500``,
``501``, or ``503``. Duplicate fault IDs are rejected during ``validate``.

Selectors, Delay, and TTL
-------------------------

Every fault accepts combinable selector filters:

- ``cohorts`` (CLI ``--cohort <NAME>``): Match endpoints in the named cohorts.
- ``tags`` (CLI ``--tag <K=V>``): Match endpoints carrying the key-value tag.
- ``fw_versions`` (CLI ``--fw-version <VER>``): Match endpoints reporting the
  given firmware version. Active faults with ``fw_versions`` re-evaluate
  dynamically when an endpoint's firmware version changes (for example, after
  a FOTA reboot), emitting ``applied`` (``joined``) and ``cleared`` (``left``,
  ``reason: "selector_mismatch"``) events.
- ``modes`` (CLI ``--mode u|uq``): Match online (``U``) or queue-mode (``UQ``)
  endpoints.
- ``endpoints`` (CLI ``--endpoint <NAME>``): Match explicit endpoint names.
- ``percent`` (CLI ``--percent <0..=100>``): Deterministically select a
  percentage of matching endpoints using the fleet ``seed``.

Selectors that match zero endpoints are rejected (HTTP ``400`` / non-zero CLI
exit) unless ``allow_empty: true`` (CLI ``--allow-empty``) or ``fw_versions``
is non-empty.

Optional ``delay_seconds`` (CLI ``--delay <DUR>``) defers activation after
submission (configured fleet faults start their clock after fleet launch
completes). Optional ``duration_seconds`` (CLI ``--duration <DUR>``) sets a
time-to-live (TTL) after which the fault expires and clears automatically.
Alternatively, ``start_tick`` (CLI ``--start-tick <N>``) and
``duration_ticks`` (CLI ``--duration-ticks <N>``, ``>= 1``) schedule activation
and expiry against the fixed-rate fleet tick clock (cadence equals
``telemetry_interval_seconds``, or ``native_sim.queue_wakeup_seconds`` when
telemetry is disabled; configs with neither enabled reject tick-scheduled
faults). ``start_tick`` is mutually exclusive with ``delay_seconds`` and cannot
be in the past; ``duration_ticks`` is mutually exclusive with
``duration_seconds``.

CLI Subcommands
---------------

Mutating ``fault`` commands default ``--control`` to ``logs/control.sock``
and exit non-zero on failure; ``fault list`` defaults ``--control`` to
``127.0.0.1:9100``.

.. list-table::
   :header-rows: 1
   :widths: 52 48

   * - Command
     - Description
   * - ``fn_fleetsim fault add <KIND> [kind-opts] [--id <ID>] [--cohort <NAME>...] [--tag <K=V>...] [--fw-version <VER>...] [--mode u|uq...] [--endpoint <NAME>...] [--percent <N>] [--allow-empty] [--delay <DUR> | --start-tick <N>] [--duration <DUR> | --duration-ticks <N>] [--control <SOCK>]``
     - Adds a live, delayed, or tick-scheduled fault via ``POST /faults``.
   * - ``fn_fleetsim fault list [--control <ADDR_OR_SOCK>] [--json]``
     - Lists active and scheduled faults via ``GET /faults``.
   * - ``fn_fleetsim fault rm <ID> [--control <SOCK>]``
     - Removes and clears a fault immediately via ``DELETE /faults/{id}``.
   * - ``fn_fleetsim fault apply --recipe <PATH> [--control <SOCK>]``
     - Atomically validates and submits all faults from a YAML recipe file
       via ``POST /faults/batch``.

Example live commands:

.. code-block:: console

   $ fn_fleetsim fault add sensor-drift --rate-per-tick 0.5 --max-offset 8.0 \
       --cohort indoor --percent 50 --duration 5m
   $ fn_fleetsim fault add stuck-value --endpoint sim-01 --duration 3m
   $ fn_fleetsim fault add packet-loss --probability 0.15 --direction uplink \
       --cohort outdoor --duration 2m
   $ fn_fleetsim fault add latency --delay-ms 250 --jitter-ms 50 --duration 2m
   $ fn_fleetsim fault add blackout --endpoint sim-02 --duration 30s
   $ fn_fleetsim fault add source-port-change --interval 30s --duration 2m
   $ fn_fleetsim fault add fota-stall --abort-after-ms 5000 --endpoint sim-01
   $ fn_fleetsim fault add fota-corrupt --cohort outdoor --duration 10m
   $ fn_fleetsim fault add fota-rollback --endpoint sim-02 --duration 10m
   $ fn_fleetsim fault add coap-error --code 501 --endpoint sim-01 --duration 1m
   $ fn_fleetsim fault list
   $ fn_fleetsim fault rm indoor-temp-drift

YAML Recipes
------------

Faults can be declared under top-level ``faults:`` in a fleet YAML config or
stored in a standalone recipe file (such as ``examples/fault-recipe.yaml``)
and applied at runtime with ``fn_fleetsim fault apply --recipe``:

.. code-block:: yaml

   faults:
     - id: indoor-temp-drift
       type: sensor_drift
       path: 3303/0/5700
       rate_per_tick: 0.5
       max_offset: 8.0
       selector:
         cohorts:
           - indoor
         percent: 50
       delay_seconds: 5
       duration_seconds: 300

     - id: uq-missed-wakeups
       type: missed_wakeup
       probability: 0.5
       selector:
         modes:
           - UQ
       duration_seconds: 300

Control API and Ground-Truth Events
-----------------------------------

- **``GET /faults``** (TCP read-only and Unix socket): Returns a JSON array
  of ``{ id, kind, selector, matched_endpoints, active, created_at,
  expires_at }``.
- **``POST /faults``** (Unix socket only): Accepts a fault spec JSON object
  and returns ``{ ok, id, matched_endpoints, active, expires_at }`` (HTTP
  ``400`` on invalid spec, unknown field, empty match without ``allow_empty``,
  or duplicate ID).
- **``POST /faults/batch``** (Unix socket only): Validates all specs in a
  recipe atomically before inserting any (all-or-nothing).
- **``DELETE /faults/{id}``** (Unix socket only): Clears the fault and
  returns ``{ ok, id, message }`` (HTTP ``404`` if unknown).
- **Status and metrics:** ``GET /status`` exposes ``active_faults`` and
  ``GET /metrics`` exposes ``fn_fleetsim_faults_active``.
- **``events.jsonl`` details:** ``observed`` records include modified
  telemetry samples (``fault_ids``, ``tick``, ``path``, ``original_value``,
  ``sent_value``), skipped wakeups (``action: "missed_wakeup"``),
  ``source_port_change`` rebinds (``old_port``, ``new_port``), and firmware
  triggers (``action: "fota_fault_triggered"`` with ``kind``,
  ``action: "fota_rollback_triggered"`` with ``from``/``to``, and
  ``action: "coap_error_triggered"`` with ``code``); injected ``crash_loop``
  kills emit ``category: "crash"`` with ``injected: true`` and ``fault_id``.
  ``cleared`` records include ``reason`` (``manual``, ``expired``,
  ``completed``, ``selector_mismatch``, or ``shutdown``) and per-endpoint
  ``dropped_packets`` and ``delayed_packets`` summaries when non-empty.
