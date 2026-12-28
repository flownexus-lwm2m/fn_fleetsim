.. SPDX-License-Identifier: Apache-2.0

Fault Injection
===============

``fn_fleetsim`` injects deterministic runner-layer and network-layer faults
into a live fleet through the CLI, the Unix control socket, or declarative
YAML recipes. Every planned, active, and cleared fault is recorded in
``<run_dir>/events.jsonl`` as ground truth.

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
  downloads bypass the UDP proxy (download-layer faults are planned for
  M2c-3). Network faults are rejected when ``udp_proxy`` is ``false``.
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

Validation Rules
~~~~~~~~~~~~~~~~

Unknown or misspelled fields in YAML configs, recipe files, and ``POST
/faults`` JSON are rejected. Sensor ``path`` must match a supported telemetry
resource (``3303/0/5700`` or ``3304/0/5700``, with no leading slash). All
durations (``duration_seconds``, ``delay_seconds``, ``interval_seconds``) are
bounded to ``0.0``–``31,536,000.0`` s (365 days), and ``delay_ms`` and
``jitter_ms`` are bounded to ``0``–``300,000`` ms. Duplicate fault IDs are
rejected during ``validate``.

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
   * - ``fn_fleetsim fault add <KIND> [kind-opts] [--id <ID>] [--cohort <NAME>...] [--tag <K=V>...] [--fw-version <VER>...] [--mode u|uq...] [--endpoint <NAME>...] [--percent <N>] [--allow-empty] [--delay <DUR>] [--duration <DUR>] [--control <SOCK>]``
     - Adds a live or delayed fault via ``POST /faults``.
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
- **``events.jsonl``:** Each fault emits ``category: "fault"`` records for:

  - ``phase: "planned"`` (on add) and ``phase: "applied"`` (on activation or
    dynamic ``joined`` endpoints).
  - ``phase: "observed"`` for modified telemetry samples (``fault_ids``,
    ``tick``, ``path``, ``original_value``, ``sent_value``), skipped wakeups
    (``fault_id``, ``tick``, ``action: "missed_wakeup"``), and
    ``source_port_change`` rebinds (``fault_id``,
    ``action: "source_port_change"``, ``old_port``, ``new_port``). Injected
    ``crash_loop`` kills emit ``category: "crash"`` with ``injected: true``
    and ``fault_id``.
  - ``phase: "cleared"`` (with ``reason: "manual" | "expired" | "completed" |
    "selector_mismatch" | "shutdown"``), including per-endpoint
    ``dropped_packets`` and ``delayed_packets`` summaries when non-empty.
