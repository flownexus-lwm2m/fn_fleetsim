.. SPDX-License-Identifier: Apache-2.0

Fault Injection
===============

``fn_fleetsim`` injects deterministic runner-layer faults into a live fleet
through the CLI, the Unix control socket, or declarative YAML recipes. Every
planned, active, and cleared fault is recorded in ``<run_dir>/events.jsonl``
as ground truth.

Tick-Based Determinism
----------------------

Each endpoint advances an integer telemetry ``tick`` counter rather than using
wall-clock elapsed time. Sine-wave telemetry computes
``sim_time = tick * telemetry_interval_seconds`` plus the endpoint's seeded
phase offset, so the same ``seed`` produces identical sensor readings
regardless of wall-clock scheduling jitter.

Probabilistic fault behaviors (``spikes``, ``missed_wakeup``, and
``selector.percent``) draw from a deterministic Pseudo-Random Number Generator
(PRNG) seeded from ``(seed, fault_id, endpoint, tick)``.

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
     - Periodically terminates the endpoint's ``native_sim`` process to
       exercise crash counters and backoff restarts.

Selectors, Delay, and TTL
-------------------------

Every fault accepts combinable selector filters:

- ``cohorts`` (CLI ``--cohort <NAME>``): Match endpoints in the named cohorts.
- ``tags`` (CLI ``--tag <K=V>``): Match endpoints carrying the key-value tag.
- ``fw_versions`` (CLI ``--fw-version <VER>``): Match endpoints reporting the
  given firmware version.
- ``modes`` (CLI ``--mode u|uq``): Match online (``U``) or queue-mode (``UQ``)
  endpoints.
- ``endpoints`` (CLI ``--endpoint <NAME>``): Match explicit endpoint names.
- ``percent`` (CLI ``--percent <0..=100>``): Deterministically select a
  percentage of matching endpoints using the fleet ``seed``.

Optional ``delay_seconds`` (CLI ``--delay <DUR>``) defers activation after
submission. Optional ``duration_seconds`` (CLI ``--duration <DUR>``) sets a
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
   * - ``fn_fleetsim fault add <KIND> [kind-opts] [--id <ID>] [--cohort <NAME>...] [--tag <K=V>...] [--fw-version <VER>...] [--mode u|uq...] [--endpoint <NAME>...] [--percent <N>] [--delay <DUR>] [--duration <DUR>] [--control <SOCK>]``
     - Adds a live or delayed fault via ``POST /faults``.
   * - ``fn_fleetsim fault list [--control <ADDR_OR_SOCK>] [--json]``
     - Lists active and scheduled faults via ``GET /faults``.
   * - ``fn_fleetsim fault rm <ID> [--control <SOCK>]``
     - Removes and clears a fault immediately via ``DELETE /faults/{id}``.
   * - ``fn_fleetsim fault apply --recipe <PATH> [--control <SOCK>]``
     - Submits all faults from a YAML recipe file to a running simulator.

Example live commands:

.. code-block:: console

   $ fn_fleetsim fault add sensor-drift --rate-per-tick 0.5 --max-offset 8.0 \
       --cohort indoor --percent 50 --duration 5m
   $ fn_fleetsim fault add stuck-value --endpoint sim-01 --duration 3m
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
  ``400`` on invalid spec or duplicate ID).
- **``DELETE /faults/{id}``** (Unix socket only): Clears the fault and
  returns ``{ ok, id, message }`` (HTTP ``404`` if unknown).
- **Status and metrics:** ``GET /status`` exposes ``active_faults`` and
  ``GET /metrics`` exposes ``fn_fleetsim_faults_active``.
- **``events.jsonl``:** Each fault emits ``category: "fault"`` records for
  ``phase: "planned"`` (on add), ``phase: "applied"`` (on activation with
  ``matched_endpoints``), and ``phase: "cleared"`` (with
  ``reason: "manual" | "expired" | "shutdown"``).
