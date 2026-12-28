.. SPDX-License-Identifier: Apache-2.0

Configuration & CLI
===================

``fn_fleetsim`` is configured through a single YAML file and controlled via
CLI subcommands and a local HTTP control API.

CLI Subcommands
---------------

Durations accepted by ``--duration`` and ``--timeout`` support plain seconds
(``60``) or suffixed values (``500ms``, ``60s``, ``5m``, ``2h``).

.. list-table::
   :header-rows: 1
   :widths: 52 48

   * - Command
     - Description
   * - ``fn_fleetsim run -c|--config <PATH> [-t|--target <NAME>] [--server <URI>] [--online <N>] [--queue <N>] [--duration <DUR>] [--fail-fast] [--reset-state]``
     - Starts the fleet simulator and opens the local HTTP control API. CLI
       flags override target URI, endpoint counts, run duration, startup
       failure handling, and state reset without editing YAML.
   * - ``fn_fleetsim status [--control <ADDR>] [--json] [--endpoints] [--cohort <NAME>] [--state <registered|alive|down|dead>]``
     - Queries ``GET /status`` on a running instance (default
       ``127.0.0.1:9100``). Pass ``--endpoints`` to list per-endpoint state,
       firmware version, and crash counts, optionally filtered by cohort or
       state.
   * - ``fn_fleetsim wait [--control <ADDR>] [--registered <all|N>] [--timeout <DUR>]``
     - Waits until all or ``N`` endpoints are registered (default
       ``--registered all --timeout 60s``) and exits non-zero on timeout.
   * - ``fn_fleetsim validate -c|--config <PATH> [-t|--target <NAME>]``
     - Validates YAML schema, endpoint names, cohort counts, ``coap://``
       scheme (plain CoAP only in Milestone 1), and that required binaries
       exist and are executable. Exits non-zero on any error.

YAML Configuration Schema
-------------------------

All relative paths (``log_dir``, ``state_dir``, ``native_sim.binary``,
``native_sim.queue_binary``) are resolved relative to the YAML config file's
parent directory and absolutized before spawning child processes.

.. code-block:: yaml

   target: local

   targets:
     local:
       server_uri: coap://127.0.0.1:5683
     flownexus:
       server_uri: coap://127.0.0.1:5683

   seed: 42
   control_addr: 127.0.0.1:9100

   log_dir: ../logs
   state_dir: ../state
   log_max_bytes: 10485760
   log_backup_count: 5
   compress_rotated_logs: true

   telemetry_interval_seconds: 30.0
   status_interval_seconds: 60.0

   cohorts:
     - name: indoor
       tags:
         environment: indoor
         site: lab-a
     - name: outdoor
       tags:
         environment: outdoor
         site: field-b

   native_sim:
     online_count: 6
     queue_count: 4
     endpoint_prefix: sim
     binary: ../firmware/zephyr-client/build/zephyr/zephyr.exe
     queue_binary: ../firmware/zephyr-client/build-queue/zephyr/zephyr.exe
     shell_prefix: sim
     stagger_seconds: 0.2
     queue_wakeup_seconds: 120.0
     churn:
       enabled: false
       count: 2
       interval_seconds: 120.0
       down_seconds: 30.0

Top-Level Keys
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 22 48

   * - Key
     - Default
     - Description
   * - ``target``
     - Optional
     - Default target name selected from ``targets`` when ``--target`` is
       omitted.
   * - ``targets.<name>.server_uri``
     - Optional
     - Named ``coap://`` Lightweight M2M (LwM2M) server URI (``coaps://`` is
       rejected in Milestone 1).
   * - ``server_uri``
     - ``coap://127.0.0.1:5683``
     - Top-level fallback server URI when ``targets`` is not used.
   * - ``seed``
     - ``42``
     - Unsigned 64-bit seed for per-endpoint ``--seed`` values and telemetry
       phase offsets.
   * - ``control_addr``
     - ``127.0.0.1:9100``
     - Local HTTP bind address for ``/status`` and ``/metrics``.
   * - ``log_dir``
     - ``logs``
     - Base directory for per-run logs (resolved relative to the config file).
   * - ``state_dir``
     - ``state``
     - Persistent directory for per-endpoint FOTA state
       (``<state_dir>/<endpoint>``, resolved relative to the config file).
       Cleared on startup only when ``--reset-state`` is passed.
   * - ``log_max_bytes``
     - ``10485760``
     - Maximum size in bytes of an active device log before rotation.
   * - ``log_backup_count``
     - ``5``
     - Number of rotated backup files retained per endpoint.
   * - ``compress_rotated_logs``
     - ``true``
     - Gzip-compress rotated device logs (``.log.1.gz`` .. ``.log.<N>.gz``).
   * - ``telemetry_interval_seconds``
     - ``30.0``
     - Interval between temperature and humidity reports (``0`` disables).
   * - ``status_interval_seconds``
     - ``60.0``
     - Interval for compact stdout status summaries (minimum ``0.1``).
   * - ``cohorts``
     - ``[]``
     - List of ``{ name, tags, online_count?, queue_count?,
       endpoint_prefix? }``. Endpoint names must be unique and must not
       contain whitespace, control characters, or ``/``. Ambiguous mixes of
       global and per-cohort counts are rejected during validation.

``native_sim`` Keys
~~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 32 30 38

   * - Key
     - Default
     - Description
   * - ``online_count``
     - ``6``
     - Number of online (``U``) endpoints to launch.
   * - ``queue_count``
     - ``4``
     - Number of queue-mode (``UQ``) endpoints to launch.
   * - ``endpoint_prefix``
     - ``sim``
     - Prefix used to generate endpoint names.
   * - ``binary``
     - ``firmware/zephyr-client/build/zephyr/zephyr.exe``
     - Path to the online (``U``) ``native_sim`` executable (resolved relative
       to the config file).
   * - ``queue_binary``
     - ``firmware/zephyr-client/build-queue/zephyr/zephyr.exe``
     - Path to the queue-mode (``UQ``) ``native_sim`` executable (resolved
       relative to the config file).
   * - ``shell_prefix``
     - ``sim``
     - Command prefix for simulator shell commands.
   * - ``stagger_seconds``
     - ``0.2``
     - Delay between consecutive endpoint launches.
   * - ``queue_wakeup_seconds``
     - ``120.0``
     - Interval between ``lwm2m update`` wakeups for ``UQ`` endpoints.
   * - ``churn``
     - ``{ enabled: false, count: 2, interval_seconds: 120.0, down_seconds: 30.0 }``
     - Rotating network outage schedule (``net down`` / ``net up``).

Local Control API
-----------------

While ``fn_fleetsim run`` is active, it serves two read-only HTTP endpoints on
``control_addr`` (default ``127.0.0.1:9100``):

- **``GET /status``:** Returns JSON containing ``uptime_seconds``, ``target``,
  ``server_uri``, ``run_dir``, ``backend``, ``endpoints`` (``total``,
  ``alive``, ``registered``, ``down``, ``online_total``, ``online_alive``,
  ``queue_total``, ``queue_alive``), ``fota_reboots``, ``crashes``,
  ``telemetry_sent``, ``telemetry_failed``, per-cohort ``cohorts.<name>``
  counts (``total``, ``alive``, ``registered``, ``down``), and
  ``endpoint_details`` (per-endpoint ``endpoint``, ``mode``, ``cohort``,
  ``tags``, ``alive``, ``registered``, ``net_down``, ``fw_version``,
  ``fota_reboots``, ``crashes``, ``telemetry_sent``, ``telemetry_failed``).
- **``GET /metrics``:** Returns Prometheus 0.0.4 plain-text metrics:

  - ``fn_fleetsim_uptime_seconds``
  - ``fn_fleetsim_endpoints_total``, ``fn_fleetsim_endpoints_alive``,
    ``fn_fleetsim_endpoints_registered``, ``fn_fleetsim_endpoints_down``
  - ``fn_fleetsim_fota_reboots_total``
  - ``fn_fleetsim_crashes_total``
  - ``fn_fleetsim_telemetry_sent_total``,
    ``fn_fleetsim_telemetry_failed_total``
  - ``fn_fleetsim_cohort_endpoints_{total,alive,registered,down}{cohort="..."}``

Log Rotation and Compression
----------------------------

Each run creates a timestamped directory under ``<log_dir>/<YYYYMMDD-HHMMSS>/``
and atomically updates ``<log_dir>/latest`` to point to the active run.

Each ``native_sim`` endpoint writes two rotating log files inside the run
directory: ``<endpoint>.log`` for process stdout/stderr and
``<endpoint>-shell.log`` for PTY shell I/O. When either file reaches
``log_max_bytes``, the writer rotates it up to ``log_backup_count`` backups.
When ``compress_rotated_logs`` is ``true``, rotated backups are
gzip-compressed (``.log.1.gz`` through ``.log.<N>.gz``) on a blocking worker
thread to bound disk usage during multi-day runs.
