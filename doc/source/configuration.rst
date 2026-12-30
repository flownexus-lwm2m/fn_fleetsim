.. SPDX-License-Identifier: Apache-2.0

Configuration & CLI
===================

``fn_fleetsim`` is configured through a single YAML file and controlled via
CLI subcommands and a local HTTP control API.

CLI Subcommands
---------------

Durations accepted by ``--duration`` and ``--timeout`` support plain seconds
(``60``) or suffixed values (``500ms``, ``60s``, ``5m``, ``2h``). Commands
that query status accept ``--control`` as either a TCP address (default
``127.0.0.1:9100``) or a Unix domain socket path (``unix:///path/to.sock``,
``/path/to.sock``, or ``./path.sock``). Per-endpoint commands (``logs``,
``exec``, ``restart``, ``net``) default ``--control`` to ``logs/control.sock``
because those routes are served only over the Unix socket.

.. list-table::
   :header-rows: 1
   :widths: 52 48

   * - Command
     - Description
   * - ``fn_fleetsim run -c|--config <PATH> [-t|--target <NAME>] [--server <URI>] [--online <N>] [--queue <N>] [--duration <DUR>] [--fail-fast] [--reset-state]``
     - Starts the fleet simulator and opens the read-only TCP control server
       and full ``0600`` Unix socket server. Passing ``--online`` without
       ``--queue`` preserves the configured ``UQ`` count (and vice versa).
       Passing ``--server`` updates unset default plain or DTLS binary paths.
   * - ``fn_fleetsim status [--control <ADDR_OR_SOCK>] [--json] [--endpoints] [--cohort <NAME>] [--state <registered|alive|down|dead|starting>] [--watch] [--interval <DUR>]``
     - Queries ``GET /status`` on a running instance. All configured endpoints
       are pre-populated in ``starting`` state before launch so ``total``
       always reflects the full fleet. Pass ``--endpoints`` to list state,
       firmware version, ``last_ack_at``, and crash counts. Pass ``--watch``
       (default ``--interval 2s``) to refresh until ``Ctrl+C``.
   * - ``fn_fleetsim wait [--control <ADDR_OR_SOCK>] [--registered <all|N>] [--timeout <DUR>]``
     - Waits until all configured or ``N`` endpoints are registered (default
       ``--registered all --timeout 60s``) and exits non-zero on timeout.
   * - ``fn_fleetsim logs <ENDPOINT> [--control <SOCK>] [--lines <N>]``
     - Prints the last ``N`` lines (default ``100``) from the endpoint log.
   * - ``fn_fleetsim exec <ENDPOINT> [--control <SOCK>] <COMMAND...>``
     - Executes a shell command on the running endpoint, prints its output,
       and exits non-zero if the endpoint is dead or the shell reports an
       error.
   * - ``fn_fleetsim restart <ENDPOINT> [--control <SOCK>]``
     - Restarts a single endpoint cleanly while preserving its state
       directory.
   * - ``fn_fleetsim net <ENDPOINT> <up|down> [--control <SOCK>]``
     - Sets manual network state on a single endpoint and exits non-zero on
       failure.
   * - ``fn_fleetsim fault <add|list|rm|apply> ...``
     - Injects, lists, removes, or applies YAML recipes for runner-layer
       faults (see :doc:`faults`).
   * - ``fn_fleetsim validate -c|--config <PATH> [-t|--target <NAME>]``
     - Validates YAML schema, endpoint names, cohort counts, required
       binaries, and (for ``coaps://``) DTLS binary capability
       (``FN_FLEETSIM_CAP_DTLS=1``), hostname or ``tls_server_name``, and
       per-endpoint PEM/X.509 validity, non-expiry, and key-to-certificate
       match. Exits non-zero on any error.
   * - ``fn_fleetsim certs <init-ca|provision> ...``
     - Creates a self-signed ECDSA P-256 local test Certificate Authority
       (``init-ca --out <DIR>``) or provisions per-endpoint
       ``{ca-root.pem, device-chain.pem, device.key}`` credentials signed by a
       1-tier or 2-tier CA (``provision -c <YAML> --ca-cert <PEM> --ca-key
       <PEM> [--ca-root <PEM>]``). Skips valid existing credentials unless
       ``--force`` is passed.
   * - ``fn_fleetsim doctor [-c|--config <PATH>] [-t|--target <NAME>]``
     - Inspects ``RLIMIT_NOFILE``, ``XDG_RUNTIME_DIR``, and (when ``--config``
       is given) binary compatibility, DTLS certificates, and ``control_addr``
       availability. Exits non-zero on any failure.

YAML Configuration Schema
-------------------------

All relative paths (``log_dir``, ``state_dir``, ``certs_dir``,
``control_socket``, ``native_sim.binary``, ``native_sim.queue_binary``) are
resolved relative to the YAML config file's parent directory and absolutized
before spawning child processes.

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
     - Named ``coap://`` or ``coaps://`` (default port ``5684``, requires
       ``certs_dir``) Lightweight M2M (LwM2M) server URI. Targets may also
       override ``binary``, ``queue_binary``, and ``tls_server_name``.
   * - ``server_uri``
     - ``coap://127.0.0.1:5683``
     - Top-level fallback server URI when ``targets`` is not used.
   * - ``tls_server_name``
     - Optional
     - Expected TLS server hostname passed in ``FN_FLEETSIM_TLS_SERVER_NAME``
       for DTLS peer verification when connecting to a numeric IP address.
   * - ``seed``
     - ``42``
     - Unsigned 64-bit seed for per-endpoint ``--seed`` values and telemetry
       phase offsets.
   * - ``control_addr``
     - ``127.0.0.1:9100``
     - Local TCP HTTP bind address (read-only ``/status`` and ``/metrics``).
   * - ``control_socket``
     - ``$XDG_RUNTIME_DIR/fn_fleetsim/<run_id>.sock``
     - Unix domain socket path (fallback
       ``/tmp/fn_fleetsim-<uid>/<run_id>.sock``), created with mode ``0600``
       and linked atomically at ``<log_dir>/control.sock``. Serves all read
       and mutating routes.
   * - ``certs_dir``
     - Optional
     - Base directory of per-endpoint X.509 PEM credentials
       (``<certs_dir>/<endpoint>/{ca-root.pem,device-chain.pem,device.key}``)
       passed via ``FN_FLEETSIM_CERT_DIR``. Required for ``coaps://`` targets;
       validated for PEM syntax, non-expiry, and key-to-certificate match.
   * - ``log_dir``
     - ``logs``
     - Base directory for per-run logs (resolved relative to the config file).
   * - ``state_dir``
     - ``state``
     - Persistent directory for per-endpoint FOTA state
       (``<state_dir>/<endpoint>``, resolved relative to the config file).
       Protected by an exclusive ``flock`` (``<state_dir>/.fn_fleetsim.lock``)
       acquired before startup modifies state or ``logs/latest``. With
       ``--reset-state``, only configured endpoint subdirectories are removed.
   * - ``log_max_bytes``
     - ``10485760``
     - Maximum size in bytes of an active device log before rotation.
   * - ``log_backup_count``
     - ``5``
     - Number of rotated backup files retained per endpoint.
   * - ``compress_rotated_logs``
     - ``true``
     - Gzip-compress rotated device logs (``.log.1.gz`` .. ``.log.<N>.gz``).
   * - ``keep_runs``
     - Optional
     - Maximum number of historical run directories retained under ``log_dir``
       (including the active run; must be ``>= 1``). Oldest runs are pruned at
       startup.
   * - ``max_log_dir_bytes``
     - Optional
     - Maximum total byte size across run directories under ``log_dir`` (must
       be ``>= 1``). Oldest non-active runs are pruned at startup until total
       size fits.
   * - ``telemetry_interval_seconds``
     - ``30.0``
     - Interval between temperature and humidity reports (``0`` disables).
   * - ``status_interval_seconds``
     - ``60.0``
     - Interval for compact stdout status summaries (minimum ``0.1``).
   * - ``cohorts``
     - ``[]``
     - List of ``{ name, tags, online_count?, queue_count?, endpoint_prefix?,
       model_number?, hw_version? }``. Optional ``model_number`` (LwM2M
       ``3/0/1``, max 63 bytes) and ``hw_version`` (LwM2M ``3/0/18``, max 31
       bytes) are passed via ``FN_FLEETSIM_MODEL_NUMBER`` and
       ``FN_FLEETSIM_HW_VERSION``. Endpoint names must be unique and must not
       contain whitespace, control characters, or ``/``. Ambiguous mixes of
       global and per-cohort counts are rejected during validation.
   * - ``faults``
     - ``[]``
     - Optional list of fault specifications loaded at startup (same schema
       as standalone YAML fault recipes; see :doc:`faults`).
   * - ``udp_proxy``
     - ``true``
     - Enables the per-endpoint payload-agnostic UDP fault proxy between
       ``native_sim`` and the LwM2M server (see :doc:`faults`).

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
     - Path to the online (``U``) ``native_sim`` executable (defaults to
       ``build-dtls/zephyr/zephyr.exe`` for ``coaps://``; resolved relative
       to the config file).
   * - ``queue_binary``
     - ``firmware/zephyr-client/build-queue/zephyr/zephyr.exe``
     - Path to the queue-mode (``UQ``) ``native_sim`` executable (defaults to
       ``build-dtls-queue/zephyr/zephyr.exe`` for ``coaps://``; resolved
       relative to the config file).
   * - ``shell_prefix``
     - ``sim``
     - Command prefix for simulator shell commands.
   * - ``stagger_seconds``
     - ``0.2``
     - Delay between consecutive endpoint launch starts when
       ``startup_rate_per_second`` is unset.
   * - ``startup_concurrency``
     - ``16``
     - Maximum number of endpoints starting in parallel during fleet launch
       (must be ``>= 1``).
   * - ``startup_rate_per_second``
     - Optional
     - Target endpoint launch rate in endpoints per second (finite, ``> 0``).
       Overrides ``stagger_seconds`` when set.
   * - ``queue_wakeup_seconds``
     - ``120.0``
     - Interval between ``lwm2m update`` wakeups for ``UQ`` endpoints.
   * - ``churn``
     - ``{ enabled: false, count: 2, interval_seconds: 120.0, down_seconds: 30.0 }``
     - Rotating network outage schedule (``net down`` / ``net up``).

Local Control API
-----------------

While ``fn_fleetsim run`` is active, an ``axum`` HTTP/1.1 server binds both
``control_addr`` (TCP, read-only) and ``control_socket`` (Unix domain socket,
mode ``0600``, full API) before creating the run directory or updating
``<log_dir>/latest``:

Read-only routes (served on both TCP ``control_addr`` and Unix socket):

- **``GET /status``:** Returns JSON containing ``uptime_seconds``, ``target``,
  ``server_uri``, ``run_dir``, ``backend``, ``endpoints`` (``total``,
  ``alive``, ``registered``, ``down``, ``online_total``, ``online_alive``,
  ``queue_total``, ``queue_alive``), ``fota_reboots``, ``crashes``,
  ``active_faults``, ``proxy_packets_forwarded``, ``proxy_packets_dropped``,
  ``proxy_packets_delayed``, ``proxy_port_rebinds``, ``telemetry_sent``
  (queued), ``telemetry_queued``, ``telemetry_acked``,
  ``telemetry_rejected``, ``telemetry_timed_out``, ``telemetry_failed`` (shell
  failures), per-cohort ``cohorts.<name>`` counts, and ``endpoint_details``
  (including ``last_ack_at`` RFC 3339 UTC timestamp per endpoint).
- **``GET /metrics``:** Returns Prometheus 0.0.4 plain-text metrics:

  - ``fn_fleetsim_uptime_seconds``
  - ``fn_fleetsim_endpoints_total``, ``fn_fleetsim_endpoints_alive``,
    ``fn_fleetsim_endpoints_registered``, ``fn_fleetsim_endpoints_down``
  - ``fn_fleetsim_fota_reboots_total``
  - ``fn_fleetsim_crashes_total``
  - ``fn_fleetsim_faults_active``
  - ``fn_fleetsim_proxy_packets_forwarded_total``,
    ``fn_fleetsim_proxy_packets_dropped_total``,
    ``fn_fleetsim_proxy_packets_delayed_total``,
    ``fn_fleetsim_proxy_port_rebinds_total``
  - ``fn_fleetsim_telemetry_sent_total``,
    ``fn_fleetsim_telemetry_queued_total``,
    ``fn_fleetsim_telemetry_acked_total``,
    ``fn_fleetsim_telemetry_rejected_total``,
    ``fn_fleetsim_telemetry_timed_out_total``,
    ``fn_fleetsim_telemetry_failed_total``
  - ``fn_fleetsim_cohort_endpoints_{total,alive,registered,down}{cohort="..."}``
- **``GET /faults``:** Lists active and scheduled faults (see :doc:`faults`).

Per-endpoint and fault mutation routes (served **only** on the ``0600`` Unix
domain socket):

- **``GET /endpoints/{name}/logs?lines=100``:** Returns
  ``{"endpoint": "...", "lines": [...]}`` with the trailing log lines for
  that endpoint.
- **``POST /endpoints/{name}/restart``:** Restarts the endpoint cleanly and
  returns ``{"ok": true, "endpoint": "...", "message": "..."}``.
- **``POST /endpoints/{name}/net``:** Accepts ``{"state": "up" | "down"}``
  and returns ``{"ok": true, "endpoint": "...", "message": "..."}``.
- **``POST /endpoints/{name}/exec``:** Accepts ``{"command": "..."}`` and
  returns ``{"ok": true, "endpoint": "...", "command": "...", "output": "..."}``.
- **``POST /faults``**, **``POST /faults/batch``**, and
  **``DELETE /faults/{id}``:** Adds single or atomic batches of faults, or
  clears active faults (see :doc:`faults`).

Ground-Truth Event Log
----------------------

Every run appends structured newline-delimited JSON records to
``<run_dir>/events.jsonl``. Each line contains:

- ``ts``: RFC 3339 UTC timestamp.
- ``run_id``: Timestamped run identifier.
- ``seed``: Global PRNG seed.
- ``endpoint``: Optional endpoint name (omitted for fleet-wide events).
- ``category``: One of ``lifecycle``, ``registration``, ``fota``, ``crash``,
  ``churn``, ``control``, or ``fault``.
- ``phase``: One of ``planned``, ``applied``, ``cleared``, or ``observed``.
- ``detail``: Event-specific JSON payload.

Recorded events include ``fleet_started`` (with endpoints, cohorts, tags,
binary paths, and ``tls_server_name``), ``fleet_stopped``, endpoint launch
and failures, ``registration`` ``observed`` and ``cleared`` transitions,
structured ``fota`` events (``download_started``, ``download_failed``,
``download_complete``, ``reboot_requested``, ``update_applied``), ``3/0/4``
device reboots, ``crash`` events (including ``restart_failed`` and
``giving_up``), churn toggles, and manual control actions.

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
thread to bound disk usage during multi-day runs. Write and rotation errors are
counted per writer and surfaced on stderr with rate limiting. When
``keep_runs`` or ``max_log_dir_bytes`` is configured, oldest historical run
directories are pruned at startup without deleting the active run or symlinks.
