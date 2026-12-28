.. SPDX-License-Identifier: Apache-2.0

Virtual-Slot FOTA
=================

``fn_fleetsim`` tests end-to-end Lightweight M2M (LwM2M) Firmware Over-the-Air
(FOTA) updates on Zephyr ``native_sim`` without Renode or MCUboot. Each
simulated endpoint performs a real HTTP, HTTPS mutual TLS (mTLS), or CoAP
firmware transfer into a host-backed virtual slot and persists its updated
firmware version across simulated reboots and simulator restarts.

When built with ``overlay-dtls.conf`` (see :doc:`getting_started`), ``5/0/1``
Package URI downloads support ``https://`` with mTLS client certificate
authentication, Server Name Indication (SNI), and peer verification using the
X.509 PEM credentials in ``FN_FLEETSIM_CERT_DIR``, while ``http://`` remains
supported.

.. mgram:: diagrams/fota_virtual_slot.mgram
   :caption: Virtual-slot FOTA download, state persistence, and simulated reboot sequence

State Directory Layout
----------------------

``NativeSimBackend`` passes a persistent per-endpoint state directory to each
Zephyr client via the ``FN_FLEETSIM_STATE_DIR`` environment variable
(``<state_dir>/<endpoint>``, falling back to ``.`` if unset). Because
``state_dir`` persists across runs, endpoints keep their updated firmware
version when the simulator restarts; pass ``--reset-state`` to ``fn_fleetsim
run`` to clear only the configured endpoint subdirectories before launching.

Two files store virtual-slot state:

- **``fota_slot.bin``:** Receives the raw firmware bytes streamed during HTTP
  pull (``5/0/1``) or CoAP push (``5/0/0``) transfers.
- **``fota_state.txt``:** Atomically stores the persisted ``fw_version`` and
  pending ``update_result`` across process restarts.

Update Sequence
---------------

1. **Firmware transfer:** The LwM2M server writes a firmware URL to ``5/0/1``
   (Package URI) or pushes bytes to ``5/0/0`` (Package). The client
   transitions ``5/0/3`` (State) from Idle (``0``) to Downloading (``1``),
   streams chunks into ``fota_slot.bin``, and transitions ``5/0/3`` to
   Downloaded (``2``). Clearing ``5/0/1`` to an empty string aborts any
   in-flight HTTP or CoAP transfer, logs ``FOTA download aborted``, and resets
   ``5/0/3`` to Idle (``0``) and ``5/0/5`` to Default (``0``).
2. **Update execution:** The server executes ``5/0/2`` (Update). The client
   resolves the target version from ``fota_slot.bin``:

   - If the payload contains a ``FW:<ver>`` or ``VERSION=<ver>`` tag, the
     client adopts ``<ver>``.
   - If the payload contains ``FW:ROLLBACK``, the client simulates a rollback
     and reports ``RESULT_UPDATE_FAILED``.
   - Otherwise, the client increments the patch version (for example,
     ``1.0.0`` to ``1.0.1``).

3. **State persistence and exit:** The client atomically writes ``fw_version``
   and ``update_result=1`` to ``fota_state.txt``, logs
   ``FOTA reboot requested``, flushes output, and exits cleanly via
   ``posix_exit(0)``.
4. **Process restart:** ``NativeSimBackend`` detects ``FOTA reboot requested``
   and restarts the ``native_sim`` binary with the same
   ``FN_FLEETSIM_STATE_DIR``.
5. **Verification:** On boot, the client loads ``fota_state.txt``, logs
   ``FOTA update applied version=<ver> result=<res>``, publishes the new
   version on ``3/0/3`` (Firmware Version), sets ``5/0/5`` (Update Result) to
   ``1`` (Updated successfully), and reports ``5/0/3 = 0`` and ``5/0/5 = 1``
   once ``Registration complete`` occurs. Each download, failure, reboot, and
   applied-update transition is also recorded as a structured ``fota`` event
   in ``<run_dir>/events.jsonl``.

Shell Helpers
-------------

The ``native_sim`` client exposes LwM2M Device Object ``3/0/0`` (Manufacturer
``fn_fleetsim``) and ``3/0/3`` (default ``1.0.0`` before the first update).
When interacting with a client shell directly, use these commands:

- ``sim version``: Print the active simulated firmware version (``3/0/3``).
- ``sim fota state <0-3>``: Set and send Firmware Update state (``5/0/3``).
- ``sim fota result <0-9>``: Set and send Firmware Update result (``5/0/5``).
- ``sim fota report <state 0-3> <result 0-9>``: Set and send ``5/0/3`` and
  ``5/0/5`` together.
