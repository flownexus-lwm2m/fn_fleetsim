.. SPDX-License-Identifier: Apache-2.0

Getting Started
===============

This guide explains how to build ``fn_fleetsim`` and its Zephyr ``native_sim``
Lightweight M2M (LwM2M) clients, validate a fleet configuration, and run a
simulated fleet against a local LwM2M server.

Prerequisites
-------------

Install the following tools on a Linux x86_64 host:

- **Rust toolchain:** ``rustc`` and ``cargo`` for building ``fn_fleetsim``.
- **Zephyr workspace and SDK:** ``west``, a Zephyr checkout
  (``ZEPHYR_BASE``), and the Zephyr SDK (``ZEPHYR_SDK_INSTALL_DIR``) for
  building ``native_sim/native/64`` client binaries.
- **Documentation tools (optional):** ``uv`` for building these Sphinx docs.

Build the Simulator
-------------------

Compile the ``fn_fleetsim`` binary from the repository root:

.. code-block:: console

   $ cargo build --release

The compiled binary is written to ``target/release/fn_fleetsim``.

Build the Zephyr Clients
------------------------

``NativeSimBackend`` runs two ``native_sim/native/64`` Zephyr client builds:
an online build (binding ``U``) and a queue-mode build (binding ``UQ``).

Set ``ZEPHYR_BASE`` and ``ZEPHYR_SDK_INSTALL_DIR`` for your workspace, then
build both variants from ``firmware/zephyr-client``:

.. code-block:: console

   $ cd firmware/zephyr-client
   $ west build -p always -b native_sim/native/64 -d build .
   $ west build -p always -b native_sim/native/64 -d build-queue . -- \
       -DEXTRA_CONF_FILE=overlay-queue.conf

The resulting executables are ``firmware/zephyr-client/build/zephyr/zephyr.exe``
and ``firmware/zephyr-client/build-queue/zephyr/zephyr.exe``, which match the
config-relative paths in ``examples/demo.yaml``.

To enable DTLS 1.2 (X.509 with Connection ID) and HTTPS mutual TLS (mTLS)
Firmware Over-the-Air (FOTA) downloads, build the DTLS variants with
``overlay-dtls.conf``:

.. code-block:: console

   $ cd firmware/zephyr-client
   $ west build -p always -b native_sim/native/64 -d build-dtls . -- \
       -DEXTRA_CONF_FILE=overlay-dtls.conf
   $ west build -p always -b native_sim/native/64 -d build-dtls-queue . -- \
       -DEXTRA_CONF_FILE="overlay-dtls.conf;overlay-queue.conf"

These produce ``firmware/zephyr-client/build-dtls/zephyr/zephyr.exe`` and
``firmware/zephyr-client/build-dtls-queue/zephyr/zephyr.exe`` (used
automatically as defaults when a ``coaps://`` target is configured with
``certs_dir``).

Validate and Run a Fleet
------------------------

.. warning::

   Never point a synthetic fleet at a production LwM2M server or production
   database. Simulated endpoints create persistent device registrations and
   telemetry records.

Check host prerequisites and the example configuration before starting
processes:

.. code-block:: console

   $ target/release/fn_fleetsim doctor --config examples/demo.yaml --target local
   $ target/release/fn_fleetsim validate --config examples/demo.yaml --target local

For a DTLS 1.2 fleet (``examples/dtls.yaml``), create a local test Certificate
Authority (CA) or point at your server's test CA and provision per-endpoint
X.509 credentials first:

.. code-block:: console

   $ target/release/fn_fleetsim certs init-ca --out certs/ca
   $ target/release/fn_fleetsim certs provision --config examples/dtls.yaml \
       --ca-cert certs/ca/ca-cert.pem --ca-key certs/ca/ca-key.pem
   $ target/release/fn_fleetsim validate --config examples/dtls.yaml

Start the simulator against the ``local`` target in ``examples/demo.yaml``
(override counts, server URI, or run duration directly on the CLI without
editing YAML):

.. code-block:: console

   $ target/release/fn_fleetsim run --config examples/demo.yaml --target local

Wait for all endpoints to register and inspect per-endpoint state from a
second terminal:

.. code-block:: console

   $ target/release/fn_fleetsim wait --registered all --timeout 60s
   $ target/release/fn_fleetsim status --endpoints

Press ``Ctrl+C`` (``SIGINT``) or send ``SIGTERM`` to stop all simulated
endpoints cleanly.

Reference Example: Local flownexus Server
-----------------------------------------

``fn_fleetsim`` has no runtime or code dependency on ``flownexus`` and works
with any standard LwM2M server (such as Eclipse Leshan). To test against a
local ``flownexus`` server running on the same host:

1. Start the local ``flownexus`` server so its Leshan CoAP listener is
   reachable on ``coap://127.0.0.1:5683``.
2. Configure ``flownexus`` for virtual-slot Firmware Over-the-Air (FOTA) and
   queue-mode testing:

   - Set ``FIRMWARE_BASE_URL=http://<host>:<port>`` to an absolute HTTP URL
     reachable by ``native_sim`` (relative URIs fail with LwM2M result ``7``,
     Invalid URI).
   - Start uploaded test firmware images with ``FW:<version>`` (matching the
     version string uploaded to ``flownexus``) so the client reports the
     expected ``3/0/3`` version after reboot.
   - Set ``FLOWNEXUS_QUEUE_MODE_AWAKE_SECONDS`` to ``30`` or less (default
     ``93``) so queue-mode (``UQ``) endpoints stay responsive to server
     downlinks between wakeups.

3. Start the fleet using the ``flownexus`` target in ``examples/demo.yaml``:

   .. code-block:: console

      $ target/release/fn_fleetsim run --config examples/demo.yaml --target flownexus

4. Confirm that online (``U``) and queue-mode (``UQ``) endpoints register in
   the server and report temperature (``3303/0/5700``) and humidity
   (``3304/0/5700``) readings.

Build Documentation Locally
---------------------------

Build the HTML documentation with warnings treated as errors:

.. code-block:: console

   $ uv run sphinx-build -E -W doc/source doc/build/html

Makefile Shortcuts
------------------

The root ``Makefile`` wraps common build, test, firmware, and run commands
(run ``make help`` for the full list): ``make build``, ``make test``,
``make check``, ``make docs``, ``make build-firmware``,
``make build-firmware-dtls``, ``make build-firmware-all``, ``make validate``,
``make run``, and ``make status``.
