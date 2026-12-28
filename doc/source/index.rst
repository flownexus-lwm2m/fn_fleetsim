.. SPDX-License-Identifier: Apache-2.0

fn_fleetsim Documentation
=========================

``fn_fleetsim`` is a standalone, vendor-neutral Lightweight M2M (LwM2M) fleet
simulator written in Rust. It launches and supervises simulated Zephyr
``native_sim`` clients against any standard LwM2M server over plain CoAP,
generating deterministic telemetry, queue-mode wakeups, network churn, and
virtual-slot Firmware Over-the-Air (FOTA) updates without containers or Renode.

.. mgram:: diagrams/architecture.mgram
   :caption: fn_fleetsim architecture overview (select a component to open its documentation)

Documentation Guide
-------------------

Choose the page that matches your task:

- **Build and run a fleet:** Install prerequisites, build the Rust binary and
  Zephyr ``native_sim`` clients, and connect to a local LwM2M server in
  :doc:`getting_started`.
- **Understand the design:** Review the ``DeviceBackend`` trait, process
  supervision, shell contract, and roadmap in :doc:`architecture`.
- **Configure and operate:** Look up the YAML schema, CLI subcommands, local
  HTTP control API, and compressed log rotation in :doc:`configuration`.
- **Test firmware updates:** Follow the file-backed virtual-slot FOTA flow
  without Renode in :doc:`fota`.
- **Inject faults:** Run deterministic sensor drift, stuck values, spikes,
  missed wakeups, and crash loops with ground-truth logging in :doc:`faults`.

.. toctree::
   :hidden:
   :caption: Contents

   getting_started
   architecture
   configuration
   fota
   faults
