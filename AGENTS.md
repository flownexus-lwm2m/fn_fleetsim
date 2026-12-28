# Agent Instructions for fn_fleetsim

This repository is the standalone LwM2M fleet simulator (`fn_fleetsim`),
tracked in `../flownexus_meta/plans/P-042-standalone-fleet-simulator.md`.

## Before Starting Work

1. Read `../flownexus_meta/AGENTS.md` and
   `../flownexus_meta/plans/P-042-standalone-fleet-simulator.md`.
2. Check `AGENT_SANDBOX_ACTIVE` before running commands that require host
   services or daemons.
3. Keep `fn_fleetsim` strictly **vendor-neutral**: no runtime or code
   dependencies on `../flownexus` (FlowNexus is only a reference setup and
   documentation example).
4. **Never work around odd or buggy FlowNexus behavior:** if you observe
   unexpected server behavior while testing against FlowNexus, do NOT add a
   silent workaround in `fn_fleetsim` — record the observation in
   `../flownexus_meta/plans/P-042-standalone-fleet-simulator.md` (under
   *FlowNexus observations*) so FlowNexus itself can be fixed.

## Mandatory Review Rule

Every implementation slice (feature, backend, firmware change, or docs track)
**must** go through an independent review round with a **different agent** than
the implementer before being considered complete. Record completed steps,
verification commands/results, and review outcomes in
`../flownexus_meta/plans/P-042-standalone-fleet-simulator.md`.

## Commits

Do not commit either repository unless the user asks.
