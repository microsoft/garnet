---
name: run-declarative-experiment
description: Coordinate an end-to-end Garnet or Valkey experiment using the focused deployment, data-loading, and workload skills with explicit JSON handoffs. Use for combined experiment requests, not a single phase or changes to tooling. Honor planning and review-only requests without executing.
---

# Coordinate a declarative experiment

Use existing AzureBench tooling through three focused skills, not another
deployment script or coordinator executable:

| Stage | Skill | Handoff |
| --- | --- | --- |
| Deploy and verify the requested cluster | `deploy-declarative-cluster` | Deployment record |
| Load and verify data per primary instance | `load-benchmark-data` | Dataset record |
| Execute the user's workload on those exact keys | `run-benchmark-workload` | Effective configuration, measurements and logs |

Read `references\handoff-contracts.md` for record fields, size/keyspace semantics,
compatibility checks, and publication rules. These records are maintained by the
assistant; the existing runners do not automatically export or consume them.

1. Resolve the requested stages and environment. Show the topology, data amount per
   primary, sizes, workload, client mode, pipeline, phase durations, and intended
   destructive actions. Do not invent infrastructure identifiers. Ask for
   consequential missing inputs and obtain unclear destructive authorization.
2. Follow the relevant stage skill. A request to review or show commands authorizes
   no execution. A request for only one phase does not authorize the other phases.
   Reuse a compatible verified deployment/dataset when requested; do not recreate
   or reload it merely to satisfy the order in this table.
3. Keep experiment-specific declarations, native profiles, records, commands, and
   logs in the session artifact directory unless repository files are requested.
   Pass exact record paths between stages. Across invocations, require an explicit
   or unambiguous active-run record, or equivalent verified user-provided inputs.
4. Run a bounded small-data smoke experiment before a large dataset. Preserve the
   requested topology/client mode/pipeline; reduce data volume and duration instead.
   Keep smoke/full dataset identities distinct and do not claim large-load success
   based on a smoke result. Verify compatibility again after any reconfiguration.
5. Distinguish deployment, loading, warmup, baseline, measurement, failure, and
   completion. Never publish a success-shaped handoff for a failed phase. Preserve
   the earliest error and relevant evidence; do not repeatedly restart large runs.
6. For comparisons, hold the intended controls constant and disclose differences.
   The supplied Valkey single-process and per-core examples have different
   replication topologies; do not present them as matched experiments by default.

When scoped cleanup is authorized and the user has not asked to leave servers
running, use the same definition path and environment selection from the deployment
record. Run from `benchmark\Azure.benchmark`:

```powershell
pwsh .\03-workload\cluster.ps1 -Action stop -Definition $clusterDefinitionPath `
  -ResourceGroup $resourceGroup -VmssName $serverVmss -NonInteractive
```

Preserve the tool-managed `.cluster-plans` file for `nproc` deployments until
successful stop. Do not recompute counts, bypass saved-plan guards, kill by process
name, or erase diagnostic artifacts. Verify scoped processes/listeners stopped;
report remaining instances when cleanup fails.

Return a concise stage/status table, exact handoff/configuration/log paths, effective
settings, and accepted results with limitations. Do not provision VMs, publish tools,
widen security rules, incur new infrastructure costs, commit, push, or publish
results without authorization.
