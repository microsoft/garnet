---
name: deploy-declarative-cluster
description: Deploy and verify a Garnet or Valkey cluster from a user-described shape or explicit AzureBench declarative template. Use for cluster creation, not data loading or workload execution. Honor planning, review-only, and commands-only requests without deploying.
---

# Deploy a declarative cluster

Use the existing `benchmark\Azure.benchmark\03-workload\cluster.ps1` runner.
Do not write another deployment script or coordinator. This stage deploys a
cluster and hands off its observed topology; it does not load data or run a workload.

Read `benchmark\Azure.benchmark\03-workload\README.md` and
`.github\skills\run-declarative-experiment\references\handoff-contracts.md`.
The shared reference defines the assistant-authored deployment record.

## Prepare

1. Accept a cluster template or translate the user's description into one. Resolve
   platform, resource group, server VMSS, VM names, roles, counts, ports, slot
   assignments, replicas, server profile, TLS, and memory budgets. Ask for
   consequential missing inputs; never invent environment identifiers.
2. Copy the appropriate `garnet` or `valkey` template from
   `benchmark\Azure.benchmark\templates`.
   Keep experiment-specific files in the session artifact directory unless the
   user requests repository files. Preserve explicit user intent and resolve
   `InstanceConfig` relative to the copied declaration or use an absolute path.
3. Use `VMs: [{"name":"vm0","count":2,"port":7000}]` for consecutive ports or
   `"port":[7100,7200]` for an explicit list. Put ports inside `VMs`, not at root.
   Valkey `"count":"nproc"` discovers and pins one process per available logical
   CPU on each target VM. Do not resolve it on the workstation; that VM may occur
   in only one `VMs` entry.
4. Validate per-VM port uniqueness, including Valkey's bus ports at client+10000.
   Use all-auto slots or complete nonoverlapping coverage of `0..16383`. Nonempty
   explicit slot groups contain one instance; `Slots: []` is a slotless target.
   Use scalar replica targets such as `vm0:7001` when a VM has multiple primaries.
5. Budget memory per process and isolate runtime/data paths with `$port`.
   Garnet's `$logMemorySize` profile supports one instance per VM; multiple
   instances require explicit per-process budgets. Do not assume platform
   templates have equivalent replication or persistence settings.
6. Check Azure/SSH access, installed VM tools, executable versions, storage/TLS
   prerequisites, and capacity. Show the resolved plan and warn that `create`
   stops and cleans declared instances. Obtain authorization if existing-data
   destruction or interference is not clearly approved. Do not provision VMs,
   publish tools, or widen security rules without authorization.

## Execute

Resolve the variables from the approved plan. Run from
`benchmark\Azure.benchmark`, using an absolute declaration path:

```powershell
pwsh .\03-workload\cluster.ps1 --action create `
  --definition $clusterDefinitionPath `
  --rg $resourceGroup --vmssname $serverVmss -NonInteractive
```

There is no cluster `-DryRun`; do not use `create` as a harmless validation step.
Use existing definition readers for local validation; `nproc` additionally
requires the runner's remote CPU discovery. Do not combine declarations with
legacy topology flags such as `-System`, `-Conf`, `-VmCount`, or `-Clean`.
Apply supported TLS/SSH overrides only as required by the approved plan.

## Verify and hand off

- Require successful native exit status and final health checks: every declared
  endpoint responds, slots and roles match, and replicas finish full sync. Capture
  the actual VMSS/VM, data-plane endpoint, node ID, slots, primary relationship,
  CPU placement, native profile, versions, commands, and logs.
- Publish a `ready` deployment record only after verification. Return its absolute
  path and a per-instance topology/status table for `load-benchmark-data`.
- On failure, report the earliest error and partially started instances; do not
  publish `ready` or repeatedly redeploy. Keep the definition and any tool-managed
  `.cluster-plans` file at the same path for scoped stop/recovery. Never delete
  that file to bypass the existing-plan guard or terminate processes by name.
- Do not load data, launch a benchmark, commit, push, or publish results unless
  separately requested.
