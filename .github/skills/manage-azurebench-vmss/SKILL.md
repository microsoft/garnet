---
name: manage-azurebench-vmss
description: Provision and manage AzureBench VM scale sets, publish tools to storage and install them on selected VMs, refresh repositories, or rebuild Garnet, Resp.benchmark, Valkey, and memtier at an approved revision using manage-vmss.ps1. Use for VMSS deployment, node software updates, tools rollout, and VMSS power operations, not cluster creation or benchmark execution. Honor planning, review-only, and commands-only requests without executing.
---

# Manage AzureBench VMSS and node software

Use `benchmark\Azure.benchmark\02-platform\manage-vmss.ps1` for provisioning,
tool distribution, repository updates, builds, and supported power operations.
Do not replace it with an ad hoc SSH deployment loop. Read its current parameters
and implementation, `02-platform\README.md`, and `README-RBAC.md` before execution;
some older action descriptions differ from the current storage-based updater.
Run the examples below from `benchmark\Azure.benchmark`.

This skill has independently callable stages. Run only the stages the user
requested; an update request does not authorize VM creation, deallocation, source
publication, cluster cleanup, data loading, or a workload.

## 1. Resolve scope and prerequisites

- Resolve tenant/subscription, resource group, VMSS names, server/client roles,
  optional VM subsets, SSH user, intended operation, and source revision.
  Discover and verify identifiers rather than inventing them. Never select `all`
  or add another VMSS merely because selection is interactive.
- Inventory every expected instance: VMSS, instance ID, short DNS label, endpoint,
  provisioning state, and power state. Reconcile this inventory with operation
  results; software actions enumerate public IPs and can skip an entire VMSS.
  No discovered targets is a failure, not a successful no-op.
- Use `-VmssName` for existing VMSS selection. `-VmNames` restricts `refresh`,
  `rebuild`, `deploy`, or `install` to short DNS labels in exactly one VMSS;
  invoke the manager separately for each VMSS when using subsets.
- Check Azure CLI login, PowerShell, SSH connectivity/VPN, the machine-local SSH
  manifest, and required storage access. Do not expose keys or access tokens.
  Use the existing resource/RBAC scripts when authorized prerequisites are
  missing; do not silently create resources or activate PIM.
- Identify active workloads and remote checkout modifications before changing
  software. Obtain authorization for disruption, remote hard resets, shared blob
  replacement, new compute costs, and any permission changes not already approved.
- Keep approved inputs, commands, logs, and the operation record in the session
  artifact directory unless the user requests repository files.

For existing scale sets:

```powershell
pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup -VmssName $vmss -Action list
pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup -VmssName $vmss -Action ping
```

`ping` probes TCP port 22, not authenticated SSH or completion of provisioning.

## 2. Publish and distribute tools

This is the normal path for changes to `02-platform\tools`: **publish once, then
install on every intended VM in every selected VMSS**. The guest tools directory
is delivered as an archive, not refreshed by pulling a Garnet repository.

1. Inspect the local `tools\manifest.json`, scripts, configurations, and intended
   source directory. Use a directory whose leaf name is `tools`: publishing
   archives that top-level directory, and the receiver expects `tools\update.ps1`.
2. Resolve and verify the actual storage account before publication. The manager
   discovers accounts by the `app=azurebench` tag; publication can fall back to
   the first account, whereas installation requires a tagged account. Do not
   proceed with ambiguous selection or assume a nonexistent `-StorageAccount`
   parameter is supported.
3. Use Entra authentication for publication and the VMSS managed identity for
   download. The publisher needs Storage Blob Data Contributor (or Data Owner);
   each selected VMSS identity needs Storage Blob Data Reader. Management-plane
   permissions alone are insufficient. Do not use account keys or SAS.
4. Fix the source snapshot for the rollout and record content hashes of the
   manifest and files being changed. Publish the chosen container/blob once,
   check the native exit status, and capture the resulting blob identity/ETag
   when available. Do not treat an ETag as a content hash.
5. Install the same bundle across the approved inventory. The manager already
   fans out to instances within each VMSS; a workstation loop over VMSS is enough.
   Do not republish a different bundle during a partially completed rollout.

Resolve these variables first. Defaults are container `tools` and blob
`tools.tar.gz`; a rollout-specific blob name is also supported. Pass the same
selection to publication, installation, and any new VMSS creation.

```powershell
pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup -Action publish-tools `
    -ToolsPath $toolsPath -ContainerName $container -ToolsBlobName $blobName
if ($LASTEXITCODE -ne 0) { throw 'Tools publication failed' }

foreach ($vmss in $vmssNames) {
    pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup `
        -VmssName $vmss -Action install -ContainerName $container `
        -ToolsBlobName $blobName -Verbose
    if ($LASTEXITCODE -ne 0) { throw "Tools installation failed: $vmss" }
}
```

For an approved canary or retry of one failed node:

```powershell
pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup `
    -VmssName $vmss -VmNames vm0 -Action install `
    -ContainerName $container -ToolsBlobName $blobName -Verbose
```

`install` fetches the archive, extracts it, and runs the downloaded updater in
copy-only mode. It updates manifest-mapped destinations but does not execute
dependency installation, rebuild applications, or restart running servers.
Configurations remain available in the downloaded tools tree where appropriate.

Use `-Action deploy` instead only when the full manifest workflow is requested.
It fetches the archive and runs setup/build steps, potentially changing networking,
storage setup, and installed revisions. Review `manifest.json` first; its build
branches may differ from the experiment's pinned source. Run any explicit pinned
rebuilds after full deployment, not before.

Verify every expected node: successful download/extraction, matching relevant file
hashes in the guest tools tree and manifest-mapped destinations, expected executable
permissions, and successful updater output. Use read-only SSH inspection as needed;
it is verification, not a replacement installation mechanism. Missing source files
can be reported as skipped by the updater, so banners and exit status alone are
not proof that all requested files were installed.

## 3. Provision VMSS when requested

For a new environment, the order is shared resources/RBAC, publish tools, create
VMSS, then verify provisioning. Reuse existing resources unless creation or changes
are requested. The manager can stage missing default infrastructure parameters;
explicit parameter files are not automatically overwritten.

Prepare an absolute Bicep parameters-file path with the approved `vmssName`,
instance count, VM size, region/zone placement, and networking inputs. Relative
`-ParametersFile` and `-TemplateFile` paths resolve against `02-platform`, not the
workstation's current directory. `-DeploymentName` names the ARM deployment record;
`-VmssName` is not a create-time override of the Bicep `vmssName` parameter.

```powershell
pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup -Action create `
    -DeploymentRole $deploymentRole -DeploymentName $deploymentName `
    -ParametersFile $parametersPath -ContainerName $container `
    -ToolsBlobName $blobName -GrantStorageAccess
```

`-DeploymentRole` is `server` or `client`. `-GrantStorageAccess` requires active,
unrestricted Owner on the resource group, activated manually through Azure Portal
PIM; without it, an administrator must grant the VMSS identity Reader access.
The wrapper confirms the Azure context interactively. Do not invent `-NonInteractive`
or a create-time dry-run flag, bypass confirmations, or use `-Force` as approval.

Verify ARM success, the actual VMSS name/count/size, every instance's provisioning,
authenticated SSH, and completed cloud-init on Linux. SSH availability alone does
not mean setup/builds finished. Check tools, installed binaries, and provisioning
logs before marking nodes ready.

## 4. Update repositories and rebuild software

| Intent | Manager action | Meaning |
| --- | --- | --- |
| Update source only | `refresh` | Pull all manifest-listed repositories; no application rebuild |
| Update and build one system | `rebuild -System ...` | Pull/build according to the manifest |
| Build an exact revision | `rebuild -System ... -Ref ...` | Fetch and hard-reset the selected system's checkout, then build |
| Build existing remote changes | `rebuild -System ... -NoPull` | Build the existing checkout without fetching/resetting it |

Supported manager build systems are `garnet`, `resp-bench`, `valkey`, and `memtier`;
do not infer support from the broader guest `build.ps1` interface. `resp-bench`
uses the Garnet repository. `-Ref` is valid only for `rebuild` and takes precedence
over `-Force`/`-NoPull`. `-Force` can discard remote changes and is not required
alongside `-Ref`.

If requested to deploy local Garnet changes, first review the exact source diff
and applicable session Git permissions. When source publication is authorized,
create a scoped `<username>/...` branch if needed, commit only approved files, push
without force, and verify the remote branch resolves to the intended full commit
SHA. Do not assume uncommitted changes exist on nodes or are included in a push.
If publication is not authorized, use an existing reachable revision or stop
before publishing. Do not create an issue or PR unless requested.

Prefer the full published commit SHA over a moving branch name for reproducibility.
Confirm the node's configured Git remote can fetch that revision; `-Ref` does not
change repository remotes or grant access to a private fork. Obtain remote-reset
authorization and preserve relevant remote changes before using it.

```powershell
pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup `
    -VmssName $serverVmss -Action rebuild -System garnet -Ref $commitSha -Verbose
if ($LASTEXITCODE -ne 0) { throw 'Garnet rebuild failed' }

pwsh .\02-platform\manage-vmss.ps1 -rg $resourceGroup `
    -VmssName $clientVmss -Action rebuild -System resp-bench -Ref $commitSha -Verbose
if ($LASTEXITCODE -ne 0) { throw 'Resp.benchmark rebuild failed' }
```

Run builds sequentially when they share a checkout, including Garnet and
Resp.benchmark on the same VM. Verify every expected node's repository HEAD,
build completion, installed artifact path/hash and version where supported.
Rebuilds install binaries; they do not prove an already-running process uses them.
Report a required restart rather than silently restarting a cluster.

For `refresh`, inspect each repository's output and final revision: commands are
joined with semicolons, so a later repository can mask an earlier pull failure.
Do not use a broad refresh after pinning a build unless its source changes are
intended and recorded.

## 5. Power operations and handoff

Use manager `start`, `stop`, or `restart` only on approved VMSS. These are
fire-and-forget Azure requests: verify actual instance states afterward.
`stop` deallocates compute and can destroy ephemeral local NVMe data; it is not
the same as stopping Garnet. `restart` targets failed-provisioning instances,
not an unconditional rolling restart. VM subsets are not supported for these
actions. Use `push-keys` only for an explicitly requested access update.

Record operation scope, timestamps, requested action, source/bundle identity,
expected and observed inventories, per-node revisions/artifacts/file verification,
exit status, duration, and log paths. These are assistant-maintained records,
not native manager exports or new command-line flags. Preserve failures and mark
partial rollouts explicitly; retry only approved failed targets with the same
bundle/revision after addressing the cause.

Return the record path and a compact VMSS/VM/action/revision/status table. Publish
`ready` only when every required node is verified. Hand ready nodes to
`deploy-declarative-cluster`; do not create the cluster, load data, run benchmarks,
deallocate resources, or publish results as an implicit follow-up.
