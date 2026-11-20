# AzureBench

Automated deployment of benchmarking environments on Azure using VMSS (Virtual Machine Scale Sets).

The repo is organized into three layers, each with its own README containing the detailed reference:

| Layer | Folder | Responsibility |
| --- | --- | --- |
| 1. Resources | [`01-resources/`](01-resources/README.md) | One-time infrastructure: VNet/NSG/subnets, proximity placement, Key Vault + SSH keys |
| 2. Platform | [`02-platform/`](02-platform/README.md) | VMSS deployment (bicep + cloud-init) and lifecycle management |
| 3. Workload | [`03-workload/`](03-workload/README.md) | Cluster start/stop and benchmark execution over SSH |
| VM assets | [`02-platform/tools/`](02-platform/tools/) | Guest-side scripts/config packaged into `tools.tar.gz` and delivered into the VMs (`bootstrap/`, `cluster/`, `bench/`, `config/`) |

## Prerequisites

- Azure CLI (`az`) logged in
- PowerShell 7+
- A resource group (you provide its name, or the script offers to create one)
- SSH key pair for **intra-VMSS** access (VM-to-VM within a scale set, e.g. `id_ed25519_vmss`)
- SSH key pair(s) for **inter-VMSS** access (your desktop → VMs, e.g. `id_ed25519_user`)

## First-time setup: SSH key manifest

The only per-user configuration is your SSH key manifest,
`01-resources/security/manifest.json`. It is **git-ignored** so your personal key
names are never committed; the tracked `manifest.template.json` is its source.

Before your first deploy, create it with the helper (prompts for your key names):

```powershell
pwsh .\01-resources\security\initialize-manifest.ps1
```

Or copy the template and edit it by hand:

```powershell
Copy-Item .\01-resources\security\manifest.template.json .\01-resources\security\manifest.json
# then edit userKeys / vmKeys — see 01-resources/README.md
```

If you skip this, `deploy-common-resources.ps1` seeds `manifest.json` from the
template on first run and stops so you can fill it in. Deploy scripts refuse to
run while the manifest still contains placeholder values.

## Quick Start

Storage uses Entra ID only (Shared Key/SAS disabled). See [README-RBAC.md](README-RBAC.md)
for the roles and PIM elevation needed to publish tools and grant VMSS storage
access, and run `01-resources/validate-storage-rbac.ps1 -rg <rg>` to verify them.

```powershell
# 1. Deploy infrastructure (network + storage + Key Vault + keys)
# See 01-resources/README.md.
pwsh .\01-resources\deploy-common-resources.ps1 `
  --rg <resource-group> `
  --location <region>

# Example:
pwsh .\01-resources\deploy-common-resources.ps1 `
  --rg testrg `
  --location southcentralus

# 2. Manually activate Owner on the resource group in Azure Portal PIM, then grant
# publisher access. See README-RBAC.md. This grant persists after PIM expires.
pwsh .\01-resources\grant-perms.ps1 -rg testrg

# Publish the tools bundle before creating any VMSS
# This requires the storage account from step 1. VM provisioning cannot fetch
# /home/guser/tools when tools.tar.gz has not been uploaded. Shared Key is disabled,
# so the uploader needs Storage Blob Data Contributor on the account or container.
pwsh .\02-platform\manage-vmss.ps1 `
  --rg testrg `
  --action publish-tools

# 3. Deploy server and client VMSS
# See 02-platform/README.md. DeploymentName identifies the Azure deployment
# record; the VMSS resource name comes from the vmssName Bicep parameter.
# -GrantStorageAccess gives the VMSS managed identity Storage Blob Data Reader so
# instances can download the tools bundle; this script requires active
# Owner on the resource group (manually activated through Azure Portal PIM).
pwsh .\02-platform\manage-vmss.ps1 `
  --rg testrg `
  --action create `
  --deploymentrole server `
  --deploymentname server-deployment `
  --grantstorageaccess

pwsh .\02-platform\manage-vmss.ps1 `
  --rg testrg `
  --action create `
  --deploymentrole client `
  --deploymentname client-deployment `
  --grantstorageaccess

# Alternatively, deploy the VMSS directly through Azure CLI:
az deployment group create --resource-group <rg> --template-file 02-platform\vmss.bicep `
  --parameters @02-platform\vmss-parameters.json --parameters vmssName=<server-name> deploymentRole=server instanceCount=<n> storageAccountName=<storage> grantStorageAccess=true
az deployment group create --resource-group <rg> --template-file 02-platform\vmss.bicep `
  --parameters @02-platform\vmss-parameters.json --parameters vmssName=<client-name> deploymentRole=client instanceCount=<n> storageAccountName=<storage> grantStorageAccess=true

# 4. Set up and start Garnet on the server VMs
# serverhost identifies the coordinator VM. This example starts one Garnet
# instance per VM with a clean deployment and the Garnet cache configuration.
# See 03-workload/README.md for additional systems and cluster options.
pwsh .\03-workload\cluster.ps1 `
  --serverhost vm0.server16core.southcentralus.cloudapp.azure.com `
  --clean `
  --icount 1 `
  --system garnet `
  --action start `
  --conf 02-platform/tools/config/garnet/garnet-cache.conf

# To start Garnet with TLS instead, add --tls and use:
# --conf 02-platform/tools/config/garnet/garnet-cache-tls.conf

# For a diskless cluster, use --icount 1 and:
# --conf 02-platform/tools/config/garnet/garnet-cluster-diskless.conf
# mcluster.ps1 sizes LogMemorySize as floor(VM RAM * 0.8) minus the 1 GiB AOF.
# Storage and metadata use null devices; diskless replication is enabled.
# Runtime logs go to /dev/shm (verified tmpfs); config staging still writes files.
# Shipping and replay lag are each bounded to 256 MiB to throttle slow replicas
# before the AOF buffer wraps. This is volatile storage, not durable replication;
# restart or replica disconnection can require a full sync.

# 5. Run benchmark from client VMs -> see 03-workload/README.md
pwsh .\03-workload\bench\resp-bench.ps1 `
  --configfile .\03-workload\bench\bench-cluster.conf `
  -ClientHosts vm0.myclient.example.com
```

RESP workload `.conf` files are native JSON consumed by `Resp.benchmark` itself;
SSH placement stays outside them. Memtier keeps its key=value format.

### Declarative alternative to steps 4-5

For a single VMSS with three VMs, the supplied templates declare `vm0` as primary,
`vm1` as replica, and `vm2` as benchmark client. Review the templates and their
referenced configurations before running. **`create` cleans existing data on the
declared server instances.**

```powershell
# Create the declared cluster, then run one benchmark instance on vm2.
pwsh .\03-workload\cluster.ps1 --action create `
  --definition .\templates\garnet\cluster-explicit.json `
  --rg <resource-group> --vmssname <vmss-name>

pwsh .\03-workload\benchmark.ps1 `
  --definition .\templates\benchmark-cluster.json `
  --rg <resource-group> --vmssname <vmss-name> --verbose
```

Omit `--vmssname` to select interactively from the resource group's VMSS.
Server templates live under `templates/garnet/` and `templates/valkey/`.
The shared benchmark templates at `templates/` work with either server.
Valkey has `cluster-single-process.json` for one process per VM and
`cluster-per-core.json` for `"count": "nproc"` (one pinned process per available
logical CPU). Both are runnable with the updated VM tools.
See [declarative cluster definitions](03-workload/README.md#declarative-cluster-definitions)
and [declarative benchmarks](03-workload/README.md#declarative-benchmarks) for
template schemas, separate client/server VMSS, dry runs, stop commands, and
configuration migration.

For a two-primary diskless cluster, multi-GB single-key SET preload, and measured
slot transfers, see the [migration experiment](experiments/migration/README.md).

> **VM provisioning takes time:** A newly created VMSS instance may accept SSH before
> cloud-init has finished downloading and installing the tools bundle. Wait for
> provisioning to complete before starting cluster or benchmark operations. On an
> instance, use `cloud-init status --wait` and confirm `/home/guser/tools` exists.

**What you need:**

- 2 VMSS groups: servers (run the storage system) and clients (run the benchmark workload)
- All VMs share an accelerated networking subnet for low-latency data traffic
- A management subnet with public IPs for SSH access from your desktop

**Workflow:** Deploy infra → publish tools → provision VMs → start cluster → run benchmark → collect results.

> **⚠️ Azure VPN:** Steps 4–5 (and VMSS management) run locally and SSH into VMs by their public Azure hostnames — you must be connected to the Azure VPN for those to reach the VMs.

For detailed options, actions, and configuration of each step, follow the per-folder README linked in the table above.
