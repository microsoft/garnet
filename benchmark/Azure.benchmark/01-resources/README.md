# 01 - Resources Declaration

One-time deployment of the shared Azure resources the benchmarking environment depends on. Run this layer **first**; the VMSS platform and workload layers consume its outputs.

## Scope

| Concern | Resource |
|---------|----------|
| Networking | VNet, subnets (management + accelerated), NSG |
| Placement | Proximity Placement Group |
| Storage | Storage account + blob container (`node` tarball delivery) |
| Secrets | Key Vault + SSH/TLS key material |

## Contents

| Path | Purpose |
|------|---------|
| `deploy-common-resources.ps1` | Deploys network (NSG, VNet, proximity group), storage (storage account), and security (Key Vault + SSH keys) resources, and generates the root `vmss-parameters.json` |
| `validate-storage-rbac.ps1` | Summarizes Storage RBAC readiness for the active Azure CLI identity and VMSS managed identities; read-only unless `-TestWriteAccess` is supplied |
| `network/network.bicep` | Network infrastructure template |
| `network/network-parameters.json` | Network deployment parameters |
| `storage/storage.bicep` | Storage account + blob container template (deterministic name, `app=azurebench` tag for discovery) |
| `security/keyvault.bicep` | Key Vault deployment template |
| `security/tls-certificate-utils.ps1` | Generates the benchmark CA/server/client certificates and idempotently uploads them to Key Vault |
| `security/keyvault.json` | Key Vault deployment parameters |
| `security/manifest.template.json` | Tracked template for the SSH key manifest |
| `security/initialize-manifest.ps1` | Helper that creates `manifest.json` from the template and fills in your key names |
| `security/manifest.json` | SSH key declarations (`basePath`, `userKeys`, `vmKeys`); per-user, git-ignored, seeded from the template |
| `security/*.pub` | Personal + VMSS public keys (git-ignored) |

## Usage

```powershell
# Deploy all shared resources (network + storage + Key Vault + keys; writes ../vmss-parameters.json)
.\01-resources\deploy-common-resources.ps1
```

## Deploy Common Resources

```powershell
.\01-resources\deploy-common-resources.ps1
```

Creates NSG, VNet, a proximity placement group, a storage account, and a Key Vault (copying the manifest public keys into `security/` and uploading the VMSS private key as secret `vmss-ssh-private`). It also generates a private benchmark CA plus role-specific server/client certificates and uploads the complete set to Key Vault. Existing enabled certificate secrets with matching, unexpired metadata are reused; missing, disabled, mismatched, or near-expiry sets are regenerated as one consistent bundle. Local certificate files are written under the git-ignored `security/tls/` directory. Use `-RotateTlsCertificates` to force rotation.

Storage disables Shared Key authorization and local users. This phase creates no role assignments and does not require `Microsoft.Authorization/roleAssignments/write`. Existing accounts are also hardened on `deploy`; this intentionally invalidates their account-key-signed SAS consumers. Migrate running instances before redeploying shared resources. Auto-generates `vmss-parameters.json` (written to `02-platform/`) with resource IDs. Storage and Key Vault names are discovered later by tag / resource-group lookup.

## Validate Storage RBAC Readiness

```powershell
# Read-only validation: active identity, management permissions, blob read access,
# Shared Key state, and every VMSS managed identity's blob-read role.
.\01-resources\validate-storage-rbac.ps1 -rg <resource-group>

# Also validate publisher write/delete access with a temporary blob.
.\01-resources\validate-storage-rbac.ps1 -rg <resource-group> -TestWriteAccess
```

The validator discovers the `app=azurebench` storage account by default. Pass
`-StorageAccount <name>` when the resource group contains no tagged account or when
you want to validate a different account. It exits nonzero when a required RBAC or
data-plane check fails. `Create role assignments` requires Role Based Access Control
Administrator, User Access Administrator, or Owner at the storage or resource-group
scope (for example via PIM). `Entra blob read/list` requires a Storage Blob Data role
for your identity; creating the account or Owner/Contributor does not grant it. The
optional write test uses a unique blob under `rbac-validation/` and
deletes it before returning.

## Validate Storage RBAC Readiness

```powershell
# Read-only validation: active identity, management permissions, blob read access,
# Shared Key state, and every VMSS managed identity's blob-read role.
.\01-resources\validate-storage-rbac.ps1 -rg <resource-group>

# Also validate publisher write/delete access with a temporary blob.
.\01-resources\validate-storage-rbac.ps1 -rg <resource-group> -TestWriteAccess
```

The validator discovers the `app=azurebench` storage account by default. Pass
`-StorageAccount <name>` when the resource group contains no tagged account or when
you want to validate a different account. It exits nonzero when a required RBAC or
data-plane check fails; warnings include SFI Shared Key state that has not yet been
remediated. The optional write test uses a unique blob under `rbac-validation/` and
deletes it before returning.

### Actions

| Action | Command | Description |
|--------|---------|-------------|
| `deploy` (default) | `.\01-resources\deploy-common-resources.ps1` | Deploys shared resources (network, storage, Key Vault + SSH/TLS material) and generates `vmss-parameters.json`. Reuses existing resources while enforcing storage hardening and renewing TLS certificates when needed |
| `stage` | `.\01-resources\deploy-common-resources.ps1 -Action stage -rg <rg>` | Queries existing network resources, copies the manifest-declared public keys from `basePath` (normally `%USERPROFILE%\.ssh`) into the git-ignored `security/` cache, and generates `vmss-parameters.json` (no Azure deployment) |

> **`-Region` (optional):** By default the deploy action uses the resource group's own location (`az group show`). Pass `-Region <region>` to deploy the shared resources (NSG, VNet, proximity group, storage account) into a specific region, e.g. `.\01-resources\deploy-common-resources.ps1 -rg garnet-bench-eastcan -Region canadaeast`. The chosen region is written to `vmss-parameters.json` so the VMSS inherits it. Azure resource locations are **immutable** — if the NSG/VNet/PPG already exist in a different region, delete them first, then redeploy. The region must also be listed in the `@allowed` set in `network/network.bicep` and `storage/storage.bicep`.

The VNet contains these subnets:

| Subnet | Prefix | Purpose |
|--------|--------|---------|
| `garnet-subnet` | 10.5.0.0/17 | Management — public IPs, SSH access from corpnet |
| `garnet-acc-subnet` | 10.5.128.0/17 | Data plane — accelerated networking for all VMSS |

Both server and client VMSS share the accelerated networking subnet. Peer discovery uses hostname prefixes to distinguish VMSS membership.

## Configure SSH Keys and Key Vault

`security/manifest.json` declares your SSH key names and base path. It is
**git-ignored** (per-user); the tracked `security/manifest.template.json` is its
source. Run the helper to create and fill it interactively:

```powershell
pwsh .\security\initialize-manifest.ps1
```

Or copy the template and edit it by hand (or just run `deploy-common-resources.ps1`,
which seeds `manifest.json` from the template on first run and stops so you can
fill it in):

```powershell
Copy-Item security\manifest.template.json security\manifest.json
```

```json
{
    "basePath": "%USERPROFILE%\\.ssh",
    "userKeys": ["id_ed25519_user"],
    "vmKeys": "id_ed25519_vmss"
}
```

- **`userKeys`** — your personal keys for SSH access into VMs (public keys deployed to `authorized_keys`)
- **`vmKeys`** — the VMSS inter-node key (public key deployed to VMs, private key uploaded to Key Vault for VM-to-VM SSH)

The Key Vault and SSH key material are provisioned as part of `deploy-common-resources.ps1` (see [Deploy Common Resources](#deploy-common-resources)): it copies the manifest `.pub` files into `security/`, deploys the Key Vault, and uploads the `vmKeys` private key as secret `vmss-ssh-private`. All steps are idempotent.

Downstream deployments discover the Key Vault dynamically (by resource group / `app=azurebench` tag), so the vault name is **not** persisted to `manifest.json` or `vmss-parameters.json`:

- **VMSS creation** — `02-platform/manage-vmss.ps1 -Action create` inline-discovers the Key Vault and resolves public keys from the manifest `basePath` (normally `%USERPROFILE%\.ssh`), using `security/*.pub` only as a fallback cache.
- **Pushing keys to live instances** — `02-platform/manage-vmss.ps1 -Action push-keys -VmssName <name>` writes the `security/*.pub` keys to running instances' `authorized_keys` via `az vmss run-command` (no redeployment). *(This replaces the former `deploy-keys.ps1 -Action update`.)*

### Key Vault Naming

Vault names are auto-generated as `kv-{yyyyMMddHHmmss}` to avoid global name collisions and tagged `app=azurebench` for discovery. If a soft-deleted vault with the same name exists, the script attempts to purge it. An existing tagged vault in the resource group is reused instead of creating a new one.

### Tools tarball delivery

Shared Key authorization is disabled, so deployment no longer generates the tools SAS
or the `tools-sas-url` Key Vault secret, and `refresh-sas` has been removed.
`02-platform/manage-vmss.ps1 -Action publish-tools` uploads `tools.tar.gz` with Entra
auth (requires Storage Blob Data Contributor). VMSS instances download it with their
managed identity, which needs Storage Blob Data Reader; grant it with
`manage-vmss.ps1 -Action create -GrantStorageAccess` (requires active Owner on the
resource group under this workflow's policy).

After deploying shared resources, manually activate Owner on the resource group in Azure
Portal PIM and run `01-resources/grant-perms.ps1 -rg <rg>`. It grants the deployer
Storage Blob Data Owner on the `tools` container and verifies upload/delete access,
so later publishing does not need elevation. It exits with manual instructions
if Owner access on the resource group is not active; it never activates PIM itself. See
[RBAC and manual elevation](../README-RBAC.md).

## Region / Location Handling

No script requires a standalone `-Location` parameter. The region is determined once and propagated:

| Script | Behavior |
|--------|----------|
| `deploy-common-resources.ps1` | Prompts for region only when creating a **new** resource group; otherwise reads it from the existing RG via `az group show`. Accepts an optional `-Region <region>` override (see [Deploy Common Resources](#deploy-common-resources)). The Key Vault inherits the same region |
| `02-platform/vmss.bicep` | Receives `location` from `vmss-parameters.json` (written by `deploy-common-resources.ps1`) |

In short: set the region when you create the resource group and everything else inherits it. Use `-Region` on `deploy-common-resources.ps1` only when you need the shared resources in a region different from the resource group's own location.

## Notes on paths after the refactor

- `vmss-parameters.json` is intentionally written to **`02-platform/`** (next to `vmss.bicep`, which consumes it), not to this folder. It is the hand-off artifact from this resources layer to the VMSS platform layer.
- `security/manifest.json` is resolved by scripts in other layers (`03-workload/cluster.ps1`, `02-platform/manage-vmss.ps1`, `03-workload/bench/*`) via the `01-resources/security/manifest.json` path.
