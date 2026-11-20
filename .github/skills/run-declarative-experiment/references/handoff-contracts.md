# Experiment handoffs

These are assistant-authored experiment records, not new AzureBench command-line
options. Existing runners do not export or consume these manifests automatically.
Read records with JSON tooling, validate them, and translate their values into
supported declarative/native configurations. Never invent `-DatasetManifest`,
`-StartKey`, or other unsupported runner arguments.

## Storage and provenance

- Keep records, declaration/profile copies, commands, and logs in the session
  artifact directory unless the user requests repository files. Store absolute
  paths or explicitly resolve paths relative to the record containing them.
- Publish versioned `deployment.<id>.json` and `dataset.<id>.json` files only after
  their phase finishes. Write a temporary file and rename it on the same filesystem;
  never expose partially written JSON or overwrite an existing verified record.
- Every record has `schemaVersion: 1`, `kind`, a unique identity, UTC creation time,
  status, source commit/dirty-build information, binary versions/hashes when
  available, configuration paths/hashes, and evidence/log paths. Do not store secrets.
- Pass the exact record path between skills in the same experiment. For a separate
  invocation, accept an explicit path or unambiguous active-run context. Do not
  silently select the newest unrelated file. Explicit user-provided equivalent
  metadata is allowed, but must be verified and its provenance recorded.
- A record describes observed state, not a guarantee that state still exists.
  Revalidate live identity and dataset compatibility before reusing it.

## Deployment record

Use `kind: "Deployment"` and `deploymentId`. Required experiment information:

| Field | Contents |
| --- | --- |
| `status` | `ready` only after successful deployment and health checks; otherwise `failed` |
| `environment` | Resource group, server VMSS, platform, TLS, observed cluster/standalone mode |
| `clusterDefinitionPath`, `serverProfilePath` | Exact files used, with hashes |
| `savedPlanPath` | Actual tool-managed `nproc` plan path, or null when not applicable |
| `instances` | One entry per observed process, not per physical VM |
| Per instance | Stable `instanceId` such as `vm0:7000`, VMSS/VM, data-plane endpoint, role, observed node ID, slots, primary relationship, CPU assignment if applicable |
| Evidence | Commands, native output, PING/cluster/replication checks and artifact paths |

Use an endpoint-qualified `instanceId` even if a runtime's singleton display name
is only `vm0`. Include VMSS identity when VM names overlap across scale sets.
Do not treat the tool's `nproc` stop plan as a generic deployment record: that plan
has a different schema and is not emitted for every deployment.

## Dataset record

Use `kind: "Dataset"` and `datasetId`; link the verified deployment. Example below
is illustrative, not evidence that these endpoints or keys were actually loaded.
Common provenance/timestamp/configuration fields above must also be populated.

```json
{
  "schemaVersion": 1,
  "kind": "Dataset",
  "datasetId": "example-dataset",
  "deploymentId": "example-deployment",
  "deploymentRecordPath": "C:\\experiments\\example\\deployment.example.json",
  "status": "verified",
  "sizeBasis": "value-payload",
  "loaderMode": "resp-offline",
  "instances": [
    {
      "instanceId": "vm0:7000",
      "endpoint": "10.0.0.4:7000",
      "database": 0,
      "requestedBytes": 1073741824,
      "valueBytes": 1024,
      "keyspace": {
        "generator": "resp-decimal-x",
        "generatorVersion": "<source or binary hash>",
        "keyBytes": 16,
        "prefix": "",
        "startId": 0,
        "endIdExclusive": 1048576
      },
      "verifiedKeys": 1048576,
      "valuePayloadBytes": 1073741824,
      "verification": {
        "loaderExitCode": 0,
        "cardinalityMatches": true,
        "sampleReadCount": 32,
        "sampleMissCount": 0,
        "replication": "not-applicable",
        "evidencePaths": ["C:\\experiments\\example\\load.log"]
      }
    }
  ]
}
```

### Size, key identity, and verification

- Ask whether a size means value payload, keys plus values, or resident memory.
  Record byte units explicitly. For a value-payload budget `B` and value size `V`,
  use `floor(B / V)` keys for an up-to budget; report rounding. An at-least target
  needs an explicitly agreed rounding policy. Resident memory needs measured
  overhead, not this formula. Calculate the total across all primary processes.
- `startId` is inclusive and `endIdExclusive` exclusive. Logical IDs are not literal
  key bytes. Record the exact generator, version, effective key/value sizes,
  prefix/hash tag, padding/encoding, database, and applicable slot constraints.
  Never invent a generator version or claim the benchmark accepts these names.
- Current offline RESP uses decimal keys padded with `X`; its normal CLI entry
  starts at zero. Numeric-value modes can use different padding. ClusterBench uses
  shard-specific hash tags and fixed-width base-62 suffixes, with effective key
  and value lengths at least eight bytes. Record actual observed generator inputs,
  not merely requested sizes. Preserve the actual hash-tag prefix.
- Require injective key generation over the loaded range. For ClusterBench, the
  range must fit the base-62 suffix capacity after the hash-tag prefix. Check
  integer bounds and actual length behavior before loading; do not allow silent
  key collisions or claim arbitrary offsets/prefixes are supported by the CLI.
- Publish `verified` only after successful writes, matching cardinality evidence,
  successful sampled reads with expected lengths, and replica catch-up where
  applicable. Record what was checked; sampling is not an exhaustive value audit.
  DBSIZE alone cannot distinguish the loaded domain from unrelated existing keys.
  Establish an empty namespace or verify the specific domain without deleting
  pre-existing data without authorization. Failures get a non-verified record.

## Workload compatibility

The dataset governs key identity, bounds, sizes, and routing. User configuration
governs operations, concurrency, pipeline, duration, and distribution within that
domain. Reject conflicts unless the user explicitly chooses a supported subset.
Matching `DbSize` alone is not sufficient.

Before running, verify the live deployment, endpoints/roles/slots, generator and
prefix, key lengths, cardinality, and sampled hits. Recreating a cluster invalidates
its old deployment identity even when addresses are reused. After migration or
topology changes, do not assume rediscovering shards generates the same key prefix.
Check compatibility rather than silently regenerating a different keyspace.

A workload that deletes/expires keys, introduces new keys, changes sizes, or causes
eviction can invalidate the loaded dataset. Record the resulting state and do not
reuse its old verification status as proof for later runs.
