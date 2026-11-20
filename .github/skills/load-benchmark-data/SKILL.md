---
name: load-benchmark-data
description: Load a specified amount of data per primary instance using Resp.benchmark offline or ClusterBench mode, verify the loaded keyspace, and hand it to a workload skill. Use for preload, seed, or fast-load requests; do not deploy clusters or run measured workloads.
---

# Load benchmark data

Read `.github\skills\run-declarative-experiment\references\handoff-contracts.md`,
`benchmark\Azure.benchmark\03-workload\README.md`, and the selected native options.
This stage loads and verifies data; it does not deploy or recreate a cluster.

## Establish the dataset

1. Consume the deployment record from `deploy-declarative-cluster`, an explicit
   record path, or equivalent verified user-provided endpoint/topology information.
   Check live deployment identity and health. Never assume an old endpoint still
   identifies the same deployment.
2. Require the data amount per primary process, key/value sizes, size basis, byte
   units, and loader choice. Replicas receive copies through replication, not
   independent loads. Distinguish value payload, keys-plus-values, and resident
   memory. Derive and report key counts and rounding using the shared contract;
   include the total across all primary instances. Check per-process memory limits,
   aggregate VM capacity, and buffer/record overhead before writing. Do not rely on
   eviction to make an oversized requested dataset fit.
3. Establish an empty namespace or an authorized compatible existing keyspace.
   Do not flush, recreate, or overwrite unrelated data without approval. Use a
   small smoke dataset before the requested large load, without changing the
   requested key format or client behavior. Publish distinct dataset records;
   a smoke record must not be presented as completion of the full load.

## Select a compatible loading mode

`ClusterBench` is a mode of the `Resp.benchmark` executable, not another binary.
Choose native options based on the actual topology:

| Target | Mode and constraints |
| --- | --- |
| Standalone server | Ordinary offline RESP; optional supported `FastLoad: true` |
| Cluster with one slot-owning primary covering all 16384 slots | Ordinary offline RESP with single-key SET loading (`LSet: true`), or ClusterBench |
| Cluster with multiple slot-owning primaries | ClusterBench with shard-directed keys; optional `FastLoad: true`; do not send ordinary untagged keys directly to individual nodes |

- `--fast-load`/`FastLoad` supports offline network RESP and ClusterBench string
  loading, not online mode or arbitrary operations. ClusterBench preserves its
  shard-tagged keys, uses `LoadThreads` as total loading concurrency across shards,
  and uses `BatchSize` for preload batching. Its default MSET is safe because each
  shard's keys share a hash tag; `LSet: true` instead pipelines single-key SETs.
  Ordinary RESP loading into a cluster still needs `LSet: true`: one primary does
  not make cross-slot MSET valid. Explain incompatible fast-load requests instead
  of silently ignoring the flag.
- Current offline RESP starts IDs at zero and generates padded decimal keys.
  ClusterBench uses shard-specific hash tags and base-62 suffixes. The following
  workload must reproduce the same key bytes, not just the same numeric range.
  Check effective length defaults, generator capacity, and integer limits first.
- ClusterBench's `DbSize` is per primary shard. It uses one value for all shards;
  do not claim heterogeneous per-instance counts are supported by that option.
  Its default non-worker-pool loader partitions with integer division: require
  exact coverage/divisibility or an approved fixed-worker-pool load profile.
  Fast-load covers the full range even when counts do not divide evenly.
- Do not invent support for arbitrary offsets, custom prefixes, or per-node
  ranges absent from current options. Identify a genuine tooling gap before
  proposing code; do not create a replacement loader or coordinator.

## Load through the existing declarative benchmark runner

Copy the shared benchmark declaration and native profile into the artifact
directory, fixing `InstanceConfig` paths. Use `System: "Resp.benchmark"`,
`RunTime: 0`, `SkipLoad: false`, a supported string operation, the correct
`ClusterBench` mode, and the calculated `DbSize`. Set optional `FastLoad`/`LSet`
only where supported. Inspect `Program.cs` and `Options.cs` if behavior is unclear.

Choose one declared loader client unless the existing implementation demonstrably
partitions work across clients. Repeating the same load on multiple clients does
not create disjoint datasets. Each declared client VM runs one process.

Resolve variables from the approved plan; run from `benchmark\Azure.benchmark`:

```powershell
pwsh .\03-workload\benchmark.ps1 -Definition $loadDefinitionPath `
  -ResourceGroup $resourceGroup -VmssName $clientVmss `
  -TargetVmssName $serverVmss -NonInteractive -DryRun

pwsh .\03-workload\benchmark.ps1 -Definition $loadDefinitionPath `
  -ResourceGroup $resourceGroup -VmssName $clientVmss `
  -TargetVmssName $serverVmss -NonInteractive -Verbose
```

`RunTime: 0` belongs in the native profile. Do not pass benchmark options or the
RESP `SkipLoad` setting as invented outer-runner flags. Honor required TLS.
Use the existing bounded load path, not a fully materialized large workload.

## Verify and hand off

Require successful writes and exit status, per-primary cardinality/domain
evidence, sampled GET hits with expected lengths, and replica catch-up. Do not
trust a loading banner or DBSIZE alone. Record actual generator inputs and
prefixes; never fabricate verification or count requested keys as verified.

Publish the dataset record defined in the shared contract. Return its absolute
path and a table of instance, requested bytes/basis, effective key/value sizes,
verified key count, and `[startId, endIdExclusive)` range. Pass that exact path
implicitly to `run-benchmark-workload` when continuing the same experiment.
On failure, retain evidence and a non-verified status; do not proceed to measurement.
