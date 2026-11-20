---
name: run-benchmark-workload
description: Run a user-configured Resp.benchmark or ClusterBench workload against a verified loaded dataset, preserving its exact keyspace and skipping preload. Use for measurement or repeated workloads; do not deploy clusters or silently reload data.
---

# Run a benchmark workload

Read `.github\skills\run-declarative-experiment\references\handoff-contracts.md`,
`benchmark\Azure.benchmark\03-workload\README.md`, and the selected native options.
This stage measures an existing dataset; it does not deploy or load one.

## Resolve inputs and compatibility

1. Consume the exact dataset record returned by `load-benchmark-data` when continuing
   the same experiment. Otherwise accept its explicit path or equivalent user-
   specified keyspace/topology metadata. Ask when the dataset is missing or
   ambiguous; never select an unrelated latest record.
2. Read the linked deployment record and verify live identity, endpoint roles,
   slots, cardinality, and sampled hits. Require verified data; user-provided
   metadata needs fresh verification and recorded provenance before use.
3. Combine dataset constraints with the user's workload configuration. The dataset
   owns key encoding/version, prefix/hash tag, effective sizes, database, and ID
   bounds; the user controls operations, concurrency, pipeline, duration, and
   distribution within that domain. Reject conflicts unless the user explicitly
   approves a subset supported by the actual generator/options.
4. ClusterBench is the cluster-specific mode of `Resp.benchmark`; ordinary RESP
   can target standalone or a cluster with one slot-owning primary covering all
   16384 slots. Use ClusterBench for multi-primary routing. A single primary does
   not remove cross-slot MGET/MSET restrictions. Do not generate untagged direct
   requests across a multi-primary cluster.
5. Matching `DbSize` is not enough. Ordinary RESP padded decimal keys and
   ClusterBench hash-tagged/base-62 keys are not interchangeable. Do not switch
   modes merely because deployment is a cluster. Require matching generators and
   prefixes; after topology changes, rediscovery may generate different keys.
6. Check whether requested operations or modes can preserve this handoff. Ordinary
   online RESP and transaction modes currently reject `SkipLoad`; do not silently
   reload or switch modes to work around that. Never invent key-range arguments.

## Prepare and execute

Keep copied declarations/profiles and logs in the session artifact directory.
Use the shared `templates\benchmark-cluster.json` or `benchmark-standalone.json`
as appropriate; both select `System: "Resp.benchmark"`. Resolve `InstanceConfig`
correctly. Match the dataset's effective `DbSize`/key format and set native
`SkipLoad: true`, `FastLoad: false`, and a positive, bounded `RunTime`.
The outer benchmark runner's `-SkipLoad` switch is for memtier, not RESP.

Resolve client VMSS/placement separately from server VMSS. Each unique declared
client VM runs one workload instance; do not duplicate VM entries to request extra
processes. Preserve requested client implementation, thread counts, batch/pipeline,
and operation mix. Inspect effective settings, not just input JSON.

Run from `benchmark\Azure.benchmark` after resolving the approved variables:

```powershell
pwsh .\03-workload\benchmark.ps1 -Definition $workloadDefinitionPath `
  -ResourceGroup $resourceGroup -VmssName $clientVmss `
  -TargetVmssName $serverVmss -NonInteractive -DryRun

pwsh .\03-workload\benchmark.ps1 -Definition $workloadDefinitionPath `
  -ResourceGroup $resourceGroup -VmssName $clientVmss `
  -TargetVmssName $serverVmss -NonInteractive -Verbose
```

Honor required TLS. First validate a short workload with the requested client
mode and pipeline. For an end-to-end large experiment, require passed small-data
validation before scaling. Keep warmup, baseline, and measured phases distinct.
Watch client liveness, errors, redirects, and unexpected misses; stop measurement
on invalid results and report the earliest failure rather than retrying blindly.

## Report and preserve state

Return the dataset/deployment record paths, exact effective configurations and
commands, phase status, binary versions, per-client outcomes, and artifact paths.
Report throughput and latency when emitted, directional GB/s, and measured versus
the VM's aggregate theoretical network bandwidth. Compact tables may use
Kop/s | MB/s. Label estimates/missing metrics; payload bytes are not measured wire
traffic, and multiple NICs do not multiply a VM's aggregate limit.

Report whether writes, deletions, TTL, growth, or eviction changed dataset
compatibility. Do not reuse stale verification as proof for another workload.
Do not reload, redeploy, stop servers, publish results, or commit changes unless
the user requested those actions.
