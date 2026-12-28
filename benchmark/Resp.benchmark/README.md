# Resp.benchmark

End-to-end throughput / latency benchmark for the Garnet RESP server. Drives
GET/SET/INCR/MGET/... workloads against any RESP server (Garnet, Redis, KeyDB,
Dragonfly) over TCP, or against an in-process embedded Garnet server. It is the
top of the stack: **Resp ≤ [KV](../../libs/storage/Tsavorite/cs/benchmark/KV.benchmark/README.md)
≤ [Device](../../libs/storage/Tsavorite/cs/benchmark/Device.benchmark/README.md) ≤ fio**.

Two modes:
- **Offline** (`--op X`): pre-built request batches of size `-b`, N threads loop
  `Send → CompletePending`. Reports **throughput (ops/sec)**. Use to saturate.
- **Online** (`--online`): one in-flight op per thread (`--itp K` for more),
  per-op latency in an HdrHistogram printed every 2 s. Use for **latency curves**.

Clients (`--client`): `LightClient` (default offline, zero-alloc pipeliner),
`GarnetClientSession` (default online, async pipelined, `--itp`), `GarnetClient`,
`SERedis` (for apples-to-apples vs Redis), `InProc` (embedded, no TCP — server CPU only).

## Build & run

```bash
dotnet build benchmark/Resp.benchmark/Resp.benchmark.csproj -c Release -f net10.0
dotnet build main/GarnetServer/GarnetServer.csproj -c Release -f net10.0
RB=benchmark/Resp.benchmark/bin/Release/net10.0/Resp.benchmark.dll
GS=main/GarnetServer/bin/Release/net10.0/GarnetServer.dll

dotnet $GS --port 6379 &                                        # start server
dotnet $RB --op GET --dbsize 1000000 -t 8 -b 512 --runtime 15   # offline throughput
```

Always measure on a **Release** build. `dotnet $RB --help` lists all flags.

## Native configuration files

Both standalone and `ClusterBench` modes accept `--config benchmark.conf`.
The file is a JSON object whose keys are the `[Option]` property names in
`Options.cs`, not CLI flag names:

```json
{
  "Address": "127.0.0.1",
  "Port": 6379,
  "NumThreads": [8, 16],
  "BatchSize": [512],
  "RunTime": 15,
  "Op": "GET",
  "DbSize": 1024,
  "LSet": true,
  "ClusterBench": false
}
```

Precedence is **built-in defaults < file < explicit CLI options**.
For example, `Resp.benchmark --config benchmark.conf --host 10.0.0.4 --threads 32`
overrides only the address and thread count. Boolean overrides can use
`--cluster-bench=false`; enum values are strings and collections are JSON arrays.
Use `BatchSize` in files; the CLI alias `--pipeline` remains supported.

`--config benchmark.conf --validate-config` checks option names, types and
supported features without connecting, preloading or running a workload.
It does not check connectivity, external files or every workload-specific constraint.
Unknown/duplicate keys, nulls, invalid values and CLI errors return nonzero.
`ConfigFile`, `ValidateConfig` and aliases are CLI-only, not file properties.
New native `[Option]` properties are automatically available in JSON; no separate
configuration map is required. CLI-only invocation remains supported.

## Key knobs

| Flag | Default | Controls |
|---|---|---|
| `--op` | `GET` | Op to benchmark (offline): GET, MGET, INCR, SET, ZADD, ... |
| `--dbsize` | `1024` | Distinct keys (pre-loaded unless `-s`). |
| `--valuelength` | `8` | Value bytes (use `--keylength 16 --valuelength 96` = 128 B record for KV/Device parity). |
| `-t` | `1,2,4,8,16,32` | Thread-count sweep (offline). |
| `-b` | `4096` | Requests per pipeline (offline; dominant throughput knob, `1024` is a good default). Online forces `1`. |
| `--runtime` | `15` | Seconds per cell. `0` = load only (no run). |
| `-s` | `false` | Skip load — run against a pre-loaded server. |
| `--itp` | `1` | Online: in-flight ops per thread. |
| `--zipf` | `false` | Skew keys (θ=0.99) instead of uniform, including within each `--cluster-bench` shard. |

## The three scenarios

Three server setups distinguished by **where reads land**, swept over threads for
offline throughput. Scatter-gather GET (`--sg-get`, on by default) batches contiguous
pending GETs into one vectored IO — essential for the device-backed scenarios.

### 1. Memory-bound — data in RAM

Default server; the dataset fits in the in-memory log, so reads never touch a device.

```bash
dotnet $GS --port 6379 &
dotnet $RB --op GET --dbsize 16777216 --valuelength 100 --runtime 0   # load 16 M × 100 B
dotnet $RB -s --op GET --dbsize 16777216 --valuelength 100 -t 1,2,4,8,16,32 -b 1024
```

### 2. NVMe storage-bound — reads hit real disk

Tier the store with a tiny memory log so ~99.9% of a 100 M dataset is on NVMe and
every GET is a random device fetch. Use **100 M × 128 B** records (`--keylength 16
--valuelength 96`, matching the KV/Device benchmarks — 128 B records read over the
array's 512 B sectors). Reference host: **8×NVMe RAID-0** (`/raid`, `fio` random-read
ceiling ≈ **8.24 M IOPS at 4 K** / **8.20 M at 512 B** — the array is IOPS-bound, so
block size barely moves it); Garnet sustains **~7.3 M** end-to-end (≈ 89% of `fio`).

```bash
DATA=/raid/garnet; mkdir -p $DATA
# Server pinned to NUMA node 0, client driven from node 1:
numactl --cpunodebind=0 --membind=0 dotnet $GS --port 6379 --bind 127.0.0.1 \
  --memory 16m --page 4m --segment 1g --index 8g --storage-tier --logdir $DATA \
  --device-type Native --device-io-backend Libaio --logger-level Warning &
numactl --cpunodebind=1 --membind=1 dotnet $RB --op MSET --dbsize 100000000 \
  --keylength 16 --valuelength 96 --client LightClient --load-threads 32 -b 4096 --runtime 0
numactl --cpunodebind=1 --membind=1 dotnet $RB -s --op GET --dbsize 100000000 \
  --keylength 16 --valuelength 96 --client LightClient -t 8,32,48,64 -b 1024 --runtime 12
```

**Check the load before trusting the GET numbers.** A key that was never written is
answered from memory without touching the device, and a miss is ~30× cheaper than a
disk read, so a partial load silently inflates the result — an unloaded store reports
>150 M ops/sec on this host. Confirm the `MSET` step reports ~100 M ops in its
`[Total time]` line; the [generator script](scripts/nvme-raid0-matrix.sh) enforces this.

| backend | NUMA | t=8 | t=32 | t=48 | t=64 |
|---|---|---|---|---|---|
| Libaio | srv node-0 / cli node-1 | 1.82 M | 5.70 M | 6.97 M | **7.06 M** |
| Libaio | no pin | 1.38 M | 5.09 M | 5.72 M | 5.57 M |

> `Libaio` (the Linux default) is shown here for a quick look. For the full
> backend × pin matrix — including `Uring` on out-of-box defaults, which reaches a
> slightly higher peak — see [Sample results](#sample-results--8-nvme-ssd-raid-0) below.

- `--index 8g` for 100 M keys (default 128 m → 3–4× slowdown from hash chains).
- Peak is in the **t=48–64** band: the RESP server's pipelined client connections drive
  in-flight depth through the server's own network + completion threads, so throughput
  keeps climbing well past the raw device's t=32 peak before queueing costs take over.
- **NUMA pinning matters most here** (stateful server): pinning the server to node 0
  and the client to node 1 lifts t=48 from 5.72 → 6.97 M and t=64 from 5.57 → 7.06 M.
- **`Libaio`** is the Linux default and needs no ring tuning. **`Uring`** now auto-sizes
  its ring count to `min(2 × cores, 64)` — decoupled from `--device-completion-threads` —
  so it is competitive with libaio out of the box; use **`--device-io-contexts N`** to set
  the ring count explicitly (at or above your connection count) for very high concurrency
  (see [Device Tuning](https://microsoft.github.io/garnet/docs/dev/device-tuning) and the
  [Device README](../../libs/storage/Tsavorite/cs/benchmark/Device.benchmark/README.md#nvme-storage-bound)).
- Capacity knobs are left at their defaults above; add `--device-completion-threads 8
  --device-throttle-limit 4096` to hand-tune. `--device-throttle-limit 4096` suits this
  array; lower to 512/128 on a single/SATA disk.

### 3. Memory-device-bound — reads hit the in-RAM device

Same tiered server, but the syscall-free `LocalMemory` device: the full RESP +
pending path with **zero disk latency** (the software ceiling; matches the
[KV](../../libs/storage/Tsavorite/cs/benchmark/KV.benchmark/README.md#the-three-scenarios)
and [Device](../../libs/storage/Tsavorite/cs/benchmark/Device.benchmark/README.md#memory-device-bound-localmemory)
LocalMemory runs). Replace the device flags in (2) with:

```bash
  ... --device-type LocalMemory --device-completion-threads 4 --device-throttle-limit 512 ...
```

Reference (10 M × 100 B, t=16): **~2.7 M ops/sec** at `-b 1024`, **~3.7 M** at `-b 256`.

## Sample results — 8× NVMe SSD RAID-0

Full **scenario 2** GET throughput matrix on **out-of-box device defaults** — only `--storage-tier`
and `--device-io-backend` are set; `--device-completion-threads`, `--device-throttle-limit`, and
`--device-io-contexts` are left at their server defaults, so this is what an operator gets with zero
device tuning. Median of 3 passes per cell.

**Host** — 2× Intel Xeon Platinum 8480CL (56 cores × 2 threads/socket, 224 logical CPUs, 2 NUMA nodes),
~2 TB DDR5; **8× Kioxia KCM6DRUL3T84** 3.84 TB PCIe-Gen4 NVMe in Linux `md` RAID-0 (`/dev/md1`, 512 KB
chunks, ext4, ≈28 TB); Ubuntu 24.04.4 LTS, kernel 6.8.0-136, .NET 10.0.302; `fs.aio-max-nr` = 4194304.
`fio` random-read ceiling on this array: **8.24 M IOPS at 4 K** and **8.20 M IOPS at 512 B**
(32 jobs × QD64, io_uring, `O_DIRECT`, 8 files) — the array is IOPS-bound at these sizes, so the
ceiling is effectively block-size independent.

**Workload** — 100 M × 128 B records (`--keylength 16 --valuelength 96`) tiered onto the array
(`--memory 16m --page 4m --segment 1g --index 8g`); 100% random GET; client `-b 1024`; 12 s per cell.
The generator verifies that the load actually wrote ~100 M keys before it measures, so every cell
below is storage-bound rather than partly served as in-memory misses.

| backend | NUMA | t=8 | t=32 | t=48 | t=64 |
|---|---|---|---|---|---|
| Libaio | srv node-0 / cli node-1 | 1.82 M | 5.70 M | 6.97 M | 7.06 M |
| Libaio | no pin | 1.38 M | 5.09 M | 5.72 M | 5.57 M |
| Uring | srv node-0 / cli node-1 | 1.82 M | 6.13 M | **7.32 M** | 6.89 M |
| Uring | no pin | 1.48 M | 4.60 M | 5.55 M | 6.29 M |

- **Peak ≈ 7.3 M ops/sec** (uring, pinned, t=48) — **~89% of the `fio` ceiling** for random reads
  of the same shape (128 B records fetched over the array's 512 B sectors), driven end-to-end
  through the RESP protocol and the Tsavorite pending-read path (not raw device IO). The remaining
  gap to `fio` is the RESP + pending-read path: the raw device layer reaches ~8.4 M on this array.
- **The two backends peak at different thread counts.** Uring peaks at t=48 and eases off at t=64,
  where added client concurrency costs more in queueing than it recovers in in-flight depth; libaio
  is still climbing at t=64. Sweep the t=48–64 band rather than assuming a single best value.
- **Defaults reach the tuned peak.** Uring's smart ring-count default (`min(2 × cores, 64)` rings,
  decoupled from the 4 completion threads) sizes rings to the hardware with no flags; libaio
  needs no ring tuning. Explicit tuning (`--device-completion-threads 8 --device-throttle-limit 4096`,
  uring `--device-io-contexts 96`) moves each cell by only a few percent on this host.
- **NUMA pinning is the largest single factor** on this dual-socket box (stateful server): e.g. uring
  t=48 rises 5.55 → 7.32 M when the server is pinned to node 0 and the client to node 1. On a
  single-socket host the pin / no-pin rows converge.
- Both backends reach the same ~7 M plateau once each has its required ring config — uring leads by
  5–8% at t=32–48, libaio by ~2% at t=64 — so pick either and tune the thread count (see
  [Device Tuning](https://microsoft.github.io/garnet/docs/dev/device-tuning)).

Reproduce with the checked-in generator (needs Release builds of `GarnetServer` + `Resp.benchmark`,
`numactl`, and an NVMe / O_DIRECT mount):

```bash
DATA=/mnt/nvme/garnet benchmark/Resp.benchmark/scripts/nvme-raid0-matrix.sh
```

It sweeps both backends × pin/no-pin × threads, takes the median of `PASSES` (default 3) per cell, and
prints the Markdown table above. Override `DATA`, `THREADS`, `PASSES`, `RUNTIME`, or set
`CT` / `THROTTLE` / `URING_IOCTX` to run the explicitly tuned configuration instead of the defaults.
Generator: [`scripts/nvme-raid0-matrix.sh`](scripts/nvme-raid0-matrix.sh).

## Offline variations

```bash
dotnet $RB --op MGET --dbsize 16777216 --valuelength 8 -t 16 -b 512         # MGET (scatter-gather)
dotnet $RB --op GET  --dbsize 1000000  -v 100 -t 16 -b 1024 --client InProc # server CPU only, no TCP
dotnet $RB --op GET  --dbsize 1000000  -v 100 -t 16 -b 256  --client SERedis # apples-to-apples vs Redis
dotnet $RB --op GET  --dbsize 16777216 -v 100 -t 16 -b 1024 --zipf          # skewed keys (θ=0.99)
dotnet $RB --cluster-bench --op GET --dbsize 16777216 -t 16 -b 1024 --zipf  # skewed keys within each shard
```

### Fast cluster preload

Offline ClusterBench uses the streaming `GarnetClientSession` loader by default;
`--fast-load` is no longer required. Standalone Offline benchmarks still opt in
with `--fast-load`. Online ClusterBench retains its existing loader and mapped
keyspace.

```powershell
dotnet $RB --cluster-bench --host 127.0.0.1 --port 7000 --op GET `
  --dbsize 1000000 --keylength 12 --valuelength 1024 --load-threads 8 -b 256 --runtime 0
```

`--dbsize` remains the number of keys **per primary**. `--load-threads` bounds total
loading concurrency across all shards, independently of workload `--threads` and
worker-pool mode. Fast loading uses `--batchsize`, reuses one random payload per
loading worker, and retains ClusterBench's exact hash-tagged/base-62 key format.
It covers the entire key range, including uneven worker partitions. Key lengths
must accommodate the requested key count without suffix collisions.

Writes use MSET by default (each shard's keys share a hash tag), or pipelined SET
with `--lset`. Values must be at least eight bytes, or zero to select the eight-byte
default. Offline string modes only; `--online` is not supported with `--fast-load`.
ClusterBench also allows this preload for INCR and DEL; INCR still requires
numeric data, so use `--skipload` with an appropriately seeded dataset.
For later workloads, use `--skipload` with the same keyspace options and stable
slot ownership. Loading does not benchmark workload throughput.

## Online (latency)

Standard ClusterBench Online workloads support `--client GarnetClient` or
`--client SERedis`. LightClient and GarnetClientSession are Offline workload
clients only. This does not change standalone Online clients. Online preload may
still use LightClient internally, independently of the workload client.

SERedis supports GET, SET, INCR, and DEL with the configured operation mix and
primary/replica read routing. By default, it sends directly to the captured shard
endpoints with `NoRedirect`: slot ownership must remain static, and MOVED/ASK
replies are surfaced as errors. Opt into migration-aware routing with
`--dynamic-shards`, described below. Sharded mode pipelines
`--itp` commands per iteration; the fixed worker pool sends one command per
selected provider, or one per shard in each fan-out round.

For ClusterBench, `--use-fixed-worker-pool` makes `--threads` the total worker count
across all shards; without it, `--threads` is the worker count per shard. Add
`--use-parallel-fan-out` to have each worker send shard-specific work to every shard,
then drain all responses before starting the next round. Requests overlap across
shards without creating additional worker threads.
Azure benchmark configurations use `UseFixedWorkerPool` and `UseParallelFanOut`.

With `--cluster-bench --online`, all workers share an immutable `SlotPrefixCatalog`
with one deterministic prefix per hash slot. Each primary's `--dbsize` key indexes
are striped across its startup-owned slots in ascending slot order; subsequent
passes advance the base-62 suffix. Uniform/Zipf selection stays within that same
index domain, and Online preload uses identical keys, including uneven worker
partitions. Key lengths remain at least eight bytes; insufficient suffix capacity
is rejected before loading or starting workers.

**Migration full-slot coverage invariant:** `DbSize` is the number of keys **per
primary**, not cluster-wide. To populate every slot with this mapped key generator,
load the complete key domain on every primary and require:

```text
DbSize >= max(number of startup-owned slots on each primary)
```

Smaller datasets are valid but leave some slots empty. Covering all 16,384 slots
requires at least 16,384 keys cluster-wide; that total alone is not sufficient if
keys are unevenly distributed across primaries. Six balanced primaries need
`DbSize >= 2731`; a single primary owning all slots needs `DbSize >= 16384`.
This guarantee does not apply to the legacy single-tag-per-shard Offline loader.

This key encoding differs from the legacy single-tag-per-shard Offline and
fast-load datasets: reload using Online mode before measuring. `--skipload` can
reuse an Online dataset only with matching keyspace settings and slot ownership.
Slot selection uses the discovered startup topology unless `--dynamic-shards`
is enabled. Keep the dataset's original per-slot bounds throughout a run;
ownership changes must not redistribute or enlarge those loaded domains.

Each shard is represented by a shared `ShardInfo` containing its primary,
replicas, immutable initial slot ranges and one `IKeySource`. Primaries and replicas
use the same immutable `NodeInfo` endpoint metadata. Key sources are initialized
before providers are created, and every provider for a shard shares that source.
Replica assignment, connections, random/Zipf state and metrics remain provider-local.

ClusterBench separates generation under `DataGeneration`:
`SlotPrefixCatalog` selects deterministic prefixes and maintains their hash-slot
mapping, independently of topology; `SlotKeyEncoder` owns capacity calculations
and string `CreateKey` encoding from caller-supplied prefixes and suffix indexes,
without owning a prefix catalog or topology. Providers and workers use
`IKeySource`; the default `StaticShardKeySource` maps shard-local indexes to captured
slots, prefixes and suffixes, and owns legacy per-shard prefix selection. It assumes
slot ownership remains fixed throughout an operation and does not refresh topology.
Online and Offline use this static source by default.

`--dynamic-shards` selects `DynamicShardKeySource` for Online ClusterBench with
GarnetClient or SERedis, using GET, SET, INCR and DEL. It requires uniform sampling
(no `--zipf`). Runtime generation samples currently owned populated slots, then
keys within their immutable loaded domains. Indexed preload enumeration remains
identical to the static source. Empty sources generate no requests or completions.

The source tracks ownership using a private 16,384-entry dense slot map, reverse
indexes and a count, with a second dense map for populated slots.
Membership queries and `TryGetSlot` use volatile reads without locking or
per-call allocation. Writers use `System.Threading.Lock` to serialize duplicate-safe
add/remove operations. Additions initialize an entry before publishing the count;
removal swaps in the last slot and retains the tail entry for stale readers.
Selection may return a slot that has changed ownership; redirects repair this
staleness. Initial slot ranges remain unchanged.

`SlotOwnershipMap` resolves a MOVED endpoint to a known startup primary and
serializes the removal/addition of that single slot. Duplicate or superseded
reports do not transfer it again. Stable request generation never consults this
coordinator or takes its lock. There is no background topology polling; redirects
to newly discovered nodes or replacement primaries are rejected explicitly.

Both clients replay a redirected request at most once, retaining its original
key, operation and SET value without overwriting the destination provider's
pending request. ASK uses exclusive per-provider connections without changing
ownership; SERedis batches ASKING and the replay on a single-endpoint connection.
`--online-request-timeout-ms` (default 30000) bounds the original request and replay,
including redirect connection setup and ASKING. Second redirects, server errors,
disconnects and timeouts propagate without further retries; successful pipeline
siblings are never resent. SERedis handling recognizes its pinned 3.4 package's
rewritten `NoRedirect` errors and does not retry ordinary connection failures.

For catalog-mapped sources, one immutable `SlotKeySpace` is constructed from the
initial topology and preload configuration and shared by all sources and workers.
It owns the prefix catalog, key length and a private array of precomputed
`SlotKeyDomain` bounds for every slot, including uneven preload remainders and empty
domains. Domain entries contain only population metadata, not catalog references
or formatting state. `GetSlotKeyDomain` exposes read-only bounds, and `CreateKey`
validates the selected suffix before delegating formatting to `SlotKeyEncoder`.
Ownership changes do not resize these domains. Slot membership remains internal
to each key source; domain lookup is not part of `IKeySource`.
Runtime selection still uses the existing shard-local ordinal
distribution; dynamic ownership updates and new distribution policies are not
enabled by these hooks.

Offline request-buffer containers live in
`Workload/OfflineWorkloadBuffers.cs`, separate from key generation.

ClusterBench Offline supports GET, SET, MGET, MSET, INCR and DEL against a fixed
startup topology. All four network clients select the same finite, shared set of
prepared batches per shard (`--offline-buffer-permutations`); the run reports its
distinct prepared-key count separately from `--dbsize`. LightClient retains and
sends the prepared RESP bytes directly. GCS uses cached command arrays with its
existing void APIs and completion wait, without per-command tasks or additional
error tracking. GarnetClient and SERedis reuse prepared arguments and wait inline
for each task-returning command, rather than pipelining a batch. GarnetClient GET
uses the string-returning API, so no pooled result cleanup is needed. No keys,
values or argument arrays are generated in the measured loop.
Fan-out overlaps requests only for LightClient and GCS; task-returning clients
complete each command during the send phase.
`-b` means individual commands for GET/SET/INCR/DEL, but keys in one same-slot
command for MGET/MSET. Throughput counts keys; command counters count replies.
Replica-read variants retain the write batch's keys and carry their actual read
operation. INCR requires existing numeric values; the normal loader writes `v`
values. LightClient, GarnetClient and SERedis report command errors to the worker.
GCS assumes stable shards, discards RESP errors and uses its existing unbounded
completion wait; it is not supported in Online cluster-bench mode. TX counts
prepared RESP payload bytes; RX is measured for LightClient and explicitly estimated for other clients,
excluding client-managed/background transport traffic.

```bash
# Single-client GET latency (cleanest reading)
dotnet $RB --online --op-workload GET --op-percent 100 --dbsize 1000000 -t 1 -b 1 --runtime 30
# 50/50 GET/SET tail latency, 16 connections
dotnet $RB --online --op-workload GET,SET --op-percent 50,50 --dbsize 1000000 -t 16 --runtime 60 --client GarnetClient
# Fixed offered load: 8 conns × 64 in-flight
dotnet $RB --online --op-workload GET --op-percent 100 --dbsize 1000000 -t 8 --itp 64 --client GarnetClient
```

`--runtime -1` runs until interrupted; `0` is invalid for online.

### Online migration workload

Add `--migration-frequency-seconds` to an Online ClusterBench run to move slots
between primaries while the workload runs. It needs a Garnet cluster with at
least two primaries and full slot coverage, and `--client GarnetClient` or
`--client SERedis`. A positive interval enables `--dynamic-shards` automatically;
zero (the default) disables migrations.

| Option | Default | Meaning |
|--------|---------|---------|
| `--migration-frequency-seconds` | 0 (off) | Interval at which `MigrationDriver` wakes |
| `--migrate-slot-count` | 4 | Maximum slots moved by each `MIGRATE SLOTS` |
| `--migration-timeout-ms` | 60000 | Deadline for one migration; also passed to `MIGRATE` |

`MigrationDriver` runs for the whole measurement. On each tick it checks the
outstanding `MigrationActionWorker`. If that worker is still running, the tick
is skipped. If it finished, the driver accumulates its stats and starts a new
worker. The new worker picks a random source primary and a different target,
then moves up to `--migrate-slot-count` slots that contain loaded keys. It
leaves at least one slot on the source. Each worker issues `MIGRATE ... SLOTS`,
waits for the source's `CLUSTER MTASKS` to reach zero, and then requires both
primaries to report the new owner. It records the total time from issuing
`MIGRATE` to that confirmation. At most one migration is in flight.

Choose an interval that is a small fraction of `--runtime`, for example 5 seconds
for a 60-second run. Otherwise only one or two migrations start. An interval of
at least half the runtime prints a warning but is still accepted.

Example: three local primaries with 1,000 keys each, a 90/10 GET/SET mix, and four
slots moved every two seconds. Start three Garnet instances with `--cluster`,
assign slots, and join them, for example:

```powershell
# One terminal per port: 7000, 7001, 7002
dotnet run -c Release -f net10.0 --project main/GarnetServer -- --cluster --port 7000

redis-cli -p 7000 CLUSTER ADDSLOTSRANGE 0 5460
redis-cli -p 7001 CLUSTER ADDSLOTSRANGE 5461 10922
redis-cli -p 7002 CLUSTER ADDSLOTSRANGE 10923 16383
redis-cli -p 7000 CLUSTER MEET 127.0.0.1 7001
redis-cli -p 7000 CLUSTER MEET 127.0.0.1 7002
```

Then run the benchmark against any node:

```powershell
dotnet run -c Release -f net10.0 --project benchmark/Resp.benchmark -- `
    --cluster-bench --online --client GarnetClient --host 127.0.0.1 --port 7000 `
    --threads 2 --dbsize 1000 --keylength 8 --valuelength 64 `
    --op-workload GET,SET --op-percent 90,10 --runtime 30 `
    --migration-frequency-seconds 2 --migrate-slot-count 4
```

Declarative JSON configurations use the property names `MigrationFrequencySeconds`,
`MigrateSlotCount` and `MigrationTimeoutMs`. Each migration prints
`Starting MIGRATE SLOTS` and `Completed MIGRATE SLOTS ... in <ms>`. The final
report, before `=== BENCHMARK RESULTS COMPLETE ===`, adds:

```text
Migrations:
  Frequency: 2s, slots per migration: 4, timeout: 60000 ms
  Started: 14, completed: 14, failed: 0, busy ticks skipped: 0, slots moved: 56
  Completion time (ms): min=41.2 p50=63.9 p95=118.5 p99=131.1 max=131.1 avg=71.4
```

The completion-time distribution covers every completed migration, including
one drained after measurement. Measurement stops on schedule. The benchmark
then waits for an in-flight migration outside the measured duration, bounded by
`--migration-timeout-ms`. A failed, timed-out or unconfirmed migration prints
the summary and fails the run.

Use one migrating benchmark process per cluster and avoid other topology changes
during the run. Slot ownership is not restored afterward. Reload against the new
topology or restore the original assignment before reusing the dataset with
`--skipload`.

### Methodology (read before trusting numbers)

- **Pure load** = `--op GET --runtime 0` (seeds the keyspace, no run phase). Then
  `-s` for read phases.
- **Verify the load is on disk**: `redis-cli INFO store` — `Log.TailAddress` should
  match the dataset size and `Log.HeadAddress ≈ TailAddress` (data evicted from the
  small memory region to the device).
- **Confirm reads actually hit the device.** On a big-RAM host the whole dataset fits
  in the page cache; the storage device opens with `O_DIRECT`, so reads bypass it.
  During the read phase `iostat -x 1` should show the NVMe at `r/s ≈ ops/sec` and
  `aqu-sz ≈ --device-throttle-limit`. On a shared box, read per-process
  `/proc/<GarnetServer pid>/io` `read_bytes` instead — it excludes other tenants' IO.
- **Run a few read phases** and take the steady-state — the first is warm-up.
- **A/B fairly**: build/load/run each variant separately. To beat CPU clock drift,
  run both servers on different ports and **interleave** the runs. Stop a server by
  its real `GarnetServer.dll` PID — stopping the `dotnet` launcher leaves the runtime
  child alive, and leaked spinning servers cause large variance.

## Output

- Offline: `[Total time]: <ms> for <ops>` and `[Throughput]: <ops/sec>`
  (`= ops_done × batch / runtime`).
- Online: `min; 5th; median; avg; 95th; 99th; 99.9th; total_ops; iter_tops; tpt(Kops/s)`
  every 2 s (µs; per-thread HdrHistogram).

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Skipload not supported with --online` | drop `-s` or use offline |
| `-b N>1` warning in online | tool forces `-b 1`; use `--itp` for concurrency |
| Client rejected with `--cluster-bench --online` | use `--client GarnetClient` or `--client SERedis` |
| `--use-fixed-worker-pool` rejected with `LightClient` in standalone online mode | use another client supported by standalone Online |
| Disk-bound throughput far below KV.benchmark | server-side bottleneck — profile with `dotnet-trace` |
| `--dbsize % loadThreads != 0` | round `--dbsize` to a multiple of the loader thread count |

## Related

- [Device.benchmark](../../libs/storage/Tsavorite/cs/benchmark/Device.benchmark/README.md) — raw IDevice IOPS (layer 1).
- [KV.benchmark](../../libs/storage/Tsavorite/cs/benchmark/KV.benchmark/README.md) — Tsavorite KV throughput (layer 2).
- [BDN.benchmark](../BDN.benchmark) — per-command CPU/alloc microbenchmarks (CI).
- [Garnet benchmarking docs](https://microsoft.github.io/garnet/docs/benchmarking/resp-bench)
