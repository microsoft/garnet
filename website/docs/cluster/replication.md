---
id: replication
sidebar_label: Replication
title: Replication
slug: replication
---

# Garnet Cluster Replication

Garnet cluster support asynchronous replication following a simple leader-follower (i.e. primary-replica) model.
This allows the replica to be exact copies of the primary.
Replication can be leveraged to scale reads and mitigate the effects of primary failures by promoting replicas to primary.
In this page, we present an overview of the replication protocol and discuss the different persistent/consistency options available to the cluster operator.

# Garnet Replication Properties

Garnet cluster implements replication through log shipping.
Primaries utilize the Append-Only-File (AOF) to record insert/update operations.
A dedicated background task iterates through the log pages and transmits them in bulk to the corresponding replica.
Replicas will iterate through the received log pages, replay all insert/update operations in order, and generate their own AOF.
Primaries are generally free to take arbitrary checkpoints.
When the primary takes a checkpoint, it will insert a checkpoint marker into the AOF.
As a side effect of this, when any of the attached replicas receive the corresponding records, it will initiate its own checkpoint.
For this reason, an exact version of the data is identified from the following triplet:

``` bash
[replication-id, checkpoint-version, replication-offset]
```

Allowing replicas to take their own checkpoints speeds up the recovery process because in the common case replicas can recover from their own checkpoint and replay their own AOF when they reattach to their primary, instead of receiving the primary's checkpoint.
On rare occasions, the replica must perform a full synchronization by retrieving the latest checkpoint from the primary.
Partial synchronization involves recovering from a local checkpoint (if any) and replaying only the primary's AOF log after the corresponding Checkpoint Covered Replication Offset (CCRO).
Full synchronization involves retrieving the latest primary checkpoint and recovering from it before starting to accept any new AOF log records.

The primary decides which type of synchronization the replica needs, as follows:

1. If the primary replication-id differs from the replica replication-id, a full synchronization must occur.
2. If the primary checkpoint version differs from the replica checkpoint, a full synchronization must occur.
3. If none of the above conditions are true, replica can recover from local checkpoint and then continue replaying from the AOF offsets that is missing.

## Replication Performance vs Durability Options

Under normal workload the AOF log will keep growing with every insert/update operation until a checkpoint is taken.
Newly added AOF log records will initially reside in memory and then flushed to disk as new records are being added.
For write heavye workloads, this could severely impact query performance at the primary.
In addition, newly configured replicas, added to the cluster, could face longer synchronization times since they have to replay the AOF log records starting from the corresponding CCRO.

The cluster operator can choose between various replication options to achieve a trade-off between performance and durability.
A summary of these options is shown below:

- Fast AOF Truncation (FAT)
	This option forces the primary to aggressively truncate the AOF so it does not spill into disk. It can be used in combination with aof-memory option which determines the maximum AOF memory buffer size.
	When a replica attaches to a primary with FAT turned on, the AOF is not guaranteed to be truncated which may result in writes being lost.
	To overcome this issue FAT should be used with ODC.
- On Demand Checkpoint (ODC)
	This option forces the primary to take a checkpoint if no checkpoint is available when replica tries to attach and recover. If a checkpoint becomes or was availalbe and the CCRO has not been truncated, then
	the primary will lock it to prevent truncation while a replica is recovering. In this case, they AOF log could spill to disk as the AOF in memory buffer becomes full.
	Under normal operation, the AOF is truncated and no spilling to disk will happen.

Using the aforementioned options, we guarantee that no writes are lost while a replica is attaching and replication remains highly performant.
However, due to the asynchronous nature of replication, if a primary goes down before unexpectedly, the replicas might have not received the latest AOF log records, resulting in lost writes.

## Disk-Based Full-Sync Transfer Size

On the primary, `--repl-disk-based-sync-chunk-size` sets the maximum payload per Tsavorite checkpoint file-transfer request. The default is `16m` (16 MiB). For example, to use smaller chunks and less memory:

```bash
GarnetServer.exe --cluster --aof --repl-disk-based-sync-chunk-size 4m
```

The equivalent Garnet configuration property and `GarnetServerOptions` field are `ReplicaDiskBasedSyncChunkSize`. It also supports `CONFIG SET repl-disk-based-sync-chunk-size`; `CONFIG GET` returns the effective size in bytes. It applies to main-log, object-log, snapshot and index checkpoint files; it does not change diskless replication, AOF streaming, checkpoint metadata or RangeIndex file transfers.

Sizes from 512 bytes through 512 MiB are accepted and rounded down to a power of two. Device-backed chunks must be at least and a multiple of the device sector size. Startup validation queries the configured checkpoint and log factories without opening files; runtime changes use that same sector constraint. Transfer-time validation remains as a defensive check for individual devices. Reads stop at physical segment boundaries, and final chunks are sector-aligned, so actual chunks can be smaller than the configured maximum.

Each chunk costs a round trip for the replica's acceptance acknowledgement plus fixed per-request overhead. Larger chunks amortize that cost, and pipelining (below) overlaps it. Compare a few sizes such as 4, 16 and 64 MiB with the same checkpoint and storage conditions, then choose the smallest size near the measured throughput plateau.

On the primary, `--repl-disk-based-sync-pipeline-depth` allows multiple unacknowledged chunks per replica. The default `4` keeps up to four chunks outstanding; `1` restores stop-and-wait behavior. Values from 1 through 64 are accepted, provided depth times the effective chunk size does not exceed 512 MiB. With the default depth, chunk sizes above 128 MiB therefore also need a lower depth; with the default chunk size, depths above 32 need a smaller chunk. The equivalent configuration property and `GarnetServerOptions` field are `ReplicaDiskBasedSyncPipelineDepth`. It also supports `CONFIG SET repl-disk-based-sync-pipeline-depth`, with the same file-type scope. For example:

```bash
GarnetServer.exe --cluster --aof --repl-disk-based-sync-pipeline-depth 8
```

Each transfer captures one validated chunk/depth pair and matching client-buffer size when it starts. Runtime changes affect new transfers, not a transfer already running. Updates are checked against the current counterpart, so order them so that every intermediate combination stays within the payload limit. For example, from depth 32 at 16 MiB to depth 8 at 64 MiB, lower the depth first:

```text
CONFIG SET repl-disk-based-sync-pipeline-depth 8
CONFIG SET repl-disk-based-sync-chunk-size 64m
```

The primary reads and submits chunks sequentially, but can read and send later chunks while previous acknowledgements are outstanding. Ready chunks can share one network send buffer; the producer flushes before waiting for a full acknowledgement window, an asynchronous read, or the final drain. The replica acknowledges each chunk after copying and accepting it into its bounded write queue, not after its disk write. All acceptance acknowledgements are drained before sending the file's end marker. The end marker waits for every write to succeed and the file to close; the primary checks its reply before advancing to another file. Both peers must run the updated implementation; mixed-version negotiation is not provided. Pipelining can hide acknowledgement latency but does not guarantee line-rate throughput. A window larger than needed to keep the replica busy adds memory and can reduce throughput, so compare depths such as 2, 4 and 8 rather than assuming deeper is faster.

On the replica, `--repl-disk-based-sync-write-buffers` sets how many received chunks it may hold for its file writer, queued or being written. The default `1` lets the replica receive the next chunk while it writes the previous one; `0` writes each chunk before receiving the next. Values from 0 through 8 are accepted. The equivalent configuration property and `GarnetServerOptions` field are `ReplicaDiskBasedSyncWriteBuffers`. Writes are sequential by default even with multiple buffers. Set `--repl-disk-based-sync-write-buffers-concurrently true` (`ReplicaDiskBasedSyncWriteBuffersConcurrently`) to allow concurrent writes to non-overlapping ranges of the same Tsavorite file. With 0 or 1 buffers, the flag does not increase concurrency. Both settings require restart; the concurrency flag is read-only through `CONFIG GET`. When every buffer is occupied, receiving blocks until a write releases a buffer. End-of-file waits for all writes and fails if any failed. More buffers increase memory use, but are not necessarily faster; compare 1, 2 and 4 with each policy before raising it. For example:

```bash
GarnetServer.exe --cluster --aof --repl-disk-based-sync-write-buffers 2 --repl-disk-based-sync-write-buffers-concurrently true
```

Larger chunks and deeper windows increase memory costs. The primary's checkpoint client uses power-of-two send buffers with framing headroom (at least 1 MiB each, otherwise twice the effective chunk size); with the defaults, that is 32 MiB per buffer and at most 64 MiB of unacknowledged payload per replica. Aligned source buffers are returned after their contents are copied into network-owned buffers, without waiting for acknowledgements. Replicas also need a receive buffer and one aligned chunk-sized buffer per write buffer (one for synchronous writes). The 512 MiB window limit bounds unacknowledged payload, not total memory allocation; socket buffers, framing, pool capacity and concurrent syncs add to that cost, and pools can retain buffers after use. Depth 3 does not require three replica write buffers. The replica's programmatic `GarnetServerOptions.NetworkReceiveBufferMaxSize` setting controls receive-buffer retention, not this chunk limit.

Each chunk's `--repl-sync-timeout` deadline starts when submission begins, including time blocked by socket backpressure, and is not restarted when its response reaches the head of the window. Allow enough time for network transfer and queued replica writes. An error, disconnect, timeout or cancellation aborts the checkpoint connection rather than reusing it with outstanding replies.

The [replica-transfer benchmark](https://github.com/microsoft/garnet/tree/main/benchmark/Replica-transfer.benchmark) sweeps chunk sizes and pipeline depths on one machine or two, in two scenarios. The default, `--scenario full`, launches real primary and replica servers and times a complete disk-based full sync: from `CLUSTER REPLICATE ... SYNC` until a new post-attach marker is readable on the replica, including checkpoint shipping, recovery and AOF catch-up. Population, the preparatory checkpoint and verification are untimed. This is full-sync time, not checkpoint-shipping throughput; `--phase-timing true` also reports the shipment separately. `--scenario transfer-only` measures checkpoint-file shipping alone, using the same device reads, network sender, queue acceptance replies and final write-completion barrier, from a generated checkpoint or an existing offline file. The README includes concrete commands, representative output, measurement caveats and how to compare the scenarios.

## Replication Timeouts

Three settings bound how long a replica may take to attach to its primary, and decide whether it retries after a failure. The developer guide describes [each step of an attach](../dev/cluster/replication.md#diskbased-attachsync-details), and [how a replica recovers from a failed one](../dev/cluster/replication.md#when-an-attach-fails-and-how-the-replica-recovers).

| Setting | Default | Whose value applies | What it bounds | Changing it |
| --- | --- | --- | --- | --- |
| `--repl-attach-timeout` | 60 seconds | The replica's | The replica's whole wait for an attach: any checkpoint transfer, then loading the checkpoint and replaying its own AOF. With diskless replication, the whole sync. | `CONFIG SET`, applied from the next attach |
| `--repl-sync-timeout` | 5 seconds | Each node's, for its own waits | On the primary: its wait for the replica to load the checkpoint and replay its own AOF, each checkpoint chunk's acknowledgement, and each connection attempt. On the replica: connecting to the primary, and writing each checkpoint chunk. With diskless replication, how long the stream may go without progress. | Restart only |
| `--cluster-replication-reestablishment-timeout` | 0 (off) | The replica's | Whether, and how often, a replica that has lost its primary's stream starts a new attach on its own | `CONFIG SET` |

**The primary's `repl-sync-timeout` must cover a replica's checkpoint load plus its replay of its own AOF.** A replica replays its own AOF when it attaches already holding its primary's newest checkpoint: typically after it restarts, after a network failure, or after the primary restarts. It replays the AOF it received after that checkpoint, so the replay grows with the time between the primary's checkpoints. Few such replays fit in the default 5 seconds; replaying 100 GB at 200 MB/s, for example, takes over 8 minutes. To measure one, compare two lines in the replica's log:

- `ReplicaRecover: replay local AOF from <start> until <end>` starts the replay. It is logged at Error level, and the difference between its two addresses is the replay's size in bytes.
- `ReplicaRecover: ReplicaReplicationOffset = <offset>` ends the recovery. It is logged at Information level.

**The replica's `repl-attach-timeout` must cover its longest attach:** a full checkpoint transfer plus the checkpoint load, or the checkpoint load plus a replay of its own AOF, whichever is longer. A full transfer takes about the checkpoint's size divided by the transfer rate (see [Disk-Based Full-Sync Transfer Size](#disk-based-full-sync-transfer-size)).

Also:

- **Set `repl-sync-timeout` on every node, not only the current primary.** Any replica can become the primary after a failover, and its value then applies. Changing it requires a restart.
- **Don't set either timeout to 0, which means no limit.** A replica that stalls without disconnecting would then hold its primary's sync session indefinitely: the primary keeps its checkpoint and the AOF after it, and refuses that replica's new attaches. A replica whose primary stalls would likewise wait indefinitely.
- **A larger `repl-sync-timeout` slows failure detection,** because it also bounds connection attempts and each checkpoint chunk.
- **Turn on automatic resync** with `cluster-replication-reestablishment-timeout`, for example 10 seconds. Otherwise a replica that loses its primary's stream, for example because the primary restarted, stays detached until it restarts or an operator runs `REPLICAOF` on it.
- **Checkpoint the primary often enough to keep local replays short.** `--checkpoint-freq` takes a checkpoint every so many seconds (default 0, off), and `--aof-size-limit` takes one when the AOF grows past that size, checked every `--aof-size-limit-enforce-frequency` seconds (default 5). A replica that is following the stream takes its own checkpoint at each of the primary's, which bounds how much a later local replay must cover. A replica that is detached when the primary takes a checkpoint gets a full checkpoint transfer on its next attach instead.
- **A replica with no checkpoint or AOF of its own always gets a full sync,** with no local replay. It then catches up from the primary's AOF stream after the attach, which has no overall time limit. That is a way to attach a replica whose local replay does not fit its primary's `repl-sync-timeout` without restarting the primary, at the cost of a full checkpoint transfer, bounded by `repl-attach-timeout`.

# Creating a Garnet Cluster with Replication

The process of setting up a cluster with replication is similar to setting up a regular cluster while also enabling the aof option.
This should done for every instance in the cluster.

```bash
GarnetServer.exe --cluster --checkpointdir='data/' --aof
```

The AOF log file is stored within the checkpointdir folder which by default is the working folder.
By default every Garnet instance will take the role of an empty primary.
The cluster operator has to initially assign the slots to a subset of those primaries.
The rest of the instances can be coverted to replicas by using the ```CLUSTER REPLICATE``` command.
An example of setting up a cluster with a single primary and 2 replicas is shown below:

```bash
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7000 cluster myid
"15373cf386c5090a5f8a25f819c96b04a756381c"
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7000 cluster addslotsrange 0 16383
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7000 cluster set-config-epoch 1
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7001 cluster set-config-epoch 2
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7002 cluster set-config-epoch 3
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7000 cluster meet 192.168.1.26 7001
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7000 cluster meet 192.168.1.26 7002
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7001 cluster replicate 15373cf386c5090a5f8a25f819c96b04a756381c
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7002 cluster replicate 15373cf386c5090a5f8a25f819c96b04a756381c
OK
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7000 cluster nodes
15373cf386c5090a5f8a25f819c96b04a756381c 192.168.1.26:7000@17000,DESKTOP-BT8KHK1 myself,master - 0 0 1 connected 0-16383
5868649e4205bf6ea97e4b7a12f101c3aed96b71 192.168.1.26:7001@17001,DESKTOP-BT8KHK1 slave 15373cf386c5090a5f8a25f819c96b04a756381c 0 0 4 connected
947692ec7fb4a919ae7d0d7e314e9dcbcbd99774 192.168.1.26:7002@17002,DESKTOP-BT8KHK1 slave 15373cf386c5090a5f8a25f819c96b04a756381c 0 0 5 connected
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7001 cluster nodes
5868649e4205bf6ea97e4b7a12f101c3aed96b71 192.168.1.26:7001@17001,DESKTOP-BT8KHK1 myself,slave 15373cf386c5090a5f8a25f819c96b04a756381c 0 0 4 connected
15373cf386c5090a5f8a25f819c96b04a756381c 192.168.1.26:7000@17000,DESKTOP-BT8KHK1 master - 0 0 1 connected 0-16383
947692ec7fb4a919ae7d0d7e314e9dcbcbd99774 192.168.1.26:7002@17002,DESKTOP-BT8KHK1 slave 15373cf386c5090a5f8a25f819c96b04a756381c 0 0 5 connected
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7002 cluster nodes
947692ec7fb4a919ae7d0d7e314e9dcbcbd99774 192.168.1.26:7002@17002,DESKTOP-BT8KHK1 myself,slave 15373cf386c5090a5f8a25f819c96b04a756381c 0 0 5 connected
15373cf386c5090a5f8a25f819c96b04a756381c 192.168.1.26:7000@17000,DESKTOP-BT8KHK1 master - 0 0 1 connected 0-16383
5868649e4205bf6ea97e4b7a12f101c3aed96b71 192.168.1.26:7001@17001,DESKTOP-BT8KHK1 slave 15373cf386c5090a5f8a25f819c96b04a756381c 0 0 4 connected
```

There is not limit on the number of replicas attached to a given primary.
Currently, we do not support chained replication.

## Querying a Replica

By default, a replica redirects commands to the primary that owns the requested hash slot. Clients can issue `READONLY` to allow the current connection to serve read commands directly from the replica for slots owned by its primary. These reads may return stale data while replication catches up.

Write commands are always redirected to the primary, including on connections that issued `READONLY`. The `READWRITE` command clears the connection's read-only mode and restores the default behavior of redirecting reads to the primary; it does not enable writes on the replica.

```bash
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7001
192.168.1.26:7001> get x
(error) MOVED 16287 192.168.1.26:7000
192.168.1.26:7001> readonly
OK
192.168.1.26:7001> get x
"1234"
192.168.1.26:7001> set x 5678
(error) MOVED 16287 192.168.1.26:7000
192.168.1.26:7001> readwrite
OK
192.168.1.26:7001> get x
(error) MOVED 16287 192.168.1.26:7000
```

## Checkpointing & Recovery

As noted above primaries can take arbirtrary checkpoints and propagate that information to the replicas.
Replicas will identify the checkpoint record in the AOF file and initiate a checkpoint on its own.
Taking a checkpoint at the primary is as easy as calling ```SAVE``` or ```BGSAVE```command.
When the checkpoint operation completes, it is recorded into the AOF log.
The replicas will receive that record and initiate its own checkpoint.

An example of checkpoint propagation is shown below:

```bash
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7000
192.168.1.26:7000> lastsave
(integer) 0
192.168.1.26:7000> bgsave
Background saving started
192.168.1.26:7000> lastsave
(integer) 1706555027
192.168.1.26:7000> exit
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7001
192.168.1.26:7001> lastsave
(integer) 1706555029
192.168.1.26:7001> exit
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7002
192.168.1.26:7002> lastsave
(integer) 1706555028
192.168.1.26:7002>
```


## Replication Information
The system admin can track the progress of replication by retrieving the replication information section using info replication command. 
A summary of the available fields returned is shown below:

role: role of the instance being queried
connected_slaves: number of replicas connected to the instance.
master_failover_state:  The state of an ongoing failover, if any.
master_replid: replication id of this Garnet server instance.
master_replid2: the replication ID this node had before it was promoted to primary, which is its previous primary's; empty if it was never promoted. When a replica of that previous primary attaches to this node, its replay of its own AOF stops at second_repl_offset.
master_repl_offset: current primary AOF offset.
second_repl_offset: this node's committed AOF address when it was promoted to primary.
store_current_safe_aof_address: AOF address covered by latest checkpoint
store_recovered_safe_aof_address:  AOF address covered by the recovered checkpoint

```bash
192.168.1.26:7000> info replication
# Replication
role:master
connected_slaves:2
master_failover_state:no-failover
master_replid:dd194cb04b18b31373157e22d0ab36df9cc6a04a
master_replid2:
master_repl_offset:136
second_repl_offset:136
store_current_safe_aof_address:0
store_recovered_safe_aof_address:0
slave0:ip=192.168.1.26,port=7001,state=online,offset=136,lag=0
slave1:ip=192.168.1.26,port=7002,state=online,offset=136,lag=0
192.168.1.26:7000> exit
PS C:\Dev> redis-cli -h 192.168.1.26 -p 7001
192.168.1.26:7001> info replication
# Replication
role:slave
connected_slaves:0
master_failover_state:no-failover
master_replid:dd194cb04b18b31373157e22d0ab36df9cc6a04a
master_replid2:
master_repl_offset:136
second_repl_offset:136
store_current_safe_aof_address:0
store_recovered_safe_aof_address:0
master_host:192.168.1.26
master_port:7000
master_link_status:up
master_last_io_seconds_ago:1
master_sync_in_progress:False
slave_read_repl_offset:136
slave_priority:100
slave_read_only:1
replica_announced:1
192.168.1.26:7001>
```

On a replica, `master_link_status` reports whether all AOF replication streams from its configured primary have initialized and remain connected.
It does not report gossip connectivity, and `up` does not mean the replica has caught up with its primary.
An idle replication stream remains `up`; a detected disconnect makes the link `down`, even if gossip reconnects.

Automatic replication reattachment is disabled by default (`--cluster-replication-reestablishment-timeout 0`).
After a primary restarts or a stream is lost, the coordinator must explicitly reattach the replica using `REPLICAOF <primary-address> <primary-port>`.
Set a positive value to enable automatic reattachment, with that value specifying the minimum interval between attempts in seconds.
This setting does not enable automatic failover or leader election.

A node whose main log cannot be written to its device ends its process at once, for example when its disk is full or the process has run out of open files.
A node that stayed up would keep its slots although it could no longer complete the writes they need, and would give a coordinator nothing to act on; its exit does.
For a primary, the coordinator can then promote one of its replicas, for example with [`CLUSTER FAILOVER FORCE`](../commands/cluster.md#cluster-failover), which does not need the old primary.
A standalone server keeps running instead: it serves reads, and fails the operations that need the log written past the failed write (see [Log Address Space](../getting-started/log-address-space.md)).

# Diskless Replication

When AOF gets truncated, full synchronization requires taking a checkpoint and sending that checkpoint over to the attaching replica.
This operation can be expensive because it involves multiple I/O operations at the primary and replica.
For this reason, we added a variant of full synchronization called diskless replication.
This is implemented using a streaming checkpoint that allows clients to continue issuing read and writes at the primary while attaching replicas synchronize.
To enable diskless replication the server needs to be started with the following flags

--repl-diskless-sync=true
This is used to enable diskless replication

--repl-diskless-sync-delay=\<seconds\>.
This is used to determine how many seconds to wait before starting the full sync, in order to give the opportunity to multiple replicas to attach and receive the streaming checkpoint.

There is no additional requirements to that of using the aforementioned flags in order to leverage diskless replication.
The APIs for mapping replicas remain the same (i.e. CLUSTER REPLICATE, REPLICAOF etc.).

Note that diskless replication does not take an actual checkpoint.
Hence every time a full sync is performed, the AOF is not automatically truncated (unless FAT flag is used).
This happens to ensure durability in the event of a failure which will not be possible if the AOF gets truncated without a persistent checkpoint.
However, the store version gets incremented to ensure consistency across different instances that may be fully synced at different times.
Users can still utilize SAVE/BGSAVE commands or --aof-size-limit to periodically take a checkpoint and safely truncates the AOF.

# Parallel Replication

Garnet supports a parallel replication feature, leveraging multiple tsavorite logs to improve write throughput at the primary and replay speed at the replica.
This feature can be configured using the following configuration parameters

| Parameter | Purpose | 
|-----------|---------|
| `AofPhysicalSublogCount` | Number of physical `TsavoriteLog` instances by GarnetLog. |
| `AofReplayTaskCount` | Replay tasks per physical sublog at replica. |
| `AofTailWitnessFreqMs` | Background task frequency for advancing time for idle sublogs. |

By default Garnet is configured to operate without parallel replication when AOF is enabled with cluster mode.
Parallel replication is enabled when `AofPhysicalSublogCount` > 1 or `AofReplayTaskCount` > 1.
Using `AofPhysicalSublogCount` > 1 requires also adjusting the `AofTailWitnessFreqMs` value which is used to ensure time is advanced appropriately.
For more information, check the [development instructions](../dev/cluster/replication-dev).
Note that an in-place upgrade or downgrade between legacy and parallel replication schemes is not currently supported.

To migrate between replication schemes, you have two options:

1. **Use the migration functionality** — Migrate keys and slots from an instance using the legacy replication scheme to an instance configured with parallel replication (or vice versa).

2. **Dump and restore** — Export keys from the source instance and let your client application handle the migration to a target node configured with the desired replication scheme.