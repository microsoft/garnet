---
id: replication-dev
sidebar_label: Replication
title: Replication Overview
---

# Garnet Replication Overview

Garnet cluster mode allows users to setup a replication stream by assigning certain nodes of the cluster to be replicas of a single primary.
The replicas are configured by default to serve only reads, redirecting any write request to their primary.
Replicas server only a single primary but any primary can have multiple replicas.
Replicas aim to be an exact copy of the primary by receiving and replaying individual operations through log shipping.
For this reason, the nodes exercising replication need to be setup with the AOF feature enabled.

# Garnet Replication Attach/Sync Workflow

Every node in the cluster starts as a primary node and it can be assigned to be a replica by using either CLUSTER REPLICATE or REPLICAOF commands.
When this command is issued to a specific node, depending on how the node is configured (i.e. using diskless or disk-based replication), it will follow
a synchronization workflow according to the following steps:

1. Replica initiates attach and sends its local latest checkpoint and AOF information to the primary
2. The primary will decide if the a checkpoint needs to be shipped to the replica. For diskless replication, the primary will execute a streaming checkpoint only if the replica does not have enough data to partially synchronize using its local AOF.
3. The primary signals to the replica to recover from its latest checkpoint and replay its local AOF.
4. After recovery the replica, signals back to the primary to let it know that it is ready to start receiving the AOF pages not contained in the checkpoint that it recovered from.
5. A background AofSyncTask is spawned to start iterating from the address beyond the one that is covered from the replicas recovered checkpoint.

The primary maintains one distinct AofSyncTask per replica, keeping track the pages it has send.

## Replication Options

Users can configure Garnet replication by adjusting the AOF parameters in garnet options as well as a number of other options.
The most important options are shown below:
- EnableAOF: Enables AOF
- AofMemorySize: Sets the total size of the AOF memory buffer after which any newly append records will spill to disk
- AofPageSize: Determines the AOF page size
- FastAofTruncate: This option is used to aggressively shift the AOF address begin address in order to prevent the AOF from spilling to disk which could result in performance degradation. This happens in safe manner and is a best effort approach, which means data will be not lost and may spill to disk if there is delay is shipping the log pages to the replica (which will prevent the begin address from shifting ahead of the sync iterator for that replica). U
- UseAofNullDevice: Treat the AOF memory buffer a circular buffer for writing AOF records, ensuring no disk IO. This can be used in combination with fast-aof-truncate but could lead to potential data loss. One should adjust the AofMemorySize to ensure there is enough space for incoming AOF records to be written and shipped towards the replica before truncating.
- CommitFrequencyMs: Write ahead logging (append-only file) commit issue frequency in milliseconds. 0 = issue an immediate commit per operation, -1 = manually issue commits using COMMITAOF command. To avoid performance degradation when running with FastAofTruncate and/or UseAofNullDevice, one can set the CommitFrequencyMs to -1.
- AofReplicationRefreshFrequencyMs: "AOF replication (safe tail address) refresh frequency in milliseconds. 0 = auto refresh after every enqueue.
- ReplicaDisklessSync: Enable diskless sync to avoid disk write amplification when performing full synchronization when a new replica attaches. This options uses the streaming checkpoint feature to ship the store keys to the replica when full synchronization is required.
- ReplicaDiskBasedSyncChunkSize: Maximum Tsavorite disk-based checkpoint transfer payload on the primary (`--repl-disk-based-sync-chunk-size`, default `16m`). Sizes from 512 bytes through 512 MiB are rounded down to a power of two, subject to device-sector alignment. `CONFIG SET repl-disk-based-sync-chunk-size` applies to new transfers; `CONFIG GET` returns effective bytes. Excludes metadata, RangeIndex files, diskless sync and AOF streaming.
- ReplicaDiskBasedSyncPipelineDepth: Maximum unacknowledged disk-based Tsavorite checkpoint chunks per replica on the primary (`--repl-disk-based-sync-pipeline-depth`, default `4`; `1` disables pipelining). Values 1 through 64 are accepted if depth times effective chunk size is at most 512 MiB. `CONFIG SET repl-disk-based-sync-pipeline-depth` applies to new transfers. This bounds outstanding payload, not total buffer memory.
- ReplicaDiskBasedSyncWriteBuffers: Received disk-based Tsavorite checkpoint chunks the replica may hold for its file writer, queued or being written (`--repl-disk-based-sync-write-buffers`, default `1`; `0` writes each chunk before receiving the next). Values 0 through 8. Set on the replica.
- ReplicaDisklessSyncDelay: How long to wait between sync requests to allow for other replicas to attach in parallel hence amortize the cost of the streaming checkpoint.
- OnDemandCheckpoint: This options enables taking an on demand checkpoint when a replica attaches. It used to improve the synchronization performance in the event the AOF log has grown too large or when the AOF has been truncated and synchronization requires a fresh checkpoint to correctly synchronize with the replica. If this option is disabled and the AOF log gets truncated, not having enabled this option could break the attach process unless UseAofNullDevice or FastAofTruncate is enabled since in that case we expect data loss.
- AllowDataLoss (UseAofNullDevice || (FastAofTruncate && !OnDemandCheckpoint): This is an internal flag computed by base flags as indicated. It is used to skip AOF integrity check when an AOF sync task is started. Using this combination of options should be used with caution

## Diskbased Attach/Sync Details

The disk-based attach is implemented on the replica in `ReplicaDiskbasedSync.cs`, and on the primary in `ReplicaSyncSession.cs`: the primary creates one sync session per attaching replica.
It runs for `CLUSTER REPLICATE` and `REPLICAOF`, when a replica restarts, and when a replica resyncs with its primary.
Below, R is the attaching replica and P its primary.

### Terms

- **Checkpoint:** a snapshot of a node's store, saved on disk. A checkpoint has a **version**, which increases with every checkpoint; the **replication ID** of the history it belongs to; and a **covered address**, the AOF address up to which every write is in the snapshot.
- **AOF address:** a record's byte position in a node's AOF. A replica's AOF is a copy of its primary's, with every record at the same address.
- **Replication offset:** an address in the primary's AOF. A replica's offset is the end of what it has applied.
- **Recovery lock:** a lock on a node, held by one operation at a time. It keeps out checkpoints, failovers and other attaches. `INFO replication` shows its state as `recover_status`.
- **Attach:** one run of steps 1 to 8 below, from R's request to P's final reply. A **reattach** is a later attach by the same replica, after a failed one or after R has lost P's stream.

### Becoming a replica

`CLUSTER REPLICATE <P's node ID>` accepts R only if R is a primary that owns no slots. Then:

- **A.** R takes its recovery lock, or fails with `ERR Recovery in progress, could not acquire recoverLock` if another operation holds it.
- **B.** R changes its configuration: its role becomes replica and its primary becomes P. It saves and gossips the change.
- R then runs the attach, steps 1 to 8 below. By default (`ASYNC`), the command replies `OK` as soon as the attach has started; with `SYNC`, it replies when the attach ends, with its error if it failed.

`REPLICAOF <P's address> <P's port>` does the same without checking R's role or slots, and always waits for the attach. A failover uses it to make other nodes replicas of the new primary.

If the attach fails, either command reverses step B: R becomes a primary that owns no slots.

### The attach, step by step

1. R connects to P. It then stops the AOF replay it ran as a replica, removes any AOF sync tasks it ran as a primary, resets its replication offset and empties its store. It reloads its AOF's state from its AOF file, and notes two things on its disk: its newest checkpoint, and its AOF's range.
2. R sends P `CLUSTER INITIATE_REPLICA_SYNC` with a description of that checkpoint, and its AOF's range. The description is the checkpoint's version, replication ID, covered address and the IDs of its files; none of the checkpoint's data is sent. R waits for P's final reply for at most `repl-attach-timeout` (R's value); cleanup after that wait can take longer.
3. P creates a sync session for R, or refuses with `PRIMARY-ERR Failed creating replica sync session task` if it still has one for R. P picks its newest valid checkpoint: one whose covered address P's AOF still holds, that is, at or after the AOF's begin address. With `OnDemandCheckpoint` (on by default), P takes a new checkpoint if it has no valid one; replicas attaching at about the same time can share it. P protects that checkpoint from deletion, and keeps its own AOF from the checkpoint's covered address onward. Older checkpoints are deleted on a best-effort basis; `CheckpointStore.cs` locks the ones being read.
4. P compares R's newest checkpoint with its own.
   - If they differ (another version or replication ID, or R has none), P sends its checkpoint's files: a **full synchronization**, described in [Disk-Based Checkpoint File Transfer](#disk-based-checkpoint-file-transfer). R writes the hybrid-log data into its own main log files, at the same addresses as in P's log, and the other files into a new checkpoint directory.
   - If they are the same, P skips this step: a **partial synchronization**. R loads its own copy in step 6.
5. P decides whether R must replay part of its own AOF. It does so only if it skipped step 4, R's AOF starts at or before the checkpoint's covered address, and R's AOF goes past it. The replay runs from that address to the end of R's AOF, but no further than:
   - the end of P's committed AOF;
   - after a failover, the point where P's history split from the old primary's, if R's data comes from the old primary. That point is P's committed AOF address when it was promoted, which `INFO replication` shows as `second_repl_offset`; the old primary's replication ID is `master_replid2`.

   With more than one AOF sublog, each sublog's replay is limited separately. P then sends `CLUSTER BEGIN_REPLICA_RECOVER`, which says which checkpoint R loads (the one just sent, or R's own matching one) and whether, and how far, R replays. P waits for R's reply for at most `repl-sync-timeout` (P's value).
6. R runs that request as it arrives, on the connection P sent it on, while R's attach is still waiting in step 2:
   - **6a.** It always loads a checkpoint into its empty store: the one received in step 4, or its own matching one.
   - **6b.** Only if step 5 asked for it, it replays its own AOF: it reads its AOF file, skips records the checkpoint already contains, and applies the rest to its store, up to the agreed address. This only reads R's AOF; nothing is appended to it.
   - **6c.** It sets its AOF to continue where the replay stopped, or at the checkpoint's covered address if there was no replay, discarding any records after that address. It replies with that address as its replication offset.
7. P checks that its AOF still holds that address, unless `AllowDataLoss` applies (see [Replication Options](#replication-options)). It then starts the **live stream**, a background AOF sync task that sends R every record from that address on, including new ones as P writes them (`CLUSTER APPENDLOG`). P then replies OK to step 2. From then on, for each record P sends, R checks that its own AOF ends exactly at the record's address in P's AOF, appends the record unchanged, and applies it to its store. When the stream brings the marker P writes at the end of each of its checkpoints, R takes its own checkpoint, with the same version.
8. R's attach receives the OK and releases the recovery lock. R is now **attached**: in sync, and following P's stream.

```mermaid
sequenceDiagram
    accTitle: Disk-based replica attach
    accDescr: A replica asks its primary for a sync, receives the primary's checkpoint if it lacks it, recovers when the primary asks, then receives the primary's AOF stream
    participant R as Replica R
    participant P as Primary P
    Note over R: 1. Connect, empty store,<br/>note newest checkpoint and AOF range
    R->>P: 2. INITIATE_REPLICA_SYNC
    Note over R: waits up to repl-attach-timeout
    Note over P: 3. Protect newest checkpoint<br/>and the AOF after it
    P->>R: 4. Checkpoint files (only if R's newest differs)
    P->>R: 5. BEGIN_REPLICA_RECOVER
    Note over P: waits up to repl-sync-timeout
    Note over R: 6. Load checkpoint, then replay own AOF<br/>if asked, set AOF and offset
    R-->>P: 6. R's replication offset
    P->>R: 7. Live stream of P's AOF from that address (APPENDLOG), ongoing
    P-->>R: 7. OK (reply to step 2)
    Note over R: 8. Release recovery lock (attached)
```

### Other ways an attach starts

- **Restart:** R restarts with `--recover`, and its saved configuration says it is a replica of P, so it runs steps 1 to 8 at startup. If the attach fails, R stays a replica of P.
- **Resync:** P's stream has stopped, or never started because an attach failed: for example, the network dropped, or P restarted. If `cluster-replication-reestablishment-timeout` is set (default 0, off), R starts a new attach when P next gossips with it, at most once every that many seconds, and not during a failover. If the attach fails, R stays a replica of P.
- **Failover:** the new primary sends `REPLICAOF` to the old primary's other replicas, and to the old primary too when the failover was coordinated with it (no `FORCE` or `TAKEOVER`), so that each attaches to the new primary.

### When an attach fails, and how the replica recovers

An attach either completes or fails as a whole; a failed attach is never resumed. Each side gives up only at its own limit:

- R waits for P's final reply to step 2 for at most `repl-attach-timeout`. That wait covers the exchange, including any checkpoint transfer and all of step 6, but not the cleanup after a timeout.
- P waits for each of its own requests for at most `repl-sync-timeout`: connecting to R, each checkpoint chunk in step 4, and R's reply in step 6, which covers R's whole recovery. If P gives up, it sends the error as its reply to step 2, and R's attach fails.

When R's attach ends, it closes admission to new attach operations, cancels receiver waits, and waits for admitted operations to finish before disposing their resources or releasing recovery exclusion. If recovery is still running, R logs a warning immediately and every 30 seconds while it waits, when warning logging is enabled. If attach termination wins the race to authorize the recovery reply, R returns an error instead of its offset, so P cannot start the stream from that reply. A synchronous `CLUSTER REPLICATE` or `REPLICAOF` waits for cleanup too.

Cleanup has no timeout: it must wait for active recovery and for already-issued checkpoint writes to complete before the store or checkpoint files can be reused. A device that never completes an issued write can therefore delay cleanup indefinitely.

R's log shows which limit expired. A failed attach logs `An error occurred at ReplicationManager.RetrieveStoreCheckpoint` with the exception: `System.TimeoutException: The operation has timed out.` is R's own limit, while `System.Exception: The operation has timed out.` is P's, relayed in its reply.

What follows depends on how the attach started:

- After `CLUSTER REPLICATE` or `REPLICAOF`, R is a primary that owns no slots again, and only an operator retries. With `CLUSTER REPLICATE`'s default `ASYNC`, check R's role (`ROLE` or `INFO replication`) to see whether the attach succeeded.
- After a restart or a resync, R stays a replica of P, and retries by resync if `cluster-replication-reestablishment-timeout` is set. Otherwise it stays detached until it restarts, or until an operator runs `REPLICAOF` on it; `CLUSTER REPLICATE` refuses a node that is already a replica.

Each retry, a reattach, starts again at step 1: R empties its store again, and the whole exchange repeats. What carries over is on R's disk: its checkpoints and its AOF. Step 4 then decides what the reattach costs:

- **A local replay,** if R's newest checkpoint matches P's newest: R loads it and replays its own AOF from the checkpoint's covered address. That is the AOF R received after the checkpoint, so it grows with the time between P's checkpoints.
- **A full transfer** otherwise, for example if P took a checkpoint while R was detached: P sends its checkpoint, and R loads it and replays nothing of its own.

While an attach runs, R redirects reads to P with `MOVED`, even on `READONLY` connections. If the attach fails and R stays a replica, R serves `READONLY` reads from its own store, which may be empty or incomplete, until a later attach completes.

Some failures, and how the replica recovers from them:

| What fails | Effect | Recovery |
| --- | --- | --- |
| R's recovery outlasts P's `repl-sync-timeout`, for example a long local replay after R was detached for a while, or a slow disk | P fails the attach during step 6 | Every reattach repeats the same replay and fails the same way, until P's `repl-sync-timeout` covers R's recovery, or until P takes a newer checkpoint, after which a reattach gets a full transfer instead. |
| The attach outlasts R's `repl-attach-timeout`, for example a full transfer of a large checkpoint | R's attach fails | P may still have a sync session for that attach; until it ends, P refuses R's next attach in step 3. A later reattach repeats the transfer, so raise R's `repl-attach-timeout` first. `CONFIG SET` applies it from the next attach. |
| The checkpoint transfer is interrupted: a network failure, either node restarting, or a chunk not acknowledged within P's `repl-sync-timeout` | The attach fails | A reattach transfers the checkpoint again from the start. |
| P's stream stops after an attach: a network failure, or P or R restarting | R stops receiving P's writes | R reattaches at startup if it restarted with `--recover`, and otherwise by resync. The reattach costs a local replay or a full transfer, as step 4 decides. |
| A failover promotes another node | R's AOF may hold writes from the old primary that the new primary never received | R attaches to the new primary when it sends R `REPLICAOF`. A local replay stops where the new primary's history split from the old primary's (step 5); otherwise R gets a full transfer. Either way R ends up with the new primary's data. Writes the new primary never received are lost, as with any asynchronous replication. |

How to size these limits is covered in the operator guide's [Replication Timeouts](../../cluster/replication.md#replication-timeouts).

### Attach identity and mixed versions

R generates an ID for each attach and sends it in its connection name. P carries that ID in the names of its checkpoint, sync and AOF-stream connections to R. R rejects tagged transfer and recovery commands from an ended or different attach; tagged AOF stream commands remain valid after successful recovery until the attach is replaced or fails. Admitted attach operations are drained before cleanup.

An older peer can use untagged connections, which remain compatible and participate in recovery exclusion and active attach draining, but cannot be fenced by attach ID. In particular, R cannot distinguish a delayed untagged request from unrelated untagged traffic after an attach ends. The ID is a staleness fence, not authentication; use the cluster's authentication, ACL and TLS controls to protect connections.

## Disk-Based Checkpoint File Transfer

During a full disk-based sync, the primary ships each Tsavorite checkpoint file (index, main log, object log and snapshot files) to the replica over a dedicated connection. It sends the file as a sequence of `CLUSTER SNAPSHOT_DATA token type startAddress data` requests, then one with empty data that marks the end of the file. The replica replies `+OK` once it accepts a chunk for writing at the same offset in its own copy, and confirms completed writes at end of file. Checkpoint metadata and RangeIndex files use the same command but their own transmitters, unchanged by the work described here.

Originally every file moved in fixed 128 KiB chunks, strictly one at a time. The primary read a chunk, sent it, and waited for the replica to write it and reply before reading the next. Each chunk therefore paid a full network round trip on top of a serial read, send and write, which held a link with a 1 ms round trip to about 100 MB/s. Two changes remove those limits:

| Change | Side | Intent |
| --- | --- | --- |
| Configurable, pipelined transfer | Primary | Take the round trip off the critical path without changing the protocol or the replica. Larger chunks amortize per-request costs, and a bounded window of unacknowledged chunks overlaps each round trip, and the replica's write, with the next reads and sends. Settings are captured once per transfer, so `CONFIG SET` cannot mix sizes within one. Also adds the replica-transfer benchmark and fixes TLS send-buffer ownership on abort. |
| Overlapped replica writes | Replica, and primary read buffers | The replica receives while writing, acknowledges chunk acceptance inline, and waits for every write at end of file. Multiple buffers overlap receive/write; the separate concurrency flag permits concurrent writes to non-overlapping ranges. The primary avoids whole-buffer clearing, validates read lengths before sending, and uses a 16 MiB default chunk size. Also fixes an unrelated `ClusterSession` bug that broke connections whose slot-verification errors overflowed the response buffer. |

In single-machine transfer-only benchmark runs with an emulated 1.05 ms round trip, throughput went from 81 MB/s with 128 KiB stop-and-wait chunks, to about 1.1 GB/s with pipelining alone (4 MiB chunks, depth 4), to about 1.8 GB/s with overlapped replica writes as well (16 MiB chunks, depth 4).

These historical component measurements predate logical-length read validation and padding; they are not performance guarantees for the current implementation.

### Code flow

```mermaid
sequenceDiagram
    accTitle: Disk-based checkpoint file transfer
    accDescr: A primary pipelines checkpoint chunks to a replica, which acknowledges acceptance and confirms all writes at end of file
    participant T as FileTransmitSource (primary)
    participant S as FileDataSource
    participant C as GarnetClientSession
    participant R as ClusterSession (replica)
    participant H as ReceiveCheckpointHandler
    participant K as OverlappedFileDataSink
    participant W as Writer task
    loop each chunk, at most depth unacknowledged
        T->>S: ReadNextChunkAsync
        S-->>T: sector-aligned buffer
        T->>C: ExecuteClusterSnapshotData, copies chunk, buffer returned
        C->>R: CLUSTER SNAPSHOT_DATA token type address data
        R->>H: ProcessSnapshotData
        H->>K: WriteChunk, copies into a write buffer
        K->>W: queued in arrival order
        K-->>R: accepted
        R-->>C: +OK, queued
        W->>W: device writes, at most write-buffers in flight
    end
    T->>C: empty chunk, after every OK
    C->>R: CLUSTER SNAPSHOT_DATA with empty data
    R->>H: ProcessSnapshotData
    H->>K: Complete, drains writes and closes the file
    R-->>C: +OK, all writes succeeded and file closed
```

#### Primary: reading and sending (`PrimaryOps/DiskbasedReplication`)

1. `ReplicaSyncSession.SendCheckpointAsync` captures one validated chunk-size and pipeline-depth pair from `RuntimeServerConfig.GetReplicaDiskBasedSyncSettings()`. It creates the `GarnetClientSession` to the replica with send buffers sized for that chunk (`ReplicationManager.CreateRSSNetworkBufferSettings`: at least 1 MiB, otherwise twice the chunk). Runtime changes apply to later transfers only. The replication buffer pool has size classes for the whole configurable range but allocates nothing in advance.
2. `SnapshotTransmissionDriver` sends the files one after another. `TsavoriteSnapshotReader.GetTransmitSources()` yields a `FileTransmitSource` around a `FileDataSource` for each file, built from the same captured settings, and then the metadata sources. One file at a time matches the replica, which has a single active sink.
3. `FileTransmitSource.TransmitAsync` keeps a FIFO of response tasks: the window, bounded by the pipeline depth. For each chunk:
   - if the window is full, it flushes framed requests and waits for the oldest acknowledgement;
   - it reads the next chunk with `FileDataSource.ReadNextChunkAsync`. Reads are bounded by the chunk size and the next segment boundary, and the final read is aligned up to the device sector;
   - it frames the chunk with `GarnetClientSession.ExecuteClusterSnapshotData(..., flush: false)`. That copies the chunk into the client's send buffer, so the read buffer goes straight back to the pool;
   - it adds the response task to the window. Ready requests can share a send buffer; `CompletePending(wait: false)` flushes before a window wait, an asynchronous read, and the final drain.
4. After the last chunk it waits for every acceptance acknowledgement, then sends the end-of-file request and waits for its `OK`. Acceptance does not imply a completed write; a failed end-of-file request aborts the transfer even if every chunk was accepted.
5. Each request has its own `ReplicaSyncTimeout` deadline. It starts before submission, so socket backpressure counts, and it is not restarted when the request reaches the head of the window. Every response is checked as it completes.
   - On the first failure (an error reply, a deadline, a disconnect or a cancellation), the transfer cancels any overlapping read and closes the socket to unblock a stalled send.
   - Full client disposal waits until synchronous buffer access has unwound. Abort observes every outstanding response, and the first failure is rethrown.
6. `FileDataSource` skips whole-buffer clearing and requires a successful read count covering the logical bytes needed for this chunk. A smaller count, including zero, fails the transfer without advancing its offset: missing checkpoint data is never manufactured as zeros. If a read covers all required bytes but not the sector-rounded request length, only that unread suffix is cleared. Bytes actually read beyond the logical end are preserved. The whole aligned length is sent.
7. Checkpoint source devices must report populated bytes accurately; zero is not accepted as an unavailable count. Native, RandomAccess and FileStream devices report actual read lengths. Read-length validation cannot detect a device falsely reporting a complete successful read; pre-clearing would only replace missing data with zeros, not recover it.

Chunk sizes are validated against device sectors at startup, through `INamedDeviceFactory.GetSectorSize` for the configured checkpoint and log paths, and again on each runtime change. `FileDataSource` also validates each device it opens.

#### Replica: receiving and writing (`ReplicaOps/DiskbasedReplication`)

1. `ReplicaDiskbasedSync` creates a `ReceiveCheckpointHandler` before it asks the primary to start, and disposes it when the attempt ends. The primary's requests arrive on an inbound connection, served by an ordinary `RespServerSession` and its `ClusterSession`.
2. `ClusterSession.NetworkClusterSnapshotData` parses each request and calls `ReceiveCheckpointHandler.ProcessSnapshotData`:
   - start address −1 carries checkpoint metadata, or the header that precedes a RangeIndex file's chunks, handled synchronously;
   - empty data ends the file and completes its sink;
   - anything else is a chunk. The file's first chunk opens its device and sink, and the chunk is handed to the sink.
3. With `ReplicaDiskBasedSyncWriteBuffers` above 0 (default 1), the sink is an `OverlappedFileDataSink`:
   - `WriteChunk` waits for one of the write-buffer slots, which is the backpressure point. It copies the chunk into a sector-aligned pool buffer, queues it, and returns without waiting for that chunk's write;
   - the dispatcher awaits each write by default. With `ReplicaDiskBasedSyncWriteBuffersConcurrently=true`, it issues writes without awaiting earlier writes. The same slots bound queued and in-flight writes together. Chunks must advance past the preceding chunk's sector-padded end, so concurrent writes cannot overlap. After each write it returns the buffer, which the pool zeroes, then frees the slot;
   - the first failed or timed-out write is retained for subsequent requests and completion. Queued chunks not yet issued are discarded and their buffers returned; issued writes are awaited even after timeout or cancellation, so their buffers and files are not reused while the device may still access them;
   - the end-of-file request blocks in `Complete` until every queued write has been processed and the file is closed, and throws if any write failed.

   With 0 write buffers the sink is `FileDataSink`, which writes each chunk before the command returns, as before these changes. It applies the same short-write check described below.
4. `ReceiveCheckpointHandler.Dispose` cancels outstanding writes and closes every sink before it frees the buffer pool that their writers return buffers to.

#### Replies: acceptance and completion

`NetworkClusterSnapshotData` writes every reply inline, preserving RESP command order without a background responder. A chunk's `OK` confirms that its payload has been copied and accepted into the bounded write queue. Other commands do not wait for those writes.

The empty end-of-file request is the completion barrier: it waits for all queued writes and closes the device before replying `OK`. A write failure is reported on a subsequent chunk or this barrier, including failures occurring after the last chunk's acceptance reply. A nonzero transferred-byte count below the sector-padded request length also fails the write, even with error code zero; a zero count remains an unavailable count under the device contract. The primary must await this final response before returning success or advancing to another file.

### Guarantees

- A chunk's `OK` means accepted, not written. The end-of-file `OK` confirms every queued write succeeded and the file is closed. Both peers must run the updated implementation; mixed-version negotiation is not provided.
- Memory is bounded on both sides.
  - On the primary, at most depth × chunk of payload is unacknowledged, capped at 512 MiB, in send buffers of up to twice the chunk.
  - On the replica, there is one chunk per write buffer, plus a receive buffer that holds one whole request.
- Transfer requests and cancellable receiver waits use `ReplicaSyncTimeout` or cancellation. Cleanup still waits without a deadline for admitted operations and issued writes to finish; a device that never completes a write can prevent cleanup from finishing. A failure aborts the transfer and closes its connection.

### Configuration

| Setting | Set on | Default | Range and notes |
| --- | --- | --- | --- |
| `ReplicaDiskBasedSyncChunkSize` (`--repl-disk-based-sync-chunk-size`) | Primary | 16 MiB | 512 bytes to 512 MiB, rounded down to a power of two, a multiple of the device sector. `CONFIG GET` and `CONFIG SET`. |
| `ReplicaDiskBasedSyncPipelineDepth` (`--repl-disk-based-sync-pipeline-depth`) | Primary | 4 | 1 to 64, with depth × chunk at most 512 MiB; 1 is stop-and-wait. `CONFIG GET` and `CONFIG SET`. |
| `ReplicaDiskBasedSyncWriteBuffers` (`--repl-disk-based-sync-write-buffers`) | Replica | 1 | 0 to 8; bounds queued and in-flight writes together. 0 writes each chunk before receiving the next. Requires restart; read-only `CONFIG GET`. |
| `ReplicaDiskBasedSyncWriteBuffersConcurrently` (`--repl-disk-based-sync-write-buffers-concurrently`) | Replica | false | Concurrent positional writes with more than one buffer; otherwise sequential writes with receive/write overlap. Requires restart; read-only `CONFIG GET`. |

Tuning guidance and memory costs are in the [operator guide](../../cluster/replication.md#disk-based-full-sync-transfer-size).

### Where to start reviewing

| Code | Role | Change |
| --- | --- | --- |
| `ReplicaSyncSession`, `TsavoriteCheckpointReader.cs` (`TsavoriteSnapshotReader`), `ReplicationNetworkBufferSettings.cs` (`ReplicationManager`) | Capture the settings; size the client's buffers; build the file sources | Pipelined transfer |
| `FileTransmitSource` | Pipelined send loop, deadlines, abort | Pipelined transfer |
| `FileDataSource` | Chunked, sector-aligned reads | Pipelined transfer (chunk size); overlapped writes (logical-length read validation and padding) |
| `GarnetClientSession`, `GarnetClientSessionReplicationExtensions`, `GarnetClientSessionTcpNetworkHandler`, `NetworkHandler` | Framing without a flush, explicit flushes, TLS send-buffer ownership on abort | Pipelined transfer |
| `GarnetServerOptions`, `Options`, `OptionsValidators`, `RuntimeServerConfig`, `defaults.conf` | Settings, validation, `CONFIG GET`/`SET` | Pipelined transfer; overlapped writes (write buffers, 16 MiB default) |
| `ReceiveCheckpointHandler` | Routes requests to sinks and waits for end-of-file completion | Overlapped writes |
| `OverlappedFileDataSink` | Bounded queued writes, sequential or concurrent, with an end-of-file barrier | Overlapped writes |
| `FileDataSink` | Synchronous writes with 0 write buffers | Overlapped writes (short-write check) |
| `RespClusterReplicationCommands.cs` (`NetworkClusterSnapshotData`) | Inline acceptance replies and end-of-file completion | Overlapped writes |
| `benchmark/Replica-transfer.benchmark` | Real-server full-sync driver; optional component file-transfer driver | Pipelined transfer; overlapped writes |

### Tests and measurement

| Test | Covers |
| --- | --- |
| `CheckpointPipelineTests` | The window bound, the end-of-file request after every acknowledgement, and each abort path, including TLS |
| `GarnetClientArgumentFramingTests` | Rejecting a chunk too large for the client's send buffer, and sending one that exactly fits |
| `GarnetClientSessionTlsLifetimeTests` | Releasing the TLS send buffer whichever owner finishes first, and after reconnects and failed handshakes or authentication |
| `DiskBasedCheckpointChunkTests` | Chunk sizing, sector and segment bounds, logical-data versus sector-padding boundaries, truncated-file rejection, and zero-count rejection |
| `ReplicaCheckpointWriteTests` | Out-of-order write completion, bounded concurrency, non-overlapping padded ranges, disposal, failures, timeouts and short writes in both sinks; immediate acceptance replies and the end-of-file write barrier over a real connection |
| `ClusterReplicationBaseTests.DiskBasedSync*` | Full syncs across chunk sizes, depths, runtime changes, and 0, 1, 2 and 4 write buffers, with and without TLS |
| `GarnetServerConfigTests`, `RespConfigTests` | Option parsing, validation and `CONFIG GET`/`SET` |
| `ReplicaTransferBenchmarkTests` | The benchmark's options, checkpoint generation and ACK-delay precision |
| `ClusterRedirectTests.ClusterSlotErrorsOverflowingTheResponseBufferAreAllDelivered` | The `ClusterSession` send-size fix |

The [replica-transfer benchmark](https://github.com/microsoft/garnet/tree/main/benchmark/Replica-transfer.benchmark) defaults to `--scenario full`: separate real primary/replica processes, independently selected builds, version-owned fresh checkpoints, real negotiation/transfer/recovery/AOF catch-up, and logical verification. `--scenario transfer-only` retains the shared file sender/sinks but replaces receiver parsing, orchestration, device creation and reply scheduling; only that component mode supports `--ack-delay-us`. Its README includes the production/component flowchart and timing boundaries. Same-host source reads and destination writes can share host storage bandwidth, so separate guest disks do not guarantee isolated I/O.

Optional experimental production phase instrumentation is enabled by `--repl-enable-benchmark-timing true` (`ReplicaEnableBenchmarkTiming`, default false; the runner's `--phase-timing true`). It captures one optional recorder per replication manager at startup, requires restart and is read-only through `CONFIG GET`/`CONFIG GET *`, independent of DEBUG authorization. No environment variable activates it. It records only whole-shipment/recovery timestamps and file-boundary byte counts, with bounded last-successful state exposed through `INFO REPLICATION` after timing. It adds no work to chunk loops; disabled managers retain a null recorder. Uninstrumented/older reference builds have unavailable phase fields. Compare reference/reference and candidate/candidate in separate passes, never mixed Garnet versions within a pair. The runner permits unsupported timing false for reference builds but rejects unsupported timing true. Confirm negligible instrumentation overhead with paired Release controls before interpreting fine performance differences.

Linux full benchmark runs require Native devices and default to the issue-report profile: `--device-type Native --device-io-backend Uring --device-completion-threads 16 --device-io-contexts 256 --device-queue-depth 256 --device-throttle-limit 4096 --device-aio-max-devices 32`. Both primary and replica receive these existing server startup settings, which configure storage, AOF and checkpoint factories. The benchmark README documents supported overrides, bounds, dependencies and reproducible commands; unsupported external builds fail rather than substituting another device/backend. Windows retains RandomAccess defaults. These benchmark defaults do not change Garnet server defaults or reclassify historical RandomAccess results as Native/Uring measurements.

## Diskless Attach/Sync Details

Diskless synchronization works similar to the diskbased approach.
Its major difference is that it does not require a disk checkpoint.
It leverages the Streaming Checkpoint primitive to scan and transmit the kv pairs from the underlying Tsavorite store.
The diskless attach/sync workflow is implemented at the primary within ```ReplicaSyncManager.cs```.
The replica side implementation is implemented within ```ReplicaDisklessSync.cs```
The attaching replica transmit their persistence information (i.e. AOF start and tail address and store version).
As opposed to the disk-based approach, the attaching replicas are grouped and synced together.
There is no limit on the number of replicas that can be synced in parallel.
The only parameter that controls how many replicas are synced in parallel is ```ReplicaDisklessSyncDelay``` which delays replication sync to allow more replicas to sync together (i.e. at startup where a primary might need to be configured with few replicas).
Once the specified delay period passes the primary will examine all the metadata transmitted by the associated replicas and decide which ones require full vs partial synchronization.
Those requiring partial synchronization will be released immediately and a new AOF sync task will be created for them to start receiving the associated AOF records
The rest will be fully synchronized using the StreamingCheckpoint primitive.
Before starting the full synchronization, the primary broadcasts FLUSHDB command to cleanup the replica store so there is no conflicts with the primary store.
This streaming checkpoint primitive utilizes and iterator over the TsavoriteStore and it broadcasts batches of kv pairs to the replica.
The replica will receive those pairs and insert them into its store.
At completion the replica sets its version number to be equal the the version number of primary.
Finally, the primary executes the partial synchronization workflow which includes steps to validate the integrity of the AOF and the creation of the AOF sync tasks to start streaming the corresponding AOF records to each replica.

# Sharded Append-Only-File Feature

Garnet replication leverages the Append-Only-File (AOF) implementation to stream update operations to the corresponding replica.
The Garnet's AOF implementation uses a single instance of TsavoriteLog to record update operations as they occur at the primary.
Writing, streaming and replaying the AOF in order to support replication is single threaded operation
This is in contrast to Garnet's native multi-threaded architecture and does not scale well.

This motivated the development of a sharded AOF implementation that leverages multiple physical sublogs (i.e. separate TsavoriteLog instances) to scale writes at the primary and parallel replay at the replica.
This implementation works alongside a read consistency protocol running at the replica, which is required to guarantees prefix consistent reads because sublog replay happen asynchronously potentially exposing non-prefix consistent content.
The read consistency protocol relies on virtual timestamps (i.e. sequence numbers) to indicate write order across sublogs.
These timestamps are used to ensure prefix consistency per Garnet session.

## Sharded AOF architecture

Garnet can be configured to use the sharded AOF implementation by adjusting the following configuration parameters;
1. AofPhysicalSublogCount:
    This parameter controls the number of TsavoriteLog instances used by the GarnetAppendOnlyFile implementation.
    Its value ranges between 1 and 64, with 1 being the default value which maps to the legacy single log implementation    
2. AofRefreshPhysicalSublogTailFrequencyMs:
    This parameter control the background refresh tail task that spawns only when the Garnet instance is configured to use more than physical sublogs.
    This task is required to keep moving time forward for sublogs that are not being actively written, in order to ensure the consistency protocol works correctly.
3. AofReplayTaskCount:
    This parameter controls the number of replay tasks that can used per physical sublog.
    Its value ranges between 1 and 256, with the default value being 1. The combination of this default value and the AofPhysicalSublogCount default maps to the legacy single log implementation.

### GarnetAppendOnlyFile

This class implements Garnet's AOF offering an API to interact with the physical
sublog instances and ensure read prefix consistency.
Its most important members are
1. SequenceNumberGenerator
   This class implements the API used to generate sequence numbers when the 
2. ReadConsistencyManager: 
   Responsible for tracking the replayed key sequence numbers per virtual sublog and coordinating read operation to ensure read prefix consistency
3. GarnetLog
   This class implements the API associated with operating and managing a TsavoriteLog instance but extends it to seamlessly use either a single or multiple TsavoriteLog instances depending on how the Garnet instance is configured.

#### SequenceNumberGenerator

The `SequenceNumberGenerator` class is implemented by using a `baseTimestamp` and a startingOffset.
Sequence numbers are generated using the difference of the baseTimestamp from the current timestamp offseted by the `startingOffset`.
The starting offset is used to eliminate clock divergence between nodes and on recovery it is initialized as the maximum sequence number calculated from the records of recovered AOF.
Note recovery can happen on startup or when a failover occurs where a replica takes over as primary making it so it needs to generate consistent sequence numbers for writes that is going to serve in the future.

#### ReadConsistencyManager

This `ReadConsistencyManager` class is instantiated when a node becomes a replica.
It is used to track the key sequence numbers of the replayed records.
This happens because replicas needs to ensure read prefix-consistency through tracking the maximum session sequence number seen across reads
and waiting for keys that are behind to become current through the progression of background replay functionality.
This protocol is triggered only when the Garnet cluster node are configured to use the sharded AOF (i.e. AofPhysicalSublogCount > 1 || AofReplayTaskCount > 1).
The `ReadConsistencyManager` uses the `VirtualSublogReplayState` struct to track the key sequence numbers seen for all replay records at a specific point in time.
Since it not efficient to track all keys, it uses a sketch tracking a limited amount of slots to which keys being replayed are matched through hashing.
This an approximation of the actual sequence number per key due to collisions.
However, it does not affect correctness it only incurs additional read latency when key moves ahead in time as a side-effect of overlapping key mappings to the same slot.
In addition to tracking key sequence number per fixed number of slots, each `VirtualSublogReplayState` instance tracks the maximum sequence number across slots and maintains a `TaskCompletionSource<bool>` that is signaled when replay progresses, allowing waiting readers to be awakened.

When a `RespServerSession` processes a read command, it utilizes the `ConsistentReadGarnetApi` (through the `ConsistentReadContext` and `TransactionalConsistentReadContext` for the string and object data types respectively) to call into the `ReadConsistencyManager` and validate that it can serve the read under the prefix consistency constrains.
This happens into two phases per key:

1. ConsistentReadKeyPrepare Phase
    This phase occurs before the actual processing of the corresponding read operation in Tsavorite.
    Its goal is to validate the key's freshness compared to `maximumSessionSequenceNumber` as determined by the previous read operations.
    Freshness is determined by comparing the frontier sequence number (max of key specific and the virtual sublog's maximum observed value) against the `maximumSessionSequenceNumber`.
    The frontier value need to be strictly behind the `maximumSessionSequenceNumber` since we cannot determine the order of writes with the same timestamp.
    If this condition holds reads can proceed otherwise the read needs to wait for and advance time event to occur.
    This happens every time the `VirtualSublogReplayState` gets updated, which triggers the associated `TaskCompletionSource` to allow for any waiters to re-check the aforementioned condition.
2. ConsistentReadSequenceNumberUpdate step
    This phase occurs after the read has been processed.
    Its goal is to update the `maximumSessionSequenceNumber` by taking the maximum of the current `maximumSessionSequenceNumber` and the corresponding key's sequence number.
    This update happens after read to ensure that we associate the read with a pessimistic replayed sequence number.

The `ReadConsistencyManager` maintains version number that gets incremented every time a new instance is created.
Creation of a new instance happens at the startup of the attach/sync workflow to ensure that subsequent reads start
with a clean slate.
The read protocol checks maintains the current version number per session and performs the appropriate checks to ensure that every read is consistent in terms of the last seen version number of the `ReadConsistencyManager`.
This happens at `ConsistentReadKeyPrepare` phase before validating the freshness of the key being read.
Read prefix consistency is guaranteed for a given batch of reads because reading a batch happens under epoch protection.
Across requests, the version of the `ReadConsistencyManager` may change with the database version change, so prefix read consistency follows the same rules as if a new database was recovered while a client was connected.

### GarnetLog

The `GarnetLog` instance implements an API that offers the same functionality as `TsavoriteLog` extended to support operations across multiple instances (`ShardedLog`).
The functionality that had to be extended to support multiple `TsavoriteLog` instances is as follows:
1. Metadata Operations
    These include operations that retrieve `TsavoriteLog` metadata such as `BeginAddress`, `TailAddress` etc properties. For `ShardedLog`, these operations return a vector of address in a form of a struct defined as `AofAddress`.
2. Initialize Operations
    These operations require initializing the state of the log and often require an input int the form of an address. For `ShardedLog`, the parameter passed is a value of `AofAddress`.
3. Commit Operations
    These operations happens in unison across each sublog instance. For variants that require awaiting on a Task, the `ShardedLog` implementation uses the WheAll primitive for all tasks associated with each sublog.
4. Truncate Operations
    For `ShardedLog`, truncation happens by passing an `AofAddress` parameter and applying the truncation based on the index of the sublog being truncated.
5. Enqueue Operations
    Enqueue operations are performed either by providing the index of the log to enqueue to or through computation of the index by hashing the key associated with that record.
    The first approach is used for coordinated operations that are applied and replayed across multiple physical logs such as transactions or checkpoint.
    The second approach is used to record individual operations to the store's key value pair, specifically Upsert, RMW and Delete operations are recorded through this API for both string and object data.

The `GarnetLog` instance offers also a locking mechanism to atomically insert record headers for coordinated operations. This locking mechanism works by preventing enqueue for coordinated operations that run in parallel.
This is used for transaction replay to avoid a deadlock when two transactions operate on overlapping sublogs and at commit the need to coordinate using a barrier to ensure prefix consistency.


### AOFSyncDriver

As mentioned previously, at completion of the attach workflow, the primary will spawn background tasks responsible for shipping the AOF pages to the replica.
For every connected replica, the primary creates an instance of an `AofSyncDriver`, which manages the `AofSyncTask` responsible for shipping each physical sublog's pages.
The `ReplicationManager` manages the `AofSynDriverStore` containing all the `AofSyncDriver` instances.
The number of `AofSyncTask` instance spawned is equal to the number of physical sublogs configured on the corresponding Garnet instance.
When a Garnet instance is configured with more than one physical sublog, a refresh tail task is also created.

#### Advance Physical Sublog Time

When using the sharded log feature, a background task is created for each replica connection to signal time advancement for the underlying physical sublogs. This is essential when a physical sublog receives no writes—a condition that is opaque to the replica side and indistinguishable from log-shipping or replay delays. Without this signal, readers may wait indefinitely for data to arrive, significantly increasing read tail latency.

Consider this example: given key-sequence number pairs (A,t1) and (B,t2) mapped to different physical logs with t1 < t2, if we read B first and then attempt to read A, the read session will wait for A to reach sequence number t3 > t2.

The advance time background task periodically checks for new writes and captures a tail snapshot containing all physical sublog tails, associating them with a sequence number. It then sends this information to the replica, which updates its replayed max sequence number at the ReadConsistencyManager.

The replica maintains its own background consumer task to process incoming signals as they arrive. The replica waits until its background replay reaches at least the provided tail snapshot before updating the max sequence number for that sublog. Since sequence number updates are monotonic, they can be applied multiple times, allowing the consumer to converge eventually toward the snapshot tail.

# Transaction Replay

Garnet supports two distinct types of transactions, each with different behaviors and requirements:

1. **MULTI-EXEC transactions** — These follow the standard RESP protocol and allow users to dynamically declare operations at runtime, accumulating them within a transaction and executing them atomically when the EXEC command is issued.

2. **Custom transaction procedures** — These are server-side procedures defined programmatically at compile time and registered with the Garnet server, providing a more structured alternative for complex multi-key operations.

## Replay Behavior During Replication

The replay behavior differs between these two transaction types, particularly when replicating across multiple physical sublogs.

**For MULTI-EXEC transactions:** The replica must gather and buffer all individual operations sequentially until it encounters the associated transaction commit marker before initiating the actual replay of all buffered operations.

**For custom transaction procedures:** Replay can begin immediately upon encountering the custom transaction body record, which itself acts as the commit marker and contains the complete transaction definition.

## Single-Log Replay

When operating with a single AOF log, both transaction types employ the same fundamental replay mechanism: the replay process encounters the commit marker, acquires the necessary locks for all keys specified in the transaction, and then executes the associated operations in sequence. This approach is straightforward since all operations are naturally ordered within a single sequential log.

## Multi-Log Replay

When operating with multiple physical sublogs, both transaction types must perform an additional synchronization step to maintain strict isolation guarantees. This is necessary because the keys involved in a transaction may be distributed across multiple physical sublogs, and each sublog is replayed independently by its own background task. The core challenge is ensuring that all transaction operations complete across all involved sublogs before allowing subsequent operations to proceed.

The replay behavior diverges at this point:

- **MULTI-EXEC transactions** allow for parallel replay of the operations encountered across different physical sublogs.
This method of parallel replay is subject to the constraint that the transaction cannot complete until all operations across all sublogs have finished to maintain isolation.

- **Custom transaction procedures** replay is currently restricted by the fact that the body of the transaction is programmatically defined, disallowing parallel operation replay.
Hence, only a single designated replay background task is used to execute the entire transaction body sequentially.
The remaining participating replay tasks suspend their replay operation until the main replay tasks completes.
