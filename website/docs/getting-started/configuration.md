---
id: configuration
sidebar_label: Configuration
title: Garnet Configuration
---

## How to Configure Garnet

The Garnet server (GarnetServer.exe) can be configured using a configuration file (e.g. `garnet.conf` or `redis.conf`), while command line arguments can be used to override any settings specified in the file. 
Any settings not specified in either configuration file or command line arguments are set to default valued specified in the [defaults.conf](https://github.com/microsoft/garnet/blob/main/libs/host/defaults.conf) file (path to this file can be overridden via the command line arguments).

Garnet currently supports two configuration file formats:
1) The [`garnet.conf`](#garnetconf) file format (default) - a JSON-formatted collection of settings
2) The [`redis.conf`](#redisconf) file format - a collection of settings in the Redis configuration file format:
    ```
    keyword argument1 argument2 argument3 ... argumentN
    ```
    See Redis [docs](https://redis.io/docs/management/config/) for reference.
    **Important:** Not all redis.conf keywords are supported in Garnet. In order to have full configuration settings coverage, use the `garnet.conf` format.

Specifying a configuration file path (and a default file path) can be done via the command line parameters.
1) For `garnet.conf`:
    ```
    GarnetServer.exe --config-import-path <file-path>
    ```
2) For `redis.conf`:
    ```
    GarnetServer.exe --config-import-path <file-path> --config-import-format RedisConf
    ```

**Note:** To change the path (and/or format) of the defaults configuration file, use the `config-default-import-path` and `config-default-import-format` keywords respectively.

## garnet.conf

The default configuration file format for Garnet, which supports the full-range of configurable Garnet settings.
`garnet.conf` is a JSON-formatted file containing a collection of configuration settings. For all the available settings, see the `defaults.conf` file or refer to the complete Garnet settings [list](#configurable-settings).

## redis.conf

Garnet supports the `redis.conf` file format as a configuration file. Note that not all `redis.conf` keywords are supported. Please see the following list of supported `redis.conf` keywords:

| `redis.conf` keyword      | `garnet.conf` keyword | Notes |
| ----------- | ----------- | ----------- |
| `bind`      | `Address`       | Only the first IP address specified is used; all other addresses are ignored. |
| `protected-mode`   | `ProtectedMode`        | |
| `enable-debug-command`   | `EnableDebugCommand`        | Enable the DEBUG command for `no`, `local`, or `yes` (all) connections. |
| `enable-module-command`   | `EnableModuleCommand`        | Enable the MODULE command for `no`, `local`, or `yes` (all) connections. |
| `port`   | `Port`        | |
| `maxmemory`      | `LogMemorySize`       | |
| `logfile`   | `FileLogger`        | |
| `dir`      | `CheckpointDir`       | |
| `cluster-enabled`   | `EnableCluster`        | |
| `requirepass`      | `Password`       | |
| `aclfile`   | `AclFile`        | |
| `cluster-node-timeout`   | `ClusterTimeout`        | Specified in milliseconds in `redis.conf` and in seconds in `garnet.conf`. The imported value is converted to seconds and rounded up. |
| `tls-port`   | `EnableTLS`        | Value used to indicate if TLS should be used, port number is otherwise ignored
| `tls-cert-file`   | `CertFileName`        | Garnet currently supports TLS using a .pfx file and passphrase, while Redis supports TLS using .crt and .key files. In order to use TLS in Garnet while using redis.conf, convert your certificate to .pfx format (see details in the [security](security.md#using-garnetserver-with-tls) section), then use the .pfx file path as the `tls-cert-file` value. If a passphrase was used when creating the original certificate, specify it in the `tls-key-file-pass` parameter as you would in Redis (or via the `--cert-password` command line argument). When starting the server, use the `--cert-subject-name` command line argument to set the certificate subject name, if applicable. |
| `tls-key-file-pass`   | `CertPassword`        | See `tls-cert-file` notes |
| `tls-auth-clients`   | `ClientCertificateRequired`        | See `tls-cert-file` notes |
| `latency-tracking`   | `LatencyMonitor`        | |
| `commandstats-tracking`   | `CommandStatsMonitor`        | |
| `loglevel`   | `LogLevel`        | |
| `io-threads`   | `ThreadPoolMinThreads`        | |
| `repl-diskless-sync-delay`   | `ReplicaSyncDelayMs`        | |
| `unixsocket`   | `UnixSocketPath`        | |
| `unixsocketperm`   | `UnixSocketPermission`        | |
| `slowlog-log-slower-than`   | `SlowLogThreshold`        | |
| `slowlog-max-len`   | `SlowLogMaxEntries`        | |
| `databases`   | `MaxDatabases`        | |

## Command line arguments

Any setting in Garnet can be also configured by specifying a command line argument. 
If the setting is also specified in the configuration file, it will be overridden by the value specified in the command line. 
For all available command line settings, run `GarnetServer.exe -h` or `GarnetServer.exe -help`, or refer to the complete Garnet settings [list](#configurable-settings).

## Migration pipelining

Set `MigrationPipelineDepth` in `garnet.conf`, or use `--migrate-pipeline-depth`, to control the maximum number of unacknowledged migration batches per worker. The default is `1` (no pipelining); valid values are `1` through `64`.

Migration batches are processed synchronously before acknowledgment. Pipelining overlaps sending with processing without changing acknowledgment semantics. For example:

```json
{
  "MigrationPipelineDepth": 4
}
```

Pipelining uses the existing `CLUSTER MIGRATE` wire format without additional arguments.

Slot migration finishes shipping, acknowledgments, and deletion before scanning the next batch by default. Set `UseScanAheadMigration` to `true` in `garnet.conf`, or pass `--use-scan-ahead-migration true`, to overlap discovery of the next key batch with shipping the current batch. This setting is independent of `ParallelMigrateTaskCount` and `MigrationPipelineDepth` and does not affect explicit-key migration.

Set `MigrationDeleteBatchSize` in `garnet.conf`, or use `--migrate-delete-batch-size`, to control the maximum eligible source keys deleted per epoch-protected scope for slot and explicit-key migration. The default is `256`; any positive integer is accepted, and `1` uses a separate scope per key. Larger values reduce epoch entry/exit overhead but can delay memory reclamation. Batches are limited to the available keys, and partial batches are flushed after iteration. Deletion still follows target acknowledgments, and COPY does not delete source keys.

## Configurable Settings

| `garnet.conf`<br/>keyword | Command line keyword(s) | Type | Valid Values | Description |
| ----------- | ----------- | ----------- | ----------- | ----------- |
| **Port** | ```--port``` | ```int``` | Integer in range:<br/>[0, 65535] | Port to run server on |
| **Address** | ```--bind``` | ```string``` | IP Address in v4/v6 format | Whitespace or comma separated string of IP addresses to bind server to (default: any) |
| **ClusterAnnouncePort** | ```--cluster-announce-port``` | ```int``` | Integer in range:<br/>[0, 65535] | Client port. Zero uses the listening port. Nodes use this unless ClusterPort is set. |
| **ClusterAnnounceIp** | ```--cluster-announce-ip``` | ```string``` | IP Address in v4/v6 format | Client address. Nodes use this unless ClusterAddress is set. |
| **ClusterAnnounceHostname** | ```--cluster-announce-hostname``` | ```string``` |  | Client hostname. |
| **ClusterAddress** | ```--cluster-address``` | ```string``` | IPv4 or IPv6 address, except ```0.0.0.0``` and ```::``` | Peer address. Defaults to the client address. Does not change the listening address. |
| **ClusterPort** | ```--cluster-port``` | ```int``` | Integer in range:<br/>[1, 65535] | Peer port. Defaults to the client port. Does not change the listening port. |
| **ClusterPreferredEndpointType** | ```--cluster-preferred-endpoint-type``` | ```ClusterPreferredEndpointType``` | ip, hostname, unknown | Determines the endpoint type to be advertised to other nodes. (value options: ip, hostname, unknown) |
| **LogMemorySize** | ```-m```<br/>```--memory``` | ```string``` | Memory size | Total main-log memory (inline and heap) to use, in bytes. Does not need to be a power of 2 |
| **PageSize** | ```-p```<br/>```--page``` | ```string``` | Memory size | Size of each main-log page in bytes (rounds down to power of 2; minimum 512). |
| **PageCount** | ```--pagecount``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Number of main-log pages (rounds down to power of 2). This allows specifying less pages initially than LogMemorySize divided by PageSize. |
| **SegmentSize** | ```-s```<br/>```--segment``` | ```string``` | Memory size | Size of each main-log segment in bytes on disk (rounds down to power of 2) |
| **ObjectLogMemorySize** | ```--objectlog-memory``` | ```string``` | Memory size | Total object-log memory buffer in bytes (rounds down to power of 2). Must be at least four times ObjectLogPageSize. Also applies to each Snapshot checkpoint's object log, so object-log memory can double while a Snapshot checkpoint runs. |
| **ObjectLogPageSize** | ```--objectlog-page-size``` | ```string``` | Memory size | Size of each object-log page in bytes (rounds down to power of 2; 4k to 128m). Must be no larger than ObjectLogSegmentSize. Also applies to each Snapshot checkpoint's object log. |
| **ObjectLogSegmentSize** | ```--objectlog-segment-size``` | ```string``` | Memory size | Size of each object-log segment (file) in bytes on disk (rounds down to power of 2). This is the granularity at which object-log files are created and truncated. Also applies to each Snapshot checkpoint's object log. |
| **IndexMemorySize** | ```-i```<br/>```--index``` | ```string``` | Memory size | Start size of hash index in bytes (rounds down to power of 2) |
| **IndexMaxMemorySize** | ```--index-max-size``` | ```string``` | Memory size | Max size of hash index in bytes (rounds down to power of 2) |
| **UseNativeAllocator** | ```--use-native-allocator``` | ```bool``` |  | Route large memory regions (log pages / hash index / recovery frames) through a native (off-managed-heap) direct-VM allocator (mmap/VirtualAlloc) instead of the GC heap. No native library is required. When enabled, size GCHeapHardLimit to leave headroom and monitor 'native_allocator_bytes' in INFO memory. |
| **UseLegacyBufferPool** | ```--use-legacy-buffer-pool``` | ```bool``` |  | Select the per-level ConcurrentQueue SectorAlignedBufferPool instead of the default origin-return (per-thread) pool. The origin-return pool returns each buffer to the thread that allocated it, so it scales with concurrent IO-completion threads under a per-pool byte budget. |
| **BufferPoolMemoryBudget** | ```--buffer-pool-memory-budget``` | ```string``` | Memory size | Per-pool managed byte budget for the default origin-return SectorAlignedBufferPool (ignored when --use-legacy-buffer-pool is set). Bounds total cacheable buffer bytes across all IO-completion threads, reserving 25% for small size-classes and 75% for large. Requests above the pooled ceiling, or beyond the budget, allocate on demand and free on return. Set to 0 to disable buffer caching entirely (applies to both pool backends). E.g. 1g, 8g. |
| **MutablePercent** | ```--mutable-percent``` | ```int``` | Integer in range:<br/>[0, 100] | Percentage of log memory that is kept mutable |
| **EnableReadCache** | ```--readcache``` | ```bool``` |  | Enables read cache for faster access to on-disk records. |
| **ReadCacheMemorySize** | ```--readcache-memory``` | ```string``` | Memory size | Total readcache-log memory (inline and heap) to use if readcache is enabled, in bytes. Does not need to be a power of 2 |
| **ReadCachePageSize** | ```--readcache-page``` | ```string``` | Memory size | Size of each read cache page in bytes (rounds down to power of 2; minimum 512). |
| **ReadCachePageCount** | ```--readcache-pagecount``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Number of readcache-log pages (rounds down to power of 2). This allows specifying less pages initially than ReadCacheMemorySize divided by ReadCachePageSize. |
| **EnableStorageTier** | ```--storage-tier``` | ```bool``` |  | Enable tiering of records (hybrid log) to storage, to support a larger-than-memory store. Use --logdir to specify storage directory. |
| **CopyReadsToTail** | ```--copy-reads-to-tail``` | ```bool``` |  | When records are read from the store's in-memory immutable region or storage device, copy them to the tail of the log. |
| **LogDir** | ```-l```<br/>```--logdir``` | ```string``` |  | Storage directory for tiered records (hybrid log), if storage tiering (--storage-tier) is enabled. Uses current directory if unspecified. |
| **CheckpointDir** | ```-c```<br/>```--checkpointdir``` | ```string``` |  | Storage directory for checkpoints. Uses logdir if unspecified. |
| **Recover** | ```-r```<br/>```--recover``` | ```bool``` |  | Recover from latest checkpoint and log, if present. |
| **Upgrade** | ```--upgrade``` | ```bool``` |  | Up-convert a store written by an earlier release, then exit. The object log is rewritten in current format alongside the original, which is retained under a versioned name, and a fresh checkpoint is taken. Requires --recover and tiered storage; an enabled append-only file is replayed and folded into that checkpoint. Has no effect on a store with no object log or one already in the current format. |
| **DisablePubSub** | ```--no-pubsub``` | ```bool``` |  | Disable pub/sub feature on server. |
| **PubSubPageSize** | ```--pubsub-pagesize``` | ```string``` | Memory size | Page size of log used for pub/sub (rounds down to power of 2) |
| **DisableObjects** | ```--no-obj``` | ```bool``` |  | Disable support for data structure objects. |
| **EnableCluster** | ```--cluster``` | ```bool``` |  | Enable cluster. |
| **CleanClusterConfig** | ```--clean-cluster-config``` | ```bool``` |  | Start with clean cluster config. |
| **ParallelMigrateTaskCount** | ```--parallel-migrate-task-count``` | ```int``` | Integer in range:<br/>[0, 16384] | Number of parallel migrate tasks to spawn when SLOTS or SLOTSRANGE option is used. |
| **UseScanAheadMigration** | ```--use-scan-ahead-migration``` | ```bool``` | true, false | Gather the next slot-migration key batch while shipping the active batch (default: false). When false, scan only after shipping and deletion complete. |
| **MigrationPipelineDepth** | ```--migrate-pipeline-depth``` | ```int``` | Integer in range:<br/>[1, 64] | Maximum unacknowledged migration batches per worker (default: 1). Batches are processed synchronously before acknowledgment. |
| **MigrationDeleteBatchSize** | ```--migrate-delete-batch-size``` | ```int``` | Integer in range:<br/>[1, 2147483647] | Maximum eligible source keys deleted per epoch-protected migration scope (default: 256). Larger values hold epoch protection longer. |
| **AuthenticationMode** | ```--auth``` | ```GarnetAuthenticationMode``` | NoAuth, Password, Aad, ACL, AclWithAad | Authentication mode of Garnet. This impacts how AUTH command is processed and how clients are authenticated against Garnet. Value options: NoAuth, Password, Aad, ACL |
| **Password** | ```--password``` | ```string``` |  | Authentication string for password authentication. |
| **ClusterUsername** | ```--cluster-username``` | ```string``` |  | Username to authenticate intra-cluster communication with. |
| **ClusterPassword** | ```--cluster-password``` | ```string``` |  | Password to authenticate intra-cluster communication with. |
| **AclFile** | ```--acl-file``` | ```string``` |  | External ACL user file. |
| **AclStrictCustomCommands** | ```--acl-strict-custom-commands``` | ```bool``` |  | If true (default), the server refuses to start when an ACL rule references a custom (extension) command name that no loaded module has registered. Set to false to load unresolved names as-is and log warnings. |
| **AadAuthority** | ```--aad-authority``` | ```string``` |  | The authority of AAD authentication. |
| **AadAudiences** | ```--aad-audiences``` | ```string``` |  | The audiences of AAD token for AAD authentication. Should be a comma separated string. |
| **AadIssuers** | ```--aad-issuers``` | ```string``` |  | The issuers of AAD token for AAD authentication. Should be a comma separated string. |
| **AuthorizedAadApplicationIds** | ```--aad-authorized-app-ids``` | ```string``` |  | The authorized client app Ids for AAD authentication. Should be a comma separated string. |
| **AadValidateUsername** | ```--aad-validate-acl-username``` | ```bool``` |  | Only valid for AclWithAAD mode. Validates username -  expected to be OID of client app or a valid group's object id of which the client is part of. |
| **EnableAOF** | ```--aof``` | ```bool``` |  | Enable write ahead logging (append-only file). |
| **AofMemorySize** | ```--aof-memory``` | ```string``` | Memory size | Total AOF memory buffer used in bytes (rounds down to power of 2) - spills to disk after this limit. Must be at least twice AofPageSize. |
| **AofPageSize** | ```--aof-page-size``` | ```string``` | Memory size | Size of each AOF page in bytes (rounds down to power of 2). Must be at least twice the main-log PageSize, since an AOF entry can be as large as the underlying main-log record being written; object commands like LPUSH/HSET can push this even higher. When you raise this, also raise --aof-memory to at least 2x this value. |
| **AofSegmentSize** | ```--aof-segment-size``` | ```string``` | Memory size | Size of each AOF segment (file) in bytes on disk (rounds down to power of 2). This is the granularity at which AOF files are created and truncated. |
| **AofPhysicalSublogCount** | ```--aof-physical-sublog-count``` | ```int``` | Integer in range:<br/>[1, 4] | Number of AOF physical sublogs (i.e. TsavoriteLog instances) used (=1 equivalent to the legacy single log implementation >1: sharded log implementation. |
| **AofReplayTaskCount** | ```--aof-replay-task-count``` | ```int``` | Integer in range:<br/>[1, 256] | Number of replay tasks per physical sublog at the replica. |
| **AofReplayDriftThreshold** | ```--aof-replay-drift-threshold``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | Cross-sublog replay drift, in sequence-number units, tolerated on a replica before a replay-align barrier round is triggered. -1 disables the barrier. |
| **AofReplayDriftCheckFreq** | ```--aof-replay-drift-check-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | How often the cross-sublog drift is re-checked during replay, as a multiple of aof-replay-drift-threshold: one scan per (this value x threshold) sequence-number window system-wide, rotated across replay threads (window index mod virtual sublog count), firing a replay-align round when the drift exceeds the threshold. 0 = readers about to wait are the only round source. |
| **AofReplayBarrierSpinUs** | ```--aof-replay-barrier-spin-us``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | How long a replay thread spins at the replay-align barrier before sleeping: -1 = spin forever, 0 = never spin, >0 = spin up to that many microseconds then sleep. |
| **AofTailWitnessFreqMs** | ```--aof-tail-witness-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Polling frequency of the background task responsible for moving time ahead for all physical sublogs (Used only with physical sublog value >1). |
| **CommitFrequencyMs** | ```--aof-commit-freq``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | Write ahead logging (append-only file) commit issue frequency in milliseconds. 0 = issue an immediate commit per operation, -1 = manually issue commits using COMMITAOF command |
| **WaitForCommit** | ```--aof-commit-wait``` | ```bool``` |  | Wait for AOF to flush the commit before returning results to client. Warning: will greatly increase operation latency. |
| **AofReplayClearAboveTail** | ```--aof-replay-clear-above-tail``` | ```bool``` |  | If true (default), when the AOF is recovered or a replica sync moves its tail, clear everything the AOF device holds above the tail before appending: remove or empty segment files above the tail's segment, zero data above the tail in that segment, and remove commit metadata for commits above the tail. This keeps a later recovery from adopting stale commits left there. Cleared data cannot be salvaged; see [Clearing the AOF above its tail](#clearing-the-aof-above-its-tail) for risks. |
| **AofSizeLimit** | ```--aof-size-limit``` | ```string``` | Memory size | Maximum size of AOF (rounds down to power of 2) after which unsafe truncation will be applied. Left empty AOF will grow without bound unless a checkpoint is taken |
| **AofSizeLimitEnforceFrequencySecs** | ```--aof-size-limit-enforce-frequency``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Frequency (in secs) of execution of the AutoCheckpointBasedOnAofSizeLimit background task. |
| **CompactionFrequencySecs** | ```--compaction-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Background hybrid log compaction frequency in seconds. 0 = disabled (compaction performed before checkpointing instead) |
| **CheckpointFrequencySecs** | ```--checkpoint-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Gap in seconds between automatic checkpoints of all active databases. 0 = disabled. Settable at runtime with `CONFIG SET checkpoint-freq`. The append-only file is not required. |
| **ExpiredObjectCollectionFrequencySecs** | ```--expired-object-collection-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Frequency in seconds for the background task to perform object collection which removes expired members within object from memory. 0 = disabled. Use the HCOLLECT and ZCOLLECT API to collect on-demand. |
| **CompactionType** | ```--compaction-type``` | ```LogCompactionType``` | None, Shift, Lookup, Scan | Hybrid log compaction type. Value options: None - no compaction, Shift - shift begin address without compaction (data loss), Lookup - lookup each record in compaction range, for record liveness checking using hash chain (no data loss; recommended for production use), Scan - scan old pages and move live records to tail (no data loss; NOT RECOMMENDED - builds a temporary parallel KV index proportional to the keyspace, causing significant transient memory use; prefer Lookup) |
| **CompactionForceDelete** | ```--compaction-force-delete``` | ```bool``` |  | Forcefully delete the inactive segments immediately after the compaction strategy (type) is applied. If false, take a checkpoint to actually delete the older data files from disk. |
| **CompactionMaxSegments** | ```--compaction-max-segments``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Number of log segments created on disk before compaction triggers. |
| **EnableLua** | ```--lua``` | ```bool``` |  | Enable Lua scripts on server. |
| **LuaTransactionMode** | ```--lua-transaction-mode``` | ```bool``` |  | Run Lua scripts as a transaction (lock keys - run script - unlock keys). |
| **GossipSamplePercent** | ```--gossip-sp``` | ```int``` | Integer in range:<br/>[0, 100] | Percent of cluster nodes to gossip with at each gossip iteration. |
| **GossipDelay** | ```--gossip-delay``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Cluster mode gossip protocol per node sleep (in seconds) delay to send updated config. |
| **ClusterTimeout** | ```--cluster-timeout``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Cluster node timeout is the amount of seconds a node must be unreachable. |
| **FailoverResetPrimaryTimeout** | ```--failover-reset-primary-timeout``` | ```int``` | Integer in range:<br/>[1, 2147483] | Maximum time in seconds a replica spends retrying to restore the old primary after a failed CLUSTER FAILOVER that the primary had already accepted. |
| **ClusterConfigFlushFrequencyMs** | ```--cluster-config-flush-frequency``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | How frequently to flush cluster config unto disk to persist updates. =-1: never (memory only), =0: immediately (every update performs flush), >0: frequency in ms |
| **ClusterTlsClientTargetHost** | ```--cluster-tls-client-target-host``` | ```string``` |  | Name for the client target host when using TLS connections in cluster mode. |
| **ServerCertificateRequired** | ```--server-certificate-required``` | ```bool``` |  | Whether server TLS certificate is required by clients established on the server side, e.g., for cluster gossip and replication. |
| **EnableTLS** | ```--tls``` | ```bool``` |  | Enable TLS. |
| **CertFileName** | ```--cert-file-name``` | ```string``` |  | TLS certificate file name. Accepts a PKCS#12/PFX file or a PEM-encoded certificate (.pem, .crt, .cer); the format is auto-detected from the file's contents (example: testcert.pfx). |
| **CertPassword** | ```--cert-password``` | ```string``` |  | TLS certificate password (example: placeholder). For a PEM-encoded cert-file-name, this is instead treated as the path to a separate PEM private key file, if the key isn't already included in cert-file-name. |
| **CertSubjectName** | ```--cert-subject-name``` | ```string``` |  | TLS certificate subject name. |
| **CertificateRefreshFrequency** | ```--cert-refresh-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | TLS certificate refresh frequency in seconds (0 to disable). |
| **ClientCertificateRequired** | ```--client-certificate-required``` | ```bool``` |  | Whether client TLS certificate is required by the server. |
| **CertificateRevocationCheckMode** | ```--certificate-revocation-check-mode``` | ```X509RevocationMode``` | NoCheck, Online, Offline | Certificate revocation check mode for certificate validation (NoCheck, Online, Offline). |
| **TlsHandshakeTimeout** | ```--tls-handshake-timeout``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Seconds an accepted connection may take to complete its TLS handshake before the server closes it (0 to disable). |
| **IssuerCertificatePath** | ```--issuer-certificate-path``` | ```string``` |  | Full path of file with issuer certificate for validation. If empty or null, validation against issuer will not be performed. |
| **LatencyMonitor** | ```--latency-monitor``` | ```bool``` |  | Track latency of various events. |
| **LatencyMonitorPrecision** | ```--latency-monitor-precision``` | ```int``` | Integer in range:<br/>[0, 5] | Resolution kept by the latency histograms, in significant decimal digits (0-5). This is relative accuracy at every magnitude: percentiles are reported to within 1 part in 10^N of the value, whether that value is microseconds or seconds. 2 (default) reports to ~1% at ~32KB per histogram, 1 to ~10% at ~5KB, 3 to ~0.1% at ~225KB. |
| **CommandStatsMonitor** | ```--commandstats-monitor``` | ```bool``` |  | Track per-command usage statistics (calls, failures, rejections). Exposed via INFO COMMANDSTATS. |
| **SlowLogThreshold** | ```--slowlog-log-slower-than``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Threshold (microseconds) for logging command in the slow log. 0 to disable. |
| **SlowLogMaxEntries** | ```--slowlog-max-len``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Maximum number of slow log entries to keep. |
| **MetricsSamplingFrequency** | ```--metrics-sampling-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Metrics sampling frequency in seconds. Value of 0 disables metrics monitor task. |
| **QuietMode** | ```-q``` | ```bool``` |  | Enabling quiet mode does not print server version and text art. |
| **LogLevel** | ```--logger-level``` | ```LogLevel``` | Trace, Debug, Information, Warning, Error, Critical, None | Logging level. Value options: Trace, Debug, Information, Warning, Error, Critical, None |
| **LoggingFrequency** | ```--logger-freq``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Frequency (in seconds) of logging (used for tracking progress of long running operations e.g. migration) |
| **DisableConsoleLogger** | ```--disable-console-logger``` | ```bool``` |  | Disable console logger. |
| **FileLogger** | ```--file-logger``` | ```string``` |  | Enable file logger and write to the specified path. |
| **ThreadPoolMinThreads** | ```--minthreads``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Minimum worker threads in thread pool, 0 uses the system default. |
| **ThreadPoolMaxThreads** | ```--maxthreads``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Maximum worker threads in thread pool, 0 uses the system default. |
| **ThreadPoolMinIOCompletionThreads** | ```--miniothreads``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Minimum IO completion threads in thread pool, 0 uses the system default. |
| **ThreadPoolMaxIOCompletionThreads** | ```--maxiothreads``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Maximum IO completion threads in thread pool, 0 uses the system default. |
| **NetworkConnectionLimit** | ```--network-connection-limit``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | Maximum number of simultaneously active network connections across all listeners, or -1 for unlimited. Equivalent to the Redis `maxclients` parameter, and settable at runtime with `CONFIG SET maxclients`. Every inbound connection counts, including replica and cluster gossip links, and at the limit those are refused along with ordinary clients -- Garnet accepts them all on one listener and cannot tell the kinds apart at accept time. Redis also counts cluster bus links against `maxclients`, but accepts them on a separate bus port that applies no limit. Leave headroom for peer links. Lowering it refuses new connections rather than disconnecting established ones. |
| **UseAzureStorage** | ```--use-azure-storage``` | ```bool``` |  | Use Azure Page Blobs for storage instead of local storage. |
| **AzureStorageServiceUri** | ```--storage-service-uri``` | ```string``` |  | The URI to use when establishing connection to Azure Blobs Storage. |
| **AzureStorageManagedIdentity** | ```--storage-managed-identity``` | ```string``` |  | The managed identity to use when establishing connection to Azure Blobs Storage. |
| **AzureStorageConnectionString** | ```--storage-string``` | ```string``` |  | The connection string to use when establishing connection to Azure Blobs Storage. |
| **CheckpointThrottleFlushDelayMs** | ```--checkpoint-throttle-delay``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | Whether and by how much should we throttle the disk IO for checkpoints: -1 - disable throttling; >= 0 - run checkpoint flush in separate task, sleep for specified time after each WriteAsync |
| **FastCommitThrottleFreq** | ```--fast-commit-throttle``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Throttle FastCommit to write metadata once every K commits. |
| **NetworkSendThrottleMax** | ```--network-send-throttle``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Throttle the maximum outstanding network sends per session. |
| **NetworkSendTimeout** | ```--network-send-timeout``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Seconds a client with network-send-throttle responses outstanding may go without accepting any data before the server closes its connection (0 to disable). |
| **NetworkBufferMemoryBudget** | ```--network-buffer-memory-budget``` | ```string``` | Memory size | Process-wide budget for the network buffers held by live client connections, shared across all listeners. While connections are few this is slack and each connection gets the full 128k send and receive buffers; once the budget divided by the live buffer count falls below that, the base size for new buffers adapts down toward a 16k floor so the total stays near the budget. Buffers still grow on demand beyond their base size, so large requests are unaffected. Set to 0 to disable adaptation, leaving per-connection buffers unbounded. |
| **EnableScatterGatherGet** | ```--sg-get``` | ```bool``` |  | Whether to use scatter-gather IO for a run of contiguous GET operations - useful to saturate disk random read IO. MGET always uses scatter-gather. |
| **ReplicaSyncDelayMs** | ```--replica-sync-delay``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Whether and by how much (milliseconds) should we throttle the replica sync: 0 - disable throttling |
| **AofReplayMaxLagBytes** | ```--aof-replay-max-lag-bytes``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | Throttle ClusterAppendLog when replica.AOFTailAddress - ReplicationOffset > AofReplayMaxLagBytes. 0: Synchronous replay,  >=1: background replay with specified lag, -1: infinite lag |
| **AofSyncMaxLagBytes** | ```--aof-sync-max-lag-bytes``` | ```long``` | Integer in range:<br/>[-1, MaxValue] | Stall primary AOF appends when the replication lag exceeds this budget, divided evenly per sublog (each sublog stalls at an even 1/m share). -1: disabled, >=1: max lag in bytes. |
| **MainMemoryReplication** | ```--main-memory-replication``` | ```bool``` |  | Use main-memory replication model. |
| **FastAofTruncate** | ```--fast-aof-truncate``` | ```bool``` |  | Use fast-aof-truncate replication model. |
| **OnDemandCheckpoint** | ```--on-demand-checkpoint``` | ```bool``` |  | Used with fast-aof-truncate replication model. Take on demand checkpoint to avoid missing data when attaching |
| **ReplicaDisklessSync** | ```--repl-diskless-sync``` | ```bool``` |  | Whether diskless replication is enabled or not. |
| **ReplicaDiskBasedSyncChunkSize** | ```--repl-disk-based-sync-chunk-size``` | ```string``` | Memory size from 512 bytes through 512 MiB, subject to device-sector alignment | Maximum Tsavorite checkpoint transfer chunk on the primary; default `16m`, rounded down to a power of two. Settable with `CONFIG SET repl-disk-based-sync-chunk-size` for new transfers; `CONFIG GET` returns effective bytes. Excludes diskless sync, AOF streaming and RangeIndex files. |
| **ReplicaDiskBasedSyncPipelineDepth** | ```--repl-disk-based-sync-pipeline-depth``` | ```int``` | 1 through 64; depth times effective chunk size at most 512 MiB | Maximum unacknowledged disk-based Tsavorite checkpoint chunks per replica on the primary; default `4`; `1` disables pipelining (stop-and-wait). Settable with `CONFIG SET repl-disk-based-sync-pipeline-depth` for new transfers. Same scope as chunk size; independent of replica write policy. |
| **ReplicaDiskBasedSyncWriteBuffers** | ```--repl-disk-based-sync-write-buffers``` | ```int``` | Integer in range:<br/>[0, 8] | Received disk-based Tsavorite checkpoint chunks the replica may hold, queued or being written; default `1`; `0` writes each chunk before receiving the next. Each uses one chunk-sized buffer. Set on the replica; requires restart. Read-only through `CONFIG GET`. |
| **ReplicaDiskBasedSyncWriteBuffersConcurrently** | ```--repl-disk-based-sync-write-buffers-concurrently``` | ```bool``` | | Issue disk-based Tsavorite checkpoint writes concurrently when more than one write buffer is configured; default `false`. Does not change buffer limits or EOF completion. Set on the replica; requires restart. Read-only through `CONFIG GET`. |
| **ReplicaEnableBenchmarkTiming** | ```--repl-enable-benchmark-timing``` | ```bool``` | | Experimental whole disk-based checkpoint shipment/recovery metrics on cluster nodes; default `false` leaves the recorder null. Captured once per replication manager, with no per-chunk counters; independent of DEBUG authorization. Requires restart; read-only through `CONFIG GET` and `CONFIG GET *`. |
| **ReplicaDisklessSyncDelay** | ```--repl-diskless-sync-delay``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Delay in diskless replication sync in seconds. =0: Immediately start diskless replication sync. |
| **ReplicaAttachTimeout** | ```--repl-attach-timeout``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Timeout in seconds for replication attach operation. |
| **ReplicaSyncTimeout** | ```--repl-sync-timeout``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Timeout in seconds for replication sync operations. |
| **ReplicaDisklessSyncFullSyncAofThreshold** | ```--repl-diskless-sync-full-sync-aof-threshold``` | ```string``` | Memory size | AOF replay size threshold for diskless replication, beyond which we will perform a full sync even if a partial sync is possible. Defaults to AOF memory size if not specified. |
| **UseAofNullDevice** | ```--aof-null-device``` | ```bool``` |  | With fast-aof-truncate replication, use null device for AOF. Ensures no disk IO, but can cause data loss during replication. |
| **ConfigImportPath** | ```--config-import-path``` | ```string``` |  | Import (load) configuration options from the provided path |
| **ConfigImportFormat** | ```--config-import-format``` | ```ConfigFileType``` | GarnetConf, RedisConf | Format of configuration options in path specified by config-import-path |
| **ConfigExportFormat** | ```--config-export-format``` | ```ConfigFileType``` | GarnetConf, RedisConf | Format to export configuration options to path specified by config-export-path |
| **UseAzureStorageForConfigImport** | ```--use-azure-storage-for-config-import``` | ```bool``` |  | Use Azure storage to import config file |
| **ConfigExportPath** | ```--config-export-path``` | ```string``` |  | Export (save) current configuration options to the provided path |
| **UseAzureStorageForConfigExport** | ```--use-azure-storage-for-config-export``` | ```bool``` |  | Use Azure storage to export config file |
| **UseNativeDeviceLinux** | ```--use-native-device-linux``` | ```bool``` |  | DEPRECATED: use DeviceType (--device-type) of Native instead. |
| **DeviceType** | ```--device-type``` | ```DeviceType``` | Default, Native, RandomAccess, FileStream, AzureStorage, LocalMemory, Null | Device type (Default, Native, RandomAccess, FileStream, AzureStorage, LocalMemory, Null) |
| **DeviceIoBackend** | ```--device-io-backend``` | ```IoBackend``` | Default, Libaio, Uring | Linux-only IO backend for DeviceType=Native: Default (=libaio), Libaio, or Uring (io_uring). The shipped native library is built with -DUSE_URING=ON and requires liburing.so.2 at load time for all backends; a -DUSE_URING=OFF rebuild only needs libaio. |
| **DeviceCompletionThreads** | ```--device-completion-threads``` | ```int``` | Integer in range:<br/>[1, 64] | Linux-only: Number of IO completion drain threads for DeviceType=Native (default 4, max 64). Under high concurrent pending-read load a single drainer convoys on the completion-signal path and collapses throughput; 4 removes that on both backends. On io_uring this scales further/more CPU-efficiently; libaio benefits less beyond a few. |
| **DeviceThrottleLimit** | ```--device-throttle-limit``` | ```int``` | Integer in range:<br/>[0, 65536] | Per-device max number of in-flight IOs (IDevice.ThrottleLimit). 0 = use the device's built-in default (4096 for DeviceType=Native; 120 for the other in-box Tsavorite devices such as RandomAccess/FileStream). Raising this lets disk-bound workloads keep the queue depth high enough to saturate fast NVMe / io_uring backends. For DeviceType=LocalMemory (which has no device-wide throttle) this instead sets the per-ring in-flight capacity, rounded up to a power of two. |
| **DeviceIoContexts** | ```--device-io-contexts``` | ```int``` | Integer in range:<br/>[0, 4096] | Linux-only, DeviceType=Native: number of independent kernel io_contexts / io_uring rings (ring COUNT), decoupled from --device-completion-threads. Critical for io_uring: set at or above submitter concurrency (roughly your connection count) so each submitter owns a ring and io_submit is contention-free; too few rings serialize submitters on a per-ring lock and cost up to ~3x. libaio is largely indifferent. 0 = device default. |
| **DeviceQueueDepth** | ```--device-queue-depth``` | ```int``` | Integer in range:<br/>[0, 32768] | Linux-only, DeviceType=Native: per-ring kernel submission depth (maxEvents for io_uring_queue_init / libaio io_setup). Orthogonal to --device-io-contexts (ring count) and --device-throttle-limit (aggregate in-flight). 0 = device default. Note: for libaio, io-contexts x queue-depth is drawn from the global fs.aio-max-nr budget. |
| **DeviceUringSqPoll** | ```--device-uring-sqpoll``` | ```bool``` |  | Linux-only, DeviceType=Native + --device-io-backend=Uring: enable io_uring SQPOLL (IORING_SETUP_SQPOLL) so a kernel thread polls the submission queue and submissions are syscall-free. Each ring gets its own poll thread, so submission stays parallel across rings. Off by default (opt-in); ignored for libaio. Busy-polling kernel threads consume CPU, so benchmark it against the default per-submit path. |
| **DeviceUringSqPollIdleMs** | ```--device-uring-sqpoll-idle-ms``` | ```int``` | Integer in range:<br/>[0, 600000] | io_uring SQPOLL poll-thread idle window in milliseconds (sq_thread_idle): how long the kernel poll thread spins after the last submit before parking. 0 = native default (10s). Only meaningful with --device-uring-sqpoll. |
| **DeviceAioMaxDevices** | ```--device-aio-max-devices``` | ```int``` | Integer in range:<br/>[1, 4096] | Linux-only, DeviceType=Native (libaio): target number of Native devices to fit within the machine-global fs.aio-max-nr libaio budget (default 32). libaio io_setup permanently reserves io-contexts x queue-depth events from that global budget per device, so the default per-device reservation is capped at fs.aio-max-nr / this. To recover from io_setup EAGAIN, raise fs.aio-max-nr or raise this (a larger divisor shrinks each device's reservation); lower this to give each device a deeper reservation. Ignored for io_uring (no global budget) and non-Linux. |
| **RevivBinRecordSizes** | ```--reviv-bin-record-sizes``` | ```IEnumerable<int>``` |  | #,#,...,#: The sizes of records in each revivification bin, in order of increasing size.           Supersedes the default --reviv; cannot be used with --reviv-in-chain-only |
| **RevivBinRecordCounts** | ```--reviv-bin-record-counts``` | ```IEnumerable<int>``` |  | #,#,...,#: The number of records in each bin:    Default (not specified): If reviv-bin-record-sizes is specified, each bin is 256 records    # (one value): If reviv-bin-record-sizes is specified, then all bins have this number of records, else error    #,#,...,# (multiple values): If reviv-bin-record-sizes is specified, then it must be the same size as that array, else error                                 Supersedes the default --reviv; cannot be used with --reviv-in-chain-only |
| **RevivifiableFraction** | ```--reviv-fraction``` | ```double``` | Double in range:<br/>[0, 1] | #: Fraction of mutable in-memory log space, from the highest log address down to the read-only region, that is eligible for revivification. |
| **EnableRevivification** | ```--reviv``` | ```bool``` |  | A shortcut to specify revivification with default power-of-2-sized bins.    This default can be overridden by --reviv-in-chain-only or by the combination of reviv-bin-record-sizes and reviv-bin-record-counts. |
| **RevivNumberOfBinsToSearch** | ```--reviv-search-next-higher-bins``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Search this number of next-higher bins if the search cannot be satisfied in the best-fitting bin.    Requires --reviv or the combination of rconeviv-bin-record-sizes and reviv-bin-record-counts |
| **RevivBinBestFitScanLimit** | ```--reviv-bin-best-fit-scan-limit``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Number of records to scan for best fit after finding first fit.    Requires --reviv or the combination of reviv-bin-record-sizes and reviv-bin-record-counts    0: Use first fit    #: Limit scan to this many records after first fit, up to the record count of the bin |
| **RevivInChainOnly** | ```--reviv-in-chain-only``` | ```bool``` |  | Revivify tombstoned records in tag chains only (do not use free list).    Cannot be used with reviv-bin-record-sizes or reviv-bin-record-counts. |
| **ObjectScanCountLimit** | ```--object-scan-count-limit``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Limit of items to return in one iteration of *SCAN command |
| **EnableDebugCommand** | ```--enable-debug-command``` | ```ConnectionProtectionOption``` | no, local, yes | Enable DEBUG command for 'no', 'local' or 'all' connections |
| **EnableModuleCommand** | ```--enable-module-command``` | ```ConnectionProtectionOption``` | no, local, yes | Enable MODULE command for 'no', 'local' or 'all' connections. Command can only load from paths listed in ExtensionBinPaths |
| **ProtectedMode** | ```--protected-mode``` | ```CommandLineBooleanOption``` | true, false, yes, no | Enable protected mode. |
| **ExtensionBinPaths** | ```--extension-bin-paths``` | ```IEnumerable<string>``` |  | List of directories on server from which custom command binaries can be loaded by admin users. MODULE command also requires enable-module-command to be set |
| **LoadModuleCS** | ```--loadmodulecs``` | ```IEnumerable<string>``` |  | List of modules to be loaded |
| **ExtensionAllowUnsignedAssemblies** | ```--extension-allow-unsigned``` | ```bool``` |  | Allow loading custom commands from digitally unsigned assemblies (not recommended) |
| **IndexResizeFrequencySecs** | ```--index-resize-freq``` | ```int``` | Integer in range:<br/>[1, MaxValue] | Hash-index resize check frequency in seconds |
| **IndexResizeThreshold** | ```--index-resize-threshold``` | ```int``` | Integer in range:<br/>[1, 100] | Hash-index Overflow bucket count over total index size in percentage to trigger index resize |
| **IndexOverflowThreshold** | ```--index-overflow-threshold``` | ```int``` | Integer in range:<br/>[1, 10000] | Hash-index overflow bucket count over total index size in percentage at which allocation fails. Same unit as --index-resize-threshold and must exceed it. Overflow buckets hold hash entries that do not fit the main bucket array, so they grow with the number of distinct keys rather than with the size of the data, and no index size setting bounds them. They also chain linearly and are scanned by reads and upserts, so this is the average chain length allowed: 300 permits three overflow buckets per main bucket. Exceeding it fails the write with a clear error instead of growing until the process is OOM-killed. |
| **MaxInlineKeySize** | ```--max-inline-key-size``` | ```string``` | Memory size | Maximum size of a key stored inline in the in-memory portion of the main log. Accepts a memory size (e.g. "1k", "128"). Must be in range [0, 1022] bytes; default is 1022. |
| **MaxInlineValueSize** | ```--max-inline-value-size``` | ```string``` | Memory size | Maximum size of a value stored inline in the in-memory portion of the main log. Accepts a memory size (e.g. "4k", "15m"). Must be in range [0, 16777214] bytes; default is min (1m, PageSize / 2). |
| **InitialIORecordSize** | ```--initial-io-record-size``` | ```string``` | Memory size | Initial IO read size for records on disk. Accepts a memory size (e.g. 4k, 8k). Default is 128 bytes. |
| **FailOnRecoveryError** | ```--fail-on-recovery-error``` | ```bool``` |  | Server bootup should fail if errors happen during bootup of AOF and checkpointing |
| **LuaMemoryManagementMode** | ```--lua-memory-management-mode``` | ```LuaMemoryManagementMode``` | Native, Tracked, Managed | Memory management mode for Lua scripts, must be set to Tracked or Managed to impose script limits |
| **LuaScriptMemoryLimit** | ```--lua-script-memory-limit``` | ```string``` | Memory size | Memory limit for a Lua instances while running a script, lua-memory-management-mode must be set to something other than Native to use this flag |
| **LuaScriptTimeoutMs** | ```--lua-script-timeout``` | ```int``` | Integer in range:<br/>[10, MaxValue] | Timeout for a Lua instance while running a script, specified in positive milliseconds (0 = disabled) |
| **LuaLoggingMode** | ```--lua-logging-mode``` | ```LuaLoggingMode``` | Enable, Silent, Disable | Behavior of redis.log(...) when called from Lua scripts.  Defaults to Enable. |
| **UnixSocketPath** | ```--unixsocket``` | ```string``` |  | Unix socket address path to bind server to |
| **UnixSocketPermission** | ```--unixsocketperm``` | ```int``` | Integer in range:<br/>[0, 777] | Unix socket permissions in octal (Unix platforms only) |
| **MaxDatabases** | ```--max-databases``` | ```int``` | Integer in range:<br/>[1, 256] | Max number of logical databases allowed in a single Garnet server instance |
| **ExpiredKeyDeletionScanFrequencySecs** | ```--expired-key-deletion-scan-freq``` | ```int``` | Integer in range:<br/>[-1, MaxValue] | Frequency of background scan for expired key deletion, in seconds |
| **ClusterReplicationReestablishmentTimeout** | ```--cluster-replication-reestablishment-timeout``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Minimum interval between automatic replication reattachment attempts, in seconds. The default, 0, disables automatic reattachment; the coordinator must explicitly reattach replicas after a lost stream. |
| **ClusterReplicaResumeWithData** | ```--cluster-replica-resume-with-data``` | ```bool``` |  | If a Cluster Replica resumes with data, allow it to be served prior to a Primary being available |
| **EnableVectorSetPreview** | ```--enable-vector-set-preview``` | ```bool``` |  | Enable Vector Sets (preview) - this feature (and associated commands) are incomplete, unstable, and subject to change while still in preview |
| **VectorSetReplayTaskCount** | ```--vector-set-replay-task-count``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Configure how many replay tasks are used to replay VectorSet operations at the replica (default: 0 uses the machine CPU count) |
| **EnableRangeIndexPreview** | ```--enable-range-index-preview``` | ```bool``` |  | Enable Range Index (preview) - this feature (and associated RI.* commands) are incomplete, unstable, and subject to change while still in preview |
| **VectorSetQuantizationTaskCount** | ```--vector-set-quantization-task-count``` | ```int``` | Integer in range:<br/>[0, MaxValue] | Configure how many quantization tasks are used to optimize Vector Set operations (default: 0 uses the machine CPU count; maximum: the machine CPU count) |

[^1]: A string representing a memory size. Can either be a number of bytes, or follow this pattern: 1k, 1kb, 5M, 5Mb, 10g, 10GB etc.

---

## Cost of automatic checkpoints

`--checkpoint-freq` is disabled by default. A value such as `300` seconds is a reasonable starting point. The interval is the gap after one checkpoint completes before the next attempt, so a slow checkpoint does not queue up another one. The first checkpoint is taken one full interval after startup or after the setting is enabled. A checkpoint is taken on every interval whether or not data has changed since the previous one. Checkpoints from `SAVE`, `BGSAVE`, or the AOF size limit do not reset the schedule. The append-only file (AOF) does not need to be enabled.

Garnet checkpoints are not deltas. Each checkpoint writes the portion of the hybrid log still in memory and not yet flushed to a storage tier. For a dataset that fits in memory, this is effectively the whole dataset each time. A hybrid-log-only checkpoint avoids rewriting the hash index but still writes that log region. Disk volume scales with resident data size divided by the interval. Checkpoint files also consume disk space, and checkpoint flushes can affect latency. `--checkpoint-throttle-delay` can reduce the latency impact by extending the flush. Choose the interval based on acceptable recovery data loss and available disk bandwidth.

A scheduled checkpoint covers all active databases. If one database is already being checkpointed, that database is skipped until the next interval and the others are still checkpointed. In cluster mode, only primaries act on the setting; a replica accepts the value and starts using it if it is promoted. A primary checkpoint also causes each replica to checkpoint. While one is running, `SAVE` and `BGSAVE` can return `ERR checkpoint already in progress`, and cluster attach or failover may need to be retried. `CONFIG SET checkpoint-freq` updates the interval without waiting for a running checkpoint; that checkpoint finishes normally, even when the new interval is 0. Changing the interval starts a new wait of the full new interval; setting the current value again has no effect. Shutdown waits for a running checkpoint to finish.

If `--compaction-freq` is 0, checkpointing runs compaction first. With AOF enabled, a completed checkpoint truncates the AOF, so enabling scheduled checkpoints changes how much AOF history is retained. Use `LASTSAVE` for each database and `rdb_last_bgsave_status` in `INFO PERSISTENCE` to confirm completion.

---

## Recovery failures at startup

When Garnet is started with `--recover`, it restores the store from the most recent readable checkpoint and
then replays the append-only file (AOF) on top of it. `--fail-on-recovery-error` controls what happens when
that restore cannot reproduce everything that was durably acknowledged before shutdown.

Startup is refused when **all** of the following hold:

* checkpoint tokens are present in the checkpoint directory, but none of them could be read;
* the surviving AOF cannot cover the resulting gap, because it is disabled or because it begins past the
  first valid log address (a completed checkpoint truncates the AOF up to the address that checkpoint covers);
* `--fail-on-recovery-error` is `true`.

The checkpoint artifacts are left on disk so the failure can be diagnosed, and the reason is logged with the
number of tokens that were found and rejected.

These cases are **not** treated as recovery failures and continue to start normally:

* a fresh directory, with or without `--aof`;
* an AOF-only database whose complete log begins at the first valid address;
* an unreadable checkpoint alongside a complete AOF from the first valid address, because replaying the AOF
  in full reconstructs the database;
* an AOF that begins past the first valid address with no checkpoint tokens at all, which is the normal state
  of a replica that was synchronized without receiving a checkpoint;
* `--fast-aof-truncate` and AOF null-device configurations, which discard AOF history by design.

With `--fail-on-recovery-error` set to `false` (the default) the server still starts on whatever it managed
to recover, and the incomplete recovery is logged as an error.

In cluster mode a primary refuses under the same conditions. A replica reports the same error but continues,
because a full sync from its primary will reconcile it. Cluster startup never purges checkpoint artifacts
when no valid checkpoint could be selected.

---

## Upgrading a store written by an earlier release

An on-disk store keeps its object log in the format of the release that wrote it. A newer release can read it,
but only by taking the older decode path, which prevents the object log from evolving. `--upgrade` converts the
store once, off-line, so later releases read it natively.

```bash
garnet --upgrade --recover --storage-tier --logdir /var/lib/garnet
```

The process recovers the store, rewrites the main log in place, writes the object log in the current format to
`Store/hlog_objs_upgrade`, takes a checkpoint, and exits without accepting connections. It then renames the
original object log to `Store/hlog_objs_pre_upgrade_<timestamp>` and the converted one into its place. **Start the
server normally afterwards; do not pass `--upgrade` again.**

Notes:

* `--recover` and tiered storage are required — there is nothing to convert without an existing checkpoint on disk.
* Cluster mode may stay enabled. The run performs its own offline recovery rather than the role-dependent cluster
  startup path, so it examines the node's store whether it is a primary or a replica — routing through cluster startup
  would let a replica finish without reading its checkpoint at all. It never serves requests or establishes
  replication, and it leaves the node's identity and slot assignment untouched; up-convert each node, then restart it
  normally.
* A multi-database store cannot be up-converted. All databases share one object log, so their conversions would
  overwrite each other; the run fails before renaming anything and leaves the store untouched.
* The append-only file may stay enabled. The run replays it as part of recovery and folds those records into the
  checkpoint it takes, so nothing written after the last checkpoint is lost. Records already covered by that
  checkpoint are skipped by later starts, as usual.
* A store with no object log (`--no-obj`), or one already in the current format, is left untouched — such a run
  takes no checkpoint and renames nothing; any later checkpoint is written in the current format regardless.
* The original object log is retained, not deleted. Remove it once the upgraded store has started successfully.
* The rename is journaled by `Store/hlog_objs.upgrade-marker`. If the process is interrupted mid-rename the marker
  remains, an ordinary start refuses to open the store, and re-running `--upgrade` finishes the rename.

---

## Clearing the AOF above its tail

Recovery restores the AOF to its last readable commit, and a replica sync can move the AOF tail to a position
its primary chooses. Neither changes the AOF files, so whatever was written above the new tail stays on disk:
the rest of a write that a crash interrupted, commits after a corrupted record at which recovery stopped, or a
history that a replica sync replaced. Once new records are appended at the tail, a later recovery can read past
them into that older data and adopt its commits, replaying records that are not part of the current history.

With `--aof-replay-clear-above-tail` (on by default), Garnet clears that data before anything is appended:

* when it recovers the AOF, at startup or at the start of a disk-based replica attach;
* when a replica sync moves the AOF tail;
* when a cluster startup moves the AOF tail up to the checkpoint it recovered.

Clearing deletes the AOF segment files above the tail's segment (a file the device still holds open is emptied
instead), zeroes data above the tail in the tail's segment, removes the commit-metadata files of commits above
the tail or of a replaced history, and writes commit metadata for the tail. A `--fast-aof-truncate` replica does
not clear when it moves its tail while streaming from its primary, because that mode discards AOF history by
design.

Recovery never replays data above the tail, so clearing does not change what is recovered. Its risks are:

* **Cleared data cannot be salvaged.** If recovery stops short of the end of the AOF, for example at a
  corrupted record, everything after that point is erased at once, instead of staying on disk until new
  records overwrite it. To keep an AOF for inspection, copy its directory before starting Garnet, or start with
  clearing turned off.
* **A device error while clearing fails startup or the replica sync**, as a read error during recovery does,
  whatever `--fail-on-recovery-error` is set to.
* **IO.** After a clean shutdown, clearing lists the AOF directory and probes past the end of the data; reads
  past the end of a file return immediately. A page of zeros inside a file is read in full, and the search for
  data stops after `--aof-memory` / `--aof-page-size` such pages in a row. When it finds data, it writes zeros
  from the tail to the end of the last page that holds data: at most one `--aof-segment-size`, when a replica
  sync moves the tail to the start of a full segment.

With clearing turned off, nothing is removed, and instead:

* **A later recovery can adopt stale commits above the tail.** Recovery stops at stale data later on the page
  where the log ends, but when the rest of that page is empty, as when the log's last records fill their page, it
  reads on into stale records on the next page and adopts their commits.
* **A replica keeps the AOF segment files of a history it replaced**, until new records overwrite them.
* **In a cluster, recovery soon after the AOF tail moves can miss every commit since.** A replica sync, or a
  cluster startup that moves the AOF tail up to its recovered checkpoint, restarts commit numbering, so
  recovery starts from the replaced history's commit metadata until Garnet next writes commit metadata, up to
  `--fast-commit-throttle` commits later.

---

## Separate peer and client endpoints

`--cluster-announce-ip`, `--cluster-announce-port`, and `--cluster-announce-hostname`
set the addresses and ports returned to clients, including `MOVED` and `ASK` responses.
`--cluster-preferred-endpoint-type` controls the addresses in `MOVED` and `ASK` responses.

`--cluster-address` and `--cluster-port` set the peer address and port used between nodes.
Omitted settings use the corresponding client values.
The port must be between 1 and 65535.

`CLUSTER NODES`, `CLUSTER ENDPOINT`, `INFO replication`, and `ROLE` return client addresses and ports.
Errors from `CLUSTER FAILOVER` also report client addresses and ports.
Get peer addresses and ports from the server configuration.
`REPLICAOF`, `FAILOVER TO`, and `MIGRATE` accept known client or peer endpoints but connect
through the peer endpoint.

`CLUSTER MEET` connects to the supplied address and port.
The target must be reachable from the node executing the command, not necessarily from the client.
Use peer addresses when client addresses are unreachable between nodes.

Example with separate client and peer addresses:

```text
--bind 10.0.0.4 --port 6379
--cluster-announce-ip 203.0.113.4 --cluster-announce-port 17004
--cluster-announce-hostname cache.example.com --cluster-preferred-endpoint-type hostname
--cluster-address 10.0.0.4 --cluster-port 6379
```

Configure listening ports, networking, and certificates separately.
On startup, configured addresses and ports replace those saved in `nodes.conf`.

### Upgrade compatibility

Gossip starts with the sender's highest supported format. A receiver that cannot read that format replies
with a full configuration in its own highest supported format. The sender retries in that format if it is
supported locally. A successful exchange selects the format for that connection; reconnecting starts negotiation
again. Older releases retain their existing response behavior.

Clusters with identical client and peer endpoints can upgrade directly to 2.2.2 without
first upgrading every node to 2.2.0.
Keep existing addresses and ports throughout the rolling upgrade.
Configure separate client and peer endpoints only after every node runs 2.2.2 or later.

:::warning Downgrade compatibility

Back up `nodes.conf` before upgrading to 2.2.0 or later. Versions older than 2.2.0 cannot
read this file once it has been rewritten by 2.2.0 or later.

:::

---

## Native device IO tuning (Linux)

When `--device-type Native` is used on Linux (the default on x64 Linux), four orthogonal knobs
size the kernel IO path. Each controls exactly one dimension:

| Knob | Controls | Guidance |
| --- | --- | --- |
| `--device-io-backend` | `Libaio` (default) or `Uring` (io_uring) | Both reach the same peak on fast NVMe when sized correctly. |
| `--device-io-contexts` | Ring **count** (independent io_uring rings / libaio io_contexts) | **Critical for io_uring:** set at or above submitter concurrency (~your connection count) so each submitter owns a ring and submission is lock-free; too few rings serialize submitters on a per-ring lock and can cost ~3x. **libaio is largely indifferent** (its kernel io_context mutex is cheap), so it needs no tuning here. |
| `--device-queue-depth` | Per-ring **depth** (kernel submission queue size) | Independent of ring count. For **libaio**, `io-contexts × queue-depth` is drawn from the global `fs.aio-max-nr` budget, so keep the product within that limit (raise `fs.aio-max-nr`, or lower one factor, if device creation fails). io_uring depth is per-ring memory only. |
| `--device-completion-threads` | Number of background completion (drain) threads | Default 4 is sufficient on both backends; a single drainer convoys under high pending-read load. |
| `--device-throttle-limit` | Aggregate **in-flight** reads before backpressure | Software backpressure only — it bounds pinned read-buffer memory and must stay `≤ io-contexts × queue-depth`. Raise it for very high connection counts; the default saturates fast NVMe at typical thread counts. |

Mental model: `io-contexts` = number of submission queues, `queue-depth` = depth of each queue, so
`io-contexts × queue-depth` is the kernel capacity; `throttle-limit` is how much of that capacity the
allocator keeps in flight at once. The most common tuning mistake is running the **io_uring** backend
with too few rings — always set `--device-io-contexts` to cover your submitter concurrency for io_uring.
