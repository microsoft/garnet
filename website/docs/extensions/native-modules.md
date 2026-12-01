---
id: native-modules
sidebar_label: Native Modules
title: Native Modules (Valkey Module API)
---

# Native Modules

Garnet can load **native modules written against the Valkey module API** (`valkeymodule.h`): shared objects that
export `ValkeyModule_OnLoad` (or the legacy `RedisModule_OnLoad`) and resolve the API through `GetApi`. The source
language does not matter (C, C++, Rust); the binary interface does. Garnet reports itself to modules as Valkey 9.1.

:::warning
A native module is arbitrary code running inside the Garnet process: it sees every key and can crash the server.
Load only modules you trust. The feature is off by default and available on Linux only.
:::

## Enabling and loading

```bash
# at startup (required for modules whose data is in a checkpoint or the AOF)
GarnetServer --enable-native-modules --loadmodule "/path/to/module.so arg1 arg2" \
             --module-config "mymodule.threshold=5"

# at run time (also needs --enable-module-command local|yes and --native-module-dir)
MODULE LOAD /opt/garnet/modules/module.so arg1 arg2
MODULE LOADEX /opt/garnet/modules/module.so CONFIG mymodule.threshold 5 ARGS arg1 arg2
MODULE LIST
MODULE UNLOAD mymodule
```

| Option | Meaning |
|---|---|
| `--enable-native-modules` | Master switch (default off). Without it nothing of the host exists |
| `--loadmodule "path [arg ...]"` | Modules to load at startup, before recovery. A failure is fatal |
| `--module-config "module.parameter=value"` | Values for configuration parameters of modules loaded at startup |
| `--native-module-dir` | Directories modules may be loaded from (see *Load security*) |
| `--native-module-sha256 "path=hex"` | SHA-256 pins: a pinned module loads only if its file matches |
| `--native-module-require-pin` | Refuse a module that has no pin |
| `--native-module-relaxed-checks` | Development only: skip the ownership, permission, loader environment and dependency checks |
| `--native-module-shim-path` | Location of `libgarnet_module_shim.so` when it is not next to the server binaries |
| `--dynamic-lock-wait-timeout` | Bound on a module command's wait for a key it did not declare (see below) |

`MODULE UNLOAD` runs the module's `OnUnload` and removes its commands, configuration parameters, subscriptions and
filters. As in Valkey it is refused while the module has registered a data type, has blocked clients or pending
timers, or exports an API another module uses. A module image is loaded at most once per process; a C++ image that
the dynamic loader keeps mapped after an unload cannot be loaded again without a restart.

The host needs a small native library, `libgarnet_module_shim.so` (`libs/native/garnet-module-shim`), which is built
with the system C compiler when Garnet is built on Linux.

### Load security

Every check is made before any code of the module runs.

- **Location.** `MODULE LOAD` / `LOADEX` load only from the directories given with `--native-module-dir`; with none
  configured, a client cannot load a module at all. Modules named by `--loadmodule` are the operator's own
  configuration: they must lie inside a module directory only when directories are configured.
- **Real path.** The checks are made on, and the image is mapped from, the real path of the file (symbolic links
  resolved), which must be a regular file.
- **Immutability.** A module that is subject to the location check, its directory and that directory's ancestors must
  not be writable by group or others, and must be owned by root or by a user other than the one the server runs as.
- **Loader environment.** `LD_PRELOAD`, `LD_AUDIT` and `LD_LIBRARY_PATH` must not be set.
- **Dependencies.** Every shared library the module needs is a platform library (libc, libm, libstdc++, ...) or a
  file next to the module, checked in turn; run paths may only name the module's own directory.
- **Integrity.** A module with a SHA-256 pin loads only if its file matches; with `--native-module-require-pin` a
  module without a pin does not load.

Every load, with the module's path, size, hash and the user who asked for it, is written to the server log.

## How module code runs

A module command is a [dynamic procedure](dynamic-procedures.md) with a native body:

- **One thread per module.** Each module has its own affinity group, so all of its code (`OnLoad`, commands, timers,
  notification and event callbacks, type callbacks) runs on one owner thread, one piece at a time, as on Valkey's
  main thread. Other clients, and other modules, keep running in parallel.
- **Keys are locked.** The keys a command declares (`CreateCommand`'s first/last/step, or key specs given with
  `SetCommandInfo`) are locked before the command function runs; any other key is locked when the module opens it
  (`OpenKey`, `Call`). Locks are held until the command ends. A module command is therefore atomic with respect to
  every other client, as in Valkey.
- **Propagation is the module's**, as in Valkey: nothing is written to the AOF unless the module calls
  `ReplicateVerbatim`, `Replicate` or `Call` with `!`. The propagated commands are replayed at recovery and on
  replicas by running them again, so the module must be loaded there too.
- **Module data types** are stored as objects in Garnet's store: `TYPE`, `DEL`, `EXISTS`, `EXPIRE`, `RENAME` work on
  them, they are written to checkpoints and to disk with the type's `rdb_save`, read back with `rdb_load`, and
  freed with the type's `free` callback. A value read back from disk is materialized only when the module asks for
  it. AUX data (`aux_save` / `aux_load`) is saved with every checkpoint and sent to a replica with a full sync,
  diskless or not; `aux_load` runs with keyspace access.

## Cluster mode and replication

Garnet replicates in cluster mode (`--cluster`); a module must be loaded on every node, with the same arguments.

- **Replication.** A replica re-runs the commands a module propagated, as it applies its primary's stream, and tells
  its modules of every key it changes. A change that is replicated as an operation on the key (`HSET`, `RPUSH`,
  `INCR`, `EXPIRE`, `DEL`, ...) is reported under the name it has on the primary. A change that is replicated as a
  whole value or as a removal is reported as that: the target of a `RENAME` as `restore` and its source as `del`; a
  key that expires as `expired` on the primary, which removes it, and as `del` on the replica. A replica that
  attaches later gets the modules' values and their AUX data with the full sync.
- **Roles.** `GetContextFlags` reports the node's role, and the `ReplicationRoleChanged`, `ReplicaChange` and
  `PrimaryLinkChange` events follow failovers. A replica refuses a module command that is flagged `write`, like any
  other write.
- **Keys the command line declares** are checked like those of any command before the command runs (`MOVED`, `ASK`,
  `CROSSSLOT`, `CLUSTERDOWN`).
- **Other keys follow Valkey's rules.** The key API (`OpenKey` and the calls that take a key name) is not checked
  against the slots of the node: a module reads, scans and indexes what the node holds, on a replica too and whatever
  the slots. A command issued with `Call` is checked by itself: its keys must hash to one slot that the node serves to
  the client the module is running for (a replica serves reads to a client that sent `READONLY`; a timer or a
  background thread runs for no client and is served by a primary only). Otherwise `Call` returns `NULL` with `errno`
  `EPERM` (`ENETDOWN` when the cluster is down), or an error reply with the `E` flag, and the module carries on.
  As in Valkey, nothing stops a module from writing through the key API on a replica, or to a key of a slot the node
  does not own: such a write stays on that node. Modules that write on their own check the node's role first.
- **Slot migration.** Values of module data types migrate with their slots. A module that follows the keyspace is
  told of each key that arrives (`restore`) and of each key that leaves (`del`), on the nodes involved and on their
  replicas.
- **Cluster API.** `GetClusterNodesList`, `GetClusterNodeInfo`, `GetMyClusterID`, `GetClusterSize`, the slot helpers
  and `SendClusterMessage` / `RegisterClusterMessageReceiver` work over Garnet's cluster bus. A module's `Call` of
  `CONFIG GET` for `port`, `tls-port`, `bind` or `loglevel`, which Garnet's own `CONFIG GET` does not know, is
  answered as Valkey answers it.

## What is supported

| Area | Notes |
|---|---|
| Commands, subcommands, replies, strings, memory | Arity, flags, key specs and documentation from `SetCommandInfo` are served by `COMMAND`; ACL categories with `AddACLCategory` / `SetCommandACLCategories` |
| Key API | Strings (including DMA), lists, hashes, sorted sets with ranges, expiry, module types. It raises no keyspace events, as in Valkey |
| `Call` | Data commands, plus keyless introspection commands (`CONFIG GET`, `INFO`, `DBSIZE`, `TIME`, `ROLE`, `ACL` reads, `CLIENT` reads, `COMMAND`, `CLUSTER` reads) and `PUBLISH` |
| `MULTI`/`EXEC` and Lua | Module commands run inside transactions and scripts; what they propagate becomes part of the transaction |
| Blocking | `BlockClient`, `BlockClientOnKeys`, `BlockClientOnAuth`, timeouts, `CLIENT UNBLOCK`, disconnect callbacks |
| Threads | Thread-safe contexts (`ThreadSafeContextLock` takes the module's place on its thread), `EventLoopAddOneShot`, `EventLoopAdd` / `EventLoopDel` for file descriptors |
| Keyspace notifications | `SubscribeToKeyspaceEvents`, `NotifyKeyspaceEvent`, `AddPostNotificationJob` (see below) |
| Server events | `FlushDB`, `Loading`, `Persistence`, `Shutdown`, `CronLoop` (10 Hz), `ModuleChange`, `Config`, `SwapDB`, `ClientChange`, `ReplicationRoleChanged`, `ReplicaChange`, `PrimaryLinkChange` |
| Scans | `Scan`, `ScanKey`, `DbSize`, `RandomKey` |
| Configuration | Bool, numeric, string and enum parameters through `CONFIG GET` / `CONFIG SET`, `--module-config` and `MODULE LOADEX ... CONFIG` |
| `INFO` | Sections registered with `RegisterInfoFunc` appear in `INFO`, `INFO EVERYTHING`, `INFO MODULES` and `INFO <module>`; `GetServerInfo` reads the server's |
| ACL and clients | Module users, `ACLCheck*`, authentication callbacks (synchronous or blocking), client information |
| Command filters | Filters see, and may rewrite, every command before it runs |
| Cluster | Node list and node information, slot helpers, node-to-node messages (`SendClusterMessage`) |
| Other | Timers, dictionaries, shared APIs between modules, digests, `mem_usage` and `mem_usage2` |

### Keyspace notifications

Garnet publishes no keyspace events to pub/sub channels; modules are told directly.

- A module hears of the keys a command wrote after the command has run, in the order the commands ran, on its own
  thread. A module command issued after a write sees that write's notification first.
- Writes made through `Call`, writes replayed from the AOF (recovery, replicas), keys that arrive or leave with a
  migrating slot and a module's own `NotifyKeyspaceEvent` are reported. Writes made through the key API are not, as
  in Valkey. A value written whole (the target of a `RENAME`, a key that arrived with its slot, such a write
  replayed on a replica) is reported as `restore`.
- `expired` is reported when the expired key deletion scan removes a key (`--expired-key-deletion-scan-freq`, or
  `EXPDELSCAN`). A key whose time has come but that has not been removed yet reads as missing and is not reported:
  **a module that indexes keys with a time to live needs the scan enabled**, or its index keeps such keys until
  something else touches them. While a module follows the keyspace, the scan's removals are written to the AOF as
  deletes, so that replicas remove the keys and report `del`.
  Garnet does not evict keys, so there is no `evicted` event; `keymiss` and `new` are not raised.

## Differences from Valkey

- **A key that stays locked.** A wait for a key the command did not declare is bounded by
  `--dynamic-lock-wait-timeout`. On timeout the API call fails (`OpenKey` returns `NULL`, `Call` returns `NULL` with
  `errno` `EBUSY`) and, when the command function returns, its reply is replaced by an error, so a module never
  silently treats a locked key as a missing one. Declaring keys avoids this entirely.
- **Database 0 only**, and `SelectDb` to another database fails.
- **`Call`** refuses transaction and connection control, scripting, admin and blocking commands, `SCAN`/`KEYS`
  (use the scan API) and flushes (`NULL`, or an error reply with the `E` flag).
- **`HashSetStringRef`** keeps no reference to the module's buffer: Garnet's store owns its values, which move
  between memory and disk. The field must exist and is given the buffer's bytes if it does not already hold them;
  `HashHasStringRef` is always 0.
- **Memory.** Native values are freed when no record of the in-memory log refers to them any more, so a deleted or
  overwritten value can outlive its key for a while. Garnet's memory budgeting sees a value's `mem_usage` as of the
  time it was created or loaded; `mem_usage2` is handed an empty key name.
- **Command filters** are not applied to the commands another module issues through `Call`.
- **Not available**, because Garnet has no counterpart (the API names resolve and report failure): streams, `Fork`
  and the child process API, RDB files (`RdbLoad`, `RdbSave`), scripting engines, defragmentation (callbacks are
  accepted and never called), LRU/LFU hints, `ResetDataset`, promise replies of blocking `Call`s, the key
  positions API (`getkeys-api`; declare keys with key specs), and the `unlink`, `copy` and `free_effort` type
  callbacks.
- **Server events not raised:** `Key`, `EventLoop`, `ForkChild`, `LoadingProgress`, `ReplAsyncLoad`.
  `IsSubEventSupported` answers accordingly.

`INFO MODULES` lists the loaded modules and the counters of their commands.

## Compatibility testing

Garnet's automated tests load two purpose-built modules
(`test/standalone/Garnet.test.extensions/NativeModules/gtmodule.c` and `gtxmodule.c`) that cover the API above,
standalone and in cluster mode.

The host is also tested against three real modules: **valkey-bloom** (Rust), **valkey-json** (C++) and
**valkey-search** (C++). The tests run them in server processes of their own when their paths are given:

- `ValkeyModuleCompatibilityTests`, on one server: the modules' commands, checkpoints, AOF recovery, index backfill,
  vector search, search over JSON documents.
- `ValkeyModuleClusterCompatibilityTests`, on clusters of two to four nodes: replication to a replica that attaches
  before the data, after it, or after a checkpoint, with disk-based and diskless full sync; module commands inside
  `MULTI`/`EXEC` and Lua scripts; a replica that attaches under load, is killed and comes back; failover; slot
  migration; expiring keys; and valkey-search's coordinator, with searches that cover every shard from any node.

```bash
test/standalone/Garnet.test.extensions/NativeModules/build-valkey-modules.sh /some/work/dir
export GARNET_TEST_VALKEY_BLOOM=... GARNET_TEST_VALKEY_JSON=... GARNET_TEST_VALKEY_SEARCH=...   # printed by the script
dotnet test test/standalone/Garnet.test.extensions --filter FullyQualifiedName~ValkeyModule
```

Without the variables the tests are reported as ignored.

### Notes on valkey-search

- **Across shards.** Without `--use-coordinator` (a module argument: `--loadmodule "libsearch.so --use-coordinator"`)
  each primary has its own indexes, replicated to its replicas, and a search covers the keys of the node it runs on.
  With it, an index created on any node exists on all of them and a search covers the cluster. The coordinator of a
  node listens on the node's port plus 20294, which must be free and reachable from the other nodes.
- **Index definitions after a restart, with the coordinator.** They are restored from the checkpoint (they are part
  of the module's AUX data). A definition created since the last checkpoint is in the AOF as valkey-search's
  `FT.INTERNAL_UPDATE` (with the coordinator, `FT.CREATE` itself is not logged), which the module, when it is
  replayed at start-up on a primary, records without creating the index. This is the module's behaviour since its
  commit `c333fb3` (June 2026), not Garnet's: Valkey 9.2.1 loses the same indexes when it restarts from an AOF whose
  base file predates them, and keeps them after `BGREWRITEAOF`. Take a checkpoint (`SAVE`, or `--checkpoint-freq`)
  after creating or dropping indexes. Without the coordinator, and on replicas, index definitions are replayed from
  the AOF as well.
- **Keys that expire.** Enable the expired key deletion scan (see *Keyspace notifications*).
