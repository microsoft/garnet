---
id: native-modules
sidebar_label: Native Modules
title: Native Modules (Valkey Module API)
---

# Native Modules

Garnet can load **native modules written against the Valkey module API** (`valkeymodule.h`): shared objects that
export `ValkeyModule_OnLoad` (or the legacy `RedisModule_OnLoad`) and resolve the API through `GetApi`. The source
language does not matter (C, C++, Rust); the binary interface does.

:::warning
A native module is arbitrary code running inside the Garnet process: it sees every key and can crash the server.
Load only modules you trust. The feature is off by default and available on Linux only.
:::

## Enabling and loading

```bash
# at startup (required for modules whose data is in a checkpoint or the AOF)
GarnetServer --enable-native-modules --loadmodule "/path/to/module.so arg1 arg2"

# at run time (also needs --enable-module-command local|yes)
MODULE LOAD /path/to/module.so arg1 arg2
MODULE LIST
```

| Option | Meaning |
|---|---|
| `--enable-native-modules` | Master switch (default off). Without it nothing of the host exists |
| `--loadmodule "path [arg ...]"` | Modules to load at startup, before recovery. A failure is fatal |
| `--native-module-shim-path` | Location of `libgarnet_module_shim.so` when it is not next to the server binaries |
| `--dynamic-lock-wait-timeout` | Bound on a module command's wait for a key it did not declare (see below) |

`MODULE UNLOAD` is not supported: a module stays loaded until the server stops. A module image is loaded at most once
per process.

The host needs a small native library, `libgarnet_module_shim.so` (`libs/native/garnet-module-shim`), which is built
with the system C compiler when Garnet is built on Linux.

## How module commands run

A module command is a [dynamic procedure](dynamic-procedures.md) with a native body:

- **One thread per module.** Each module has its own affinity group, so all of its code (commands, timers, type
  callbacks) runs on one owner thread, one command at a time, as on Valkey's main thread. Other clients, and other
  modules, keep running in parallel.
- **Keys are locked.** The keys a command declares (`CreateCommand`'s first/last/step) are locked before the command
  function runs; any other key is locked when the module opens it (`OpenKey`, `Call`). Locks are held until the
  command ends. A module command is therefore atomic with respect to every other client, as in Valkey.
- **Propagation is the module's**, as in Valkey: nothing is written to the AOF unless the module calls
  `ReplicateVerbatim`, `Replicate` or `Call` with `!`. The propagated commands are replayed at recovery and on
  replicas by running them again, so the module must be loaded there too.
- **Module data types** are stored as objects in Garnet's store: `TYPE`, `DEL`, `EXISTS`, `EXPIRE`, `RENAME` work on
  them, they are written to checkpoints and to disk with the type's `rdb_save`, read back with `rdb_load`, and
  freed with the type's `free` callback. A value read back from disk is materialized only when the module asks for
  it. AUX data (`aux_save` / `aux_load`) is saved with every checkpoint.

## Differences from Valkey

- **A key that stays locked.** A wait for a key the command did not declare is bounded by
  `--dynamic-lock-wait-timeout`. On timeout the API call fails (`OpenKey` returns `NULL`, `Call` returns `NULL` with
  `errno` `EBUSY`) and, when the command function returns, its reply is replaced by an error, so a module never
  silently treats a locked key as a missing one. Declaring keys in `CreateCommand` avoids this entirely.
- **Not inside `MULTI`/`EXEC` or transactional scripts.** A module command there is refused with an error (its changes
  are propagated by re-running the command, which an enclosing transaction cannot log). Non-transactional scripts can
  call module commands.
- **Database 0 only**, and `SelectDb` to another database fails.
- **`Call`** runs data commands only. Transaction and connection control, pub/sub, scripting, admin and blocking
  commands, scans and `DBSIZE`/`INFO`/`KEYS` are refused (`NULL`, or an error reply with the `E` flag).
- **Memory.** Native values are freed when no record of the in-memory log refers to them any more, so a deleted or
  overwritten value can outlive its key for a while. Garnet's memory budgeting sees a value's `mem_usage` as of the
  time it was created or loaded.
- **Not implemented** (the API names resolve, and return an error, `NULL` or nothing): blocking clients, thread-safe
  contexts, keyspace notifications (`SubscribeToKeyspaceEvents` fails), server events (subscribing succeeds, nothing
  is delivered), `Scan`/`ScanKey`, `DbSize`, `RandomKey`, streams, command filters, module users and ACL checks,
  cluster messaging, `fork`, `INFO` callbacks, defragmentation, scripting engines. `SetCommandInfo` is accepted and
  ignored; registered configuration parameters get their defaults through `LoadConfigs` but are not exposed through
  `CONFIG`.

`INFO MODULES` lists the loaded modules and the counters of their commands.

## Compatibility notes

Garnet's automated tests load a purpose-built module (`test/standalone/Garnet.test.extensions/NativeModules/gtmodule.c`)
that covers the implemented API. The host has also been checked by hand against Valkey's own sample and test modules
(`helloworld`, `hellotype`, `hellodict`, `hellotimer` and the `tests/modules` fixtures for data types, replies,
hashes, lists, sorted sets, subcommands and timers). Modules that need a feature listed under *Not implemented*
either fail to load cleanly (their `OnLoad` returns an error) or lose that feature.
