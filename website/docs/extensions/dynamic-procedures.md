---
id: dynamic-procedures
sidebar_label: Dynamic Procedures
title: Dynamic Procedures
---

# Dynamic Procedures

A *dynamic procedure* is a server-side C# procedure, invoked by name like any command, whose keys are **locked as
it runs**. Each key the body touches is locked on first use (shared for reads, exclusive for writes) and stays locked
until the procedure ends, so the whole invocation is one serializable transaction, with the same semantics and
machinery as `MULTI`/`EXEC`. Unlike a [transaction procedure](transactions.md) the body does not have to name its
keys up front, and unlike a [procedure](procedure.md) its operations are not merely atomic one by one.

| | Transaction procedure | Procedure | Dynamic procedure |
|---|---|---|---|
| Keys | All declared up front (`Prepare`) | Not locked | Declared keys, then lock-as-you-go |
| Isolation | Serializable for the declared keys | Per operation | Serializable (strict two-phase locking) |
| Thread | Network thread | Network thread | Keyed: the caller's thread. Affine: the group's owner thread |
| Shared in-memory state | Unsynchronized | Unsynchronized | Per affinity group, single-threaded, optionally checkpointed |
| AOF | One entry; replay re-runs the C# | Per-operation records | *Effects*: a `MULTI`/`EXEC`-style frame. *Verbatim*: one entry; replay re-runs the C# |
| Exception after a write | Writes stay but are not logged | Writes are logged one by one | Writes stay **and are logged**; the client gets an error |

Dynamic procedures are also what native modules are built on: a command of a
[native (Valkey API) module](native-modules.md) is a dynamic procedure whose body is native code.

## Writing a procedure

```csharp
public sealed class RoutedIncr : CustomDynamicProcedure
{
    // RINCR router: increments the key whose name the string key "router" holds.
    public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx,
        ref CustomProcedureInput input, ref MemoryResult<byte> output)
    {
        var idx = 0;
        var router = GetNextArg(ref input, ref idx);        // declared (read-only): locked before the body runs
        if (api.GET(router, out var target) != GarnetStatus.OK)
            return false;                                    // -ERR Command failed.
        api.Increment(target, out var value, out _);         // locked exclusively on first use
        WriteSimpleString(ref output, value.ToString());
        return true;
    }
}

server.Register.NewDynamicProcedure("RINCR", () => new RoutedIncr(),
    new DynamicProcedureOptions { Mode = DynamicMode.Keyed },
    routedIncrInfo);   // RespCommandsInfo: arity 2, one key spec (index 1, RO)
```

- `api` is an `IDynamicGarnetApi`: a curated, typed surface over strings, hashes, lists, sets and sorted sets, plus
  `DELETE`, `EXISTS`, `EXPIRE` and `RENAME`. Every method locks its keys before it runs. `Scan`, `Keys` and `DbSize`
  look at the whole keyspace without locking it (see *Scans* below).
- `ctx` is the `DynamicProcedureContext`:

  | Member | Meaning |
  |---|---|
  | `Call(name, args…)` | Runs another dynamic procedure, or an allowed built-in command, inside this invocation (same locks, same store version, same AOF frame). The reply (RESP) is valid until the next `Call`. `DynamicCallFlags.CheckAcl` checks the command against the invoking user; `DynamicCallFlags.Resp3` asks for a RESP3 reply (the default is RESP2 whatever the client's protocol) |
  | `Lock(key, mode)` | Locks a key exactly as a first access would, without making the invocation dirty |
  | `Post(name, args…)`, `PostAfter(delay, name, args…)` | Queues another invocation to run after this one ends without an exception. Posts are not durable |
  | `IsDirty`, `Attempt`, `InTransaction`, `IsReplaying` | Whether a write was forwarded; the attempt (1 to 3); whether the frame runs inside `EXEC` or a transactional script; whether it is being replayed |

- The return value has `CustomProcedure` semantics: `true` sends `output` (or `+OK`), `false` sends `output` (or
  `-ERR Command failed.`).
- The instance is created per session, so it is never used concurrently. State shared between sessions belongs in an
  affinity group (below).

The key specifications of the command info given at registration are the procedure's **declared keys**: they are
locked together before the body runs. Everything else is locked when the body first uses it.

## Lock waits, re-runs and busy errors

A procedure that already holds a lock waits for the next one for at most `--dynamic-lock-wait-timeout` (default
100 ms); every such wait is bounded, so there is no deadlock detector and no deadlock. When a wait times out:

- **Before the invocation's first write**, if every procedure entered so far is `ReRunnable` (the default for keyed
  procedures): the attempt is abandoned invisibly, every lock is released, and the body runs again with the keys it
  learned added to its declared batch, which is acquired while holding nothing. After 3 attempts the client gets
  `-TRYAGAIN`.
- **Otherwise** the operation throws `DynamicBusyException` before it has any effect. The invocation keeps its locks;
  the body may catch the exception and finish, try something else, or fail.

To avoid busy errors after a write, lock the keys a body will write (`ctx.Lock`) before its first write, or declare
them.

A re-runnable body must have no side effects outside the keyspace before its first write, and its result must not
depend on how often it ran. There is **no rollback**: a procedure that fails after a write leaves its writes in place
(and logged). Validate before the first write.

## Scans

`api.Scan(pattern, cursor, keys, out nextCursor, count, type)`, `api.Keys(pattern)` and `api.DbSize()` are the
facade's `SCAN`, `KEYS` and `DBSIZE`.

- They are **weakly consistent**: there is no snapshot and the keys are not locked, so a key written while the scan
  runs can be missed or returned twice. A key the body then uses is locked on that use, like any other.
- A scan reads past the keys its own invocation has locked, and sees what the invocation wrote.
- A scan does not read a key that another transaction holds exclusively: it waits for it as it waits for any lock,
  for at most `--dynamic-lock-wait-timeout`, with the same outcome on timeout (a re-run, or `DynamicBusyException`).
- They are refused in a `Verbatim` procedure, whose replay could not repeat them.

## Affinity groups

A procedure registered with `Mode = DynamicMode.Affine` and an `AffinityGroup` runs on the group's **owner thread**
(`garnet-dyn-<group>`), one invocation of the group at a time. The procedures of a group can therefore share
in-memory state without synchronization:

```csharp
public sealed class LbState : IDynamicGroupState            // state of group "lb"
{
    public Dictionary<string, double> Best = new();
    public void Save(Stream s) => JsonSerializer.Serialize(s, Best);
    public void Load(Stream s) => Best = JsonSerializer.Deserialize<Dictionary<string, double>>(s);
}

var state = new LbState();
server.Register.NewDynamicGroupState("lb", state);       // before the server starts
server.Register.NewDynamicProcedure("LB.ADD", () => new LbAdd(state), new DynamicProcedureOptions
    { Mode = DynamicMode.Affine, AffinityGroup = "lb", Propagation = DynamicPropagation.Verbatim }, lbAddInfo);
```

- A procedure may call a procedure of another group: the frame hops to that group's owner thread, after taking the
  group's run lock with a bounded wait (`DynamicBusyException` with `GroupBusy` on timeout).
- **Group state** registered with `NewDynamicGroupState` is saved with every checkpoint and loaded at recovery, on
  the owner thread. The group is quiesced across the checkpoint's version shift, so the saved state is exactly the
  state left by the invocations the checkpoint contains. The state is stored in the checkpoint's metadata, so keep it
  small. Procedures of a stateful group run only in database 0 and are never re-runnable.

## Persistence

`DynamicProcedureOptions.Propagation` of the outermost procedure decides how an invocation reaches the AOF (and
replicas):

- **`Effects`** (default): each write is logged as its own record inside a `MULTI`/`EXEC`-style frame that starts at
  the first write and is committed when the procedure ends, whatever its outcome. Replay runs no C#.
- **`Verbatim`**: one entry with the procedure name and arguments (and the lock set and the run-time outcomes that
  steered the body, such as a busy error). Replay re-runs the procedure. Use it when replay must rebuild group state.
  The body must be deterministic given its arguments, the keyspace and its group state: no clocks, no randomness;
  scans and non-deterministic commands are refused. Verbatim procedures (and group state) must be registered before
  the server starts, on every node.

Changes that an `Effects` procedure makes to group state after the last checkpoint are lost at a crash; keep only
rebuildable state there or use `Verbatim`. A `Verbatim` procedure of a stateful group is refused inside
`MULTI`/`EXEC`, inside a transactional script and under an `Effects` root, where its state change would reach no log.

## MULTI/EXEC, Lua and cluster mode

- Inside `MULTI`, a dynamic command is queued with its declared keys; at `EXEC` it joins the transaction (its extra
  keys are added to the transaction's lock set with bounded waits, and there is no re-run).
- From a Lua script, a dynamic command is its own invocation, or joins the script's transaction when the script is
  transactional. A dynamic command called from a script that itself runs inside `MULTI`/`EXEC` is refused.
- In cluster mode every key is slot-checked: declared keys before the procedure runs, other keys before they are
  locked; all keys of an invocation must hash to one slot. A procedure whose command info lacks the `ReadOnly` flag is
  refused on a replica.
- A replica replays `Effects` writes like any other write and re-runs `Verbatim` invocations, so the procedures (and
  group state) must be registered on every node. Group state reaches a new replica with the full sync it attaches
  with: in the checkpoint it receives, or, with diskless replica sync (`--repl-diskless-sync`), alongside the
  streamed snapshot.

## Registration

| How | Notes |
|---|---|
| `server.Register.NewDynamicProcedure(name, factory, options, commandInfo, commandDocs)` | Any time; `Verbatim` procedures only before the server starts |
| `server.Register.NewDynamicGroupState(group, state)` | Before the server starts |
| `ModuleRegistrar.RegisterDynamicProcedure` / `RegisterDynamicGroupState` | From a C# module's `OnLoad` (`--loadmodulecs`) |
| `REGISTERCS DYNAMIC name numParams className ... SRC path` | The class supplies its `Options` |

Dynamic procedures are ACL'd by name like other custom commands, counted in `INFO MODULES`, and require a single AOF
log (`--aof-physical-sublog-count 1`, `--aof-replay-task-count 1`).

:::tip
`main/GarnetServer/Extensions/DynamicSum.cs` is a minimal example;
`test/standalone/Garnet.test.extensions/DynamicProcedures` has examples of every feature above.
:::
