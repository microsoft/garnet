---
id: native-device
sidebar_label: Native Device on Linux
title: Native Storage Device on Linux
---

# Native Storage Device on Linux

`NativeStorageDevice` is the `IDevice` that Tsavorite and Garnet use by default on Linux x64. It submits IO through a native
library, `libnative_device.so`, to the kernel's libaio or io_uring interface. This page explains how it is put together: the
kernel rings it submits to, the threads that collect completions from them, the shards and completion slots that track each IO,
and the rules that keep a completion thread from ever waiting on its own device. Its settings are described in
[Device Tuning](../device-tuning.md), and its terms are defined in the [glossary](#glossary) at the end.

## Overview {#overview}

- A [**device**](#g-device "One NativeStorageDevice object: the storage behind one log, such as a store's log or one AOF log. Everything on this page exists once per device.")
  is one `NativeStorageDevice` object: the storage behind one log, such as a store's log or one AOF log. Everything on this page
  exists once per device.
- For each device, the native library opens one or more kernel
  [**rings**](#g-ring "A kernel queue through which the process hands IOs to the kernel and gets their completions back: a libaio io_context or an io_uring instance."):
  queues through which the process hands IOs to the kernel and gets their completions back.
- On Linux, the kernel does not hand completions to a thread. A thread of the process must
  [**reap**](#g-reap "Ask the kernel for a ring's finished IOs and run their callbacks.") them: ask the kernel for the finished IOs
  and run their callbacks. Each device starts a few
  [**drainers**](#g-drainer "A dedicated thread of one device that only reaps that device's rings and runs the callbacks. Also called a completion thread. Linux only."),
  dedicated completion threads that do nothing else. Each drainer owns some of the rings.
- Any thread can [**submit**](#g-submit "Hand an IO to the device. The call returns before the IO is done, and the IO's callback runs when it completes.")
  an IO. The device tracks each IO from submission to callback with a
  [**completion slot**](#g-slot "A managed entry that holds one in-flight IO's callback and context. Its index travels through the kernel with the IO and identifies it at completion."),
  which holds the IO's callback. Slots belong to
  [**shards**](#g-shard "An in-flight counter and a list of free completion slots, shared by a subset of the device's submitting threads."):
  a shard is an in-flight counter and a list of free slots, shared by a subset of the submitting threads so that their per-IO
  updates do not share cache lines.
- A thread's ring and its shard are chosen independently, each round-robin when the thread first uses the device.
- A submission can need a free completion slot and room in its ring, and only reaping frees either. A drainer runs IO callbacks,
  and a callback can submit to the same device. If that submission waited, the drainer would be waiting for something only it
  can provide. So a drainer never waits on its own device: it takes slots from a shard of its own, makes a single native submission
  attempt, and keeps whatever the kernel refuses in a list that it retries after each reap
  ([details](#drainer-never-waits)).

```mermaid
flowchart LR
  S["Submitting threads<br/>(requests, flushes, commits)"]
  subgraph Managed["NativeStorageDevice (managed), one per device"]
    SH["Shards: an in-flight counter<br/>and 256 completion slots each"]
    RS["results array: the callback and<br/>context of each slot"]
  end
  subgraph Native["Native library (C++)"]
    NE["Native epoch and<br/>segment files"]
    R0["Ring 0"]
    R1["Ring 1"]
  end
  K[("Kernel and disk")]
  D0["Drainer 0"]
  D1["Drainer 1"]
  S -->|"1 take a slot"| SH
  SH --- RS
  S -->|"2 submit"| NE
  NE --> R0
  NE --> R1
  R0 <--> K
  R1 <--> K
  D0 -->|"3 reap"| R0
  D1 -->|"3 reap"| R1
  D0 -->|"4 run the callback, free the slot"| RS
  D1 -->|"4 run the callback, free the slot"| RS
```

## Linux asynchronous IO in brief {#linux-async-io}

**Windows, for contrast.** A file opened for overlapped IO is bound to an IO completion port. When an IO finishes, the kernel queues
its completion to the port, and .NET ThreadPool threads run the callbacks. The caller sizes nothing, and a thread that blocks
inside one callback does not stop other completions from being delivered. On Windows, Tsavorite's default device is the managed
`LocalStorageDevice`, and `NativeStorageDevice` uses the native library's IOCP backend; either way completions run on ThreadPool
threads and no drainers are started, so nothing on this page about drainers applies there.

[**libaio**](#g-libaio "Linux's older asynchronous IO interface: io_setup, io_submit, io_getevents. The default backend.") is
Linux's older asynchronous IO interface, and the default backend:

- `io_setup(depth)` creates an **io_context**: a kernel ring with a fixed capacity, reserved from a machine-wide budget
  (`fs.aio-max-nr`, 65536 by default).
- `io_submit` hands IOs to the kernel. An IO occupies one unit of the ring's capacity from submission until the process reaps its
  completion with `io_getevents`. A finished IO that nobody has reaped still occupies its unit.
- With no capacity left, `io_submit` accepts nothing (it returns 0 or `-EAGAIN`). The kernel caches free capacity per CPU, so a
  thread on one CPU can be refused while other CPUs still hold some.
- The kernel sizes the ring above what was asked: at least 4 events per CPU, doubled, rounded up to whole pages. For example, a
  ring created with a depth of 32 accepted about 250 reads on a 16-CPU machine and about 510 on a 48-CPU machine.

[**io_uring**](#g-iouring "Linux's newer asynchronous IO interface: a submission queue and a completion queue shared between the process and the kernel. An optional backend.")
is the newer interface, and an optional backend:

- Each instance is two queues shared between the process and the kernel: a **submission queue** (SQ), where the process writes
  request entries, and a **completion queue** (CQ, twice the size of the SQ by default), where the kernel writes completion
  entries.
- `io_uring_get_sqe` returns no entry when the SQ is full, and `io_uring_submit` tells the kernel to take the queued entries. The
  device submits each entry at once, under a per-ring lock, so its SQ is almost always empty. With SQPOLL, an opt-in kernel thread
  that takes entries asynchronously, the SQ can fill.
- When the CQ is full, recent kernels keep further completions on an overflow list rather than refuse submissions: on kernels
  6.18 and 7.0, a depth-32 ring accepted thousands of reads without refusing one. A submission can still be refused with
  `-EAGAIN` or `-EBUSY` in some conditions, which the device treats like a full ring.
- Reaping is reading completion entries and advancing the CQ's head.

**What follows for this design.** A completion stays in its ring until a thread of this process reaps it. Until then its callback
does not run and, with libaio, it keeps occupying ring capacity. If nothing reaps a ring, IO on it stops: no callbacks, and soon no
room for new IO. That is why each device has drainers, and why a drainer must never wait for something that only reaping provides.

## Layers {#layers}

The native sources are in `libs/storage/Tsavorite/cc/src/device/`.

| Layer | Where | What it does |
|---|---|---|
| Log allocator | `AllocatorBase`, `TsavoriteLog` | Decides what to write and read: page flushes, record and page reads. Calls `IDevice.WriteAsync` / `ReadAsync` with a callback and a context object. |
| `NativeStorageDevice` (managed) | `libs/storage/Tsavorite/cs/src/core/Device/NativeStorageDevice.cs` | Per-device bookkeeping: shards, completion slots, in-flight counts and the read throttle. At the first IO it creates the native device and starts the drainers. Calls the native library through P/Invoke. |
| C ABI | `native_device_wrapper.cc` | The exported functions. `NativeDevice_ReadAsync` / `NativeDevice_WriteAsync` retry while the ring is full; `NativeDevice_TryReadAsync` / `NativeDevice_TryWriteAsync` make one attempt; `NativeDevice_QueueRunFor` reaps one ring, optionally blocking; `NativeDevice_TryComplete` / `NativeDevice_TryCompleteMine` reap without blocking. Stops C++ exceptions at the boundary. |
| `NativeDeviceImpl` | `native_device.h` | Maps a [device address](#g-device-address "Segment number in the high bits, offset in the low bits. Segment s is the file name.s.") to a segment file, and holds the [native epoch](#g-native-epoch "The native library's own C++ epoch, which keeps the open segment-file table alive while a submission uses it. Unrelated to Tsavorite's C# LightEpoch."), which keeps the open-file table alive while a submission uses it. `SubmitWithEpoch` retries a refused submission; `SubmitOnceWithEpoch` does not. |
| File layer | `file_linux.cc`: `QueueFile::ScheduleOperation` (libaio), `UringFile::ScheduleOperation` (io_uring) | Builds the kernel request and submits it to the calling thread's ring. If the kernel refuses, it tries up to 17 times with a `sched_yield` between tries, then returns [`Status::Pending`](#g-pending "The kernel refused the submission through the whole yield budget: nothing was submitted, and no completion will arrive for this attempt.") having submitted nothing. |
| IO handler | `file_linux.h`: `QueueIoHandler` (libaio), `UringIoHandler` (io_uring) | Owns the device's rings, picks the calling thread's ring, and reaps (`QueueRunFor`, `TryComplete`, `TryCompleteMine`). |
| Kernel | | Does the IO and posts its completion to the ring. |

There are two unrelated epochs. Tsavorite's `LightEpoch` (C#) protects log memory; see [Epoch Protection](epochprotection.md).
The native library has its own C++ epoch inside `NativeDeviceImpl`, which protects only the segment-file table; this page calls it
the native epoch.

## Threads {#threads}

- **Submitters**: any thread that calls `ReadAsync` or `WriteAsync`. In Garnet: request threads (.NET ThreadPool threads) reading
  records or appending to the AOF, flush and checkpoint work, and drainers themselves, when a callback submits.
- **Drainers** (`NativeStorageDevice.CompletionWorker`): dedicated background threads, Linux only, started when the device creates
  its native handle at its first IO. There is one per configured completion thread (Tsavorite's default is 1, Garnet's 4), but no
  more than there are rings. Each owns a contiguous range of rings, split as evenly as possible, and loops: reap, run the callbacks,
  repeat. With one ring it blocks in the kernel for up to 1 second waiting for a completion. With several it polls each without
  blocking, yields when idle, and sleeps 1 ms after 1,024 idle passes, so that waiting on one ring never hides another's
  completions.
- [**Inline reapers**](#g-inline "A thread that reaps, without blocking, while it waits for something else. The callbacks then run on that thread."):
  three Tsavorite waits also reap, without blocking, on the waiting thread, whose callbacks then run there:
  - `CompletePending` on a store session reaps the calling thread's own ring of the store's log device;
  - a record read waiting on the read [throttle](#g-throttle "Backpressure on record reads: a thread waits while its shard has more reads in flight than its share of the device's limit.")
    reaps its own ring (`AllocatorBase.AsyncGetFromDisk`);
  - an allocation retrying a page turn reaps every ring of its log's device (`TryAllocateRetryNow`, on `RETRY_NOW`). That includes
    an AOF's `TsavoriteLog`, but only briefly: when the log must wait for a flush, allocation returns `RETRY_LATER` instead, and
    the AOF enqueuer only yields.

So whether a thread other than a drainer reaps a ring depends on the workload. Request threads reading from a store's log reap
their own rings constantly, and at high load they are the main reapers; an AOF's rings may have no reaper but its drainers. The
design below does not depend on either.

## Rings and shards {#rings-and-shards}

Both spread threads over groups to avoid contention. They are chosen independently and serve different purposes.

| | Ring (native) | Shard (managed) |
|---|---|---|
| What it is | A kernel queue: a libaio io_context or an io_uring instance | An in-flight counter and a list of 256 completion slots, on their own cache lines |
| Where it is defined | No type of its own: an index into the IO handler's kernel handles, `QueueIoHandler::io_objects_` or `UringIoHandler::rings_` (`file_linux.h`) | No type of its own: an index `s` into parallel arrays of the device. `shardInFlight[s]` is a `ShardCounter`: the in-flight count and the lease count, padded to 128 bytes. `shardFreeSlots[s]` is a queue of free slot numbers. The shard's 256 slots are its entries in `results` ([below](#completion-slots)). The constructor creates the arrays; `GetShard` returns the calling thread's shard, which `AssignShard` assigns. |
| Why it is split | To spread the kernel's per-ring submission locking over threads | To keep each IO's counter update and slot rental off shared cache lines |
| How a thread gets one | Round-robin, on the thread's first submission to the device (`pick_context_index` / `pick_ring_index`), then kept. Only the last device's choice is cached, so a thread alternating between two devices of one backend is reassigned at each switch. | Round-robin, on the thread's first call into the device (`AssignShard`), then kept for that device |
| Count per device | libaio: one per drainer. io_uring: max(drainers, min(2 × CPUs, 64)). Set by `--device-io-contexts` in Garnet. | `NumShards` = min(2 × CPUs, 32) ordinary shards, plus one [drainer shard](#g-drainer-shard "A shard of a drainer's own, after the ordinary shards. Only that drainer takes its slots, and the throttle does not count it.") per configured drainer |
| What frees capacity | Reaping (libaio; io_uring rarely runs out, as above) | A completion's callback path returns the slot after the callback runs |

For example, with Garnet's defaults on a 16-CPU Linux host and libaio, each device has 4 rings, 4 drainers each owning one ring,
32 ordinary shards and 4 drainer shards. A request thread might submit to ring 2 and take its slots from shard 17: the two numbers
are unrelated. With io_uring there would be 32 rings, 8 per drainer.

The ring a drainer reaps is not necessarily the ring it submits to: its own submissions go to the ring its thread was given
round-robin, which another drainer may own.

```mermaid
flowchart LR
  A["Request thread A"] -->|"submits to"| R1
  A -->|"takes slots from"| S0
  D0["Drainer 0"] -->|"reaps"| R0
  D0 -->|"submits to"| R1
  D0 -->|"takes slots from"| DS0
  D1["Drainer 1"] -->|"reaps"| R1
  subgraph Rings["Rings: native round-robin per thread"]
    R0["Ring 0"]
    R1["Ring 1"]
  end
  subgraph Shards["Shards: managed round-robin per thread"]
    S0["Ordinary shard 0"]
    S1["Ordinary shard 1"]
    DS0["Drainer shard of drainer 0"]
  end
```

## Completion slots and the life of an IO {#completion-slots}

- `results` is a managed array of `NativeResult`, a struct holding a callback and a context object, with one entry per completion
  slot. Its length is `MaxResults`: 256 for each ordinary shard and for each drainer shard. It is allocated at the device's first
  IO. Shard `s` owns entries `s × 256` through `s × 256 + 255`; the drainer shards follow the ordinary ones.
- A submission takes a slot, an index `k`, from its shard's free list, stores its callback and context in `results[k]`, and passes
  `k` to the native library as the IO's context. The native library and the kernel carry `k` with the IO, and at completion the
  native library calls the managed `_callback` with `k`, the error code and the byte count.
- Passing an index rather than a pointer lets the callback and context stay ordinary objects that the garbage collector may move.
- `_callback` runs the IO's callback, then drops the in-flight count of shard `k / 256` and returns `k` to that shard's free list.
  A slot is reused only after its IO has completed, so a late completion never finds another IO's entry.

```mermaid
sequenceDiagram
  participant T as Submitting thread
  participant M as NativeStorageDevice
  participant N as Native library
  participant R as Kernel ring
  participant D as Drainer
  T->>M: WriteAsync(buffer, address, callback, context)
  M->>M: s is this thread's shard, in-flight of s plus 1
  M->>M: take slot k from shard s, store callback and context in results[k]
  M->>N: NativeDevice_WriteAsync(..., context k)
  N->>N: enter the native epoch, find the segment file
  N->>R: submit to this thread's ring
  N-->>M: Ok
  M-->>T: return, the IO is in flight
  Note over R: the disk does the write
  D->>R: reap
  R-->>D: completion carrying k
  D->>M: _callback(k, error, bytes)
  M->>M: run the callback stored in results[k]
  M->>M: in-flight of shard k/256 minus 1, slot k back to its shard
```

## Counters and the throttle {#counters}

- [**In-flight count**](#g-inflight "Per shard: plus 1 when a thread of the shard submits an IO, minus 1 when that IO's callback has finished or its submission failed.")
  (`shardInFlight[s].InFlight`): plus 1 when a thread of shard `s` submits, minus 1 when that IO's callback has finished or its
  submission failed. `Dispose` waits, with a deadline, until every shard is at zero, so that no callback is running when it destroys
  the native handle.
- [**Lease**](#g-lease "The number of threads executing inside a native call on the device right now. Also counted in the in-flight count.")
  (`shardInFlight[s].Leases`): plus 1 while a thread is inside a native call (a submission, a non-blocking reap, a file-size
  query), and also counted in the in-flight count. `Dispose` destroys the native handle only once no lease is held. Drainers take
  none: `Dispose` stops and joins every drainer before it destroys the handle.
- [**activeShards**](#g-activeshards "The number of ordinary shards with IO in flight, roughly the number of active submitting threads. Divides the read throttle."):
  the number of ordinary shards with IO in flight, roughly the number of active submitting threads.
- **Throttle** (`Throttle`, `PerThreadLimit`): before a store record read, the allocator waits while the calling thread's shard
  has more than its share in flight: the device's limit (4096 by default, capped at rings × depth) divided by `activeShards`, and
  at most 128. Only those reads are throttled; flush writes, page reads and submissions from callbacks are not. Drainer shards are
  not counted in `activeShards` and are never throttled.

## What a submission can wait for {#waits}

An ordinary submission (`ReadAsync`, `WriteAsync`), in order:

| Step | Can wait for | Freed by |
|---|---|---|
| The read throttle (store record reads only, in the allocator) | Its shard's in-flight count to fall below its share | Completions; the waiting thread reaps its own ring meanwhile |
| Take a completion slot (`RentSlot`) | A free slot in its shard: it spins | A completion callback returning a slot of that shard, which needs reaping |
| Native submit (`NativeDevice_ReadAsync` / `NativeDevice_WriteAsync`, then `SubmitWithEpoch`) | Room in its ring: on `Status::Pending` it leaves the native epoch, yields, then sleeps 1 ms at a time, and retries | libaio: reaping that ring. io_uring: rarely needed (as above) |

Normally neither of the last two waits happens: a shard has 256 slots and at most 128 throttled reads, and the rings are sized to
hold the throttle. Only unthrottled IO gets near them: flush writes, and submissions from callbacks. The next section shows why a
drainer can never take this path.

## A drainer never waits on its own device {#drainer-never-waits}

Some IO callbacks submit to the device they complete on:

- **Flushing a page in fragments.** A log that commits mid-page flushes the page in pieces, called
  [**fragments**](#g-fragment "A flush of part of a log page. Adjacent fragments of one page may share a disk sector, so one is not written until the one below it completes, and that completion's callback submits it.").
  An AOF's `TsavoriteLog` does this on most commits, since a commit rarely ends at a page boundary. Two adjacent fragments of one
  page can share a disk sector, so they must not be in flight together. A fragment that starts above `FlushedUntilAddress` (the
  address below which the log is on disk) waits in the page's `PendingFlush` list, and when the fragment below it completes, that
  completion's callback submits it (`AllocatorBase.AsyncFlushPagesForReadOnly`, `AllocatorBase.AsyncFlushPageCallback`).
- **Walking a hash chain on disk.** A record read made by a scan or an iterator, which waits for its result, checks the record in
  its completion callback. When the record belongs to another key, or only part of it was read, the callback issues the next read
  (`AllocatorBase.TryVerifyOrReissuePendingRead`).

On Linux, these callbacks run on a drainer.

### Why: an example {#why-an-example}

Take the flush case, and suppose the drainer submitted the next fragment on the ordinary path. It could wait for a free slot in its
shard, an ordinary shard shared with other threads, or for room in its ring. Both are freed only by reaping. When the completions
that would free them are on the drainer's own rings, nothing frees them: the drainer is inside a callback and does not return to
reap, and no other thread is sure to. The drainer would wait for itself, and every completion on its rings would stay unreaped.
For an AOF, flushes would stop, and with them commits; with Garnet's `--aof-commit-wait`, every response would wait for a commit.
With a single drainer and a single ring, Tsavorite's default, nothing else would ever reap that ring.

```mermaid
sequenceDiagram
  participant D as Drainer, the reaper of ring R
  participant F as Flush completion callback
  participant M as Ordinary submit path
  participant R as Ring R
  D->>R: reap, fragment 1 of page P is written
  D->>F: AsyncFlushPageCallback(fragment 1)
  F->>M: WriteAsync(fragment 2), on the drainer
  alt no free slot in the drainer's shard
    M->>M: RentSlot spins until a completion returns a slot
  else ring R refuses
    M->>R: SubmitWithEpoch retries until a completion frees room
  end
  Note over D,R: Only reaping frees a slot or room in ring R, and ring R's reaper is this drainer, waiting inside the callback.
```

### How the design prevents it {#how-it-is-prevented}

`CompletionWorker` gives its thread its drainer shard as the thread's shard on its device (`shardIndex`), before the thread first
touches the device. Every submission reads its thread's shard anyway, so `ReadAsync` and `WriteAsync` recognize one of the
device's own drainers by a shard at or above the ordinary shard count, before taking a slot, and send its submission to
`SubmitFromDrainer` instead of the ordinary path:

1. **A shard of its own.** The drainer takes its slot from its drainer shard, which follows the ordinary shards. No other thread
   uses those slots, and `activeShards` does not count the shard, so the throttle is unaffected.
2. **One native attempt.** It submits through `NativeDevice_TryReadAsync` or `NativeDevice_TryWriteAsync`, which call
   [`SubmitOnceWithEpoch`](#g-single-attempt "One pass of the file layer under the native epoch, returning Status::Pending instead of retrying when the kernel refuses."):
   one pass of the file layer, returning `Status::Pending` instead of retrying.
3. **Defer instead of waiting.** If the drainer's shard has no free slot, or the attempt returns `Status::Pending`, or submissions
   are already deferred, the submission joins the end of the drainer's
   [deferred](#g-deferred "A drainer's submission that could not be made at once. It is kept in the drainer's list, with its in-flight count, and retried after each reap pass.")
   list (`DrainerState`), and the call returns. The submission keeps its in-flight count, and its slot if it got one. Its callback
   still runs exactly once, when the IO completes or fails.
4. **Retry after each reap pass**, oldest first, stopping at the first that is still refused (`RetryDeferredSubmissions`).
5. **Poll while anything is deferred.** A single-ring drainer then polls its ring instead of blocking on it for up to a second,
   because the room it waits for may be freed in a ring that another drainer reaps.
6. **Disposal.** Once `Dispose` publishes disposal, the drainer fails its deferred submissions through their callbacks
   (`FailDeferredSubmissions`), so that `Dispose`'s wait for in-flight IO ends.

Every other submission takes the ordinary path, which adds only a compare of the shard it has already read. A drainer of one device
that submits to another device has an ordinary shard there, so it takes that device's ordinary path: the other device's own drainers
reap its rings, so its waits end without this drainer's help. A drainer is also never throttled on its own device (`Throttle`
returns false for a drainer shard): its shard's in-flight count includes its deferred submissions, which only its own drain loop
retries, so waiting for that count to fall would be a wait on itself.

```mermaid
flowchart TD
  A["Reap my rings<br/>(poll if anything is deferred, else may block up to 1 s)"] --> B["Run each completion's callback"]
  B --> C{"Does the callback submit<br/>to this device?"}
  C -->|no| G["The callback returns"]
  C -->|yes| E{"Nothing deferred, and a free slot<br/>in my drainer shard?"}
  E -->|yes| F{"One native attempt"}
  E -->|no| H["Append to my deferred list"]
  F -->|"Ok, the kernel has it"| G
  F -->|"Pending, nothing submitted"| H
  H --> G
  G --> R["After the pass: retry the deferred list,<br/>oldest first, until one is refused"]
  R --> A
```

### What it guarantees {#guarantees}

- A drainer never waits on its own device, so it always returns to reaping, and its rings always deliver their completions.
- Every submission's callback runs exactly once: at completion, on an error, or at disposal.
- A drainer's submissions reach the kernel in the order it made them.

It does not guarantee how soon a deferred submission is accepted: it waits as long as its ring stays full. The drainer retries
right after each reap pass, so it is first to see room that its own reaping frees, but other submitters compete for room in the
same ring.

### Why it is built this way {#design-constraints}

- **No other thread.** A drainer must not hand its submission to another thread to wait on its behalf, such as a .NET ThreadPool
  worker. On Linux, Garnet's request threads are ThreadPool threads, and some of them block until storage makes progress: an
  allocation waiting for a flush to free log memory, or, with `--aof-commit-wait`, a response waiting for the AOF to commit. A
  ThreadPool full of such threads would never run the handed-off submission, and with the pool capped (`--maxthreads`) that is a
  deadlock.
- **Ask the kernel.** Only the kernel knows whether a ring has room: libaio caches free capacity per CPU, and a finished IO holds
  its capacity until it is reaped. So the drainer does not predict room from its own counts; it makes one attempt and acts on the
  answer. `Status::Pending` means that nothing was submitted and that no completion will arrive for that attempt, so a retry never
  submits an IO twice.
- **Its own slots.** A drainer shard keeps other threads from taking the slots a drainer needs. A drainer's own submissions are not
  throttled, so it can still run out of slots (a scan re-issuing reads, for example); its submission is then deferred.
- **In order.** While anything is deferred, a new submission from the drainer joins the end of the list without an attempt, so no
  deferred submission is overtaken by a later one from the same drainer.
- **Clean teardown.** Deferred submissions hold their in-flight counts, so `Dispose` waits for them like any other IO; the drainer
  fails them once disposal is published, and fails any left when it exits.

### Tests {#tests}

`TsavoriteLogDrainerSubmissionTests` (`libs/storage/Tsavorite/cs/test/test.hlog`, Linux only) holds a `TsavoriteLog` flush
completion on a drainer, with the page's next fragment queued behind it, fills one of the capacities above, then releases the
drainer. Each case checks that the drainer's submission returns at once and that the chained flush completes:

- every slot of every ordinary shard taken;
- a small libaio ring filled from threads pinned one per CPU, so that the kernel refuses the submission and the drainer must defer
  it;
- the same with io_uring, which on recent kernels accepts the submission;
- the libaio case with every .NET ThreadPool worker blocked, showing that progress does not depend on the ThreadPool;
- nothing full, where the submission goes straight to the kernel.

## Invariants {#invariants}

Rules for anyone changing this code:

1. A drainer's submission to its own device never reaches `RentSlot` or `SubmitWithEpoch`: `ReadAsync` and `WriteAsync` divert it
   to `SubmitFromDrainer` before taking a slot.
2. Nothing on that path waits: no throttle, no lock, no other thread.
3. Each submission's callback runs exactly once: at completion (`_callback`), on an immediate error, when disposal was already
   published on entry, when a retry fails, or at disposal (`FailDrainerSubmission`).
4. The in-flight count balances: plus 1 on entry to `SubmitFromDrainer`, minus 1 in `_callback`, an error path, or
   `FailDrainerSubmission`.
5. A slot returns to its own shard: a slot's shard is its index divided by 256.
6. No submission from a drainer overtakes one of its deferred submissions.
7. Deferred submissions are retried after every reap pass, and a drainer polls its rings while any is deferred.
8. `Status::Pending` from the file layer means that nothing was submitted.
9. Code that runs in an IO completion callback must not wait for IO progress on the same device, such as a later completion, a
   slot or ring room: on Linux it runs on a drainer.

## Defaults {#defaults}

| | Tsavorite (`Devices.CreateLogDevice`) | Garnet |
|---|---|---|
| Device on Linux x64 | `NativeStorageDevice` (`Devices.GetDefaultDeviceType`) | The same |
| Device on Windows | The managed `LocalStorageDevice` | The same |
| Backend | libaio (`IoBackend.Default`) | libaio (`--device-io-backend Default`) |
| Drainers per device | 1 | 4 (`--device-completion-threads`) |
| Rings per device | libaio: one per drainer. io_uring: max(drainers, min(2 × CPUs, 64)) | The same, unless `--device-io-contexts` is set |
| Ring depth | io_uring: 4096. libaio: from the throttle's share per ring, 128 to 2048, then capped so that a device reserves at most `fs.aio-max-nr` / 32 events | The same. With the stock `fs.aio-max-nr` of 65536, a libaio device gets 2048 events: Tsavorite 1 ring × 2048, Garnet 4 rings × 512 |
| Read throttle | 4096, capped at rings × depth (2048 in both libaio examples above); at most 128 per shard | The same (`--device-throttle-limit` 0) |
| Ordinary shards | min(2 × CPUs, 32), 256 slots each | The same |
| Drainer shards | One per configured drainer, 256 slots each | The same |
| Completion slots (`MaxResults`) | (ordinary + drainer shards) × 256. With 16 CPUs: (32 + 1) × 256 = 8,448 | With 16 CPUs: (32 + 4) × 256 = 9,216 |

## Names that collide {#names-that-collide}

- **Slot**: on this page, a managed completion slot. Kernel capacity is called room in a ring here, though code comments sometimes
  call it a slot.
- **Shard**: on this page, a managed shard. Native code also says "io_context shards" or "ring shards", meaning rings.
- **Context**: a libaio io_context (a ring), a callback's context object, or the native `IAsyncContext`.
- **Drainer** = completion thread = completion drainer = `CompletionWorker`.
- **io-context** (Garnet's `--device-io-contexts`) = ring.
- **Epoch**: Tsavorite's C# `LightEpoch`, or the native library's own C++ epoch.

## Glossary {#glossary}

#### activeShards {#g-activeshards}

The number of ordinary shards with IO in flight, roughly the number of active submitting threads; the read throttle divides the
device's limit by it. Drainer shards are not counted. [Back to Counters](#counters)

#### Completion slot {#g-slot}

A managed entry, `results[k]`, that holds one in-flight IO's callback and context. Its index `k` travels through the kernel with
the IO and identifies it at completion; the slot is freed after the callback runs. [Back to Completion slots](#completion-slots)

#### Deferred submission {#g-deferred}

A drainer's submission that could not be made at once, because its drainer shard had no free slot or the kernel refused it. It is
kept in the drainer's list with its in-flight count, and retried after each reap pass.
[Back to How the design prevents it](#how-it-is-prevented)

#### Device {#g-device}

One `NativeStorageDevice` object: the storage behind one log, such as a store's log or one AOF log. Rings, drainers, shards and
slots all exist once per device. [Back to Overview](#overview)

#### Device address {#g-device-address}

The address the native library takes: the segment number in the high bits and the offset in the low bits. Segment `s` is the file
`<name>.<s>`. [Back to Layers](#layers)

#### Drainer {#g-drainer}

A dedicated thread of one device that only reaps that device's rings and runs the callbacks; Linux only. Also called a completion
thread; the code is `CompletionWorker`. [Back to Threads](#threads)

#### Drainer shard {#g-drainer-shard}

A shard of a drainer's own, after the ordinary shards. Only that drainer takes its slots, and the throttle does not count it.
[Back to How the design prevents it](#how-it-is-prevented)

#### Fragment {#g-fragment}

A flush of part of a log page. Adjacent fragments of one page may share a disk sector, so a fragment is not written until the one
below it completes, and that completion's callback submits it. [Back to the example](#drainer-never-waits)

#### In-flight count {#g-inflight}

Per shard: plus 1 when a thread of the shard submits, minus 1 when that IO's callback has finished or its submission failed.
Native-call leases are counted in it too. [Back to Counters](#counters)

#### Inline reaping {#g-inline}

Reaping, without blocking, by a thread that is waiting for something else; the callbacks then run on that thread.
[Back to Threads](#threads)

#### io_uring {#g-iouring}

Linux's newer asynchronous IO interface: a submission queue and a completion queue shared with the kernel.
[Back to Linux asynchronous IO](#linux-async-io)

#### Lease {#g-lease}

A count of threads executing inside a native call on the device right now. `Dispose` destroys the native handle only when none is
held. [Back to Counters](#counters)

#### libaio {#g-libaio}

Linux's older asynchronous IO interface (`io_setup`, `io_submit`, `io_getevents`); the default backend.
[Back to Linux asynchronous IO](#linux-async-io)

#### Native epoch {#g-native-epoch}

The native library's own C++ epoch inside `NativeDeviceImpl`. It keeps the open segment-file table alive while a submission uses
it, and is unrelated to Tsavorite's C# `LightEpoch`. [Back to Layers](#layers)

#### Pending {#g-pending}

The native status `Status::Pending`: the kernel refused the submission through the whole yield budget (17 tries, with a
`sched_yield` between them), nothing was submitted, and no completion will arrive for that attempt. `SubmitWithEpoch` retries it;
the single-attempt submits return it. [Back to Layers](#layers)

#### Reap {#g-reap}

Ask the kernel for a ring's finished IOs (`io_getevents`, or reading io_uring completion entries) and run their callbacks.
[Back to Overview](#overview)

#### Ring {#g-ring}

A kernel queue through which the process hands IOs to the kernel and gets their completions back: a libaio io_context or an
io_uring instance. Called an io-context in Garnet's options. [Back to Overview](#overview)

#### Shard {#g-shard}

A managed group of bookkeeping: an in-flight counter and a list of 256 free completion slots, shared by a subset of the submitting
threads so that their per-IO updates do not share cache lines. There is no shard type: a shard is an index into parallel arrays,
`shardInFlight`, `shardFreeSlots` and `results`. [Back to Rings and shards](#rings-and-shards)

#### Single-attempt submit {#g-single-attempt}

`NativeDevice_TryReadAsync` / `NativeDevice_TryWriteAsync`, over `SubmitOnceWithEpoch`: one pass of the file layer under the
native epoch, returning `Status::Pending` instead of retrying when the kernel refuses.
[Back to How the design prevents it](#how-it-is-prevented)

#### Submit {#g-submit}

Hand an IO, a read or a write, to the device. The call returns before the IO is done, and the IO's callback runs when it completes.
[Back to Overview](#overview)

#### Throttle {#g-throttle}

Backpressure on store record reads: a thread waits while its shard has more reads in flight than its share of the device's limit.
Writes are not throttled. [Back to Counters](#counters)

## Related {#related}

- [Device Tuning](../device-tuning.md): the `--device-*` settings, their defaults and the formulas behind them.
- [Epoch Protection](epochprotection.md): Tsavorite's `LightEpoch`.
- [TsavoriteLog Commits and Recovery](tsavoritelog-commits.md): how a `TsavoriteLog` commit becomes durable.
