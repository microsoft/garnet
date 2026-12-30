// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Threading;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using IoBackend = NativeStorageDevice.IoBackend;

    /// <summary>
    /// Tests that a hybrid-log flush completion on the native Linux device does not submit a write that waits for its own device's completions.
    /// </summary>
    /// <remarks>
    /// A ReadOnly flush of part of a page that starts above FlushedUntilAddress waits in PendingFlush, and the completion of the flush below it
    /// submits it (AllocatorBase.AsyncFlushPageCallback). On the native device that completion runs on a drainer thread, normally the only
    /// thread that reaps its rings' completions (the tests' device has one drainer and one ring), so a submission that waits for capacity that
    /// only reaping frees waits for itself. Two such capacities are tested: the managed completion slots of the submitting thread's shard, and
    /// the kernel's ring. Each test fills one while the drainer is held in the completion of the first flush, releases the drainer, and checks
    /// that its submission of the second flush returns, because the device hands it to a ThreadPool thread. A test that finds the submission
    /// blocked reaps the completions itself, with <see cref="NativeStorageDevice.TryComplete"/>, so that it ends, and then fails. A third test
    /// checks that a submission that can proceed stays on the drainer.
    /// <para>
    /// The hybrid log under test is an <see cref="ObjectLog"/>'s. TsavoriteLog, which the AOF uses, has the same allocator and the same chained
    /// submission.
    /// </para>
    /// </remarks>
    [TestFixture]
    [Ignore("Main's single-attempt drainer submission is now merged, but these tests still expect the ThreadPool hand-off it replaced. Their expectations must be rewritten for it (a drainer keeps a submission it cannot make at once and retries it after reaping) and validated on Linux; until then the TsavoriteLog-based TsavoriteLogDrainerSubmissionTests cover the drainer's submission.")]
    internal class NativeDrainerSubmissionTests : TestBase
    {
        /// <summary>Bytes in each flushed fragment; both fragments are on the object log's first page.</summary>
        const int FragmentBytes = 256;

        /// <summary>Per-ring queue depth for the ring tests, small so that reads can fill the ring.</summary>
        const int ShallowQueueDepth = 32;

        /// <summary>
        /// Free completion slots a ring filler leaves in its shard: it stops submitting when its shard has no more, so that a shard the drainer
        /// shares with a filler keeps room for the drainer's submission, and a block is the ring's, not the shard's. A ring that refuses no
        /// submission is never filled, and its fillers all stop here; io_uring keeps completions that overflow its completion queue.
        /// </summary>
        const int MinFreeSlotsPerShard = 32;

        /// <summary>A ring filler's state: inside a submission.</summary>
        const int FillerSubmitting = 1;

        /// <summary>A ring filler's state: finished, because its shard reached <see cref="MinFreeSlotsPerShard"/> or it was stopped.</summary>
        const int FillerDone = 2;

        /// <summary>Bound on waits that should end promptly.</summary>
        static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(30);

        /// <summary>How long the drainer's submission of the second flush may take before it is taken to be blocked.</summary>
        static readonly TimeSpan HangBound = TimeSpan.FromSeconds(10);

        /// <summary>How long the ring fillers must all stay blocked, with no submission returning, before the ring is taken to be full.</summary>
        static readonly TimeSpan SettleTime = TimeSpan.FromSeconds(1);

        /// <summary>Whether io_uring works on this host, probed once with a real submission.</summary>
        static readonly Lazy<bool> UringWorks = new(ProbeUringWorks);

        [SetUp]
        public void Setup() => DeleteDirectory(MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            DeleteDirectory(MethodTestDir);
            OnTearDown();
        }

        /// <summary>
        /// The drainer's submission of a chained flush must not wait for a completion slot of its shard. A slot returns to its shard only when
        /// its IO is reaped, so the test takes every free slot of the shard that the drainer is assigned when it first submits.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void ChainedFlushSubmissionDoesNotWaitForAShardSlot()
        {
            using var harness = new Harness(MethodTestDir, IoBackend.Default, queueDepth: 0);
            harness.IssueFirstFlushAndHoldItsCompletion();
            harness.QueueSecondFlush();

            // The drainer is assigned the next shard in round-robin order when it submits the second flush. Assign shards to new threads until
            // the next one is this thread's, then take every free slot of this thread's shard with reads, whose completions the drainer cannot
            // reap while it is held. A thread is assigned a shard by its first call into the device; TryComplete makes one without an IO.
            var shards = new NativeShardState(harness.NativeDevice);
            var shard = shards.CurrentThreadShard;
            for (var ii = shards.AssignmentsBefore(shard); ii > 0; ii--)
                RunOnNewThread(() => _ = harness.NativeDevice.TryComplete());
            Assert.That(shards.NextAssignment, Is.EqualTo(shard), "The shard the drainer will be assigned");
            for (var free = shards.FreeSlots(shard); free > 0; free--)
                harness.SubmitRead();
            Assert.That(shards.FreeSlots(shard), Is.Zero, "Free slots left in the drainer's shard");
            TestContext.Progress.WriteLine($"Took every free slot of shard {shard} of {shards.NumShards} with {harness.ReadsSubmitted} reads");

            harness.ReleaseFirstFlushAndCheckSecondFlushSubmission("a completion slot of its shard", expectHandOff: true);
        }

        /// <summary>
        /// The drainer's submission of a chained flush must not wait for room in the kernel's ring, which holds an IO until it is reaped. The
        /// test fills a shallow ring with reads from threads pinned to every CPU, and runs the drainer on the CPU of a filler that is blocked:
        /// libaio caches free ring slots per CPU, so only submitters on every CPU can take them all. A ring that refuses no submission cannot
        /// fill, and the test then checks only that the submission returns.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void ChainedFlushSubmissionDoesNotWaitForRingSpace([Values(IoBackend.Libaio, IoBackend.Uring)] IoBackend backend)
        {
            using var harness = new Harness(MethodTestDir, backend, ShallowQueueDepth);
            harness.IssueFirstFlushAndHoldItsCompletion();
            harness.QueueSecondFlush();
            harness.FillRing();

            // The block below must be the ring's, not the drainer's shard's.
            var shards = new NativeShardState(harness.NativeDevice);
            TestContext.Progress.WriteLine($"The drainer will be assigned shard {shards.NextAssignment}, which has {shards.FreeSlots(shards.NextAssignment)} free slots");

            // Handed off even where the ring refused nothing (io_uring keeps completion-queue overflow): its in-flight count is past the margin.
            harness.ReleaseFirstFlushAndCheckSecondFlushSubmission("room in the kernel ring", expectHandOff: true);
        }

        /// <summary>
        /// A chained flush that can proceed at once, with a free slot in the drainer's shard and few IOs in flight, is submitted on the drainer,
        /// without a hand-off to another thread: TsavoriteLog's fine-grained flushing chains a fragment on most of its completions.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void ChainedFlushSubmissionStaysOnTheDrainerWhenItCanProceed()
        {
            using var harness = new Harness(MethodTestDir, IoBackend.Default, queueDepth: 0);
            harness.IssueFirstFlushAndHoldItsCompletion();
            harness.QueueSecondFlush();
            harness.ReleaseFirstFlushAndCheckSecondFlushSubmission("nothing", expectHandOff: false);
        }

        static void RunOnNewThread(Action action)
        {
            var thread = new Thread(() => action()) { IsBackground = true };
            thread.Start();
            thread.Join();
        }

        /// <summary>Whether an io_uring device can complete a write: the backend's availability reports only the library, not the kernel.</summary>
        static unsafe bool ProbeUringWorks()
        {
            if (!OperatingSystem.IsLinux() || !NativeStorageDevice.GetAvailableBackends().uringAvailable)
                return false;
            try
            {
                using var device = new NativeStorageDevice(Path.Join(Path.GetTempPath(), $"uring_probe_{Guid.NewGuid():N}.log"), deleteOnClose: true,
                    ioBackend: IoBackend.Uring);
                device.Initialize(1L << 30);
                var buffer = NativeMemory.AlignedAlloc(device.SectorSize, device.SectorSize);
                using var completed = new ManualResetEventSlim();
                var errorCode = uint.MaxValue;
                device.WriteAsync((IntPtr)buffer, 0, 0, device.SectorSize, (error, _, _, _) =>
                {
                    errorCode = error;
                    completed.Set();
                }, null);
                if (!completed.Wait(TimeSpan.FromSeconds(5)))
                    return false;
                NativeMemory.AlignedFree(buffer);
                return errorCode == 0;
            }
            catch
            {
                return false;
            }
        }

        /// <summary>
        /// An object log on a native device with one drainer and one ring, behind a <see cref="DrainerHoldingDevice"/>, and the reads and ring
        /// fillers a test adds. Disposing it releases and reaps whatever a failed test left blocked.
        /// </summary>
        sealed unsafe class Harness : IDisposable
        {
            /// <summary>The native device under test.</summary>
            internal readonly NativeStorageDevice NativeDevice;

            /// <summary>The object log's device, which passes through to <see cref="NativeDevice"/>.</summary>
            readonly DrainerHoldingDevice holdingDevice;

            /// <summary>The object log whose flushes are tested.</summary>
            readonly ObjectLog objectLog;

            /// <summary>For each thread that reads, a sector-aligned buffer, freed once every read has completed.</summary>
            readonly ThreadLocal<IntPtr> readBuffers;

            /// <summary>Completion callback of the reads, which counts them.</summary>
            readonly DeviceIOCompletionCallback readCallback;

            /// <summary>Reads submitted, counted before each submission, so a submission that is blocked is counted.</summary>
            int readsSubmitted;

            /// <summary>Reads whose completion has run.</summary>
            int readsCompleted;

            /// <summary>End of the first flush, which starts at the log's first valid address.</summary>
            long firstFlushEnd;

            /// <summary>End of the second flush, which starts at <see cref="firstFlushEnd"/>.</summary>
            long secondFlushEnd;

            /// <summary>The ring fillers, one pinned to each CPU; null if the test has none.</summary>
            Thread[] fillers;

            /// <summary>For each filler, <see cref="FillerSubmitting"/> while it is inside a submission, and <see cref="FillerDone"/> once it has
            /// finished; otherwise 0.</summary>
            int[] fillerStates;

            /// <summary>Set to make each filler exit once its current submission returns.</summary>
            volatile bool stopFillers;

            /// <summary>The first exception a filler hit, which fails the test.</summary>
            Exception fillerException;

            /// <summary>A CPU whose filler is blocked in a submission, for lack of room in the ring; -1 if none is.</summary>
            int blockedFillerCpu = -1;

            /// <summary>Why pinning the drainer to <see cref="blockedFillerCpu"/> failed, if it did.</summary>
            Exception pinException;

            internal Harness(string directory, IoBackend backend, int queueDepth)
            {
                if (!OperatingSystem.IsLinux())
                    Assert.Ignore("Only the native Linux device runs a device's completions on its own drainer threads");
                if (backend == IoBackend.Uring && !UringWorks.Value)
                    Assert.Ignore("io_uring does not work on this host");

                NativeDevice = new NativeStorageDevice(Path.Join(directory, "drainer.obj.log"), deleteOnClose: true, numCompletionThreads: 1,
                    ioBackend: backend, numIoContexts: 1, queueDepth: queueDepth);
                holdingDevice = new DrainerHoldingDevice(NativeDevice);
                readBuffers = new ThreadLocal<IntPtr>(() => (IntPtr)NativeMemory.AlignedAlloc(NativeDevice.SectorSize, NativeDevice.SectorSize), trackAllValues: true);
                readCallback = (errorCode, numBytes, context, ioException) => _ = Interlocked.Increment(ref readsCompleted);
                objectLog = new ObjectLog(new ObjectLogSettings { LogDevice = holdingDevice, PageSizeBits = 12, PageCount = 8, SegmentSizeBits = 16 });
            }

            internal int ReadsSubmitted => Volatile.Read(ref readsSubmitted);

            /// <summary>Flushes the first fragment of the first page, which starts at FlushedUntilAddress, and holds its completion on the drainer.</summary>
            internal void IssueFirstFlushAndHoldItsCompletion()
            {
                holdingDevice.HoldNextWriteCompletion();
                firstFlushEnd = AllocateAndFlush();
                Assert.That(holdingDevice.WaitForHeldCompletion(WaitTimeout), Is.True, "The first flush's completion did not arrive");
                Assert.That(holdingDevice.GetWrite(0).SubmitterThreadId, Is.EqualTo(Environment.CurrentManagedThreadId), "The first flush's submitter");
                Assert.That(holdingDevice.HeldThreadId, Is.Not.EqualTo(Environment.CurrentManagedThreadId), "The first flush's completion thread");
                TestContext.Progress.WriteLine($"Holding the completion of the flush of [{LogAddress.FirstValidAddress}, {firstFlushEnd}) on the drainer, thread " +
                    $"{holdingDevice.HeldThreadId}");
            }

            /// <summary>Flushes a second fragment, which starts above FlushedUntilAddress, so it waits in PendingFlush for the first flush.</summary>
            internal void QueueSecondFlush()
            {
                secondFlushEnd = AllocateAndFlush();
                Assert.That(holdingDevice.WriteCount, Is.EqualTo(1), "Writes submitted before the first flush completed");
                Assert.That(objectLog.FlushedUntilAddress, Is.LessThan(firstFlushEnd), "FlushedUntilAddress before the first flush completed");
            }

            long AllocateAndFlush()
            {
                var epochTaken = objectLog.epoch.ResumeIfNotProtected();
                try
                {
                    _ = objectLog.Allocate(FragmentBytes);
                }
                finally
                {
                    if (epochTaken)
                        objectLog.epoch.Suspend();
                }
                return objectLog.FlushTail(wait: false);
            }

            /// <summary>Submits a read of the device's first sector from the calling thread.</summary>
            internal void SubmitRead()
            {
                _ = Interlocked.Increment(ref readsSubmitted);
                NativeDevice.ReadAsync(0, 0, readBuffers.Value, NativeDevice.SectorSize, readCallback, null);
            }

            /// <summary>
            /// Starts a filler thread pinned to each CPU this process may run on, and once all are pinned and assigned shards, lets them submit
            /// reads together until each blocks in a submission or its shard is down to <see cref="MinFreeSlotsPerShard"/>. Returns once every
            /// filler is blocked or finished, and no submission has returned for <see cref="SettleTime"/>.
            /// </summary>
            internal void FillRing()
            {
                var cpus = AffinityCpus();
                var shards = new NativeShardState(NativeDevice);
                fillers = new Thread[cpus.Count];
                fillerStates = new int[cpus.Count];
                using var ready = new CountdownEvent(cpus.Count);
                using var go = new ManualResetEventSlim();
                for (var ii = 0; ii < cpus.Count; ii++)
                {
                    var (index, cpu) = (ii, cpus[ii]);
                    fillers[ii] = new Thread(() => Fill(index, cpu, shards, ready, go)) { IsBackground = true, Name = $"ring filler {cpu}" };
                    fillers[ii].Start();
                }
                Assert.That(ready.Wait(WaitTimeout), Is.True, "The ring fillers did not start");
                go.Set();

                var lastSubmitted = -1;
                int blocked, done;
                var settled = Stopwatch.StartNew();
                var elapsed = Stopwatch.StartNew();
                while (true)
                {
                    Thread.Sleep(50);
                    if (Volatile.Read(ref fillerException) is Exception ex)
                        Assert.Fail($"A ring filler failed: {ex}");
                    var submitted = ReadsSubmitted;
                    (blocked, done) = (0, 0);
                    for (var ii = 0; ii < fillerStates.Length; ii++)
                    {
                        var state = Volatile.Read(ref fillerStates[ii]);
                        if (state == FillerSubmitting)
                        {
                            blocked++;
                            blockedFillerCpu = cpus[ii];
                        }
                        done += state == FillerDone ? 1 : 0;
                    }
                    if (submitted != lastSubmitted || blocked + done < fillerStates.Length)
                    {
                        lastSubmitted = submitted;
                        settled.Restart();
                    }
                    else if (settled.Elapsed >= SettleTime)
                        break;
                    if (elapsed.Elapsed > WaitTimeout)
                        Assert.Fail($"The ring fillers did not settle: {submitted} reads submitted, {Volatile.Read(ref readsCompleted)} completed");
                }
                if (blocked == 0)
                    blockedFillerCpu = -1;
                TestContext.Progress.WriteLine($"{cpus.Count} ring fillers, one per CPU: {blocked} blocked in a submission, and {done} stopped with " +
                    $"their shard down to {MinFreeSlotsPerShard} free slots. Reads: {lastSubmitted} submitted, including those blocked; " +
                    $"{Volatile.Read(ref readsCompleted)} completed." + (blocked == 0 ? " The ring refused no submission." : ""));
            }

            void Fill(int index, int cpu, NativeShardState shards, CountdownEvent ready, ManualResetEventSlim go)
            {
                try
                {
                    PinCurrentThread(cpu);
                    var shard = shards.CurrentThreadShard;
                    ready.Signal();
                    go.Wait();
                    while (!stopFillers && shards.FreeSlots(shard) > MinFreeSlotsPerShard)
                    {
                        Volatile.Write(ref fillerStates[index], FillerSubmitting);
                        SubmitRead();
                        Volatile.Write(ref fillerStates[index], 0);
                    }
                }
                catch (Exception ex)
                {
                    _ = Interlocked.CompareExchange(ref fillerException, ex, null);
                }
                finally
                {
                    Volatile.Write(ref fillerStates[index], FillerDone);
                }
            }

            /// <summary>
            /// Releases the drainer into the first flush's completion, which submits the second flush, and checks that the submission returns
            /// within <see cref="HangBound"/>. If it does not, reaps the device's completions on this thread until it does, so the test ends,
            /// and then fails. Then checks that the second flush completed, and whether the device handed the drainer's submission to another
            /// thread.
            /// </summary>
            /// <remarks>
            /// If a ring filler is blocked, the drainer is first pinned to that filler's CPU. libaio caches free ring slots per CPU, and a filler
            /// blocks only when its CPU's cache and the shared pool are both empty, which they stay while nothing is reaped; so the drainer's
            /// submission meets a full ring whatever CPU it would otherwise have run on.
            /// </remarks>
            /// <param name="capacity">What the test made the submission wait for, for the failure message.</param>
            /// <param name="expectHandOff">Whether the device must hand the drainer's submission to another thread, rather than submit it
            /// on the drainer.</param>
            internal void ReleaseFirstFlushAndCheckSecondFlushSubmission(string capacity, bool expectHandOff)
            {
                // A filler that is blocked stays blocked until reaping frees room; then it exits.
                stopFillers = true;
                var cpu = blockedFillerCpu;
                if (cpu >= 0)
                {
                    holdingDevice.ReleaseHeldCompletion(() =>
                    {
                        try
                        {
                            PinCurrentThread(cpu);
                        }
                        catch (Exception ex)
                        {
                            pinException = ex;
                        }
                    });
                    TestContext.Progress.WriteLine($"Pinning the drainer to CPU {cpu}, whose filler is blocked for room in the ring");
                }
                else
                    holdingDevice.ReleaseHeldCompletion();

                var secondWrite = holdingDevice.WaitForWrite(1, WaitTimeout);
                Assert.That(secondWrite, Is.Not.Null, "The first flush's completion did not submit the second flush");
                Assert.That(pinException, Is.Null, "Pinning the drainer");
                Assert.That(secondWrite.SubmitterThreadId, Is.EqualTo(holdingDevice.HeldThreadId), "The second flush's submitter, which should be the drainer");

                var submission = Stopwatch.StartNew();
                var returned = secondWrite.Returned.Wait(HangBound);
                if (!returned)
                    Assert.That(ReapUntil(() => secondWrite.Returned.IsSet), Is.True, "Reaping on the test thread did not unblock the drainer's submission");
                TestContext.Progress.WriteLine($"The drainer's submission of the second flush returned after {submission.Elapsed.TotalSeconds:F3}s" +
                    (returned ? "" : ", once the test thread reaped completions"));

                Assert.That(SpinWait.SpinUntil(() => objectLog.FlushedUntilAddress >= secondFlushEnd, WaitTimeout), Is.True,
                    "The second flush did not complete");
                Assert.That(returned, Is.True,
                    $"The drainer thread, completing the flush of [{LogAddress.FirstValidAddress}, {firstFlushEnd}), blocked for more than " +
                    $"{HangBound.TotalSeconds}s submitting the chained flush of [{firstFlushEnd}, {secondFlushEnd}) to its own device, waiting for " +
                    $"{capacity}, which only reaping the device's completions frees. It returned only after the test thread reaped them with TryComplete.");
                Assert.That(NativeDevice.DeferredDrainerSubmissionCount, Is.EqualTo(expectHandOff ? 1 : 0),
                    expectHandOff ? "The drainer's submission was not handed to another thread" : "A submission that could proceed left the drainer");
            }

            /// <summary>Reaps the device's completions on this thread until <paramref name="done"/> holds, for at most <see cref="WaitTimeout"/>.</summary>
            bool ReapUntil(Func<bool> done)
            {
                var elapsed = Stopwatch.StartNew();
                while (!done())
                {
                    if (elapsed.Elapsed > WaitTimeout)
                        return false;
                    if (!NativeDevice.TryComplete())
                        _ = Thread.Yield();
                }
                return true;
            }

            bool FillersExited()
            {
                if (fillers is null)
                    return true;
                foreach (var filler in fillers)
                {
                    if (filler.IsAlive)
                        return false;
                }
                return true;
            }

            public void Dispose()
            {
                // Leave nothing blocked: release the drainer, stop the fillers, and reap until every filler has exited and every read has
                // completed. If that fails, leak the device and the buffers rather than free what an IO may still use.
                stopFillers = true;
                holdingDevice.ReleaseHeldCompletion();
                var drained = ReapUntil(() => FillersExited() && Volatile.Read(ref readsCompleted) == Volatile.Read(ref readsSubmitted));
                objectLog.Dispose();
                if (!drained)
                {
                    TestContext.Progress.WriteLine($"Leaking the device: {ReadsSubmitted - Volatile.Read(ref readsCompleted)} reads did not complete");
                    return;
                }
                holdingDevice.Dispose();
                foreach (var buffer in readBuffers.Values)
                    NativeMemory.AlignedFree((void*)buffer);
                readBuffers.Dispose();
            }
        }

        /// <summary>
        /// A pass-through device that can hold one write's completion on the thread that delivers it, which for the native device is its
        /// drainer, and records the thread that submits each write and whether the submission has returned.
        /// </summary>
        sealed class DrainerHoldingDevice : StorageDeviceBase
        {
            /// <summary>A write submitted through this device.</summary>
            internal sealed class Write
            {
                /// <summary>Managed id of the thread that submitted the write.</summary>
                internal readonly int SubmitterThreadId = Environment.CurrentManagedThreadId;

                /// <summary>Set when the underlying device's submission of the write returns.</summary>
                internal readonly ManualResetEventSlim Returned = new();
            }

            /// <summary>The device written to.</summary>
            readonly IDevice underlying;

            /// <summary>The writes, in submission order; lock it to access.</summary>
            readonly List<Write> writes = [];

            /// <summary>Set when the held completion has arrived, and its thread is blocked.</summary>
            readonly ManualResetEventSlim heldCompletionArrived = new();

            /// <summary>Set to let the held completion proceed.</summary>
            readonly ManualResetEventSlim releaseHeldCompletion = new();

            /// <summary>1 if the next write's completion is to be held.</summary>
            int holdNextWrite;

            /// <summary>Managed id of the thread the held completion arrived on.</summary>
            int heldThreadId;

            /// <summary>Run on the held completion's thread once it is released, before the completion proceeds; null for nothing.</summary>
            Action onReleasedThread;

            internal DrainerHoldingDevice(IDevice underlying) : base(underlying.FileName, underlying.SectorSize, underlying.Capacity)
                => this.underlying = underlying;

            internal int HeldThreadId => Volatile.Read(ref heldThreadId);

            internal int WriteCount
            {
                get
                {
                    lock (writes)
                        return writes.Count;
                }
            }

            internal void HoldNextWriteCompletion() => Volatile.Write(ref holdNextWrite, 1);

            internal bool WaitForHeldCompletion(TimeSpan timeout) => heldCompletionArrived.Wait(timeout);

            /// <summary>Lets the held completion proceed, first running <paramref name="onHeldThread"/>, if any, on its thread.</summary>
            internal void ReleaseHeldCompletion(Action onHeldThread = null)
            {
                if (onHeldThread is not null)
                    Volatile.Write(ref onReleasedThread, onHeldThread);
                releaseHeldCompletion.Set();
            }

            internal Write GetWrite(int index)
            {
                lock (writes)
                    return writes[index];
            }

            /// <summary>Waits for the write at <paramref name="index"/> to be submitted; null if it is not within <paramref name="timeout"/>.</summary>
            internal Write WaitForWrite(int index, TimeSpan timeout)
            {
                Write write = null;
                _ = SpinWait.SpinUntil(() =>
                {
                    lock (writes)
                        write = index < writes.Count ? writes[index] : null;
                    return write is not null;
                }, timeout);
                return write;
            }

            public override void Initialize(long segmentSize, LightEpoch epoch = null, bool omitSegmentIdFromFilename = false)
            {
                base.Initialize(segmentSize, epoch, omitSegmentIdFromFilename);
                underlying.Initialize(segmentSize, epoch, omitSegmentIdFromFilename);
            }

            public override void RemoveSegmentAsync(int segment, AsyncCallback callback, IAsyncResult result)
                => underlying.RemoveSegmentAsync(segment, callback, result);

            public override void WriteAsync(IntPtr sourceAddress, int segmentId, ulong destinationAddress, uint numBytesToWrite,
                DeviceIOCompletionCallback callback, object context)
            {
                var write = new Write();
                lock (writes)
                    writes.Add(write);
                if (Interlocked.Exchange(ref holdNextWrite, 0) == 1)
                {
                    var heldCallback = callback;
                    callback = (errorCode, numBytes, ctx, ioException) =>
                    {
                        Volatile.Write(ref heldThreadId, Environment.CurrentManagedThreadId);
                        heldCompletionArrived.Set();
                        releaseHeldCompletion.Wait();
                        Volatile.Read(ref onReleasedThread)?.Invoke();
                        heldCallback(errorCode, numBytes, ctx, ioException);
                    };
                }
                underlying.WriteAsync(sourceAddress, segmentId, destinationAddress, numBytesToWrite, callback, context);
                write.Returned.Set();
            }

            public override void ReadAsync(int segmentId, ulong sourceAddress, IntPtr destinationAddress, uint readLength,
                DeviceIOCompletionCallback callback, object context)
                => underlying.ReadAsync(segmentId, sourceAddress, destinationAddress, readLength, callback, context);

            public override bool TryComplete() => underlying.TryComplete();

            public override bool Throttle() => underlying.Throttle();

            public override void Dispose()
            {
                underlying.Dispose();
                heldCompletionArrived.Dispose();
                releaseHeldCompletion.Dispose();
                lock (writes)
                {
                    foreach (var write in writes)
                        write.Returned.Dispose();
                }
            }
        }

        /// <summary>
        /// Reads the private shard state of a <see cref="NativeStorageDevice"/>: each thread that calls into the device is assigned a shard,
        /// round-robin, on its first call, and an IO it submits holds one of its shard's completion slots until the IO is reaped.
        /// </summary>
        sealed class NativeShardState
        {
            /// <summary>Binding flags of the device's private instance fields.</summary>
            const BindingFlags InstanceFlags = BindingFlags.Instance | BindingFlags.NonPublic;

            /// <summary>The device's shard count, <c>NativeStorageDevice.NumShards</c>.</summary>
            static readonly FieldInfo NumShardsField = Field("NumShards", BindingFlags.Static | BindingFlags.NonPublic);

            /// <summary>Each thread's shard, assigned on its first call into the device.</summary>
            static readonly FieldInfo ShardIndexField = Field("shardIndex", InstanceFlags);

            /// <summary>The round-robin sequence from which the next thread's shard is assigned.</summary>
            static readonly FieldInfo NextShardSeqField = Field("nextShardSeq", InstanceFlags);

            /// <summary>Each shard's free completion slots.</summary>
            static readonly FieldInfo ShardFreeSlotsField = Field("shardFreeSlots", InstanceFlags);

            /// <summary>The device whose state is read.</summary>
            readonly NativeStorageDevice device;

            internal NativeShardState(NativeStorageDevice device) => this.device = device;

            /// <summary>Number of shards.</summary>
            internal int NumShards => (int)NumShardsField.GetValue(null);

            /// <summary>The calling thread's shard, which is assigned if the thread has not called into the device.</summary>
            internal int CurrentThreadShard => ((ThreadLocal<int>)ShardIndexField.GetValue(device)).Value;

            /// <summary>The shard that the next thread to call into the device is assigned.</summary>
            internal int NextAssignment => (int)((uint)(int)NextShardSeqField.GetValue(device) % (uint)NumShards);

            /// <summary>Number of threads that must be assigned shards before the next assignment is <paramref name="shard"/>.</summary>
            internal int AssignmentsBefore(int shard) => (shard - NextAssignment + NumShards) % NumShards;

            /// <summary>Free completion slots of <paramref name="shard"/>.</summary>
            internal int FreeSlots(int shard) => ((ConcurrentQueue<int>[])ShardFreeSlotsField.GetValue(device))[shard].Count;

            static FieldInfo Field(string name, BindingFlags flags)
                => typeof(NativeStorageDevice).GetField(name, flags) ?? throw new MissingFieldException(nameof(NativeStorageDevice), name);
        }

        /// <summary>Bits in a Linux cpu_set_t.</summary>
        const int CpuSetBits = 1024;

        [DllImport("libc", SetLastError = true, EntryPoint = "sched_getaffinity")]
        static extern int SchedGetAffinity(int pid, IntPtr cpusetsize, ulong[] mask);

        [DllImport("libc", SetLastError = true, EntryPoint = "sched_setaffinity")]
        static extern int SchedSetAffinity(int pid, IntPtr cpusetsize, ulong[] mask);

        /// <summary>The CPUs the calling thread may run on.</summary>
        static List<int> AffinityCpus()
        {
            var mask = new ulong[CpuSetBits / 64];
            if (SchedGetAffinity(0, mask.Length * sizeof(ulong), mask) != 0)
                Assert.Fail($"sched_getaffinity failed with errno {Marshal.GetLastPInvokeError()}");
            var cpus = new List<int>();
            for (var cpu = 0; cpu < CpuSetBits; cpu++)
            {
                if ((mask[cpu / 64] & (1UL << (cpu % 64))) != 0)
                    cpus.Add(cpu);
            }
            return cpus;
        }

        /// <summary>Pins the calling thread to <paramref name="cpu"/>.</summary>
        static void PinCurrentThread(int cpu)
        {
            var mask = new ulong[CpuSetBits / 64];
            mask[cpu / 64] = 1UL << (cpu % 64);
            if (SchedSetAffinity(0, mask.Length * sizeof(ulong), mask) != 0)
                throw new InvalidOperationException($"sched_setaffinity to CPU {cpu} failed with errno {Marshal.GetLastPInvokeError()}");
        }
    }
}