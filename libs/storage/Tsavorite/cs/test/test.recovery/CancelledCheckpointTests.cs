// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// Tests that a checkpoint cancelled while its state transition waits for the epoch leaves nothing queued that acts on the driver later.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>A <b>transition worker</b>: the epoch action that completes the move into a published checkpoint phase. It runs, and the checkpoint
    /// waits for it, once every thread holding the epoch from before the move has refreshed or suspended its epoch; it runs on whichever thread
    /// does so.</item>
    /// </list>
    /// Each test holds the epoch on another thread, so the worker for the first phase, PREPARE, stays queued, and cancels the checkpoint, which
    /// ends it. Garnet cancels a streaming checkpoint on every diskless-sync timeout or failure. Before the fix, the worker stayed queued and
    /// read the driver's fields when it ran: the cancellation had cleared them, or a newer checkpoint had replaced them.
    /// </remarks>
    [TestFixture]
    public class CancelledCheckpointTests : TestBase
    {
        /// <summary>Bounds each test's waits, so a failure shows as a timeout rather than a hang.</summary>
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>Signals when the checkpoint state machine is about to enter IN_PROGRESS.</summary>
        sealed class ObserveInProgress : IStateMachineCallback
        {
            /// <summary>Set when the state machine is about to enter IN_PROGRESS.</summary>
            internal readonly ManualResetEventSlim entering = new();

            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase == Phase.IN_PROGRESS)
                    entering.Set();
            }
        }

        /// <summary>The store under test.</summary>
        TsavoriteKV<LongStoreFunctions, LongAllocator> store;

        /// <summary>The store's log device.</summary>
        IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "main.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 20,
                CheckpointDir = Path.Join(MethodTestDir, "checkpoints")
            }, StoreFunctions.Create(LongKeyComparer.Instance, SpanByteRecordTriggers.Instance), (settings, functions) => new(settings, functions));

            // A record for the checkpoints to write.
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(1L)), BitConverter.GetBytes(10L));
        }

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        /// <summary>Waits until <paramref name="condition"/> holds.</summary>
        static void WaitFor(Func<bool> condition, string message)
        {
            var deadline = DateTime.UtcNow + Timeout;
            while (!condition())
            {
                Assert.That(DateTime.UtcNow, Is.LessThan(deadline), message);
                _ = Thread.Yield();
            }
        }

        /// <summary>
        /// Starts a checkpoint, waits until it publishes PREPARE, whose worker an <see cref="EpochHolder"/> must keep queued, then cancels the
        /// checkpoint and waits until it has ended.
        /// </summary>
        async Task CancelCheckpointAtPrepare(CheckpointType checkpointType)
        {
            using var cancellation = new CancellationTokenSource();
            Assert.That(store.TryInitiateHybridLogCheckpoint(out _, checkpointType, cancellationToken: cancellation.Token), Is.True);
            var completion = store.CompleteCheckpointAsync().AsTask();
            WaitFor(() => store.SystemState.Phase == Phase.PREPARE, "The checkpoint did not publish PREPARE");
            cancellation.Cancel();
            Assert.That(async () => await completion.WaitAsync(Timeout), Throws.InstanceOf<OperationCanceledException>());
        }

        /// <summary>
        /// When the cancelled checkpoint's worker finally runs, it must do nothing: it must not throw out of the epoch call that runs it, nor
        /// leave anything that fails the next checkpoint.
        /// </summary>
        /// <param name="checkpointType">How the checkpoints write the log.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task CancelledWorkerDoesNothingWhenItRuns([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
            using var holder = new EpochHolder(store.epoch);
            await CancelCheckpointAtPrepare(checkpointType);

            // Releasing the epoch runs the queued worker on the holder's thread, the last epoch holder. Before the fix, the worker dereferenced
            // the cleared state machine and semaphore and threw a NullReferenceException out of the holder's Suspend, which left that thread
            // holding the epoch.
            holder.Release();
            Assert.That(holder.ReleaseException, Is.Null, "The cancelled checkpoint's worker threw out of the epoch call that ran it");
            Assert.That(holder.KeptEpoch, Is.False, "The thread that ran the cancelled checkpoint's worker kept holding the epoch");

            // Before the fix, the worker also left its exception in the driver, and the next checkpoint failed with it.
            var (success, _) = await store.TakeHybridLogCheckpointAsync(checkpointType).AsTask().WaitAsync(Timeout);
            Assert.That(success, Is.True);
        }

        /// <summary>
        /// When the cancelled checkpoint's worker runs while the next checkpoint waits in PREPARE for a thread to leave the prior epoch, it must
        /// not complete the next checkpoint's PREPARE.
        /// </summary>
        /// <param name="checkpointType">How the checkpoints write the log.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task CancelledWorkerDoesNotAdvanceNextCheckpoint([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
            var observer = new ObserveInProgress();
            store.stateMachineDriver.UnsafeRegisterCallback(observer);

            using var olderHolder = new EpochHolder(store.epoch);
            await CancelCheckpointAtPrepare(checkpointType);

            // Another thread acquires the epoch, after the cancelled worker was queued, and then the next checkpoint publishes PREPARE. That
            // checkpoint's worker waits for the newer holder; the cancelled worker waits only for the older one.
            using var newerHolder = new EpochHolder(store.epoch);
            Assert.That(store.TryInitiateHybridLogCheckpoint(out _, checkpointType), Is.True);
            var completion = store.CompleteCheckpointAsync().AsTask();
            WaitFor(() => store.SystemState.Phase == Phase.PREPARE, "The next checkpoint did not publish PREPARE");

            // Release the older holder, which leaves the cancelled worker ready to run, and refresh the epoch on this thread, which runs it.
            // Before the fix, it released the next checkpoint's PREPARE semaphore, so that checkpoint went on to IN_PROGRESS while the newer
            // holder still held an epoch from before PREPARE.
            olderHolder.Release();
            store.epoch.Resume();
            store.epoch.Suspend();
            Assert.That(observer.entering.Wait(TimeSpan.FromMilliseconds(500)), Is.False,
                "The next checkpoint entered IN_PROGRESS while a thread still held an epoch from before its PREPARE");

            // Once the newer holder releases the epoch, the next checkpoint completes.
            newerHolder.Release();
            await completion.WaitAsync(Timeout);
            Assert.That(observer.entering.IsSet, Is.True);
        }
    }
}