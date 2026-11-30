// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using Tsavorite.test.recovery.sumstore;

namespace Tsavorite.test.recovery
{
    using StructAllocator = SpanByteAllocator<StoreFunctions<AdId.Comparer, SpanByteRecordTriggers>>;
    using StructStoreFunctions = StoreFunctions<AdId.Comparer, SpanByteRecordTriggers>;

    /// <summary>
    /// Tests the durability wait that <c>ShiftReadOnlyToTail</c> returns, which a FoldOver checkpoint awaits before writing its metadata. The
    /// wait must complete only once the log is flushed through the tail the call sampled, even when the read-only address was already at that
    /// tail, and each caller's wait must keep its own target. A failed write is never retried, so a wait whose target it keeps from becoming
    /// durable must fault with the write's error rather than stay pending. <see cref="SignalingGatedDevice"/> holds each write until the test
    /// releases it, with or without an error, so the tests decide when and how each flush completes.
    /// </summary>
    [TestFixture]
    public class FoldOverFlushWaitTests : TestBase
    {
        /// <summary>Bounds synchronization failures without relying on delays to order IO.</summary>
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>Runs an action when the checkpoint state machine is about to enter WAIT_FLUSH.</summary>
        /// <param name="observe">The action to run.</param>
        private sealed class ObserveWaitFlush(Action observe) : IStateMachineCallback
        {
            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase == Phase.WAIT_FLUSH)
                    observe();
            }
        }

        /// <summary>A device that holds each write's completion until the test releases it, and signals each write it receives.</summary>
        /// <param name="underlying">The device that performs the writes.</param>
        private sealed class SignalingGatedDevice(IDevice underlying) : GatedCompletionDevice(underlying)
        {
            /// <summary>Signals each captured write, including a partial-page write chained from its predecessor.</summary>
            internal readonly SemaphoreSlim Writes = new(0);

            public override void WriteAsync(IntPtr sourceAddress, int segmentId, ulong destinationAddress, uint numBytesToWrite,
                DeviceIOCompletionCallback callback, object context)
            {
                base.WriteAsync(sourceAddress, segmentId, destinationAddress, numBytesToWrite, callback, context);
                Writes.Release();
            }

            public override void Dispose()
            {
                base.Dispose();
                Writes.Dispose();
            }
        }

        [SetUp]
        public void Setup() => TestUtils.RecreateDirectory(TestUtils.MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        /// <summary>Creates a store with small pages on <paramref name="device"/>, optionally reporting each completed flush to
        /// <paramref name="flushCallback"/>.</summary>
        private static TsavoriteKV<StructStoreFunctions, StructAllocator> CreateStore(IDevice device, Action<CommitInfo> flushCallback = null)
            => new(new()
            {
                IndexSize = 1L << 12,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 20,
                LogDevice = device,
                CheckpointDir = Path.Join(TestUtils.MethodTestDir, "checkpoints")
            }, StoreFunctions.Create(new AdId.Comparer(), SpanByteRecordTriggers.Instance),
                (settings, functions) =>
                {
                    if (flushCallback != null)
                        settings.flushCallback = flushCallback;
                    return new(settings, functions);
                });

        /// <summary>Writes a record for <paramref name="key"/>, whose value is ten times the key.</summary>
        private static void Upsert(TsavoriteKV<StructStoreFunctions, StructAllocator> store, long key)
        {
            using var session = store.NewSession<AdId, AdInput, Output, Empty, AdSimpleFunctions>(new());
            var value = new[] { new NumClicks { numClicks = key * 10 } };
            _ = session.BasicContext.Upsert(new AdId { adId = key }, MemoryMarshal.AsBytes(value.AsSpan()));
        }

        /// <summary>Calls <c>ShiftReadOnlyToTail</c> under epoch protection. Returns whether it moved the read-only address, the tail it
        /// sampled, and its durability wait, which is null when the log was already flushed through that tail.</summary>
        private static (bool moved, long tail, Task task) ShiftToTail(TsavoriteKV<StructStoreFunctions, StructAllocator> store)
        {
            var acquired = store.epoch.ResumeIfNotProtected();
            try
            {
                var moved = store.hlogBase.ShiftReadOnlyToTail(out var tail, out var task);
                return (moved, tail, task);
            }
            finally
            {
                if (acquired)
                    store.epoch.Suspend();
            }
        }

        /// <summary>Waits for the next write to reach <paramref name="device"/>, releases the held write at <paramref name="index"/>, and
        /// waits for the store's flush event that its completion signals.</summary>
        private static async Task ReleaseFlush(SignalingGatedDevice device, int index,
            TsavoriteKV<StructStoreFunctions, StructAllocator> store)
        {
            Assert.That(await device.Writes.WaitAsync(Timeout), Is.True, "The expected write did not reach the device");
            var completed = store.hlogBase.flushEvent.WaitAsync();
            device.Release(index);
            await completed.WaitAsync(Timeout);
        }

        /// <summary>
        /// Asserts that <paramref name="wait"/> has already faulted with a <see cref="TsavoriteIOException"/> that names its target, the failed
        /// write's error code, which the tests set to 5, and carries <paramref name="writeError"/>, the exception the device reported with it.
        /// </summary>
        private static void AssertFaultedByWriteError(Task wait, long target, Exception writeError)
        {
            Assert.That(wait, Is.Not.Null, "A target that is not yet durable needs a wait");
            Assert.That(wait.IsFaulted, Is.True, "A wait must fault as soon as a failed write keeps its target from becoming durable");
            var exception = wait.Exception.InnerException;
            Assert.That(exception, Is.TypeOf<TsavoriteIOException>());
            Assert.That(exception.Message, Does.Contain($"address {target}").And.Contain("error code 5"));
            Assert.That(exception.InnerException, Is.SameAs(writeError));
        }

        /// <summary>
        /// When the read-only address is already at the tail but its flush is still held, <c>ShiftReadOnlyToTail</c> moves nothing, yet must
        /// return a wait that completes only with that flush. Once the tail is durable, it returns no wait.
        /// </summary>
        [Test]
        public async Task AlreadyReadOnlyTailStillWaitsForDurability()
        {
            // Make the tail read-only without waiting; the device holds the resulting write.
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            using var store = CreateStore(device);
            Upsert(store, 1);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: false);
            Assert.That(device.PendingCount, Is.EqualTo(1));
            Assert.That(store.Log.FlushedUntilAddress, Is.LessThan(store.Log.TailAddress));

            // The read-only address is already at the tail, so the shift moves nothing, but it must still return a pending wait.
            var (moved, tail, task) = ShiftToTail(store);
            try
            {
                Assert.That(moved, Is.False, "The return value describes address movement, not durability");
                Assert.That(task, Is.Not.Null, "An unchanged read-only tail still needs a durability waiter");
                Assert.That(task.IsCompleted, Is.False);
            }
            finally
            {
                await ReleaseFlush(device, 0, store);
            }

            // The released flush completes the wait; the tail is now durable, so another shift returns no wait.
            await task.WaitAsync(Timeout);
            Assert.That(store.Log.FlushedUntilAddress, Is.EqualTo(tail));
            Assert.That(ShiftToTail(store).task, Is.Null, "An already durable tail needs no waiter");
        }

        /// <summary>
        /// Each wait must complete only when the log is durable through its own target. A flush that ends below a later target must not
        /// complete that target's wait, and a repeated call for an unchanged tail gets a wait of its own.
        /// </summary>
        [Test]
        public async Task OverlappingAndRepeatedTargetsKeepTheirOwnWaiters()
        {
            // The first shift's flush covers record 1, and the second's covers record 2. The repeated shift moves nothing; its target is
            // the second's.
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            using var store = CreateStore(device);
            Upsert(store, 1);
            var first = ShiftToTail(store);
            Upsert(store, 2);
            var second = ShiftToTail(store);
            var repeated = ShiftToTail(store);
            Assert.That(first.moved, Is.True);
            Assert.That(second.moved, Is.True);
            Assert.That(repeated.moved, Is.False);
            Assert.That(second.tail, Is.GreaterThan(first.tail));

            // Releasing the first flush completes only the first wait.
            await ReleaseFlush(device, 0, store);
            try
            {
                await first.task.WaitAsync(Timeout);
                Assert.That(second.task.IsCompleted, Is.False, "A shorter flush must not complete a later target");
                Assert.That(repeated.task, Is.Not.Null);
                Assert.That(repeated.task.IsCompleted, Is.False);
            }
            finally
            {
                await ReleaseFlush(device, 1, store);
            }

            // Releasing the second flush completes the other two.
            await Task.WhenAll(second.task, repeated.task).WaitAsync(Timeout);
        }

        /// <summary>
        /// Concurrent callers that find the read-only address already at the tail must each get a wait, and the flush must complete them all.
        /// </summary>
        [Test]
        public async Task ConcurrentCallersKeepEveryOutstandingWaiter()
        {
            // Make the tail read-only without waiting; the device holds the resulting write. Eight concurrent shifts then each register a
            // wait for it.
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            using var store = CreateStore(device);
            Upsert(store, 1);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: false);
            var requests = new Task<(bool moved, long tail, Task task)>[8];
            for (var index = 0; index < requests.Length; ++index)
                requests[index] = Task.Run(() => ShiftToTail(store));
            var registered = await Task.WhenAll(requests).WaitAsync(Timeout);
            try
            {
                foreach (var request in registered)
                {
                    Assert.That(request.moved, Is.False);
                    Assert.That(request.task, Is.Not.Null);
                    Assert.That(request.task.IsCompleted, Is.False);
                }
            }
            finally
            {
                await ReleaseFlush(device, 0, store);
            }

            // The one released flush completes every wait.
            foreach (var request in registered)
                await request.task.WaitAsync(Timeout);
        }

        /// <summary>Disposing the store must cancel every outstanding wait, since no flush can complete one afterward.</summary>
        [Test]
        public void DisposalCancelsEveryOutstandingWaiter()
        {
            // The device holds the flush, so both waits are outstanding when the store is disposed.
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            var store = CreateStore(device);
            Upsert(store, 1);
            var first = ShiftToTail(store);
            var repeated = ShiftToTail(store);
            store.Dispose();
            Assert.That(first.task.IsCanceled, Is.True);
            Assert.That(repeated.task, Is.Not.Null);
            Assert.That(repeated.task.IsCanceled, Is.True);
        }

        /// <summary>
        /// A wait registered from a flush callback, once the log is durable through an earlier target but before that target's waits are
        /// completed, must keep its own, later target: completing the earlier waits must not complete it.
        /// </summary>
        [Test]
        public async Task RegistrationDuringFlushNotificationKeepsItsOwnTarget()
        {
            // When the flush through the first target completes, its callback shifts again, to the tail after record 2.
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            TsavoriteKV<StructStoreFunctions, StructAllocator> store = null;
            var registered = new TaskCompletionSource<(bool moved, long tail, Task task)>(TaskCreationOptions.RunContinuationsAsynchronously);
            long firstTail = 0;
            using (store = CreateStore(device, info =>
            {
                if (info.UntilAddress == firstTail)
                    registered.TrySetResult(ShiftToTail(store));
            }))
            {
                Upsert(store, 1);
                var first = ShiftToTail(store);
                firstTail = first.tail;
                Upsert(store, 2);

                // The callback registers a new target after the old address is durable but before its notification.
                await ReleaseFlush(device, 0, store);
                var second = await registered.Task.WaitAsync(Timeout);
                try
                {
                    await first.task.WaitAsync(Timeout);
                    Assert.That(second.moved, Is.True);
                    Assert.That(second.tail, Is.GreaterThan(first.tail));
                    Assert.That(second.task.IsCompleted, Is.False);
                }
                finally
                {
                    await ReleaseFlush(device, 1, store);
                }
                await second.task.WaitAsync(Timeout);
            }
        }

        /// <summary>
        /// With a device that completes writes synchronously, the flush can finish within the shift itself. The returned wait must still
        /// complete, and a later shift must find the tail durable and return no wait.
        /// </summary>
        [Test]
        public async Task SynchronousFlushCompletesTheRegisteredTarget()
        {
            using var device = new NullDevice();
            using var store = CreateStore(device);
            Upsert(store, 1);
            var shifted = ShiftToTail(store);
            Assert.That(shifted.moved, Is.True);
            Assert.That(shifted.task, Is.Not.Null);
            await shifted.task.WaitAsync(Timeout);
            Assert.That(store.Log.FlushedUntilAddress, Is.EqualTo(shifted.tail));
            Assert.That(ShiftToTail(store).task, Is.Null);
        }

        /// <summary>
        /// A failed flush must be reported to the flush callback with its error and must not advance FlushedUntilAddress. A failed write is
        /// never retried, so the log can never become durable through the wait's target: the wait must fault with the write's error rather
        /// than stay pending until the store is disposed, and a wait registered afterward must fault as it registers.
        /// </summary>
        [Test]
        public void FailedWriteFaultsWaitsBeyondIt()
        {
            // The flush callback records the failure; the device fails the held write with error code 5 and its own exception.
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            var writeError = new IOException("Simulated write failure");
            CommitInfo failure = default;
            using var store = CreateStore(device, info => failure = info);
            Upsert(store, 1);
            var shifted = ShiftToTail(store);
            Assert.That(shifted.task.IsCompleted, Is.False);
            device.Release(0, errorCode: 5, writeError);
            Assert.That(failure.ErrorCode, Is.EqualTo(5));
            Assert.That(failure.UntilAddress, Is.EqualTo(shifted.tail));
            Assert.That(store.Log.FlushedUntilAddress, Is.EqualTo(failure.FromAddress));
            AssertFaultedByWriteError(shifted.task, shifted.tail, writeError);

            // FlushedUntilAddress stays at the failed write, so a later target can never become durable either.
            Upsert(store, 2);
            var later = ShiftToTail(store);
            AssertFaultedByWriteError(later.task, later.tail, writeError);
            Assert.That(store.hlogBase.FlushWaiterCount, Is.Zero);
        }

        /// <summary>
        /// A write can fail while an earlier one is still in flight. A wait whose target precedes the failed write must still complete when
        /// the earlier write does, and a wait beyond it must fault once FlushedUntilAddress reaches the failed write, as the flush callback
        /// reports the failure then.
        /// </summary>
        [Test]
        public async Task FailedWriteFaultsWaitsBeyondItOnceEarlierWritesComplete()
        {
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            var writeError = new IOException("Simulated write failure");
            using var store = CreateStore(device);
            var pageOne = store.hlogBase.GetLogicalAddressOfStartOfPage(1);

            // Write 0 flushes record 1, at the start of page 0. More records then fill page 0 and start page 1, and the second shift writes
            // page 1 as write 1. Page 0's remainder waits for write 0, because a partial page is written only after the part before it.
            Upsert(store, 1);
            var first = ShiftToTail(store);
            Assert.That(await device.Writes.WaitAsync(Timeout), Is.True, "Write 0 did not reach the device");
            for (var key = 2L; store.Log.TailAddress <= pageOne; ++key)
                Upsert(store, key);
            var second = ShiftToTail(store);
            Assert.That(first.tail, Is.LessThan(pageOne));
            Assert.That(await device.Writes.WaitAsync(Timeout), Is.True, "Write 1 did not reach the device");

            // Page 1's write fails first. The first wait's target precedes it and can still become durable, and FlushedUntilAddress has not
            // reached the failure, so neither wait may complete yet.
            device.Release(1, errorCode: 5, writeError);
            Assert.That(first.task.IsCompleted, Is.False);
            Assert.That(second.task.IsCompleted, Is.False);

            // Write 0 completes the first wait, and its completion issues page 0's remainder as write 2. FlushedUntilAddress has still not
            // reached the failed write, so the second wait stays pending.
            device.Release(0);
            await first.task.WaitAsync(Timeout);
            Assert.That(second.task.IsCompleted, Is.False, "A wait must not fault before FlushedUntilAddress reaches the failed write");
            Assert.That(await device.Writes.WaitAsync(Timeout), Is.True, "Write 2 did not reach the device");

            // Once page 0 is durable, FlushedUntilAddress is at the failed write, so the second wait faults with its error.
            device.Release(2);
            var exception = Assert.ThrowsAsync<TsavoriteIOException>(async () => await second.task.WaitAsync(Timeout));
            Assert.That(exception.InnerException, Is.SameAs(writeError));
            Assert.That(store.Log.FlushedUntilAddress, Is.EqualTo(pageOne));
            Assert.That(store.hlogBase.FlushWaiterCount, Is.Zero);
        }

        /// <summary>
        /// A FoldOver checkpoint whose flush fails must fail promptly with the write's error, without publishing metadata, rather than wait in
        /// WAIT_FLUSH until the store is disposed. The failed range is never rewritten, so a later FoldOver checkpoint must fail at once, with
        /// the same error. Each failure must abort its state machine back to REST and leave no waiter behind.
        /// </summary>
        [Test]
        public async Task FoldOverCheckpointsFailPromptlyWhenTheirFlushFails()
        {
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            var writeError = new IOException("Simulated write failure");
            using var store = CreateStore(device);

            // The checkpoint's flush reaches the device, which fails it.
            Upsert(store, 1);
            Assert.That(store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.FoldOver), Is.True);
            var checkpoint = store.CompleteCheckpointAsync().AsTask();
            Assert.That(await device.Writes.WaitAsync(Timeout), Is.True, "The checkpoint's flush did not reach the device");
            Assert.That(checkpoint.IsCompleted, Is.False);
            device.Release(0, errorCode: 5, writeError);

            var exception = Assert.ThrowsAsync<TsavoriteIOException>(async () => await checkpoint.WaitAsync(Timeout));
            Assert.That(exception.InnerException, Is.SameAs(writeError));
            Assert.That(store.SystemState.Phase, Is.EqualTo(Phase.REST));
            Assert.Throws<FileNotFoundException>(() => store.CheckpointManager.ReadLogCheckpointMetadata(token));

            // The later checkpoint runs as Garnet runs one: a full checkpoint, awaited through the driver. It issues no write of its own, since
            // FlushedUntilAddress is stuck below its range, and fails on the recorded error.
            Upsert(store, 2);
            var fullCheckpoint = Checkpoint.Full(store, CheckpointType.FoldOver, out var fullToken);
            exception = Assert.ThrowsAsync<TsavoriteIOException>(async () => await store.stateMachineDriver.RunAsync(fullCheckpoint).WaitAsync(Timeout));
            Assert.That(exception.InnerException, Is.SameAs(writeError));
            Assert.That(store.SystemState.Phase, Is.EqualTo(Phase.REST));
            Assert.Throws<FileNotFoundException>(() => store.CheckpointManager.ReadLogCheckpointMetadata(fullToken));
            Assert.That(device.PendingCount, Is.EqualTo(1));
            Assert.That(store.hlogBase.FlushWaiterCount, Is.Zero);
        }

        /// <summary>
        /// Reset discards the log, including a range whose write failed, and FlushedUntilAddress restarts at the log's first address. When the
        /// failed write started there too, a wait on the new log must not be taken to have failed: it must complete when its own flush does.
        /// </summary>
        [Test]
        public async Task ResetForgetsTheDiscardedLogsFailedWrites()
        {
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            var writeError = new IOException("Simulated write failure");
            using var store = CreateStore(device);

            // The log's first write fails, so FlushedUntilAddress stays at the log's first address.
            Upsert(store, 1);
            var failed = ShiftToTail(store);
            Assert.That(await device.Writes.WaitAsync(Timeout), Is.True, "The first write did not reach the device");
            device.Release(0, errorCode: 5, writeError);
            AssertFaultedByWriteError(failed.task, failed.tail, writeError);
            var firstAddress = store.Log.FlushedUntilAddress;

            // After the reset, the new log's first flush starts where the failed write did.
            store.Reset();
            Assert.That(store.Log.FlushedUntilAddress, Is.EqualTo(firstAddress));
            Upsert(store, 2);
            var shifted = ShiftToTail(store);
            Assert.That(shifted.task, Is.Not.Null);
            Assert.That(shifted.task.IsCompleted, Is.False, "A failed write of the discarded log must not fault a wait on the new log");
            await ReleaseFlush(device, 1, store);
            await shifted.task.WaitAsync(Timeout);
            Assert.That(store.Log.FlushedUntilAddress, Is.EqualTo(shifted.tail));
        }

        /// <summary>
        /// A FoldOver checkpoint must wait until the log is durable through its tail before writing its metadata, even when the read-only
        /// address is already at the tail, so that the checkpoint's shift moves nothing. The checkpoint must then recover the record.
        /// </summary>
        [Test]
        public async Task FoldOverWaitsForAlreadyReadOnlyTailBeforePublishingMetadataAndRecovers()
        {
            var path = Path.Join(TestUtils.MethodTestDir, "log");
            Guid token;
            using (var device = new SignalingGatedDevice(Devices.CreateLogDevice(path)) { Gate = true })
            using (var store = CreateStore(device))
            {
                // Record 1 is read-only, but the device holds its flush.
                Upsert(store, 1);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: false);

                // Capture the checkpoint's durability wait as the state machine enters WAIT_FLUSH.
                var reachedWaitFlush = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
                store.stateMachineDriver.UnsafeRegisterCallback(new ObserveWaitFlush(() =>
                    reachedWaitFlush.TrySetResult(store._hybridLogCheckpoint.flushedTask)));
                Assert.That(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.FoldOver), Is.True);
                var checkpoint = store.CompleteCheckpointAsync().AsTask();

                // At WAIT_FLUSH the wait is pending and no metadata exists. Releasing the flush lets the checkpoint write its metadata.
                var durability = await reachedWaitFlush.Task.WaitAsync(Timeout);
                try
                {
                    Assert.That(durability, Is.Not.Null, "FoldOver must register a wait even when its read-only shift is a no-op");
                    Assert.That(durability.IsCompleted, Is.False);
                    Assert.That(checkpoint.IsCompleted, Is.False);
                    Assert.Throws<FileNotFoundException>(() => store.CheckpointManager.ReadLogCheckpointMetadata(token));
                }
                finally
                {
                    await ReleaseFlush(device, 0, store);
                    await checkpoint.WaitAsync(Timeout);
                }
                Assert.That(store.CheckpointManager.ReadLogCheckpointMetadata(token), Is.Not.Empty);
            }

            // Recovering from the checkpoint restores record 1.
            using var recoveredDevice = Devices.CreateLogDevice(path);
            using var recoveredStore = CreateStore(recoveredDevice);
            _ = await recoveredStore.RecoverAsync(default, token);
            using var session = recoveredStore.NewSession<AdId, AdInput, Output, Empty, AdSimpleFunctions>(new());
            AdInput input = default;
            Output output = default;
            var status = session.BasicContext.Read(new AdId { adId = 1 }, ref input, ref output);
            if (status.IsPending)
            {
                _ = session.BasicContext.CompletePendingWithOutputs(out var outputs, wait: true);
                using (outputs)
                {
                    Assert.That(outputs.Next(), Is.True);
                    status = outputs.Current.Status;
                    output = outputs.Current.Output;
                }
            }
            Assert.That(status.Found, Is.True);
            Assert.That(output.value.numClicks, Is.EqualTo(10));
        }

        /// <summary>
        /// A <see cref="TsavoriteLog"/> commit shifts the read-only address to the tail but never waits for that flush, and with
        /// auto-commit it runs on every enqueue, so it must not register a durability waiter. With the commit's flush held at the
        /// device, none may be registered.
        /// </summary>
        [Test]
        public async Task TsavoriteLogCommitsRegisterNoFlushWaiter()
        {
            using var device = new SignalingGatedDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "log"))) { Gate = true };
            using var log = new TsavoriteLog(new TsavoriteLogSettings
            {
                LogDevice = device,
                PageSizeBits = 12,
                MemorySizeBits = 14,
                LogCommitDir = Path.Join(TestUtils.MethodTestDir, "commits"),
                TryRecoverLatest = false
            });

            // The commit's flush reaches the device, which holds it; meanwhile no waiter may be registered.
            _ = log.Enqueue(new byte[64]);
            log.Commit();
            Assert.That(await device.Writes.WaitAsync(Timeout), Is.True, "The commit's flush did not reach the device");
            try
            {
                Assert.That(log.FlushedUntilAddress, Is.LessThan(log.TailAddress), "test setup: the commit's flush must still be held");
                Assert.That(log.AllocatorFlushWaiterCount, Is.Zero, "A TsavoriteLog commit registered a durability waiter that nothing awaits");
            }
            finally
            {
                var flushed = log.FlushEvent.WaitAsync();
                device.Release(0);
                await flushed.WaitAsync(Timeout);
            }
            Assert.That(log.FlushedUntilAddress, Is.EqualTo(log.TailAddress));
        }
    }
}