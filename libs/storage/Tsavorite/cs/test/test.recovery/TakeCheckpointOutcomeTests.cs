// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// Tests that each Take*CheckpointAsync method reports the outcome of the checkpoint it starts, even when the checkpoint ends before the
    /// method begins waiting for it.
    /// </summary>
    /// <remarks>
    /// A Take*CheckpointAsync method starts the checkpoint's state machine on the thread pool and then waits for it. A run that fails quickly,
    /// such as one that throws in PREPARE, or a FoldOver checkpoint after a failed log write, can end before the wait begins. The driver forgets
    /// a run when it ends, so the wait must use the run's own completion: looking up the run in progress would find none and report success.
    /// In DEBUG builds, a test hook makes each call wait until its run has ended before the call begins waiting for it. Release builds compile
    /// the hook out, and the calls run in their natural order.
    /// </remarks>
    [TestFixture]
    public class TakeCheckpointOutcomeTests : TestBase
    {
        /// <summary>Bounds each test's waits, so a failure shows as a timeout rather than a hang.</summary>
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>Which Take*CheckpointAsync method a test calls, and with which checkpoint type.</summary>
        public enum TakeKind
        {
            /// <summary><c>TakeFullCheckpointAsync</c>, FoldOver.</summary>
            Full,

            /// <summary><c>TakeHybridLogCheckpointAsync</c>, FoldOver.</summary>
            HybridLog,

            /// <summary><c>TakeIndexCheckpointAsync</c>.</summary>
            Index,

            /// <summary><c>TakeFullCheckpointAsync</c>, StreamingSnapshot, as Garnet's diskless replica sync calls it.</summary>
            Streaming
        }

        /// <summary>Throws <see cref="exception"/> as the state machine is about to enter PREPARE, while <see cref="enabled"/> is set.</summary>
        sealed class ThrowAtPrepare : IStateMachineCallback
        {
            /// <summary>Whether the next PREPARE throws.</summary>
            internal volatile bool enabled = true;

            /// <summary>The exception thrown.</summary>
            internal readonly InvalidOperationException exception = new("Injected PREPARE failure");

            public void BeforeEnteringState(SystemState next)
            {
                if (enabled && next.Phase == Phase.PREPARE)
                    throw exception;
            }
        }

        /// <summary>A streaming snapshot iterator that accepts every record and records the count the stream reports when it stops.</summary>
        sealed class RecordingStream : IStreamingSnapshotIteratorFunctions
        {
            /// <summary>Whether <see cref="OnStop"/> was called.</summary>
            internal bool stopped;

            /// <summary>The record count <see cref="OnStop"/> reported.</summary>
            internal long numberOfRecords;

            public bool OnStart(Guid checkpointToken, long currentVersion, long nextVersion) => true;

            public bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, RecordMetadata recordMetadata, long numberOfRecords)
                where TSourceLogRecord : ISourceLogRecord
                => true;

            public void OnException(Exception exception, long numberOfRecords) { }

            public void OnStop(bool completed, long numberOfRecords)
            {
                stopped = true;
                this.numberOfRecords = numberOfRecords;
            }
        }

        /// <summary>The store under test.</summary>
        TsavoriteKV<LongStoreFunctions, LongAllocator> store;

        /// <summary>The store's log device.</summary>
        IDevice log;

#if DEBUG
        /// <summary>Set by the test hook: whether the latest Take*CheckpointAsync call's run had ended when the call began waiting for it.</summary>
        bool runEndedBeforeWait;
#endif

        [SetUp]
        public void Setup() => DeleteDirectory(MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        /// <summary>Creates <see cref="store"/> over <paramref name="device"/>, with one record for the checkpoints to write.</summary>
        void CreateStore(IDevice device)
        {
            log = device;
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 20,
                CheckpointDir = Path.Join(MethodTestDir, "checkpoints")
            }, StoreFunctions.Create(LongKeyComparer.Instance, SpanByteRecordTriggers.Instance), (settings, functions) => new(settings, functions));

            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(1L)), BitConverter.GetBytes(10L));
        }

        /// <summary>Creates <see cref="store"/> over a log device that performs writes at once.</summary>
        void CreateStore() => CreateStore(Devices.CreateLogDevice(Path.Join(MethodTestDir, "main.log"), deleteOnClose: true));

        /// <summary>Calls the Take*CheckpointAsync method that <paramref name="kind"/> names, streaming to <paramref name="stream"/> for
        /// <see cref="TakeKind.Streaming"/>.</summary>
        Task<(bool success, Guid token)> Take(TakeKind kind, RecordingStream stream = null) => kind switch
        {
            TakeKind.Full => store.TakeFullCheckpointAsync(CheckpointType.FoldOver).AsTask(),
            TakeKind.HybridLog => store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).AsTask(),
            TakeKind.Index => store.TakeIndexCheckpointAsync().AsTask(),
            TakeKind.Streaming => store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream ?? new()).AsTask(),
            _ => throw new ArgumentOutOfRangeException(nameof(kind))
        };

        /// <summary>In DEBUG builds, makes each Take*CheckpointAsync call wait, before it begins waiting for its checkpoint, until the checkpoint's
        /// run has ended.</summary>
        void LetRunsEndBeforeTheirWait()
        {
#if DEBUG
            store.testOnCheckpointRunWait = run => runEndedBeforeWait = System.Threading.SpinWait.SpinUntil(() => run.IsCompleted, Timeout);
#endif
        }

        /// <summary>In DEBUG builds, asserts that the latest call's run had ended before the call began waiting for it.</summary>
        void AssertRunEndedBeforeWait()
        {
#if DEBUG
            Assert.That(runEndedBeforeWait, Is.True, "test setup: the checkpoint's run did not end before Take*CheckpointAsync began waiting for it");
#endif
        }

        /// <summary>
        /// A checkpoint whose run throws in PREPARE must make its Take*CheckpointAsync call throw that exception, even when the run has ended
        /// before the call begins waiting for it. The failed run must leave the store at REST.
        /// </summary>
        /// <param name="kind">The Take*CheckpointAsync method called.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public void TakeCheckpointReportsFailureInPrepare([Values] TakeKind kind)
        {
            CreateStore();
            var failure = new ThrowAtPrepare();
            store.stateMachineDriver.UnsafeRegisterCallback(failure);
            LetRunsEndBeforeTheirWait();

            // The run has ended before the call waits, so only the run's own completion reports its failure.
            var exception = Assert.ThrowsAsync<InvalidOperationException>(async () => await Take(kind).WaitAsync(Timeout));
            AssertRunEndedBeforeWait();
            Assert.That(exception, Is.SameAs(failure.exception));
            Assert.That(store.SystemState.Phase, Is.EqualTo(Phase.REST));
        }

        /// <summary>
        /// On an idle store after a main-log write failed, a FoldOver checkpoint fails as soon as it registers its flush wait. Its
        /// Take*CheckpointAsync call must throw the write's error, even when the run has ended before the call begins waiting for it.
        /// </summary>
        /// <param name="kind">The Take*CheckpointAsync method called: a full or a log-only FoldOver checkpoint.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public void TakeFoldOverCheckpointReportsFailedWrite([Values(TakeKind.Full, TakeKind.HybridLog)] TakeKind kind)
        {
            // The device holds each write until it is released. Making the record read-only issues its write, which then fails, so
            // FlushedUntilAddress stays below the tail.
            var device = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Join(MethodTestDir, "main.log"), deleteOnClose: true)) { Gate = true };
            CreateStore(device);
            var writeError = new IOException("Simulated write failure");
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: false);
            device.WaitForPending(1, Timeout);
            device.Release(0, errorCode: 5, writeError);
            Assert.That(store.Log.FlushedUntilAddress, Is.LessThan(store.Log.TailAddress));
            LetRunsEndBeforeTheirWait();

            // The run has ended before the call waits, so only the run's own completion reports its failure.
            var exception = Assert.ThrowsAsync<TsavoriteIOException>(async () => await Take(kind).WaitAsync(Timeout));
            AssertRunEndedBeforeWait();
            Assert.That(exception.InnerException, Is.SameAs(writeError));
            Assert.That(store.SystemState.Phase, Is.EqualTo(Phase.REST));
        }

        /// <summary>
        /// A checkpoint that succeeds must make its Take*CheckpointAsync call report success, even when the run has ended before the call begins
        /// waiting for it, and the checkpoint must be complete: its metadata written, or for a streaming snapshot, its record streamed.
        /// </summary>
        /// <param name="kind">The Take*CheckpointAsync method called.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task TakeCheckpointReportsSuccess([Values] TakeKind kind)
        {
            CreateStore();
            LetRunsEndBeforeTheirWait();

            var stream = new RecordingStream();
            var (success, token) = await Take(kind, stream).WaitAsync(Timeout);
            AssertRunEndedBeforeWait();
            Assert.That(success, Is.True);
            Assert.That(store.SystemState.Phase, Is.EqualTo(Phase.REST));
            switch (kind)
            {
                case TakeKind.Full:
                    Assert.That(store.CheckpointManager.ReadIndexCheckpointMetadata(token), Is.Not.Empty);
                    Assert.That(store.CheckpointManager.ReadLogCheckpointMetadata(token), Is.Not.Empty);
                    break;
                case TakeKind.HybridLog:
                    Assert.That(store.CheckpointManager.ReadLogCheckpointMetadata(token), Is.Not.Empty);
                    break;
                case TakeKind.Index:
                    Assert.That(store.CheckpointManager.ReadIndexCheckpointMetadata(token), Is.Not.Empty);
                    break;
                case TakeKind.Streaming:
                    Assert.That(stream.stopped, Is.True);
                    Assert.That(stream.numberOfRecords, Is.EqualTo(1));
                    break;
            }
        }
    }
}