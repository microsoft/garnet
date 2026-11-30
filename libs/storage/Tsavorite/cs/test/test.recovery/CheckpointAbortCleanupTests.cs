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
    using AbortAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, CheckpointAbortCleanupTests.FailingCheckpointTriggers>>;
    using AbortStoreFunctions = StoreFunctions<LongKeyComparer, CheckpointAbortCleanupTests.FailingCheckpointTriggers>;

    /// <summary>
    /// Tests that an aborted checkpoint's structures are released by its state machine's OnAbort alone, and completely, and that nothing
    /// waiting for a checkpoint resets them.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>The <b>checkpoint structures</b>: the store's index and log checkpoint state (<c>_indexCheckpoint</c> and
    /// <c>_hybridLogCheckpoint</c>), which a checkpoint initializes in PREPARE and writes its metadata from.</item>
    /// <item>A <b>wait</b>: <c>CompleteCheckpointAsync</c>, or the wait inside a Take*CheckpointAsync method.</item>
    /// </list>
    /// A wait can end while its checkpoint is still running, when only the wait is canceled, and after a newer checkpoint has started, when
    /// the checkpoint it waits for fails. So a wait must not reset the checkpoint structures. OnAbort, which runs on every abort before any
    /// wait sees the failure, must release them even when part of it throws.
    /// </remarks>
    [TestFixture]
    public class CheckpointAbortCleanupTests : TestBase
    {
        /// <summary>Bounds each test's waits, so a failure shows as a timeout rather than a hang.</summary>
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>Record triggers whose checkpoint-failed callback throws once, while <see cref="fail"/> is set.</summary>
        internal sealed class FailingCheckpointTriggers : IRecordTriggers
        {
            /// <summary>Whether the next checkpoint-failed callback throws.</summary>
            internal volatile bool fail;

            /// <summary>Whether a checkpoint-failed callback has thrown.</summary>
            internal volatile bool threw;

            public void OnCheckpoint(CheckpointTrigger trigger, Guid checkpointToken)
            {
                if (trigger == CheckpointTrigger.CheckpointFailed && fail)
                {
                    fail = false;
                    threw = true;
                    throw new InvalidOperationException("Injected checkpoint-failed callback failure");
                }
            }
        }

        /// <summary>
        /// Throws <see cref="exception"/> as the next run is about to enter PREPARE, while <see cref="throwAtPrepare"/> is set. Blocks the next
        /// run as it is about to enter IN_PROGRESS, after its PREPARE, while <see cref="pauseAtInProgress"/> is set, until <see cref="release"/>
        /// is set.
        /// </summary>
        sealed class FailOrPause : IStateMachineCallback
        {
            /// <summary>Whether the next PREPARE throws.</summary>
            internal volatile bool throwAtPrepare;

            /// <summary>The exception thrown at PREPARE.</summary>
            internal readonly InvalidOperationException exception = new("Injected PREPARE failure");

            /// <summary>Whether the next IN_PROGRESS blocks.</summary>
            internal volatile bool pauseAtInProgress;

            /// <summary>Set when a run blocks before IN_PROGRESS.</summary>
            internal readonly ManualResetEventSlim paused = new();

            /// <summary>Lets the blocked run continue.</summary>
            internal readonly ManualResetEventSlim release = new();

            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase == Phase.PREPARE && throwAtPrepare)
                {
                    throwAtPrepare = false;
                    throw exception;
                }
                if (next.Phase == Phase.IN_PROGRESS && pauseAtInProgress)
                {
                    pauseAtInProgress = false;
                    paused.Set();
                    _ = release.Wait(Timeout);
                }
            }
        }

        /// <summary>A state machine task that throws in PREPARE, and whose OnAbort throws as well.</summary>
        sealed class FailingAbortTask : IStateMachineTask
        {
            /// <summary>The exception thrown in PREPARE.</summary>
            internal readonly InvalidOperationException exception = new("Injected PREPARE failure");

            /// <summary>Whether OnAbort ran.</summary>
            internal bool aborted;

            public void GlobalBeforeEnteringState(SystemState nextState, StateMachineDriver stateMachineDriver)
            {
                if (nextState.Phase == Phase.PREPARE)
                    throw exception;
            }

            public void GlobalAfterEnteringState(SystemState nextState, StateMachineDriver stateMachineDriver) { }

            public void OnAbort(StateMachineDriver stateMachineDriver, Exception exception)
            {
                aborted = true;
                throw new InvalidOperationException("Injected OnAbort failure");
            }
        }

        /// <summary>A state machine task that records whether its OnAbort ran.</summary>
        sealed class RecordingAbortTask : IStateMachineTask
        {
            /// <summary>Whether OnAbort ran.</summary>
            internal bool aborted;

            public void GlobalBeforeEnteringState(SystemState nextState, StateMachineDriver stateMachineDriver) { }

            public void GlobalAfterEnteringState(SystemState nextState, StateMachineDriver stateMachineDriver) { }

            public void OnAbort(StateMachineDriver stateMachineDriver, Exception exception) => aborted = true;
        }

        /// <summary>The store under test.</summary>
        TsavoriteKV<AbortStoreFunctions, AbortAllocator> store;

        /// <summary>The store's log device, which a recovering store opens again.</summary>
        IDevice log;

        /// <summary>The store's record triggers.</summary>
        FailingCheckpointTriggers triggers;

        /// <summary>The state machine callback registered on the store's driver.</summary>
        FailOrPause callback;

        /// <summary>The log file, kept so that recovery can read it.</summary>
        static string LogPath => Path.Join(MethodTestDir, "main.log");

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            triggers = new();
            CreateStore(triggers);
            callback = new();
            store.stateMachineDriver.UnsafeRegisterCallback(callback);

            // A record for the checkpoints to write.
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(1L)), BitConverter.GetBytes(10L));
        }

        [TearDown]
        public void TearDown()
        {
            // Never leave a run blocked in the callback.
            callback?.release.Set();
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            callback?.paused.Dispose();
            callback?.release.Dispose();
            callback = null;
            OnTearDown();
        }

        /// <summary>Creates <see cref="store"/> over the log at <see cref="LogPath"/>, with <paramref name="recordTriggers"/>.</summary>
        void CreateStore(FailingCheckpointTriggers recordTriggers)
        {
            log = Devices.CreateLogDevice(LogPath);
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 20,
                CheckpointDir = Path.Join(MethodTestDir, "checkpoints")
            }, StoreFunctions.Create(LongKeyComparer.Instance, recordTriggers), (settings, functions) => new(settings, functions));
        }

        /// <summary>Reads the log checkpoint metadata that the checkpoint <paramref name="token"/> wrote.</summary>
        HybridLogRecoveryInfo ReadLogMetadata(Guid token)
        {
            HybridLogRecoveryInfo info = default;
            info.Recover(token, store.CheckpointManager);
            return info;
        }

        /// <summary>Replaces <see cref="store"/> with one recovered from the checkpoint <paramref name="token"/>, and asserts that it has the
        /// record that <see cref="Setup"/> wrote.</summary>
        async Task AssertRecoversRecord(Guid token)
        {
            store.Dispose();
            log.Dispose();
            CreateStore(new());
            _ = await store.RecoverAsync(default, token);

            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());
            long output = 0;
            var status = session.BasicContext.Read(TestSpanByteKey.FromArray(BitConverter.GetBytes(1L)), ref output);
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
            Assert.That(output, Is.EqualTo(10));
        }

        /// <summary>
        /// When a failed checkpoint's Take*CheckpointAsync call sees the failure, a newer checkpoint may already have started and initialized
        /// the checkpoint structures, so the call must not reset them. Here the newer checkpoint starts once the failed one has ended, and pauses
        /// after its PREPARE until the failed call has thrown. It must then write metadata that describes it, and recovery from it must restore
        /// the record.
        /// </summary>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task FailedTakeCheckpointLeavesNewerCheckpointIntact()
        {
#if !DEBUG
            Assert.Ignore("Requires a test hook that exists only in DEBUG builds");
            await Task.CompletedTask;
#else
            // The first checkpoint fails in PREPARE. Before its call waits, the hook waits for that run to end, starts the newer checkpoint, and
            // waits for it to pause.
            callback.throwAtPrepare = true;
            var newerPaused = false;
            Guid newerToken = default;
            long newerVersion = 0;
            Task newerDone = Task.CompletedTask;
            store.testOnCheckpointRunWait = run =>
            {
                store.testOnCheckpointRunWait = null;
                if (!SpinWait.SpinUntil(() => run.IsCompleted, Timeout))
                    return;
                newerVersion = store.SystemState.Version;
                callback.pauseAtInProgress = true;
                newerPaused = store.TryInitiateHybridLogCheckpoint(out newerToken, CheckpointType.FoldOver) && callback.paused.Wait(Timeout);
                newerDone = store.CompleteCheckpointAsync().AsTask();
            };

            var exception = Assert.ThrowsAsync<InvalidOperationException>(async ()
                => await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).AsTask().WaitAsync(Timeout));
            Assert.That(exception, Is.SameAs(callback.exception));
            Assert.That(newerPaused, Is.True, "test setup: the newer checkpoint did not start and pause before the failed call waited");

            // The newer checkpoint goes on to complete; its metadata must describe it.
            callback.release.Set();
            await newerDone.WaitAsync(Timeout);
            var info = ReadLogMetadata(newerToken);
            Assert.That(info.guid, Is.EqualTo(newerToken), "The newer checkpoint wrote its metadata from reset checkpoint structures");
            Assert.That(info.version, Is.EqualTo(newerVersion));
            await AssertRecoversRecord(newerToken);
#endif
        }

        /// <summary>
        /// Canceling a wait does not stop a checkpoint that runs without the wait's token, so the wait must not reset the checkpoint structures:
        /// the checkpoint goes on to write its metadata from them. Here the checkpoint runs as Garnet runs one, through RunAsync, and pauses
        /// after its PREPARE while a CompleteCheckpointAsync call with a token of its own is canceled.
        /// </summary>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task CanceledWaitLeavesRunningCheckpointIntact()
        {
            var version = store.SystemState.Version;
            callback.pauseAtInProgress = true;
            var stateMachine = Checkpoint.HybridLogOnly(store, CheckpointType.FoldOver, out var token);
            var run = Task.Run(() => store.stateMachineDriver.RunAsync(stateMachine));
            Assert.That(callback.paused.Wait(Timeout), Is.True, "test setup: the checkpoint did not pause after its PREPARE");

            using var cancellation = new CancellationTokenSource();
            var wait = store.CompleteCheckpointAsync(cancellation.Token).AsTask();
            cancellation.Cancel();
            Assert.That(async () => await wait.WaitAsync(Timeout), Throws.InstanceOf<OperationCanceledException>());

            // The checkpoint, which does not see that token, goes on to complete; its metadata must describe it.
            callback.release.Set();
            Assert.That(await run.WaitAsync(Timeout), Is.True);
            var info = ReadLogMetadata(token);
            Assert.That(info.guid, Is.EqualTo(token), "The checkpoint wrote its metadata from checkpoint structures that the canceled wait reset");
            Assert.That(info.version, Is.EqualTo(version));
            await AssertRecoversRecord(token);
        }

        /// <summary>
        /// When the application's checkpoint-failed callback throws inside OnAbort, OnAbort must still release the checkpoint structures and
        /// fault the checkpoint task its waiters park on, and the checkpoint must fail with the exception that aborted it. Nothing else does
        /// either: no wait repeats the cleanup, and Garnet's checkpoints, which run through RunAsync, have no wait.
        /// </summary>
        /// <param name="viaTake">Whether the checkpoint runs through TakeHybridLogCheckpointAsync, or, as Garnet runs one, through RunAsync.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task AbortCleanupRunsWhenCheckpointFailedCallbackThrows([Values] bool viaTake)
        {
            triggers.fail = true;
            callback.throwAtPrepare = true;
            var checkpointTask = store.CheckpointTask;

            var exception = Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                if (viaTake)
                    _ = await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).AsTask().WaitAsync(Timeout);
                else
                    _ = await store.stateMachineDriver.RunAsync(Checkpoint.HybridLogOnly(store, CheckpointType.FoldOver, out _)).WaitAsync(Timeout);
            });
            Assert.That(exception, Is.SameAs(callback.exception), "The checkpoint must fail with the exception that aborted it");
            Assert.That(triggers.threw, Is.True, "test setup: the checkpoint-failed callback did not throw");

            // OnAbort's later steps ran: the checkpoint task is faulted, and the checkpoint structures are released.
            Assert.That(checkpointTask.IsFaulted, Is.True, "The checkpoint task was left pending, so its waiters would hang");
            Assert.That(store._hybridLogCheckpoint.IsDefault, Is.True, "The aborted checkpoint's structures were not released");

            // The next checkpoint succeeds.
            var (success, _) = await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).AsTask().WaitAsync(Timeout);
            Assert.That(success, Is.True);
        }

        /// <summary>
        /// An aborted state machine's tasks must each release what they acquired, so a task's OnAbort must run even when an earlier task's OnAbort
        /// throws, and the run must still fail with the exception that aborted it.
        /// </summary>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public void AbortRunsEveryTasksCleanupWhenOneThrows()
        {
            var failing = new FailingAbortTask();
            var recording = new RecordingAbortTask();

            var exception = Assert.ThrowsAsync<InvalidOperationException>(async ()
                => await store.stateMachineDriver.RunAsync(new HybridLogCheckpointSM(failing, recording)).WaitAsync(Timeout));
            Assert.That(exception, Is.SameAs(failing.exception), "The run must fail with the exception that aborted it");
            Assert.That(failing.aborted, Is.True);
            Assert.That(recording.aborted, Is.True, "A task's OnAbort was skipped because an earlier task's OnAbort threw");
            Assert.That(store.SystemState.Phase, Is.EqualTo(Phase.REST));
        }
    }
}