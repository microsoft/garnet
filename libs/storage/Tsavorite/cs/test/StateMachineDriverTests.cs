// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Tsavorite.test.recovery
{
    using static Tsavorite.test.TestUtils;
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, DefaultRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparer, DefaultRecordTriggers>;

    public enum TimeFuzzMode { TimeFuzz, NoTimeFuzz };

    public abstract class StateMachineDriverTestsBase : TestBase
    {
        readonly int numOpThreads = 2;
        protected readonly int numKeys = 4;
        readonly int numIterations = 3;

        IDevice log;
        protected bool opsDone;
        protected long[] expectedV1Count;
        protected long[] expectedV2Count;
        protected int currentIteration;

        protected void BaseSetup()
        {
            opsDone = false;
            expectedV1Count = new long[numKeys];
            expectedV2Count = new long[numKeys];
            log = CreateTestDevice(TestDeviceType.LSD, Path.Join(MethodTestDir, "Test.log"));
        }

        protected void BaseTearDown()
        {
            log?.Dispose();
            log = null;
            OnTearDown(waitForDelete: true);
        }

        protected abstract void OperationThread(int thread_id, bool useTimingFuzzing, TsavoriteKV<LongStoreFunctions, LongAllocator> store);

        /// <summary>Stores <paramref name="key"/> into <paramref name="keyArray"/> and returns the array. Locals in an
        /// async method can be moved by the GC, so a key must be backed by a stable array rather than a pinned local.</summary>
        private static byte[] SetKey(byte[] keyArray, long key)
        {
            new Span<byte>(keyArray).AsRef<long>() = key;
            return keyArray;
        }

        public async ValueTask DoCheckpointVersionSwitchEquivalenceCheck(CheckpointType checkpointType, long indexSize, bool useTimingFuzzing)
        {
            // Create the original store
            using var store1 = new TsavoriteKV<LongStoreFunctions, LongAllocator>(new()
            {
                IndexSize = indexSize,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(LongKeyComparer.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            for (currentIteration = 0; currentIteration < numIterations; currentIteration++)
            {
                opsDone = false;

                // Start operation threads
                var opTasks = new Task[numOpThreads];
                for (int i = 0; i < numOpThreads; i++)
                {
                    var thread_id = i;
                    opTasks[i] = Task.Run(() => OperationThread(thread_id, useTimingFuzzing, store1));
                }

                // Wait for some operations to complete in v1
                await Task.Delay(500).ConfigureAwait(false);

                // Initiate checkpoint concurrent to the operation threads
                var task = store1.TakeFullCheckpointAsync(checkpointType);

                // Wait for the checkpoint to complete
                (var checkpointStatus, var checkpointToken) = await task.ConfigureAwait(false);

                // Wait for some operations to complete in v2
                await Task.Delay(500).ConfigureAwait(false);

                // Signal operation threads to stop, and wait for them to finish
                opsDone = true;
                await Task.WhenAll(opTasks).ConfigureAwait(false);

                // Verify the final state of the old store
                using var s1 = store1.NewSession<TestSpanByteKey, long, long, Empty, SumFunctions>(new SumFunctions(0, false));
                var bc1 = s1.BasicContext;
                var keyArray = new byte[sizeof(long)];
                for (long key = 0; key < numKeys; key++)
                {
                    long output = default;
                    var status = bc1.Read(TestSpanByteKey.FromArray(SetKey(keyArray, key)), ref output);
                    if (status.IsPending)
                    {
                        var completed = bc1.CompletePendingWithOutputs(out var completedOutputs, true);
                        ClassicAssert.IsTrue(completed);
                        bool result = completedOutputs.Next();
                        ClassicAssert.IsTrue(result);
                        status = completedOutputs.Current.Status;
                        output = completedOutputs.Current.Output;
                        result = completedOutputs.Next();
                        ClassicAssert.IsFalse(result);
                    }
                    ClassicAssert.IsTrue(status.Found, $"status = {status}");

                    // The old store should have the latest state
                    ClassicAssert.AreEqual(expectedV2Count[key], output, $"output = {output}");
                }

                // Recover new store from the checkpoint
                using var store2 = new TsavoriteKV<LongStoreFunctions, LongAllocator>(new()
                {
                    IndexSize = indexSize,
                    LogDevice = log,
                    MutableFraction = 1,
                    PageSize = MinKvLogPageSize,
                    LogMemorySize = 1L << 20,
                    CheckpointDir = MethodTestDir
                }, StoreFunctions.Create(LongKeyComparer.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

                _ = await store2.RecoverAsync(default, checkpointToken).ConfigureAwait(false);

                // Verify the state of the new store
                using var s2 = store2.NewSession<TestSpanByteKey, long, long, Empty, SumFunctions>(new SumFunctions(0, false));
                var bc2 = s2.BasicContext;
                for (long key = 0; key < numKeys; key++)
                {
                    long output = default;
                    var status = bc2.Read(TestSpanByteKey.FromArray(SetKey(keyArray, key)), ref output);
                    if (status.IsPending)
                    {
                        var completed = bc2.CompletePendingWithOutputs(out var completedOutputs, true);
                        ClassicAssert.IsTrue(completed);
                        bool result = completedOutputs.Next();
                        ClassicAssert.IsTrue(result);
                        status = completedOutputs.Current.Status;
                        output = completedOutputs.Current.Output;
                        result = completedOutputs.Next();
                        ClassicAssert.IsFalse(result);
                    }
                    ClassicAssert.IsTrue(status.Found, $"status = {status}");

                    // The new store should have state as of V1, and not the latest state of the old store
                    ClassicAssert.AreEqual(expectedV1Count[key], output, $"output = {output}");
                }

                // Copy V2 counts to V1 counts for the next iteration
                for (int i = 0; i < numKeys; i++)
                {
                    expectedV1Count[i] = expectedV2Count[i];
                }
            }
        }

        public async ValueTask DoGrowIndexVersionSwitchEquivalenceCheck(long indexSize, bool useTimingFuzzing)
        {
            // Create the original store
            using var store1 = new TsavoriteKV<LongStoreFunctions, LongAllocator>(new()
            {
                IndexSize = indexSize,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(LongKeyComparer.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            for (currentIteration = 0; currentIteration < numIterations; currentIteration++)
            {
                opsDone = false;

                // Start operation threads
                var opTasks = new Task[numOpThreads];
                for (int i = 0; i < numOpThreads; i++)
                {
                    var thread_id = i;
                    opTasks[i] = Task.Run(() => OperationThread(thread_id, useTimingFuzzing, store1));
                }

                // Wait for some operations to complete in v1
                await Task.Delay(500).ConfigureAwait(false);

                // Grow index concurrent to the operation threads
                var growIndexStatus = await store1.GrowIndexAsync().ConfigureAwait(false);
                ClassicAssert.IsTrue(growIndexStatus);

                // Wait for some operations to complete in v2
                await Task.Delay(500).ConfigureAwait(false);

                // Signal operation threads to stop, and wait for them to finish
                opsDone = true;
                await Task.WhenAll(opTasks).ConfigureAwait(false);

                // Verify the final state of the store
                using var s1 = store1.NewSession<TestSpanByteKey, long, long, Empty, SumFunctions>(new SumFunctions(0, false));
                var bc1 = s1.BasicContext;
                var keyArray = new byte[sizeof(long)];
                for (long key = 0; key < numKeys; key++)
                {
                    long output = default;
                    var status = bc1.Read(TestSpanByteKey.FromArray(SetKey(keyArray, key)), ref output);
                    if (status.IsPending)
                    {
                        var completed = bc1.CompletePendingWithOutputs(out var completedOutputs, true);
                        ClassicAssert.IsTrue(completed);
                        bool result = completedOutputs.Next();
                        ClassicAssert.IsTrue(result);
                        status = completedOutputs.Current.Status;
                        output = completedOutputs.Current.Output;
                        result = completedOutputs.Next();
                        ClassicAssert.IsFalse(result);
                    }
                    ClassicAssert.IsTrue(status.Found, $"status = {status}");

                    // The store should have the latest expected state
                    ClassicAssert.AreEqual(expectedV2Count[key], output, $"output = {output}");
                }
            }
        }

        public class SumFunctions : SimpleLongSimpleFunctions
        {
            readonly Random fuzzer;

            public SumFunctions(int thread_id, bool useTimingFuzzing) : base((l, r) => l + r)
            {
                if (useTimingFuzzing) fuzzer = new Random(thread_id);
            }

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref long input, ref long output, ref RMWInfo rmwInfo)
            {
                Fuzz();
                var ret = base.InPlaceUpdater(ref logRecord, ref input, ref output, ref rmwInfo);
                Fuzz();
                return ret;
            }

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, ref long output, ref RMWInfo rmwInfo)
            {
                Fuzz();
                var ret = base.CopyUpdater(in srcLogRecord, ref dstLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo);
                Fuzz();
                return ret;
            }

            void Fuzz()
            {
                if (fuzzer != null)
                    Thread.Sleep(fuzzer.Next(30));
            }
        }
    }
    [TestFixture]
    public class CheckpointVersionSwitchRmw : StateMachineDriverTestsBase
    {
        [SetUp]
        public void Setup() => BaseSetup();

        [TearDown]
        public void TearDown() => BaseTearDown();

        protected override void OperationThread(int thread_id, bool useTimingFuzzing, TsavoriteKV<LongStoreFunctions, LongAllocator> store)
        {
            using var s = store.NewSession<TestSpanByteKey, long, long, Empty, SumFunctions>(new SumFunctions(thread_id, useTimingFuzzing));
            var bc = s.BasicContext;
            var r = new Random(thread_id);

            long key = 0;
            long input = 1;
            var v1count = new long[numKeys];
            var v2count = new long[numKeys];
            while (!opsDone)
            {
                // Generate input for RMW
                key = r.Next(numKeys);

                // Run the RMW operation
                _ = bc.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref input);

                // Update expected counts for the old and new version of store
                if (bc.Session.Version == currentIteration + 1)
                    v1count[key]++;
                v2count[key]++;
            }

            // Update the global expected counts
            for (int i = 0; i < numKeys; i++)
            {
                _ = Interlocked.Add(ref expectedV1Count[i], v1count[i]);
                _ = Interlocked.Add(ref expectedV2Count[i], v2count[i]);
            }
        }

        [Test]
        //[Repeat(1000)]
        public async ValueTask CheckpointVersionSwitchRmwTest(
            [Values(CheckpointType.Snapshot, CheckpointType.FoldOver)] CheckpointType checkpointType,
            [Values(1L << 13, 1L << 16)] long indexSize,
            [Values] TimeFuzzMode timeFuzzMode)
            => await DoCheckpointVersionSwitchEquivalenceCheck(checkpointType, indexSize, timeFuzzMode == TimeFuzzMode.TimeFuzz).ConfigureAwait(false);

        [Test]
        //[Repeat(1000)]
        public async ValueTask GrowIndexVersionSwitchRmwTest(
            [Values(1L << 13, 1L << 16)] long indexSize,
            [Values] TimeFuzzMode timeFuzzMode)
            => await DoGrowIndexVersionSwitchEquivalenceCheck(indexSize, timeFuzzMode == TimeFuzzMode.TimeFuzz).ConfigureAwait(false);
    }
    [TestFixture]
    public class CheckpointVersionSwitchTxn : StateMachineDriverTestsBase
    {
        [SetUp]
        public void Setup() => BaseSetup();

        [TearDown]
        public void TearDown() => BaseTearDown();

        protected override void OperationThread(int thread_id, bool useTimingFuzzing, TsavoriteKV<LongStoreFunctions, LongAllocator> store)
        {
            using var s = store.NewSession<TestSpanByteKey, long, long, Empty, SumFunctions>(new SumFunctions(thread_id, useTimingFuzzing));
            var lc = s.TransactionalContext;
            var r = new Random(thread_id);

            ClassicAssert.IsTrue(numKeys > 1);
            long key1 = 0, key2 = 0;
            long input = 1;
            var v1count = new long[numKeys];
            var v2count = new long[numKeys];
            while (!opsDone)
            {
                // Generate input for transaction
                key1 = r.Next(numKeys);
                do
                {
                    key2 = r.Next(numKeys);
                } while (key2 == key1);

                var exclusiveVec = new FixedLengthTransactionalKeyStruct[] {
                    new(SpanByte.FromPinnedVariable(ref key1), LockType.Exclusive, lc),
                    new(SpanByte.FromPinnedVariable(ref key2), LockType.Exclusive, lc)
                };

                var txnVersion = store.stateMachineDriver.AcquireTransactionVersion();

                // Start transaction, session does not acquire version in this call
                lc.BeginTransaction();

                // Lock keys, session acquires version in this call
                lc.Lock<FixedLengthTransactionalKeyStruct>(exclusiveVec);

                txnVersion = store.stateMachineDriver.VerifyTransactionVersion(txnVersion);
                lc.LocksAcquired(txnVersion);

                // Run transaction
                _ = lc.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key1)), ref input);
                _ = lc.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key2)), ref input);

                // Unlock keys
                lc.Unlock<FixedLengthTransactionalKeyStruct>(exclusiveVec);

                // End transaction
                lc.EndTransaction();

                store.stateMachineDriver.EndTransaction(txnVersion);

                // Update expected counts for the old and new version of store
                if (txnVersion == currentIteration + 1)
                {
                    v1count[key1]++;
                    v1count[key2]++;
                }
                v2count[key1]++;
                v2count[key2]++;
            }

            // Update the global expected counts
            for (int i = 0; i < numKeys; i++)
            {
                _ = Interlocked.Add(ref expectedV1Count[i], v1count[i]);
                _ = Interlocked.Add(ref expectedV2Count[i], v2count[i]);
            }
        }

        [Test]
        public async ValueTask CheckpointVersionSwitchTxnTest(
            [Values(CheckpointType.Snapshot, CheckpointType.FoldOver)] CheckpointType checkpointType,
            [Values(1L << 13, 1L << 16)] long indexSize,
            [Values] TimeFuzzMode timeFuzzMode)
            => await DoCheckpointVersionSwitchEquivalenceCheck(checkpointType, indexSize, timeFuzzMode == TimeFuzzMode.TimeFuzz).ConfigureAwait(false);

        [Test]
        public async ValueTask GrowIndexVersionSwitchTxnTest(
            [Values(1L << 13, 1L << 16)] long indexSize,
            [Values] TimeFuzzMode timeFuzzMode)
            => await DoGrowIndexVersionSwitchEquivalenceCheck(indexSize, timeFuzzMode == TimeFuzzMode.TimeFuzz).ConfigureAwait(false);
    }

    /// <summary>
    /// The helpers that start a checkpoint and wait for it report that checkpoint's own outcome, even when it fails before they wait.
    /// </summary>
    [TestFixture]
    public class CheckpointCompletionTests : TestBase
    {
        const string InjectedMessage = "Injected failure of the checkpoint's first phase";

        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>The helper that a test calls.</summary>
        public enum CheckpointHelper
        {
            /// <summary><c>TakeFullCheckpointAsync</c></summary>
            Full,

            /// <summary><c>TakeIndexCheckpointAsync</c></summary>
            IndexOnly,

            /// <summary><c>TakeHybridLogCheckpointAsync</c></summary>
            HybridLogOnly,
        }

        IDevice log;
        TsavoriteKV<LongStoreFunctions, LongAllocator> store;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = CreateTestDevice(TestDeviceType.LSD, Path.Join(MethodTestDir, "Test.log"));
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(LongKeyComparer.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            OnTearDown(waitForDelete: true);
        }

        /// <summary>
        /// A checkpoint that fails before its helper starts to wait for it, here in its first phase, is reported as failed, rather than as
        /// successful because no checkpoint is running when the helper waits. The test holds the helper between starting the checkpoint and
        /// waiting for it until the checkpoint has ended. The store can then checkpoint again.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task ACheckpointThatFailsBeforeItsHelperWaitsIsReportedAsFailed([Values] CheckpointHelper helper)
        {
            store.stateMachineDriver.UnsafeRegisterCallback(new FailFirstPhase());
            store.beforeCheckpointCompletionWait = completion =>
                Assert.That(SpinWait.SpinUntil(() => completion.IsCompleted, Timeout), Is.True, "the checkpoint did not end");

            var exception = Assert.ThrowsAsync<InvalidOperationException>(async () => await TakeCheckpointAsync(helper).ConfigureAwait(false));
            Assert.That(exception.Message, Is.EqualTo(InjectedMessage));

            store.beforeCheckpointCompletionWait = null;
            var (success, _) = await TakeCheckpointAsync(helper).AsTask().WaitAsync(Timeout).ConfigureAwait(false);
            Assert.That(success, Is.True, "the failed checkpoint must leave the store at rest");
        }

        /// <summary>
        /// A caller that cancels its wait for whatever checkpoint is running (<c>CompleteCheckpointAsync(CancellationToken)</c>) ends only its own
        /// wait: it leaves the running checkpoint's state alone, the checkpoint runs on, and the helper that started it reports its success. The
        /// test holds the checkpoint at its first phase after PREPARE while the other caller's wait is cancelled.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task CancellingAnotherWaitForACheckpointDoesNotEndIt([Values] CheckpointHelper helper)
        {
            var hold = new HoldAfterPrepare();
            store.stateMachineDriver.UnsafeRegisterCallback(hold);

            var checkpoint = TakeCheckpointAsync(helper).AsTask();
            Assert.That(hold.Entered.Wait(Timeout), Is.True, "the checkpoint did not reach its next phase");
            var indexToken = store._indexCheckpoint.info.token;
            var logToken = store._hybridLogCheckpoint.info.guid;
            Assert.That(indexToken != default || logToken != default, Is.True, "the held checkpoint must have begun");

            using (var cancellation = new CancellationTokenSource())
            {
                var otherWait = store.CompleteCheckpointAsync(cancellation.Token).AsTask();
                cancellation.Cancel();
                _ = Assert.CatchAsync<OperationCanceledException>(async () => await otherWait.ConfigureAwait(false));
            }

            // The cancelled wait must leave the running checkpoint's state alone
            Assert.That(store._indexCheckpoint.info.token, Is.EqualTo(indexToken), "the cancelled wait reset the running index checkpoint");
            Assert.That(store._hybridLogCheckpoint.info.guid, Is.EqualTo(logToken), "the cancelled wait disposed the running log checkpoint");

            hold.Release.Set();
            var (success, _) = await checkpoint.WaitAsync(Timeout).ConfigureAwait(false);
            Assert.That(success, Is.True, "cancelling another caller's wait must not end the checkpoint");
        }

        ValueTask<(bool success, Guid token)> TakeCheckpointAsync(CheckpointHelper helper) => helper switch
        {
            CheckpointHelper.Full => store.TakeFullCheckpointAsync(CheckpointType.FoldOver),
            CheckpointHelper.IndexOnly => store.TakeIndexCheckpointAsync(),
            _ => store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver),
        };

        /// <summary>Holds the first checkpoint before the phase that follows PREPARE until released; the driver keeps a callback for the store's lifetime.</summary>
        sealed class HoldAfterPrepare : IStateMachineCallback
        {
            int held;

            /// <summary>Set when the checkpoint is held.</summary>
            internal readonly ManualResetEventSlim Entered = new();

            /// <summary>Set by the test to let the checkpoint continue.</summary>
            internal readonly ManualResetEventSlim Release = new();

            /// <inheritdoc/>
            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase is not Phase.PREPARE and not Phase.REST && Interlocked.Exchange(ref held, 1) == 0)
                {
                    Entered.Set();
                    _ = Release.Wait(Timeout);
                }
            }
        }

        /// <summary>Fails the first checkpoint's PREPARE phase, once; the driver keeps a callback for the store's lifetime.</summary>
        sealed class FailFirstPhase : IStateMachineCallback
        {
            int failed;

            /// <inheritdoc/>
            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase == Phase.PREPARE && Interlocked.Exchange(ref failed, 1) == 0)
                    throw new InvalidOperationException(InjectedMessage);
            }
        }
    }
}