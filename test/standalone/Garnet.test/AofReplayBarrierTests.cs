// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test
{
    [TestFixture]
    public class AofReplayBarrierTests : TestBase
    {
        GarnetServer server;
        GarnetServerOptions options;
        AofProcessor processor;
        AofProcessor.AofReplayCoordinator coordinator;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
        }

        [TearDown]
        public void TearDown()
        {
            coordinator?.Dispose();
            processor?.Dispose();
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        void CreateCoordinator(bool allowDataLoss = false, CancellationToken cancellationToken = default)
        {
            options = TestUtils.GetGarnetServerOptions(
                checkpointDir: TestUtils.MethodTestDir,
                logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint,
                enableCluster: false,
                enableAOF: true,
                lowMemory: true,
                useAofNullDevice: allowDataLoss,
                sublogCount: 2);
            server = new GarnetServer(options);
            server.Start();
            processor = cancellationToken.CanBeCanceled
                ? new AofProcessor(server.Provider.StoreWrapper, clusterProvider: null, recordToAof: false, logger: null, replayCancellationToken: cancellationToken)
                : new AofProcessor(server.Provider.StoreWrapper);
            coordinator = new AofProcessor.AofReplayCoordinator(options, processor);
        }

        Task<Exception> ReplayAsync(int sublogIdx, Func<Task> operation)
        {
            return Task.Factory.StartNew(() =>
            {
                try
                {
                    coordinator.ProcessSynchronizedOperation(sublogIdx, 100, 2, -1, operation);
                    return null;
                }
                catch (Exception ex)
                {
                    return ex;
                }
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }

        void AssertReplayPosition(long expected)
        {
            var consistency = server.Provider.StoreWrapper.appendOnlyFile.readConsistencyManager;
            ClassicAssert.AreEqual(expected, consistency.GetPhysicalSublogMax(0));
            ClassicAssert.AreEqual(expected, consistency.GetPhysicalSublogMax(1));
        }

        [TestCase(false)]
        [TestCase(true)]
        public void TimeoutFailsReplayAndLateArrivalsRegardlessOfAllowDataLoss(bool allowDataLoss)
        {
            CreateCoordinator(allowDataLoss);
            options.ReplicaSyncTimeout = TimeSpan.FromMilliseconds(10);
            var executions = 0;
            Task Operation()
            {
                Interlocked.Increment(ref executions);
                return Task.CompletedTask;
            }

            var failure = Assert.Throws<TimeoutException>(() =>
                coordinator.ProcessSynchronizedOperation(0, 100, 2, -1, Operation));
            var lateFailure = Assert.Throws<TimeoutException>(() =>
                coordinator.ProcessSynchronizedOperation(1, 100, 2, -1, Operation));

            ClassicAssert.AreSame(failure, lateFailure);
            ClassicAssert.AreEqual(0, executions);
            AssertReplayPosition(0);
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task CancellationFailsInfiniteReplayWaitAndLateArrival(bool explicitInfiniteTimeout)
        {
            using var cts = new CancellationTokenSource();
            CreateCoordinator(cancellationToken: cts.Token);
            options.ReplicaSyncTimeout = explicitInfiniteTimeout ? Timeout.InfiniteTimeSpan : TimeSpan.Zero;
            var executions = 0;
            Task Operation()
            {
                Interlocked.Increment(ref executions);
                return Task.CompletedTask;
            }

            var participant = ReplayAsync(0, Operation);
            cts.CancelAfter(TimeSpan.FromMilliseconds(100));
            Exception failure;
            Exception lateFailure;
            try
            {
                failure = await participant.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                // Release the participant even if cancellation propagation regresses.
                lateFailure = await ReplayAsync(1, Operation).WaitAsync(TimeSpan.FromSeconds(5));
                await participant.WaitAsync(TimeSpan.FromSeconds(5));
            }

            ClassicAssert.IsInstanceOf<OperationCanceledException>(failure);
            ClassicAssert.AreSame(failure, lateFailure);
            ClassicAssert.AreEqual(cts.Token, ((OperationCanceledException)failure).CancellationToken);
            ClassicAssert.AreEqual(0, executions);
            AssertReplayPosition(0);
        }

        [Test]
        public async Task CancellationReleasesFollowerWaitingForLeaderOperation()
        {
            using var cts = new CancellationTokenSource();
            CreateCoordinator(cancellationToken: cts.Token);
            options.ReplicaSyncTimeout = TimeSpan.Zero;
            using var operationStarted = new ManualResetEventSlim();
            using var finishOperation = new ManualResetEventSlim();
            Task Operation()
            {
                operationStarted.Set();
                if (!finishOperation.Wait(TimeSpan.FromSeconds(10)))
                    throw new TimeoutException("Test did not release the operation.");
                return Task.CompletedTask;
            }

            var participants = new[] { ReplayAsync(0, Operation), ReplayAsync(1, Operation) };
            Exception failure;
            Exception[] results;
            try
            {
                ClassicAssert.IsTrue(operationStarted.Wait(TimeSpan.FromSeconds(5)));
                await cts.CancelAsync();
                var follower = await Task.WhenAny(participants).WaitAsync(TimeSpan.FromSeconds(5));
                failure = await follower;
                ClassicAssert.IsInstanceOf<OperationCanceledException>(failure);
            }
            finally
            {
                finishOperation.Set();
                results = await Task.WhenAll(participants).WaitAsync(TimeSpan.FromSeconds(5));
            }

            foreach (var result in results)
                ClassicAssert.AreSame(failure, result);
            AssertReplayPosition(0);
        }

        [Test]
        public unsafe void ReleaseBarrierTimeoutReleasesTransactionLocksAndVersion()
        {
            CreateCoordinator();
            options.ReplicaSyncTimeout = TimeSpan.FromSeconds(1);
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            ClassicAssert.IsTrue(db.StringSet("transaction-key", "value"));

            var txnManager = coordinator.GetReplayContext(0).respServerSession.txnManager;
            var otherTxnManager = coordinator.GetReplayContext(1).respServerSession.txnManager;
            var group = new TransactionGroup(0, 2, 100);
            ReadOnlySpan<byte> key = "transaction-key"u8;
            var record = new byte[AofShardedHeader.TotalSize + sizeof(int) + key.Length];
            fixed (byte* recordPtr = record)
            {
                *(AofShardedHeader*)recordPtr = new AofShardedHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.ShardedHeader,
                        opType = AofEntryType.UnifiedStoreDelete,
                        storeVersion = server.Provider.StoreWrapper.store.CurrentVersion,
                    },
                    sequenceNumber = 150,
                };
                *(int*)(recordPtr + AofShardedHeader.TotalSize) = key.Length;
                key.CopyTo(new Span<byte>(recordPtr + AofShardedHeader.TotalSize + sizeof(int), key.Length));
                group.Operations.Add(new ReplayOperation(record));

                var commit = new AofShardedLogTransactionHeader
                {
                    shardedHeader = new AofShardedHeader
                    {
                        basicHeader = new AofHeader
                        {
                            HeaderType = AofHeaderType.ShardedLogTransactionHeader,
                            opType = AofEntryType.TxnCommit,
                            sessionID = -1,
                        },
                        sequenceNumber = 200,
                    },
                    participantCount = 2,
                };
                var commitPtr = (byte*)&commit;

                // The peer joins the acquire barrier but never reaches the release barrier.
                var peer = ReplayAsync(1, null);
                try
                {
                    var failure = Assert.Throws<TimeoutException>(() =>
                        coordinator.ProcessTransactionGroup(0, commitPtr, true, group));
                    ClassicAssert.IsNull(peer.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult());
                    ClassicAssert.AreEqual(TxnState.None, txnManager.state);

                    var lateFailure = Assert.Throws<TimeoutException>(() =>
                        coordinator.ProcessSynchronizedOperation(1, 200, 2, -1, null));
                    ClassicAssert.AreSame(failure, lateFailure);
                    var consistency = server.Provider.StoreWrapper.appendOnlyFile.readConsistencyManager;
                    ClassicAssert.AreEqual(150, consistency.GetPhysicalSublogMax(0));
                    ClassicAssert.AreEqual(100, consistency.GetPhysicalSublogMax(1));

                    otherTxnManager.SaveKeyEntryToLock(
                        PinnedSpanByte.FromLengthPrefixedPinnedPointer(recordPtr + AofShardedHeader.TotalSize), LockType.Exclusive);
                    var acquired = otherTxnManager.Run(internal_txn: true, fail_fast_on_lock: true, lock_timeout: TimeSpan.FromSeconds(1));
                    try
                    {
                        ClassicAssert.IsTrue(acquired, "The failed replay transaction retained its key lock.");
                    }
                    finally
                    {
                        if (acquired)
                            otherTxnManager.Commit(true);
                    }
                }
                finally
                {
                    if (txnManager.state == TxnState.Running)
                        txnManager.Commit(true);
                    peer.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
                    group.Discard();
                }
            }

            ClassicAssert.IsFalse(db.KeyExists("transaction-key"), "Cleanup does not roll back applied operations.");
            using var checkpointCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            ClassicAssert.AreEqual(CheckpointStatus.Success,
                server.Provider.StoreWrapper.TakeCheckpointAsync(background: false, token: checkpointCts.Token)
                    .WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult(),
                "The failed replay transaction retained its active transaction version.");
        }

        [Test]
        public async Task OperationFailureFailsFollowersWithoutAdvancingReplay()
        {
            CreateCoordinator();
            options.ReplicaSyncTimeout = TimeSpan.FromSeconds(5);
            var failure = new InvalidOperationException("Operation failed.");
            var executions = 0;
            Task Operation()
            {
                Interlocked.Increment(ref executions);
                throw failure;
            }

            var results = await Task.WhenAll(ReplayAsync(0, Operation), ReplayAsync(1, Operation))
                .WaitAsync(TimeSpan.FromSeconds(10));

            foreach (var result in results)
                ClassicAssert.AreSame(failure, result);
            ClassicAssert.AreEqual(1, executions);
            AssertReplayPosition(0);
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task FollowerTimeoutPreventsLeaderFromCompletingReplay(bool failOperation)
        {
            CreateCoordinator();
            options.ReplicaSyncTimeout = TimeSpan.FromSeconds(1);
            using var operationStarted = new ManualResetEventSlim();
            using var finishOperation = new ManualResetEventSlim();
            var executions = 0;
            Task Operation()
            {
                Interlocked.Increment(ref executions);
                operationStarted.Set();
                if (!finishOperation.Wait(TimeSpan.FromSeconds(5)))
                    throw new TimeoutException("Test did not release the operation.");
                return failOperation
                    ? Task.FromException(new InvalidOperationException("Operation failed after the follower timed out."))
                    : Task.CompletedTask;
            }

            var participants = new[] { ReplayAsync(0, Operation), ReplayAsync(1, Operation) };
            Exception failure;
            Exception[] results;
            try
            {
                ClassicAssert.IsTrue(operationStarted.Wait(TimeSpan.FromSeconds(5)));
                var follower = await Task.WhenAny(participants).WaitAsync(TimeSpan.FromSeconds(5));
                failure = await follower;
                ClassicAssert.IsInstanceOf<TimeoutException>(failure);
            }
            finally
            {
                finishOperation.Set();
                results = await Task.WhenAll(participants).WaitAsync(TimeSpan.FromSeconds(10));
            }

            foreach (var result in results)
                ClassicAssert.AreSame(failure, result);
            ClassicAssert.AreEqual(1, executions);
            AssertReplayPosition(0);
        }

        [Test]
        public async Task ResetAllowsReplayAfterAllFailedParticipantsHaveStopped()
        {
            CreateCoordinator();
            options.ReplicaSyncTimeout = TimeSpan.FromMilliseconds(10);
            Assert.Throws<TimeoutException>(() =>
                coordinator.ProcessSynchronizedOperation(0, 100, 2, -1, null));
            Assert.Throws<TimeoutException>(() =>
                coordinator.ProcessSynchronizedOperation(1, 100, 2, -1, null));

            coordinator.Dispose();
            processor.Dispose();
            processor = new AofProcessor(server.Provider.StoreWrapper);
            coordinator = new AofProcessor.AofReplayCoordinator(options, processor);
            options.ReplicaSyncTimeout = TimeSpan.FromSeconds(5);
            var results = await Task.WhenAll(ReplayAsync(0, null), ReplayAsync(1, null))
                .WaitAsync(TimeSpan.FromSeconds(10));

            foreach (var result in results)
                ClassicAssert.IsNull(result);
            AssertReplayPosition(100);
        }

        [Test]
        public async Task SuccessfulOperationExecutesOnceAndAdvancesAllParticipants()
        {
            CreateCoordinator();
            options.ReplicaSyncTimeout = TimeSpan.FromSeconds(5);
            var executions = 0;
            Task Operation()
            {
                Interlocked.Increment(ref executions);
                return Task.CompletedTask;
            }

            var results = await Task.WhenAll(ReplayAsync(0, Operation), ReplayAsync(1, Operation))
                .WaitAsync(TimeSpan.FromSeconds(10));

            foreach (var result in results)
                ClassicAssert.IsNull(result);
            ClassicAssert.AreEqual(1, executions);
            AssertReplayPosition(100);
        }
    }
}