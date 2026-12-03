// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;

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

        [Test]
        public async Task FollowerTimeoutPreventsLeaderFromCompletingReplay()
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
                return Task.CompletedTask;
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