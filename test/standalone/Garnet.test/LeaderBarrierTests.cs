// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using NUnit.Framework;
using NUnit.Framework.Legacy;

namespace Garnet.test
{
    [TestFixture]
    public class LeaderBarrierTests : TestBase
    {
        static Task<(bool IsLeader, Exception Exception)> JoinAsync(LeaderBarrier barrier, CancellationToken cancellationToken)
        {
            return Task.Factory.StartNew(() =>
            {
                var isLeader = barrier.TrySignalOrWait(out var exception, cancellationToken: cancellationToken);
                return (isLeader, exception);
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }

        [TestCase(true)]
        [TestCase(false)]
        public async Task ZeroOrDefaultTimeoutWaitsUntilCanceled(bool explicitZero)
        {
            var barrier = new LeaderBarrier(3);
            using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var peer = JoinAsync(barrier, watchdog.Token);
            using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            Exception exception;
            var isLeader = explicitZero
                ? barrier.TrySignalOrWait(out exception, TimeSpan.Zero, cancellation.Token)
                : barrier.TrySignalOrWait(out exception, cancellationToken: cancellation.Token);

            var peerResult = await peer.WaitAsync(TimeSpan.FromSeconds(10));
            ClassicAssert.IsInstanceOf<OperationCanceledException>(exception);
            ClassicAssert.AreSame(exception, peerResult.Exception);
            ClassicAssert.AreNotEqual(isLeader, peerResult.IsLeader);
        }

        [Test]
        public void LeaderTimeoutPreservesLeaderIdentity()
        {
            var barrier = new LeaderBarrier(2);
            ClassicAssert.IsTrue(barrier.TrySignalOrWait(out var exception, TimeSpan.FromMilliseconds(10)));
            ClassicAssert.IsInstanceOf<TimeoutException>(exception);
            ClassicAssert.IsTrue(barrier.HasFailed());
            ClassicAssert.AreSame(exception, barrier.GetException());
        }

        [Test]
        public async Task TimeoutReleasesWaitersAndFailsLateArrivals()
        {
            var barrier = new LeaderBarrier(4);
            using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var peers = new[] { JoinAsync(barrier, watchdog.Token), JoinAsync(barrier, watchdog.Token) };
            var isLeader = barrier.TrySignalOrWait(out var exception, TimeSpan.FromMilliseconds(100), watchdog.Token);

            var results = await Task.WhenAll(peers).WaitAsync(TimeSpan.FromSeconds(10));
            ClassicAssert.IsInstanceOf<TimeoutException>(exception);
            foreach (var result in results)
                ClassicAssert.AreSame(exception, result.Exception);

            barrier.Release();
            var lateIsLeader = barrier.TrySignalOrWait(out var lateException, cancellationToken: watchdog.Token);
            ClassicAssert.AreSame(exception, lateException);
            ClassicAssert.AreEqual(1, results.Count(result => result.IsLeader) + (isLeader ? 1 : 0) + (lateIsLeader ? 1 : 0));
        }

        [Test]
        public async Task FollowerTimeoutFailsBarrierWhileLeaderIsExecuting()
        {
            var barrier = new LeaderBarrier(3);
            using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var participants = Enumerable.Range(0, 3).Select(_ => Task.Factory.StartNew(() =>
            {
                var isLeader = barrier.TrySignalOrWait(out var exception, TimeSpan.FromSeconds(1), watchdog.Token);
                return (IsLeader: isLeader, Exception: exception);
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();

            var results = await Task.WhenAll(participants).WaitAsync(TimeSpan.FromSeconds(10));
            ClassicAssert.AreEqual(1, results.Count(result => result.IsLeader));
            ClassicAssert.IsNull(results.Single(result => result.IsLeader).Exception);
            foreach (var follower in results.Where(result => !result.IsLeader))
                ClassicAssert.IsInstanceOf<TimeoutException>(follower.Exception);

            ClassicAssert.IsTrue(barrier.HasFailed());
            ClassicAssert.IsInstanceOf<TimeoutException>(barrier.GetException());
            barrier.Release();
            ClassicAssert.IsTrue(barrier.HasFailed());
            ClassicAssert.IsInstanceOf<TimeoutException>(barrier.GetException());
        }

        [Test]
        public async Task ExplicitFailureReleasesWaitersAndPreservesFirstFailure()
        {
            var barrier = new LeaderBarrier(3);
            using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var peers = new[] { JoinAsync(barrier, watchdog.Token), JoinAsync(barrier, watchdog.Token) };
            var failure = new InvalidOperationException("Operation failed.");
            barrier.Release(failure);
            barrier.Release(new TimeoutException());

            var results = await Task.WhenAll(peers).WaitAsync(TimeSpan.FromSeconds(10));
            foreach (var result in results)
                ClassicAssert.AreSame(failure, result.Exception);
            ClassicAssert.AreEqual(1, results.Count(result => result.IsLeader));
        }

        [TestCase(1)]
        [TestCase(2)]
        [TestCase(4)]
        public async Task SuccessfulCoordinationReleasesFollowers(int participantCount)
        {
            var barrier = new LeaderBarrier(participantCount);
            using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var participants = Enumerable.Range(0, participantCount).Select(_ => Task.Factory.StartNew(() =>
            {
                var isLeader = barrier.TrySignalOrWait(out var exception, cancellationToken: watchdog.Token);
                if (isLeader && exception == null)
                    barrier.Release();
                return (IsLeader: isLeader, Exception: exception);
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();

            var results = await Task.WhenAll(participants).WaitAsync(TimeSpan.FromSeconds(10));
            ClassicAssert.AreEqual(1, results.Count(result => result.IsLeader));
            foreach (var result in results)
                ClassicAssert.IsNull(result.Exception);

            barrier.Release(new TimeoutException());
            ClassicAssert.IsFalse(barrier.HasFailed());
        }

        [Test]
        public void SuccessfulCoordinationDoesNotAllocateAfterConstruction()
        {
            var warmup = new LeaderBarrier(1);
            _ = warmup.TrySignalOrWait(out _);
            warmup.Release();
            var barriers = Enumerable.Range(0, 128).Select(_ => new LeaderBarrier(1)).ToArray();

            var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
            foreach (var barrier in barriers)
            {
                _ = barrier.TrySignalOrWait(out _);
                barrier.Release();
            }
            var allocatedBytes = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;

            ClassicAssert.AreEqual(0, allocatedBytes);
        }
    }
}