// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using Garnet.common;
using NUnit.Framework;
using NUnit.Framework.Legacy;

namespace Garnet.test
{
    [TestFixture]
    public class LeaderBarrierTests : TestBase
    {
        [TestCase(true, true)]
        [TestCase(true, false)]
        [TestCase(false, true)]
        [TestCase(false, false)]
        public void ZeroOrDefaultTimeoutWaitsUntilCanceled(bool isLeader, bool explicitZero)
        {
            var barrier = new LeaderBarrier(2);
            if (!isLeader)
            {
                ClassicAssert.IsFalse(barrier.TrySignalOrWait(out var leaderException, TimeSpan.FromMilliseconds(1)));
                ClassicAssert.IsInstanceOf<TimeoutException>(leaderException);
            }

            using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            Exception exception;
            var result = explicitZero
                ? barrier.TrySignalOrWait(out exception, TimeSpan.Zero, cancellation.Token)
                : barrier.TrySignalOrWait(out exception, cancellationToken: cancellation.Token);
            ClassicAssert.IsFalse(result);
            ClassicAssert.IsInstanceOf<OperationCanceledException>(exception);
        }

        [TestCase(true)]
        [TestCase(false)]
        public void FiniteTimeoutReportsTimeoutException(bool isLeader)
        {
            var barrier = new LeaderBarrier(2);
            if (!isLeader)
            {
                ClassicAssert.IsFalse(barrier.TrySignalOrWait(out var leaderException, TimeSpan.FromMilliseconds(1)));
                ClassicAssert.IsInstanceOf<TimeoutException>(leaderException);
            }

            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            ClassicAssert.IsFalse(barrier.TrySignalOrWait(out var exception, TimeSpan.FromMilliseconds(10), cancellation.Token));
            ClassicAssert.IsInstanceOf<TimeoutException>(exception);
        }
    }
}