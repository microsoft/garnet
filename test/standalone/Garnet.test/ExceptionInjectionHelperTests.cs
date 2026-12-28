// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading.Tasks;
using Garnet.common;
using NUnit.Framework;

namespace Garnet.test
{
    /// <summary>
    /// Parking semantics of <see cref="ExceptionInjectionHelper.ResetAndWaitAsync"/>: <see cref="ExceptionInjectionHelper.EnableException"/>
    /// releases a parked caller and re-arms the point, while <see cref="ExceptionInjectionHelper.ReleaseWaiters"/> releases it and
    /// lets later arrivals pass through.
    /// </summary>
    [TestFixture]
    public class ExceptionInjectionHelperTests
    {
        // Only reached by cluster migration, so no server in this process parks on it.
        const ExceptionInjectionType Point = ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting;
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

        [SetUp]
        public void Setup() => TestUtils.IgnoreIfExceptionInjectionDisabled();

        [TearDown]
        public void TearDown() => ExceptionInjectionHelper.ReleaseWaiters(Point);

        [Test]
        public async Task ReleaseWaitersLetsLaterArrivalsPassThrough()
        {
            ExceptionInjectionHelper.EnableException(Point);
            var first = ExceptionInjectionHelper.ResetAndWaitAsync(Point);
            Assert.That(first.IsCompleted, Is.False);
            Assert.That(ExceptionInjectionHelper.IsEnabled(Point), Is.False, "Arrival clears the condition");

            ExceptionInjectionHelper.ReleaseWaiters(Point);
            await first.WaitAsync(Timeout);
            Assert.That(ExceptionInjectionHelper.IsEnabled(Point), Is.False);
            Assert.That(ExceptionInjectionHelper.ResetAndWaitAsync(Point).IsCompleted, Is.True);
        }

        [Test]
        public async Task EnableReleasesAndPausesTheNextArrival()
        {
            ExceptionInjectionHelper.EnableException(Point);
            var first = ExceptionInjectionHelper.ResetAndWaitAsync(Point);
            Assert.That(first.IsCompleted, Is.False);

            ExceptionInjectionHelper.EnableException(Point);
            await first.WaitAsync(Timeout);
            Assert.That(ExceptionInjectionHelper.IsEnabled(Point), Is.True);

            var second = ExceptionInjectionHelper.ResetAndWaitAsync(Point);
            Assert.That(second.IsCompleted, Is.False);
            ExceptionInjectionHelper.ReleaseWaiters(Point);
            await second.WaitAsync(Timeout);
        }

        [Test]
        public void ReleaseWaitersBeforeArrivalDisarms()
        {
            ExceptionInjectionHelper.EnableException(Point);
            ExceptionInjectionHelper.ReleaseWaiters(Point);
            Assert.That(ExceptionInjectionHelper.ResetAndWaitAsync(Point).IsCompleted, Is.True);
        }
    }
}