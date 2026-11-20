// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using NUnit.Framework;
using Tsavorite.core;

namespace Tsavorite.test.epoch
{
    /// <summary>
    /// The drain list: deferred actions that must run once the epoch they were registered against
    /// becomes safe to reclaim, and not one moment sooner.
    /// </summary>
    [TestFixture]
    public class DrainTests : EpochTestBase
    {
        [Test]
        public void ActionRunsImmediatelyWhenNobodyElseIsProtected()
        {
            var ran = 0;

            using (epoch.ProtectedScope())
            {
                epoch.BumpCurrentEpoch(() => Interlocked.Increment(ref ran));
                Assert.That(Volatile.Read(ref ran), Is.EqualTo(1), "with no other thread protected the action's epoch is immediately reclaimable");
            }
        }

        /// <summary>
        /// <see cref="LightEpoch.Suspend"/> drains on the way out when it is the last thread to leave,
        /// so an action registered while others were protected still runs without anyone calling
        /// <see cref="LightEpoch.ProtectAndDrain"/> afterwards.
        /// </summary>
        [Test]
        public void TheLastThreadToSuspendRunsPendingActions()
        {
            var drained = 0;
            using var reader = new ParkedReaderThread(epoch);

            using (epoch.ProtectedScope())
            {
                epoch.BumpCurrentEpoch(() => Interlocked.Increment(ref drained));
            }

            Assert.That(Volatile.Read(ref drained), Is.Zero, "the action ran while a reader was still protected");

            reader.LeaveAndJoin();

            Assert.That(Volatile.Read(ref drained), Is.EqualTo(1), "the last thread to suspend must drain the pending action itself");
        }

        [Test]
        public void EveryActionRunsExactlyOnceWhenTheDrainListFills()
        {
            var capacity = LightEpoch.TestHookDrainListCapacity;
            var counts = new int[capacity];

            using var reader = new ParkedReaderThread(epoch);

            using (epoch.ProtectedScope())
            {
                for (var i = 0; i < capacity; i++)
                {
                    var index = i;
                    epoch.BumpCurrentEpoch(() => Interlocked.Increment(ref counts[index]));
                }
            }

            Assert.That(counts, Is.All.Zero, "actions ran while a reader was still protected");

            reader.LeaveAndJoin();

            Assert.That(counts, Is.All.EqualTo(1), $"every registered action must run exactly once; got [{string.Join(",", counts)}]");
        }

        /// <summary>
        /// The drain list is finite. When it is full and nothing can be reclaimed, registering another
        /// action must block rather than drop it, and must complete once the blocker leaves.
        /// </summary>
        [Test]
        public void RegisteringBlocksWhileTheDrainListIsFullAndCompletesAfterwards()
        {
            var capacity = LightEpoch.TestHookDrainListCapacity;
            var counts = new int[capacity];
            var extraRan = 0;

            using var reader = new ParkedReaderThread(epoch);

            using (epoch.ProtectedScope())
            {
                for (var i = 0; i < capacity; i++)
                {
                    var index = i;
                    epoch.BumpCurrentEpoch(() => Interlocked.Increment(ref counts[index]));
                }

                using var registered = new ManualResetEventSlim();
                var latecomer = new Thread(() =>
                {
                    using (epoch.ProtectedScope())
                    {
                        epoch.BumpCurrentEpoch(() => Interlocked.Increment(ref extraRan));
                        registered.Set();
                    }
                })
                { IsBackground = true };
                latecomer.Start();

                Assert.That(registered.Wait(TimeSpan.FromMilliseconds(100)), Is.False, "registered an action into a full drain list while nothing was reclaimable");

                reader.LeaveAndJoin();

                registered.Wait();
                latecomer.Join();

                Assert.That(counts, Is.All.EqualTo(1), "the backlog did not drain exactly once each");
            }
        }

        [Test]
        public void ActionsRunInEpochOrder()
        {
            const int ActionCount = 8;
            var order = new ConcurrentQueue<int>();

            using var reader = new ParkedReaderThread(epoch);

            using (epoch.ProtectedScope())
            {
                for (var i = 0; i < ActionCount; i++)
                {
                    var index = i;
                    epoch.BumpCurrentEpoch(() => order.Enqueue(index));
                }
            }

            Assert.That(order, Is.Empty);

            reader.LeaveAndJoin();

            Assert.That(order.ToArray(), Is.EqualTo(Enumerable.Range(0, ActionCount).ToArray()), "actions registered against increasing epochs must drain in that order");
        }

        [Test]
        public void ManyThreadsRegisteringActionsAllRunExactlyOnce([Values] bool refresh)
        {
            const int ThreadCount = 8;
            const int PerThread = 200;

            var counts = new int[ThreadCount * PerThread];
            var threads = new Thread[ThreadCount];
            using var start = new ManualResetEventSlim();

            for (var t = 0; t < ThreadCount; t++)
            {
                var threadIndex = t;
                threads[t] = new Thread(() =>
                {
                    start.Wait();
                    for (var i = 0; i < PerThread; i++)
                    {
                        var index = (threadIndex * PerThread) + i;
                        using (epoch.ProtectedScope())
                        {
                            if (refresh)
                                epoch.BumpCurrentEpoch(() => Interlocked.Increment(ref counts[index]));
                            else
                                epoch.BumpCurrentEpochWithoutRefresh(() => Interlocked.Increment(ref counts[index]));
                        }
                    }
                })
                { IsBackground = true };
                threads[t].Start();
            }

            start.Set();
            JoinAll(threads);

            Assert.That(counts, Is.All.EqualTo(1), $"{counts.Count(c => c == 0)} actions never ran and {counts.Count(c => c > 1)} ran more than once");
        }

        /// <summary>
        /// <see cref="LightEpoch.BumpCurrentEpochWithoutRefresh"/> leaves this thread at the epoch it holds, so the action it queues
        /// waits for this thread as well; contrast <see cref="ActionRunsImmediatelyWhenNobodyElseIsProtected"/>.
        /// </summary>
        [Test]
        public void BumpWithoutRefreshKeepsThisThreadAtItsEpoch()
        {
            var ran = 0;

            using (epoch.ProtectedScope())
            {
                var announced = epoch.TestHookThisThreadAnnouncedEpoch();
                epoch.BumpCurrentEpochWithoutRefresh(() => Interlocked.Increment(ref ran));

                Assert.That(epoch.TestHookThisThreadAnnouncedEpoch(), Is.EqualTo(announced), "the bump refreshed this thread's epoch");
                Assert.That(Volatile.Read(ref ran), Is.Zero, "the action ran while this thread's epoch still held it back");
            }

            Assert.That(Volatile.Read(ref ran), Is.EqualTo(1), "the last thread to suspend must run the action");
        }

        /// <summary>
        /// When the drain list is full of actions that only this thread's epoch holds back, only a refresh would free a slot.
        /// <see cref="LightEpoch.BumpCurrentEpochWithoutRefresh"/> must not wait for one: it joins its action to a queued one, and
        /// every action still runs exactly once.
        /// </summary>
        [Test]
        public void BumpWithoutRefreshJoinsAQueuedActionWhenTheDrainListIsFull()
        {
            var counts = new int[LightEpoch.TestHookDrainListCapacity + 2];
            var ranWhileProtected = -1;

            var registrar = new Thread(() =>
            {
                using (epoch.ProtectedScope())
                {
                    for (var i = 0; i < counts.Length; i++)
                    {
                        var index = i;
                        epoch.BumpCurrentEpochWithoutRefresh(() => Interlocked.Increment(ref counts[index]));
                    }
                    ranWhileProtected = counts.Sum();
                }
            })
            { IsBackground = true };
            registrar.Start();

            Assert.That(registrar.Join(TimeSpan.FromSeconds(30)), Is.True, "registering into a drain list that only this thread's refresh could clear did not finish");
            Assert.That(ranWhileProtected, Is.Zero, "actions ran while the registering thread's epoch still held them back");
            Assert.That(counts, Is.All.EqualTo(1), $"every action must run exactly once; got [{string.Join(",", counts)}]");
        }

        /// <summary>
        /// An action that throws must not keep the actions joined to it from running.
        /// </summary>
        [Test]
        public void ActionsJoinedToAThrowingActionStillRun()
        {
            var capacity = LightEpoch.TestHookDrainListCapacity;
            var counts = new int[capacity + 2];
            var poison = new InvalidOperationException("poison");
            using var registered = new ManualResetEventSlim();
            using var drainerProtected = new ManualResetEventSlim();

            // The registrar's own epoch holds back every action it queues. The last one that fits in the drain list throws, and as the
            // newest it is the one the remaining two join.
            var registrar = new Thread(() =>
            {
                epoch.Resume();
                for (var i = 0; i < counts.Length; i++)
                {
                    var index = i;
                    Action action = () => Interlocked.Increment(ref counts[index]);
                    if (index == capacity - 1)
                        action = () => { _ = Interlocked.Increment(ref counts[index]); throw poison; };
                    epoch.BumpCurrentEpochWithoutRefresh(action);
                }
                registered.Set();

                // Suspend only once the test thread is protected, so that this is not the last thread to suspend, which would run the actions.
                drainerProtected.Wait();
                epoch.Suspend();
            })
            { IsBackground = true };
            registrar.Start();
            registered.Wait();

            epoch.Resume();
            try
            {
                drainerProtected.Set();
                registrar.Join();
                Assert.That(counts, Is.All.Zero, "actions ran while the registering thread was protected");

                // Refreshing makes every queued action safe to run, and runs them here.
                var thrown = Assert.Throws<InvalidOperationException>(epoch.ProtectAndDrain);
                Assert.That(thrown, Is.SameAs(poison));
                Assert.That(counts, Is.All.EqualTo(1), $"every action must run exactly once; got [{string.Join(",", counts)}]");
            }
            finally
            {
                epoch.Suspend();
            }
        }

        /// <summary>
        /// Threads that join actions concurrently, while a reader keeps the drain list full, must neither lose nor repeat any.
        /// </summary>
        [Test]
        public void ConcurrentJoinsWhileTheDrainListIsFullRunEveryActionOnce()
        {
            const int ThreadCount = 8;
            const int PerThread = 100;

            var counts = new int[ThreadCount * PerThread];
            var threads = new Thread[ThreadCount];
            using var start = new ManualResetEventSlim();

            using (var reader = new ParkedReaderThread(epoch))
            {
                for (var t = 0; t < ThreadCount; t++)
                {
                    var threadIndex = t;
                    threads[t] = new Thread(() =>
                    {
                        start.Wait();
                        for (var i = 0; i < PerThread; i++)
                        {
                            var index = (threadIndex * PerThread) + i;
                            using (epoch.ProtectedScope())
                                epoch.BumpCurrentEpochWithoutRefresh(() => Interlocked.Increment(ref counts[index]));
                        }
                    })
                    { IsBackground = true };
                    threads[t].Start();
                }

                start.Set();
                JoinAll(threads);

                Assert.That(counts, Is.All.Zero, "actions ran while a reader was still protected");
            }

            // The reader was the last thread to suspend, so it ran every action on its way out.
            Assert.That(counts, Is.All.EqualTo(1), $"{counts.Count(c => c == 0)} actions never ran and {counts.Count(c => c > 1)} ran more than once");
        }

        [Test]
        public void ActionDoesNotRunWhileAnotherThreadIsProtected()
        {
            using var protectedThreadEntered = new ManualResetEventSlim();
            using var releaseProtectedThread = new ManualResetEventSlim();

            var drained = 0;

            var reader = new Thread(() =>
            {
                epoch.Resume();
                protectedThreadEntered.Set();
                releaseProtectedThread.Wait();
                epoch.Suspend();
            })
            { IsBackground = true };
            reader.Start();
            protectedThreadEntered.Wait();

            epoch.Resume();
            epoch.BumpCurrentEpoch(() => Interlocked.Increment(ref drained));
            epoch.Suspend();

            Assert.That(Volatile.Read(ref drained), Is.Zero, "action drained while a thread was still protected");

            releaseProtectedThread.Set();
            reader.Join();

            Assert.That(Volatile.Read(ref drained), Is.EqualTo(1), "the last thread to suspend did not drain the action on its way out");
        }
    }
}