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

        /// <summary>
        /// Many threads queueing actions concurrently, with or without refreshing their epoch, must have every action run exactly once.
        /// </summary>
        /// <param name="refresh">Queue with <see cref="LightEpoch.BumpCurrentEpoch(Action)"/>, which refreshes the thread's epoch, rather than
        /// with <see cref="LightEpoch.BumpCurrentEpochWithoutRefresh"/>.</param>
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
        /// <see cref="LightEpoch.BumpCurrentEpochWithoutRefresh"/> must run no queued action, not even one already safe to run. An action
        /// can suspend the thread that runs it, as the object allocator's page flush does, and that ends the caller's protection just as a
        /// refresh would. The call could run such an action in two ways, and this test covers both: by draining, and by reusing the slot of
        /// an action that is already safe.
        /// </summary>
        /// <remarks>
        /// To keep a safe action queued, a drainer thread runs a blocking action from slot 0 and waits inside it; the drainer has already
        /// computed that the action in slot 1 is safe, but has not run it yet. The first call finds slot 0 empty, because a drain empties a
        /// slot before running its action, and fills it. The second call then finds slot 0 full, so it would reach slot 1 if it reused safe
        /// slots.
        /// </remarks>
        [Test]
        public void BumpWithoutRefreshRunsNoQueuedAction()
        {
            var suspenderRuns = 0;
            var suspenderThreadId = 0;
            var queuedRuns = new int[2];
            using var blockerEntered = new ManualResetEventSlim();
            using var releaseBlocker = new ManualResetEventSlim();

            // Resume drains: the drainer runs the blocker from slot 0 and stays in that drain until the blocker is released.
            var drainer = new Thread(() =>
            {
                epoch.Resume();
                epoch.Suspend();
            })
            { IsBackground = true };
            var drainerStarted = false;

            var reader = new ParkedReaderThread(epoch);
            var thisThreadProtected = false;
            try
            {
                // The reader holds both actions back. The blocker, in slot 0, blocks whichever thread drains it. The suspender, in slot 1,
                // suspends and resumes the thread that runs it, as the object allocator's page flush does.
                using (epoch.ProtectedScope())
                {
                    epoch.BumpCurrentEpoch(() =>
                    {
                        blockerEntered.Set();
                        releaseBlocker.Wait();
                    });
                    epoch.BumpCurrentEpoch(() =>
                    {
                        _ = Interlocked.Increment(ref suspenderRuns);
                        Volatile.Write(ref suspenderThreadId, Environment.CurrentManagedThreadId);
                        epoch.SuspendResume();
                    });
                }

                // This thread announces an epoch later than both actions' epochs, and stays protected, so the reader's exit drains nothing.
                epoch.Resume();
                thisThreadProtected = true;
                reader.LeaveAndJoin();

                drainerStarted = true;
                drainer.Start();
                Assert.That(blockerEntered.Wait(TimeSpan.FromSeconds(30)), Is.True, "setup: the drainer did not reach the blocker");

                var announced = epoch.TestHookThisThreadAnnouncedEpoch();
                for (var i = 0; i < queuedRuns.Length; i++)
                {
                    var index = i;
                    epoch.BumpCurrentEpochWithoutRefresh(() => Interlocked.Increment(ref queuedRuns[index]));
                }

                Assert.Multiple(() =>
                {
                    Assert.That(Volatile.Read(ref suspenderRuns), Is.Zero, "a call ran the already-safe action on this thread");
                    Assert.That(epoch.TestHookThisThreadAnnouncedEpoch(), Is.EqualTo(announced), "a call changed this thread's announced epoch");
                    Assert.That(queuedRuns, Is.All.Zero, "an action ran while this thread's epoch still held it back");
                });
            }
            finally
            {
                // Released in this order so that no thread is left waiting on another, even when an assertion above failed.
                releaseBlocker.Set();
                if (drainerStarted)
                    drainer.Join();
                reader.Dispose();
                if (thisThreadProtected)
                    epoch.Suspend();
            }

            Assert.Multiple(() =>
            {
                Assert.That(suspenderRuns, Is.EqualTo(1), "the already-safe action must still run, once");
                Assert.That(suspenderThreadId, Is.Not.EqualTo(Environment.CurrentManagedThreadId), "the already-safe action ran on this thread");
                Assert.That(queuedRuns, Is.All.EqualTo(1), $"every queued action must run exactly once; got [{string.Join(",", queuedRuns)}]");
            });
        }

        /// <summary>
        /// When the drain list is full of actions that only this thread's epoch holds back, only a refresh would free a slot.
        /// <see cref="LightEpoch.BumpCurrentEpochWithoutRefresh"/> must not wait for one: it joins its action to a queued one, and
        /// every action still runs exactly once. Each call joins the newest slot, so the actions that joined it must run after the
        /// action it held, in the order they joined; ten joins are more than the slot's first array of joined actions holds.
        /// </summary>
        [Test]
        public void BumpWithoutRefreshJoinsAQueuedActionWhenTheDrainListIsFull()
        {
            var counts = new int[LightEpoch.TestHookDrainListCapacity + 10];
            var runOrder = new int[counts.Length];
            var runs = 0;
            var ranWhileProtected = -1;

            // The registrar's own epoch holds back every action it queues, so once the drain list is full, each further action must join a
            // queued one. Each action records the order in which it ran.
            var registrar = new Thread(() =>
            {
                using (epoch.ProtectedScope())
                {
                    for (var i = 0; i < counts.Length; i++)
                    {
                        var index = i;
                        epoch.BumpCurrentEpochWithoutRefresh(() =>
                        {
                            _ = Interlocked.Increment(ref counts[index]);
                            var run = Interlocked.Increment(ref runs) - 1;
                            if (run < runOrder.Length)
                                runOrder[run] = index;
                        });
                    }
                    ranWhileProtected = counts.Sum();
                }
            })
            { IsBackground = true };
            registrar.Start();

            Assert.That(registrar.Join(TimeSpan.FromSeconds(30)), Is.True, "registering into a drain list that only this thread's refresh could clear did not finish");
            Assert.That(ranWhileProtected, Is.Zero, "actions ran while the registering thread's epoch still held them back");
            Assert.That(counts, Is.All.EqualTo(1), $"every action must run exactly once; got [{string.Join(",", counts)}]");

            // The registrar was the last thread to suspend, so it drained the slots in order, the newest one holding the joined actions.
            Assert.That(runOrder, Is.EqualTo(Enumerable.Range(0, counts.Length)), "joined actions must run after the action they joined, in the order they joined");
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
                // The parked reader's epoch holds back every action, so the drain list fills and the threads join actions concurrently.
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