// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;

namespace Tsavorite.test
{
    /// <summary>
    /// <see cref="TsavoriteLog.Reset"/> discards the log while commit work issued before it can still be in progress: a page flush the device has
    /// not completed, a flush completion that is recording its outcome, or a flushed commit that the commit worker has not processed. None of that
    /// work may be applied to the reset log, and none of the discarded log's commit state may affect the reset log's commits.
    /// </summary>
    [TestFixture]
    internal class LogResetInFlightCommitTests : TsavoriteLogTestBase
    {
        /// <summary>How long any wait in the test may take before the test gives up: for a write to reach the device, for held work to be released,
        /// or for a Reset to finish.</summary>
        private static readonly TimeSpan IoTimeout = TimeSpan.FromSeconds(30);

        /// <summary>How long a stale commit is given to reach the reset log; without a guard it arrives within milliseconds.</summary>
        private static readonly TimeSpan StaleCommitWindow = TimeSpan.FromSeconds(1);

        /// <summary>How long a Reset is given to finish while work that it may wait for is held.</summary>
        private static readonly TimeSpan ResetGrace = TimeSpan.FromMilliseconds(200);

        /// <summary>How long a commit of the reset log is given to complete.</summary>
        private static readonly TimeSpan CommitTimeout = TimeSpan.FromSeconds(5);

        [SetUp]
        public void Setup() => BaseSetup();

        [TearDown]
        public void TearDown() => BaseTearDown();

        /// <summary>Settings for a fast-commit log with 4 KiB pages and 16 KiB of memory, which does not recover when it is created.</summary>
        /// <param name="logDevice">The log's device.</param>
        /// <param name="commitManager">The log's commit manager.</param>
        private static TsavoriteLogSettings Settings(IDevice logDevice, ILogCommitManager commitManager) => new()
        {
            LogDevice = logDevice,
            LogCommitManager = commitManager,
            FastCommitMode = true,
            TryRecoverLatest = false,
            PageSizeBits = 12,
            MemorySizeBits = 14,
            SegmentSizeBits = 22
        };

        /// <summary>Appends <paramref name="count"/> copies of the test entry to the log.</summary>
        /// <param name="count">The number of entries to append.</param>
        private void EnqueueEntries(int count)
        {
            for (var i = 0; i < count; i++)
                _ = log.Enqueue(entry);
        }

        /// <summary>Waits until <paramref name="condition"/> holds, or throws a <see cref="TimeoutException"/> after <paramref name="timeout"/>.</summary>
        /// <param name="condition">The condition to wait for.</param>
        /// <param name="timeout">How long to wait.</param>
        /// <param name="failure">The exception's message if the condition does not hold in time.</param>
        private static void WaitUntil(Func<bool> condition, TimeSpan timeout, string failure)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline)
                    throw new TimeoutException(failure);
                Thread.Sleep(1);
            }
        }

        /// <summary>Gives a stale commit up to <see cref="StaleCommitWindow"/> to move CommittedUntilAddress past BeginAddress.</summary>
        private void WaitForAStaleCommit()
        {
            var deadline = DateTime.UtcNow + StaleCommitWindow;
            while (log.CommittedUntilAddress == log.BeginAddress && DateTime.UtcNow < deadline)
                Thread.Sleep(1);
        }

        /// <summary>
        /// Commits entries to a log over a gated device with the commit's page flush held, then resets the log and lets the flush complete.
        /// </summary>
        /// <param name="gated">The log's device, which holds the flush.</param>
        /// <returns>The discarded log's tail, taken while its flush was held.</returns>
        private async Task<long> ResetWithAFlushInFlightAsync(GatedCompletionDevice gated)
        {
            EnqueueEntries(10);
            gated.Gate = true;
            log.Commit(spinWait: false);
            gated.WaitForPending(1, IoTimeout);
            var staleTail = log.TailAddress;
            gated.Gate = false;

            // A Reset that waits for the held flush can finish only after the release below
            var reset = Task.Run(log.Reset);
            _ = reset.Wait(ResetGrace);
            var captured = gated.PendingCount;
            for (var i = 0; i < captured; i++)
                gated.Release(i);
            await reset.WaitAsync(IoTimeout).ConfigureAwait(false);
            for (var i = 0; i < captured; i++)
                gated.WaitForCompletion(i, IoTimeout);
            return staleTail;
        }

        /// <summary>
        /// Resets the log while the commit worker is held, then releases the worker: a Reset that waits for the worker's current item finishes
        /// only after the release.
        /// </summary>
        /// <param name="blocking">The log's commit manager, which holds the commit worker.</param>
        private async Task ResetWhileTheCommitWorkerIsHeldAsync(BlockingCommitManager blocking)
        {
            var reset = Task.Run(log.Reset);
            try
            {
                _ = reset.Wait(ResetGrace);
            }
            finally
            {
                blocking.Unblock();
            }
            await reset.WaitAsync(IoTimeout).ConfigureAwait(false);
        }

        /// <summary>Recovers the reset log, as a replica's disk-based attach does after it resets the AOF.</summary>
        /// <returns>The exception that the recovery threw, or null if it succeeded.</returns>
        private async Task<Exception> RecoverAfterResetAsync()
        {
            try
            {
                // As a replica's disk-based attach does after resetting the AOF (DatabaseManagerBase.RecoverDatabaseAOFAsync)
                await log.RecoverAsync(-1, clearAboveTail: false).ConfigureAwait(false);
                return null;
            }
            catch (Exception ex)
            {
                return ex;
            }
        }

        /// <summary>
        /// A commit's page flush, held at the device, completes after the Reset. It must not move the reset log's FlushedUntilAddress or
        /// CommittedUntilAddress, and the recovery that follows a replica's Reset must succeed.
        /// </summary>
        [Test]
        [Category("TsavoriteLog")]
        public async Task ResetDiscardsACommitWhoseFlushCompletesAfterTheReset()
        {
            var gated = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "reset-inflight-flush.log"), deleteOnClose: true));
            device = gated;
            log = new TsavoriteLog(Settings(gated, manager));

            var staleTail = await ResetWithAFlushInFlightAsync(gated).ConfigureAwait(false);

            WaitForAStaleCommit();
            var begin = log.BeginAddress;
            var flushedUntil = log.FlushedUntilAddress;
            var committedUntil = log.CommittedUntilAddress;
            var failure = await RecoverAfterResetAsync().ConfigureAwait(false);

            Assert.Multiple(() =>
            {
                Assert.That(flushedUntil, Is.EqualTo(begin), $"The discarded log's flush through {staleTail} advanced the reset log's FlushedUntilAddress");
                Assert.That(committedUntil, Is.EqualTo(begin), $"The commit through {staleTail}, issued before Reset, was applied to the reset log");
                Assert.That(failure, Is.Null, "RecoverAsync after Reset failed");
            });
        }

        /// <summary>
        /// A commit whose flush completed before the Reset waits in the commit worker's queue behind an item that the test holds. The worker
        /// must not apply it to the reset log, and the recovery that follows must succeed.
        /// </summary>
        [Test]
        [Category("TsavoriteLog")]
        public async Task ResetDiscardsAFlushedCommitTheCommitWorkerHasNotProcessed()
        {
            var blocking = new BlockingCommitManager(manager);
            device = Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "reset-queued-commit.log"), deleteOnClose: true);
            log = new TsavoriteLog(Settings(device, blocking));

            // Hold the commit worker inside the first commit's metadata write
            blocking.BlockNextCommit();
            EnqueueEntries(5);
            log.Commit(spinWait: false);
            blocking.WaitUntilBlocked(IoTimeout);

            // The second commit's flush completes, and its commit waits in the queue behind the held worker
            EnqueueEntries(5);
            log.Commit(spinWait: false);
            var staleTail = log.TailAddress;
            WaitUntil(() => log.FlushedUntilAddress >= staleTail, IoTimeout, "The second commit's flush did not complete");

            await ResetWhileTheCommitWorkerIsHeldAsync(blocking).ConfigureAwait(false);

            WaitForAStaleCommit();
            var begin = log.BeginAddress;
            var committedUntil = log.CommittedUntilAddress;
            var failure = await RecoverAfterResetAsync().ConfigureAwait(false);

            Assert.Multiple(() =>
            {
                Assert.That(committedUntil, Is.EqualTo(begin), $"The commit through {staleTail}, flushed before Reset, was applied to the reset log");
                Assert.That(failure, Is.Null, "RecoverAsync after Reset failed");
            });
        }

        /// <summary>
        /// Re-commits of the log's commit records, as a replica's AOF replay makes them, wait for the commit worker at the Reset. The worker
        /// must not apply them to the reset log, and the recovery that follows must succeed.
        /// </summary>
        [Test]
        [Category("TsavoriteLog")]
        public async Task ResetDiscardsAReplayedCommitRecordTheCommitWorkerHasNotProcessed()
        {
            // A replica that replays its local AOF at startup re-commits each commit record it reaches with UnsafeCommitMetadataOnly, which
            // only queues the commit for the commit worker. The replica's disk-based attach then resets the AOF, possibly before the worker runs.
            var blocking = new BlockingCommitManager(manager);
            device = Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "reset-replayed-commit.log"), deleteOnClose: true);
            log = new TsavoriteLog(Settings(device, blocking));

            EnqueueEntries(5);
            log.Commit(spinWait: true);
            var firstCommitTail = log.CommittedUntilAddress;
            EnqueueEntries(5);
            log.Commit(spinWait: true);
            var staleTail = log.CommittedUntilAddress;

            // Hold the commit worker inside the first replayed commit's metadata write, so the second waits in the queue
            blocking.BlockNextCommit();
            log.UnsafeCommitMetadataOnly(new TsavoriteLogRecoveryInfo { BeginAddress = log.BeginAddress, UntilAddress = firstCommitTail, CommitNum = 1 }, isProtected: false);
            blocking.WaitUntilBlocked(IoTimeout);
            log.UnsafeCommitMetadataOnly(new TsavoriteLogRecoveryInfo { BeginAddress = log.BeginAddress, UntilAddress = staleTail, CommitNum = 2 }, isProtected: false);

            await ResetWhileTheCommitWorkerIsHeldAsync(blocking).ConfigureAwait(false);

            WaitForAStaleCommit();
            var begin = log.BeginAddress;
            var committedUntil = log.CommittedUntilAddress;
            var failure = await RecoverAfterResetAsync().ConfigureAwait(false);

            Assert.Multiple(() =>
            {
                Assert.That(committedUntil, Is.EqualTo(begin), $"The commit record through {staleTail}, replayed before Reset, was applied to the reset log");
                Assert.That(failure, Is.Null, "RecoverAsync after Reset failed");
            });
        }

        /// <summary>
        /// A flush completion is paused after its generation check, as a preempted one could be. The Reset must wait for it, so that it does not
        /// record its outcome in the reset log. Debug builds only: the pause uses a DEBUG-only hook.
        /// </summary>
        [Test]
        [Category("TsavoriteLog")]
        public async Task ResetWaitsForAFlushCompletionPastItsGenerationCheck()
        {
#if !DEBUG
            Assert.Ignore("Needs the DEBUG-only hook testOnFlushCompletionPastGenerationCheck");
            await Task.CompletedTask.ConfigureAwait(false);
#else
            device = Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "reset-running-completion.log"), deleteOnClose: true);
            log = new TsavoriteLog(Settings(device, manager));

            // Pause the first flush completion once it has passed its generation check, before it records its outcome
            using var paused = new ManualResetEventSlim(false);
            using var resume = new ManualResetEventSlim(false);
            var pauseNext = 1;
            log.Allocator.testOnFlushCompletionPastGenerationCheck = untilAddress =>
            {
                if (Interlocked.Exchange(ref pauseNext, 0) == 1)
                {
                    paused.Set();
                    _ = resume.Wait(IoTimeout);
                }
            };

            Task reset;
            bool resetFinishedWhilePaused;
            try
            {
                EnqueueEntries(10);
                log.Commit(spinWait: false);
                Assert.That(paused.Wait(IoTimeout), Is.True, "The commit's flush did not complete");

                reset = Task.Run(log.Reset);
                resetFinishedWhilePaused = reset.Wait(ResetGrace);
            }
            finally
            {
                resume.Set();
            }
            await reset.WaitAsync(IoTimeout).ConfigureAwait(false);
            log.Allocator.testOnFlushCompletionPastGenerationCheck = null;

            WaitForAStaleCommit();
            Assert.Multiple(() =>
            {
                Assert.That(resetFinishedWhilePaused, Is.False, "Reset finished while a flush completion of the discarded log was still running");
                Assert.That(log.FlushedUntilAddress, Is.EqualTo(log.BeginAddress), "The flush completion recorded its outcome in the reset log");
                Assert.That(log.CommittedUntilAddress, Is.EqualTo(log.BeginAddress), "The commit of the discarded log was applied to the reset log");
            });
#endif
        }

        /// <summary>
        /// After a Reset with a flush of the discarded log in flight, a strong commit of the reset log that ends below that flush's address must
        /// complete: the discarded log's commit request must not hold it back.
        /// </summary>
        [Test]
        [Category("TsavoriteLog")]
        public async Task StrongCommitAfterResetCompletesWhenAFlushOfTheDiscardedLogWasInFlight()
        {
            var gated = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "reset-then-commit.log"), deleteOnClose: true));
            device = gated;
            log = new TsavoriteLog(Settings(gated, manager));

            var staleTail = await ResetWithAFlushInFlightAsync(gated).ConfigureAwait(false);
            WaitForAStaleCommit();

            // A strong commit, which no commit policy can refuse, ending below the discarded commit's tail
            EnqueueEntries(2);
            Exception commitFailure = null;
            using (var timeout = new CancellationTokenSource(CommitTimeout))
            {
                try
                {
                    _ = await log.CommitStronglyAsync(token: timeout.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    commitFailure = ex;
                }
            }
            var newTail = log.TailAddress;

            Assert.Multiple(() =>
            {
                Assert.That(newTail, Is.LessThan(staleTail), "The test needs the reset log's commit to end below the discarded commit's tail");
                Assert.That(commitFailure, Is.Null, "A commit issued after Reset did not complete");
                Assert.That(log.CommittedUntilAddress, Is.EqualTo(newTail), "CommittedUntilAddress does not match the reset log's commit");
            });
        }

        /// <summary>
        /// After a Reset, the default commit policy must admit an ordinary commit of the reset log's entries, although it ends below the discarded
        /// log's last commit, and must still refuse a commit of the empty reset log.
        /// </summary>
        [Test]
        [Category("TsavoriteLog")]
        public async Task CommitAfterResetIsAdmittedOnlyForTheResetLogsOwnEntries()
        {
            device = Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "reset-commit-admission.log"), deleteOnClose: true);
            log = new TsavoriteLog(Settings(device, manager));

            EnqueueEntries(10);
            log.Commit(spinWait: true);
            var discardedTail = log.CommittedUntilAddress;

            log.Reset();

            // With nothing appended, an ordinary commit has nothing to commit; issuing one would leave the log ahead of the RecoverAsync that
            // follows a replica's Reset
            log.Commit(spinWait: false);
            var tailOfEmptyLog = log.TailAddress;

            // An ordinary commit, which the default commit policy admits only when there is something to commit, ending below the discarded log's tail
            EnqueueEntries(2);
            Exception commitFailure = null;
            using (var timeout = new CancellationTokenSource(CommitTimeout))
            {
                try
                {
                    await log.CommitAsync(token: timeout.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    commitFailure = ex;
                }
            }
            var newTail = log.TailAddress;

            Assert.Multiple(() =>
            {
                Assert.That(tailOfEmptyLog, Is.EqualTo(log.BeginAddress), "A commit of the empty reset log was issued");
                Assert.That(newTail, Is.LessThan(discardedTail), "The test needs the reset log's commit to end below the discarded log's tail");
                Assert.That(commitFailure, Is.Null, "A commit of the reset log's entries did not complete: it was refused as if the discarded log had committed them");
                Assert.That(log.CommittedUntilAddress, Is.EqualTo(newTail), "CommittedUntilAddress does not match the reset log's commit");
            });
        }

        /// <summary>Forwards to another commit manager, and can hold the commit worker inside one commit's metadata write.</summary>
        /// <param name="inner">The commit manager to forward to.</param>
        private sealed class BlockingCommitManager(ILogCommitManager inner) : ILogCommitManager
        {
            /// <summary>Set once a held commit has reached the commit manager.</summary>
            private readonly ManualResetEventSlim entered = new(false);

            /// <summary>Set to release a held commit; also set while no commit is held.</summary>
            private readonly ManualResetEventSlim released = new(true);

            /// <summary>Whether the next commit that reaches the commit manager is held.</summary>
            private volatile bool blockNext;

            /// <summary>Holds the next commit that reaches the commit manager, until <see cref="Unblock"/>.</summary>
            public void BlockNextCommit()
            {
                entered.Reset();
                released.Reset();
                blockNext = true;
            }

            /// <summary>Waits until the held commit has reached the commit manager.</summary>
            /// <param name="timeout">How long to wait before throwing a <see cref="TimeoutException"/>.</param>
            public void WaitUntilBlocked(TimeSpan timeout)
            {
                if (!entered.Wait(timeout))
                    throw new TimeoutException("The commit worker did not reach the commit manager");
            }

            /// <summary>Releases the held commit.</summary>
            public void Unblock() => released.Set();

            /// <inheritdoc/>
            public void Commit(long beginAddress, long untilAddress, byte[] commitMetadata, long commitNum, bool forceWriteMetadata)
            {
                if (blockNext)
                {
                    blockNext = false;
                    entered.Set();
                    _ = released.Wait(IoTimeout);
                }
                inner.Commit(beginAddress, untilAddress, commitMetadata, commitNum, forceWriteMetadata);
            }

            /// <inheritdoc/>
            public byte[] GetCommitMetadata(long commitNum) => inner.GetCommitMetadata(commitNum);

            /// <inheritdoc/>
            public IEnumerable<long> ListCommits() => inner.ListCommits();

            /// <inheritdoc/>
            public void RemoveCommit(long commitNum) => inner.RemoveCommit(commitNum);

            /// <inheritdoc/>
            public void RemoveAllCommits() => inner.RemoveAllCommits();

            /// <inheritdoc/>
            public void OnRecovery(long commitNum) => inner.OnRecovery(commitNum);

            /// <summary>Releases a held commit. The test base disposes the inner commit manager.</summary>
            public void Dispose() => released.Set();
        }
    }
}