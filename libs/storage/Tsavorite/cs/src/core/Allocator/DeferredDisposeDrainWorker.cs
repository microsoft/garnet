// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
    /// <summary>
    /// Runs an object allocator's deferred-disposal drains off the flush-completion path, as <see cref="TsavoriteLog"/>'s commit worker
    /// (<see cref="WorkQueueLIFO{T}"/>) runs commit processing off it.
    /// </summary>
    /// <remarks>
    /// <para><b>Why.</b> A flush completion publishes durability and wakes its waiters inline, then hands the range it advanced
    /// FlushedUntilAddress over to <see cref="Schedule"/>. The drain is the one part of a completion that takes the store epoch, and taking
    /// the epoch runs any eligible epoch action on the taking thread. One such action starts the next ReadOnly flush, which can wait: for an
    /// earlier write of a shared sector, for object-log space, or for an object's claim. A completion thread that waited for those could be
    /// waiting for a completion that it, or work queued behind it, must deliver. Here only this worker waits, and completion threads keep
    /// publishing durability meanwhile. See website/docs/dev/tsavorite/objectlog-serialization.md, section 5.5.</para>
    /// <para><b>Concurrency.</b> Any number of completion threads call <see cref="Schedule"/>. They meet only at <see cref="rangeLock"/>,
    /// which guards the pending range and a count. One loop takes the pending range and drains it, so at most one drain runs at a time, and
    /// ranges scheduled meanwhile coalesce into the pending range, which the loop's next pass takes. Widening two ranges to the lowest start
    /// and the highest end is safe: anything below FlushedUntilAddress may be drained, a mark made in the gap after the gap's own range was
    /// checked is disposed by the operation that made it, and a mark is claimed by one compare-and-swap, so no record is disposed twice.</para>
    /// <para><b>Threads.</b> The loop runs on the ThreadPool, as <see cref="WorkQueueLIFO{T}"/>'s does. While idle it is suspended at
    /// <see cref="SingleWaiterAutoResetEvent.WaitAsync"/>, holding no thread and no epoch. The signal resumes it asynchronously, so
    /// <see cref="Schedule"/> never runs a drain on the completion thread. A drain holds a ThreadPool thread while it runs, and the store epoch
    /// while it walks a range that holds marks. A drain that blocks, in a ReadOnly flush its epoch entry started, blocks only this worker;
    /// later ranges coalesce meanwhile.</para>
    /// <para><b>Stopping.</b> <see cref="Stop"/> makes the loop exit and waits for a drain that is running, unless it is called from that
    /// drain, as <see cref="WorkQueueLIFO{T}.Dispose"/> does. The pending range is dropped, and ranges scheduled afterwards are ignored.</para>
    /// </remarks>
    internal sealed class DeferredDisposeDrainWorker
    {
        /// <summary>Set in <see cref="state"/> by <see cref="Stop"/>. Once set, no drain starts.</summary>
        const long StoppedBit = 1L << 32;

        /// <summary>Drains one range; supplied by the allocator.</summary>
        readonly Action<long, long> drain;

        /// <summary>Logs a drain that throws.</summary>
        readonly ILogger logger;

        /// <summary>Guards <see cref="pendingFromAddress"/>, <see cref="pendingUntilAddress"/> and <see cref="scheduledCount"/>.</summary>
        readonly object rangeLock = new();

        /// <summary>Start of the pending range: the union of the ranges scheduled since the loop last took it. The range is empty when its start
        /// is not below its end.</summary>
        long pendingFromAddress;

        /// <summary>End of the pending range; see <see cref="pendingFromAddress"/>.</summary>
        long pendingUntilAddress;

        /// <summary>The number of ranges scheduled since this worker started.</summary>
        long scheduledCount;

        /// <summary>The <see cref="scheduledCount"/> read when the loop took the last range it finished draining, raised over the ranges that
        /// <see cref="Quiesce"/> dropped: every range scheduled up to this count has been drained or dropped.</summary>
        long drainedCount;

        /// <summary>Wakes the loop. Its continuation runs asynchronously, never on the signaling thread.</summary>
        readonly SingleWaiterAutoResetEvent signal = new() { RunContinuationsAsynchronously = true };

        /// <summary><see cref="StoppedBit"/>, plus in the low 32 bits the managed thread id of the thread running a drain, or 0.</summary>
        long state;

        /// <summary>Create the worker and start its loop.</summary>
        /// <param name="drain">Drains a range: the allocator's drain, without the epoch, on the worker's thread</param>
        /// <param name="logger">Logs a drain that throws; may be null</param>
        internal DeferredDisposeDrainWorker(Action<long, long> drain, ILogger logger)
        {
            this.drain = drain;
            this.logger = logger;
            _ = Task.Run(ProcessAsync);
        }

        /// <summary>Hand the drain of <paramref name="fromAddress"/> .. <paramref name="untilAddress"/> to the worker.</summary>
        /// <remarks>
        /// <para>Called on a flush completion thread, after the completion has published the FlushedUntilAddress that covers the range. It
        /// waits only for <see cref="rangeLock"/>, does not throw, and allocates nothing: the signal resumes the loop's async state machine,
        /// which the ThreadPool queues without allocating.</para>
        /// <para>The completion publishes FlushedUntilAddress before it takes the lock, and the drain reads the marks after the loop takes it,
        /// which keeps the order that <see cref="ObjectAllocatorImpl{TStoreFunctions}.DeferDispose"/> relies on.</para>
        /// </remarks>
        internal void Schedule(long fromAddress, long untilAddress)
        {
            Debug.Assert(fromAddress < untilAddress, $"Scheduled an empty drain [{fromAddress}, {untilAddress})");
            lock (rangeLock)
            {
                if ((Volatile.Read(ref state) & StoppedBit) != 0)
                    return;
                if (pendingFromAddress >= pendingUntilAddress)
                    (pendingFromAddress, pendingUntilAddress) = (fromAddress, untilAddress);
                else
                {
                    if (fromAddress < pendingFromAddress)
                        pendingFromAddress = fromAddress;
                    if (untilAddress > pendingUntilAddress)
                        pendingUntilAddress = untilAddress;
                }
                scheduledCount++;
            }

            // If the loop is draining, the signal stays set, so its next wait returns at once and its next pass takes this range.
            signal.Signal();
        }

        /// <summary>The loop: take the pending range, leaving it empty, and drain it; wait for a signal when nothing is pending.</summary>
        /// <remarks>
        /// <para>The loop publishes its thread as draining under the same hold of <see cref="rangeLock"/> in which it takes the range, so
        /// <see cref="Stop"/> and <see cref="Quiesce"/>, which drop the pending range under that lock, either drop the range before the loop
        /// takes it or see the drain and wait for it.</para>
        /// <para>A signal set after the loop took the range but before it waits makes the wait return at once, find nothing, and wait again:
        /// one extra pass, and no range is lost. The loop's only wait is on its own signal, so nothing but <see cref="Stop"/> ends it.</para>
        /// </remarks>
        async Task ProcessAsync()
        {
            while (true)
            {
                long fromAddress, untilAddress, scheduled;
                lock (rangeLock)
                {
                    if ((Volatile.Read(ref state) & StoppedBit) != 0)
                        return;
                    (fromAddress, untilAddress, scheduled) = (pendingFromAddress, pendingUntilAddress, scheduledCount);
                    pendingFromAddress = pendingUntilAddress = 0;

                    // No drain is running, because only this loop runs one, and Stop has not been called, so the state is zero.
                    if (fromAddress < untilAddress)
                        Volatile.Write(ref state, Environment.CurrentManagedThreadId);
                }

                if (fromAddress >= untilAddress)
                {
                    await signal.WaitAsync().ConfigureAwait(false);
                    continue;
                }

                Drain(fromAddress, untilAddress);
                _ = Utility.MonotonicUpdate(ref drainedCount, scheduled, out _);
            }
        }

        /// <summary>Drain one range, which the loop has published itself as draining.</summary>
        void Drain(long fromAddress, long untilAddress)
        {
            try
            {
                // Test only, compiled out of Release builds: a test's hook can hold the worker here, before the drain takes the epoch.
                ObjectFlushInjection.At(ObjectFlushPhase.DeferredDisposeDrain, fromAddress);
                drain(fromAddress, untilAddress);
            }
            catch (Exception ex)
            {
                // A delete trigger, which is application code, or a bug. The drain released the epoch in its finally. The disposal that threw
                // had its mark claimed, so it is not retried, as when a trigger throws during an operation; the rest of the range keeps its
                // marks, which eviction runs.
                logger?.LogError(ex, "The deferred-disposal drain of [{fromAddress}, {untilAddress}) failed", fromAddress, untilAddress);
            }
            finally
            {
                // Clear the thread id, keeping StoppedBit if Stop set it meanwhile.
                _ = Interlocked.And(ref state, StoppedBit);
            }
        }

        /// <summary>Stop the worker: drop the pending range, ignore later ones, and wait for a drain that is running, unless this is that
        /// drain's thread, as when a delete trigger disposes the store; the loop then exits after that drain.</summary>
        /// <remarks>The marks in a dropped range are never drained, as the marks that disposal finds are not: the caller is disposing the
        /// allocator, which clears its pages' object maps without running delete triggers.</remarks>
        internal void Stop()
        {
            long prior;
            lock (rangeLock)
            {
                prior = Interlocked.Or(ref state, StoppedBit);
                pendingFromAddress = pendingUntilAddress = 0;
            }
            signal.Signal();
            WaitForRunningDrain((int)prior);
        }

        /// <summary>Drop the pending range and wait for a drain that is running, unless this is that drain's thread: no drain may run across a
        /// reset of the log's addresses.</summary>
        /// <remarks>The caller must not hold the epoch, which a running drain may need it to refresh: a delete trigger's epoch bump waits for a
        /// free slot in the epoch's drain list, which may need every holder to move on. A range scheduled after this returns is drained as
        /// usual.</remarks>
        internal void Quiesce()
        {
            long dropped, prior;
            lock (rangeLock)
            {
                pendingFromAddress = pendingUntilAddress = 0;
                dropped = scheduledCount;
                prior = Volatile.Read(ref state);
            }
            WaitForRunningDrain((int)prior);

            // A running drain took its range, and read its count, before the drop, so it has published a count no greater than this one.
            _ = Utility.MonotonicUpdate(ref drainedCount, dropped, out _);
        }

        /// <summary>Wait until the drain that thread <paramref name="drainingThreadId"/> was running, if any, has finished, unless that is
        /// this thread.</summary>
        void WaitForRunningDrain(int drainingThreadId)
        {
            if (drainingThreadId == 0 || drainingThreadId == Environment.CurrentManagedThreadId)
                return;

            // A drain can run for as long as the ReadOnly flush its epoch entry may start, which writes to devices, so the wait yields and
            // sleeps rather than spinning, as WorkQueueLIFO's Dispose does. This runs only at disposal and reset, so no event is armed for it.
            var spinner = new SpinWait();
            while ((int)Volatile.Read(ref state) == drainingThreadId)
                spinner.SpinOnce();
        }

        /// <summary>Test hook: wait until every range scheduled before this call has been drained.</summary>
        /// <param name="timeout">How long to wait</param>
        /// <returns>False if <paramref name="timeout"/> passed first, or the worker stopped before draining such a range.</returns>
        /// <remarks>The wait is a time budget, and a drain can take as long as a device write, so it yields and sleeps between checks.</remarks>
        internal bool WaitForDrains(TimeSpan timeout)
        {
            long target;
            lock (rangeLock)
                target = scheduledCount;

            var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
            var spinner = new SpinWait();
            while (Volatile.Read(ref drainedCount) < target)
            {
                // Once stopped with no drain running, nothing more is drained.
                if (Volatile.Read(ref state) == StoppedBit || Environment.TickCount64 >= deadline)
                    return Volatile.Read(ref drainedCount) >= target;
                spinner.SpinOnce();
            }
            return true;
        }
    }
}