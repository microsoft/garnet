// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading;
#if GARNET_CLIENT_EPOCH
using Tsavorite.core;
#endif

// Garnet.client compiles this file as a linked source under its own namespace, so client epochs
// share this implementation but keep instance tracking and epoch tables separate from Tsavorite's.
#if GARNET_CLIENT_EPOCH
namespace Garnet.client
#else
namespace Tsavorite.core
#endif
{
    /// <summary>
    /// Epoch protection
    /// </summary>
    public sealed unsafe partial class LightEpoch : IEpochAccessor
    {
        /// <summary>
        /// Buffer to track information for LightEpoch instances. This is used:
        /// (1) in AssignInstance, to assign a unique instanceId to each LightEpoch instance, and
        /// (2) in Metadata, to track per-thread epoch table entries for each LightEpoch instance.
        /// </summary>
        [InlineArray(MaxInstances)]
        private struct InstanceIndexBuffer
        {
            /// <summary>
            /// Maximum number of concurrent instances of LightEpoch supported.
            /// </summary>
            internal const int MaxInstances = 1024;

            /// <summary>
            /// Anchor field for the buffer.
            /// </summary>
            int field0;

            /// <summary>
            /// Reference to the entry for the given instance ID.
            /// </summary>
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            [UnscopedRef]
            internal ref int GetRef(int instanceId)
            {
                Debug.Assert(instanceId >= 0 && instanceId < MaxInstances);
                return ref Unsafe.Add(ref field0, instanceId);
            }
        }

        /// <summary>
        /// Store for thread-static metadata.
        /// </summary>
        private class Metadata
        {
            /// <summary>
            /// Managed thread id of this thread
            /// </summary>
            [ThreadStatic]
            internal static int threadId;

            /// <summary>
            /// Start offset to reserve entry in the epoch table
            /// </summary>
            [ThreadStatic]
            internal static ushort startOffset1;

            /// <summary>
            /// Alternate start offset to reserve entry in the epoch table (to reduce probing if <see cref="startOffset1"/> slot is already filled)
            /// </summary>
            [ThreadStatic]
            internal static ushort startOffset2;

            /// <summary>
            /// This is the thread-static index for fast access to the tableAligned index 
            /// that is obtained when each LightEpoch instance calls ReserveEntry.
            /// The instanceId of the LightEpoch instance (assigned to the instance 
            /// at constructor time using InstanceTracker) is the lookup offset into 
            /// Entries.
            /// 
            /// Note that Entries effectively gives us ThreadLocal{T} semantics of 
            /// (instance, thread)-specific metadata, without the overhead of 
            /// ThreadLocal{T}.
            /// </summary>
            [ThreadStatic]
            internal static InstanceIndexBuffer Entries;
        }

        /// <summary>
        /// Size of cache line in bytes
        /// </summary>
        const int kCacheLineBytes = 64;

        /// <summary>
        /// Default invalid index entry.
        /// </summary>
        const int kInvalidIndex = 0;

        /// <summary>
        /// Default number of entries in the entries table
        /// </summary>
        static readonly ushort kTableSize = Math.Max((ushort)128, (ushort)(Environment.ProcessorCount * 2));

        /// <summary>
        /// Default drainlist size
        /// </summary>
        const int kDrainListSize = 16;

        /// <summary>
        /// Thread protection status entries.
        /// </summary>
        readonly Entry[] tableRaw;
        readonly Entry* tableAligned;

        /// <summary>
        /// Semaphore for threads waiting for an epoch table entry
        /// </summary>
        readonly SemaphoreSlim waiterSemaphore = new(0);

        /// <summary>
        /// Cancellation token source used to cancel threads waiting on the semaphore during Dispose.
        /// </summary>
        readonly CancellationTokenSource cts = new();

        /// <summary>
        /// Number of threads waiting for an epoch table entry (lower 31 bits).
        /// MSB is set during Dispose to prevent new waiters from entering.
        /// </summary>
        volatile int waiterCount = 0;

        /// <summary>
        /// Reservations taken by <see cref="SignalWaiter"/> for <see cref="waiterSemaphore"/> signals that
        /// have been issued but not yet consumed by a waiter. A reservation is only taken while this is below
        /// <see cref="waiterCount"/>, so it never exceeds the peak number of concurrent waiters. The bound is
        /// against the peak rather than the instantaneous count, because a waiter can claim a slot and leave
        /// while a reservation taken for it is still in flight, briefly leaving a signal outstanding with no
        /// waiter present. A leftover signal is consumed by the next waiter, which decrements this and
        /// re-probes the table, so leftovers drain instead of accumulating. Any such bound is enough: without
        /// one the count grows by one per epoch release for as long as any waiter exists, and eventually
        /// exceeds <see cref="SemaphoreSlim"/>'s maximum.
        ///
        /// The counter is explicit rather than a comparison of <see cref="SemaphoreSlim.CurrentCount"/> against
        /// <see cref="waiterCount"/> at signal time. Such a comparison is not atomic with the
        /// <see cref="SemaphoreSlim.Release()"/> that would follow it, so concurrent releasers observe the same
        /// below-threshold count and each signal on it, which is the common case under the contention that makes
        /// the bound matter. The resulting surplus also persists, since the count only falls when a waiter
        /// consumes a signal, so it carries from one contention burst into the next. Taking the reservation by
        /// CAS instead makes the increment itself the permission to signal, and the reservation is returned when
        /// the signal is consumed.
        /// </summary>
        volatile int pendingWaiterSignals = 0;

        /// <summary>
        /// Flag (MSB) used to mark the epoch as disposed in <see cref="waiterCount"/>.
        /// </summary>
        const int kDisposedFlag = unchecked((int)0x80000000);

        /// <summary>
        /// List of action, epoch pairs containing actions to be performed when an epoch becomes safe to reclaim.
        /// Marked volatile to ensure latest value is seen by the last suspended thread.
        /// </summary>
        volatile int drainCount = 0;
        readonly EpochActionPair[] drainList = new EpochActionPair[kDrainListSize];

        /// <summary>
        /// Global current epoch value
        /// </summary>
        internal long CurrentEpoch;

        /// <summary>
        /// Cached value of latest epoch that is safe to reclaim
        /// </summary>
        internal long SafeToReclaimEpoch;

        /// <summary>
        /// ID of this LightEpoch instance
        /// </summary>
        readonly int instanceId;

        /// <summary>
        /// Maximum number of general-purpose per-thread <see cref="long"/> user-word slots that subsystems
        /// can claim via <see cref="AllocateUserWord(long)"/>. Bounded by the free space in <see cref="Entry"/>'s
        /// cache line (48 bytes = 6 longs).
        /// </summary>
        public const int MaxUserWords = 6;

        /// <summary>
        /// Bitmask of claimed user-word slots. Each set bit means that word index is in use by some
        /// subsystem. Managed exclusively via CAS in <see cref="AllocateUserWord"/> and
        /// <see cref="ReleaseUserWord"/>. Not read on the epoch Acquire/Release hot path.
        /// </summary>
        int userWordMask;

        /// <summary>
        /// This is the LightEpoch-level static buffer (array) of available instance slots.
        /// On LightEpoch instance creation, it is used by SelectInstance() to find an
        /// available slot in this array; this becomes the LightEpoch instance's instanceId,
        /// which is the lookup index into the thread-static Metadata.Entries.
        /// </summary>
        static InstanceIndexBuffer InstanceTracker;

        /// <summary>
        /// Instantiate the epoch table
        /// </summary>
        public LightEpoch()
        {
            instanceId = SelectInstance();

            long p;

            tableRaw = GC.AllocateArray<Entry>(kTableSize + 2, true);
            p = (long)Unsafe.AsPointer(ref tableRaw[0]);

            // Force the pointer to align to 64-byte boundaries
            var p2 = (p + (kCacheLineBytes - 1)) & ~(kCacheLineBytes - 1);
            tableAligned = (Entry*)p2;

            CurrentEpoch = 1;
            SafeToReclaimEpoch = 0;

            // Mark all epoch table entries as "available"
            for (var i = 0; i < kDrainListSize; i++)
                drainList[i].epoch = long.MaxValue;
            drainCount = 0;
        }

        int SelectInstance()
        {
            for (var i = 0; i < InstanceIndexBuffer.MaxInstances; i++)
            {
                ref var entry = ref InstanceTracker.GetRef(i);
                // Try to claim this instance ID (indicated as 1 in the entry)
                if (kInvalidIndex == Interlocked.CompareExchange(ref entry, 1, kInvalidIndex))
                    return i;
            }
            throw new InvalidOperationException($"Exceeded maximum number of active LightEpoch instances {ActiveInstanceCount()} {InstanceIndexBuffer.MaxInstances}");
        }

        /// <summary>
        /// Number of active LightEpoch instances. Used for testing and diagnostics.
        /// </summary>
        /// <returns></returns>
        public static int ActiveInstanceCount()
        {
            int count = 0;
            for (var i = 0; i < InstanceIndexBuffer.MaxInstances; i++)
            {
                if (kInvalidIndex != InstanceTracker.GetRef(i))
                    count++;
            }
            return count;
        }

        /// <summary>
        /// Reset all instances. Used for testing to reset static LightEpoch state for all instances.
        /// </summary>
        public static void ResetAllInstances()
        {
            for (var i = 0; i < InstanceIndexBuffer.MaxInstances; i++)
            {
                InstanceTracker.GetRef(i) = kInvalidIndex;
            }
        }

        /// <summary>
        /// Clean up epoch table
        /// </summary>
        public void Dispose()
        {
            // Cancel any threads currently waiting on the semaphore so they
            // unwind and decrement waiterCount.
            cts.Cancel();

            // Atomically set the disposed flag after all waiters are done.
            while (true)
            {
                if (Interlocked.CompareExchange(ref waiterCount, kDisposedFlag, 0) == 0)
                    break;
                Thread.Yield();
            }

            CurrentEpoch = 1;
            SafeToReclaimEpoch = 0;
            // Mark this instance ID as available
            InstanceTracker.GetRef(instanceId) = kInvalidIndex;

            cts.Dispose();
            waiterSemaphore.Dispose();
        }

        /// <summary>
        /// Check whether current epoch instance is protected on this thread
        /// </summary>
        /// <returns>Result of the check</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool ThisInstanceProtected()
        {
            ref var entry = ref Metadata.Entries.GetRef(instanceId);
            return kInvalidIndex != entry && (*(tableAligned + entry)).threadId == Metadata.threadId;
        }

        /// <summary>
        /// Try to suspend the epoch, if it is currently held
        /// </summary>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TrySuspend()
        {
            if (ThisInstanceProtected())
            {
                Suspend();
                return true;
            }
            return false;
        }

        /// <summary>
        /// Refresh the epoch this already-protected thread announces; a holder that never refreshes stalls
        /// reclamation process-wide. Drops protection for the old epoch.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void ProtectAndDrain()
        {
            ref var entry = ref Metadata.Entries.GetRef(instanceId);

            DebugAssertEpochAcquired(entry, "Trying to refresh unacquired epoch");

            // Refresh the announced epoch to CurrentEpoch
            var epoch = Volatile.Read(ref CurrentEpoch);
            Volatile.Write(ref (*(tableAligned + entry)).localCurrentEpoch, epoch);

            // Max epoch across all threads may have advanced, so check for pending drain actions to process
            if (drainCount > 0)
                Drain(epoch);

            if (waiterCount > 0)
            {
                SuspendResume();
            }
        }

        /// <summary>
        /// Thread suspends, then resumes, to give waiting threads a fair chance of making progress.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        public void SuspendResume()
        {
            Suspend();
            Resume();
        }

        /// <summary>
        /// Thread suspends its epoch entry
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Suspend()
        {
            Release();
            if (drainCount > 0)
                SuspendDrain();
        }

        /// <summary>
        /// Thread resumes its epoch entry
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Resume()
        {
            Acquire();
        }

        /// <summary>
        /// Thread resumes its epoch entry if it has not already been acquired
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool ResumeIfNotProtected()
        {
            if (ThisInstanceProtected())
                return false;
            Resume();
            return true;
        }

        /// <summary>
        /// Increment global current epoch
        /// </summary>
        /// <returns></returns>
        internal long BumpCurrentEpoch()
        {
            Debug.Assert(ThisInstanceProtected(), "BumpCurrentEpoch must be called on a protected thread");
            var nextEpoch = Interlocked.Increment(ref CurrentEpoch);

            if (drainCount > 0)
                Drain(nextEpoch);
            else
                _ = ComputeNewSafeToReclaimEpoch(nextEpoch);

            return nextEpoch;
        }

        /// <summary>
        /// Increment current epoch and associate trigger action
        /// with the prior epoch
        /// </summary>
        /// <param name="onDrain">Trigger action</param>
        /// <remarks>This refreshes the calling thread's epoch, which ends the protection its earlier epoch gave: for example, a log
        /// page the thread saw as mutable may then be flushed, and one it saw in memory may be closed. It also runs queued actions that
        /// are safe to run, and one of those may suspend the thread, with the same effect. Code that still uses such a page, such as a
        /// record trigger whose operation goes on to write the record, must call <see cref="BumpCurrentEpochWithoutRefresh(Action)"/>
        /// instead.</remarks>
        public void BumpCurrentEpoch(Action onDrain)
        {
            var priorEpoch = BumpCurrentEpoch() - 1;

            // If no slot is empty or reclaimable, ProtectAndDrain, which should clear one or more slots.
            while (!TryAddDrainAction(onDrain, priorEpoch, reuseSafeSlots: true))
            {
                ProtectAndDrain();
                _ = Thread.Yield();
            }

            // Now ProtectAndDrain, which may execute the action we just added.
            ProtectAndDrain();
        }

        /// <summary>
        /// Increment the current epoch and associate <paramref name="onDrain"/> with the prior epoch, as
        /// <see cref="BumpCurrentEpoch(Action)"/> does, without refreshing the calling thread's epoch or running any queued action.
        /// </summary>
        /// <param name="onDrain">Trigger action</param>
        /// <remarks>
        /// <para>The calling thread must be protected. It stays at the epoch it holds, so whatever that epoch protects stays protected
        /// until the thread refreshes or suspends. Call this from code that runs inside a record operation, such as a record trigger:
        /// there <see cref="BumpCurrentEpoch(Action)"/> would let a page flush or close run while the operation still writes the
        /// record.</para>
        /// <para><paramref name="onDrain"/> runs once every thread protected now, including this one, has refreshed or suspended.</para>
        /// <para>Unlike <see cref="BumpCurrentEpoch(Action)"/>, this runs no queued action, not even one already safe to run. An action
        /// can suspend the thread that runs it, as the object allocator's page flush does, and that ends this thread's protection just as
        /// a refresh would. So this neither drains nor reuses the slot of a safe action; those actions run at the next drain, which is a
        /// refresh or Resume on any thread, or the last thread's Suspend.</para>
        /// <para>If the drain list is full, <paramref name="onDrain"/> joins the queued action with the newest epoch, to run after it,
        /// instead of waiting for a free slot: the queued actions may be waiting for this thread's own epoch, which only a refresh
        /// would release.</para>
        /// </remarks>
        public void BumpCurrentEpochWithoutRefresh(Action onDrain)
        {
            Debug.Assert(ThisInstanceProtected(), "BumpCurrentEpochWithoutRefresh must be called on a protected thread");

            // Only increment the epoch: the internal BumpCurrentEpoch() would also drain.
            var priorEpoch = Interlocked.Increment(ref CurrentEpoch) - 1;
            if (!TryAddDrainAction(onDrain, priorEpoch, reuseSafeSlots: false))
                JoinOrAddDrainAction(onDrain, priorEpoch);
        }

        /// <summary>
        /// Finish <see cref="BumpCurrentEpochWithoutRefresh(Action)"/> when it found no empty slot: join <paramref name="onDrain"/> to
        /// the queued action with the newest epoch or, if that fails, place it in a slot that has emptied since.
        /// </summary>
        /// <param name="onDrain">Trigger action</param>
        /// <param name="priorEpoch">The epoch that must be safe to reclaim before <paramref name="onDrain"/> runs</param>
        /// <remarks>This is a separate method so that the common case, an empty slot, does not set up the spinner: its stack slot is
        /// zeroed on entry to the method that declares it, because <see cref="SpinWait.SpinOnce(int)"/> takes its address.</remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        void JoinOrAddDrainAction(Action onDrain, long priorEpoch)
        {
            // This repeats only while other threads change the slots this call chose, between its reading and claiming them; each
            // change takes a few instructions. There is nothing to block on, so yield progressively for as long as that lasts, without
            // Sleep(1). This uses SpinWait directly because ConfiguredSpinWait is in Garnet.common, which Tsavorite does not reference.
            var spinner = new SpinWait();
            while (!TryJoinNewestDrainAction(onDrain, priorEpoch))
            {
                spinner.SpinOnce(sleep1Threshold: -1);
                if (TryAddDrainAction(onDrain, priorEpoch, reuseSafeSlots: false))
                    return;
            }
        }

        /// <summary>
        /// Try once to place <paramref name="onDrain"/> in the drain list against <paramref name="priorEpoch"/>, in a slot that is
        /// empty or, if <paramref name="reuseSafeSlots"/> is set, whose action is safe to run; that action then runs here.
        /// </summary>
        /// <param name="onDrain">Trigger action</param>
        /// <param name="priorEpoch">The epoch that must be safe to reclaim before <paramref name="onDrain"/> runs</param>
        /// <param name="reuseSafeSlots">Whether to reuse the slot of an action that is safe to run, running that action on this thread</param>
        /// <returns>True if <paramref name="onDrain"/> was placed; false if no slot was empty or, when allowed, safe to reuse</returns>
        /// <remarks>Always inlined, so that the slot scan costs its callers no call and each caller's constant
        /// <paramref name="reuseSafeSlots"/> removes the branch it does not take.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool TryAddDrainAction(Action onDrain, long priorEpoch, bool reuseSafeSlots)
        {
            for (var i = 0; i < kDrainListSize; i++)
            {
                var triggerEpoch = drainList[i].epoch;
                if (triggerEpoch == long.MaxValue)
                {
                    // This was an empty slot. If it still is, assign this action/epoch to the slot.
                    if (Interlocked.CompareExchange(ref drainList[i].epoch, long.MaxValue - 1, long.MaxValue) == long.MaxValue)
                    {
                        drainList[i].action = onDrain;
                        Volatile.Write(ref drainList[i].epoch, priorEpoch);
                        _ = Interlocked.Increment(ref drainCount);
                        return true;
                    }
                }
                else if (reuseSafeSlots && triggerEpoch <= SafeToReclaimEpoch)
                {
                    // This was a slot with an epoch that was safe to reclaim. If it still is, assign this action/epoch to the slot,
                    // then execute the trigger it held.
                    if (Interlocked.CompareExchange(ref drainList[i].epoch, long.MaxValue - 1, triggerEpoch) == triggerEpoch)
                    {
                        var triggerAction = drainList[i].action;
                        drainList[i].action = onDrain;
                        Volatile.Write(ref drainList[i].epoch, priorEpoch);
                        triggerAction();
                        return true;
                    }
                }
            }
            return false;
        }

        /// <summary>
        /// Join <paramref name="onDrain"/> to the queued action with the newest epoch, so that both run once the later of their
        /// epochs is safe to reclaim.
        /// </summary>
        /// <param name="onDrain">Trigger action</param>
        /// <param name="priorEpoch">The epoch that must be safe to reclaim before <paramref name="onDrain"/> runs</param>
        /// <returns>True if <paramref name="onDrain"/> was joined; false if no slot held an action, or the chosen slot changed before
        /// this thread could claim it</returns>
        bool TryJoinNewestDrainAction(Action onDrain, long priorEpoch)
        {
            // The newest action is the one that joining delays least. Empty slots (long.MaxValue) and slots another thread has
            // claimed (long.MaxValue - 1) hold no action to join.
            var newest = -1;
            var newestEpoch = long.MinValue;
            for (var i = 0; i < kDrainListSize; i++)
            {
                var triggerEpoch = drainList[i].epoch;
                if (triggerEpoch < long.MaxValue - 1 && triggerEpoch > newestEpoch)
                {
                    newest = i;
                    newestEpoch = triggerEpoch;
                }
            }

            if (newest < 0 || Interlocked.CompareExchange(ref drainList[newest].epoch, long.MaxValue - 1, newestEpoch) != newestEpoch)
                return false;

            // Claiming the slot gives this thread sole access to it and to the joined actions it may hold: Drain and the other
            // claimers must claim it first. The slot stays counted in drainCount, because it still holds one action.
            // Nothing here may throw while the claim is held: a slot left claimed never drains, so drainCount never reaches zero
            // and the last thread to suspend would loop in SuspendDrain. A null action, which only a caller error can queue, is
            // therefore joined rather than dereferenced; it throws when the slot drains, as it would have without the join.
            var triggerAction = drainList[newest].action;
            if (!JoinedDrainActions.TryAppend(triggerAction, onDrain))
                drainList[newest].action = JoinedDrainActions.Create(triggerAction, onDrain);
            Volatile.Write(ref drainList[newest].epoch, Math.Max(newestEpoch, priorEpoch));
            return true;
        }

        /// <summary>
        /// Actions that <see cref="BumpCurrentEpochWithoutRefresh(Action)"/> joined into one drain-list slot because the list was full.
        /// The slot holds the delegate that <see cref="Create"/> returns, which runs them.
        /// </summary>
        /// <remarks>
        /// <para>The slot still holds an <see cref="Action"/>, so <see cref="Drain"/>, and <see cref="BumpCurrentEpoch(Action)"/> when it
        /// reuses a safe slot, run a joined slot as they run any other, without testing what it holds. A join therefore allocates that
        /// delegate and this object, its target. This object keeps the first two actions in fields, so the first join to a slot
        /// allocates nothing else; an array is added when a third action joins, and doubled when it fills.</para>
        /// <para>Only a thread that has claimed the slot holding this changes it, so it needs no synchronization. Collecting the actions
        /// here, rather than having each join wrap the previous delegate, keeps <see cref="Run"/> from recursing once per action: while
        /// a long-held epoch keeps the drain list full, any number of actions can join.</para>
        /// </remarks>
        sealed class JoinedDrainActions
        {
            /// <summary>The action the slot held before the first join.</summary>
            readonly Action first;

            /// <summary>The action that joined first.</summary>
            readonly Action second;

            /// <summary>The actions that joined after <see cref="second"/>, in the order they joined; null until the first of them.</summary>
            Action[] later;

            /// <summary>The number of actions in <see cref="later"/>.</summary>
            int laterCount;

            JoinedDrainActions(Action first, Action second)
            {
                this.first = first;
                this.second = second;
            }

            /// <summary>Join <paramref name="second"/> to <paramref name="first"/>, to run after it.</summary>
            /// <returns>The delegate for the slot to hold in place of <paramref name="first"/></returns>
            internal static Action Create(Action first, Action second) => new JoinedDrainActions(first, second).Run;

            /// <summary>If <paramref name="slotAction"/> runs joined actions, add <paramref name="action"/> to run after them.</summary>
            /// <returns>True if <paramref name="action"/> was added; false if <paramref name="slotAction"/> is not a delegate that
            /// <see cref="Create"/> returned</returns>
            internal static bool TryAppend(Action slotAction, Action action)
            {
                // Only Create makes a delegate whose target is this private class, so the test cannot match a caller's delegate.
                if (slotAction?.Target is not JoinedDrainActions joined)
                    return false;

                if (joined.later is null)
                    joined.later = new Action[4];
                else if (joined.laterCount == joined.later.Length)
                    Array.Resize(ref joined.later, joined.later.Length * 2);
                joined.later[joined.laterCount++] = action;
                return true;
            }

            /// <summary>Run every action, in the order they joined, even after one throws, so that none is lost; then rethrow what
            /// they threw.</summary>
            void Run()
            {
                List<Exception> exceptions = null;
                RunOne(first, ref exceptions);
                RunOne(second, ref exceptions);
                for (var i = 0; i < laterCount; i++)
                    RunOne(later[i], ref exceptions);

                if (exceptions is null)
                    return;
                if (exceptions.Count == 1)
                    ExceptionDispatchInfo.Throw(exceptions[0]);
                throw new AggregateException(exceptions);
            }

            /// <summary>Run <paramref name="action"/>, adding what it throws to <paramref name="exceptions"/>.</summary>
            static void RunOne(Action action, ref List<Exception> exceptions)
            {
                try
                {
                    action();
                }
                catch (Exception ex)
                {
                    (exceptions ??= []).Add(ex);
                }
            }
        }

        /// <summary>
        /// Looks at all threads and return the latest safe epoch
        /// </summary>
        /// <param name="currentEpoch">Current epoch</param>
        /// <returns>Safe epoch</returns>
        long ComputeNewSafeToReclaimEpoch(long currentEpoch)
        {
            var oldestOngoingCall = currentEpoch;

            for (var index = 1; index <= kTableSize; index++)
            {
                var entry_epoch = Volatile.Read(ref (*(tableAligned + index)).localCurrentEpoch);
                if (0 != entry_epoch)
                {
                    if (entry_epoch < oldestOngoingCall)
                        oldestOngoingCall = entry_epoch;
                }
            }

            // The latest safe epoch is the one just before the earliest unsafe epoch.
            SafeToReclaimEpoch = oldestOngoingCall - 1;
            return SafeToReclaimEpoch;
        }

        /// <summary>
        /// Take care of pending drains after epoch suspend
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void SuspendDrain()
        {
            while (drainCount > 0)
            {
                // Barrier ensures we see the latest epoch table entries. Ensures
                // that the last suspended thread drains all pending actions.
                Thread.MemoryBarrier();
                for (var index = 1; index <= kTableSize; index++)
                {
                    var entry_epoch = (*(tableAligned + index)).localCurrentEpoch;
                    if (0 != entry_epoch)
                        return;
                }
                Resume();
                Release();
            }
        }

        /// <summary>
        /// Check and invoke trigger actions that are ready
        /// </summary>
        /// <param name="nextEpoch">Next epoch</param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        void Drain(long nextEpoch)
        {
            _ = ComputeNewSafeToReclaimEpoch(nextEpoch);

            for (var i = 0; i < kDrainListSize; i++)
            {
                var trigger_epoch = drainList[i].epoch;

                if (trigger_epoch <= SafeToReclaimEpoch)
                {
                    if (Interlocked.CompareExchange(ref drainList[i].epoch, long.MaxValue - 1, trigger_epoch) == trigger_epoch)
                    {
                        // Store off the trigger action, then set epoch to long.MaxValue to mark this slot as "available for use".
                        var trigger_action = drainList[i].action;
                        drainList[i].action = null;
                        Volatile.Write(ref drainList[i].epoch, long.MaxValue);
                        _ = Interlocked.Decrement(ref drainCount);

                        // Execute the action
                        trigger_action();
                        if (drainCount == 0)
                            break;
                    }
                }
            }
        }

        /// <summary>
        /// Thread acquires its epoch entry
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void Acquire()
        {
            ref var entry = ref Metadata.Entries.GetRef(instanceId);
            DebugAssertEntryNotReserved(entry,
                "Trying to acquire protected epoch. Make sure you do not re-enter Tsavorite from callbacks or IDevice implementations. If using tasks, use TaskCreationOptions.RunContinuationsAsynchronously.");

            // Reserve an entry in the epoch table for this thread and set localCurrentEpoch
            ReserveEntryForThread(ref entry);
            DebugAssertEpochAcquired(entry);

            // Max epoch across all threads may have advanced, so check for pending drain actions to process
            if (drainCount > 0)
            {
                Drain((*(tableAligned + entry)).localCurrentEpoch);
            }
        }

        /// <summary>
        /// Thread releases its epoch entry
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void Release()
        {
            ref var entry = ref Metadata.Entries.GetRef(instanceId);

            DebugAssertEpochAcquired(entry,
                "Trying to release unprotected epoch. Make sure you do not re-enter Tsavorite from callbacks or IDevice implementations. If using tasks, use TaskCreationOptions.RunContinuationsAsynchronously.");

            // Clear "ThisInstanceProtected()" (non-static epoch table)
            (*(tableAligned + entry)).threadId = 0;

            // Zeroing localCurrentEpoch is what publishes the slot as free, so it must be the last store
            // of the two; the exchange keeps the threadId clear ahead of it. Were the order to flip, another
            // thread could claim the slot and write its own threadId in the gap, and this thread's clear would
            // then land on top and wipe it. The exchange is also a full fence, which orders the clear before the
            // caller's later drainCount and waiterCount reads: either this thread sees a pending drain action, or
            // the thread that queued it scans this slot as free. A release store alone would let those reads
            // pass the clear, and both threads could skip the drain.
            _ = Interlocked.Exchange(ref (*(tableAligned + entry)).localCurrentEpoch, 0);

            entry = kInvalidIndex;
            if (waiterCount > 0)
                SignalWaiter();
        }

        /// <summary>
        /// Wake one thread waiting in <see cref="ReserveEntryWait"/> for the slot just freed, unless every
        /// current waiter already has a wake pending.
        ///
        /// The increment is what reserves the right to signal, so it always precedes its
        /// <see cref="SemaphoreSlim.Release()"/> and the matching decrement always follows a successful wait.
        /// The semaphore's count is therefore never above <see cref="pendingWaiterSignals"/>, and a
        /// reservation is only taken while that is below <see cref="waiterCount"/>, so both are capped by the
        /// peak number of concurrent waiters. The cap is against the peak rather than the instantaneous count:
        /// a waiter can claim the freed slot on its re-probe and decrement <see cref="waiterCount"/> while a
        /// reservation taken for it is still in flight, leaving a signal outstanding with no waiter present.
        /// The next waiter consumes that signal, decrements, and re-probes, so leftovers drain.
        ///
        /// Suppressing a signal cannot lose a wakeup. A waiter only blocks when the semaphore's count is zero,
        /// and a signal is only suppressed when a wake is already queued for every waiter, so at least one is
        /// inbound. Waiters are released in FIFO order and re-probe the whole table before blocking again, so
        /// whichever one wakes finds this slot (or a later one). The read of <see cref="pendingWaiterSignals"/>
        /// here follows the release-store that published the slot as free, so a waiter woken by an
        /// already-outstanding signal sees it.
        ///
        /// During <see cref="Dispose"/> the MSB of <see cref="waiterCount"/> makes it negative, so no signal is
        /// issued; waiters unwind through <see cref="cts"/> instead.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        void SignalWaiter()
        {
            var pending = pendingWaiterSignals;
            while (pending < waiterCount)
            {
                var prev = Interlocked.CompareExchange(ref pendingWaiterSignals, pending + 1, pending);
                if (prev == pending)
                {
                    _ = waiterSemaphore.Release();
                    return;
                }
                pending = prev;
            }
        }

        /// <summary>
        /// Try to acquire an entry by probing startOffset1, startOffset2, 
        /// then circling twice around the epoch table. On a successful acquire, 
        /// startOffset1 contains the acquired offset so that the next acquire 
        /// can optimistically get the same slot.
        /// 
        /// The claim is a CAS on <c>localCurrentEpoch</c> from 0 to the epoch being announced, so reserving
        /// the slot and announcing the epoch (which needs a memory barrier) are one locked RMW. 0 is
        /// usable as the free-slot sentinel because <c>CurrentEpoch</c> starts at 1 and only increments,
        /// so a protected thread never announces epoch 0.
        /// </summary>
        /// <returns>True if entry was acquired, false if table is full</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool TryAcquireEntry(ref int entry)
        {
            // Try primary offset
            entry = Metadata.startOffset1;
            if (TryClaimEntry(entry))
                return true;

            return TryAcquireEntrySlow(ref entry);
        }

        // Keep alternate probing outside the preferred-slot hot path.
        [MethodImpl(MethodImplOptions.NoInlining)]
        bool TryAcquireEntrySlow(ref int entry)
        {
            // Try alternate offset
            (Metadata.startOffset2, Metadata.startOffset1) = (Metadata.startOffset1, Metadata.startOffset2);
            entry = Metadata.startOffset1;
            if (TryClaimEntry(entry))
                return true;

            // Circle twice around the table looking for free entries
            for (var i = 0; i < 2 * kTableSize; i++)
            {
                Metadata.startOffset1++;
                if (Metadata.startOffset1 > kTableSize)
                    Metadata.startOffset1 -= kTableSize;

                entry = Metadata.startOffset1;
                if (TryClaimEntry(entry))
                    return true;
            }

            // Note: Metadata.startOffset1 should now be back to where it started because
            // we circled the entire table twice.
            entry = kInvalidIndex;
            return false;
        }

        /// <summary>
        /// Claim a single epoch table slot by CAS-ing the announced epoch into it. The CAS is also the
        /// memory barrier that publishes the announce.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool TryClaimEntry(int entry)
        {
            if ((*(tableAligned + entry)).localCurrentEpoch != 0)
                return false;

            var epoch = Volatile.Read(ref CurrentEpoch);
            if (Interlocked.CompareExchange(ref (*(tableAligned + entry)).localCurrentEpoch, epoch, 0) != 0)
                return false;

            // The slot is now exclusively ours, so threadId needs no interlocked write.
            (*(tableAligned + entry)).threadId = Metadata.threadId;
            return true;
        }

        /// <summary>
        /// Slow path for reserving an entry when the table is full.
        /// Waits on semaphore until an entry becomes available.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        void ReserveEntryWait(ref int entry)
        {
            var newCount = Interlocked.Increment(ref waiterCount);
            try
            {
                // If the MSB (disposed flag) is set, the epoch is being disposed.
                if ((newCount & kDisposedFlag) != 0)
                    throw new ObjectDisposedException(nameof(LightEpoch));

                while (true)
                {
                    // Re-check for free slot after incrementing waiterCount. This avoids
                    // us waiting on the semaphore forever in case we increment waiterCount
                    // immediately after the epoch releaser sees a zero waiterCount (and
                    // therefore does not release the semaphore).
                    if (TryAcquireEntry(ref entry))
                        return;

                    // No slot available, wait for a signal from Release()
                    waiterSemaphore.Wait(cts.Token);

                    // A signal was consumed, so release the reservation SignalWaiter() took for it. Only
                    // reached when the wait succeeded; a cancelled wait consumes nothing.
                    _ = Interlocked.Decrement(ref pendingWaiterSignals);
                }
            }
            catch (OperationCanceledException)
            {
                throw new ObjectDisposedException(nameof(LightEpoch));
            }
            finally
            {
                _ = Interlocked.Decrement(ref waiterCount);
            }
        }

        /// <summary>
        /// Allocate a new entry in epoch table
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void ReserveEntryForThread(ref int entry)
        {
            if (Metadata.threadId == 0) // run once per thread for performance
            {
                Metadata.threadId = Environment.CurrentManagedThreadId;
                var code = (uint)Utility.Murmur3(Metadata.threadId);
                Metadata.startOffset1 = (ushort)(1 + (code % kTableSize));
                Metadata.startOffset2 = (ushort)(1 + ((code >> 16) % kTableSize));
            }

            if (TryAcquireEntry(ref entry))
                return;

            // Table is full, fall back to slow path with waiting
            ReserveEntryWait(ref entry);
        }

        /// <inheritdoc/>
        public override string ToString()
        {
            var sb = new System.Text.StringBuilder();
            sb.AppendLine($"CurrentEpoch: {CurrentEpoch}, SafeToReclaimEpoch: {SafeToReclaimEpoch}");

            var wc = waiterCount;
            bool disposed = (wc & kDisposedFlag) != 0;
            sb.AppendLine($"Waiters: {wc & ~kDisposedFlag}, Disposed: {disposed}");

            // Active epoch table entries
            sb.Append("Threads: [");
            bool first = true;
            for (int i = 1; i <= kTableSize; i++)
            {
                var e = *(tableAligned + i);
                if (e.threadId != 0)
                {
                    if (!first) sb.Append(", ");
                    sb.Append($"tid={e.threadId} epoch={e.localCurrentEpoch}");
                    first = false;
                }
            }
            sb.AppendLine(first ? "none]" : "]");

            // Drain list entries
            sb.Append("DrainList: [");
            first = true;
            for (var i = 0; i < kDrainListSize; i++)
            {
                var d = drainList[i];
                if (d.epoch != long.MaxValue)
                {
                    if (!first) sb.Append(", ");
                    sb.Append($"epoch={d.epoch} action={(d.action is null ? "null" : d.action.Method.Name)}");
                    first = false;
                }
            }
            sb.Append(first ? "none]" : "]");

            return sb.ToString();
        }

        #region User-word API

        /// <summary>
        /// Number of entries in the epoch table.
        /// </summary>
        public static int EntryCount => kTableSize;

        /// <summary>
        /// Claim a per-thread user-word slot. Returns the word index to pass to
        /// <see cref="ThisThreadUserWord(int)"/> and <see cref="GetMinUserWord(int)"/>.
        /// The column across all entries is initialized to <paramref name="initialValue"/>.
        /// After allocation, the application owns the slot contents — LightEpoch does not
        /// automatically reset slots on epoch Acquire/Release. Throws if all
        /// <see cref="MaxUserWords"/> slots are already claimed.
        /// </summary>
        /// <param name="initialValue">Value written to every entry's slot at allocation time.</param>
        /// <returns>Word index in the range <c>[0, <see cref="MaxUserWords"/>)</c>.</returns>
        public int AllocateUserWord(long initialValue)
        {
            while (true)
            {
                var mask = Volatile.Read(ref userWordMask);
                var idx = BitOperations.TrailingZeroCount(~mask);
                if (idx >= MaxUserWords)
                    throw new InvalidOperationException($"All {MaxUserWords} LightEpoch user-word slots are claimed.");

                // CAS to claim the slot. Only the winner proceeds to initialize.
                var newMask = mask | (1 << idx);
                if (Interlocked.CompareExchange(ref userWordMask, newMask, mask) != mask)
                    continue; // another thread modified the mask; retry

                // We exclusively own this slot — initialize the column across all entries.
                for (var i = 1; i <= kTableSize; i++)
                    Volatile.Write(ref UserWordRef(i, idx), initialValue);

                return idx;
            }
        }

        /// <summary>
        /// Release a previously claimed user-word slot. Caller is responsible for ensuring that no
        /// producer thread still holds or can still issue writes to the slot (e.g., by calling this
        /// only after subsystem quiescence / Dispose).
        /// </summary>
        public void ReleaseUserWord(int wordIndex)
        {
            if ((uint)wordIndex >= MaxUserWords)
                throw new ArgumentOutOfRangeException(nameof(wordIndex));
            while (true)
            {
                var mask = Volatile.Read(ref userWordMask);
                var newMask = mask & ~(1 << wordIndex);
                if (Interlocked.CompareExchange(ref userWordMask, newMask, mask) == mask)
                    return;
            }
        }

        /// <summary>
        /// Get a ref to the current thread's user-word slot. Caller MUST be inside epoch protection
        /// (<see cref="Resume"/> / before <see cref="Suspend"/>). Returns the same cache line that is
        /// already hot due to epoch Resume, so writes are essentially free.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ref long ThisThreadUserWord(int wordIndex)
        {
            Debug.Assert((uint)wordIndex < MaxUserWords, "Invalid user-word index");
            Debug.Assert(ThisInstanceProtected(), "ThisThreadUserWord must be called while epoch is protected");
            var entryIndex = Metadata.Entries.GetRef(instanceId);
            return ref UserWordRef(entryIndex, wordIndex);
        }

        /// <summary>
        /// Compute the minimum value of the user-word at <paramref name="wordIndex"/> across all epoch
        /// table entries, using a direct unsafe pointer walk.
        /// </summary>
        /// <param name="wordIndex">User-word slot index (0-based).</param>
        /// <returns>The minimum value observed across all entries.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetMinUserWord(int wordIndex)
        {
            Debug.Assert((uint)wordIndex < MaxUserWords, "Invalid user-word index");

            // Derive the base address from the actual Entry field layout via UserWordRef,
            // rather than hardcoding byte offsets. Entries occupy indices 1..kTableSize
            // (index 0 is kInvalidIndex and unused). Stride between entries is kCacheLineBytes.
            var min = long.MaxValue;
            var basePtr = (byte*)Unsafe.AsPointer(ref UserWordRef(1, wordIndex));
            var stride = kCacheLineBytes;
            int count = kTableSize;

            for (var i = 0; i < count; i++)
            {
                var v = Volatile.Read(ref Unsafe.AsRef<long>(basePtr + (long)i * stride));
                if (v < min) min = v;
            }
            return min;
        }

        /// <summary>
        /// Get a ref to the user word at <paramref name="wordIndex"/> for entry <paramref name="entryIndex"/>.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        ref long UserWordRef(int entryIndex, int wordIndex)
            => ref Unsafe.Add(ref (*(tableAligned + entryIndex)).userWord0, wordIndex);

        #endregion

        /// <summary>
        /// Epoch table entry (cache line size).
        /// Existing epoch fields occupy the first 16 bytes (localCurrentEpoch + threadId + 4 bytes padding).
        /// The remaining 48 bytes host <see cref="MaxUserWords"/> general-purpose per-thread <see cref="long"/> slots that
        /// subsystems can claim via <see cref="AllocateUserWord(long)"/>. This reuses the cache line that is already
        /// hot from epoch Resume/Suspend, so user-word access is essentially free compared to touching a separate
        /// data structure.
        /// </summary>
        [StructLayout(LayoutKind.Explicit, Size = kCacheLineBytes)]
        struct Entry
        {
            /// <summary>
            /// Thread-local value of epoch
            /// </summary>
            [FieldOffset(0)]
            public long localCurrentEpoch;

            /// <summary>
            /// ID of thread associated with this entry.
            /// </summary>
            [FieldOffset(8)]
            public int threadId;

            /// <summary>
            /// First user-word slot. Remaining <see cref="MaxUserWords"/> - 1 slots are contiguous after this
            /// field at 8-byte stride. Access via <c>Unsafe.Add(ref userWord0, wordIndex)</c>.
            /// </summary>
            [FieldOffset(16)]
            public long userWord0;

            [FieldOffset(24)]
            public long userWord1;

            [FieldOffset(32)]
            public long userWord2;

            [FieldOffset(40)]
            public long userWord3;

            [FieldOffset(48)]
            public long userWord4;

            [FieldOffset(56)]
            public long userWord5;

            public override string ToString() => $"lce = {localCurrentEpoch}, tid = {threadId}";
        }

        /// <summary>
        /// Pair of epoch and action to be executed
        /// </summary>
        /// <remarks>
        /// <para><see cref="epoch"/> also holds the slot's state: long.MaxValue when the slot is empty, long.MaxValue - 1 while a thread
        /// has claimed it, and otherwise the epoch that must be safe to reclaim before <see cref="action"/> runs. A thread claims a slot
        /// with a CAS on <see cref="epoch"/>, which gives it sole use of <see cref="action"/>, and ends its claim by storing a new
        /// <see cref="epoch"/>.</para>
        /// <para>That store must be a release store (<c>Volatile.Write</c>), after the thread's last read or write of <see cref="action"/>
        /// and of whatever the action refers to. With an ordinary store, a weakly ordered processor such as ARM64 may make the new epoch
        /// visible first; the next claimer could then run a stale or null action, or have its own action overwritten by the late store.
        /// The claiming CAS is a full fence, so the claimer sees everything the previous owner wrote before its release store.</para>
        /// </remarks>
        struct EpochActionPair
        {
            public long epoch;
            public Action action;

            public override readonly string ToString() => $"epoch = {epoch}, action = {(action is null ? "n/a" : action.Method.ToString())}";
        }
    }
}