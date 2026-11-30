// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Threading;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Scans run by a dynamic procedure invocation: the store's cursor scan, under a lock policy that knows the
    /// invocation's own locks and bounds every wait for somebody else's.
    /// </summary>
    internal sealed unsafe partial class DynamicInvocation
    {
        /// <summary>
        /// The scan lock policy of this invocation: a bucket the invocation holds exclusively is read without a latch
        /// (the scan would otherwise wait for its own lock), and the wait for a latch another party holds ends at the
        /// lock wait timeout, like every other wait an invocation makes while it holds locks.
        /// </summary>
        sealed class InvocationScanPolicy : ScanLockPolicy
        {
            readonly DynamicInvocation invocation;
            long deadline;

            public bool GaveUp;

            public InvocationScanPolicy(DynamicInvocation invocation)
            {
                this.invocation = invocation;
            }

            public void Begin(TimeSpan timeout, bool unbounded)
            {
                GaveUp = false;
                deadline = unbounded ? long.MaxValue : Environment.TickCount64 + Math.Max(1, (long)Math.Ceiling(timeout.TotalMilliseconds));
            }

            public override bool IsHeld(long bucketIndex)
                => invocation.ledger.TryGetValue(bucketIndex, out var held) && held.Mode == LockType.Exclusive;

            public override bool GiveUp()
            {
                if (Environment.TickCount64 < deadline)
                {
                    _ = Thread.Yield();
                    return false;
                }
                GaveUp = true;
                return true;
            }
        }

        InvocationScanPolicy scanPolicy;

        /// <summary>
        /// Scans are weakly consistent (no snapshot; a key can be missed or seen twice while it is written), so a
        /// frame whose replay re-runs its body cannot use them.
        /// </summary>
        void BeginScan(string what)
        {
            if (!active)
                throw new InvalidOperationException("A scan requires a running dynamic procedure invocation");
            RefuseIfVerbatim(what);
            PreCall();
        }

        void EndScan(InvocationScanPolicy policy)
        {
            if (!policy.GaveUp)
                return;

            // A latch stayed unavailable for the whole wait timeout: a conflict, as for a key.
            if (!dirty && reRunnable && !joined)
            {
                aborted = true;
                throw DynamicAttemptAbortedException.Instance;
            }

            if (frame != null)
                _ = Interlocked.Increment(ref frame.BusyErrors);
            RecordOutcome(DynamicOutcome.Busy, null);
            throw new DynamicBusyException(DynamicBusyReason.KeyConflict);
        }

        InvocationScanPolicy InstallScanPolicy(out ScanLockPolicy previous)
        {
            var policy = scanPolicy ??= new InvocationScanPolicy(this);
            policy.Begin(WaitTimeout, unbounded: replaying);
            previous = ScanLockPolicy.Current;
            ScanLockPolicy.Current = policy;
            return policy;
        }

        /// <summary>
        /// One batch of the keyspace scan, as <c>SCAN</c>: up to <paramref name="count"/> keys that match
        /// <paramref name="pattern"/> (and <paramref name="type"/>, if given), and the cursor of the next batch (0 at
        /// the end). The keys are not locked.
        /// </summary>
        internal void Scan(PinnedSpanByte pattern, long cursor, long count, ReadOnlySpan<byte> type, List<byte[]> keys, out long nextCursor)
        {
            BeginScan("SCAN");

            var allKeys = pattern.Length == 0 || (pattern.Length == 1 && *pattern.ToPointer() == (byte)'*');
            var policy = InstallScanPolicy(out var previous);
            try
            {
                _ = session.storageSession.DbScan(pattern, allKeys, cursor, out nextCursor, out var batch, count, type);
                keys.AddRange(batch);
            }
            finally
            {
                ScanLockPolicy.Current = previous;
            }

            EndScan(policy);
        }

        /// <summary>Every key that matches <paramref name="pattern"/>, as <c>KEYS</c>: the scan run to its end.</summary>
        internal List<byte[]> ScanKeys(PinnedSpanByte pattern)
        {
            var keys = new List<byte[]>();
            long cursor = 0;
            do
            {
                Scan(pattern, cursor, 1024, default, keys, out cursor);
            }
            while (cursor != 0);
            return keys;
        }

        /// <summary>The number of keys, as <c>DBSIZE</c>.</summary>
        internal long ScanDbSize()
        {
            BeginScan("DBSIZE");

            long size;
            var policy = InstallScanPolicy(out var previous);
            try
            {
                size = session.storageSession.DbSize();
            }
            finally
            {
                ScanLockPolicy.Current = previous;
            }

            EndScan(policy);
            return size;
        }
    }
}