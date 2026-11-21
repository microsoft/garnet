// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SynchronizeEpoch<TInput, TOutput, TContext, TSessionFunctionsWrapper>(
            TsavoriteExecutionContext<TInput, TOutput, TContext> sessionCtx,
            ref OperationState<TInput, TOutput, TContext> operationState,
            TSessionFunctionsWrapper sessionFunctions)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            var version = sessionCtx.version;
            Debug.Assert(sessionCtx.version == version, $"sessionCtx.version ({sessionCtx.version}) should == version ({version})");
            Debug.Assert(sessionCtx.phase == Phase.PREPARE, $"sessionCtx.phase ({sessionCtx.phase}) should == Phase.PREPARE");
            InternalRefresh<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions);
            Debug.Assert(sessionCtx.version > version, $"sessionCtx.version ({sessionCtx.version}) should be > version ({version})");
        }

        /// <summary>
        /// Waits until the page holding <paramref name="address"/>, which is below HeadAddress, has been closed, refreshing the epoch while it waits.
        /// </summary>
        /// <returns>Whether it waited, and so refreshed the epoch. A caller that then uses the session's checkpoint phase or version must re-read
        /// them with InternalRefresh: while this thread refreshed, checkpoint transitions that wait for it may have passed.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool SpinWaitUntilClosed(long address)
        {
            // Unlike HeadAddress, ClosedUntilAddress is a high-water mark; a record that is == to ClosedUntilAddress has *not* been closed yet.
            if (address < hlogBase.ClosedUntilAddress)
                return false;
            do
            {
                Debug.Assert(address < hlogBase.HeadAddress, "expected address < hlog.HeadAddress");
                SpinWaitUntilClosedTestHook();  // Test only; compiled out of Release builds.
                epoch.ProtectAndDrain();
                Thread.Yield();
            }
            while (address >= hlogBase.ClosedUntilAddress);
            return true;
        }

        /// <summary>Test only, compiled out of Release builds: invokes <c>testOnSpinWaitUntilClosed</c>.</summary>
        [Conditional("DEBUG")]
        private void SpinWaitUntilClosedTestHook()
        {
#if DEBUG
            testOnSpinWaitUntilClosed?.Invoke();
#endif
        }

#if DEBUG
        /// <summary>Test only, DEBUG builds only: if set, <see cref="SpinWaitUntilClosed"/> invokes it under the epoch on each wait, before it refreshes
        /// the epoch, so a test can suspend the epoch itself and run work that waits for this thread, such as a checkpoint.</summary>
        internal System.Action testOnSpinWaitUntilClosed;
#endif

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void SpinWaitUntilRecordIsClosed(long logicalAddress, AllocatorBase<TStoreFunctions, TAllocator> log)
        {
            Debug.Assert(logicalAddress < log.HeadAddress, "SpinWaitUntilRecordIsClosed should not be called for addresses above HeadAddress");

            // The caller checks for logicalAddress < HeadAddress, so we must ProtectAndDrain at least once, even if logicalAddress >= ClosedUntilAddress.
            // Otherwise, let's say we have two OnPagesClosed operations in the epoch drainlist:
            //      old epoch: old HeadAddress -> [ClosedUntilAddress is somewhere in here] -> intermediate HeadAddress
            //      middle epoch: we hold this
            //      newer epoch: intermediate HeadAddress -> current HeadAddress
            // If we find the record above ClosedUntilAddress and return immediately, the caller will retry -- but we haven't given the second
            // OnPagesClosed a chance to run and we're holding an epoch below it, so the caller will again see logicalAddress < HeadAddress... forever.
            // However, we don't want the caller to check for logicalAddress < ClosedUntilAddress instead of HeadAddress; this allows races where
            // lock are split between the record and the LockTable:
            //      lock -> eviction to lock table -> unlock -> ClosedUntilAddress updated
            // So the caller has to check for logicalAddress < HeadAddress and we have to run this loop at least once.
            while (true)
            {
                epoch.ProtectAndDrain();
                Thread.Yield();

                // Unlike HeadAddress, ClosedUntilAddress is a high-water mark; a record that is == to ClosedUntilAddress has *not* been closed yet.
                if (logicalAddress < log.ClosedUntilAddress)
                    break;

                // Note: We cannot jump out here if the Lock Table contains the key, because it may be an older version of the record.
            }
        }
    }
}