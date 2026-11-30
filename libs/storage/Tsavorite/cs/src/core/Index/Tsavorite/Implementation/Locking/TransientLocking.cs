// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                                    ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx,
                                    out OperationStatus status)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (sessionFunctions.TryLockEphemeralExclusive(ref stackCtx))
            {
                status = OperationStatus.SUCCESS;
                return true;
            }
            status = OperationStatus.RETRY_LATER;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void EphemeralXUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                                    ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (stackCtx.recSrc.HasEphemeralXLock)
                sessionFunctions.UnlockEphemeralExclusive(ref stackCtx);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                                    ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx,
                                    out OperationStatus status)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (sessionFunctions.TryLockEphemeralShared(ref stackCtx))
            {
                status = OperationStatus.SUCCESS;
                return true;
            }
            status = OperationStatus.RETRY_LATER;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static void EphemeralSUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                                    ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (stackCtx.recSrc.HasEphemeralSLock)
                sessionFunctions.UnlockEphemeralShared(ref stackCtx);
        }

        /// <summary>
        /// Take the transient shared latch a scan holds while it reads a record. Returns false, with no latch held, if the
        /// scanning thread's <see cref="ScanLockPolicy"/> gave up waiting for it; the scan must then stop before the record.
        /// Returns true with no latch held when the policy says the thread's own transaction holds the bucket exclusively.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool LockForScan<TKey>(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, TKey key)
            where TKey : IKey, allows ref struct
        {
            Debug.Assert(!stackCtx.recSrc.HasLock, $"Should not call LockForScan if recSrc already has a lock ({stackCtx.recSrc.LockStateString()})");

            // This will always be an Ephemeral lock as it is not session-based
            stackCtx = new(storeFunctions.GetKeyHashCode64(key));
            _ = FindTag(ref stackCtx.hei);
            stackCtx.SetRecordSourceToHashEntry(hlogBase);

            if (LockTable.TryLockShared(ref stackCtx.hei))
            {
                stackCtx.recSrc.SetHasEphemeralSLock();
                return true;
            }

            return LockForScanContended(ref stackCtx);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        bool LockForScanContended(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            var policy = ScanLockPolicy.Current;
            if (policy != null && policy.IsHeld(LockTable.GetBucketIndex(stackCtx.hei.hash)))
                return true;

            while (true)
            {
                epoch.ProtectAndDrain();
                if (LockTable.TryLockShared(ref stackCtx.hei))
                {
                    stackCtx.recSrc.SetHasEphemeralSLock();
                    return true;
                }
                if (policy != null && policy.GiveUp())
                    return false;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void UnlockForScan(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            if (stackCtx.recSrc.HasEphemeralSLock)
            {
                LockTable.UnlockShared(ref stackCtx.hei);
                stackCtx.recSrc.ClearHasEphemeralSLock();
            }
        }
    }
}