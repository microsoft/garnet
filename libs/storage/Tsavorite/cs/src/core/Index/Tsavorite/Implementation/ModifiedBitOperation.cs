// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// Reset the modified bit for the key, under the shared bucket lock (a transactional session must already hold the lock).
        /// </summary>
        /// <remarks>
        /// In-place writers read the modified bit in their session functions and it is set after those return, both under the exclusive bucket lock.
        /// The lock here keeps the reset from landing between these two steps, where it would be undone.
        /// </remarks>
        internal OperationStatus InternalResetModified<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TKey key, TSessionFunctionsWrapper sessionFunctions)
            where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(epoch.ThisInstanceProtected());

            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(storeFunctions.GetKeyHashCode64(key));

            if (sessionFunctions.Ctx.phase == Phase.IN_PROGRESS_GROW)
                SplitBuckets(stackCtx.hei.hash);

            // Without an entry for the tag there is no record to reset.
            if (!FindTag(ref stackCtx.hei))
                return OperationStatus.SUCCESS;

            if (!TryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out var status))
                return status;
            try
            {
                // A newer record may have been added, or the entry elided and its slot reused, before we got the lock.
                // An empty slot looks like tag 0, and a tentative entry may be removed again, so neither counts as our entry.
                stackCtx.hei.SetToCurrent();
                if (stackCtx.hei.entry.word == 0 || stackCtx.hei.entry.Tentative || stackCtx.hei.entry.Tag != stackCtx.hei.tag)
                    return OperationStatus.RETRY_LATER;
                return InternalModifiedBitOperation(key, ref stackCtx.hei, out _, reset: true);
            }
            finally
            {
                EphemeralSUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
            }
        }

        /// <summary>
        /// Check whether the key is modified
        /// </summary>
        /// <param name="key">key of the record.</param>
        /// <param name="modifiedInfo">RecordInfo of the key for checkModified.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal OperationStatus InternalCheckModified<TKey>(TKey key, out RecordInfo modifiedInfo)
            where TKey : IKey, allows ref struct
        {
            Debug.Assert(epoch.ThisInstanceProtected());

            HashEntryInfo hei = new(storeFunctions.GetKeyHashCode64(key));
            _ = FindTag(ref hei);
            return InternalModifiedBitOperation(key, ref hei, out modifiedInfo, reset: false);
        }

        /// <summary>
        /// if reset is true it simply resets the modified bit for the key
        /// if reset is false it only checks whether the key is modified or not
        /// </summary>
        /// <param name="key">key of the record.</param>
        /// <param name="hei">Hash entry of the key.</param>
        /// <param name="modifiedInfo">RecordInfo of the key for checkModified.</param>
        /// <param name="reset">Operation Type, whether it is reset or check</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private OperationStatus InternalModifiedBitOperation<TKey>(TKey key, ref HashEntryInfo hei, out RecordInfo modifiedInfo, bool reset)
            where TKey : IKey, allows ref struct
        {
            #region Trace back for record in in-memory HybridLog
            var logicalAddress = hei.Address;

            if (logicalAddress >= hlogBase.HeadAddress)
            {
                var logRecord = hlog.CreateLogRecord(logicalAddress);
                if (logRecord.Info.Invalid || !storeFunctions.KeysEqual(key, logRecord))
                {
                    logicalAddress = logRecord.Info.PreviousAddress;
                    TraceBackForKeyMatch(key, logicalAddress, hlogBase.HeadAddress, out logicalAddress, out _);
                }
            }
            #endregion

            modifiedInfo = default;
            if (logicalAddress >= hlogBase.HeadAddress)
            {
                ref var recordInfo = ref LogRecord.GetInfoRef(hlogBase.GetPhysicalAddress(logicalAddress));
                if (reset)
                {
                    if (!recordInfo.TryResetModifiedAtomic())
                        return OperationStatus.RETRY_LATER;
                }
                else if (!recordInfo.Tombstone)
                    modifiedInfo = recordInfo;
                return OperationStatus.SUCCESS;
            }

            // If the record does not exist we return unmodified; if it is on the disk we return modified
            modifiedInfo.Modified = logicalAddress >= hlogBase.BeginAddress;

            // It is not in memory so we return success
            return OperationStatus.SUCCESS;
        }
    }
}