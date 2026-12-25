// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{

    sealed partial class StorageSession : IDisposable
    {
        /// <summary>
        /// GET a value in the unified store context (value is serialized to the <see cref="UnifiedOutput"/>'s <see cref="SpanByteAndMemory"/>).
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <param name="key"></param>
        /// <param name="input"></param>
        /// <param name="output"></param>
        /// <param name="context"></param>
        /// <returns></returns>
        public GarnetStatus GET<TUnifiedContext>(PinnedSpanByte key, ref UnifiedInput input, ref UnifiedOutput output, ref TUnifiedContext context)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
        {
            long ctx = default;
            var status = context.Read((FixedSpanByteKey)key, ref input, ref output, ctx);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForUnifiedStoreSession(ref status, ref output, ref context);
                StopPendingMetrics();
            }

            if (status.Found)
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
            incr_session_notfound();
            return GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// SET a log record in the unified store context.
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <typeparam name="TSourceLogRecord"></typeparam>
        /// <param name="srcLogRecord">The log record</param>
        /// <param name="unifiedContext">Basic unifiedContext for the unified store.</param>
        /// <returns></returns>
        public GarnetStatus SET<TUnifiedContext, TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref TUnifiedContext unifiedContext)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
            where TSourceLogRecord : ISourceLogRecord
        {
            if (srcLogRecord.HasNamespace)
            {
                // The record is the composite key; its key bytes alone omit the namespace.
                _ = unifiedContext.Upsert(in srcLogRecord);
                return GarnetStatus.OK;
            }

            UnifiedInput input = default;
            return SET(srcLogRecord.Key, ref input, in srcLogRecord, ref unifiedContext);
        }

        /// <summary>
        /// SET a log record in the unified store context.
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <typeparam name="TSourceLogRecord"></typeparam>
        /// <param name="key">The key to override the one in <paramref name="srcLogRecord"/>, e.g. if from RENAME.</param>
        /// <param name="input"></param>
        /// <param name="srcLogRecord">The log record</param>
        /// <param name="unifiedContext">Basic unifiedContext for the unified store.</param>
        /// <returns></returns>
        public GarnetStatus SET<TUnifiedContext, TSourceLogRecord>(ReadOnlySpan<byte> key, ref UnifiedInput input, in TSourceLogRecord srcLogRecord, ref TUnifiedContext unifiedContext)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
            where TSourceLogRecord : ISourceLogRecord
        {
            if (!srcLogRecord.DataHeader.ValueIsObject && srcLogRecord.RecordType == 0)
            {
                // Zero explicitly clears an existing ETag during replay.
                var recordInput = new UnifiedInput(RespCommand.SET, RespInputFlags.HasEtag, srcLogRecord.Expiration)
                {
                    arg2 = srcLogRecord.ETag
                };
                _ = unifiedContext.Upsert((FixedSpanByteKey)key, ref recordInput, in srcLogRecord);
            }
            else
                _ = unifiedContext.Upsert((FixedSpanByteKey)key, ref input, in srcLogRecord);
            return GarnetStatus.OK;
        }

        /// <summary>
        /// Checks if a key exists in the unified store context.
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <param name="key">The name of the key to use in the operation</param>
        /// <param name="unifiedContext">Basic unifiedContext for the unified store.</param>
        /// <returns></returns>
        public GarnetStatus EXISTS<TUnifiedContext>(PinnedSpanByte key, ref TUnifiedContext unifiedContext)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
        {
            // Prepare input
            var input = new UnifiedInput(RespCommand.EXISTS);

            // Prepare UnifiedOutput output
            var output = new UnifiedOutput();

            // The value is not needed, so avoid copying it to the log tail (and any backing files) just before it is deleted
            var readOptions = new ReadOptions { CopyOptions = ReadCopyOptions.None };
            var status = unifiedContext.Read((FixedSpanByteKey)key, ref input, ref output, ref readOptions);

            if (status.IsPending)
                CompletePendingForUnifiedStoreSession(ref status, ref output, ref unifiedContext);

            return status.Found ? GarnetStatus.OK : GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// Deletes a key from the unified store context.
        /// </summary>
        /// <param name="key">The name of the key to use in the operation</param>
        /// <param name="unifiedContext">Basic unifiedContext for the unified store.</param>
        /// <returns></returns>
        public GarnetStatus DELETE<TUnifiedContext>(PinnedSpanByte key, ref TUnifiedContext unifiedContext)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = unifiedContext.Delete((FixedSpanByteKey)key);

            Debug.Assert(!status.IsPending);

            // An expired record is physically deleted but is logically absent, so it is reported as not found
            return status.Found && !status.IsExpired ? GarnetStatus.OK : GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// Deletes a key if it is in memory and expired.
        /// </summary>
        /// <param name="key">The name of the key to use in the operation</param>
        /// <param name="unifiedContext">Basic unifiedContext for the unified store.</param>
        /// <returns></returns>
        public GarnetStatus DELIFEXPIM<TUnifiedContext>(PinnedSpanByte key, ref TUnifiedContext unifiedContext)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long,
                UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var input = new UnifiedInput(RespCommand.DELIFEXPIM);
            var status = unifiedContext.RMW((FixedSpanByteKey)key, ref input);
            return status.Found ? GarnetStatus.OK : GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// Set a timeout on key
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <param name="key">The key to set the timeout on.</param>
        /// <param name="expiryMs">Milliseconds value for the timeout, formatted as ASCII digits.</param>
        /// <param name="timeoutSet">True when the timeout was properly set.</param>
        /// <param name="error">True when <paramref name="expiryMs"/> is not an integer or gives an unrepresentable expiration time; the key is unchanged.</param>
        /// <param name="expireOption">>Flags to use for the operation.</param>
        /// <param name="unifiedContext">Basic context for the unified store.</param>
        /// <returns></returns>
        public unsafe GarnetStatus EXPIRE<TUnifiedContext>(PinnedSpanByte key, PinnedSpanByte expiryMs, out bool timeoutSet, out bool error, ExpireOption expireOption, ref TUnifiedContext unifiedContext)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
        {
            if (!NumUtils.TryReadInt64(expiryMs.Length, expiryMs.ToPointer(), out var milliseconds))
            {
                timeoutSet = false;
                error = true;
                return GarnetStatus.OK;
            }

            return EXPIRE(key, milliseconds, out timeoutSet, out error, expireOption, ref unifiedContext, RespCommand.PEXPIRE);
        }

        /// <summary>
        /// Set a timeout on key using absolute Unix timestamp (seconds since January 1, 1970).
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <param name="key">The key to set the timeout on.</param>
        /// <param name="expiryTimestamp">Absolute Unix timestamp</param>
        /// <param name="timeoutSet">True when the timeout was properly set.</param>
        /// <param name="error">True when <paramref name="expiryTimestamp"/> is not a representable time; the key is unchanged.</param>
        /// <param name="expireOption">Flags to use for the operation.</param>
        /// <param name="unifiedContext">Basic context for the unified store.</param>
        /// <param name="milliseconds">When true, <paramref name="expiryTimestamp"/> is treated as milliseconds else seconds</param>
        /// <returns>Return GarnetStatus.OK when key found, else GarnetStatus.NOTFOUND</returns>
        public unsafe GarnetStatus EXPIREAT<TUnifiedContext>(PinnedSpanByte key, long expiryTimestamp, out bool timeoutSet, out bool error, ExpireOption expireOption, ref TUnifiedContext unifiedContext, bool milliseconds = false)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
            => EXPIRE(key, expiryTimestamp, out timeoutSet, out error, expireOption, ref unifiedContext, milliseconds ? RespCommand.PEXPIREAT : RespCommand.EXPIREAT);

        /// <summary>
        /// Set a timeout on key, to millisecond precision.
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <param name="key">The key to set the timeout on.</param>
        /// <param name="expiry">The timespan value to set the expiration for.</param>
        /// <param name="timeoutSet">True when the timeout was properly set.</param>
        /// <param name="error">True when <paramref name="expiry"/> gives an unrepresentable expiration time; the key is unchanged.</param>
        /// <param name="expireOption">Flags to use for the operation.</param>
        /// <param name="unifiedContext">Basic context for the unified store.</param>
        /// <returns>Return GarnetStatus.OK when key found, else GarnetStatus.NOTFOUND</returns>
        public unsafe GarnetStatus EXPIRE<TUnifiedContext>(PinnedSpanByte key, TimeSpan expiry, out bool timeoutSet, out bool error, ExpireOption expireOption, ref TUnifiedContext unifiedContext)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
            // Whole seconds would turn a timeout of less than a second into immediate expiration
            => EXPIRE(key, expiry.Ticks / TimeSpan.TicksPerMillisecond, out timeoutSet, out error, expireOption, ref unifiedContext, RespCommand.PEXPIRE);

        /// <summary>
        /// Set a timeout on key.
        /// </summary>
        /// <typeparam name="TUnifiedContext"></typeparam>
        /// <param name="key">The key to set the timeout on.</param>
        /// <param name="expiration">The timespan value to set the expiration for.</param>
        /// <param name="timeoutSet">True when the timeout was properly set.</param>
        /// <param name="error">True when <paramref name="expiration"/> gives an unrepresentable expiration time; the key is unchanged.</param>
        /// <param name="expireOption">Flags to use for the operation.</param>
        /// <param name="unifiedContext">Basic context for the main store</param>
        /// <param name="respCommand">The current RESP command</param>
        /// <returns></returns>
        public unsafe GarnetStatus EXPIRE<TUnifiedContext>(PinnedSpanByte key, long expiration, out bool timeoutSet, out bool error, ExpireOption expireOption, ref TUnifiedContext unifiedContext, RespCommand respCommand)
            where TUnifiedContext : ITsavoriteContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator>
        {
            // CopyDefaultResp writes the reply into this buffer only when the buffer is strictly larger than the reply
            Span<byte> rmwOutput = stackalloc byte[8];
            var unifiedOutput = new UnifiedOutput(SpanByteAndMemory.FromPinnedSpan(rmwOutput));

            // Convert to expiration time in ticks, rejecting values that would overflow the representable date range
            long expirationTimeInTicks;
            var isValidExpiration = respCommand switch
            {
                RespCommand.EXPIRE => ConvertUtils.TryRelativeSecondsToTicks(expiration, out expirationTimeInTicks),
                RespCommand.PEXPIRE => ConvertUtils.TryRelativeMillisecondsToTicks(expiration, out expirationTimeInTicks),
                RespCommand.EXPIREAT => ConvertUtils.TryUnixTimestampInSecondsToTicks(expiration, out expirationTimeInTicks),
                _ => ConvertUtils.TryUnixTimestampInMillisecondsToTicks(expiration, out expirationTimeInTicks)
            };

            if (!isValidExpiration)
            {
                timeoutSet = false;
                error = true;
                return GarnetStatus.OK;
            }

            error = false;
            var expirationWithOption = new ExpirationWithOption(expirationTimeInTicks, expireOption);

            var input = new UnifiedInput(RespCommand.EXPIRE, arg1: expirationWithOption.Word);
            var status = unifiedContext.RMW((FixedSpanByteKey)key, ref input, ref unifiedOutput);

            if (status.IsPending)
                CompletePendingForUnifiedStoreSession(ref status, ref unifiedOutput, ref unifiedContext);

            timeoutSet = status.Found &&
                         unifiedOutput.SpanByteAndMemory.ReadOnlySpan.EqualsUpperCaseSpanIgnoringCase(CmdStrings.RESP_RETURN_VAL_1);

            return status.Found ? GarnetStatus.OK : GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// RENAME a key in the unified store context
        /// </summary>
        /// <param name="oldKeySlice">The key to rename</param>
        /// <param name="newKeySlice">The new key name</param>
        /// <returns></returns>
        public unsafe GarnetStatus RENAME(PinnedSpanByte oldKeySlice, PinnedSpanByte newKeySlice)
            => RENAME(oldKeySlice, newKeySlice, false, out _);

        /// <summary>
        /// RENAME a key in the unified store context - if the new key does not exist
        /// </summary>
        /// <param name="oldKeySlice">The key to rename</param>
        /// <param name="newKeySlice">The new key name</param>
        /// <param name="result">Number of renamed records</param>
        /// <returns></returns>
        public unsafe GarnetStatus RENAMENX(PinnedSpanByte oldKeySlice, PinnedSpanByte newKeySlice, out int result)
            => RENAME(oldKeySlice, newKeySlice, true, out result);

        /// <summary>
        /// RENAME a key in the unified store context
        /// </summary>
        /// <param name="oldKeySlice">The key to rename</param>
        /// <param name="newKeySlice">The new key name</param>
        /// <param name="isNX">If true, rename only if the new key does not exist</param>
        /// <param name="result">Number of renamed records</param>
        /// <returns></returns>
        private unsafe GarnetStatus RENAME(PinnedSpanByte oldKeySlice, PinnedSpanByte newKeySlice, bool isNX, out int result)
        {
            result = -1;

            // Note: RespServerSession.CanServeSlot has already verified the keys are in the same slot

            // Use transaction to prevent modifications to old and new keys while rename is in progress
            //
            // If we're already in a transaction, we get that for free
            var createTransaction = false;
            if (txnManager.state != TxnState.Running)
            {
                createTransaction = true;
                txnManager.AddTransactionStoreTypes(TransactionStoreTypes.Main | TransactionStoreTypes.Object);
                txnManager.SaveKeyEntryToLock(oldKeySlice, LockType.Exclusive);
                txnManager.SaveKeyEntryToLock(newKeySlice, LockType.Exclusive);
                _ = txnManager.Run(true);
            }

            // Vector Sets complicate renames, there are 4 cases to consider:
            //  1. old and new key are NOT Vector Sets
            //     * We can copy old's record into new and then delete old
            //  2. old IS a Vector Set and new IS NOT a Vector Set
            //     * We mark old with suppress cleanup before we copy it into new key,
            //       then delete after the rename
            //  3. old IS NOT a Vector Set and new IS a Vector Set
            //     * We must explicitly delete new before copying old into new
            //       and then delete old
            //  4. old IS a Vector Set and new IS a Vector Set
            //     * First we perform an explicit delete of new (like in #3)
            //       then we do a suppress cleanup + copy as in #2
            //
            // One final subtlety: if the RecordType changes between old and new, we must
            // DELETE new before SET'ing no matter what

            var context = txnManager.UnifiedTransactionalContext;
            var oldKey = oldKeySlice;
            var newKey = newKeySlice;

            var oldOutput = new UnifiedOutput();
            var newOutput = new UnifiedOutput();
            try
            {
                // UnifiedInput needs to know the keys involved for AOF purposes
                SessionParseState toRecord = new();
                toRecord.InitializeWithArguments(oldKey, newKeySlice);
                UnifiedInput input = new(RespCommand.RENAME, ref toRecord);

                // Check if old key exists
                var oldStatus = GET(oldKey, ref input, ref oldOutput, ref context);
                if (oldStatus != GarnetStatus.OK)
                {
                    return oldStatus;
                }

                // Check if new key exists.
                var newStatus = GET(newKey, ref input, ref newOutput, ref context);

                var newExists = newStatus != GarnetStatus.NOTFOUND;
                if (isNX && newExists)
                {
                    result = 0;             // This is the "oldkey was found" return
                    return GarnetStatus.OK;
                }

                // Short circuit if keys are the same now that we've validated both keys
                if (oldKeySlice.ReadOnlySpan.SequenceEqual(newKeySlice.ReadOnlySpan))
                {
                    result = 1;
                    return GarnetStatus.OK;
                }

                bool newIsVectorSet;
                if (newExists)
                {
                    fixed (byte* recordPtr = newOutput.SpanByteAndMemory.ReadOnlySpan)
                    {
                        // We have a record in in-memory, unserialized format, with its objects (if any) resolved to the TransientObjectIdMap.
                        var logRecord = new LogRecord(recordPtr, functionsState.transientObjectIdMap);

                        newIsVectorSet = logRecord.RecordType == VectorManager.RecordType;
                    }
                }
                else
                {
                    newIsVectorSet = false;
                }

                fixed (byte* recordPtr = oldOutput.SpanByteAndMemory.ReadOnlySpan)
                {
                    // We have a record in in-memory, unserialized format, with its objects (if any) resolved to the TransientObjectIdMap.
                    var logRecord = new LogRecord(recordPtr, functionsState.transientObjectIdMap);

                    var oldIsVectorSet = logRecord.RecordType == VectorManager.RecordType;

                    var needDeleteNewKey =
                        newIsVectorSet ||
                        (newExists && newIsVectorSet != oldIsVectorSet);

                    if (needDeleteNewKey)
                    {
                        // Case #3 or #4 - new key is a Vector Set and needs to be explicitly deleted
                        // OR
                        // The RecordType is changing, and so we can't just copy values and optionals over
                        _ = DELETE(newKey, ref context);
                    }

                    var suppressedCleanup = false;

                    if (oldIsVectorSet)
                    {
                        // Case #2 or #4 - old key is a Vector Set, so suppress cleanups on the coming delete
                        VectorManager.MarkSuppressCleanup(oldKey, ref stringTransactionalContext);
                        suppressedCleanup = true;
                    }

                    // Pass record type for the new record in - this is necessary for AOF replay
                    input.arg1 = oldIsVectorSet ? VectorManager.RecordType : 0;

                    // Copy old record into new key - this happens in all 4 cases
                    var copyStatus = SET(newKey, ref input, in logRecord, ref context);
                    if (copyStatus == GarnetStatus.OK)
                    {
                        result = 1;

                        if (oldIsVectorSet)
                        {
                            // Update hash slot after rename occurs - in cluster mode this is a no-op
                            // but in single node mode this data does need to be synced
                            functionsState.vectorManager.UpdateHashSlot(oldKey, newKey, logRecord.ValueSpan, ref vectorBasicContext);
                        }

                        if (logRecord.DataHeader.HasExpiration)
                        {
                            _ = EXPIREAT(newKey, ConvertUtils.UnixTimeInMillisecondsFromTicks(logRecord.Expiration), out var timeoutSet, out _, ExpireOption.None, ref context, milliseconds: true);

                            if (!timeoutSet)
                            {
                                // Record _expired_ during rename, so force a delete
                                _ = DELETE(newKey, ref context);
                            }
                        }

                        // Delete the old key
                        _ = DELETE(oldKey, ref context);
                        return GarnetStatus.OK;
                    }

                    // If set failed for whatever reason, attempt to recover
                    if (suppressedCleanup)
                    {
                        VectorManager.ClearSuppressCleanup(oldKey, ref stringTransactionalContext);
                    }
                }
            }
            finally
            {
                if (createTransaction)
                {
                    txnManager.Commit(true);
                }

                DisposeRenameOutput(ref oldOutput);
                DisposeRenameOutput(ref newOutput);
            }

            return GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// Dispose the output of a <see cref="RespCommand.RENAME"/> read. It holds a copy of the record, which owns its Ids in the
        /// transient object map; they have to be freed, or the map keeps the objects alive.
        /// </summary>
        internal unsafe void DisposeRenameOutput(ref UnifiedOutput output)
        {
            if (!output.SpanByteAndMemory.IsSpanByte && output.SpanByteAndMemory.Memory is not null)
            {
                fixed (byte* recordPtr = output.SpanByteAndMemory.ReadOnlySpan)
                    new LogRecord(recordPtr, functionsState.transientObjectIdMap).Dispose();
            }

            output.Dispose();
        }
    }
}