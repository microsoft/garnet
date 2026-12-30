// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    sealed partial class StorageSession : IDisposable
    {
        public GarnetStatus GET<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            long ctx = default;
            var status = context.Read((FixedSpanByteKey)key, ref input, ref output, ctx);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref output, ref context);
                StopPendingMetrics();
            }

            if (status.Found)
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
            else if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else
            {
                incr_session_notfound();
                return GarnetStatus.NOTFOUND;
            }
        }

        public unsafe GarnetStatus ReadWithUnsafeContext<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, long localHeadAddress, long localReadCacheHeadAddress, out bool epochChanged, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>, IUnsafeContext
        {
            epochChanged = false;
            var status = context.Read((FixedSpanByteKey)key, ref Unsafe.AsRef(in input), ref output, userContext: default);

            if (status.IsPending)
            {
                // Keep the epoch: CompletePending on an unsafe context requires it, and suspends and resumes it
                // around the wait for the I/O. Every return from this method leaves the caller protected.
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref output, ref context);
                StopPendingMetrics();
                // If either the main-log head or the read-cache head advanced while we waited on
                // pending I/O, any log/read-cache pointers captured by previous reads in this loop
                // may now reference evicted pages. Tell the caller to re-read all sources from
                // scratch. (Synchronously-returned reads can have pointers into either log.)
                if (context.Session.HeadAddress != localHeadAddress
                    || context.Session.ReadCacheHeadAddress != localReadCacheHeadAddress)
                {
                    epochChanged = true;
                }
            }


            if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else if (status.NotFound)
            {
                incr_session_notfound();
                return GarnetStatus.NOTFOUND;
            }
            else
            {
                incr_session_found();
            }

            return GarnetStatus.OK;
        }

        public unsafe GarnetStatus GET<TStringContext>(PinnedSpanByte key, out PinnedSpanByte value, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var input = new StringInput(RespCommand.GET);
            value = default;

            var _output = new StringOutput(new SpanByteAndMemory { SpanByte = scratchBufferAllocator.ViewRemainingArgSlice() });

            var ret = GET(key, ref input, ref _output, ref context);
            if (ret == GarnetStatus.OK)
            {
                if (!_output.SpanByteAndMemory.IsSpanByte)
                {
                    // Output overflowed to heap Memory — copy to SBA and dispose
                    value = scratchBufferAllocator.CreateArgSlice(_output.SpanByteAndMemory.ReadOnlySpan);
                    _output.SpanByteAndMemory.Memory.Dispose();
                }
                else
                {
                    // Output fit in SBA's remaining space — just claim it (zero copy)
                    value = scratchBufferAllocator.CreateArgSlice(_output.SpanByteAndMemory.Length);
                }
            }
            return ret;
        }

        public unsafe GarnetStatus GET<TStringContext>(PinnedSpanByte key, out MemoryResult<byte> value, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var input = new StringInput(RespCommand.GET);

            var _output = new StringOutput();

            var ret = GET(key, ref input, ref _output, ref context);
            value = new MemoryResult<byte>(_output.SpanByteAndMemory.Memory, _output.SpanByteAndMemory.Length);
            return ret;
        }

        public GarnetStatus GET<TObjectContext>(PinnedSpanByte key, out ObjectOutput output, ref TObjectContext objectContext)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            ObjectInput input = default;
            output = default;
            var status = objectContext.Read((FixedSpanByteKey)key, ref input, ref output, userContext: default);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForObjectStoreSession(ref status, ref output, ref objectContext);
                StopPendingMetrics();
            }

            if (status.Found)
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
            else if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else
            {
                incr_session_notfound();
                return GarnetStatus.NOTFOUND;
            }
        }

        public unsafe GarnetStatus GETEX<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = context.RMW((FixedSpanByteKey)key, ref input, ref output);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref output, ref context);
                StopPendingMetrics();
            }

            if (status.Found)
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
            else if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else
            {
                incr_session_notfound();
                return GarnetStatus.NOTFOUND;
            }
        }

        /// <summary>
        /// GETDEL command - Gets the value corresponding to the given key and deletes the key.
        /// </summary>
        /// <param name="key">The key to get the value for.</param>
        /// <param name="output">Span to allocate the output of the operation</param>
        /// <param name="context">Basic Context of the store</param>
        /// <returns> Operation status </returns>
        public unsafe GarnetStatus GETDEL<TStringContext>(PinnedSpanByte key, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var input = new StringInput(RespCommand.GETDEL);

            var status = context.RMW((FixedSpanByteKey)key, ref input, ref output);

            if (status.IsPending)
                CompletePendingForSession(ref status, ref output, ref context);

            if (status.Found)
            {
                return GarnetStatus.OK;
            }
            else if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else
            {
                return GarnetStatus.NOTFOUND;
            }
        }

        public unsafe GarnetStatus GETRANGE<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = context.Read((FixedSpanByteKey)key, ref input, ref output);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref output, ref context);
                StopPendingMetrics();
            }

            if (status.Found)
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
            else if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else
            {
                incr_session_notfound();
                return GarnetStatus.NOTFOUND;
            }
        }

        public GarnetStatus SET<TStringContext>(PinnedSpanByte key, PinnedSpanByte value, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = context.Upsert((FixedSpanByteKey)key, value.ReadOnlySpan);
            return status.IsWrongType ? GarnetStatus.WRONGTYPE : GarnetStatus.OK;
        }

        public GarnetStatus SET<TStringContext>(PinnedSpanByte key, ref StringInput input, PinnedSpanByte value, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var output = new StringOutput();
            var status = context.Upsert((FixedSpanByteKey)key, ref input, value.ReadOnlySpan, ref output);
            return status.IsWrongType ? GarnetStatus.WRONGTYPE : GarnetStatus.OK;
        }

        public unsafe GarnetStatus SET_Conditional<TStringContext>(PinnedSpanByte key, ref StringInput input, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            byte* pbOutput = stackalloc byte[8];
            var o = StringOutput.FromPinnedPointer(pbOutput, 8);

            var status = context.RMW((FixedSpanByteKey)key, ref input, ref o);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref o, ref context);
                StopPendingMetrics();
            }

            if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else if (status.NotFound)
            {
                incr_session_notfound();
                return GarnetStatus.NOTFOUND;
            }
            else
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
        }


        public unsafe GarnetStatus DEL_Conditional<TStringContext>(PinnedSpanByte key, ref StringInput input, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            Debug.Assert(input.header.cmd is RespCommand.DELIFGREATER);

            Span<byte> outputSpan = stackalloc byte[8];
            var output = StringOutput.FromPinnedSpan(outputSpan);
            var status = context.RMW((FixedSpanByteKey)key, ref input, ref output);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref output, ref context);
                StopPendingMetrics();
            }

            // Deletions in RMW are done by expiring the record, so expiration of a record that was found indicates success;
            // a record that had already expired was not found.
            if (status.Found && status.IsExpired)
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
            else
            {
                if (status.NotFound)
                    incr_session_notfound();

                return GarnetStatus.NOTFOUND;
            }
        }

        public GarnetStatus DIGEST<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            Debug.Assert(input.header.cmd == RespCommand.DIGEST);
            return GET(key, ref input, ref output, ref context);
        }

        public GarnetStatus DELETE_Conditional<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            Debug.Assert(input.header.cmd is RespCommand.DELIFEQ or RespCommand.DELEX);
            return SET_Conditional(key, ref input, ref output, ref context);
        }

        public unsafe GarnetStatus SET_Conditional<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = context.RMW((FixedSpanByteKey)key, ref input, ref output);

            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref output, ref context);
                StopPendingMetrics();
            }

            if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }
            else if (status.NotFound)
            {
                incr_session_notfound();
                return GarnetStatus.NOTFOUND;
            }
            else
            {
                incr_session_found();
                return GarnetStatus.OK;
            }
        }

        internal GarnetStatus MSET_Conditional<TStringContext>(ref StringInput input, ref TStringContext ctx)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var error = false;
            var count = input.parseState.Count;

            var createTransaction = false;
            if (txnManager.state != TxnState.Running)
            {
                createTransaction = true;
                for (var i = 0; i < count; i += 2)
                {
                    var srcKey = input.parseState.GetArgSliceByRef(i);
                    txnManager.AddTransactionStoreTypes(TransactionStoreTypes.Main | TransactionStoreTypes.Unified);
                    txnManager.SaveKeyEntryToLock(srcKey, LockType.Exclusive);
                }
                txnManager.Run(true);
            }

            var context = txnManager.StringTransactionalContext;
            var unifiedContext = txnManager.UnifiedTransactionalContext;

            try
            {
                for (var i = 0; i < count; i += 2)
                {
                    var srcKey = input.parseState.GetArgSliceByRef(i);
                    var status = EXISTS(srcKey, ref unifiedContext);
                    if (status != GarnetStatus.NOTFOUND)
                    {
                        count = 0;
                        error = true;
                    }
                }

                for (var i = 0; i < count; i += 2)
                {
                    var srcKey = input.parseState.GetArgSliceByRef(i);
                    var srcVal = input.parseState.GetArgSliceByRef(i + 1);

                    SET(srcKey, srcVal, ref context);
                }
            }
            finally
            {
                if (createTransaction)
                    txnManager.Commit(true);
            }

            return error ? GarnetStatus.OK : GarnetStatus.NOTFOUND;
        }

        public GarnetStatus SET<TObjectContext>(PinnedSpanByte key, IGarnetObject value, ref TObjectContext objectContext)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            objectContext.Upsert((FixedSpanByteKey)key, value);
            return GarnetStatus.OK;
        }

        public GarnetStatus SET<TStringContext>(PinnedSpanByte key, Memory<byte> value, ref TStringContext context)   // TODO are memory<byte> overloads needed?
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            unsafe
            {
                fixed (byte* ptr = value.Span)
                    context.Upsert((FixedSpanByteKey)key, new ReadOnlySpan<byte>(ptr, value.Length));
            }
            return GarnetStatus.OK;
        }

        public unsafe GarnetStatus SETEX<TStringContext>(PinnedSpanByte key, PinnedSpanByte value, PinnedSpanByte expiryMs, out bool error, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            // As with PSETEX, the expiry must be a positive integer with a representable expiration time
            if (!NumUtils.TryReadInt64(expiryMs.Length, expiryMs.ToPointer(), out var milliseconds) || milliseconds <= 0
                || !ConvertUtils.TryRelativeMillisecondsToTicks(milliseconds, out var expirationTicks))
            {
                error = true;
                return GarnetStatus.OK;
            }

            error = false;
            return SetWithExpiration(key, value, expirationTicks, ref context);
        }

        public GarnetStatus SETEX<TStringContext>(PinnedSpanByte key, PinnedSpanByte value, TimeSpan expiry, out bool error, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            // As with SETEX, the expiry must be positive and its expiration time representable
            if (expiry <= TimeSpan.Zero || !ConvertUtils.TryRelativeTicksToTicks(expiry.Ticks, out var expirationTicks))
            {
                error = true;
                return GarnetStatus.OK;
            }

            error = false;
            return SetWithExpiration(key, value, expirationTicks, ref context);
        }

        GarnetStatus SetWithExpiration<TStringContext>(PinnedSpanByte key, PinnedSpanByte value, long expirationTicks, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var input = new StringInput(RespCommand.SETEX, ref parseState, arg1: expirationTicks);
            return SET(key, ref input, value, ref context);
        }

        /// <summary>
        /// APPEND command - appends value at the end of existing string
        /// </summary>
        /// <typeparam name="TStringContext">Context type</typeparam>
        /// <param name="key">Key whose value is to be appended</param>
        /// <param name="value">Value to be appended</param>
        /// <param name="output">Length of updated value</param>
        /// <param name="error">True if the result would be longer than the maximum string size; the value is unchanged</param>
        /// <param name="context">Store context</param>
        /// <returns>Operation status</returns>
        public unsafe GarnetStatus APPEND<TStringContext>(PinnedSpanByte key, PinnedSpanByte value, ref PinnedSpanByte output, out bool error, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var _output = new StringOutput(new SpanByteAndMemory(output));

            parseState.InitializeWithArgument(value);
            var input = new StringInput(RespCommand.APPEND, ref parseState);

            var status = APPEND(key, ref input, ref _output, ref context);
            error = _output.HasError;
            return status;
        }

        /// <summary>
        /// APPEND command - appends value at the end of existing string
        /// </summary>
        /// <typeparam name="TStringContext">Context type</typeparam>
        /// <param name="key">Key whose value is to be appended</param>
        /// <param name="input">Input for main store</param>
        /// <param name="output">Length of updated value</param>
        /// <param name="context">Store context</param>
        /// <returns>Operation status</returns>
        public unsafe GarnetStatus APPEND<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = context.RMW((FixedSpanByteKey)key, ref input, ref output);
            if (status.IsPending)
            {
                StartPendingMetrics();
                CompletePendingForSession(ref status, ref output, ref context);
                StopPendingMetrics();
            }

            if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }

            Debug.Assert(output.SpanByteAndMemory.IsSpanByte);

            return GarnetStatus.OK;
        }

        /// <summary>
        /// Deletes a key from the main store context.
        /// </summary>
        /// <param name="key">The name of the key to use in the operation</param>
        /// <param name="context">Basic context for the main store.</param>
        /// <returns></returns>
        public GarnetStatus DELETE_MainStore<TStringContext>(PinnedSpanByte key, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = context.Delete((FixedSpanByteKey)key);
            Debug.Assert(!status.IsPending);
            return status.Found ? GarnetStatus.OK : GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// For existing keys - overwrites part of the value at a specified offset (in-place if possible)
        /// For non-existing keys - creates a new string with the value at a specified offset (padded with '\0's)
        /// </summary>
        /// <typeparam name="TStringContext"></typeparam>
        /// <param name="key">The key for which to set the range</param>
        /// <param name="input">Input for the main store</param>
        /// <param name="output">The length of the updated string</param>
        /// <param name="context">Basic context for the main store</param>
        /// <returns></returns>
        public unsafe GarnetStatus SETRANGE<TStringContext>(PinnedSpanByte key, ref StringInput input, ref PinnedSpanByte output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            StringOutput sbmOut = new(new SpanByteAndMemory(output));

            var status = context.RMW((FixedSpanByteKey)key, ref input, ref sbmOut);
            if (status.IsPending)
                CompletePendingForSession(ref status, ref sbmOut, ref context);

            if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }

            Debug.Assert(sbmOut.SpanByteAndMemory.IsSpanByte);
            output.Length = sbmOut.SpanByteAndMemory.Length;

            return GarnetStatus.OK;
        }

        public GarnetStatus Increment<TStringContext>(PinnedSpanByte key, ref StringInput input, ref StringOutput output, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = context.RMW((FixedSpanByteKey)key, ref input, ref output);
            if (status.IsPending)
                CompletePendingForSession(ref status, ref output, ref context);

            if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }

            return GarnetStatus.OK;
        }

        public GarnetStatus Increment<TStringContext>(PinnedSpanByte key, out long output, out bool error, long increment, ref TStringContext context)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            // INCRBY applies a negative increment as is, so no negation is needed
            var input = new StringInput(RespCommand.INCRBY, 0, increment);

            const int outputBufferLength = NumUtils.MaximumFormatInt64Length + 1;
            var stringOutput = StringOutput.FromPinnedSpan(stackalloc byte[outputBufferLength]);

            var status = context.RMW((FixedSpanByteKey)key, ref input, ref stringOutput);
            if (status.IsPending)
                CompletePendingForSession(ref status, ref stringOutput, ref context);

            output = 0;
            error = false;

            if (status.IsWrongType)
                return GarnetStatus.WRONGTYPE;

            // The stored value is not an integer, or the result would overflow; nothing was written to the output
            if (stringOutput.HasError)
            {
                error = true;
                return GarnetStatus.OK;
            }

            Debug.Assert(stringOutput.SpanByteAndMemory.IsSpanByte);

            output = NumUtils.ReadInt64(stringOutput.SpanByteAndMemory.Span);
            return GarnetStatus.OK;
        }

        public void WATCH(PinnedSpanByte key, StoreType type)
        {
            txnManager.AddTransactionStoreType(type);
            txnManager.Watch(key);
        }

        public unsafe GarnetStatus SCAN<TStringContext>(long cursor, PinnedSpanByte match, long count, ref TStringContext context) => GarnetStatus.OK;

        /// <summary>
        /// Computes the Longest Common Subsequence (LCS) of two keys.
        /// </summary>
        /// <param name="key1">The first key to compare.</param>
        /// <param name="key2">The second key to compare.</param>
        /// <param name="output">The output span to store the result.</param>
        /// <param name="lenOnly">If true, only the length of the LCS is returned.</param>
        /// <param name="withIndices">If true, the indices of the LCS in both keys are returned.</param>
        /// <param name="withMatchLen">If true, the length of each match is returned.</param>
        /// <param name="minMatchLen">The minimum length of a match to be considered.</param>
        /// <returns>The status of the operation.</returns>
        public unsafe GarnetStatus LCS(PinnedSpanByte key1, PinnedSpanByte key2, ref StringOutput output, bool lenOnly = false, bool withIndices = false, bool withMatchLen = false, int minMatchLen = 0)
        {
            var createTransaction = false;
            if (txnManager.state != TxnState.Running)
            {
                txnManager.AddTransactionStoreTypes(TransactionStoreTypes.Main);
                txnManager.SaveKeyEntryToLock(key1, LockType.Shared);
                txnManager.SaveKeyEntryToLock(key2, LockType.Shared);
                txnManager.Run(true);
                createTransaction = true;
            }

            var context = txnManager.StringTransactionalContext;
            try
            {
                var status = LCSInternal(key1, key2, ref output, ref context, lenOnly, withIndices, withMatchLen, minMatchLen);
                return status;
            }
            finally
            {
                if (createTransaction)
                    txnManager.Commit(true);
            }
        }

        private unsafe GarnetStatus LCSInternal<TStringContext>(PinnedSpanByte key1, PinnedSpanByte key2, ref StringOutput output, ref TStringContext context, bool lenOnly = false, bool withIndices = false, bool withMatchLen = false, int minMatchLen = 0)
            where TStringContext : ITsavoriteContext<FixedSpanByteKey, StringInput, StringOutput, long, MainSessionFunctions, StoreFunctions, StoreAllocator>
        {
            PinnedSpanByte val1, val2;
            var status1 = GET(key1, out val1, ref context);
            if (status1 == GarnetStatus.WRONGTYPE)
            {
                return status1;
            }

            var status2 = GET(key2, out val2, ref context);
            if (status2 == GarnetStatus.WRONGTYPE)
            {
                return status2;
            }

            var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);

            try
            {
                if (lenOnly)
                {
                    if (status1 != GarnetStatus.OK || status2 != GarnetStatus.OK)
                    {
                        writer.WriteInt32(0);
                        return GarnetStatus.OK;
                    }

                    var len = ComputeLCSLength(val1.ReadOnlySpan, val2.ReadOnlySpan, minMatchLen);
                    writer.WriteInt32(len);
                }
                else if (withIndices)
                {
                    List<LCSMatch> matches;
                    int len;
                    if (status1 != GarnetStatus.OK || status2 != GarnetStatus.OK)
                    {
                        matches = [];
                        len = 0;
                    }
                    else
                    {
                        matches = ComputeLCSWithIndices(val1.ReadOnlySpan, val2.ReadOnlySpan, minMatchLen, out len);
                    }

                    WriteLCSMatches(matches, withMatchLen, len, ref writer);
                }
                else
                {
                    if (status1 != GarnetStatus.OK || status2 != GarnetStatus.OK)
                    {
                        writer.WriteDirect(CmdStrings.RESP_EMPTY);
                        return GarnetStatus.OK;
                    }

                    var lcs = ComputeLCS(val1.ReadOnlySpan, val2.ReadOnlySpan, minMatchLen);
                    writer.WriteBulkString(lcs);
                }

                return GarnetStatus.OK;
            }
            finally
            {
                writer.Dispose();
            }
        }

        private static int ComputeLCSLength(ReadOnlySpan<byte> str1, ReadOnlySpan<byte> str2, int minMatchLen)
        {
            var m = str1.Length;
            var n = str2.Length;
            var dp = GetLcsDpTable(str1, str2);

            return dp[m, n] >= minMatchLen ? dp[m, n] : 0;
        }

        private static List<LCSMatch> ComputeLCSWithIndices(ReadOnlySpan<byte> str1, ReadOnlySpan<byte> str2, int minMatchLen, out int lcsLength)
        {
            var m = str1.Length;
            var n = str2.Length;
            var dp = GetLcsDpTable(str1, str2);

            lcsLength = dp[m, n];

            var matches = new List<LCSMatch>();
            // Backtrack to find matches
            if (dp[m, n] >= minMatchLen)
            {
                int i = m, j = n;
                var currentMatch = new List<(int, int)>();

                while (i > 0 && j > 0)
                {
                    if (str1[i - 1] == str2[j - 1])
                    {
                        currentMatch.Insert(0, (i - 1, j - 1));
                        i--; j--;
                    }
                    else if (dp[i - 1, j] > dp[i, j - 1])
                        i--;
                    else
                        j--;
                }

                // Convert consecutive matches into LCSMatch objects
                if (currentMatch.Count > 0)
                {
                    int start = 0;
                    for (int k = 1; k <= currentMatch.Count; k++)
                    {
                        if (k == currentMatch.Count ||
                            currentMatch[k].Item1 != currentMatch[k - 1].Item1 + 1 ||
                            currentMatch[k].Item2 != currentMatch[k - 1].Item2 + 1)
                        {
                            int length = k - start;
                            if (length >= minMatchLen)
                            {
                                matches.Add(new LCSMatch
                                {
                                    Start1 = currentMatch[start].Item1,
                                    Start2 = currentMatch[start].Item2,
                                    Length = length
                                });
                            }
                            start = k;
                        }
                    }
                }
            }

            matches.Reverse();

            return matches;
        }

        private static unsafe void WriteLCSMatches(List<LCSMatch> matches, bool withMatchLen, int lcsLength,
                                                   ref RespMemoryWriter writer)
        {
            writer.WriteMapLength(2);

            // Write "matches" section identifier
            writer.WriteBulkString(CmdStrings.matches);

            // Write matches array
            writer.WriteArrayLength(matches.Count);

            foreach (var match in matches)
            {
                writer.WriteArrayLength(withMatchLen ? 3 : 2);

                writer.WriteArrayLength(2);

                writer.WriteInt32(match.Start1);
                writer.WriteInt32(match.Start1 + match.Length - 1);

                writer.WriteArrayLength(2);

                writer.WriteInt32(match.Start2);
                writer.WriteInt32(match.Start2 + match.Length - 1);

                if (withMatchLen)
                {
                    writer.WriteInt32(match.Length);
                }
            }

            // Write "len" section identifier
            writer.WriteBulkString(CmdStrings.len);

            // Write LCS length
            writer.WriteInt32(lcsLength);
        }

        private static byte[] ComputeLCS(ReadOnlySpan<byte> str1, ReadOnlySpan<byte> str2, int minMatchLen)
        {
            var m = str1.Length;
            var n = str2.Length;
            var dp = GetLcsDpTable(str1, str2);

            // If result is shorter than minMatchLen, return empty array
            if (dp[m, n] < minMatchLen)
                return [];

            // Backtrack to build the LCS
            var result = new byte[dp[m, n]];
            int index = dp[m, n] - 1;
            int k = m, l = n;

            while (k > 0 && l > 0)
            {
                if (str1[k - 1] == str2[l - 1])
                {
                    result[index] = str1[k - 1];
                    k--; l--; index--;
                }
                else if (dp[k - 1, l] > dp[k, l - 1])
                    k--;
                else
                    l--;
            }

            return result;
        }

        private static int[,] GetLcsDpTable(ReadOnlySpan<byte> str1, ReadOnlySpan<byte> str2)
        {
            var m = str1.Length;
            var n = str2.Length;
            var dp = new int[m + 1, n + 1];
            for (int i = 1; i <= m; i++)
            {
                for (int j = 1; j <= n; j++)
                {
                    if (str1[i - 1] == str2[j - 1])
                        dp[i, j] = dp[i - 1, j - 1] + 1;
                    else
                        dp[i, j] = Math.Max(dp[i - 1, j], dp[i, j - 1]);
                }
            }
            return dp;
        }

        private struct LCSMatch
        {
            public int Start1;
            public int Start2;
            public int Length;
        }
    }
}