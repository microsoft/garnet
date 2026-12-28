// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Server session for RESP protocol - array commands are in this file
    /// </summary>
    internal sealed unsafe partial class RespServerSession : ServerSessionBase
    {
        /// <summary>
        /// MGET
        /// </summary>
        private bool NetworkMGET<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            // Write array header
            while (!RespWriteUtils.TryWriteArrayLength(parseState.Count, ref dcurr, dend))
                SendAndReset();

            // Always use the scatter-gather batch: it issues all reads (with prefetch), letting any that
            // miss memory go pending, then drains them together. The alternative of completing each pending
            // read inline is both slower (serialized disk IO) and unsafe (it would complete pending while the
            // ReadWithPrefetch epoch is held).
            MGetReadArgBatch_SG batch = new(this);
            storageApi.ReadWithPrefetch(ref batch);
            batch.CompletePending(ref storageApi);

            return true;
        }

        /// <summary>
        /// MSET
        /// </summary>
        private bool NetworkMSET<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count == 0 || parseState.Count % 2 != 0)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.MSET));
            }

            for (var c = 0; c < parseState.Count; c += 2)
            {
                var key = parseState.GetArgSliceByRef(c);
                var val = parseState.GetArgSliceByRef(c + 1);

                var res = storageApi.SET(key, val);

                // Type already stored in key which requires an explicit delete
                if (res == GarnetStatus.WRONGTYPE)
                {
                    using (txnManager.PromoteToTransaction(TransactionStoreTypes.Main | TransactionStoreTypes.Object, key, LockType.Exclusive))
                    {
                        _ = storageSession.DELETE(key, ref storageSession.unifiedTransactionalContext);
                        _ = storageSession.SET(key, val, ref storageSession.stringTransactionalContext);
                    }
                }
            }

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// MSETNX
        /// </summary>
        private bool NetworkMSETNX<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count == 0 || parseState.Count % 2 != 0)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.MSETNX));
            }

            var input = new StringInput(RespCommand.MSETNX, ref parseState);
            var status = storageApi.MSET_Conditional(ref input);

            // For a "set if not exists", NOTFOUND means that the operation succeeded
            while (!RespWriteUtils.TryWriteInt32(status == GarnetStatus.NOTFOUND ? 1 : 0, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        private bool NetworkDELValueConditional<TGarnetApi>(RespCommand cmd, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            var condition = ExistOptions.IFEQ;
            var comparisonIndex = 1;
            if (cmd == RespCommand.DELIFEQ)
            {
                if (parseState.Count != 2)
                    return AbortWithWrongNumberOfArguments(nameof(RespCommand.DELIFEQ));
            }
            else
            {
                if (parseState.Count == 0)
                    return AbortWithWrongNumberOfArguments(nameof(RespCommand.DELEX));
                if (parseState.Count == 1)
                    return NetworkDEL(ref storageApi);
                if (parseState.Count != 3)
                    return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR);

                var option = parseState.GetArgSliceByRef(1).Span;
                if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.IFNE))
                    condition = ExistOptions.IFNE;
                else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.IFDEQ))
                    condition = ExistOptions.IFDEQ;
                else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.IFDNE))
                    condition = ExistOptions.IFDNE;
                else if (!option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.IFEQ))
                    return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR);
                comparisonIndex = 2;
            }

            var args = parseState.Slice(comparisonIndex, 1);
            var input = new StringInput(cmd, ref args, arg1: (long)condition);
            var output = GetStringOutput();
            var status = storageApi.DELETE_Conditional(parseState.GetArgSliceByRef(0), ref input, ref output);
            if (status == GarnetStatus.WRONGTYPE)
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            else
                ProcessOutput(output.SpanByteAndMemory);
            return true;
        }

        private bool NetworkDEL<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            int keysDeleted = 0;

            for (int c = 0; c < parseState.Count; c++)
            {
                var key = parseState.GetArgSliceByRef(c);

                // DELETE reports an expired record as not found, while still physically deleting it
                var status = storageApi.DELETE(key);

                // This is only an approximate count because the deletion of a key on disk is performed as a blind tombstone append
                if (status == GarnetStatus.OK)
                    keysDeleted++;
            }

            while (!RespWriteUtils.TryWriteInt32(keysDeleted, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        /// <summary>
        /// SELECT
        /// </summary>
        /// <returns></returns>
        private bool NetworkSELECT()
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.SELECT));
            }

            // Validate index
            if (!parseState.TryGetInt(0, out var index))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            if (index != 0 && storeWrapper.serverOptions.EnableCluster)
            {
                // Cluster mode does not allow non-zero DBID to be selected
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_SELECT_CLUSTER_MODE);
            }

            if (index < 0 || index >= storeWrapper.serverOptions.MaxDatabases)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_DB_INDEX_OUT_OF_RANGE);
            }

            if (index == this.activeDbId || this.TrySwitchActiveDatabaseSession(index))
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                // Should never reach here
                Debug.Fail("Database SELECT should have succeeded.");
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_SELECT_UNSUCCESSFUL, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// SWAPDB index1 index2
        /// </summary>
        /// <returns></returns>
        private bool NetworkSWAPDB()
        {
            if (parseState.Count != 2)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.SWAPDB));
            }

            if (storeWrapper.serverOptions.EnableCluster)
            {
                // Cluster mode does not allow SWAPDB
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_SWAPDB_CLUSTER_MODE);
            }

            // Validate index
            if (!parseState.TryGetInt(0, out var index1))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_INVALID_FIRST_DB_INDEX);
            }

            if (!parseState.TryGetInt(1, out var index2))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_INVALID_SECOND_DB_INDEX);
            }

            if (index1 < 0 ||
                index2 < 0 ||
                index1 >= storeWrapper.serverOptions.MaxDatabases ||
                index2 >= storeWrapper.serverOptions.MaxDatabases)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_DB_INDEX_OUT_OF_RANGE);
            }

            if (storeWrapper.TrySwapDatabases(index1, index2))
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_SWAPDB_UNSUPPORTED, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        private bool NetworkDBSIZE<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 0)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.DBSIZE));
            }

            while (!RespWriteUtils.TryWriteInt32(storageApi.GetDbSize(), ref dcurr, dend))
                SendAndReset();

            return true;
        }

        private bool NetworkKEYS<TGarnetApi>(ref TGarnetApi storageApi)
             where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.KEYS));
            }

            // Read pattern for keys filter
            var patternSlice = parseState.GetArgSliceByRef(0);

            var keys = storageApi.GetDbKeys(patternSlice);

            if (keys.Count > 0)
            {
                // Write size of the array
                while (!RespWriteUtils.TryWriteArrayLength(keys.Count, ref dcurr, dend))
                    SendAndReset();

                // Write the keys matching the pattern
                foreach (var item in keys)
                {
                    WriteBulkString(item);
                }
            }
            else
            {
                while (!RespWriteUtils.TryWriteEmptyArray(ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        private bool NetworkSCAN<TGarnetApi>(ref TGarnetApi storageApi)
              where TGarnetApi : IGarnetApi
        {
            if (parseState.Count < 1)
                return AbortWithWrongNumberOfArguments("SCAN");

            // Validate scan cursor
            if (!parseState.TryGetLong(0, out var cursorFromInput) || (cursorFromInput < 0))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDCURSOR);
            }

            var pattern = "*"u8;
            var patternArgSlice = PinnedSpanByte.FromPinnedSpan(pattern);
            var allKeys = true;
            long countValue = 10;
            ReadOnlySpan<byte> typeParameterValue = default;

            var tokenIdx = 1;
            while (tokenIdx < parseState.Count)
            {
                var parameterWord = parseState.GetArgSliceByRef(tokenIdx++).ReadOnlySpan;

                if (parameterWord.EqualsUpperCaseSpanIgnoringCase(CmdStrings.MATCH))
                {
                    // MATCH must be followed by a pattern
                    if (tokenIdx >= parseState.Count)
                        return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR);

                    // Read pattern for keys filter
                    patternArgSlice = parseState.GetArgSliceByRef(tokenIdx++);
                    pattern = patternArgSlice.ReadOnlySpan;

                    allKeys = pattern.Length == 1 && pattern[0] == '*';
                }
                else if (parameterWord.EqualsUpperCaseSpanIgnoringCase(CmdStrings.COUNT))
                {
                    // COUNT must be followed by a value
                    if (tokenIdx >= parseState.Count)
                        return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR);

                    // Validate count
                    if (!parseState.TryGetLong(tokenIdx++, out countValue))
                    {
                        while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER, ref dcurr, dend))
                            SendAndReset();
                        return true;
                    }
                }
                else if (parameterWord.EqualsUpperCaseSpanIgnoringCase(CmdStrings.TYPE))
                {
                    // TYPE must be followed by a type name
                    if (tokenIdx >= parseState.Count)
                        return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR);

                    typeParameterValue = parseState.GetArgSliceByRef(tokenIdx++).ReadOnlySpan;
                }
            }

            GarnetAsserts.Assert(typeParameterValue.IsEmpty || (txnManager?.state ?? TxnState.None) == TxnState.None, "Cannot run SCAN with TYPE parameter in a transaction");

        tryAgain:
            _ = storageApi.DbScan(patternArgSlice, allKeys, cursorFromInput, out var cursor, out var keys,
                !typeParameterValue.IsEmpty ? long.MaxValue : countValue);

            // After the scan do some filtering by TYPE if needed
            // 
            // We can't do this during the scan because we can't touch the values then
            if (!typeParameterValue.IsEmpty)
            {
                Span<byte> typeBuffer = stackalloc byte[64];

                for (var i = 0; i < keys.Count; i++)
                {
                    var key = keys[i];

                    fixed (byte* keyPtr = key)
                    {
                        var input = new UnifiedInput(RespCommand.TYPE);
                        var output = new UnifiedOutput(SpanByteAndMemory.FromPinnedSpan(typeBuffer));
                        try
                        {
                            var res = storageApi.TYPE(PinnedSpanByte.FromPinnedPointer(keyPtr, key.Length), ref input, ref output);

                            // The output will be +<type>\r\n (lower case) on OK here
                            if (res != GarnetStatus.OK || output.SpanByteAndMemory.Length != (typeParameterValue.Length + 3) || !typeParameterValue.EqualsLowerCaseSpanIgnoringCase(output.SpanByteAndMemory.Span[1..^2], allowNonAlphabeticChars: false))
                            {
                                // Overwrite current with tail, then remove tail - avoids resizing underlying array
                                keys[i] = keys[^1];
                                keys.RemoveAt(keys.Count - 1);

                                // Check the key we just swapped in next
                                i--;

                                continue;
                            }
                        }
                        finally
                        {
                            output.Dispose();
                        }
                    }
                }

                // If post filtering removed all keys, try again
                if (keys.Count == 0 && cursor != 0)
                {
                    cursorFromInput = cursor;
                    goto tryAgain;
                }
            }

            // Prepare values for output
            if (keys.Count == 0)
            {
                while (!RespWriteUtils.TryWriteArrayLength(2, ref dcurr, dend))
                    SendAndReset();

                // Number of keys "0"
                while (!RespWriteUtils.TryWriteInt32AsBulkString(0, ref dcurr, dend))
                    SendAndReset();

                // Empty array
                while (!RespWriteUtils.TryWriteEmptyArray(ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                // The response is two elements: the value of the cursor and the array of keys found matching the pattern
                while (!RespWriteUtils.TryWriteArrayLength(2, ref dcurr, dend))
                    SendAndReset();

                if (keys.Count > 0)
                    WriteOutputForScan(cursor, keys);
            }

            return true;
        }

        private bool NetworkTYPE<TGarnetApi>(ref TGarnetApi storageApi)
              where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
                return AbortWithWrongNumberOfArguments("TYPE");

            // TYPE key
            var keySlice = parseState.GetArgSliceByRef(0);

            // Prepare input
            var input = new UnifiedInput(RespCommand.TYPE);

            // Prepare UnifiedOutput output
            var output = GetUnifiedOutput();

            var status = storageApi.TYPE(keySlice, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else
            {
                while (!RespWriteUtils.TryWriteSimpleString(CmdStrings.none, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// Writes the keys in the cursor to the output
        /// </summary>
        /// <param name="cursorValue">Cursor value to write to the output</param>
        /// <param name="keys">Keys to write to the output</param>
        private void WriteOutputForScan(long cursorValue, List<byte[]> keys)
        {
            // The output is an array of two elements: cursor value and an array of keys
            // Note the cursor value should be formatted as bulk string ('$')
            while (!RespWriteUtils.TryWriteInt64AsBulkString(cursorValue, ref dcurr, dend, out _))
                SendAndReset();

            // Write size of the array
            while (!RespWriteUtils.TryWriteArrayLength(keys.Count, ref dcurr, dend))
                SendAndReset();

            // Write the keys matching the pattern
            for (int i = 0; i < keys.Count; i++)
            {
                WriteDirectLargeRespString(keys[i]);
            }
        }

        private bool NetworkArrayPING()
        {
            var count = parseState.Count;
            if ((uint)count > 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.PING));
            }

            if (count == 0)
            {
                return NetworkPING();
            }

            var message = parseState.GetArgSliceByRef(0).ReadOnlySpan;
            WriteDirectLargeRespString(message);
            return true;
        }

        private bool NetworkLCS<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count < 2)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.LCS));

            var key1 = parseState.GetArgSliceByRef(0);
            var key2 = parseState.GetArgSliceByRef(1);

            // Parse options
            var lenOnly = false;
            var withIndices = false;
            var minMatchLen = 0;
            var withMatchLen = false;
            var tokenIdx = 2;
            while (tokenIdx < parseState.Count)
            {
                var option = parseState.GetArgSliceByRef(tokenIdx++).ReadOnlySpan;

                if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.LEN))
                {
                    lenOnly = true;
                }
                else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.IDX))
                {
                    withIndices = true;
                }
                else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.MINMATCHLEN))
                {
                    if (tokenIdx + 1 > parseState.Count)
                    {
                        return AbortWithErrorMessage(CmdStrings.RESP_SYNTAX_ERROR);
                    }

                    if (!parseState.TryGetInt(tokenIdx++, out var minLen))
                    {
                        return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
                    }

                    if (minLen < 0)
                    {
                        minLen = 0;
                    }

                    minMatchLen = minLen;
                }
                else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.WITHMATCHLEN))
                {
                    withMatchLen = true;
                }
                else
                {
                    return AbortWithErrorMessage(CmdStrings.RESP_SYNTAX_ERROR);
                }
            }

            if (lenOnly && withIndices)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_LENGTH_AND_INDEXES);
            }

            var output = GetStringOutput();
            var status = storageApi.LCS(key1, key2, ref output, lenOnly, withIndices, withMatchLen, minMatchLen);

            if (status == GarnetStatus.WRONGTYPE)
            {
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else
            {
                ProcessOutput(output.SpanByteAndMemory);
            }

            return true;
        }
    }
}