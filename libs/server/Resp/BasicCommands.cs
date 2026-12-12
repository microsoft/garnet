// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Tasks;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Server session for RESP protocol - basic commands are in this file
    /// </summary>
    internal sealed unsafe partial class RespServerSession : ServerSessionBase
    {
        /// <summary>
        /// Per-session scratch array used by <see cref="NetworkGET_SG"/> to hold pending GET
        /// results while waiting for their disk IOs to complete. Cached across batches so a
        /// steady-state pipeline (e.g. b=1024) only allocates once — without this, every
        /// pending-GET batch grows the array via doubling (8→16→…→batchSize), allocating
        /// ~80 KB per batch at b=1024 and dominating the disk-GET allocation profile.
        /// </summary>
        private (GarnetStatus, StringOutput)[] pendingGetOutputArr;

        /// <summary>
        /// Per-slot reservation size for a post-first-pending <see cref="NetworkGET_SG"/> response.
        /// Sized to cover a typical small-value RESP response ("$&lt;3-digits&gt;\r\n&lt;value&gt;\r\n"
        /// for values up to ~120 B). Responses that exceed this overflow to a rented
        /// <see cref="System.Buffers.MemoryPool{T}"/> buffer (handled in the wrap-up loop).
        /// </summary>
        private const int PendingScratchSlotSize = 128;

        /// <summary>
        /// Reserves a fixed-size pinned slot from the session's <see cref="scratchBufferAllocator"/> and
        /// returns a <see cref="StringOutput"/> pointing at it, used to back each post-first-pending
        /// <see cref="NetworkGET_SG"/> submission. The Reader writes the RESP response into the slot via
        /// the <c>IsSpanByte</c> fast path (values larger than the slot overflow to a rented buffer).
        /// <para>
        /// <see cref="ScratchBufferAllocator"/> slices stay valid across subsequent allocations until the
        /// session's batch-end <c>Reset</c>, so every slot reserved in the issue loop survives until the
        /// wrap-up loop reads it. This replaces a prior per-pending <see cref="System.Buffers.MemoryPool{T}"/>
        /// rent (a global-pool round-trip and allocation on every pending op).
        /// </para>
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private StringOutput GetPendingScratchOutput()
        {
            var slice = scratchBufferAllocator.CreateArgSlice(PendingScratchSlotSize);
            return StringOutput.FromPinnedPointer(slice.ToPointer(), PendingScratchSlotSize);
        }

        /// <summary>
        /// GET
        /// </summary>
        bool NetworkGET<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            // Only take the scatter-gather path when the next command is itself a GET to batch with.
            // A single (request/response) GET, or a GET followed by a non-GET, falls through to the simple
            // path so it is as cheap as with sg-get off (no look-ahead, no scatter-gather setup).
            if (!replySender.IsSuppressing && storeWrapper.runtimeConfig.GetBool(ServerConfigType.SG_GET) && NextCommandMaybeGet())
                return NetworkGET_SG(ref storageApi);

            if (useAsync && !replySender.IsSuppressing)
                return NetworkGETAsync(ref storageApi);

            StringInput input = new(RespCommand.GET, arg1: -1);

            var key = parseState.GetArgSliceByRef(0);
            var output = GetStringOutput();
            var status = storageApi.GET(key, ref input, ref output);

            switch (status)
            {
                case GarnetStatus.WRONGTYPE:
                    WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
                    break;
                case GarnetStatus.OK:
                    ProcessOutput(output.SpanByteAndMemory);
                    break;
                case GarnetStatus.NOTFOUND:
                    Debug.Assert(output.SpanByteAndMemory.IsSpanByte);
                    WriteNull();
                    break;
            }

            return true;
        }

        /// <summary>
        /// GET
        /// </summary>
        bool NetworkGETEX<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            // Equivalent to DateTimeOffset.MaxValue.ToUnixTimeSeconds()
            const long MAX_UNIX_TIME_SECONDS = 253_402_300_799L;

            // Equivalent to DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()
            const long MAX_UNIX_TIME_MILLISECONDS = 253_402_300_799_999L;

            if (parseState.Count < 1 || parseState.Count > 3)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.GETEX));

            var key = parseState.GetArgSliceByRef(0);

            DateTimeOffset? now = null;
            TimeSpan? tsExpiry = null;
            if (parseState.Count > 1)
            {
                var option = parseState.GetArgSliceByRef(1).ReadOnlySpan;
                if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.PERSIST))
                {
                    tsExpiry = TimeSpan.Zero;
                }
                else
                {
                    if (parseState.Count < 3 || !parseState.TryGetLong(2, out var expireTime) || expireTime <= 0)
                        return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_OUT_OF_RANGE);

                    if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.EX))
                    {
                        if (expireTime > TimeSpan.MaxValue.TotalSeconds)
                        {
                            return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_GETEX);
                        }

                        tsExpiry = TimeSpan.FromSeconds(expireTime);
                    }
                    else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.PX))
                    {
                        if (expireTime > TimeSpan.MaxValue.TotalMilliseconds)
                        {
                            return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_GETEX);
                        }

                        tsExpiry = TimeSpan.FromMilliseconds(expireTime);
                    }
                    else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.EXAT))
                    {
                        if (expireTime > MAX_UNIX_TIME_SECONDS)
                        {
                            return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_GETEX);
                        }

                        tsExpiry = DateTimeOffset.FromUnixTimeSeconds(expireTime) - (now = DateTimeOffset.UtcNow);
                    }
                    else if (option.EqualsUpperCaseSpanIgnoringCase(CmdStrings.PXAT))
                    {
                        if (expireTime > MAX_UNIX_TIME_MILLISECONDS)
                        {
                            return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_GETEX);
                        }

                        tsExpiry = DateTimeOffset.FromUnixTimeMilliseconds(expireTime) - (now = DateTimeOffset.UtcNow);
                    }
                    else
                    {
                        while (!RespWriteUtils.TryWriteError($"ERR Unsupported option {parseState.GetString(1)}", ref dcurr, dend))
                        {
                            SendAndReset();
                        }

                        return true;
                    }
                }
            }

            var expiry = (tsExpiry.HasValue && tsExpiry.Value.Ticks > 0) ? (now ?? DateTimeOffset.UtcNow).Ticks + tsExpiry.Value.Ticks : 0;
            if (expiry < 0)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_OVERFLOWEXP_IN_GETEX);
            }

            var input = new StringInput(RespCommand.GETEX, ref parseState, startIdx: 1, arg1: expiry);

            var output = GetStringOutput();
            var status = storageApi.GETEX(key, ref input, ref output);

            switch (status)
            {
                case GarnetStatus.OK:
                    ProcessOutput(output.SpanByteAndMemory);
                    break;
                case GarnetStatus.NOTFOUND:
                    Debug.Assert(output.SpanByteAndMemory.IsSpanByte);
                    WriteNull();
                    break;
                case GarnetStatus.WRONGTYPE:
                    WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
                    break;
            }

            return true;
        }

        /// <summary>
        /// GET - async version
        /// </summary>
#pragma warning disable VSTHRD200 // Use "Async" suffix for async methods
        bool NetworkGETAsync<TGarnetApi>(ref TGarnetApi storageApi)
#pragma warning restore VSTHRD200 // Use "Async" suffix for async methods
            where TGarnetApi : IGarnetApi
        {
            var key = parseState.GetArgSliceByRef(0);
            // Optimistically ask storage to write output to network buffer
            var output = GetStringOutput();

            // Set up input to instruct storage to write output to IMemory rather than
            // network buffer, if the operation goes pending.
            var input = new StringInput(RespCommand.ASYNC);

            var status = storageApi.GET_WithPending(key, ref input, ref output, asyncStarted, out var pending);

            if (pending)
            {
                NetworkGETPending(ref storageApi);
            }
            else
            {
                switch (status)
                {
                    case GarnetStatus.OK:
                        ProcessOutput(output.SpanByteAndMemory);
                        break;
                    case GarnetStatus.NOTFOUND:
                        Debug.Assert(output.SpanByteAndMemory.IsSpanByte);
                        WriteNull();
                        break;
                }
            }
            return true;
        }

        /// <summary>
        /// GET - scatter gather version
        /// </summary>
        bool NetworkGET_SG<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetAdvancedApi
        {
            var key = parseState.GetArgSliceByRef(0);
            StringInput input = new(RespCommand.GET, arg1: -1);
            var firstPending = -1;
            (GarnetStatus, StringOutput)[] outputArr = pendingGetOutputArr;
            // Initial output points at the current network buffer position. Used for the
            // prefix-sync path and (if it goes pending) the first pending op — which is the
            // only pending op whose response lands directly in the network buffer.
            var output = GetStringOutput();
            var c = 0;

            // Savepoint so the scratch slots this call reserves are reclaimed on return, rather than
            // accumulating across GET runs within a network batch (slots are dead after the wrap-up).
            var scratchOffset = scratchBufferAllocator.ScratchBufferOffset;

            for (; ; c++)
            {
                if (c > 0 && !ParseGETAndKey(ref key))
                    break;

                // Store index in context, since completions are not in order
                long ctx = firstPending == -1 ? 0 : c - firstPending;

                var status = storageApi.GET_WithPending(key, ref input, ref output, ctx,
                    out var isPending);

                if (isPending)
                {
                    SetResult(c, ref firstPending, ref outputArr, status, default);
                    // After the first pending, every subsequent op (sync or pending) writes
                    // into a per-session scratch slot via the Reader's existing IsSpanByte
                    // fast path. The wrap-up loop memcpy's slots into the network buffer in
                    // batch order.
                    output = GetPendingScratchOutput();
                }
                else
                {
                    if (status == GarnetStatus.OK)
                    {
                        if (firstPending == -1)
                        {
                            // Found in memory without IO, and no earlier pending, so we can add directly to the output
                            ProcessOutput(output.SpanByteAndMemory);
                            output = GetStringOutput();
                        }
                        else
                        {
                            SetResult(c, ref firstPending, ref outputArr, status, output);
                            output = GetPendingScratchOutput();
                        }
                    }
                    else
                    {
                        if (firstPending == -1)
                        {
                            // Realized not-found without IO, and no earlier pending, so we can add directly to the output
                            WriteNull();
                            output = GetStringOutput();
                        }
                        else
                        {
                            SetResult(c, ref firstPending, ref outputArr, status, output);
                            output = GetPendingScratchOutput();
                        }
                    }
                }
            }

            if (firstPending != -1)
            {
                // First complete all pending ops
                _ = storageApi.GET_CompletePending(outputArr, true);

                // Write the outputs to network buffer in batch order. The first pending slot
                // (i==0) is special: its Reader wrote directly into the network buffer at the
                // dcurr that was captured at submission time, so we just advance dcurr to
                // commit those bytes (the IsSpanByte fast path). All other slots were
                // scratch-backed: memcpy them into the network buffer.
                var n = c - firstPending;
                for (var i = 0; i < n; i++)
                {
                    var status = outputArr[i].Item1;
                    var sbm = outputArr[i].Item2.SpanByteAndMemory;
                    if (status == GarnetStatus.OK)
                    {
                        if (i == 0)
                        {
                            // First pending: data is already in the network buffer at dcurr.
                            ProcessOutput(sbm);
                        }
                        else if (sbm.IsSpanByte)
                        {
                            // Scratch slot: write it into the network buffer (flushing if it is full).
                            // The slot is at most PendingScratchSlotSize, well under the network buffer,
                            // so this succeeds after at most one flush.
                            var slot = new ReadOnlySpan<byte>(sbm.SpanByte.ToPointer(), sbm.Length);
                            while (!RespWriteUtils.TryWriteDirect(slot, ref dcurr, dend))
                                SendAndReset();
                        }
                        else
                        {
                            // Overflow path: Reader couldn't fit the response in the scratch
                            // slot and rented a heap buffer instead. Copy + dispose.
                            SendAndReset(sbm.Memory, sbm.Length);
                        }
                    }
                    else
                    {
                        WriteNull();
                    }
                }

                // Publish the (possibly grown) array back to the session-cached field so the
                // next batch can reuse it, and clear the used slots so we don't keep
                // references to disposed StringOutput.SpanByteAndMemory.Memory wrappers.
                pendingGetOutputArr = outputArr;
                Array.Clear(outputArr, 0, n);

                // The scratch slots are dead now that they have been copied to the network buffer;
                // rewind the allocator to its entry savepoint so subsequent commands in this network
                // batch reuse the space instead of growing on top of it.
                scratchBufferAllocator.TryRewindToOffset(scratchOffset);
            }

            if (c > 1)
            {
                // Update metrics (the first GET is accounted for by the caller)
                if (LatencyMetrics != null) opCount += c - 1;
                if (sessionMetrics != null)
                {
                    sessionMetrics.total_commands_processed += (ulong)(c - 1);
                    sessionMetrics.total_read_commands_processed += (ulong)(c - 1);
                }
            }

            return true;
        }

        /// <summary>
        /// SET
        /// </summary>
        private bool NetworkSET<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count < 2)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.SET));

            // SET is declared with arity -3, and the fast parser only routes it to SETEXNX for
            // array lengths 3..7 - so an option-bearing SET longer than that arrives here rather
            // than at the option parser. Hand it back instead of treating "not exactly 2" as a
            // wrong-argument-count error: "SET k v GET GET GET GET GET GET" is accepted by Redis,
            // and "SET k v GET GET GET GET GET GET GET EX 100" would otherwise keep silently
            // dropping its EX and replying +OK.
            if (parseState.Count > 2)
                return NetworkSETEXNX(ref storageApi);

            var key = parseState.GetArgSliceByRef(0);
            var value = parseState.GetArgSliceByRef(1);

            var status = storageApi.SET(key, value);

            // Type already stored in key which requires an explicit delete
            if (status == GarnetStatus.WRONGTYPE)
            {
                using (txnManager.PromoteToTransaction(TransactionStoreTypes.Main | TransactionStoreTypes.Object, key, LockType.Exclusive))
                {
                    _ = storageSession.DELETE(key, ref storageSession.unifiedTransactionalContext);
                    _ = storageSession.SET(key, value, ref storageSession.stringTransactionalContext);
                }
            }

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// GETSET
        /// </summary>
        private bool NetworkGETSET<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 2)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.GETSET));

            var key = parseState.GetArgSliceByRef(0);

            return NetworkSET_Conditional(RespCommand.SET, 0, key, getValue: true, ExpirationOption.None,
                ref storageApi);
        }

        /// <summary>
        /// SETRANGE
        /// </summary>
        private bool NetworkSetRange<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 3)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.SETRANGE));

            var key = parseState.GetArgSliceByRef(0);

            // Validate offset
            if (!parseState.TryGetInt(1, out var offset))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            if (offset < 0)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_OFFSETOUTOFRANGE);
            }

            // Reject offsets that would push the resulting value past the maximum record size,
            // to avoid the storage layer throwing (and consequently dropping the connection).
            var value = parseState.GetArgSliceByRef(2);
            if ((long)offset + value.Length > BitmapManager.MaxBitmapPayloadBytes)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_STRING_EXCEEDS_MAX_SIZE);
            }

            // Empty update value is equivalent to STRLEN behavior
            if (value.Length == 0)
            {
                var status = storageApi.GET(key, out PinnedSpanByte currentValue);

                switch (status)
                {
                    case GarnetStatus.OK:
                        while (!RespWriteUtils.TryWriteInt32(currentValue.Length, ref dcurr, dend))
                            SendAndReset();
                        break;
                    case GarnetStatus.NOTFOUND:
                        while (!RespWriteUtils.TryWriteInt32(0, ref dcurr, dend))
                            SendAndReset();
                        break;
                    case GarnetStatus.WRONGTYPE:
                        WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
                        break;
                }

                return true;
            }

            var input = new StringInput(RespCommand.SETRANGE, ref parseState, startIdx: 1);

            Span<byte> outputBuffer = stackalloc byte[NumUtils.MaximumFormatInt64Length];
            var output = PinnedSpanByte.FromPinnedSpan(outputBuffer);

            var res = storageApi.SETRANGE(key, ref input, ref output);

            if (res == GarnetStatus.WRONGTYPE)
            {
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else
            {
                while (!RespWriteUtils.TryWriteIntegerFromBytes(outputBuffer.Slice(0, output.Length), ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        private bool NetworkGetRange<TGarnetApi>(RespCommand cmd, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            Debug.Assert(cmd is RespCommand.GETRANGE or RespCommand.SUBSTR);

            if (parseState.Count != 3)
                return AbortWithWrongNumberOfArguments(cmd.ToString());

            var key = parseState.GetArgSliceByRef(0);

            // Validate range
            if (!parseState.TryGetLong(1, out _) || !parseState.TryGetLong(2, out _))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            var input = new StringInput(RespCommand.GETRANGE, ref parseState, startIdx: 1);

            var output = GetStringOutput();

            var status = storageApi.GETRANGE(key, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                sessionMetrics?.incr_total_found();
                ProcessOutput(output.SpanByteAndMemory);
            }
            else if (status == GarnetStatus.WRONGTYPE)
            {
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else
            {
                sessionMetrics?.incr_total_notfound();
                Debug.Assert(output.SpanByteAndMemory.IsSpanByte);
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_EMPTY, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// SETEX
        /// </summary>
        private bool NetworkSETEX<TGarnetApi>(bool highPrecision, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 3)
                return AbortWithWrongNumberOfArguments(highPrecision ? nameof(RespCommand.PSETEX) : nameof(RespCommand.SETEX));

            var key = parseState.GetArgSliceByRef(0);

            // Validate expiry
            if (!parseState.TryGetLong(1, out var expiry))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            if (expiry <= 0)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_SET);
            }

            if (!TryGetAbsoluteExpiryTicks(expiry, highPrecision, out var valMetadata))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_SET);
            }

            var value = parseState.GetArgSliceByRef(2);

            var input = new StringInput(RespCommand.SETEX, 0, valMetadata);
            var res = storageApi.SET(key, ref input, value);

            // Type already stored in key which requires an explicit delete
            if (res == GarnetStatus.WRONGTYPE)
            {
                using (txnManager.PromoteToTransaction(TransactionStoreTypes.Main | TransactionStoreTypes.Object, key, LockType.Exclusive))
                {
                    _ = storageSession.DELETE(key, ref storageSession.unifiedTransactionalContext);
                    _ = storageSession.SET(key, ref input, value, ref storageSession.stringTransactionalContext);
                }
            }

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// SETNX
        /// </summary>
        private bool NetworkSETNX<TGarnetApi>(bool highPrecision, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 2)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.SETNX));
            }

            var key = parseState.GetArgSliceByRef(0);

            var input = new StringInput(RespCommand.SETEXNX, ref parseState, startIdx: 1);
            var status = storageApi.SET_Conditional(key, ref input);

            // The status returned for SETNX as NOTFOUND is the expected status in the happy path
            var retVal = status == GarnetStatus.NOTFOUND ? 1 : 0;
            while (!RespWriteUtils.TryWriteInt32(retVal, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// SET EX NX
        /// </summary>
        private bool NetworkSETEXNX<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            var key = parseState.GetArgSliceByRef(0);
            var val = parseState.GetArgSliceByRef(1);

            long expiry = 0;
            ReadOnlySpan<byte> errorMessage = default;
            var existOptions = ExistOptions.None;
            var expOption = ExpirationOption.None;
            var getValue = false;
            var comparison = default(PinnedSpanByte);

            var tokenIdx = 2;
            Span<byte> nextOpt = default;
            var optUpperCased = false;
            while (tokenIdx < parseState.Count || optUpperCased)
            {
                if (!optUpperCased)
                {
                    nextOpt = parseState.GetArgSliceByRef(tokenIdx++).Span;
                }

                // nextOpt was an expiration option
                if (parseState.TryGetExpirationOptionWithToken(ref nextOpt, out ExpirationOption parsedOption))
                {
                    // Make sure there aren't multiple expiration options in the options sent by user
                    // and that whatever parsedOption we have recieved is one of the acceptable ones only
                    if (expOption != ExpirationOption.None ||
                        (parsedOption is not (ExpirationOption.EX or ExpirationOption.PX or ExpirationOption.EXAT or ExpirationOption.PXAT or ExpirationOption.KEEPTTL)))
                    {
                        errorMessage = CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR;
                        break;
                    }

                    expOption = parsedOption;
                    // KEEPTTL does not take an expiration argument.
                    if (expOption != ExpirationOption.KEEPTTL)
                    {
                        // Expiration options are followed by an argument. Reject the option
                        // appearing as the final token before consuming it, otherwise the
                        // read runs past the parse state (a Debug.Assert failure that aborts
                        // the process, an out-of-bounds read in Release).
                        if (tokenIdx >= parseState.Count)
                        {
                            errorMessage = CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR;
                            break;
                        }

                        // account for the expiry argument by moving past the tokenIdx
                        if (!parseState.TryGetLong(tokenIdx++, out expiry))
                        {
                            errorMessage = CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER;
                            break;
                        }

                        if (expiry <= 0)
                        {
                            errorMessage = CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_SET;
                            break;
                        }
                    }
                }
                else if (nextOpt.SequenceEqual(CmdStrings.NX))
                {
                    if (existOptions != ExistOptions.None)
                    {
                        errorMessage = CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR;
                        break;
                    }

                    existOptions = ExistOptions.NX;
                }
                else if (nextOpt.SequenceEqual(CmdStrings.XX))
                {
                    if (existOptions != ExistOptions.None)
                    {
                        errorMessage = CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR;
                        break;
                    }

                    existOptions = ExistOptions.XX;
                }
                else if (nextOpt.SequenceEqual(CmdStrings.IFEQ) || nextOpt.SequenceEqual(CmdStrings.IFNE)
                    || nextOpt.SequenceEqual(CmdStrings.IFDEQ) || nextOpt.SequenceEqual(CmdStrings.IFDNE))
                {
                    if (existOptions != ExistOptions.None || tokenIdx >= parseState.Count)
                    {
                        errorMessage = CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR;
                        break;
                    }

                    existOptions = nextOpt.SequenceEqual(CmdStrings.IFEQ) ? ExistOptions.IFEQ
                        : nextOpt.SequenceEqual(CmdStrings.IFNE) ? ExistOptions.IFNE
                        : nextOpt.SequenceEqual(CmdStrings.IFDEQ) ? ExistOptions.IFDEQ : ExistOptions.IFDNE;
                    comparison = parseState.GetArgSliceByRef(tokenIdx++);
                }
                else if (nextOpt.SequenceEqual(CmdStrings.GET))
                {
                    getValue = true;
                }
                else
                {
                    if (!optUpperCased)
                    {
                        AsciiUtils.ToUpperInPlace(nextOpt);
                        optUpperCased = true;
                        continue;
                    }

                    errorMessage = CmdStrings.RESP_ERR_GENERIC_UNK_CMD;
                    break;
                }

                optUpperCased = false;
            }

            if (!errorMessage.IsEmpty)
            {
                while (!RespWriteUtils.TryWriteError(errorMessage, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            switch (expOption)
            {
                case ExpirationOption.None:
                case ExpirationOption.EX:
                case ExpirationOption.PX:
                case ExpirationOption.EXAT:
                case ExpirationOption.PXAT:
                    switch (existOptions)
                    {
                        case ExistOptions.None:
                            return getValue
                                ? NetworkSET_Conditional(RespCommand.SET, expiry, key, getValue, expOption, ref storageApi)
                                : NetworkSET_EX(RespCommand.SET, expOption, expiry, key, val, ref storageApi); // Can perform a blind update
                        case ExistOptions.XX:
                            return NetworkSET_Conditional(RespCommand.SETEXXX, expiry, key, getValue, expOption, ref storageApi);
                        case ExistOptions.NX:
                            return NetworkSET_Conditional(RespCommand.SETEXNX, expiry, key, getValue, expOption, ref storageApi);
                        case ExistOptions.IFEQ:
                        case ExistOptions.IFNE:
                        case ExistOptions.IFDEQ:
                        case ExistOptions.IFDNE:
                            return NetworkSETValueConditional(key, comparison, expiry, expOption, existOptions, getValue, ref storageApi);
                    }
                    break;
                case ExpirationOption.KEEPTTL:
                    Debug.Assert(expiry == 0); // no expiration if KEEPTTL
                    switch (existOptions)
                    {
                        case ExistOptions.None:
                            // We can never perform a blind update due to KEEPTTL
                            return NetworkSET_Conditional(RespCommand.SETKEEPTTL, expiry, key, getValue, ExpirationOption.KEEPTTL, ref storageApi);
                        case ExistOptions.XX:
                            return NetworkSET_Conditional(RespCommand.SETKEEPTTLXX, expiry, key, getValue, ExpirationOption.KEEPTTL, ref storageApi);
                        case ExistOptions.NX:
                            return NetworkSET_Conditional(RespCommand.SETEXNX, expiry, key, getValue, ExpirationOption.KEEPTTL, ref storageApi);
                        case ExistOptions.IFEQ:
                        case ExistOptions.IFNE:
                        case ExistOptions.IFDEQ:
                        case ExistOptions.IFDNE:
                            return NetworkSETValueConditional(key, comparison, expiry, expOption, existOptions, getValue, ref storageApi);
                    }
                    break;
            }

            while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_UNK_CMD, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        private bool NetworkSETValueConditional<TGarnetApi>(PinnedSpanByte key, PinnedSpanByte comparison, long expiry, ExpirationOption expOption, ExistOptions condition, bool getValue, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            long expirationTicks = 0;
            if (expOption is not (ExpirationOption.None or ExpirationOption.KEEPTTL) &&
                !TryGetSetExpiryTicks(expiry, expOption, out expirationTicks))
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_SET);

            // Pending operations and AOF replay use only the new and comparison values.
            var args = parseState.Slice(1, 2);
            var originalOption = args.GetArgSliceByRef(1);
            args.SetArgument(1, comparison);
            var cmd = (condition, expOption == ExpirationOption.KEEPTTL) switch
            {
                (ExistOptions.IFNE, true) => RespCommand.SETKEEPTTLIFNE,
                (ExistOptions.IFNE, false) => RespCommand.SETIFNE,
                (ExistOptions.IFDEQ, true) => RespCommand.SETKEEPTTLIFDEQ,
                (ExistOptions.IFDEQ, false) => RespCommand.SETIFDEQ,
                (ExistOptions.IFDNE, true) => RespCommand.SETKEEPTTLIFDNE,
                (ExistOptions.IFDNE, false) => RespCommand.SETIFDNE,
                (_, true) => RespCommand.SETKEEPTTLIFEQ,
                _ => RespCommand.SETIFEQ
            };
            var input = new StringInput(cmd, ref args, arg1: expirationTicks);
            if (getValue)
                input.header.SetSetGetFlag();

            var output = GetStringOutput();
            GarnetStatus status;
            try
            {
                status = storageApi.SET_Conditional(key, ref input, ref output);
            }
            finally
            {
                args.SetArgument(1, originalOption);
            }
            if (status == GarnetStatus.WRONGTYPE)
            {
                output.SpanByteAndMemory.Memory?.Dispose();
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else if (status == GarnetStatus.NOTFOUND && condition is not (ExistOptions.IFNE or ExistOptions.IFDNE))
            {
                output.SpanByteAndMemory.Memory?.Dispose();
                WriteNull();
            }
            else
                ProcessOutput(output.SpanByteAndMemory);

            return true;
        }

        private bool NetworkDIGEST<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.DIGEST));

            var input = new StringInput(RespCommand.DIGEST);
            var output = GetStringOutput();
            var status = storageApi.DIGEST(parseState.GetArgSliceByRef(0), ref input, ref output);
            if (status == GarnetStatus.WRONGTYPE)
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            else if (status == GarnetStatus.NOTFOUND)
                WriteNull();
            else
                ProcessOutput(output.SpanByteAndMemory);
            return true;
        }

        private unsafe bool NetworkSET_EX<TGarnetApi>(RespCommand cmd, ExpirationOption expOption, long expiry, PinnedSpanByte key, PinnedSpanByte val, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            Debug.Assert(cmd == RespCommand.SET);

            if (!TryGetSetExpiryTicks(expiry, expOption, out var valMetadata))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_SET);
            }

            var input = new StringInput(cmd, 0, valMetadata);

            storageApi.SET(key, ref input, val);

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        private bool NetworkSET_Conditional<TGarnetApi>(RespCommand cmd, long expiry, PinnedSpanByte key, bool getValue, ExpirationOption expOption, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            long inputArg = 0;
            if (expOption is not (ExpirationOption.None or ExpirationOption.KEEPTTL) &&
                !TryGetSetExpiryTicks(expiry, expOption, out inputArg))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_INVALIDEXP_IN_SET);
            }

            var input = new StringInput(cmd, ref parseState, startIdx: 1, arg1: inputArg);

            if (!getValue)
            {
                var status = storageApi.SET_Conditional(key, ref input);
                var overwroteNonString = false;

                // Type already stored in key: NX leaves it as is, other variants delete it and set unconditionally
                if (status == GarnetStatus.WRONGTYPE && cmd != RespCommand.SETEXNX)
                {
                    using (txnManager.PromoteToTransaction(TransactionStoreTypes.Main | TransactionStoreTypes.Object, key, LockType.Exclusive))
                    {
                        // KEEPTTL keeps the expiration of the value it replaces. Read it before the recheck, so a key
                        // that expires in between is found missing rather than replaced by a string without one.
                        var keepTtl = cmd is RespCommand.SETKEEPTTL or RespCommand.SETKEEPTTLXX;
                        var expiration = keepTtl ? GetExpirationTicks(key) : 0;
#if DEBUG
                        ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Set_Pause_Before_NonString_Recheck);
#endif

                        // Recheck under the lock, as the key may have changed
                        status = storageSession.SET_Conditional(key, ref input, ref storageSession.stringTransactionalContext);
                        if (status == GarnetStatus.WRONGTYPE)
                        {
                            if (keepTtl)
                                input.arg1 = expiration;

                            _ = storageSession.DELETE(key, ref storageSession.unifiedTransactionalContext);
                            input.header.cmd = RespCommand.SETEXNX;
                            status = storageSession.SET_Conditional(key, ref input, ref storageSession.stringTransactionalContext);
                            overwroteNonString = true;
                        }
                    }
                }

                // KEEPTTL without flags doesn't care whether it was found or not.
                if (cmd == RespCommand.SETKEEPTTL)
                {
                    while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                        SendAndReset();
                }
                else
                {
                    var ok = overwroteNonString || status != GarnetStatus.NOTFOUND;

                    // the status returned for SETEXNX as NOTFOUND is the expected status in the happy path, so flip the ok flag
                    if (cmd == RespCommand.SETEXNX)
                        ok = !ok;

                    if (ok)
                    {
                        while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                            SendAndReset();
                    }
                    else
                    {
                        WriteNull();
                    }
                }

                return true;
            }
            else
            {
                input.header.SetSetGetFlag();

                var output = GetStringOutput();
                var status = storageApi.SET_Conditional(key, ref input, ref output);

                if (status == GarnetStatus.WRONGTYPE)
                {
                    WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
                }
                else if (status != GarnetStatus.NOTFOUND)
                {
                    ProcessOutput(output.SpanByteAndMemory);
                }
                else
                {
                    WriteNull();
                }

                return true;
            }
        }

        /// <summary>
        /// Gets the absolute expiration of a key locked by the current transaction, in ticks, or 0 if it has none.
        /// </summary>
        private long GetExpirationTicks(PinnedSpanByte key)
        {
            Span<byte> outputSpan = stackalloc byte[32];
            var input = new UnifiedInput(RespCommand.PEXPIRETIME);
            var output = new UnifiedOutput(SpanByteAndMemory.FromPinnedSpan(outputSpan));

            if (storageSession.Read_UnifiedStore(key.ReadOnlySpan, ref input, ref output, ref storageSession.unifiedTransactionalContext) != GarnetStatus.OK)
                return 0;

            Debug.Assert(output.SpanByteAndMemory.IsSpanByte, "PEXPIRETIME reply fits in the stack buffer");
            var ptr = output.SpanByteAndMemory.SpanByte.ToPointer();
            var end = ptr + output.SpanByteAndMemory.SpanByte.length;
            if (!RespReadUtils.TryReadInt64(out var expirationMs, ref ptr, end) || expirationMs < 0)
                return 0;

            return ConvertUtils.TryUnixTimestampInMillisecondsToTicks(expirationMs, out var ticks) ? ticks : 0;
        }

        private static bool TryGetAbsoluteExpiryTicks(long expiry, bool highPrecision, out long expiryTicks)
        {
            var ticksPerUnit = highPrecision ? TimeSpan.TicksPerMillisecond : TimeSpan.TicksPerSecond;
            var currentTicks = DateTimeOffset.UtcNow.Ticks;
            if (expiry > (long.MaxValue - currentTicks) / ticksPerUnit)
            {
                expiryTicks = 0;
                return false;
            }

            expiryTicks = currentTicks + expiry * ticksPerUnit;
            return true;
        }

        private static bool TryGetSetExpiryTicks(long expiry, ExpirationOption expOption, out long expiryTicks)
        {
            switch (expOption)
            {
                case ExpirationOption.EX:
                    return TryGetAbsoluteExpiryTicks(expiry, highPrecision: false, out expiryTicks);
                case ExpirationOption.PX:
                    return TryGetAbsoluteExpiryTicks(expiry, highPrecision: true, out expiryTicks);
                case ExpirationOption.EXAT:
                    return ConvertUtils.TryUnixTimestampInSecondsToTicks(expiry, out expiryTicks);
                case ExpirationOption.PXAT:
                    return ConvertUtils.TryUnixTimestampInMillisecondsToTicks(expiry, out expiryTicks);
                default:
                    expiryTicks = 0;
                    return expiry == 0;
            }
        }

        /// <summary>
        /// Increment (INCRBY, DECRBY, INCR, DECR)
        /// </summary>
        private bool NetworkIncrement<TGarnetApi>(RespCommand cmd, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            Debug.Assert(cmd == RespCommand.INCRBY || cmd == RespCommand.DECRBY || cmd == RespCommand.INCR ||
                         cmd == RespCommand.DECR);

            if ((parseState.Count < 1 && (cmd == RespCommand.INCR || cmd == RespCommand.DECR))
                || (parseState.Count < 2 && (cmd == RespCommand.INCRBY || cmd == RespCommand.DECRBY)))
                return AbortWithWrongNumberOfArguments(cmd.ToString());

            var key = parseState.GetArgSliceByRef(0);

            long incrByValue = 0;
            if (parseState.Count > 1 && !parseState.TryGetLong(1, out incrByValue))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            // DECRBY negates its argument, and -long.MinValue does not fit in a long
            if (cmd == RespCommand.DECRBY && incrByValue == long.MinValue)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_DECR_OVERFLOW);
            }

            Span<byte> outputBuffer = stackalloc byte[NumUtils.MaximumFormatInt64Length + 1];
            var output = PinnedSpanByte.FromPinnedSpan(outputBuffer);
            StringOutput stringOutput = new(new SpanByteAndMemory(output));

            var input = new StringInput(cmd, 0, incrByValue);
            var res = storageApi.Increment(key, ref input, ref stringOutput);

            if (res == GarnetStatus.WRONGTYPE)
            {
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else
            {
                output.Length = stringOutput.SpanByteAndMemory.Length;

                if (!stringOutput.HasError)
                {
                    while (!RespWriteUtils.TryWriteIntegerFromBytes(outputBuffer.Slice(0, output.Length), ref dcurr, dend))
                        SendAndReset();
                }
                else if ((stringOutput.OutputFlags & StringOutputFlags.OverflowError) == StringOutputFlags.OverflowError)
                {
                    WriteError(CmdStrings.RESP_ERR_INCR_DECR_OVERFLOW);
                }
                else
                {
                    WriteError(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
                }
            }

            return true;
        }

        /// <summary>
        /// Increment by float (INCRBYFLOAT)
        /// </summary>
        private bool NetworkIncrementByFloat<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            var key = parseState.GetArgSliceByRef(0);

            if (!parseState.TryGetDouble(1, out var dbl))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_NOT_VALID_FLOAT);
            }

            if (double.IsInfinity(dbl))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_NAN_INFINITY_INCR);
            }

            Span<byte> outputBuffer = stackalloc byte[NumUtils.MaximumFormatDoubleLength + 1];
            var output = PinnedSpanByte.FromPinnedSpan(outputBuffer);
            StringOutput stringOutput = new(new SpanByteAndMemory(output));

            var res = storageApi.IncrementByFloat(key, ref stringOutput, dbl);

            if (res == GarnetStatus.WRONGTYPE)
            {
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else
            {
                output.Length = stringOutput.SpanByteAndMemory.Length;

                if (!stringOutput.HasError)
                {
                    WriteBulkString(output.ReadOnlySpan);
                }
                else
                {
                    // Every error flag includes the Error bit, so each flag is tested as a whole
                    if ((stringOutput.OutputFlags & StringOutputFlags.NaNOrInfinityError) == StringOutputFlags.NaNOrInfinityError)
                    {
                        WriteError(CmdStrings.RESP_ERR_GENERIC_NAN_INFINITY_INCR);
                    }
                    else if ((stringOutput.OutputFlags & StringOutputFlags.InvalidTypeError) == StringOutputFlags.InvalidTypeError)
                    {
                        WriteError(CmdStrings.RESP_ERR_NOT_VALID_FLOAT);
                    }
                    else
                    {
                        throw new GarnetException($"Unrecognized return output flags value: {stringOutput.OutputFlags}");
                    }
                }
            }

            return true;
        }

        /// <summary>
        /// APPEND command - appends value at the end of existing string
        /// </summary>
        private bool NetworkAppend<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 2)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.APPEND));

            var sbKey = parseState.GetArgSliceByRef(0);

            var input = new StringInput(RespCommand.APPEND, ref parseState, startIdx: 1);

            Span<byte> outputBuffer = stackalloc byte[NumUtils.MaximumFormatInt64Length];
            var output = StringOutput.FromPinnedSpan(outputBuffer);

            var res = storageApi.APPEND(sbKey, ref input, ref output);
            if (res == GarnetStatus.WRONGTYPE)
            {
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else if (output.HasError)
            {
                WriteError(CmdStrings.RESP_ERR_STRING_EXCEEDS_MAX_SIZE);
            }
            else
            {
                while (!RespWriteUtils.TryWriteIntegerFromBytes(outputBuffer.Slice(0, output.SpanByteAndMemory.Length), ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// PING
        /// </summary>
        private bool NetworkPING()
        {
            if (isSubscriptionSession && respProtocolVersion == 2)
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.SUSCRIBE_PONG, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_PONG, ref dcurr, dend))
                    SendAndReset();
            }
            return true;
        }

        /// <summary>
        /// ASKING
        /// </summary>
        private bool NetworkASKING()
        {
            //*1\r\n$6\r\n ASKING\r\n = 16
            if (storeWrapper.serverOptions.EnableCluster)
                SessionAsking = 2;
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        /// <summary>
        /// QUIT
        /// </summary>
        private bool NetworkQUIT()
        {
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            toDispose = true;
            return true;
        }

        /// <summary>
        /// FLUSHDB [ASYNC|SYNC] [UNSAFETRUNCATELOG]
        /// </summary>
        private bool NetworkFLUSHDB()
        {
            if (parseState.Count > 2)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.FLUSHDB));
            }

#if DEBUG
            if (txnManager.state == TxnState.Running)
                ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Failover_Pause_Before_Transactional_Flush);
#endif
            // An admitted transaction retains its cluster epoch through commit.
            if (txnManager.state != TxnState.Running)
                clusterSession?.WaitForWritesToResume();

            if (txnManager.state != TxnState.Running && storeWrapper.serverOptions.EnableCluster &&
                storeWrapper.clusterProvider.IsReplica() && !clusterSession.IsInternalWriteSession)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_FLUSHALL_READONLY_REPLICA, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            FlushDb(RespCommand.FLUSHDB);

            return true;
        }

        /// <summary>
        /// FLUSHALL [ASYNC|SYNC] [UNSAFETRUNCATELOG]
        /// </summary>
        private bool NetworkFLUSHALL()
        {
            if (parseState.Count > 3)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.FLUSHALL));
            }

#if DEBUG
            if (txnManager.state == TxnState.Running)
                ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Failover_Pause_Before_Transactional_Flush);
#endif
            if (txnManager.state != TxnState.Running)
                clusterSession?.WaitForWritesToResume();

            if (txnManager.state != TxnState.Running && storeWrapper.serverOptions.EnableCluster &&
                storeWrapper.clusterProvider.IsReplica() && !clusterSession.IsInternalWriteSession)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_FLUSHALL_READONLY_REPLICA);
            }

            FlushDb(RespCommand.FLUSHALL);

            return true;
        }

        /// <summary>
        /// Allow this connection to serve read-only commands from a replica
        /// </summary>
        /// <returns></returns>
        private bool NetworkREADONLY()
        {
            //*1\r\n$8\r\nREADONLY\r\n
            clusterSession?.SetReadOnlySession();
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        /// <summary>
        /// Restore the default behavior of redirecting commands from a replica
        /// </summary>
        /// <returns></returns>
        private bool NetworkREADWRITE()
        {
            //*1\r\n$9\r\nREADWRITE\r\n
            clusterSession?.SetReadWriteSession();
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        /// <summary>
        /// Returns the length of the string value stored at key. An -1 is returned when key is not found
        /// </summary>
        /// <typeparam name="TGarnetApi"></typeparam>
        /// <param name="storageApi"></param>
        /// <returns></returns>
        private bool NetworkSTRLEN<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.STRLEN));
            }

            //STRLEN key
            var key = parseState.GetArgSliceByRef(0);
            var status = storageApi.GET(key, out PinnedSpanByte value);

            switch (status)
            {
                case GarnetStatus.OK:
                    while (!RespWriteUtils.TryWriteInt32(value.Length, ref dcurr, dend))
                        SendAndReset();
                    break;
                case GarnetStatus.NOTFOUND:
                    while (!RespWriteUtils.TryWriteInt32(0, ref dcurr, dend))
                        SendAndReset();
                    break;
                case GarnetStatus.WRONGTYPE:
                    WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
                    break;
            }

            return true;
        }

        /// <summary>
        /// Common bits of COMMAND and COMMAND INFO implementation
        /// </summary>
        private void WriteCOMMANDResponse()
        {
            var spam = SpanByteAndMemory.FromPinnedPointer(dcurr, (int)(dend - dcurr));
            var writer = new RespMemoryWriter(respProtocolVersion, ref spam);

            try
            {
                var customCmds = customCommandManagerSession.GetAllCustomCommandsInfos();
                var cmdCount = customCmds.Count;
                var hasInfo = false;

                if (RespCommandsInfo.TryGetRespCommandsInfo(out var respCommandsInfo, true, logger))
                {
                    cmdCount += respCommandsInfo.Count;
                    hasInfo = true;
                }

                writer.WriteArrayLength(cmdCount);

                foreach (var customCmd in customCmds)
                {
                    customCmd.Value.ToRespFormat(ref writer);
                }

                if (hasInfo)
                {
                    foreach (var cmd in respCommandsInfo.Values)
                    {
                        cmd.ToRespFormat(ref writer);
                    }
                }
            }
            finally
            {
                writer.Dispose();
            }

            ProcessOutput(spam);
        }

        /// <summary>
        /// Processes COMMAND command.
        /// </summary>
        /// <returns>true if parsing succeeded correctly, false if not all tokens could be consumed and further processing is necessary.</returns>
        private bool NetworkCOMMAND()
        {
            // No additional args allowed
            if (parseState.Count != 0)
            {
                var subCommand = parseState.GetString(0);
                var errorMsg = string.Format(CmdStrings.GenericErrUnknownSubCommand, subCommand, nameof(RespCommand.COMMAND));
                while (!RespWriteUtils.TryWriteError(errorMsg, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                WriteCOMMANDResponse();
            }

            return true;
        }

        /// <summary>
        /// Processes COMMAND COUNT subcommand.
        /// </summary>
        /// <returns>true if parsing succeeded correctly, false if not all tokens could be consumed and further processing is necessary.</returns>
        private bool NetworkCOMMAND_COUNT()
        {
            // No additional args allowed
            if (parseState.Count != 0)
            {
                return AbortWithWrongNumberOfArguments("COMMAND|COUNT");
            }

            if (!RespCommandsInfo.TryGetRespCommandsInfoCount(out var respCommandCount, true, logger))
            {
                respCommandCount = 0;
            }

            var commandCount = customCommandManagerSession.GetCustomCommandInfoCount() + respCommandCount;

            while (!RespWriteUtils.TryWriteInt32(commandCount, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// Processes COMMAND DOCS subcommand.
        /// </summary>
        /// <returns>true if parsing succeeded correctly, false if not all tokens could be consumed and further processing is necessary.</returns>
        private bool NetworkCOMMAND_DOCS()
        {
            var count = parseState.Count;

            var spam = SpanByteAndMemory.FromPinnedPointer(dcurr, (int)(dend - dcurr));
            var writer = new RespMemoryWriter(respProtocolVersion, ref spam);

            try
            {
                if (count == 0)
                {
                    if (RespCommandDocs.TryGetRespCommandsDocs(out var cmdsDocs, true, logger))
                    {
                        // Typical command docs output is larger than the default network buffer (1 << 17).
                        // Sizing in advance skips copying bytes later.
                        writer.Realloc(1 << 18);

                        var customCmds = customCommandManagerSession.GetAllCustomCommandsDocs();
                        writer.WriteMapLength(cmdsDocs.Count + customCmds.Count);

                        foreach (var cmdDocs in cmdsDocs.Values)
                        {
                            cmdDocs.ToRespFormat(ref writer);
                        }

                        foreach (var customCmd in customCmds)
                        {
                            customCmd.Value.ToRespFormat(ref writer);
                        }
                    }
                    else
                    {
                        writer.WriteEmptyMap();
                    }
                }
                else
                {
                    List<RespCommandDocs> docs = [];
                    for (var i = 0; i < count; i++)
                    {
                        var cmdName = parseState.GetString(i);
                        if (RespCommandDocs.TryGetRespCommandDocs(cmdName, out var cmdDocs, true, true, logger) ||
                            customCommandManagerSession.TryGetCustomCommandDocs(cmdName, out cmdDocs))
                        {
                            docs.Add(cmdDocs);
                        }
                    }

                    writer.WriteMapLength(docs.Count);
                    foreach (var cmdDocs in docs)
                    {
                        cmdDocs.ToRespFormat(ref writer);
                    }
                }
            }
            finally
            {
                writer.Dispose();
            }

            ProcessOutput(spam);
            return true;
        }

        /// <summary>
        /// Processes COMMAND INFO subcommand.
        /// </summary>
        /// <returns>true if parsing succeeded correctly, false if not all tokens could be consumed and further processing is necessary.</returns>
        private bool NetworkCOMMAND_INFO()
        {
            var count = parseState.Count;
            if (count == 0)
            {
                // Zero arg case is equivalent to COMMAND w/o subcommand
                WriteCOMMANDResponse();
            }
            else
            {
                var spam = SpanByteAndMemory.FromPinnedPointer(dcurr, (int)(dend - dcurr));
                var writer = new RespMemoryWriter(respProtocolVersion, ref spam);

                try
                {
                    writer.WriteArrayLength(count);

                    for (var i = 0; i < count; i++)
                    {
                        var cmdName = parseState.GetString(i);

                        if (RespCommandsInfo.TryGetRespCommandInfo(cmdName, out var cmdInfo, true, true, logger) ||
                            customCommandManagerSession.TryGetCustomCommandInfo(cmdName, out cmdInfo))
                        {
                            cmdInfo.ToRespFormat(ref writer);
                        }
                        else
                        {
                            writer.WriteNull();
                        }
                    }
                }
                finally
                {
                    writer.Dispose();
                }

                ProcessOutput(spam);
            }

            return true;
        }

        /// <summary>
        /// Processes COMMAND GETKEYS subcommand.
        /// </summary>
        private bool NetworkCOMMAND_GETKEYS()
        {
            if (parseState.Count == 0)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.COMMAND_GETKEYS));
            }

            var cmdName = parseState.GetString(0);

            // Try to parse command and get its simplified info
            if (!TryGetSimpleCommandInfo(cmdName, out var simpleCmdInfo))
                return AbortWithErrorMessage(CmdStrings.RESP_INVALID_COMMAND_SPECIFIED);

            // If command has no key specifications, abort with error
            if (simpleCmdInfo.KeySpecs == null || simpleCmdInfo.KeySpecs.Length == 0)
                return AbortWithErrorMessage(CmdStrings.RESP_COMMAND_HAS_NO_KEY_ARGS);

            // Extract command keys from parse state and key specification
            // An offset is applied to the parse state, as the command (and possibly subcommand) are included in the parse state.
            var slicedParseState = parseState.Slice(simpleCmdInfo.IsSubCommand ? 2 : 1);
            var keys = slicedParseState.ExtractCommandKeys(simpleCmdInfo);

            while (!RespWriteUtils.TryWriteArrayLength(keys.Length, ref dcurr, dend))
                SendAndReset();

            foreach (var key in keys)
            {
                WriteBulkString(key.Span);
            }

            return true;
        }

        /// <summary>
        /// Processes COMMAND GETKEYSANDFLAGS subcommand.
        /// </summary>
        private bool NetworkCOMMAND_GETKEYSANDFLAGS()
        {
            if (parseState.Count == 0)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.COMMAND_GETKEYSANDFLAGS));
            }

            var cmdName = parseState.GetString(0);

            // Try to parse command and get its simplified info
            if (!TryGetSimpleCommandInfo(cmdName, out var simpleCmdInfo))
                return AbortWithErrorMessage(CmdStrings.RESP_INVALID_COMMAND_SPECIFIED);

            // If command has no key specifications, abort with error
            if (simpleCmdInfo.KeySpecs == null || simpleCmdInfo.KeySpecs.Length == 0)
                return AbortWithErrorMessage(CmdStrings.RESP_COMMAND_HAS_NO_KEY_ARGS);

            // Extract command keys from parse state and key specification
            // An offset is applied to the parse state, as the command (and possibly subcommand) are included in the parse state.
            var slicedParseState = parseState.Slice(simpleCmdInfo.IsSubCommand ? 2 : 1);
            var keysAndFlags = slicedParseState.ExtractCommandKeysAndFlags(simpleCmdInfo);

            while (!RespWriteUtils.TryWriteArrayLength(keysAndFlags.Length, ref dcurr, dend))
                SendAndReset();

            for (var i = 0; i < keysAndFlags.Length; i++)
            {
                while (!RespWriteUtils.TryWriteArrayLength(2, ref dcurr, dend))
                    SendAndReset();

                WriteBulkString(keysAndFlags[i].Item1.Span);

                var flags = EnumUtils.GetEnumDescriptions(keysAndFlags[i].Item2);
                WriteSetLength(flags.Length);

                foreach (var flag in flags)
                {
                    WriteBulkString(Encoding.ASCII.GetBytes(flag));
                }
            }

            return true;
        }

        private bool NetworkECHO()
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.ECHO));
            }

            var message = parseState.GetArgSliceByRef(0).ReadOnlySpan;
            WriteDirectLargeRespString(message);
            return true;
        }

        // HELLO [protover [AUTH username password] [SETNAME clientname]]
        private bool NetworkHELLO()
        {
            var count = parseState.Count;
            if (count > 6)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.HELLO));
            }

            byte? tmpRespProtocolVersion = null;
            ReadOnlySpan<byte> authUsername = default, authPassword = default;
            string tmpClientName = null;
            string errorMsg = default;

            if (count > 0)
            {
                var tokenIdx = 0;
                // Validate protocol version
                if (!parseState.TryGetInt(tokenIdx++, out var localRespProtocolVersion))
                {
                    return AbortWithErrorMessage(CmdStrings.RESP_ERR_PROTOCOL_VALUE_IS_NOT_INTEGER);
                }

                if (localRespProtocolVersion is < 2 or > 3)
                {
                    return AbortWithErrorMessage(CmdStrings.RESP_ERR_UNSUPPORTED_PROTOCOL_VERSION);
                }

                tmpRespProtocolVersion = (byte)localRespProtocolVersion;

                while (tokenIdx < count)
                {
                    var param = parseState.GetArgSliceByRef(tokenIdx++).ReadOnlySpan;

                    if (param.EqualsUpperCaseSpanIgnoringCase(CmdStrings.AUTH))
                    {
                        if (count - tokenIdx < 2)
                        {
                            errorMsg = string.Format(CmdStrings.GenericSyntaxErrorOption, nameof(RespCommand.HELLO),
                                nameof(CmdStrings.AUTH));
                            break;
                        }

                        authUsername = parseState.GetArgSliceByRef(tokenIdx++).ReadOnlySpan;
                        authPassword = parseState.GetArgSliceByRef(tokenIdx++).ReadOnlySpan;
                    }
                    else if (param.EqualsUpperCaseSpanIgnoringCase(CmdStrings.SETNAME))
                    {
                        if (count - tokenIdx < 1)
                        {
                            errorMsg = string.Format(CmdStrings.GenericSyntaxErrorOption, nameof(RespCommand.HELLO),
                                nameof(CmdStrings.SETNAME));
                            break;
                        }

                        if (!parseState.TryGetClientName(tokenIdx++, out tmpClientName))
                        {
                            return AbortWithErrorMessage(CmdStrings.RESP_ERR_INVALID_CLIENT_NAME);
                        }
                    }
                    else
                    {
                        errorMsg = string.Format(CmdStrings.GenericSyntaxErrorOption, nameof(RespCommand.HELLO),
                            Encoding.ASCII.GetString(param));
                        break;
                    }
                }
            }

            if (errorMsg != default)
            {
                while (!RespWriteUtils.TryWriteError(errorMsg, ref dcurr, dend))
                    SendAndReset();

                return true;
            }

            ProcessHelloCommand(tmpRespProtocolVersion, authUsername, authPassword, tmpClientName);
            return true;
        }

        private bool NetworkTIME()
        {
            if (parseState.Count != 0)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.TIME));
            }

            var utcTime = DateTimeOffset.UtcNow;
            var seconds = utcTime.ToUnixTimeSeconds();
            var uSeconds = utcTime.ToString("ffffff");
            var response = $"*2\r\n${seconds.ToString().Length}\r\n{seconds}\r\n${uSeconds.Length}\r\n{uSeconds}\r\n";

            while (!RespWriteUtils.TryWriteAsciiDirect(response, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        private bool NetworkAUTH()
        {
            // AUTH [<username>] <password>
            var count = parseState.Count;
            if (count < 1 || count > 2)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.AUTH));
            }

            ReadOnlySpan<byte> username = default;

            // Optional Argument: <username>
            var passwordTokenIdx = 0;
            if (count == 2)
            {
                username = parseState.GetArgSliceByRef(0).ReadOnlySpan;
                passwordTokenIdx = 1;
            }

            // Mandatory Argument: <password>
            var password = parseState.GetArgSliceByRef(passwordTokenIdx).ReadOnlySpan;

            // NOTE: Some authenticators cannot accept username/password pairs
            if (!_authenticator.CanAuthenticate)
            {
                while (!RespWriteUtils.TryWriteError("ERR Client sent AUTH, but configured authenticator does not accept passwords"u8, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // XXX: There should be high-level AuthenticatorException
            if (this.AuthenticateUser(username, password))
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                if (username.IsEmpty)
                {
                    while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_WRONGPASS_INVALID_PASSWORD, ref dcurr, dend))
                        SendAndReset();
                }
                else
                {
                    while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_WRONGPASS_INVALID_USERNAME_PASSWORD, ref dcurr, dend))
                        SendAndReset();
                }
            }
            return true;
        }

        //MEMORY USAGE key [SAMPLES count]
        private bool NetworkMemoryUsage<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            var count = parseState.Count;
            if (count != 1 && count != 3)
            {
                return AbortWithWrongNumberOfArguments(
                    $"{nameof(RespCommand.MEMORY)}|{Encoding.ASCII.GetString(CmdStrings.USAGE)}");
            }

            var key = parseState.GetArgSliceByRef(0);

            if (count == 3)
            {
                // Calculations for nested types do not apply to garnet, but we are checking syntax for API compatibility
                if (!parseState.GetArgSliceByRef(1).ReadOnlySpan.EqualsUpperCaseSpanIgnoringCase(CmdStrings.SAMPLES))
                {
                    return AbortWithErrorMessage(CmdStrings.RESP_SYNTAX_ERROR);
                }

                // Validate samples count
                if (!parseState.TryGetInt(2, out var samples))
                {
                    return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
                }

                if (samples < 0)
                {
                    return AbortWithErrorMessage(CmdStrings.RESP_SYNTAX_ERROR);
                }
            }

            // Prepare input
            var input = new UnifiedInput(RespCommand.MEMORY_USAGE);

            // Prepare UnifiedOutput output
            var output = GetUnifiedOutput();

            var status = storageApi.MEMORYUSAGE(key, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else
            {
                WriteNull();
            }

            return true;
        }

        /// <summary>
        /// OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ key
        /// </summary>
        private bool NetworkOBJECT<TGarnetApi>(RespCommand subCommand, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                var subCommandName = subCommand switch
                {
                    RespCommand.OBJECT_ENCODING => "object|encoding",
                    RespCommand.OBJECT_FREQ => "object|freq",
                    RespCommand.OBJECT_IDLETIME => "object|idletime",
                    _ => "object|refcount",
                };
                return AbortWithWrongNumberOfArguments(subCommandName);
            }

            var key = parseState.GetArgSliceByRef(0);

            var input = new UnifiedInput(subCommand);
            var output = GetUnifiedOutput();

            var status = storageApi.OBJECT(key, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else
            {
                // Missing key: reply with nil for all OBJECT subcommands.
                WriteNull();
            }

            return true;
        }

        /// <summary>
        /// OBJECT HELP
        /// </summary>
        private bool NetworkOBJECTHELP()
        {
            if (parseState.Count != 0)
            {
                return AbortWithWrongNumberOfArguments("object|help");
            }

            ReadOnlySpan<string> objectCommands =
            [
                "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "ENCODING <key>",
                "\tReturn the kind of internal representation used in order to store the value associated with a <key>.",
                "FREQ <key>",
                "\tNot supported in Garnet: always returns an error, as access frequency (LFU) is not tracked.",
                "IDLETIME <key>",
                "\tReturn the idle time of the <key>. Garnet does not track per-key idle time, so this is always 0.",
                "REFCOUNT <key>",
                "\tReturn the number of references of the value associated with the <key>. Garnet does not share value objects, so this is always 1.",
                "HELP",
                "\tPrints this help.",
            ];

            WriteArrayLength(objectCommands.Length);
            foreach (var command in objectCommands)
            {
                WriteSimpleString(command);
            }

            return true;
        }

        /// <summary>
        /// ASYNC [ON|OFF|BARRIER]
        /// </summary>
        private bool NetworkASYNC()
        {
            if (respProtocolVersion <= 2)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_NOT_SUPPORTED_RESP2);
            }

            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.ASYNC));
            }

            var param = parseState.GetArgSliceByRef(0).ReadOnlySpan;
            if (param.EqualsUpperCaseSpanIgnoringCase(CmdStrings.ON))
            {
                useAsync = true;
            }
            else if (param.EqualsUpperCaseSpanIgnoringCase(CmdStrings.OFF))
            {
                useAsync = false;
            }
            else if (param.EqualsUpperCaseSpanIgnoringCase(CmdStrings.BARRIER))
            {
                if (asyncCompleted < asyncStarted)
                {
                    asyncDone = new(0);
                    if (dcurr > networkSender.GetResponseObjectHead())
                        Send(networkSender.GetResponseObjectHead());
                    try
                    {
                        networkSender.ExitAndReturnResponseObject();
                        while (asyncCompleted < asyncStarted) asyncDone.Wait();
                        asyncDone.Dispose();
                        asyncDone = null;
                    }
                    finally
                    {
                        networkSender.EnterAndGetResponseObject(out dcurr, out dend);
                    }
                }
            }
            else
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_SYNTAX_ERROR, ref dcurr, dend))
                    SendAndReset();

                return true;
            }

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// Process the HELLO command
        /// </summary>
        void ProcessHelloCommand(byte? respProtocolVersion, ReadOnlySpan<byte> username, ReadOnlySpan<byte> password, string clientName)
        {
            // Per RESP3 specifications and observed reference behaviour,
            // every failure in validation or authentication should prevent
            // the entire command from being run. For example,
            // "HELLO 3 AUTH user password SETNAME name" should not change protocol or name if
            // the user authentication fails for any reason.
            //
            // So we must do things in a particular order:
            // First, validations, if passes then user authentication, and only then if it's fine,
            // protocol and name changes.
            if (respProtocolVersion.HasValue && (respProtocolVersion.Value != this.respProtocolVersion) &&
                (asyncCompleted < asyncStarted))
            {
                WriteError(CmdStrings.RESP_ERR_ASYNC_PROTOCOL_CHANGE);
                return;
            }

            if (!username.IsEmpty)
            {
                if (!this.AuthenticateUser(username, password))
                {
                    if (username.IsEmpty)
                    {
                        WriteError(CmdStrings.RESP_WRONGPASS_INVALID_PASSWORD);
                    }
                    else
                    {
                        WriteError(CmdStrings.RESP_WRONGPASS_INVALID_USERNAME_PASSWORD);
                    }
                    return;
                }
            }

            if (respProtocolVersion.HasValue && (respProtocolVersion.Value != this.respProtocolVersion))
            {
                UpdateRespProtocolVersion(respProtocolVersion.Value);
            }

            if (clientName != null)
            {
                this.clientName = clientName;
            }

            (string, object)[] helloResult =
                [
                    ("server", "redis"),
                    ("version", storeWrapper.redisProtocolVersion),
                    ("garnet_version", storeWrapper.version),
                    ("proto", (long)this.respProtocolVersion),
                    ("id", Id),
                    ("mode", storeWrapper.serverOptions.EnableCluster ? "cluster" : "standalone"),
                    ("role", storeWrapper.serverOptions.EnableCluster && storeWrapper.clusterProvider.IsReplica() ? "replica" : "master"),
                ];

            WriteMapLength(helloResult.Length + 1);
            for (var i = 0; i < helloResult.Length; i++)
            {
                while (!RespWriteUtils.TryWriteAsciiBulkString(helloResult[i].Item1, ref dcurr, dend))
                    SendAndReset();
                if (helloResult[i].Item2 is long value)
                {
                    while (!RespWriteUtils.TryWriteInt64(value, ref dcurr, dend))
                        SendAndReset();
                }
                else
                {
                    while (!RespWriteUtils.TryWriteAsciiBulkString(helloResult[i].Item2.ToString(), ref dcurr, dend))
                        SendAndReset();
                }
            }
            while (!RespWriteUtils.TryWriteAsciiBulkString("modules", ref dcurr, dend))
                SendAndReset();
            while (!RespWriteUtils.TryWriteEmptyArray(ref dcurr, dend))
                SendAndReset();
        }

        /// <summary>
        /// Common logic for FLUSHDB and FLUSHALL
        /// </summary>
        /// <param name="cmd">RESP command (FLUSHDB / FLUSHALL)</param>
        void FlushDb(RespCommand cmd)
        {
            Debug.Assert(cmd is RespCommand.FLUSHDB or RespCommand.FLUSHALL);
            var unsafeTruncateLog = false;
            var async = false;
            var sync = false;
            var syntaxError = false;

            var count = parseState.Count;
            for (var i = 0; i < count; i++)
            {
                var nextToken = parseState.GetArgSliceByRef(i).ReadOnlySpan;

                if (nextToken.EqualsUpperCaseSpanIgnoringCase(CmdStrings.UNSAFETRUNCATELOG))
                {
                    if (unsafeTruncateLog)
                    {
                        syntaxError = true;
                        break;
                    }

                    unsafeTruncateLog = true;
                }
                else if (nextToken.EqualsUpperCaseSpanIgnoringCase(CmdStrings.ASYNC))
                {
                    if (sync || async)
                    {
                        syntaxError = true;
                        break;
                    }

                    async = true;
                }
                else if (nextToken.EqualsUpperCaseSpanIgnoringCase(CmdStrings.SYNC))
                {
                    if (sync || async)
                    {
                        syntaxError = true;
                        break;
                    }

                    sync = true;
                }
                else
                {
                    syntaxError = true;
                    break;
                }
            }

            if (syntaxError)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_SYNTAX_ERROR, ref dcurr, dend))
                    SendAndReset();
                return;
            }

            var dbId = activeDbId;
            if (async)
            {
                _ = Task.Run(() =>
                {
                    try
                    {
#if DEBUG
                        ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Flush_Pause_Before_Async_Execution);
#endif
                        ExecuteFlushDb(cmd, unsafeTruncateLog, dbId);
                    }
                    catch (Exception ex)
                    {
                        logger?.LogError(ex, "Asynchronous {command} failed for database {databaseId}", cmd, dbId);
                    }
                });
            }
            else if (txnManager.HasDatabaseFlushLocks)
                txnManager.FlushDatabase(cmd, unsafeTruncateLog);
            else
                ExecuteFlushDb(cmd, unsafeTruncateLog, dbId);

            logger?.LogInformation($"Running {nameof(cmd)} {{async}} {{mode}}", async ? "async" : "sync", unsafeTruncateLog ? " with unsafetruncatelog." : string.Empty);
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
        }

        void ExecuteFlushDb(RespCommand cmd, bool unsafeTruncateLog, int dbId)
        {
            switch (cmd)
            {
                case RespCommand.FLUSHDB:
                    storeWrapper.FlushDatabase(unsafeTruncateLog, dbId);
                    break;
                case RespCommand.FLUSHALL:
                    storeWrapper.FlushAllDatabases(unsafeTruncateLog);
                    break;
            }
        }

        /// <summary>
        /// Writes a string describing the given session into the string builder.
        /// Does not append a new line.
        ///
        /// Not all Redis fields are written as they do not all have Garnet equivalents.
        /// </summary>
        private static void WriteClientInfo(IClusterProvider provider, StringBuilder into, RespServerSession targetSession, long nowMilliseconds)
        {
            var id = targetSession.Id;
            var remoteEndpoint = targetSession.networkSender.RemoteEndpointName;
            var localEndpoint = targetSession.networkSender.LocalEndpointName;
            var clientName = targetSession.clientName;
            var user = targetSession._userHandle?.User;
            var db = targetSession.activeDbId;
            var resp = targetSession.respProtocolVersion;
            var nodeId = targetSession?.clusterSession?.RemoteNodeId;

            into.Append($"id={id}");
            into.Append($" addr={remoteEndpoint}");
            into.Append($" laddr={localEndpoint}");
            if (clientName is not null)
            {
                into.Append($" name={clientName}");
            }

            var ageSec = (nowMilliseconds - targetSession.CreationTicks) / 1_000;

            into.Append($" age={ageSec}");

            if (user is not null)
            {
                into.Append($" user={user.Name}");
            }

            if (provider is not null && nodeId is not null)
            {
                if (provider.IsReplica(nodeId))
                {
                    into.Append($" flags=S");
                }
                else
                {
                    into.Append($" flags=M");
                }
            }
            else
            {
                if (targetSession.isSubscriptionSession)
                {
                    into.Append($" flags=P");
                }
                else
                {
                    into.Append($" flags=N");
                }
            }

            into.Append($" db={db}");
            into.Append($" resp={resp}");
            into.Append($" lib-name={targetSession.clientLibName}");
            into.Append($" lib-ver={targetSession.clientLibVersion}");
        }

        bool ParseGETAndKey(ref PinnedSpanByte key)
        {
            // Speculative small compare on the next command's RESP framing (including the GET token): skip the
            // full parse + backoff when it cannot be a GET (e.g. the SET in a GET/SET pipeline, or a same-shaped
            // TTL/DEL), avoiding a double-parse. A miss only forgoes batching — it is never incorrect.
            if (!NextCommandMaybeGet())
                return false;

            var oldEndReadHead = readHead = endReadHead;
            var cmd = ParseCommand(writeErrorOnFailure: true, out var success);
            if (!success || cmd != RespCommand.GET)
            {
                // If we either find no command or a different command, we back off
                endReadHead = readHead = oldEndReadHead;
                return false;
            }

            // Keys past the first bypass the per-command CanServeSlot in ProcessMessages. In cluster mode,
            // verify this one here; if it is not servable, back off so the dispatch loop re-reads it and
            // writes the -MOVED/-ASK redirect in order.
            if (clusterSession != null && !CanServeSlotNoResponse(RespCommand.GET))
            {
                endReadHead = readHead = oldEndReadHead;
                return false;
            }

            key = parseState.GetArgSliceByRef(0);
            return true;
        }

        /// <summary>
        /// RESP framing of <c>GET key</c> up to and including the command token: <c>*2\r\n$3\r\nGET\r\n</c>.
        /// Used as a single small compare so the scatter-gather look-ahead rejects any non-GET next command —
        /// both a different shape (e.g. SET, which is <c>*3...</c>) and a same-shaped 3-byte command (e.g. TTL,
        /// DEL) — without a full parse. Lowercase <c>get</c> simply misses and forgoes batching (never incorrect).
        /// </summary>
        static ReadOnlySpan<byte> GetCommandRespPrefix => "*2\r\n$3\r\nGET\r\n"u8;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool NextCommandMaybeGet()
            => bytesRead - endReadHead >= GetCommandRespPrefix.Length &&
               new ReadOnlySpan<byte>(recvBufferPtr + endReadHead, GetCommandRespPrefix.Length).SequenceEqual(GetCommandRespPrefix);

        private bool TryGetSimpleCommandInfo(string cmdName, out SimpleRespCommandInfo simpleCmdInfo)
        {
            simpleCmdInfo = SimpleRespCommandInfo.Default;

            // Try to parse known command from name and obtain its command info
            if (!Enum.TryParse<RespCommand>(cmdName, true, out var cmd) ||
                !RespCommandsInfo.TryGetSimpleRespCommandInfo(cmd, out simpleCmdInfo, logger))
            {
                // If we no known command or info was found, attempt to find custom command
                if (storeWrapper.customCommandManager.TryGetCustomCommandInfo(cmdName, out var cmdInfo))
                {
                    cmdInfo.PopulateSimpleCommandInfo(ref simpleCmdInfo);
                }
                else
                {
                    // No matching command was found
                    return false;
                }
            }

            return true;
        }

        static void SetResult(int c, ref int firstPending, ref (GarnetStatus, StringOutput)[] outputArr,
            GarnetStatus status, StringOutput output)
        {
            const int initialBatchSize = 8; // number of items in initial batch
            if (firstPending == -1)
            {
                // Lazily allocate the per-session output array on first pending entry of a session.
                // Subsequent batches reuse the (possibly grown) array via the cached session field,
                // so steady-state pipelines never allocate here after the first batch.
                outputArr ??= new (GarnetStatus, StringOutput)[initialBatchSize];
                firstPending = c;
            }

            Debug.Assert(firstPending >= 0);
            Debug.Assert(c >= firstPending);
            Debug.Assert(outputArr != null);

            if (c - firstPending >= outputArr.Length)
            {
                int newCount = (int)BitOperations.RoundUpToPowerOf2((uint)(c - firstPending + 1));
                var outputArr2 = new (GarnetStatus, StringOutput)[newCount];
                Array.Copy(outputArr, outputArr2, outputArr.Length);
                outputArr = outputArr2;
            }

            outputArr[c - firstPending] = (status, output);
        }
    }
}