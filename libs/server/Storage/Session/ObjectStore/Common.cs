// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Garnet.common;
using Garnet.common.Parsing;
using Tsavorite.core;

namespace Garnet.server
{
    sealed partial class StorageSession : IDisposable
    {
        #region Common ObjectStore Methods

        /// <summary>
        /// Perform RMW operation in object store
        /// </summary>
        /// <typeparam name="TObjectContext"></typeparam>
        /// <param name="key"></param>
        /// <param name="input"></param>
        /// <param name="objectContext"></param>
        /// <param name="output"></param>
        /// <returns></returns>
        GarnetStatus RMWObjectStoreOperation<TObjectContext>(ReadOnlySpan<byte> key, ref ObjectInput input, ref TObjectContext objectContext, ref ObjectOutput output)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            if (objectContext.Session is null)
                ThrowObjectStoreUninitializedException();

            // Perform RMW on object store
            var status = objectContext.RMW((FixedSpanByteKey)key, ref input, ref output);

            return CompletePendingAndGetGarnetStatus(status, ref objectContext, ref output);
        }

        /// <summary>
        /// Perform Read operation in object store
        /// </summary>
        /// <typeparam name="TObjectContext"></typeparam>
        /// <param name="key"></param>
        /// <param name="input"></param>
        /// <param name="objectContext"></param>
        /// <param name="output"></param>
        /// <returns></returns>
        GarnetStatus ReadObjectStoreOperation<TObjectContext>(ReadOnlySpan<byte> key, ref ObjectInput input, ref TObjectContext objectContext, ref ObjectOutput output)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            if (objectContext.Session is null)
                ThrowObjectStoreUninitializedException();

            // Perform read on object store
            var status = objectContext.Read((FixedSpanByteKey)key, ref input, ref output);

            return CompletePendingAndGetGarnetStatus(status, ref objectContext, ref output);
        }

        /// <summary>
        /// Common functionality for executing SSCAN, HSCAN and ZSCAN
        /// </summary>
        /// <param name="objectType"></param>
        /// <param name="key">The key of the object</param>
        /// <param name="cursor">The value of the cursor</param>
        /// <param name="match">The pattern to match</param>
        /// <param name="count">Limit number for the response</param>
        /// <param name="items">The list of items for the response</param>
        /// <param name="objectContext"></param>
        public unsafe GarnetStatus ObjectScan<TObjectContext>(GarnetObjectType objectType, PinnedSpanByte key, long cursor, string match, int count, out PinnedSpanByte[] items, ref TObjectContext objectContext)
             where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            Debug.Assert(objectType is GarnetObjectType.Hash or GarnetObjectType.Set or GarnetObjectType.SortedSet);

            items = default;

            if (key.Length == 0)
                return GarnetStatus.OK;

            if (string.IsNullOrEmpty(match))
                match = "*";

            // Prepare the parse state
            var matchPattern = match.Trim();

            var cursorLength = NumUtils.CountDigits(cursor);
            var countLength = NumUtils.CountDigits(count);

            // Calculate # of bytes to store parameters
            var sliceBytes = cursorLength +
                             CmdStrings.MATCH.Length +
                             matchPattern.Length +
                             CmdStrings.COUNT.Length +
                             countLength;

            // Get buffer from scratch buffer manager
            var paramsSlice = scratchBufferBuilder.CreateArgSlice(sliceBytes);
            var paramsSpan = paramsSlice.Span;
            var paramsSpanOffset = 0;

            // Store parameters in buffer
            // cursor
            var cursorSpan = paramsSpan.Slice(paramsSpanOffset, cursorLength);
            NumUtils.WriteInt64(cursor, cursorSpan);
            paramsSpanOffset += cursorLength;
            var cursorSlice = PinnedSpanByte.FromPinnedSpan(cursorSpan);

            // MATCH
            var matchSpan = paramsSpan.Slice(paramsSpanOffset, CmdStrings.MATCH.Length);
            CmdStrings.MATCH.CopyTo(matchSpan);
            paramsSpanOffset += CmdStrings.MATCH.Length;
            var matchSlice = PinnedSpanByte.FromPinnedSpan(matchSpan);

            // Pattern
            var patternSpan = paramsSpan.Slice(paramsSpanOffset, matchPattern.Length);
            _ = Encoding.ASCII.GetBytes(matchPattern, patternSpan);
            paramsSpanOffset += matchPattern.Length;
            var matchPatternSlice = PinnedSpanByte.FromPinnedSpan(patternSpan);

            // COUNT
            var countSpan = paramsSpan.Slice(paramsSpanOffset, CmdStrings.COUNT.Length);
            CmdStrings.COUNT.CopyTo(countSpan);
            paramsSpanOffset += CmdStrings.COUNT.Length;
            var countSlice = PinnedSpanByte.FromPinnedSpan(countSpan);

            // Value
            var countValueSpan = paramsSpan.Slice(paramsSpanOffset, countLength);
            _ = NumUtils.WriteInt64(count, countValueSpan);
            var countValueSlice = PinnedSpanByte.FromPinnedSpan(countValueSpan);

            parseState.InitializeWithArguments(cursorSlice, matchSlice, matchPatternSlice,
                countSlice, countValueSlice);

            // Prepare the input
            var header = new RespInputHeader(objectType);
            var input = new ObjectInput(header, ref parseState, arg2: runtimeConfig.GetInt(ServerConfigType.OBJECT_SCAN_COUNT_LIMIT));

            switch (objectType)
            {
                case GarnetObjectType.Set:
                    input.header.SetOp = SetOperation.SSCAN;
                    break;
                case GarnetObjectType.Hash:
                    input.header.HashOp = HashOperation.HSCAN;
                    break;
                case GarnetObjectType.SortedSet:
                    input.header.SortedSetOp = SortedSetOperation.ZSCAN;
                    break;
            }

            var output = new ObjectOutput();
            var status = ReadObjectStoreOperation(key.ReadOnlySpan, ref input, ref objectContext, ref output);

            scratchBufferBuilder.RewindScratchBuffer(paramsSlice);

            items = default;
            if (status == GarnetStatus.OK)
                items = ProcessRespArrayOutput(output, out _, isScanOutput: true);

            return status;

        }

        /// <summary>
        /// Converts an array of elements in RESP format to ArgSlice[] type
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <param name="error">A description of the error, if there is any</param>
        /// <param name="isScanOutput">True when the output comes from HSCAN, ZSCAN OR SSCAN command</param>
        /// <returns></returns>
        /// <remarks>An RESP3 array in array will be flattened into the return array. RESP3 map/set types will be returned as arrays.</remarks>
        /// <example>"*2\r\n*2\r\n$1\r\na\r\n,0\r\n*2\r\n$1\r\nb\r\n,1\r\n" will return [a, 0, b, 1]</example>
        unsafe PinnedSpanByte[] ProcessRespArrayOutput(ObjectOutput output, out string error, bool isScanOutput = false)
        {
            if (functionsState.respProtocolVersion >= 3)
                return ProcessResp3ArrayOutput(output, out error, isScanOutput);

            return ProcessResp2ArrayOutput(output, out error, isScanOutput);
        }

        /// <summary>
        /// Converts an array of elements in RESP format to ArgSlice[] type
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <param name="error">A description of the error, if there is any</param>
        /// <param name="isScanOutput">True when the output comes from HSCAN, ZSCAN OR SSCAN command</param>
        /// <returns></returns>
        private unsafe PinnedSpanByte[] ProcessResp2ArrayOutput(ObjectOutput output, out string error, bool isScanOutput)
        {
            PinnedSpanByte[] elements = default;
            error = default;

            // For reading the elements in the output
            byte* element = null;
            var len = 0;

            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;

            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;
                    var end = outputPtr + outputSpan.Length;

                    if (*refPtr == '-')
                    {
                        if (!RespReadUtils.TryReadErrorAsString(out error, ref refPtr, end))
                            return default;
                    }
                    else if (*refPtr == '*')
                    {
                        if (isScanOutput)
                        {
                            // Read the first two elements
                            if (!RespReadUtils.TryReadUnsignedArrayLength(out var outerArraySize, ref refPtr, end))
                                return default;

                            element = null;
                            len = 0;
                            // Read cursor value
                            if (!RespReadUtils.TryReadPtrWithLengthHeader(ref element, ref len, ref refPtr, end))
                                return default;
                        }

                        // Get the number of elements
                        if (!RespReadUtils.TryReadUnsignedArrayLength(out var arraySize, ref refPtr, end))
                            return default;

                        // Create the argslice[]
                        elements = new PinnedSpanByte[isScanOutput ? arraySize + 1 : arraySize];

                        var i = 0;
                        if (isScanOutput)
                            elements[i++] = PinnedSpanByte.FromPinnedPointer(element, len);

                        for (; i < elements.Length; i++)
                        {
                            element = null;
                            len = 0;
                            if (RespReadUtils.TryReadPtrWithLengthHeader(ref element, ref len, ref refPtr, end))
                            {
                                elements[i] = PinnedSpanByte.FromPinnedPointer(element, len);
                            }
                        }
                    }
                    else
                    {
                        byte* result = null;
                        len = 0;
                        if (!RespReadUtils.TryReadPtrWithLengthHeader(ref result, ref len, ref refPtr, end))
                            return default;
                        elements = [PinnedSpanByte.FromPinnedPointer(result, len)];
                    }

                    CopyPinnedSpanByteArrayToScratchBuffer(elements, ref output);
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            return elements;
        }

        private unsafe PinnedSpanByte[] ProcessResp3ArrayOutput(ObjectOutput output, out string error, bool isScanOutput)
        {
            // We support arrays ('*'), RSEP3 sets ('~') and RESP3 maps ('%').
            // All are returned as arrays.
            // Returning other types will lead to unnecessary duplication of code,
            // as we need to support RESP2 arrays in all cases anyway.
            static bool IsSupportedArrayType(char c)
            {
                return c is '*' or '~' or '%';
            }

            PinnedSpanByte[] elements = default;
            error = default;

            // For reading the elements in the output
            byte* element = null;
            var len = 0;

            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;

            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;
                    var c = (char)*refPtr;
                    var end = outputPtr + outputSpan.Length;

                    if (c == '_')
                    {
                        // RESP3 NULL
                        return default;
                    }

                    if (c == '-')
                    {
                        if (!RespReadUtils.TryReadErrorAsString(out error, ref refPtr, end))
                            return default;
                    }

                    else if (IsSupportedArrayType(c))
                    {
                        if (isScanOutput)
                        {
                            element = null;
                            len = 0;
                            // Try to read the array length and cursor value
                            if (!RespReadUtils.TryReadUnsignedLengthHeader(out var outerArraySize, ref refPtr, end, c) ||
                                !RespReadUtils.TryReadPtrWithLengthHeader(ref element, ref len, ref refPtr, end))
                                return default;
                        }

                        // Get the number of elements
                        if (!RespReadUtils.TryReadSignedLengthHeader(out var arraySize, ref refPtr, end, c))
                            return default;

                        if (arraySize < 0)
                            return default;

                        if (!isScanOutput && arraySize == 0)
                            return [];

                        if (c == '%') // RESP3 Map
                            arraySize *= 2;

                        // It is possible that the array elements consist of nested arrays.
                        // This code only supports nested arrays of a consistent dimension (i.e. not jagged), so we use the first element's dimension to infer the rest.
                        var innerLen = 1;
                        var isNestedArray = false;
                        c = (char)*refPtr;
                        if (IsSupportedArrayType(c))
                        {
                            isNestedArray = true;
                            if (!RespReadUtils.TryReadUnsignedLengthHeader(out innerLen, ref refPtr, end, c))
                                return default;
                            if (c == '%')
                                innerLen *= 2;
                        }

                        // Create the argslice[]
                        elements = new PinnedSpanByte[(arraySize * innerLen) + (isScanOutput ? 1 : 0)];

                        var i = 0;
                        if (isScanOutput)
                            elements[i++] = PinnedSpanByte.FromPinnedPointer(element, len);

                        for (; i < elements.Length; i += innerLen)
                        {
                            element = null;
                            len = 0;

                            if (isNestedArray && (i != 0))
                            {
                                c = (char)*refPtr;
                                Debug.Assert(IsSupportedArrayType(c));

                                // We still need to read the field to advance the pointer.
                                if (!RespReadUtils.TryReadUnsignedLengthHeader(out var nestedArrayLen, ref refPtr, end, c))
                                    return default;

                                Debug.Assert(nestedArrayLen == innerLen);
                            }

                            for (var j = 0; j < innerLen; ++j)
                            {
                                if (RespReadUtils.TryReadPtrWithLengthHeader(ref element, ref len, ref refPtr, end))
                                {
                                    elements[i + j] = PinnedSpanByte.FromPinnedPointer(element, len);
                                }
                            }
                        }
                    }
                    // Bulk string is assumed here.
                    else
                    {
                        byte* result = null;
                        len = 0;
                        if (!RespReadUtils.TryReadPtrWithLengthHeader(ref result, ref len, ref refPtr, end))
                            return default;
                        elements = [PinnedSpanByte.FromPinnedPointer(result, len)];
                    }

                    CopyPinnedSpanByteArrayToScratchBuffer(elements, ref output);
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            return elements;
        }

        /// <summary>
        /// Converts an array of elements in RESP format to ArgSlice[] type
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <param name="error">A description of the error, if there is any</param>
        /// <returns></returns>
        unsafe int[] ProcessRespIntegerArrayOutput(ObjectOutput output, out string error)
        {
            int[] elements = default;
            error = default;

            // For reading the elements in the output
            byte* element = null;

            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;

            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;

                    if (*refPtr == '-')
                    {
                        if (!RespReadUtils.TryReadErrorAsString(out error, ref refPtr, outputPtr + outputSpan.Length))
                            return default;
                    }
                    else if (*refPtr == '*')
                    {
                        // Get the number of elements
                        if (!RespReadUtils.TryReadUnsignedArrayLength(out var arraySize, ref refPtr, outputPtr + outputSpan.Length))
                            return default;

                        // Create the argslice[]
                        elements = new int[arraySize];
                        for (var i = 0; i < elements.Length; i++)
                        {
                            if (*refPtr != ':')
                            {
                                RespParsingException.ThrowUnexpectedToken(*refPtr);
                            }
                            refPtr++;

                            element = null;
                            if (RespReadUtils.TryReadInt32(ref refPtr, outputPtr + outputSpan.Length, out var number, out var _))
                            {
                                elements[i] = number;
                            }

                            if (*(ushort*)refPtr != MemoryMarshal.Read<ushort>("\r\n"u8))
                            {
                                RespParsingException.ThrowUnexpectedToken(*refPtr);
                            }

                            refPtr += 2;
                        }
                    }
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            return elements;
        }

        /// <summary>
        /// Converts an array of elements in RESP format to int[], placing in a pre-allocated Span if possible.
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <param name="elements">Pre-allocated space to store results.  Resized to match actual results on return.</param>
        /// <param name="error">A description of the error, if there is any</param>
        /// <returns></returns>
        unsafe void ProcessRespIntegerArrayOutput(ObjectOutput output, ref Span<int> elements, out string error)
        {
            // For reading the elements in the output
            byte* element = null;

            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;

            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;

                    if (*refPtr == '-')
                    {
                        if (!RespReadUtils.TryReadErrorAsString(out error, ref refPtr, outputPtr + outputSpan.Length))
                        {
                            elements = default;
                            return;
                        }
                    }
                    else if (*refPtr == '*')
                    {
                        // Get the number of elements
                        if (!RespReadUtils.TryReadUnsignedArrayLength(out var arraySize, ref refPtr, outputPtr + outputSpan.Length))
                        {
                            error = "Could not extract array length";
                            elements = default;
                            return;
                        }

                        // Create the ensure elements length == arraySize
                        if (elements.Length < arraySize)
                        {
                            elements = new int[arraySize];
                        }
                        else if (elements.Length > arraySize)
                        {
                            elements = elements[..arraySize];
                        }

                        for (var i = 0; i < elements.Length; i++)
                        {
                            if (*refPtr != ':')
                            {
                                RespParsingException.ThrowUnexpectedToken(*refPtr);
                            }
                            refPtr++;

                            element = null;
                            if (RespReadUtils.TryReadInt32(ref refPtr, outputPtr + outputSpan.Length, out var number, out var _))
                            {
                                elements[i] = number;
                            }

                            if (*(ushort*)refPtr != MemoryMarshal.Read<ushort>("\r\n"u8))
                            {
                                RespParsingException.ThrowUnexpectedToken(*refPtr);
                            }

                            refPtr += 2;
                        }
                    }
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            error = null;
        }

        /// <summary>
        /// Converts an array of elements in RESP format to ArgSlice[] type
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <param name="error">A description of the error, if there is any</param>
        /// <returns></returns>
        unsafe long[] ProcessRespInt64ArrayOutput(ObjectOutput output, out string error)
        {
            long[] elements = default;
            error = default;

            // For reading the elements in the output
            byte* element = null;

            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;

            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;

                    if (*refPtr == '-')
                    {
                        if (!RespReadUtils.TryReadErrorAsString(out error, ref refPtr, outputPtr + outputSpan.Length))
                            return default;
                    }
                    else if (*refPtr == '*')
                    {
                        // Get the number of elements
                        if (!RespReadUtils.TryReadUnsignedArrayLength(out var arraySize, ref refPtr, outputPtr + outputSpan.Length))
                            return default;

                        // Create the argslice[]
                        elements = new long[arraySize];
                        for (int i = 0; i < elements.Length; i++)
                        {
                            if (*refPtr != ':')
                            {
                                RespParsingException.ThrowUnexpectedToken(*refPtr);
                            }
                            refPtr++;

                            element = null;
                            if (RespReadUtils.TryReadInt64(ref refPtr, outputPtr + outputSpan.Length, out var number, out var _))
                            {
                                elements[i] = number;
                            }

                            if (*(ushort*)refPtr != MemoryMarshal.Read<ushort>("\r\n"u8))
                            {
                                RespParsingException.ThrowUnexpectedToken(*refPtr);
                            }

                            refPtr += 2;
                        }
                    }
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            return elements;
        }

        /// <summary>
        /// When output uses heap Memory (which is not pinned), copies PinnedSpanByte array data
        /// to the scratch buffer (which uses pinned arrays) so that pointers remain valid.
        /// Must be called inside the fixed block while source memory is still pinned.
        /// Uses a single allocation to avoid scratch buffer reallocation during the copy.
        /// </summary>
        unsafe void CopyPinnedSpanByteArrayToScratchBuffer(PinnedSpanByte[] elements, ref ObjectOutput output)
        {
            if (elements == null || elements.Length == 0 || output.SpanByteAndMemory.IsSpanByte)
                return;

            var totalSize = 0;
            for (var i = 0; i < elements.Length; i++)
                totalSize += elements[i].Length;

            if (totalSize == 0)
                return;

            var buf = scratchBufferAllocator.CreateArgSlice(totalSize);
            var bufPtr = buf.ptr;
            for (var i = 0; i < elements.Length; i++)
            {
                var elemLen = elements[i].Length;
                if (elemLen > 0)
                {
                    elements[i].ReadOnlySpan.CopyTo(new Span<byte>(bufPtr, elemLen));
                    elements[i] = PinnedSpanByte.FromPinnedPointer(bufPtr, elemLen);
                    bufPtr += elemLen;
                }
            }
        }

        /// <summary>
        /// When output uses heap Memory (which is not pinned), copies PinnedSpanByte pair data
        /// to the scratch buffer (which uses pinned arrays) so that pointers remain valid.
        /// Must be called inside the fixed block while source memory is still pinned.
        /// Uses a single allocation to avoid scratch buffer reallocation during the copy.
        /// </summary>
        unsafe void CopyPinnedSpanBytePairsToScratchBuffer((PinnedSpanByte member, PinnedSpanByte score)[] pairs, ref ObjectOutput output)
        {
            if (pairs == null || pairs.Length == 0 || output.SpanByteAndMemory.IsSpanByte)
                return;

            var totalSize = 0;
            for (var i = 0; i < pairs.Length; i++)
                totalSize += pairs[i].member.Length + pairs[i].score.Length;

            if (totalSize == 0)
                return;

            var buf = scratchBufferAllocator.CreateArgSlice(totalSize);
            var bufPtr = buf.ptr;
            for (var i = 0; i < pairs.Length; i++)
            {
                var memberLen = pairs[i].member.Length;
                if (memberLen > 0)
                {
                    pairs[i].member.ReadOnlySpan.CopyTo(new Span<byte>(bufPtr, memberLen));
                    pairs[i].member = PinnedSpanByte.FromPinnedPointer(bufPtr, memberLen);
                    bufPtr += memberLen;
                }

                var scoreLen = pairs[i].score.Length;
                if (scoreLen > 0)
                {
                    pairs[i].score.ReadOnlySpan.CopyTo(new Span<byte>(bufPtr, scoreLen));
                    pairs[i].score = PinnedSpanByte.FromPinnedPointer(bufPtr, scoreLen);
                    bufPtr += scoreLen;
                }
            }
        }

        /// <summary>
        /// Processes RESP output as pairs of score and member.
        /// </summary>
        unsafe (PinnedSpanByte member, PinnedSpanByte score)[] ProcessRespArrayOutputAsPairs(ObjectOutput output, out string error)
        {
            (PinnedSpanByte member, PinnedSpanByte score)[] result = default;
            error = default;
            byte* element = null;
            var len = 0;
            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;

            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;

                    if (*refPtr == '-')
                    {
                        if (!RespReadUtils.TryReadErrorAsString(out error, ref refPtr, outputPtr + outputSpan.Length))
                            return default;
                    }
                    else if (*refPtr == '*')
                    {
                        // Get the number of result elements
                        if (!RespReadUtils.TryReadUnsignedArrayLength(out var arraySize, ref refPtr, outputPtr + outputSpan.Length))
                            return default;

                        Debug.Assert(arraySize % 2 == 0, "Array elements are expected to be in pairs");
                        arraySize /= 2; // Halve the array size to hold items as pairs
                        result = new (PinnedSpanByte member, PinnedSpanByte score)[arraySize];

                        for (var i = 0; i < result.Length; i++)
                        {
                            if (!RespReadUtils.TryReadPtrWithLengthHeader(ref element, ref len, ref refPtr, outputPtr + outputSpan.Length))
                                return default;

                            result[i].member = PinnedSpanByte.FromPinnedPointer(element, len);

                            if (!RespReadUtils.TryReadPtrWithLengthHeader(ref element, ref len, ref refPtr, outputPtr + outputSpan.Length))
                                return default;

                            result[i].score = PinnedSpanByte.FromPinnedPointer(element, len);
                        }
                    }

                    CopyPinnedSpanBytePairsToScratchBuffer(result, ref output);
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            return result;
        }

        /// <summary>
        /// Converts a single token in RESP format to ArgSlice type
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <returns></returns>
        unsafe PinnedSpanByte ProcessRespSingleTokenOutput(ObjectOutput output)
        {
            _ = TryProcessRespSingleTokenOutput(output, out var result);
            return result;
        }

        /// <summary>
        /// Converts a single token in RESP format to ArgSlice type, distinguishing a nil token from a
        /// zero-length one. Both convert to an empty <see cref="PinnedSpanByte"/>, so callers that need to
        /// tell "no value" from "empty value" apart must use the return value rather than the length.
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <param name="result">The converted token, empty if the token was nil</param>
        /// <returns>True if the token held a value, false if it was nil</returns>
        unsafe bool TryProcessRespSingleTokenOutput(ObjectOutput output, out PinnedSpanByte result)
        {
            byte* element = null;
            var len = 0;
            result = default;

            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;
            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;
                    var end = outputPtr + outputSpan.Length;

                    if (!RespReadUtils.TryReadPtrWithSignedLengthHeader(ref element, ref len, ref refPtr, end)
                        || len < 0)
                        return false;
                    result = PinnedSpanByte.FromPinnedPointer(element, len);

                    // The output buffer does not outlive this call: a pooled one is disposed in the
                    // finally block, and a caller-supplied stack one dies when the caller returns.
                    // Copy into scratch space, which the caller may hold on to.
                    if (result.Length > 0)
                        result = scratchBufferAllocator.CreateArgSlice(result.ReadOnlySpan);
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            return true;
        }

        /// <summary>
        /// Converts a simple integer in RESP format to integer type
        /// </summary>
        /// <param name="output">The RESP format output object</param>
        /// <param name="value"></param>
        /// <returns>integer</returns>
        unsafe bool TryProcessRespSimple64IntOutput(ObjectOutput output, out long value)
        {
            var outputSpan = output.SpanByteAndMemory.ReadOnlySpan;
            try
            {
                fixed (byte* outputPtr = outputSpan)
                {
                    var refPtr = outputPtr;

                    if (!RespReadUtils.TryReadInt64(out value, ref refPtr, outputPtr + outputSpan.Length, out _))
                        return false;
                }
            }
            finally
            {
                if (!output.SpanByteAndMemory.IsSpanByte)
                    output.SpanByteAndMemory.Memory.Dispose();
            }

            return true;
        }

        /// <summary>
        /// Deletes a key from the object store context.
        /// </summary>
        /// <param name="key">The name of the key to use in the operation</param>
        /// <param name="objectContext">Basic context for the object store.</param>
        /// <returns></returns>
        public GarnetStatus DELETE_ObjectStore<TObjectContext>(PinnedSpanByte key, ref TObjectContext objectContext)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            var status = objectContext.Delete((FixedSpanByteKey)key);
            Debug.Assert(!status.IsPending);
            return status.Found ? GarnetStatus.OK : GarnetStatus.NOTFOUND;
        }

        /// <summary>
        /// Iterates members of a collection object using a cursor,
        /// a match pattern and count parameters
        /// </summary>
        /// <param name="key">The key of the sorted set</param>
        /// <param name="input"></param>
        /// <param name="output"></param>
        /// <param name="objectContext"></param>
        public GarnetStatus ObjectScan<TObjectContext>(ReadOnlySpan<byte> key, ref ObjectInput input, ref ObjectOutput output, ref TObjectContext objectContext)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
          => ReadObjectStoreOperation(key, ref input, ref objectContext, ref output);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static void ThrowObjectStoreUninitializedException()
            => throw new GarnetException("Object store is disabled", disposeSession: false);

        #endregion

        /// <summary>
        /// Complete operation if pending and get GarnetStatus based on status returned from the Object Store
        /// </summary>
        /// <typeparam name="TObjectContext"></typeparam>
        /// <param name="status"></param>
        /// <param name="objectContext"></param>
        /// <param name="output"></param>
        /// <returns></returns>
        private GarnetStatus CompletePendingAndGetGarnetStatus<TObjectContext>(Status status, ref TObjectContext objectContext, ref ObjectOutput output)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            if (status.IsPending)
                CompletePendingForObjectStoreSession(ref status, ref output, ref objectContext);

            if (status.IsWrongType)
            {
                return GarnetStatus.WRONGTYPE;
            }

            // A missing or expired key is not found unless the operation created it. The status cannot tell: an expired record
            // reports the same status whether it was recreated or tombstoned, and a revivified one reports no new record.
            if (status.NotFound && !output.HasCreatedKey)
                return GarnetStatus.NOTFOUND;

            if (status.Found && output.HasWrongType)
                return GarnetStatus.WRONGTYPE;

            return GarnetStatus.OK;
        }

        /// <summary>
        /// Collects objects from the object store based on the specified input and type.
        /// </summary>
        /// <typeparam name="TObjectContext">The type of the object context.</typeparam>
        /// <param name="searchKey">The key to search for in the object store.</param>
        /// <param name="typeObject">The type of the object to collect.</param>
        /// <param name="collectLock">The lock to ensure single writer and multiple readers.</param>
        /// <param name="input">The input object for the operation.</param>
        /// <param name="objectContext">The context of the object store.</param>
        /// <returns>The status of the operation.</returns>
        private unsafe GarnetStatus ObjectCollect<TObjectContext>(PinnedSpanByte searchKey, ReadOnlySpan<byte> typeObject, SingleWriterMultiReaderLock collectLock, ref ObjectInput input, ref TObjectContext objectContext)
            where TObjectContext : ITsavoriteContext<FixedSpanByteKey, ObjectInput, ObjectOutput, long, ObjectSessionFunctions, StoreFunctions, StoreAllocator>
        {
            // Cannot run any collect command in a transaction
            Debug.Assert((txnManager?.state ?? TxnState.None) == TxnState.None, "Cannot run an object collection scan in a transaction");

            if (!collectLock.TryWriteLock())
                return GarnetStatus.NOTFOUND;

            try
            {
                Span<byte> typeBuffer = stackalloc byte[64];

                long cursor = 0;
                long storeCursor = 0;

                do
                {
                    if (!DbScan(searchKey, true, cursor, out storeCursor, out var hashKeys, 100))
                        return GarnetStatus.OK;

                    foreach (var hashKey in hashKeys)
                    {
                        var isCorrectType = true;

                        fixed (byte* keyPtr = hashKey)
                        {
                            var typeInput = new UnifiedInput(RespCommand.TYPE);
                            var typeOutput = new UnifiedOutput(SpanByteAndMemory.FromPinnedSpan(typeBuffer));
                            try
                            {
                                var res = Read_UnifiedStore(MemoryMarshal.CreateReadOnlySpan(ref *keyPtr, hashKey.Length), ref typeInput, ref typeOutput, ref unifiedBasicContext);

                                // The output will be +<type> (lower case) on OK here
                                if (res != GarnetStatus.OK || typeOutput.SpanByteAndMemory.Length < typeObject.Length + 1 || !typeObject.EqualsLowerCaseSpanIgnoringCase(typeOutput.SpanByteAndMemory.Span.Slice(1, typeObject.Length), allowNonAlphabeticChars: false))
                                {
                                    isCorrectType = false;
                                }
                            }
                            finally
                            {
                                typeOutput.Dispose();
                            }
                        }

                        // A new output for each key: a flag one key sets (RemoveKey, WrongType) must not carry over to the next
                        if (isCorrectType)
                        {
                            var output = new ObjectOutput();
                            _ = RMWObjectStoreOperation(hashKey, ref input, ref objectContext, ref output);
                        }
                    }

                    cursor = storeCursor;
                } while (storeCursor != 0);

                return GarnetStatus.OK;
            }
            finally
            {
                collectLock.WriteUnlock();
            }
        }
    }
}