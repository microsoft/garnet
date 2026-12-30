// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Base class for Garnet heap objects
    /// </summary>
    public abstract class GarnetObjectBase : HeapObjectBase, IGarnetObject
    {
        private const int MaxInitialDeserializationCapacity = 4096;
        private const int MaxUnboundedReadChunkSize = 64 * 1024;

        /// <inheritdoc />
        public abstract byte Type { get; }

        protected GarnetObjectBase(long heapMemorySize)
        {
            HeapMemorySize = heapMemorySize;
        }

        /// <summary>
        /// Validates a serialized element count before allocating collection storage and computes a safe initial capacity.
        /// </summary>
        internal static int ReadValidatedElementCount(BinaryReader reader, int minEntryBytes, out int initialCapacity)
        {
            var count = reader.ReadInt32();
            if (count < 0)
                throw new GarnetException($"Invalid serialized object element count: {count}");

            if (TryGetRemainingBytes(reader, out var remainingBytes))
            {
                if (count > remainingBytes / minEntryBytes)
                    throw new EndOfStreamException($"Serialized object element count {count} exceeds remaining stream bytes ({remainingBytes}).");

                // Safe to pre-size directly because count is bounded by remainingBytes / minEntryBytes.
                initialCapacity = count;
            }
            else
            {
                initialCapacity = Math.Min(count, MaxInitialDeserializationCapacity);
            }

            return count;
        }

        /// <summary>
        /// Reads exactly <paramref name="length"/> bytes from <paramref name="reader"/>, rejecting negative lengths and truncated streams.
        /// </summary>
        internal static byte[] ReadExactBytes(BinaryReader reader, int length)
        {
            if (length < 0)
                throw new GarnetException($"Invalid serialized element length: {length}");
            if (length == 0)
                return [];

            if (TryGetRemainingBytes(reader, out var remainingBytes))
            {
                if (length > remainingBytes)
                    throw new EndOfStreamException($"Serialized element length {length} exceeds remaining stream bytes ({remainingBytes}).");

                var bytes = reader.ReadBytes(length);
                if (bytes.Length != length)
                    throw new EndOfStreamException($"Unexpected end of stream: expected {length} bytes, got {bytes.Length}.");
                return bytes;
            }

            if (length <= MaxUnboundedReadChunkSize)
            {
                var bytes = reader.ReadBytes(length);
                if (bytes.Length != length)
                    throw new EndOfStreamException($"Unexpected end of stream: expected {length} bytes, got {bytes.Length}.");
                return bytes;
            }

            return ReadExactBytesChunked(reader, length);
        }

        private static byte[] ReadExactBytesChunked(BinaryReader reader, int length)
        {
            var chunks = new List<byte[]>();
            byte[] rented = null;
            try
            {
                var remaining = length;
                while (remaining > 0)
                {
                    var chunkLength = Math.Min(remaining, MaxUnboundedReadChunkSize);
                    rented = ArrayPool<byte>.Shared.Rent(chunkLength);
                    var filled = 0;
                    while (filled < chunkLength)
                    {
                        var read = reader.Read(rented, filled, chunkLength - filled);
                        if (read == 0)
                            throw new EndOfStreamException($"Unexpected end of stream: expected {length} bytes, got {length - remaining + filled}.");
                        filled += read;
                    }

                    chunks.Add(rented);
                    rented = null;
                    remaining -= chunkLength;
                }

                var bytes = new byte[length];
                var offset = 0;
                foreach (var chunk in chunks)
                {
                    var chunkLength = Math.Min(length - offset, MaxUnboundedReadChunkSize);
                    chunk.AsSpan(0, chunkLength).CopyTo(bytes.AsSpan(offset));
                    offset += chunkLength;
                }
                return bytes;
            }
            finally
            {
                if (rented != null)
                    ArrayPool<byte>.Shared.Return(rented);
                foreach (var chunk in chunks)
                    ArrayPool<byte>.Shared.Return(chunk);
            }
        }

        private static bool TryGetRemainingBytes(BinaryReader reader, out long remainingBytes)
        {
            var stream = reader.BaseStream;
            if (stream.CanSeek || stream is ReadOnlySequenceStream)
            {
                remainingBytes = stream.Length - stream.Position;
                return remainingBytes >= 0;
            }

            remainingBytes = 0;
            return false;
        }

        protected GarnetObjectBase(BinaryReader reader, long heapMemorySize)
            : this(heapMemorySize)
        {
            // Add anything here that should match DoSerialize()
        }

        /// <inheritdoc />
        public abstract bool Operate(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion);

        /// <summary>
        /// Serialize to given writer
        /// NOTE: Make sure to first call base.DoSerialize(writer) in all derived classes.
        /// </summary>
        public override void DoSerialize(BinaryWriter writer)
        {
            // Add anything here that needs to be in front of the derived object data
        }

        /// <inheritdoc />
        public override void WriteType(BinaryWriter writer, bool isNull) => writer.Write(isNull ? (byte)GarnetObjectType.Null : Type);

        private protected static bool IsExpireConditionMet(ExpireOption expireOption, bool hasExpiration, long currentExpiration, long newExpiration)
        {
            if (!hasExpiration)
                return (expireOption & (ExpireOption.XX | ExpireOption.GT)) == 0;

            if ((expireOption & ExpireOption.NX) != 0)
                return false;

            if ((expireOption & ExpireOption.GT) != 0 && newExpiration <= currentExpiration)
                return false;

            return (expireOption & ExpireOption.LT) == 0 || newExpiration < currentExpiration;
        }

        /// <summary>
        /// Scan the items of the collection
        /// </summary>
        /// <param name="start">Shift the scan to this index</param>
        /// <param name="items">The matching items in the collection</param>
        /// <param name="cursor">The cursor in the current page</param>
        /// <param name="count">The number of items being taken in one iteration</param>
        /// <param name="pattern">A patter used to match the members of the collection</param>
        /// <param name="patternLength">The number of characters in the pattern</param>
        /// <returns></returns>
        public abstract unsafe void Scan(long start, out List<byte[]> items, out long cursor, int count = 10, byte* pattern = default, int patternLength = 0, bool isNoValue = false);

        /// <summary>
        /// Implement Scan command
        /// </summary>
        /// <param name="input"></param>
        /// <param name="output"></param>
        /// <param name="respProtocolVersion"></param>
        protected unsafe void Scan(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            if (ReadScanInput(ref input, ref output.SpanByteAndMemory, out var cursorInput, out var pattern,
                              out var patternLength, out var limitCount, out var isNoValue, out var error))
            {
                Scan(cursorInput, out var items, out var cursorOutput, limitCount, pattern,
                     patternLength, isNoValue);

                writer.WriteArrayLength(2);
                writer.WriteInt64AsBulkString(cursorOutput);

                if (items.Count == 0)
                {
                    // Empty array
                    writer.WriteEmptyArray();
                }
                else
                {
                    // Write size of the array
                    writer.WriteArrayLength(items.Count);

                    foreach (var item in items)
                    {
                        if (item != null)
                        {
                            writer.WriteBulkString(item);
                        }
                        else
                        {
                            writer.WriteNull();
                        }
                    }
                }

                output.result1 = items.Count;
            }
            else
            {
                writer.WriteError(error);
            }
        }

        /// <summary>
        /// Reads and parses scan parameters from RESP format
        /// </summary>
        /// <param name="input"></param>
        /// <param name="output"></param>
        /// <param name="cursorInput"></param>
        /// <param name="pattern"></param>
        /// <param name="patternLength"></param>
        /// <param name="countInInput"></param>
        /// <param name="error"></param>
        /// <returns></returns>
        private static unsafe bool ReadScanInput(ref ObjectInput input, ref SpanByteAndMemory output,
            out long cursorInput, out byte* pattern, out int patternLength, out int countInInput, out bool isNoValue, out ReadOnlySpan<byte> error)
        {
            // Largest number of items to print
            var limitCountInOutput = input.arg2;

            patternLength = 0;
            pattern = default;

            // Default of items in output
            countInInput = 10;

            error = default;
            isNoValue = false;

            // Cursor
            if (!input.parseState.TryGetLong(0, out cursorInput) || cursorInput < 0)
            {
                error = CmdStrings.RESP_ERR_GENERIC_INVALIDCURSOR;
                return false;
            }

            var currTokenIdx = 1;

            while (currTokenIdx < input.parseState.Count)
            {
                var sbParam = input.parseState.GetArgSliceByRef(currTokenIdx++).ReadOnlySpan;

                if (sbParam.EqualsUpperCaseSpanIgnoringCase(CmdStrings.MATCH))
                {
                    // MATCH must be followed by a pattern
                    if (currTokenIdx >= input.parseState.Count)
                    {
                        error = CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR;
                        return false;
                    }

                    // Read pattern for keys filter
                    var sbPattern = input.parseState.GetArgSliceByRef(currTokenIdx++);
                    pattern = sbPattern.ToPointer();
                    patternLength = sbPattern.Length;
                }
                else if (sbParam.EqualsUpperCaseSpanIgnoringCase(CmdStrings.COUNT))
                {
                    // COUNT must be followed by a value
                    if (currTokenIdx >= input.parseState.Count)
                    {
                        error = CmdStrings.RESP_ERR_GENERIC_SYNTAX_ERROR;
                        return false;
                    }

                    if (!input.parseState.TryGetInt(currTokenIdx++, out countInInput))
                    {
                        error = CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER;
                        return false;
                    }

                    // Limiting number of items to send to the output
                    if (countInInput > limitCountInOutput)
                        countInInput = limitCountInOutput;
                }
                else if (sbParam.EqualsUpperCaseSpanIgnoringCase(CmdStrings.NOVALUES))
                {
                    isNoValue = true;
                }
            }

            return true;
        }
    }
}