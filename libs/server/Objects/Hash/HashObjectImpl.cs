// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Text;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Garnet.common;
using Tsavorite.core;


using ByteSpan = System.ReadOnlySpan<byte>;

namespace Garnet.server
{
    /// <summary>
    ///  Hash - RESP specific operations
    /// </summary>
    public partial class HashObject : IGarnetObject
    {
        private void HashGet(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            var key = GetByteSpanFromInput(ref input, 0);
            if (TryGetValue(key, out var hashValue))
                writer.WriteBulkString(hashValue);
            else
                writer.WriteNull();

            output.result1 = 1;
        }

        private void HashMultipleGet(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            writer.WriteArrayLength(input.parseState.Count);

            for (var i = 0; i < input.parseState.Count; i++)
            {
                var key = GetByteSpanFromInput(ref input, i);
                if (TryGetValue(key, out var hashValue))
                {
                    writer.WriteBulkString(hashValue);
                }
                else
                {
                    writer.WriteNull();
                }
            }

            output.result1 = input.parseState.Count;
        }

        private void HashGetAll(ref ObjectOutput output, byte respProtocolVersion)
        {
            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            writer.WriteMapLength(Count());

            var isExpirable = HasExpirableItems;

            foreach (var item in hash)
            {
                if (isExpirable && IsExpired(item.Key))
                {
                    continue;
                }

                writer.WriteBulkString(item.Key);
                writer.WriteBulkString(item.Value);
            }
        }

        private void HashDelete(ref ObjectInput input, ref ObjectOutput output)
        {
            var removed = 0;

            for (var i = 0; i < input.parseState.Count; i++)
            {
                var key = GetByteSpanFromInput(ref input, i);
                if (Remove(key, out _))
                    removed++;
            }

            output.result1 = removed;
        }

        private void HashLength(ref ObjectOutput output)
        {
            output.result1 = Count();
        }

        private void HashStrLength(ref ObjectInput input, ref ObjectOutput output)
        {
            var key = GetByteSpanFromInput(ref input, 0);
            output.result1 = TryGetValue(key, out var hashValue) ? hashValue.Length : 0;
        }

        private void HashExists(ref ObjectInput input, ref ObjectOutput output)
        {
            var field = GetByteSpanFromInput(ref input, 0);
            output.result1 = ContainsKey(field) ? 1 : 0;
        }

        private void HashRandomField(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            // HRANDFIELD key [count [WITHVALUES]]
            var countParameter = input.arg1 >> 2;
            var withValues = (input.arg1 & 1) == 1;
            var includedCount = ((input.arg1 >> 1) & 1) == 1;
            var seed = input.arg2;

            var countDone = 0;

            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            if (includedCount)
            {
                var count = Count();

                if (count == 0) // This can happen because of expiration but RMW operation haven't applied yet
                {
                    writer.WriteEmptyArray();
                    output.result1 = 0;
                    return;
                }

                if (countParameter > 0 && countParameter > count)
                    countParameter = count;

                var indexCount = Math.Abs(countParameter);

                var indexes = indexCount <= RandomUtils.IndexStackallocThreshold ?
                    stackalloc int[RandomUtils.IndexStackallocThreshold].Slice(0, indexCount) : new int[indexCount];

                RandomUtils.PickKRandomIndexes(count, indexes, seed, countParameter > 0);

                // Write the size of the array reply
                writer.WriteArrayLength(withValues && (respProtocolVersion == 2) ? indexCount * 2 : indexCount);

                foreach (var index in indexes)
                {
                    var pair = ElementAt(index);

                    if ((respProtocolVersion >= 3) && withValues)
                        writer.WriteArrayLength(2);

                    writer.WriteBulkString(pair.Key);

                    if (withValues)
                    {
                        writer.WriteBulkString(pair.Value);
                    }

                    countDone++;
                }
            }
            else // No count parameter is present, we just return a random field
            {
                // Write a bulk string value of a random field from the hash value stored at key.
                var count = Count();
                if (count == 0) // This can happen because of expiration but RMW operation haven't applied yet
                {
                    writer.WriteNull();
                    output.result1 = 0;
                    return;
                }

                var index = RandomUtils.PickRandomIndex(count, seed);
                var pair = ElementAt(index);
                writer.WriteBulkString(pair.Key);
                countDone = 1;
            }

            output.result1 = countDone;
        }

        private void HashSet(ref ObjectInput input, ref ObjectOutput output)
        {
            DeleteExpiredItems();

            var set = 0;

            var hashOp = input.header.HashOp;
            for (var i = 0; i < input.parseState.Count; i += 2)
            {
                var key = GetByteSpanFromInput(ref input, i);
                var value = input.parseState.GetArgSliceByRef(i + 1).ReadOnlySpan;

                // Avoid multiple hash calculations by acquiring ref to the dictionary value.
                // The ref is unsafe to read/write to if the hash dictionary is mutated.
                ref var hashValueRef =
                    ref CollectionsMarshal.GetValueRefOrAddDefault(hashSpanLookup, key, out var exists);

                if (!exists || IsExpired(key))
                {
                    hashValueRef = value.ToArray();
                    UpdateSize(key, value, add: true);

                    set++;
                }
                else if (exists && (hashOp is HashOperation.HSET or HashOperation.HMSET))
                {
                    if (hashValueRef.Length == value.Length)
                    {
                        value.CopyTo(hashValueRef);
                    }
                    else
                    {
                        // Adjust the size to account for the new value replacing the old one.
                        HeapMemorySize += Utility.RoundUp(value.Length, IntPtr.Size) - Utility.RoundUp(hashValueRef.Length, IntPtr.Size);
                        hashValueRef = value.ToArray();
                    }

                    // To persist the key, if it has an expiration
                    if (HasExpirableItems &&
                        expirationTimeSpanLookup.Remove(key))
                    {
                        HeapMemorySize -= IntPtr.Size + sizeof(long) + MemoryUtils.DictionaryEntryOverhead;
                        CleanupExpirationStructuresIfEmpty();
                    }
                }
            }

            output.result1 = set;
        }

        private void HashCollect(ref ObjectInput input, ref ObjectOutput output)
        {
            DeleteExpiredItems();
            output.result1 = 1;
        }

        private void HashGetKeysOrValues(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            var count = Count();
            var op = input.header.HashOp;

            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            writer.WriteArrayLength(count);

            var isExpirable = HasExpirableItems;

            var written = 0;

            foreach (var item in hash)
            {
                if (isExpirable && IsExpired(item.Key))
                {
                    continue;
                }

                if (HashOperation.HKEYS == op)
                {
                    writer.WriteBulkString(item.Key);
                }
                else
                {
                    writer.WriteBulkString(item.Value);
                }

                written++;
            }

            output.result1 = written;
        }

        [SkipLocalsInit] // avoid zeroing the stackalloc buffer
        private void HashIncrement(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            var op = input.header.HashOp;

            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            // This value is used to indicate partial command execution
            output.result1 = int.MinValue;

            var key = GetByteSpanFromInput(ref input, 0);
            var incrSlice = input.parseState.GetArgSliceByRef(1);

            // Redis is particular about the format of increments
            long incr = 0;
            unsafe
            {
                var ptr = incrSlice.ptr;

                bool invalid;
                try
                {
                    invalid = !RespReadUtils.TryReadInt64Safe(ref ptr, ptr + incrSlice.length, out incr, out var bytesRead, out _, out _, allowLeadingZeros: false) || bytesRead != (ulong)incrSlice.Length;
                }
                catch
                {
                    invalid = true;
                }

                if (invalid)
                {
                    writer.WriteError(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
                    return;
                }
            }

            DeleteExpiredItems();

            // Avoid multiple hash calculations by acquiring ref to the dictionary value.
            // The ref is unsafe to read/write to if the hash dictionary is mutated.
            ref var hashValueRef =
                ref CollectionsMarshal.GetValueRefOrAddDefault(hashSpanLookup, key, out var exists);

            if (!exists || IsExpired(key))
            {
                hashValueRef = incrSlice.ToArray();
                UpdateSize(key, hashValueRef, add: true);
            }
            else
            {
                long result = 0;
                unsafe
                {
                    fixed (byte* ptr = hashValueRef)
                    {
                        var ptrCopy = ptr;
                        bool invalid;
                        try
                        {
                            invalid = !RespReadUtils.TryReadInt64Safe(ref ptrCopy, ptrCopy + hashValueRef.Length, out result, out var bytesRead, out _, out _, allowLeadingZeros: false) || bytesRead != (ulong)hashValueRef.Length;
                        }
                        catch
                        {
                            invalid = true;
                        }

                        if (invalid)
                        {
                            writer.WriteError(CmdStrings.RESP_ERR_HASH_VALUE_IS_NOT_INTEGER);
                            return;
                        }
                    }
                }

                // Branchless signed overflow detection: overflow iff both operands have the same sign AND the
                // result has the opposite sign. On overflow, leave the stored value untouched and return an error.
                var newResult = unchecked(result + incr);
                if (((result ^ newResult) & (incr ^ newResult)) < 0)
                {
                    writer.WriteError(CmdStrings.RESP_ERR_INCR_DECR_OVERFLOW);
                    return;
                }
                result = newResult;

                var formattedValue = (Span<byte>)stackalloc byte[NumUtils.MaximumFormatInt64Length];
                var success = result.TryFormat(formattedValue, out var bytesWritten, provider: CultureInfo.InvariantCulture);
                Debug.Assert(success);

                formattedValue = formattedValue.Slice(0, bytesWritten);

                if (formattedValue.Length == hashValueRef.Length)
                {
                    // instead of allocating a new byte array of the same size, we can reuse the existing one
                    formattedValue.CopyTo(hashValueRef);
                }
                else
                {
                    // Adjust the size to account for the new value replacing the old one.
                    HeapMemorySize += Utility.RoundUp(formattedValue.Length, IntPtr.Size) - Utility.RoundUp(hashValueRef.Length, IntPtr.Size);
                    hashValueRef = formattedValue.ToArray();
                }
            }

            writer.WriteIntegerFromBytes(hashValueRef);

            output.result1 = 1;
        }

        [SkipLocalsInit] // avoid zeroing the stackalloc buffer
        private void HashIncrementFloat(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            var op = input.header.HashOp;

            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            // This value is used to indicate partial command execution
            output.result1 = int.MinValue;

            var key = GetByteSpanFromInput(ref input, 0);
            var incrSlice = input.parseState.GetArgSliceByRef(1);

            if (!input.parseState.TryGetDouble(1, out var incr))
            {
                writer.WriteError(CmdStrings.RESP_ERR_NOT_VALID_FLOAT);
                return;
            }

            if (double.IsInfinity(incr))
            {
                writer.WriteError(CmdStrings.RESP_ERR_GENERIC_NAN_INFINITY);
                return;
            }

            DeleteExpiredItems();

            // Avoid multiple hash calculations by acquiring ref to the dictionary value.
            // The ref is unsafe to read/write to if the hash dictionary is mutated.
            ref var hashValueRef =
                ref CollectionsMarshal.GetValueRefOrAddDefault(hashSpanLookup, key, out var exists);

            if (!exists || IsExpired(key))
            {
                // Store the number in the same form as an increment of an existing field, not as it was typed.
                // An integer is parsed as one, as a double cannot hold every Int64 value.
                var formattedIncrement = (Span<byte>)stackalloc byte[NumUtils.MaximumFormatDoubleLength];
                var isInt64 = Utf8Parser.TryParse(incrSlice.ReadOnlySpan, out long integer, out var bytesRead) && bytesRead == incrSlice.Length;
                int bytesWritten;
                var success = isInt64
                    ? integer.TryFormat(formattedIncrement, out bytesWritten, provider: CultureInfo.InvariantCulture)
                    : TryFormatFloatIncrement(incr, formattedIncrement, out bytesWritten);
                Debug.Assert(success);

                hashValueRef = formattedIncrement[..bytesWritten].ToArray();

                UpdateSize(key, hashValueRef, add: true);
            }
            else
            {
                if (!NumUtils.TryParseWithInfinity(hashValueRef, out var result))
                {
                    writer.WriteError(CmdStrings.RESP_ERR_HASH_VALUE_IS_NOT_FLOAT);
                    return;
                }

                if (double.IsInfinity(result))
                {
                    writer.WriteError(CmdStrings.RESP_ERR_GENERIC_NAN_INFINITY_INCR);
                    return;
                }

                result += incr;

                // Two finite values can sum to an infinity, which is not stored
                if (!double.IsFinite(result))
                {
                    writer.WriteError(CmdStrings.RESP_ERR_GENERIC_NAN_INFINITY_INCR);
                    return;
                }

                var formattedValue = (Span<byte>)stackalloc byte[NumUtils.MaximumFormatDoubleLength];
                var success = TryFormatFloatIncrement(result, formattedValue, out var bytesWritten);
                Debug.Assert(success);

                formattedValue = formattedValue.Slice(0, bytesWritten);

                if (formattedValue.Length == hashValueRef.Length)
                {
                    // instead of allocating a new byte array of the same size, we can reuse the existing one
                    formattedValue.CopyTo(hashValueRef);
                }
                else
                {
                    // Adjust the size to account for the new value replacing the old one.
                    HeapMemorySize += Utility.RoundUp(formattedValue.Length, IntPtr.Size) - Utility.RoundUp(hashValueRef.Length, IntPtr.Size);
                    hashValueRef = formattedValue.ToArray();
                }
            }

            writer.WriteBulkString(hashValueRef);

            output.result1 = 1;
        }

        // A whole number in the Int64 range is written as an integer, so that HINCRBY can read it:
        // without an exponent and without a negative zero
        private static bool TryFormatFloatIncrement(double value, Span<byte> destination, out int bytesWritten)
            => double.IsInteger(value) && value >= long.MinValue && value < long.MaxValue
                ? ((long)value).TryFormat(destination, out bytesWritten, provider: CultureInfo.InvariantCulture)
                : value.TryFormat(destination, out bytesWritten, provider: CultureInfo.InvariantCulture);

        private void HashExpire(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            DeleteExpiredItems();

            var expirationWithOption = new ExpirationWithOption(input.arg1, input.arg2);

            writer.WriteArrayLength(input.parseState.Count);

            foreach (var item in input.parseState.Parameters)
            {
                var result = SetExpiration(item.ReadOnlySpan, expirationWithOption.ExpirationTimeInTicks, expirationWithOption.ExpireOption);
                writer.WriteInt32((int)result);
            }

            output.result1 = input.parseState.Count;
        }

        private void HashTimeToLive(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            // This is a read operation, so it must not mutate the object: it runs under a shared lock and may execute
            // while the flush path is serializing this same instance. Expired fields are reported as absent by
            // ContainsKey (via GetExpiration) without being removed; the mutating paths purge them from the live object.
            //
            // Retention is bounded, not unbounded: a field can only become expirable through HEXPIRE/HPEXPIRE, which is
            // an RMW that itself calls DeleteExpiredItems() first. So the expired-but-unpurged set can never exceed the
            // fields that were carrying a TTL at the last mutating operation, and a read-only workload cannot grow it.
            // That memory is reclaimed by the next mutating operation, by HCOLLECT, or by the background collector
            // (ExpiredObjectCollectionFrequencySecs). This matches SortedSetTimeToLive (ZTTL), which has never purged.
            var isMilliseconds = input.arg1 == 1;
            var isTimestamp = input.arg2 == 1;
            var numFields = input.parseState.Count;

            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            writer.WriteArrayLength(numFields);

            foreach (var item in input.parseState.Parameters)
            {
                var result = GetExpiration(item.ReadOnlySpan);

                if (result >= 0)
                {
                    if (isTimestamp && isMilliseconds)
                    {
                        result = ConvertUtils.UnixTimeInMillisecondsFromTicks(result);
                    }
                    else if (isTimestamp && !isMilliseconds)
                    {
                        result = ConvertUtils.UnixTimeInSecondsFromTicks(result);
                    }
                    else if (!isTimestamp && isMilliseconds)
                    {
                        result = ConvertUtils.MillisecondsFromDiffUtcNowTicks(result);
                    }
                    else if (!isTimestamp && !isMilliseconds)
                    {
                        result = ConvertUtils.SecondsFromDiffUtcNowTicks(result);
                    }
                }

                writer.WriteInt64(result);
            }

            output.result1 = input.parseState.Count;
        }

        private void HashPersist(ref ObjectInput input, ref ObjectOutput output, byte respProtocolVersion)
        {
            DeleteExpiredItems();

            var numFields = input.parseState.Count;

            using var writer = new RespMemoryWriter(respProtocolVersion, ref output.SpanByteAndMemory);

            writer.WriteArrayLength(numFields);

            foreach (var item in input.parseState.Parameters)
            {
                var result = Persist(item.ReadOnlySpan);
                writer.WriteInt32(result);
            }

            output.result1 = input.parseState.Count;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ByteSpan GetByteSpanFromInput(ref ObjectInput input, int index)
        {
            return input.parseState.GetArgSliceByRef(index)
                .ReadOnlySpan;
        }
    }
}