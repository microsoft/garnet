// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Text;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Payload of an <see cref="AofEntryType.DynamicProcedure"/> entry:
    /// <code>
    /// int nameLength, name
    /// int argc, (int length, bytes)*
    /// int lockCount, (long keyHash, byte lockType)*
    /// int outcomeCount, (int ordinal, byte kind, int messageLength, message)*
    /// </code>
    /// The lock set is the hash and strongest mode of every distinct key the invocation locked or used; replay
    /// acquires it up front, holding nothing. The outcome trace lists the calls that met a run-time condition
    /// (busy, slot failure, refused call), which replay raises again at the same ordinals.
    /// </summary>
    internal unsafe struct DynamicProcedureAofEntry : IStoreInput
    {
        readonly byte[] name;
        SessionParseState args;
        readonly byte[][] managedArgs;
        readonly Dictionary<long, LockType> lockSet;
        readonly List<DynamicOutcome> outcomes;

        public DynamicProcedureAofEntry(byte[] name, byte[][] args, Dictionary<long, LockType> lockSet, List<DynamicOutcome> outcomes)
        {
            this.name = name;
            this.args = default;
            managedArgs = args ?? [];
            this.lockSet = lockSet;
            this.outcomes = outcomes;
        }

        readonly int ArgCount => managedArgs != null ? managedArgs.Length : args.Count;

        readonly ReadOnlySpan<byte> Arg(int i) => managedArgs != null ? managedArgs[i] : args.GetArgSliceByRef(i).ReadOnlySpan;

        public DynamicProcedureAofEntry(byte[] name, ref SessionParseState args, Dictionary<long, LockType> lockSet, List<DynamicOutcome> outcomes)
        {
            this.name = name;
            this.args = args;
            this.lockSet = lockSet;
            this.outcomes = outcomes;
        }

        /// <inheritdoc />
        public int SerializedLength
        {
            get
            {
                var length = sizeof(int) + name.Length + sizeof(int);
                for (var i = 0; i < ArgCount; i++)
                    length += sizeof(int) + Arg(i).Length;
                length += sizeof(int) + lockSet.Count * (sizeof(long) + 1);
                length += sizeof(int);
                foreach (var outcome in outcomes)
                    length += sizeof(int) + 1 + sizeof(int) + (outcome.Message == null ? 0 : Encoding.UTF8.GetByteCount(outcome.Message));
                return length;
            }
        }

        /// <inheritdoc />
        public int CopyTo(byte* dest, int length)
        {
            var curr = dest;

            *(int*)curr = name.Length;
            curr += sizeof(int);
            name.CopyTo(new Span<byte>(curr, name.Length));
            curr += name.Length;

            *(int*)curr = ArgCount;
            curr += sizeof(int);
            for (var i = 0; i < ArgCount; i++)
            {
                var arg = Arg(i);
                *(int*)curr = arg.Length;
                curr += sizeof(int);
                arg.CopyTo(new Span<byte>(curr, arg.Length));
                curr += arg.Length;
            }

            *(int*)curr = lockSet.Count;
            curr += sizeof(int);
            foreach (var kv in lockSet)
            {
                *(long*)curr = kv.Key;
                curr += sizeof(long);
                *curr++ = (byte)kv.Value;
            }

            *(int*)curr = outcomes.Count;
            curr += sizeof(int);
            foreach (var outcome in outcomes)
            {
                *(int*)curr = outcome.Ordinal;
                curr += sizeof(int);
                *curr++ = outcome.Kind;
                var messageLength = outcome.Message == null ? 0 : Encoding.UTF8.GetByteCount(outcome.Message);
                *(int*)curr = messageLength;
                curr += sizeof(int);
                if (messageLength > 0)
                    curr += Encoding.UTF8.GetBytes(outcome.Message, new Span<byte>(curr, messageLength));
            }

            return (int)(curr - dest);
        }

        /// <inheritdoc />
        public int DeserializeFrom(byte* src) => throw new NotSupportedException();

        /// <summary>
        /// Decode an entry. The name and the arguments point into <paramref name="payload"/>, which must stay pinned
        /// while they are used.
        /// </summary>
        public static void Decode(byte* payload, int length, out ReadOnlySpan<byte> name, ref SessionParseState args,
            out (long Hash, LockType Mode)[] lockSet, out DynamicOutcome[] outcomes)
        {
            var curr = payload;
            var end = payload + length;

            var nameLength = ReadInt(ref curr, end);
            Check(curr, nameLength, end);
            name = new ReadOnlySpan<byte>(curr, nameLength);
            curr += nameLength;

            var argc = ReadInt(ref curr, end);
            if (argc < 0)
                throw new GarnetException("Corrupt DynamicProcedure AOF entry");
            args.Initialize(argc);
            for (var i = 0; i < argc; i++)
            {
                var argLength = ReadInt(ref curr, end);
                Check(curr, argLength, end);
                args.SetArgument(i, PinnedSpanByte.FromPinnedPointer(curr, argLength));
                curr += argLength;
            }

            var lockCount = ReadInt(ref curr, end);
            Check(curr, (long)lockCount * (sizeof(long) + 1), end);
            lockSet = new (long, LockType)[lockCount];
            for (var i = 0; i < lockCount; i++)
            {
                var hash = *(long*)curr;
                curr += sizeof(long);
                lockSet[i] = (hash, (LockType)(*curr++));
            }

            var outcomeCount = ReadInt(ref curr, end);
            if (outcomeCount < 0)
                throw new GarnetException("Corrupt DynamicProcedure AOF entry");
            outcomes = outcomeCount == 0 ? null : new DynamicOutcome[outcomeCount];
            for (var i = 0; i < outcomeCount; i++)
            {
                var ordinal = ReadInt(ref curr, end);
                Check(curr, 1, end);
                var kind = *curr++;
                var messageLength = ReadInt(ref curr, end);
                Check(curr, messageLength, end);
                var message = messageLength == 0 ? null : Encoding.UTF8.GetString(curr, messageLength);
                curr += messageLength;
                outcomes[i] = new DynamicOutcome { Ordinal = ordinal, Kind = kind, Message = message };
            }
        }

        /// <summary>The lock set of an entry (hash and mode of every key its invocation locked or used), without its arguments.</summary>
        public static (long Hash, LockType Mode)[] DecodeLockSet(byte* payload, int length)
        {
            var curr = payload;
            var end = payload + length;

            var nameLength = ReadInt(ref curr, end);
            Check(curr, nameLength, end);
            curr += nameLength;

            var argc = ReadInt(ref curr, end);
            if (argc < 0)
                throw new GarnetException("Corrupt DynamicProcedure AOF entry");
            for (var i = 0; i < argc; i++)
            {
                var argLength = ReadInt(ref curr, end);
                Check(curr, argLength, end);
                curr += argLength;
            }

            var lockCount = ReadInt(ref curr, end);
            Check(curr, (long)lockCount * (sizeof(long) + 1), end);
            var lockSet = new (long, LockType)[lockCount];
            for (var i = 0; i < lockCount; i++)
            {
                var hash = *(long*)curr;
                curr += sizeof(long);
                lockSet[i] = (hash, (LockType)(*curr++));
            }
            return lockSet;
        }

        static int ReadInt(ref byte* curr, byte* end)
        {
            Check(curr, sizeof(int), end);
            var value = *(int*)curr;
            curr += sizeof(int);
            return value;
        }

        static void Check(byte* curr, long needed, byte* end)
        {
            if (needed < 0 || curr + needed > end)
                throw new GarnetException("Corrupt DynamicProcedure AOF entry");
        }
    }
}