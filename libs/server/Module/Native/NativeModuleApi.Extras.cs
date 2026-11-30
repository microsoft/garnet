// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// A <c>ValkeyModuleDict</c>: an ordered dictionary from binary keys to pointers, with seekable iterators
    /// (Valkey implements it with a radix tree; the order is the same: bytewise).
    /// </summary>
    internal sealed unsafe class NativeModuleDict
    {
        sealed class KeyComparer : IComparer<byte[]>, IEqualityComparer<byte[]>
        {
            public static readonly KeyComparer Instance = new();

            public int Compare(byte[] x, byte[] y) => x.AsSpan().SequenceCompareTo(y);

            public bool Equals(byte[] x, byte[] y) => x.AsSpan().SequenceEqual(y);

            public int GetHashCode(byte[] obj)
            {
                var hash = new HashCode();
                hash.AddBytes(obj);
                return hash.ToHashCode();
            }
        }

        public readonly SortedSet<byte[]> Keys = new(KeyComparer.Instance);
        public readonly Dictionary<byte[], nint> Values = new(KeyComparer.Instance);
        readonly GCHandle handle;

        public NativeModuleDict()
        {
            handle = GCHandle.Alloc(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeModuleDict FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleDict;

        public void Free() => handle.Free();

        public static int Compare(byte[] x, ReadOnlySpan<byte> y) => x.AsSpan().SequenceCompareTo(y);
    }

    /// <summary>
    /// The <c>ValkeyModuleKeyOptCtx</c> handed to the newer forms of a data type's callbacks: the key (and database)
    /// the value belongs to, and for a copy the key it is copied to.
    /// </summary>
    internal sealed unsafe class NativeModuleKeyOptContext : IDisposable
    {
        public readonly NativeString* FromKey;
        public readonly NativeString* ToKey;
        GCHandle handle;

        public NativeModuleKeyOptContext(ReadOnlySpan<byte> fromKey = default)
        {
            FromKey = NativeString.Create(fromKey);
            ToKey = null;
            handle = GCHandle.Alloc(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeModuleKeyOptContext FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleKeyOptContext;

        public void Dispose()
        {
            if (!handle.IsAllocated)
                return;
            NativeString.Release(FromKey);
            handle.Free();
        }
    }

    /// <summary>An iterator over a <see cref="NativeModuleDict"/>.</summary>
    internal sealed unsafe class NativeModuleDictIterator
    {
        public readonly NativeModuleDict Dict;

        /// <summary>The element the next call to Next/Prev returns first, or null at the end.</summary>
        public byte[] Position;

        /// <summary>Whether <see cref="Position"/> has been returned already (then Next/Prev move first).</summary>
        public bool Consumed;

        // The key last returned to the module stays valid until the next call
        public byte* KeyBuffer;

        readonly GCHandle handle;

        public NativeModuleDictIterator(NativeModuleDict dict)
        {
            Dict = dict;
            handle = GCHandle.Alloc(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeModuleDictIterator FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleDictIterator;

        public void Free()
        {
            if (KeyBuffer != null)
                NativeMemory.Free(KeyBuffer);
            KeyBuffer = null;
            handle.Free();
        }

        byte[] After(byte[] key, bool inclusive)
        {
            var keys = Dict.Keys;
            if (keys.Count == 0 || NativeModuleDict.Compare(keys.Max, key) < 0)
                return null;
            foreach (var candidate in keys.GetViewBetween(key, keys.Max))
            {
                if (inclusive || NativeModuleDict.Compare(candidate, key) != 0)
                    return candidate;
            }
            return null;
        }

        byte[] Before(byte[] key, bool inclusive)
        {
            var keys = Dict.Keys;
            if (keys.Count == 0 || NativeModuleDict.Compare(keys.Min, key) > 0)
                return null;
            foreach (var candidate in keys.GetViewBetween(keys.Min, key).Reverse())
            {
                if (inclusive || NativeModuleDict.Compare(candidate, key) != 0)
                    return candidate;
            }
            return null;
        }

        /// <summary>Position the iterator: "^" first, "$" last, "&gt;", "&gt;=", "&lt;", "&lt;=", "==". Returns false if no element matches.</summary>
        public bool Seek(ReadOnlySpan<byte> op, ReadOnlySpan<byte> key)
        {
            var keys = Dict.Keys;
            Consumed = false;
            var probe = key.ToArray();

            if (op.SequenceEqual("^"u8))
                Position = keys.Count > 0 ? keys.Min : null;
            else if (op.SequenceEqual("$"u8))
                Position = keys.Count > 0 ? keys.Max : null;
            else if (op.SequenceEqual(">"u8))
                Position = After(probe, inclusive: false);
            else if (op.SequenceEqual(">="u8))
                Position = After(probe, inclusive: true);
            else if (op.SequenceEqual("<"u8))
                Position = Before(probe, inclusive: false);
            else if (op.SequenceEqual("<="u8))
                Position = Before(probe, inclusive: true);
            else if (op.SequenceEqual("=="u8))
                Position = keys.Contains(probe) ? probe : null;
            else
                Position = null;

            return Position != null;
        }

        /// <summary>The next element in the given direction, or null at the end.</summary>
        public byte[] Move(bool forward)
        {
            if (Position == null)
                return null;

            if (Consumed)
                Position = forward ? After(Position, inclusive: false) : Before(Position, inclusive: false);
            else if (!Dict.Keys.Contains(Position))
                Position = forward ? After(Position, inclusive: false) : Before(Position, inclusive: false);   // deleted since the seek

            Consumed = Position != null;
            return Position;
        }
    }

    /// <summary>
    /// Module API: timers, the dictionary API and lexicographical sorted-set ranges.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        #region Timers

        /// <summary>
        /// Run <paramref name="callback"/> once after <paramref name="periodMs"/> milliseconds, on the module's thread,
        /// as an invocation of its own. Timers are not durable.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong CreateTimer(nint ctx, long periodMs, nint callback, nint data)
        {
            var context = Context(ctx);
            if (context == null || callback == 0)
                return 0;
            return (ulong)context.Module.Host.CreateTimer(context.Module, periodMs, callback, data);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StopTimer(nint ctx, ulong id, nint* data)
        {
            var context = Context(ctx);
            if (context == null || !context.Module.Host.TryStopTimer(context.Module, (long)id, out var timerData))
                return ERR;
            if (data != null)
                *data = timerData;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetTimerInfo(nint ctx, ulong id, ulong* remaining, nint* data)
        {
            var context = Context(ctx);
            if (context == null || !NativeModuleHost.TryGetTimer(context.Module, (long)id, out var remainingMs, out var timerData))
                return ERR;
            if (remaining != null)
                *remaining = (ulong)remainingMs;
            if (data != null)
                *data = timerData;
            return OK;
        }

        #endregion

        #region Dictionaries

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint CreateDict(nint ctx) => new NativeModuleDict().Pointer;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void FreeDict(nint ctx, nint dict) => NativeModuleDict.FromPointer(dict)?.Free();

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong DictSize(nint dict) => (ulong)(NativeModuleDict.FromPointer(dict)?.Keys.Count ?? 0);

        /// <summary>The memory a dictionary occupies (its keys and bookkeeping, not what its values point at): an estimate.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nuint MallocSizeDict(nint dictPtr)
        {
            var dict = NativeModuleDict.FromPointer(dictPtr);
            if (dict == null)
                return 0;

            // Per entry: the key array (its header and bytes), a node of the ordered set and an entry of the table
            const int EntryOverhead = 24 + 48 + 32;
            long size = 256;
            foreach (var key in dict.Keys)
                size += key.Length + EntryOverhead;
            return (nuint)size;
        }

        #endregion

        #region Key contexts of data type callbacks

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetKeyNameFromOptCtx(nint ctx)
        {
            var optContext = NativeModuleKeyOptContext.FromPointer(ctx);
            return optContext == null ? null : optContext.FromKey;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetToKeyNameFromOptCtx(nint ctx)
        {
            var optContext = NativeModuleKeyOptContext.FromPointer(ctx);
            return optContext == null ? null : optContext.ToKey;
        }

        /// <summary>Values of module types live in database 0.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetDbIdFromOptCtx(nint ctx) => 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetToDbIdFromOptCtx(nint ctx) => 0;

        static int DictPut(nint dictPtr, ReadOnlySpan<byte> key, nint value, bool replace)
        {
            var dict = NativeModuleDict.FromPointer(dictPtr);
            if (dict == null)
                return ERR;

            var copy = key.ToArray();
            if (dict.Values.ContainsKey(copy))
            {
                if (!replace)
                    return ERR;
                dict.Values[copy] = value;
                return OK;
            }

            dict.Values[copy] = value;
            _ = dict.Keys.Add(copy);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictSetC(nint dict, byte* key, nuint keyLength, nint value)
            => DictPut(dict, new ReadOnlySpan<byte>(key, checked((int)keyLength)), value, replace: false);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictReplaceC(nint dict, byte* key, nuint keyLength, nint value)
            => DictPut(dict, new ReadOnlySpan<byte>(key, checked((int)keyLength)), value, replace: true);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictSet(nint dict, NativeString* key, nint value)
            => key == null ? ERR : DictPut(dict, key->Span, value, replace: false);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictReplace(nint dict, NativeString* key, nint value)
            => key == null ? ERR : DictPut(dict, key->Span, value, replace: true);

        static nint DictLookup(nint dictPtr, ReadOnlySpan<byte> key, int* noKey)
        {
            var dict = NativeModuleDict.FromPointer(dictPtr);
            var found = dict != null && dict.Values.TryGetValue(key.ToArray(), out var value) ? value : 0;
            var exists = dict != null && (found != 0 || dict.Values.ContainsKey(key.ToArray()));
            if (noKey != null)
                *noKey = exists ? 0 : 1;
            return found;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint DictGetC(nint dict, byte* key, nuint keyLength, int* noKey)
            => DictLookup(dict, new ReadOnlySpan<byte>(key, checked((int)keyLength)), noKey);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint DictGet(nint dict, NativeString* key, int* noKey)
            => DictLookup(dict, key == null ? default : key->Span, noKey);

        static int DictRemove(nint dictPtr, ReadOnlySpan<byte> key, nint* oldValue)
        {
            var dict = NativeModuleDict.FromPointer(dictPtr);
            var copy = key.ToArray();
            if (dict == null || !dict.Values.Remove(copy, out var value))
                return ERR;
            _ = dict.Keys.Remove(copy);
            if (oldValue != null)
                *oldValue = value;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictDelC(nint dict, byte* key, nuint keyLength, nint* oldValue)
            => DictRemove(dict, new ReadOnlySpan<byte>(key, checked((int)keyLength)), oldValue);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictDel(nint dict, NativeString* key, nint* oldValue)
            => key == null ? ERR : DictRemove(dict, key->Span, oldValue);

        static nint DictIterate(nint dictPtr, byte* op, ReadOnlySpan<byte> key)
        {
            var dict = NativeModuleDict.FromPointer(dictPtr);
            if (dict == null)
                return 0;
            var iterator = new NativeModuleDictIterator(dict);
            _ = iterator.Seek(CStr(op), key);
            return iterator.Pointer;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint DictIteratorStartC(nint dict, byte* op, byte* key, nuint keyLength)
            => DictIterate(dict, op, new ReadOnlySpan<byte>(key, checked((int)keyLength)));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint DictIteratorStart(nint dict, byte* op, NativeString* key)
            => DictIterate(dict, op, key == null ? default : key->Span);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void DictIteratorStop(nint iterator) => NativeModuleDictIterator.FromPointer(iterator)?.Free();

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictIteratorReseekC(nint iterator, byte* op, byte* key, nuint keyLength)
        {
            var it = NativeModuleDictIterator.FromPointer(iterator);
            return it != null && it.Seek(CStr(op), new ReadOnlySpan<byte>(key, checked((int)keyLength))) ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictIteratorReseek(nint iterator, byte* op, NativeString* key)
        {
            var it = NativeModuleDictIterator.FromPointer(iterator);
            return it != null && it.Seek(CStr(op), key == null ? default : key->Span) ? OK : ERR;
        }

        static byte* DictStepC(nint iterator, nuint* keyLength, nint* data, bool forward)
        {
            var it = NativeModuleDictIterator.FromPointer(iterator);
            var key = it?.Move(forward);
            if (key == null)
                return null;

            if (it.KeyBuffer != null)
                NativeMemory.Free(it.KeyBuffer);
            it.KeyBuffer = (byte*)NativeMemory.Alloc((nuint)key.Length + 1);
            key.CopyTo(new Span<byte>(it.KeyBuffer, key.Length));
            it.KeyBuffer[key.Length] = 0;

            if (keyLength != null)
                *keyLength = (nuint)key.Length;
            if (data != null)
                *data = it.Dict.Values.TryGetValue(key, out var value) ? value : 0;
            return it.KeyBuffer;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* DictNextC(nint iterator, nuint* keyLength, nint* data) => DictStepC(iterator, keyLength, data, forward: true);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* DictPrevC(nint iterator, nuint* keyLength, nint* data) => DictStepC(iterator, keyLength, data, forward: false);

        static NativeString* DictStep(nint ctx, nint iterator, nint* data, bool forward)
        {
            var it = NativeModuleDictIterator.FromPointer(iterator);
            var key = it?.Move(forward);
            if (key == null)
                return null;
            if (data != null)
                *data = it.Dict.Values.TryGetValue(key, out var value) ? value : 0;
            return NewString(ctx, key);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* DictNext(nint ctx, nint iterator, nint* data) => DictStep(ctx, iterator, data, forward: true);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* DictPrev(nint ctx, nint iterator, nint* data) => DictStep(ctx, iterator, data, forward: false);

        static int DictCompareWith(nint iterator, byte* op, ReadOnlySpan<byte> key)
        {
            var it = NativeModuleDictIterator.FromPointer(iterator);
            if (it?.Position == null)
                return ERR;

            var order = NativeModuleDict.Compare(it.Position, key);
            var operation = CStr(op);
            var matches = operation.SequenceEqual(">"u8) ? order > 0
                : operation.SequenceEqual(">="u8) ? order >= 0
                : operation.SequenceEqual("<"u8) ? order < 0
                : operation.SequenceEqual("<="u8) ? order <= 0
                : operation.SequenceEqual("=="u8) && order == 0;
            return matches ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictCompareC(nint iterator, byte* op, byte* key, nuint keyLength)
            => DictCompareWith(iterator, op, new ReadOnlySpan<byte>(key, checked((int)keyLength)));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DictCompare(nint iterator, byte* op, NativeString* key)
            => DictCompareWith(iterator, op, key == null ? default : key->Span);

        #endregion

        #region Lexicographical sorted-set ranges

        static int ZsetStartLexRange(nint keyPtr, NativeString* min, NativeString* max, bool fromEnd)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false) || min == null || max == null)
                return ERR;
            try
            {
                if (ResolveType(key) != Vm.KeyTypeZset)
                    return ERR;

                var reply = InternalCall(key.Context, "ZRANGEBYLEX"u8, key.Slice, Slice(min), Slice(max));
                if (reply.IsError)
                    return ERR;

                var range = new List<(byte[], double)>();
                var resp = reply.Resp;
                fixed (byte* start = resp)
                {
                    var ptr = start;
                    var end = start + resp.Length;
                    if (!RespReadUtils.TryReadUnsignedArrayLength(out var items, ref ptr, end))
                        return ERR;
                    for (var i = 0; i < items; i++)
                    {
                        if (!RespReadUtils.TryReadByteArrayWithLengthHeader(out var member, ref ptr, end))
                            return ERR;

                        // A lexicographical range is meaningful when all scores are equal; report the member's own score
                        fixed (byte* memberPtr = member)
                        {
                            var scoreReply = InternalCall(key.Context, "ZSCORE"u8, key.Slice, PinnedSpanByte.FromPinnedPointer(memberPtr, member.Length));
                            var score = scoreReply.TryGetString(out var text) && TryParseDouble(text.ReadOnlySpan, out var parsed) ? parsed : 0;
                            range.Add((member, score));
                        }
                    }
                }

                key.ZsetRange = range;
                key.ZsetIndex = fromEnd ? range.Count - 1 : 0;
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetFirstInLexRange(nint keyPtr, NativeString* min, NativeString* max)
            => ZsetStartLexRange(keyPtr, min, max, fromEnd: false);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetLastInLexRange(nint keyPtr, NativeString* min, NativeString* max)
            => ZsetStartLexRange(keyPtr, min, max, fromEnd: true);

        #endregion
    }
}