// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// Keyspace access of the module API: keys, the built-in value types, module data types and their IO, and Call.
    /// Every key is locked through the invocation's ledger before it is used.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        #region Internal helpers

        static PinnedSpanByte Slice(NativeString* s) => PinnedSpanByte.FromPinnedPointer(s->Ptr, (int)s->Len);

        /// <summary>
        /// Run a built-in command inside the frame's invocation and return its RESP reply. The frame's keys are
        /// already locked, so this takes no new lock for them.
        /// </summary>
        static DynamicReply InternalCall(NativeModuleContext context, ReadOnlySpan<byte> command, params PinnedSpanByte[] args)
        {
            // The key API works below the level of commands: unlike ValkeyModule_Call, what it writes raises no
            // keyspace event (a module that wants one raises it with ValkeyModule_NotifyKeyspaceEvent), and in
            // cluster mode it is not checked against slot ownership.
            var invocation = context.Invocation;
            var nested = invocation.KeyApiCall;
            invocation.KeyApiCall = true;
            NativeModuleHost.QuietCommands++;
            try
            {
                using (context.EnterStore())
                    return invocation.Call(DynamicCallFlags.None, command, args);
            }
            finally
            {
                NativeModuleHost.QuietCommands--;
                invocation.KeyApiCall = nested;
            }
        }

        static PinnedSpanByte Number(long value, byte* buffer)
        {
            _ = Utf8Formatter.TryFormat(value, new Span<byte>(buffer, 24), out var written);
            return PinnedSpanByte.FromPinnedPointer(buffer, written);
        }

        static PinnedSpanByte Literal(ReadOnlySpan<byte> literal)
            => PinnedSpanByte.FromPinnedPointer((byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(literal)), literal.Length);

        /// <summary>Find out what the key holds, with one read: an object (and which), a string, or nothing.</summary>
        static int ResolveType(NativeModuleKey key)
        {
            if (key.TypeResolved)
                return key.KeyType;

            var context = key.Context;
            GarnetStatus status;
            ObjectOutput output;
            using (context.EnterStore())
                status = context.Invocation.Session.transactionalGarnetApi.GET(key.Slice, out output);

            key.ModuleObject = null;
            if (status == GarnetStatus.OK)
            {
                switch (output.GarnetObject)
                {
                    case SortedSetObject: key.KeyType = Vm.KeyTypeZset; break;
                    case ListObject: key.KeyType = Vm.KeyTypeList; break;
                    case HashObject: key.KeyType = Vm.KeyTypeHash; break;
                    case SetObject: key.KeyType = Vm.KeyTypeSet; break;
                    case NativeModuleValueObject moduleObject:
                        key.KeyType = Vm.KeyTypeModule;
                        key.ModuleObject = moduleObject;
                        break;
                    default: key.KeyType = Vm.KeyTypeModule; break;
                }
            }
            else
            {
                key.KeyType = status == GarnetStatus.WRONGTYPE ? Vm.KeyTypeString : Vm.KeyTypeEmpty;
            }

            key.TypeResolved = true;
            return key.KeyType;
        }

        /// <summary>
        /// The store's read-modify-write that changes nothing: it brings the key's record to the mutable region of the
        /// current version (copying it, and capturing the previous version for an in-flight checkpoint, as any update
        /// would) and returns the live object of that record.
        /// </summary>
        static NativeModuleValueObject TouchForWrite(NativeModuleContext context, PinnedSpanByte key)
        {
            var header = new RespInputHeader((GarnetObjectType)CustomCommandManager.NativeModuleObjectTypeId) { SubId = 0 };
            var input = new ObjectInput(header);
            var output = new ObjectOutput();
            NativeModuleTouchFunctions.Captured = null;

            GarnetStatus status;
            using (context.EnterStore())
                status = context.Invocation.Session.transactionalGarnetApi.RMW_ObjectStore(key, ref input, ref output);

            output.SpanByteAndMemory.Memory?.Dispose();
            var captured = NativeModuleTouchFunctions.Captured as NativeModuleValueObject;
            NativeModuleTouchFunctions.Captured = null;
            return status == GarnetStatus.OK ? captured : null;
        }

        /// <summary>
        /// End of a frame: each value the frame held for writing has its record touched once more, so that if the
        /// record left the mutable region while the frame ran, a current one supersedes whatever was flushed.
        /// </summary>
        internal static void FinishWrites(NativeModuleContext context, (NativeModuleValue Value, byte[] Key)[] held)
        {
            if (held.Length == 0 || context.Failure != null || context.Invocation == null)
                return;

            foreach (var (_, keyBytes) in held)
            {
                try
                {
                    fixed (byte* ptr = keyBytes)
                        _ = TouchForWrite(context, PinnedSpanByte.FromPinnedPointer(ptr, keyBytes.Length));
                }
                catch (Exception ex)
                {
                    Fail(context, ex);
                    return;
                }
            }
        }

        static bool Usable(NativeModuleKey key, bool forWrite)
            => key != null && !key.Closed && key.Context.Invocation != null && key.Context.Failure == null && (!forWrite || key.Writable);

        #endregion

        #region Keys

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetOpenKeyModesAll() => Vm.OpenKeyAll;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint OpenKey(nint ctx, NativeString* keyname, int mode)
            => OpenKeyCore(Context(ctx), keyname, mode)?.Pointer ?? 0;

        /// <summary>
        /// Open a key in the context's invocation: its lock is taken on first use (shared for read, exclusive for
        /// write) and held to the end of the invocation. Null when the key cannot be opened; errno says why.
        /// </summary>
        static NativeModuleKey OpenKeyCore(NativeModuleContext context, NativeString* keyname, int mode)
        {
            if (context?.Invocation == null || keyname == null || context.Failure != null)
            {
                NativeModuleHost.SetErrno(Vm.ENOTSUP);
                return null;
            }

            NativeModuleKey key = null;
            try
            {
                var write = (mode & Vm.Write) != 0;
                key = new NativeModuleKey(context, keyname, mode);

                // Lock on first use, exactly as a facade call would; a key the command declared is held already.
                using (context.EnterStore())
                {
                    context.Invocation.PreCall();
                    context.Invocation.EnsureLocked(key.Slice, write ? LockType.Exclusive : LockType.Shared);
                }

                // As in Valkey, a key opened only for reading that does not exist yields NULL.
                if (!write && ResolveType(key) == Vm.KeyTypeEmpty)
                {
                    key.Close(fromContext: true);
                    return null;
                }

                context.TrackKey(key);
                return key;
            }
            catch (Exception ex)
            {
                key?.Close(fromContext: true);
                Fail(context, ex);
                NativeModuleHost.SetErrno(Vm.EBUSY);
                return null;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void CloseKey(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key == null || key.Closed)
                return;
            try
            {
                key.Close(fromContext: false);
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int KeyType(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false))
                return Vm.KeyTypeEmpty;
            try
            {
                return ResolveType(key);
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return Vm.KeyTypeEmpty;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int KeyExists(nint ctx, NativeString* keyname)
        {
            var context = Context(ctx);
            if (context?.Invocation == null || keyname == null || context.Failure != null)
                return 0;
            try
            {
                using (context.EnterStore())
                {
                    context.Invocation.PreCall();
                    context.Invocation.EnsureLocked(Slice(keyname), LockType.Shared);
                    return context.Invocation.Session.transactionalGarnetApi.EXISTS(Slice(keyname)) == GarnetStatus.OK ? 1 : 0;
                }
            }
            catch (Exception ex)
            {
                Fail(context, ex);
                return 0;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetKeyNameFromModuleKey(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            return key == null ? null : key.Name;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetDbIdFromModuleKey(nint keyPtr)
            => NativeModuleKey.FromPointer(keyPtr)?.Context.Invocation?.Session.activeDbId ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nuint ValueLength(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false))
                return 0;
            try
            {
                var api = key.Context.Invocation.Session;
                int count;
                switch (ResolveType(key))
                {
                    case Vm.KeyTypeString:
                        using (key.Context.EnterStore())
                            return api.transactionalGarnetApi.GET(key.Slice, out PinnedSpanByte value) == GarnetStatus.OK ? (nuint)value.Length : 0;
                    case Vm.KeyTypeList:
                        using (key.Context.EnterStore())
                            _ = api.transactionalGarnetApi.ListLength(key.Slice, out count);
                        return (nuint)count;
                    case Vm.KeyTypeHash:
                        using (key.Context.EnterStore())
                            _ = api.transactionalGarnetApi.HashLength(key.Slice, out count);
                        return (nuint)count;
                    case Vm.KeyTypeSet:
                        using (key.Context.EnterStore())
                            _ = api.transactionalGarnetApi.SetLength(key.Slice, out count);
                        return (nuint)count;
                    case Vm.KeyTypeZset:
                        using (key.Context.EnterStore())
                            _ = api.transactionalGarnetApi.SortedSetLength(key.Slice, out count);
                        return (nuint)count;
                    default:
                        return 0;
                }
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return 0;
            }
        }

        static int Delete(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, true))
                return ERR;
            try
            {
                key.Context.Invocation.MarkDirty();
                using (key.Context.EnterStore())
                    _ = key.Context.Invocation.Session.transactionalGarnetApi.DELETE(key.Slice);
                key.TypeResolved = true;
                key.KeyType = Vm.KeyTypeEmpty;
                key.ModuleObject = null;
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DeleteKey(nint keyPtr) => Delete(keyPtr);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int UnlinkKey(nint keyPtr) => Delete(keyPtr);

        #endregion

        #region Expiration

        static long ExpireQuery(nint keyPtr, ReadOnlySpan<byte> command)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false))
                return Vm.NoExpire;
            try
            {
                var reply = InternalCall(key.Context, command, key.Slice);
                return reply.TryGetInteger(out var value) && value >= 0 ? value : Vm.NoExpire;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return Vm.NoExpire;
            }
        }

        static int ExpireUpdate(nint keyPtr, long expire, ReadOnlySpan<byte> command)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, true) || (expire < 0 && expire != Vm.NoExpire))
                return ERR;
            try
            {
                if (ResolveType(key) == Vm.KeyTypeEmpty)
                    return ERR;

                var buffer = stackalloc byte[24];
                _ = expire == Vm.NoExpire
                    ? InternalCall(key.Context, "PERSIST"u8, key.Slice)
                    : InternalCall(key.Context, command, key.Slice, Number(expire, buffer));
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long GetExpire(nint keyPtr) => ExpireQuery(keyPtr, "PTTL"u8);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long GetAbsExpire(nint keyPtr) => ExpireQuery(keyPtr, "PEXPIRETIME"u8);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetExpire(nint keyPtr, long expire) => ExpireUpdate(keyPtr, expire, "PEXPIRE"u8);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetAbsExpire(nint keyPtr, long expire) => ExpireUpdate(keyPtr, expire, "PEXPIREAT"u8);

        #endregion

        #region Strings

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StringSet(nint keyPtr, NativeString* str)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, true) || str == null)
                return ERR;
            try
            {
                var api = key.Context.Invocation;
                var type = ResolveType(key);
                api.MarkDirty();
                using (key.Context.EnterStore())
                {
                    // Replacing a value of another type deletes it first, as Valkey does
                    if (type is not (Vm.KeyTypeEmpty or Vm.KeyTypeString))
                        _ = api.Session.transactionalGarnetApi.DELETE(key.Slice);
                    _ = api.Session.transactionalGarnetApi.SET(key.Slice, Slice(str));
                }
                DropDma(key);
                key.TypeResolved = true;
                key.KeyType = Vm.KeyTypeString;
                key.ModuleObject = null;
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        static void DropDma(NativeModuleKey key)
        {
            if (key.DmaBuffer == null)
                return;
            NativeMemory.Free(key.DmaBuffer);
            key.DmaBuffer = null;
            key.DmaLength = 0;
            key.DmaWritable = false;
        }

        /// <summary>
        /// Direct memory access to a string value. The module gets a private copy; if it was opened for writing the
        /// copy is written back when the key is closed.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* StringDMA(nint keyPtr, nuint* len, int mode)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (len != null)
                *len = 0;
            if (!Usable(key, false))
                return null;
            try
            {
                var type = ResolveType(key);
                if (type is not (Vm.KeyTypeEmpty or Vm.KeyTypeString))
                    return null;

                if (key.DmaBuffer == null)
                {
                    ReadOnlySpan<byte> current = default;
                    if (type == Vm.KeyTypeString)
                    {
                        using (key.Context.EnterStore())
                        {
                            if (key.Context.Invocation.Session.transactionalGarnetApi.GET(key.Slice, out PinnedSpanByte value) == GarnetStatus.OK)
                                current = value.ReadOnlySpan;
                        }
                    }

                    key.DmaBuffer = (byte*)NativeMemory.Alloc((nuint)current.Length + 1);
                    current.CopyTo(new Span<byte>(key.DmaBuffer, current.Length));
                    key.DmaBuffer[current.Length] = 0;
                    key.DmaLength = current.Length;
                }

                if ((mode & Vm.Write) != 0 && key.Writable && type == Vm.KeyTypeString)
                    key.DmaWritable = true;
                if (len != null)
                    *len = (nuint)key.DmaLength;
                return key.DmaBuffer;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return null;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StringTruncate(nint keyPtr, nuint newLength)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, true) || newLength > 512 * 1024 * 1024)
                return ERR;
            try
            {
                var type = ResolveType(key);
                if (type is not (Vm.KeyTypeEmpty or Vm.KeyTypeString))
                    return ERR;

                var length = (int)newLength;
                var buffer = (byte*)NativeMemory.AllocZeroed((nuint)length + 1);
                if (type == Vm.KeyTypeString && key.DmaBuffer == null)
                {
                    using (key.Context.EnterStore())
                    {
                        if (key.Context.Invocation.Session.transactionalGarnetApi.GET(key.Slice, out PinnedSpanByte value) == GarnetStatus.OK)
                            value.ReadOnlySpan[..Math.Min(length, value.Length)].CopyTo(new Span<byte>(buffer, length));
                    }
                }
                else if (key.DmaBuffer != null)
                {
                    new ReadOnlySpan<byte>(key.DmaBuffer, Math.Min(length, key.DmaLength)).CopyTo(new Span<byte>(buffer, length));
                }

                DropDma(key);
                key.DmaBuffer = buffer;
                key.DmaLength = length;
                key.DmaWritable = true;
                key.KeyType = Vm.KeyTypeString;
                key.TypeResolved = true;

                // The new length is visible to later reads through the store as well
                FlushDma(key);
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        /// <summary>Write a string's direct-access copy back to the store, keeping its expiration.</summary>
        internal static void FlushDma(NativeModuleKey key)
        {
            var context = key.Context;
            if (context.Invocation == null || context.Failure != null || key.DmaBuffer == null)
                return;
            try
            {
                _ = InternalCall(context, "SET"u8, key.Slice, PinnedSpanByte.FromPinnedPointer(key.DmaBuffer, key.DmaLength), Literal("KEEPTTL"u8));
            }
            catch (Exception ex)
            {
                Fail(context, ex);
            }
        }

        #endregion

        #region Lists

        // The list API reports failures through errno, which modules test: EINVAL for a NULL key or bad argument,
        // ENOTSUP for a key of another type (or an empty key where a list is needed), EBADF for a key not opened in
        // the required mode, EDOM for an index out of range.

        static int ListError(int errno)
        {
            NativeModuleHost.SetErrno(errno);
            return ERR;
        }

        static NativeString* ListNull(int errno)
        {
            NativeModuleHost.SetErrno(errno);
            return null;
        }

        /// <summary>Read the whole list (used by the index-based operations the store has no direct command for).</summary>
        static List<byte[]> ReadList(NativeModuleKey key)
        {
            var reply = InternalCall(key.Context, "LRANGE"u8, key.Slice, Literal("0"u8), Literal("-1"u8));
            var elements = new List<byte[]>();
            var resp = reply.Resp;
            fixed (byte* start = resp)
            {
                var ptr = start;
                var end = start + resp.Length;
                if (!RespReadUtils.TryReadUnsignedArrayLength(out var count, ref ptr, end))
                    return elements;
                for (var i = 0; i < count; i++)
                {
                    if (!RespReadUtils.TryReadByteArrayWithLengthHeader(out var element, ref ptr, end))
                        break;
                    elements.Add(element);
                }
            }
            return elements;
        }

        /// <summary>Replace the list's contents, keeping the key's expiration when the list stays non-empty.</summary>
        static void WriteList(NativeModuleKey key, List<byte[]> elements)
        {
            var session = key.Context.Invocation.Session;
            key.Context.Invocation.MarkDirty();

            if (elements.Count == 0)
            {
                using (key.Context.EnterStore())
                    _ = session.transactionalGarnetApi.DELETE(key.Slice);
                key.InvalidateType();
                return;
            }

            // Trim to nothing but the first element's slot, then rebuild in place: LTRIM keeps the key (and its TTL)
            var expire = InternalCall(key.Context, "PEXPIRETIME"u8, key.Slice);
            _ = expire.TryGetInteger(out var expireAt);
            using (key.Context.EnterStore())
                _ = session.transactionalGarnetApi.DELETE(key.Slice);
            foreach (var element in elements)
            {
                fixed (byte* ptr = element)
                {
                    using (key.Context.EnterStore())
                        _ = session.transactionalGarnetApi.ListRightPush(key.Slice, PinnedSpanByte.FromPinnedPointer(ptr, element.Length), out _);
                }
            }

            if (expireAt > 0)
            {
                var buffer = stackalloc byte[24];
                _ = InternalCall(key.Context, "PEXPIREAT"u8, key.Slice, Number(expireAt, buffer));
            }
            key.KeyType = Vm.KeyTypeList;
            key.TypeResolved = true;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ListPush(nint keyPtr, int where, NativeString* element)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key == null || element == null)
                return ListError(Vm.EINVAL);
            if (!Usable(key, true))
                return ListError(Vm.EBADF);
            try
            {
                if (ResolveType(key) is not (Vm.KeyTypeEmpty or Vm.KeyTypeList))
                    return ListError(Vm.ENOTSUP);

                var session = key.Context.Invocation.Session;
                key.Context.Invocation.MarkDirty();
                using (key.Context.EnterStore())
                {
                    _ = where == Vm.ListHead
                        ? session.transactionalGarnetApi.ListLeftPush(key.Slice, Slice(element), out _)
                        : session.transactionalGarnetApi.ListRightPush(key.Slice, Slice(element), out _);
                }
                key.KeyType = Vm.KeyTypeList;
                key.TypeResolved = true;
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* ListPop(nint keyPtr, int where)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key == null || where is not (Vm.ListHead or Vm.ListTail))
                return ListNull(Vm.EINVAL);
            if (!Usable(key, true))
                return ListNull(Vm.EBADF);
            try
            {
                if (ResolveType(key) != Vm.KeyTypeList)
                    return ListNull(Vm.ENOTSUP);

                var session = key.Context.Invocation.Session;
                key.Context.Invocation.MarkDirty();
                GarnetStatus status;
                PinnedSpanByte element;
                using (key.Context.EnterStore())
                {
                    status = where == Vm.ListHead
                        ? session.transactionalGarnetApi.ListLeftPop(key.Slice, out element)
                        : session.transactionalGarnetApi.ListRightPop(key.Slice, out element);
                }
                key.InvalidateType();
                return status == GarnetStatus.OK && element.ToPointer() != null
                    ? key.Context.CreateString(element.ReadOnlySpan)
                    : ListNull(Vm.ENOTSUP);
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return null;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* ListGet(nint keyPtr, nint index)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key == null)
                return ListNull(Vm.EINVAL);
            if (!Usable(key, false))
                return ListNull(Vm.EBADF);
            try
            {
                if (ResolveType(key) != Vm.KeyTypeList)
                    return ListNull(Vm.ENOTSUP);
                var buffer = stackalloc byte[24];
                var reply = InternalCall(key.Context, "LINDEX"u8, key.Slice, Number(index, buffer));
                return reply.TryGetString(out var value) ? key.Context.CreateString(value.ReadOnlySpan) : ListNull(Vm.EDOM);
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return null;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ListSet(nint keyPtr, nint index, NativeString* value)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key == null || value == null)
                return ListError(Vm.EINVAL);
            if (!Usable(key, true))
                return ListError(Vm.EBADF);
            try
            {
                if (ResolveType(key) != Vm.KeyTypeList)
                    return ListError(Vm.ENOTSUP);
                var buffer = stackalloc byte[24];
                return InternalCall(key.Context, "LSET"u8, key.Slice, Number(index, buffer), Slice(value)).IsError ? ListError(Vm.EDOM) : OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        /// <summary>
        /// Insert before the element at <paramref name="index"/> (or, for a negative index, after the element it
        /// names); index 0 on an empty key creates the list, as does -1.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ListInsert(nint keyPtr, nint index, NativeString* value)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key == null || value == null)
                return ListError(Vm.EINVAL);
            if (!Usable(key, true))
                return ListError(Vm.EBADF);
            try
            {
                var type = ResolveType(key);
                if (type is not (Vm.KeyTypeEmpty or Vm.KeyTypeList))
                    return ListError(Vm.ENOTSUP);

                var elements = type == Vm.KeyTypeList ? ReadList(key) : [];
                var count = elements.Count;
                var position = index >= 0 ? (long)index : count + (long)index + 1;
                if (position < 0 || position > count)
                    return ListError(Vm.EDOM);

                elements.Insert((int)position, value->Span.ToArray());
                WriteList(key, elements);
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ListDelete(nint keyPtr, nint index)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key == null)
                return ListError(Vm.EINVAL);
            if (!Usable(key, true))
                return ListError(Vm.EBADF);
            try
            {
                if (ResolveType(key) != Vm.KeyTypeList)
                    return ListError(Vm.ENOTSUP);

                var elements = ReadList(key);
                var position = index >= 0 ? (long)index : elements.Count + (long)index;
                if (position < 0 || position >= elements.Count)
                    return ListError(Vm.EDOM);

                elements.RemoveAt((int)position);
                WriteList(key, elements);
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        #endregion

        #region Hashes

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int Host_HashSet(nint keyPtr, int flags, int count, byte** fields, nuint* fieldLengths, byte** values, nuint* valueLengths, int* err)
        {
            // When the result is zero the shim sets errno from *err, as Valkey documents: ENOENT when no field was
            // counted, ENOTSUP for a key of another type, EBADF for a key not opened for writing.
            *err = Vm.ENOENT;
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, true))
            {
                *err = Vm.EBADF;
                return 0;
            }
            try
            {
                if (ResolveType(key) is not (Vm.KeyTypeEmpty or Vm.KeyTypeHash))
                {
                    *err = Vm.ENOTSUP;
                    return 0;
                }

                var session = key.Context.Invocation.Session;
                key.Context.Invocation.MarkDirty();
                var updated = 0;
                using (key.Context.EnterStore())
                {
                    for (var i = 0; i < count; i++)
                    {
                        var field = PinnedSpanByte.FromPinnedPointer(fields[i], (int)fieldLengths[i]);
                        _ = session.transactionalGarnetApi.HashExists(key.Slice, field, out var exists);

                        if (values[i] == null)
                        {
                            // VALKEYMODULE_HASH_DELETE
                            if (exists)
                            {
                                _ = session.transactionalGarnetApi.HashDelete(key.Slice, field, out _);
                                updated++;
                            }
                            continue;
                        }

                        if (((flags & Vm.HashNX) != 0 && exists) || ((flags & Vm.HashXX) != 0 && !exists))
                            continue;

                        var value = PinnedSpanByte.FromPinnedPointer(values[i], (int)valueLengths[i]);
                        _ = session.transactionalGarnetApi.HashSet(key.Slice, field, value, out _);

                        // By default only fields that existed are counted; COUNT_ALL counts new ones too
                        if (exists || (flags & Vm.HashCountAll) != 0)
                            updated++;
                    }
                }

                key.InvalidateType();
                return updated;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return 0;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int Host_HashGet(nint keyPtr, int flags, byte* field, nuint fieldLength, void* output)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);

            // A NULL key (opened for read, not existing) reads as an empty hash
            if (key == null)
            {
                if ((flags & Vm.HashExists) != 0)
                    *(int*)output = 0;
                else
                    *(nint*)output = 0;
                return OK;
            }

            if (!Usable(key, false))
                return ERR;
            try
            {
                var type = ResolveType(key);
                if (type is not (Vm.KeyTypeEmpty or Vm.KeyTypeHash))
                    return ERR;

                var session = key.Context.Invocation.Session;
                var fieldSlice = PinnedSpanByte.FromPinnedPointer(field, (int)fieldLength);
                using (key.Context.EnterStore())
                {
                    if ((flags & Vm.HashExists) != 0)
                    {
                        var exists = false;
                        if (type == Vm.KeyTypeHash)
                            _ = session.transactionalGarnetApi.HashExists(key.Slice, fieldSlice, out exists);
                        *(int*)output = exists ? 1 : 0;
                    }
                    else
                    {
                        NativeString* result = null;
                        if (type == Vm.KeyTypeHash &&
                            session.transactionalGarnetApi.HashGet(key.Slice, fieldSlice, out var value) == GarnetStatus.OK &&
                            value.ToPointer() != null)
                        {
                            result = key.Context.CreateString(value.ReadOnlySpan);
                        }
                        *(NativeString**)output = result;
                    }
                }
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        #endregion

        #region Sorted sets

        static bool TryZsetScore(NativeModuleKey key, NativeString* element, out double score)
        {
            score = 0;
            var reply = InternalCall(key.Context, "ZSCORE"u8, key.Slice, Slice(element));
            return reply.TryGetString(out var text) && TryParseDouble(text.ReadOnlySpan, out score);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetAdd(nint keyPtr, double score, NativeString* element, int* flagsPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, true) || element == null)
                return ERR;
            try
            {
                var type = ResolveType(key);
                if (type is not (Vm.KeyTypeEmpty or Vm.KeyTypeZset))
                    return ERR;

                var inFlags = flagsPtr != null ? *flagsPtr : 0;
                var oldScore = 0.0;
                var existed = type == Vm.KeyTypeZset && TryZsetScore(key, element, out oldScore);
                var outFlags = 0;

                var skip = ((inFlags & Vm.ZaddXX) != 0 && !existed) || ((inFlags & Vm.ZaddNX) != 0 && existed) ||
                           (existed && (inFlags & Vm.ZaddGT) != 0 && score <= oldScore) ||
                           (existed && (inFlags & Vm.ZaddLT) != 0 && score >= oldScore);
                if (skip || (existed && score == oldScore))
                {
                    outFlags = Vm.ZaddNop;
                }
                else
                {
                    var buffer = stackalloc byte[40];
                    var length = NativeModuleContext.FormatDouble(score, new Span<byte>(buffer, 40));
                    key.Context.Invocation.MarkDirty();
                    using (key.Context.EnterStore())
                        _ = key.Context.Invocation.Session.transactionalGarnetApi.SortedSetAdd(key.Slice, PinnedSpanByte.FromPinnedPointer(buffer, length), Slice(element), out _);
                    outFlags = existed ? Vm.ZaddUpdated : Vm.ZaddAdded;
                    key.KeyType = Vm.KeyTypeZset;
                    key.TypeResolved = true;
                }

                if (flagsPtr != null)
                    *flagsPtr = outFlags;
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetIncrby(nint keyPtr, double score, NativeString* element, int* flagsPtr, double* newScore)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, true) || element == null)
                return ERR;
            try
            {
                var type = ResolveType(key);
                if (type is not (Vm.KeyTypeEmpty or Vm.KeyTypeZset))
                    return ERR;

                var existed = type == Vm.KeyTypeZset && TryZsetScore(key, element, out _);
                key.Context.Invocation.MarkDirty();
                double result;
                bool error;
                using (key.Context.EnterStore())
                    _ = key.Context.Invocation.Session.transactionalGarnetApi.SortedSetIncrement(key.Slice, score, Slice(element), out result, out error);
                if (error)
                    return ERR;

                if (newScore != null)
                    *newScore = result;
                if (flagsPtr != null)
                    *flagsPtr = existed ? Vm.ZaddUpdated : Vm.ZaddAdded;
                key.KeyType = Vm.KeyTypeZset;
                key.TypeResolved = true;
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetScore(nint keyPtr, NativeString* element, double* score)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false) || element == null)
                return ERR;
            try
            {
                if (ResolveType(key) != Vm.KeyTypeZset || !TryZsetScore(key, element, out var value))
                    return ERR;
                if (score != null)
                    *score = value;
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetRem(nint keyPtr, NativeString* element, int* deleted)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (deleted != null)
                *deleted = 0;
            if (!Usable(key, true) || element == null)
                return ERR;
            try
            {
                if (ResolveType(key) != Vm.KeyTypeZset)
                    return ERR;

                key.Context.Invocation.MarkDirty();
                int count;
                using (key.Context.EnterStore())
                    _ = key.Context.Invocation.Session.transactionalGarnetApi.SortedSetRemove(key.Slice, Slice(element), out count);
                if (deleted != null)
                    *deleted = count > 0 ? 1 : 0;
                key.InvalidateType();
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        /// <summary>
        /// Start a score-range iteration: the range is read once (the key is locked, so it cannot change under the
        /// iterator except by this frame's own writes).
        /// </summary>
        static int ZsetStartRange(nint keyPtr, double min, double max, int minExclusive, int maxExclusive, bool fromEnd)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false))
                return ERR;
            try
            {
                if (ResolveType(key) != Vm.KeyTypeZset)
                    return ERR;

                var minBuffer = stackalloc byte[48];
                var maxBuffer = stackalloc byte[48];
                var minLength = 0;
                var maxLength = 0;
                if (minExclusive != 0)
                    minBuffer[minLength++] = (byte)'(';
                minLength += NativeModuleContext.FormatDouble(min, new Span<byte>(minBuffer + minLength, 40));
                if (maxExclusive != 0)
                    maxBuffer[maxLength++] = (byte)'(';
                maxLength += NativeModuleContext.FormatDouble(max, new Span<byte>(maxBuffer + maxLength, 40));

                var reply = InternalCall(key.Context, "ZRANGEBYSCORE"u8, key.Slice,
                    PinnedSpanByte.FromPinnedPointer(minBuffer, minLength), PinnedSpanByte.FromPinnedPointer(maxBuffer, maxLength), Literal("WITHSCORES"u8));

                var range = new List<(byte[], double)>();
                var resp = reply.Resp;
                fixed (byte* start = resp)
                {
                    var ptr = start;
                    var end = start + resp.Length;
                    if (!RespReadUtils.TryReadUnsignedArrayLength(out var items, ref ptr, end))
                        return ERR;
                    for (var i = 0; i + 1 < items; i += 2)
                    {
                        if (!RespReadUtils.TryReadByteArrayWithLengthHeader(out var member, ref ptr, end) ||
                            !RespReadUtils.TryReadByteArrayWithLengthHeader(out var scoreText, ref ptr, end) ||
                            !TryParseDouble(scoreText, out var memberScore))
                            return ERR;
                        range.Add((member, memberScore));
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
        public static int ZsetFirstInScoreRange(nint keyPtr, double min, double max, int minExclusive, int maxExclusive)
            => ZsetStartRange(keyPtr, min, max, minExclusive, maxExclusive, fromEnd: false);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetLastInScoreRange(nint keyPtr, double min, double max, int minExclusive, int maxExclusive)
            => ZsetStartRange(keyPtr, min, max, minExclusive, maxExclusive, fromEnd: true);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ZsetRangeStop(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key != null)
                key.ZsetRange = null;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetRangeEndReached(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            return key?.ZsetRange == null || key.ZsetIndex < 0 || key.ZsetIndex >= key.ZsetRange.Count ? 1 : 0;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* ZsetRangeCurrentElement(nint keyPtr, double* score)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key?.ZsetRange == null || key.ZsetIndex < 0 || key.ZsetIndex >= key.ZsetRange.Count)
                return null;
            var (member, memberScore) = key.ZsetRange[key.ZsetIndex];
            if (score != null)
                *score = memberScore;
            return key.Context.CreateString(member);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetRangeNext(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key?.ZsetRange == null || key.ZsetIndex >= key.ZsetRange.Count)
                return 0;
            key.ZsetIndex++;
            return key.ZsetIndex < key.ZsetRange.Count ? 1 : 0;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ZsetRangePrev(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (key?.ZsetRange == null || key.ZsetIndex < 0)
                return 0;
            key.ZsetIndex--;
            return key.ZsetIndex >= 0 ? 1 : 0;
        }

        #endregion

        #region Module data types

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint CreateDataType(nint ctx, byte* name, int encver, NativeTypeMethods* methods)
        {
            var context = Context(ctx);
            if (context == null || !context.IsLoadContext || methods == null)
                return 0;

            var typeName = CString(name);
            if (typeName == null || typeName.Length != 9 || encver < 0 || encver > 1023)
                return 0;
            foreach (var c in typeName)
            {
                if (!(char.IsAsciiLetterOrDigit(c) || c == '-' || c == '_'))
                    return 0;
            }

            // Only the fields of the version the module was compiled against are present
            var copy = default(NativeTypeMethods);
            var version = methods->Version;
            copy.Version = version;
            copy.RdbLoad = methods->RdbLoad;
            copy.RdbSave = methods->RdbSave;
            copy.AofRewrite = methods->AofRewrite;
            copy.MemUsage = methods->MemUsage;
            copy.Digest = methods->Digest;
            copy.Free = methods->Free;
            if (version >= 2)
            {
                copy.AuxLoad = methods->AuxLoad;
                copy.AuxSave = methods->AuxSave;
                copy.AuxSaveTriggers = methods->AuxSaveTriggers;
            }
            if (version >= 3)
            {
                copy.FreeEffort = methods->FreeEffort;
                copy.Unlink = methods->Unlink;
                copy.Copy = methods->Copy;
                copy.Defrag = methods->Defrag;
            }
            if (version >= 4)
            {
                copy.MemUsage2 = methods->MemUsage2;
                copy.FreeEffort2 = methods->FreeEffort2;
                copy.Unlink2 = methods->Unlink2;
                copy.Copy2 = methods->Copy2;
            }
            if (version >= 5)
                copy.AuxSave2 = methods->AuxSave2;

            var type = new NativeModuleType(context.Module, typeName, encver, copy);
            if (!context.Module.Host.TryRegisterType(type))
                return 0;
            context.Module.Types.Add(type);
            return type.Pointer;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint ModuleTypeGetType(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false))
                return 0;
            try
            {
                return ResolveType(key) == Vm.KeyTypeModule ? key.ModuleObject?.Value.Type?.Pointer ?? 0 : 0;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return 0;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint ModuleTypeGetValue(nint keyPtr)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            if (!Usable(key, false))
                return 0;
            try
            {
                if (ResolveType(key) != Vm.KeyTypeModule || key.ModuleObject == null)
                    return 0;

                var context = key.Context;
                if (key.Writable)
                {
                    // The module may change the value through the pointer: get the record's live object for writing
                    var live = TouchForWrite(context, key.Slice);
                    if (live == null)
                        return 0;
                    key.ModuleObject = live;
                    context.HoldForWrite(live.Value, key.Name->Span);
                    context.Invocation.MarkDirty();
                }
                else
                {
                    // A value read back from disk lives only as long as this object: keep it until the frame ends
                    context.KeepAlive(key.ModuleObject);
                }

                return key.ModuleObject.Value.GetPointer();
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return 0;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ModuleTypeSetValue(nint keyPtr, nint typePtr, nint value)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            var type = NativeModuleType.FromPointer(typePtr);
            if (!Usable(key, true) || type == null)
                return ERR;
            try
            {
                var context = key.Context;
                var moduleObject = new NativeModuleValueObject(new NativeModuleValue(type, value));
                context.Invocation.MarkDirty();
                using (context.EnterStore())
                    _ = context.Invocation.Session.transactionalGarnetApi.SET(key.Slice, moduleObject);

                DropDma(key);
                key.TypeResolved = true;
                key.KeyType = Vm.KeyTypeModule;
                key.ModuleObject = moduleObject;
                context.HoldForWrite(moduleObject.Value, key.Name->Span);
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ModuleTypeReplaceValue(nint keyPtr, nint typePtr, nint newValue, nint* oldValue)
        {
            var key = NativeModuleKey.FromPointer(keyPtr);
            var type = NativeModuleType.FromPointer(typePtr);
            if (!Usable(key, true) || type == null)
                return ERR;
            try
            {
                if (ResolveType(key) != Vm.KeyTypeModule || key.ModuleObject == null || !ReferenceEquals(key.ModuleObject.Value.Type, type))
                    return ERR;

                var context = key.Context;
                var live = TouchForWrite(context, key.Slice);
                if (live == null)
                    return ERR;
                key.ModuleObject = live;

                // Make sure there is a live old value to hand back, then swap
                var previous = live.Value.GetPointer();
                context.HoldForWrite(live.Value, key.Name->Span);
                context.Invocation.MarkDirty();
                _ = live.Value.Replace(type, newValue);

                if (oldValue != null)
                    *oldValue = previous;
                else
                    type.Free(previous);
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        #endregion

        #region Module type IO

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SaveUnsigned(nint io, ulong value) => NativeModuleIO.FromPointer(io)?.SaveUnsigned(value);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong LoadUnsigned(nint io) => NativeModuleIO.FromPointer(io)?.LoadUnsigned() ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SaveSigned(nint io, long value) => NativeModuleIO.FromPointer(io)?.SaveSigned(value);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long LoadSigned(nint io) => NativeModuleIO.FromPointer(io)?.LoadSigned() ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SaveDouble(nint io, double value) => NativeModuleIO.FromPointer(io)?.SaveDouble(value);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static double LoadDouble(nint io) => NativeModuleIO.FromPointer(io)?.LoadDouble() ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void Host_SaveDouble(nint io, double value) => NativeModuleIO.FromPointer(io)?.SaveDouble(value);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static double Host_LoadDouble(nint io) => NativeModuleIO.FromPointer(io)?.LoadDouble() ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SaveFloat(nint io, float value) => NativeModuleIO.FromPointer(io)?.SaveFloat(value);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static float LoadFloat(nint io) => NativeModuleIO.FromPointer(io)?.LoadFloat() ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SaveString(nint io, NativeString* value)
        {
            if (value != null)
                NativeModuleIO.FromPointer(io)?.SaveBuffer(value->Span);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SaveStringBuffer(nint io, byte* buffer, nuint len)
            => NativeModuleIO.FromPointer(io)?.SaveBuffer(new ReadOnlySpan<byte>(buffer, checked((int)len)));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* LoadString(nint io)
        {
            var moduleIo = NativeModuleIO.FromPointer(io);
            return moduleIo != null && moduleIo.TryLoadBuffer(out var data) ? NativeString.Create(data) : null;
        }

        /// <summary>Returns a buffer the module frees with ValkeyModule_Free (the shim's allocator is malloc).</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* LoadStringBuffer(nint io, nuint* len)
        {
            var moduleIo = NativeModuleIO.FromPointer(io);
            if (len != null)
                *len = 0;
            if (moduleIo == null || !moduleIo.TryLoadBuffer(out var data))
                return null;

            var buffer = (byte*)NativeMemory.Alloc((nuint)data.Length + 1);
            data.CopyTo(new Span<byte>(buffer, data.Length));
            buffer[data.Length] = 0;
            if (len != null)
                *len = (nuint)data.Length;
            return buffer;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int IsIOError(nint io) => NativeModuleIO.FromPointer(io)?.Error == true ? 1 : 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetContextFromIO(nint io) => NativeModuleIO.FromPointer(io)?.Context?.Pointer ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetKeyNameFromIO(nint io)
        {
            var moduleIo = NativeModuleIO.FromPointer(io);
            return moduleIo == null ? null : moduleIo.KeyName;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetDbIdFromIO(nint io) => 0;

        /// <summary>AOF rewrite is not used: module values are persisted through their rdb callbacks.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void Host_EmitAof(nint io, byte* command, int argc, byte** argv, nuint* argl) { }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* SaveDataTypeToString(nint ctx, nint data, nint typePtr)
        {
            var type = NativeModuleType.FromPointer(typePtr);
            return type == null ? null : NewString(ctx, type.Save(data));
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint LoadDataTypeFromString(NativeString* str, nint typePtr)
        {
            var type = NativeModuleType.FromPointer(typePtr);
            return type == null || str == null ? 0 : type.Load(str->Span.ToArray(), type.Encver);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint LoadDataTypeFromStringEncver(NativeString* str, nint typePtr, int encver)
        {
            var type = NativeModuleType.FromPointer(typePtr);
            return type == null || str == null ? 0 : type.Load(str->Span.ToArray(), encver);
        }

        #endregion

        #region Call and propagation

        static byte[][] CopyArgs(int argc, byte** argv, nuint* argl)
        {
            var args = new byte[argc][];
            for (var i = 0; i < argc; i++)
                args[i] = new ReadOnlySpan<byte>(argv[i], (int)argl[i]).ToArray();
            return args;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint Host_Call(nint ctx, byte* command, byte* flags, int argc, byte** argv, nuint* argl, int* err)
        {
            *err = 0;
            var context = Context(ctx);
            if (context?.Invocation == null || context.Failure != null)
            {
                *err = Vm.ENOTSUP;
                return 0;
            }

            var callFlags = DynamicCallFlags.None;
            var replicate = false;
            var errorsAsReplies = false;
            foreach (var flag in CStr(flags))
            {
                switch (flag)
                {
                    case (byte)'!': replicate = true; break;
                    case (byte)'3': callFlags |= DynamicCallFlags.Resp3; break;
                    case (byte)'0': if (context.RespVersion >= 3) callFlags |= DynamicCallFlags.Resp3; break;
                    case (byte)'C': callFlags |= DynamicCallFlags.CheckAcl; break;
                    case (byte)'E': errorsAsReplies = true; break;
                }
            }

            var name = CStr(command);
            try
            {
                var args = new PinnedSpanByte[argc];
                for (var i = 0; i < argc; i++)
                    args[i] = PinnedSpanByte.FromPinnedPointer(argv[i], (int)argl[i]);

                // Commands whose reply modules parse in Valkey's format are answered in that format
                var synthesized = TryAnswerInValkeyFormat(context, name, args, (callFlags & DynamicCallFlags.Resp3) != 0);
                if (synthesized != null)
                {
                    var answer = NativeReplyParser.Parse(synthesized);
                    if (answer != null && context.AutoMemory)
                    {
                        answer->IsRoot = NativeReplyParser.RootTracked;
                        context.TrackReply(answer);
                    }
                    return (nint)answer;
                }

                DynamicReply reply;
                using (context.EnterStore())
                    reply = context.Invocation.Call(callFlags, name, args);

                // '!': the command is propagated with the invocation, unless it failed
                if (replicate && !reply.IsError)
                    context.Invocation.PropagateCommand(name, CopyArgs(argc, argv, argl));

                var node = NativeReplyParser.Parse(reply.Resp);
                if (node != null && context.AutoMemory)
                {
                    node->IsRoot = NativeReplyParser.RootTracked;
                    context.TrackReply(node);
                }
                return (nint)node;
            }
            catch (DynamicCallRejectedException ex)
            {
                if (errorsAsReplies)
                {
                    var text = Encoding.UTF8.GetBytes("-" + ex.Message.Replace('\r', ' ').Replace('\n', ' ') + "\r\n");
                    var node = NativeReplyParser.Parse(text);
                    if (node != null && context.AutoMemory)
                    {
                        node->IsRoot = NativeReplyParser.RootTracked;
                        context.TrackReply(node);
                    }
                    return (nint)node;
                }

                *err = ex.Message.Contains("unknown command", StringComparison.Ordinal) ? Vm.ENOENT
                    : ex.Message.StartsWith("NOPERM", StringComparison.Ordinal) ? Vm.EPERM
                    : Vm.ENOTSUP;
                return 0;
            }
            catch (DynamicSlotException ex)
            {
                // In cluster mode a key of the command is in a slot this node does not serve (or the keys are in more
                // than one slot): the call fails as it does in Valkey, and the module carries on.
                var down = ex.Message.StartsWith("CLUSTERDOWN", StringComparison.Ordinal);
                if (errorsAsReplies)
                {
                    var text = down
                        ? Encoding.UTF8.GetBytes($"-Can not execute a command '{Encoding.UTF8.GetString(name)}' while the cluster is down\r\n")
                        : "-Attempted to access a non local key in a cluster node\r\n"u8.ToArray();
                    var node = NativeReplyParser.Parse(text);
                    if (node != null && context.AutoMemory)
                    {
                        node->IsRoot = NativeReplyParser.RootTracked;
                        context.TrackReply(node);
                    }
                    return (nint)node;
                }

                *err = down ? Vm.ENETDOWN : Vm.EPERM;
                return 0;
            }
            catch (Exception ex)
            {
                Fail(context, ex);
                *err = Vm.EBUSY;
                return 0;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int Host_Replicate(nint ctx, byte* command, byte* flags, int argc, byte** argv, nuint* argl)
        {
            var context = Context(ctx);
            if (context?.Invocation == null)
                return ERR;
            context.Invocation.PropagateCommand(CStr(command), CopyArgs(argc, argv, argl));
            return OK;
        }

        /// <summary>Propagate the command being executed exactly as the client sent it.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplicateVerbatim(nint ctx)
        {
            var context = Context(ctx);
            if (context?.Invocation == null || context.Command == null || context.Argc == 0)
                return ERR;

            var args = new byte[context.Argc - 1][];
            for (var i = 1; i < context.Argc; i++)
                args[i - 1] = context.Argv[i]->Span.ToArray();
            context.Invocation.PropagateCommand(context.Command.NameBytes, args);
            return OK;
        }

        #endregion

        #region Call replies

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void FreeCallReply(NativeReply* reply)
        {
            // Nested replies are freed with their root; a root tracked by a context (auto memory) is freed with it.
            if (reply != null && reply->IsRoot == NativeReplyParser.RootOwned)
                NativeMemory.Free(reply->Block);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CallReplyType(NativeReply* reply) => reply == null ? Vm.ReplyUnknown : reply->Type;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nuint CallReplyLength(NativeReply* reply)
        {
            if (reply == null)
                return 0;
            return reply->Type switch
            {
                Vm.ReplyString or Vm.ReplyError or Vm.ReplyVerbatimString or Vm.ReplyBigNumber => reply->StrLen,
                Vm.ReplyArray or Vm.ReplySet => reply->Count,
                Vm.ReplyMap or Vm.ReplyAttribute => reply->Count / 2,
                _ => 0,
            };
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeReply* CallReplyArrayElement(NativeReply* reply, nuint index)
            => reply == null || reply->Type != Vm.ReplyArray || index >= reply->Count ? null : reply->Elements[index];

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeReply* CallReplySetElement(NativeReply* reply, nuint index)
            => reply == null || reply->Type != Vm.ReplySet || index >= reply->Count ? null : reply->Elements[index];

        static int PairElement(NativeReply* reply, int type, nuint index, NativeReply** key, NativeReply** value)
        {
            if (reply == null || reply->Type != type || index >= reply->Count / 2)
                return ERR;
            if (key != null)
                *key = reply->Elements[index * 2];
            if (value != null)
                *value = reply->Elements[index * 2 + 1];
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CallReplyMapElement(NativeReply* reply, nuint index, NativeReply** key, NativeReply** value)
            => PairElement(reply, Vm.ReplyMap, index, key, value);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CallReplyAttributeElement(NativeReply* reply, nuint index, NativeReply** key, NativeReply** value)
            => PairElement(reply, Vm.ReplyAttribute, index, key, value);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeReply* CallReplyAttribute(NativeReply* reply) => reply == null ? null : reply->Attribute;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long CallReplyInteger(NativeReply* reply)
            => reply == null || reply->Type != Vm.ReplyInteger ? long.MinValue : reply->Integer;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static double CallReplyDouble(NativeReply* reply)
            => reply == null || reply->Type != Vm.ReplyDouble ? double.MinValue : reply->Double;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CallReplyBool(NativeReply* reply)
            => reply != null && reply->Type == Vm.ReplyBool && reply->Integer != 0 ? 1 : 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* CallReplyStringPtr(NativeReply* reply, nuint* len)
        {
            if (reply == null || reply->Type is not (Vm.ReplyString or Vm.ReplyError))
                return null;
            if (len != null)
                *len = reply->StrLen;
            return reply->Str;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* CallReplyBigNumber(NativeReply* reply, nuint* len)
        {
            if (reply == null || reply->Type != Vm.ReplyBigNumber)
                return null;
            if (len != null)
                *len = reply->StrLen;
            return reply->Str;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* CallReplyVerbatim(NativeReply* reply, nuint* len, byte** format)
        {
            if (reply == null || reply->Type != Vm.ReplyVerbatimString)
                return null;
            if (len != null)
                *len = reply->StrLen;

            // The three-character format precedes the text: "txt:..."
            if (format != null)
                *format = reply->Str - 4;
            return reply->Str;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* CallReplyProto(NativeReply* reply, nuint* len)
        {
            if (reply == null)
                return null;
            if (len != null)
                *len = reply->ProtoLen;
            return reply->Proto;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* CreateStringFromCallReply(NativeReply* reply)
        {
            if (reply == null)
                return null;
            switch (reply->Type)
            {
                case Vm.ReplyString:
                case Vm.ReplyError:
                    return NativeString.Create(reply->Str, reply->StrLen);
                case Vm.ReplyInteger:
                    Span<byte> buffer = stackalloc byte[24];
                    _ = Utf8Formatter.TryFormat(reply->Integer, buffer, out var written);
                    return NativeString.Create(buffer[..written]);
                default:
                    return null;
            }
        }

        #endregion
    }

    /// <summary>
    /// Parses a RESP2/RESP3 reply into a <see cref="NativeReply"/> tree held in one native block:
    /// the nodes, then the element pointer arrays, then a copy of the protocol bytes.
    /// </summary>
    internal static unsafe class NativeReplyParser
    {
        /// <summary>A root the module must free with FreeCallReply.</summary>
        public const int RootOwned = 1;

        /// <summary>A root tracked by a context with auto memory: freed when the context ends.</summary>
        public const int RootTracked = 2;

        public static NativeReply* Parse(ReadOnlySpan<byte> resp)
        {
            if (resp.Length == 0)
                return null;

            fixed (byte* source = resp)
            {
                var nodes = 0;
                var pointers = 0;
                var position = 0;
                if (!Measure(source, resp.Length, ref position, ref nodes, ref pointers))
                    return null;

                var nodeBytes = nodes * sizeof(NativeReply);
                var pointerBytes = pointers * sizeof(nint);
                var block = (byte*)NativeMemory.AllocZeroed((nuint)(nodeBytes + pointerBytes + resp.Length + 1));
                var nodeCursor = (NativeReply*)block;
                var pointerCursor = (NativeReply**)(block + nodeBytes);
                var proto = block + nodeBytes + pointerBytes;
                resp.CopyTo(new Span<byte>(proto, resp.Length));

                position = 0;
                var root = Fill(proto, resp.Length, ref position, ref nodeCursor, ref pointerCursor);
                root->IsRoot = RootOwned;
                root->Block = block;
                return root;
            }
        }

        static int LineEnd(byte* data, int length, int position)
        {
            for (var i = position; i + 1 < length; i++)
            {
                if (data[i] == (byte)'\r' && data[i + 1] == (byte)'\n')
                    return i;
            }
            return -1;
        }

        static bool ReadLength(byte* data, int length, ref int position, out long value)
        {
            value = 0;
            var end = LineEnd(data, length, position);
            if (end < 0 || !Utf8Parser.TryParse(new ReadOnlySpan<byte>(data + position, end - position), out value, out var consumed) || consumed != end - position)
                return false;
            position = end + 2;
            return true;
        }

        static bool Measure(byte* data, int length, ref int position, ref int nodes, ref int pointers)
        {
            if (position >= length)
                return false;

            var sigil = data[position++];
            nodes++;
            switch (sigil)
            {
                case (byte)'+':
                case (byte)'-':
                case (byte)':':
                case (byte)'_':
                case (byte)'#':
                case (byte)',':
                case (byte)'(':
                    {
                        var end = LineEnd(data, length, position);
                        if (end < 0)
                            return false;
                        position = end + 2;
                        return true;
                    }
                case (byte)'$':
                case (byte)'=':
                    {
                        if (!ReadLength(data, length, ref position, out var size))
                            return false;
                        if (size < 0)
                            return true;
                        if (position + size + 2 > length)
                            return false;
                        position += (int)size + 2;
                        return true;
                    }
                case (byte)'*':
                case (byte)'~':
                case (byte)'>':
                case (byte)'%':
                case (byte)'|':
                    {
                        if (!ReadLength(data, length, ref position, out var count))
                            return false;
                        if (count < 0)
                            return true;
                        var children = sigil is (byte)'%' or (byte)'|' ? count * 2 : count;
                        pointers += (int)children;
                        for (var i = 0; i < children; i++)
                        {
                            if (!Measure(data, length, ref position, ref nodes, ref pointers))
                                return false;
                        }

                        // An attribute is followed by the reply it annotates
                        if (sigil == (byte)'|')
                            return Measure(data, length, ref position, ref nodes, ref pointers);
                        return true;
                    }
                default:
                    return false;
            }
        }

        static NativeReply* Fill(byte* data, int length, ref int position, ref NativeReply* nodeCursor, ref NativeReply** pointerCursor)
        {
            var node = nodeCursor++;
            var start = position;
            var sigil = data[position++];

            switch (sigil)
            {
                case (byte)'+':
                case (byte)'-':
                case (byte)'(':
                    {
                        var end = LineEnd(data, length, position);
                        node->Type = sigil == (byte)'+' ? Vm.ReplyString : sigil == (byte)'-' ? Vm.ReplyError : Vm.ReplyBigNumber;
                        node->Str = data + position;
                        node->StrLen = (nuint)(end - position);
                        position = end + 2;
                        break;
                    }
                case (byte)':':
                    {
                        _ = ReadLength(data, length, ref position, out var value);
                        node->Type = Vm.ReplyInteger;
                        node->Integer = value;
                        break;
                    }
                case (byte)'_':
                    {
                        node->Type = Vm.ReplyNull;
                        position = LineEnd(data, length, position) + 2;
                        break;
                    }
                case (byte)'#':
                    {
                        node->Type = Vm.ReplyBool;
                        node->Integer = data[position] == (byte)'t' ? 1 : 0;
                        position = LineEnd(data, length, position) + 2;
                        break;
                    }
                case (byte)',':
                    {
                        var end = LineEnd(data, length, position);
                        var text = new ReadOnlySpan<byte>(data + position, end - position);
                        node->Type = Vm.ReplyDouble;
                        node->Double = text.SequenceEqual("inf"u8) ? double.PositiveInfinity
                            : text.SequenceEqual("-inf"u8) ? double.NegativeInfinity
                            : double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsed) ? parsed : double.NaN;
                        position = end + 2;
                        break;
                    }
                case (byte)'$':
                case (byte)'=':
                    {
                        _ = ReadLength(data, length, ref position, out var size);
                        if (size < 0)
                        {
                            node->Type = Vm.ReplyNull;
                            break;
                        }

                        if (sigil == (byte)'=')
                        {
                            // "txt:" precedes the text
                            node->Type = Vm.ReplyVerbatimString;
                            node->Str = data + position + 4;
                            node->StrLen = (nuint)Math.Max(0, size - 4);
                        }
                        else
                        {
                            node->Type = Vm.ReplyString;
                            node->Str = data + position;
                            node->StrLen = (nuint)size;
                        }
                        position += (int)size + 2;
                        break;
                    }
                default:
                    {
                        _ = ReadLength(data, length, ref position, out var count);
                        if (count < 0)
                        {
                            node->Type = Vm.ReplyNull;
                            break;
                        }

                        var children = sigil is (byte)'%' or (byte)'|' ? count * 2 : count;
                        node->Type = sigil switch
                        {
                            (byte)'%' => Vm.ReplyMap,
                            (byte)'~' => Vm.ReplySet,
                            (byte)'|' => Vm.ReplyAttribute,
                            _ => Vm.ReplyArray,
                        };
                        node->Count = (nuint)children;
                        node->Elements = pointerCursor;
                        pointerCursor += children;
                        for (var i = 0; i < children; i++)
                            node->Elements[i] = Fill(data, length, ref position, ref nodeCursor, ref pointerCursor);

                        if (sigil == (byte)'|')
                        {
                            // The annotated reply follows; it is the reply proper and carries the attribute
                            node->Proto = data + start;
                            node->ProtoLen = (nuint)(position - start);
                            var annotated = Fill(data, length, ref position, ref nodeCursor, ref pointerCursor);
                            annotated->Attribute = node;
                            return annotated;
                        }
                        break;
                    }
            }

            node->Proto = data + start;
            node->ProtoLen = (nuint)(position - start);
            return node;
        }
    }
}