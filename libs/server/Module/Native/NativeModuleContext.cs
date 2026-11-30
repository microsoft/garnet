// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Tsavorite.core;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// The managed side of a <c>ValkeyModuleCtx</c>: one execution of module code (a command, OnLoad, a timer), with
    /// its reply, its argument vector and the resources it owns until it ends.
    /// </summary>
    internal sealed unsafe class NativeModuleContext
    {
        public readonly NativeModule Module;
        public readonly NativeCtx* Native;
        GCHandle handle;

        DynamicInvocation invocation;

        /// <summary>
        /// The dynamic procedure invocation this context runs in; null where there is none (a thread-safe context that
        /// is not locked). A thread-safe context used on the module's own thread while the module's code runs there
        /// (a detached context kept as a general-purpose one) uses the invocation of that code.
        /// </summary>
        public DynamicInvocation Invocation
        {
            get => invocation ?? (IsThreadSafe && Module.IsActiveThread ? Module.ActiveInvocation : null);
            set => invocation = value;
        }

        public NativeModuleCommand Command;
        public byte RespVersion = 2;
        public bool AutoMemory;
        public bool IsLoadContext;

        /// <summary>Created by GetThreadSafeContext / GetDetachedThreadSafeContext: owned by the module, not pooled.</summary>
        public bool IsThreadSafe;

        /// <summary>The blocked client this context serves: in its reply/timeout callback, or a thread-safe context of it.</summary>
        public NativeBlockedClient BlockedClient;

        /// <summary>The blocked client the command running in this context created with BlockClient.</summary>
        public NativeBlockedClient Blocked;

        public bool IsBlockedReply;
        public bool IsBlockedTimeout;
        public byte[] ReadyKey;

        /// <summary>The user the context's commands run as, when the module set one (SetContextUser).</summary>
        public Garnet.server.ACL.UserHandle ContextUser;

        /// <summary>The module is running its filter / notification callback for this client.</summary>
        public long ClientIdOverride = -1;

        /// <summary>The client an authentication callback running in this context decides about.</summary>
        public RespServerSession AuthSession;
        public bool AuthSucceeded;

        /// <summary>Set by BlockClientOnAuth: the authentication attempt this callback runs for is answered later.</summary>
        public NativeBlockedClient AuthBlock;

        // Thread-safe context locking (ThreadSafeContextLock)
        public int LockDepth;
        public bool ManualLocked;
        public RespServerSession ManualSession;
        public DynamicOwner PreviousOwner;
        public NativeModule.ActiveState PreviousActive;

        // Jobs queued with AddPostNotificationJob, run when the frame's code has returned
        List<(nint Callback, nint PrivData, nint Free)> postJobs;

        /// <summary>The context of the frame that a job queued through this context belongs to.</summary>
        public NativeModuleContext JobTarget
            => invocation == null && IsThreadSafe && Module.ActiveContext != null && Module.IsActiveThread ? Module.ActiveContext : this;

        public void AddPostNotificationJob(nint callback, nint privdata, nint free)
            => (postJobs ??= []).Add((callback, privdata, free));

        /// <summary>Run the jobs queued while the frame's code ran (they may queue more).</summary>
        public void RunPostNotificationJobs()
        {
            if (postJobs == null)
                return;

            for (var i = 0; i < postJobs.Count && i < 10_000; i++)
            {
                var (callback, privdata, free) = postJobs[i];
                try
                {
                    ((delegate* unmanaged[Cdecl]<nint, nint, void>)callback)(Pointer, privdata);
                }
                finally
                {
                    if (free != 0)
                        ((delegate* unmanaged[Cdecl]<nint, void>)free)(privdata);
                }
            }
            postJobs.Clear();
        }

        /// <summary>
        /// The first failure a host call met that the module cannot be told about faithfully (a key that could not be
        /// locked within the wait timeout, a cluster slot failure, an abandoned attempt). The API call reports an
        /// error to the module; when the command function returns, the failure replaces the command's reply.
        /// </summary>
        public Exception Failure;

        // Objects that must stay alive until the frame ends (values read from disk, whose native pointer the module holds)
        readonly List<object> keepAlive = [];

        public void KeepAlive(object value) => keepAlive.Add(value);

        public void Fail(Exception exception) => Failure ??= exception;

        // Reply (RESP) under construction
        byte[] reply = new byte[512];
        int replyLength;
        readonly List<(int Offset, byte Kind)> postponed = [];

        // Argument vector of the command being executed
        public NativeString** Argv;
        public int Argc;
        int argvCapacity;

        // Resources released when the context ends
        readonly List<nint> autoStrings = [];
        readonly List<nint> ownedStrings = [];
        readonly List<nint> autoReplies = [];
        readonly List<NativeModuleKey> openKeys = [];
        readonly List<nint> poolAllocations = [];
        readonly List<(NativeModuleValue Value, byte[] Key)> writeHeld = [];

        public NativeModuleContext(NativeModule module)
        {
            Module = module;
            handle = GCHandle.Alloc(this);
            Native = (NativeCtx*)NativeMemory.Alloc((nuint)sizeof(NativeCtx));
            Native->GetApi = NativeModuleHost.GetApiPointer;
            Native->Handle = GCHandle.ToIntPtr(handle);
        }

        public nint Pointer => (nint)Native;

        public static NativeModuleContext FromPointer(nint ctx)
        {
            if (ctx == 0)
                return null;
            var handle = ((NativeCtx*)ctx)->Handle;
            return handle == 0 ? null : GCHandle.FromIntPtr(handle).Target as NativeModuleContext;
        }

        #region Execution lock

        /// <summary>
        /// Give up the module's execution lock for the duration of a host call that enters the store (and may wait
        /// there), so that a thread serializing one of the module's values is never stuck behind this one.
        /// </summary>
        public StoreScope EnterStore() => new(Module.ExecutionLock);

        public readonly struct StoreScope : IDisposable
        {
            readonly object executionLock;

            public StoreScope(object executionLock)
            {
                if (Monitor.IsEntered(executionLock))
                {
                    this.executionLock = executionLock;
                    Monitor.Exit(executionLock);
                }
            }

            public void Dispose()
            {
                if (executionLock != null)
                    Monitor.Enter(executionLock);
            }
        }

        #endregion

        #region Arguments

        public void SetArguments(ReadOnlySpan<byte> commandName, ref SessionParseState args)
        {
            var count = args.Count + 1;
            if (count > argvCapacity)
            {
                if (Argv != null)
                    NativeMemory.Free(Argv);
                argvCapacity = Math.Max(count, 8);
                Argv = (NativeString**)NativeMemory.Alloc((nuint)(argvCapacity * sizeof(nint)));
            }

            Argv[0] = NativeString.Create(commandName);
            for (var i = 0; i < args.Count; i++)
                Argv[i + 1] = NativeString.Create(args.GetArgSliceByRef(i).ReadOnlySpan);
            Argc = count;
        }

        public void SetArguments(byte[][] args)
        {
            var count = args.Length;
            if (count > argvCapacity)
            {
                if (Argv != null)
                    NativeMemory.Free(Argv);
                argvCapacity = Math.Max(count, 8);
                Argv = (NativeString**)NativeMemory.Alloc((nuint)(argvCapacity * sizeof(nint)));
            }

            for (var i = 0; i < count; i++)
                Argv[i] = NativeString.Create(args[i]);
            Argc = count;
        }

        public void SetArguments(string[] args)
        {
            var count = args.Length;
            if (count > argvCapacity)
            {
                if (Argv != null)
                    NativeMemory.Free(Argv);
                argvCapacity = Math.Max(count, 8);
                Argv = (NativeString**)NativeMemory.Alloc((nuint)(argvCapacity * sizeof(nint)));
            }

            for (var i = 0; i < count; i++)
                Argv[i] = NativeString.Create(Encoding.UTF8.GetBytes(args[i]));
            Argc = count;
        }

        #endregion

        #region Owned resources

        public NativeString* CreateString(ReadOnlySpan<byte> data)
        {
            var s = NativeString.Create(data);
            if (AutoMemory)
                autoStrings.Add((nint)s);
            return s;
        }

        /// <summary>A string the context releases when it ends, whether or not auto memory is on.</summary>
        public NativeString* CreateOwnedString(ReadOnlySpan<byte> data)
        {
            var s = NativeString.Create(data);
            ownedStrings.Add((nint)s);
            return s;
        }

        /// <summary>Close the keys the module left open (their locks end with the invocation).</summary>
        public void CloseOpenKeys()
        {
            for (var i = openKeys.Count - 1; i >= 0; i--)
                openKeys[i].Close(fromContext: true);
            openKeys.Clear();
        }

        /// <summary>Whether the context would release this string when it ends.</summary>
        public bool OwnsString(NativeString* s) => AutoMemory && autoStrings.Contains((nint)s);

        /// <summary>The module freed or retained a string itself: it is no longer released when the context ends.</summary>
        public void ForgetString(NativeString* s)
        {
            if (!AutoMemory)
                return;
            for (var i = autoStrings.Count - 1; i >= 0; i--)
            {
                if (autoStrings[i] == (nint)s)
                {
                    autoStrings.RemoveAt(i);
                    return;
                }
            }
        }

        public void TrackReply(NativeReply* reply)
        {
            if (AutoMemory)
                autoReplies.Add((nint)reply);
        }

        public void ForgetReply(NativeReply* reply)
        {
            if (!AutoMemory)
                return;
            for (var i = autoReplies.Count - 1; i >= 0; i--)
            {
                if (autoReplies[i] == (nint)reply)
                {
                    autoReplies.RemoveAt(i);
                    return;
                }
            }
        }

        public void TrackKey(NativeModuleKey key) => openKeys.Add(key);

        public void ForgetKey(NativeModuleKey key) => openKeys.Remove(key);

        public nint PoolAlloc(nuint bytes)
        {
            var p = (nint)NativeMemory.Alloc(bytes == 0 ? 1 : bytes);
            poolAllocations.Add(p);
            return p;
        }

        /// <summary>
        /// Record that this frame holds a module value for writing. Until the frame ends, a thread that wants to
        /// serialize the value waits.
        /// </summary>
        public void HoldForWrite(NativeModuleValue value, ReadOnlySpan<byte> key)
        {
            if (value.WriteHolder == Environment.CurrentManagedThreadId)
                return;
            value.WriteHolder = Environment.CurrentManagedThreadId;
            writeHeld.Add((value, key.ToArray()));
        }

        /// <summary>
        /// The frame's native code has returned: the values it held for writing are consistent again. Stop holding
        /// them (waking any thread that waits to serialize one) and return them with their keys.
        /// </summary>
        public (NativeModuleValue Value, byte[] Key)[] ReleaseWriteHeld()
        {
            if (writeHeld.Count == 0)
                return [];
            var held = writeHeld.ToArray();
            foreach (var (value, _) in held)
                value.WriteHolder = 0;
            writeHeld.Clear();
            if (Monitor.IsEntered(Module.ExecutionLock))
                Monitor.PulseAll(Module.ExecutionLock);
            return held;
        }

        /// <summary>Release everything the context owns and make it reusable.</summary>
        public void Reset()
        {
            // Keys the module left open are closed for it
            for (var i = openKeys.Count - 1; i >= 0; i--)
                openKeys[i].Close(fromContext: true);
            openKeys.Clear();

            foreach (var s in autoStrings)
                NativeString.Release((NativeString*)s);
            autoStrings.Clear();

            foreach (var s in ownedStrings)
                NativeString.Release((NativeString*)s);
            ownedStrings.Clear();

            foreach (var r in autoReplies)
                NativeMemory.Free(((NativeReply*)r)->Block);
            autoReplies.Clear();

            foreach (var p in poolAllocations)
                NativeMemory.Free((void*)p);
            poolAllocations.Clear();

            for (var i = 0; i < Argc; i++)
                NativeString.Release(Argv[i]);
            Argc = 0;

            replyLength = 0;
            postponed.Clear();
            Invocation = null;
            Command = null;
            AutoMemory = false;
            IsLoadContext = false;
            Failure = null;
            keepAlive.Clear();
            RespVersion = 2;
            BlockedClient = null;
            Blocked = null;
            IsBlockedReply = false;
            IsBlockedTimeout = false;
            ReadyKey = null;
            ContextUser = null;
            ClientIdOverride = -1;
            AuthSession = null;
            AuthSucceeded = false;
            AuthBlock = null;
            postJobs?.Clear();
        }

        /// <summary>Free a context that is not pooled (a thread-safe context).</summary>
        public void Dispose()
        {
            Reset();
            if (Argv != null)
            {
                NativeMemory.Free(Argv);
                Argv = null;
            }
            try { ManualSession?.Dispose(); } catch { }
            ManualSession = null;

            Native->Handle = 0;
            NativeMemory.Free(Native);
            if (handle.IsAllocated)
                handle.Free();
        }

        #endregion

        #region Reply

        public bool HasReply => replyLength > 0;

        public ReadOnlySpan<byte> Reply => reply.AsSpan(0, replyLength);

        public void ClearReply()
        {
            replyLength = 0;
            postponed.Clear();
        }

        Span<byte> Reserve(int count)
        {
            if (replyLength + count > reply.Length)
                Array.Resize(ref reply, Math.Max(reply.Length * 2, replyLength + count));
            var span = reply.AsSpan(replyLength, count);
            replyLength += count;
            return span;
        }

        public void WriteRaw(ReadOnlySpan<byte> bytes) => bytes.CopyTo(Reserve(bytes.Length));

        void WriteHeader(byte sigil, long value)
        {
            Span<byte> buffer = stackalloc byte[24];
            buffer[0] = sigil;
            _ = Utf8Formatter.TryFormat(value, buffer[1..], out var written);
            buffer[1 + written] = (byte)'\r';
            buffer[2 + written] = (byte)'\n';
            WriteRaw(buffer[..(3 + written)]);
        }

        public void WriteLongLong(long value) => WriteHeader((byte)':', value);

        void WriteLine(byte sigil, ReadOnlySpan<byte> text)
        {
            var span = Reserve(text.Length + 3);
            span[0] = sigil;
            for (var i = 0; i < text.Length; i++)
            {
                var b = text[i];
                span[1 + i] = b is (byte)'\r' or (byte)'\n' ? (byte)' ' : b;
            }
            span[^2] = (byte)'\r';
            span[^1] = (byte)'\n';
        }

        public void WriteError(ReadOnlySpan<byte> message) => WriteLine((byte)'-', message);

        public void WriteSimpleString(ReadOnlySpan<byte> message) => WriteLine((byte)'+', message);

        public void WriteBulk(ReadOnlySpan<byte> data)
        {
            WriteHeader((byte)'$', data.Length);
            var span = Reserve(data.Length + 2);
            data.CopyTo(span);
            span[^2] = (byte)'\r';
            span[^1] = (byte)'\n';
        }

        public void WriteNull() => WriteRaw(RespVersion >= 3 ? "_\r\n"u8 : "$-1\r\n"u8);

        public void WriteNullArray() => WriteRaw(RespVersion >= 3 ? "_\r\n"u8 : "*-1\r\n"u8);

        public void WriteBool(bool value)
        {
            if (RespVersion >= 3)
                WriteRaw(value ? "#t\r\n"u8 : "#f\r\n"u8);
            else
                WriteLongLong(value ? 1 : 0);
        }

        public static int FormatDouble(double value, Span<byte> destination)
        {
            if (double.IsNaN(value))
                return Encoding.ASCII.GetBytes("nan", destination);
            if (double.IsPositiveInfinity(value))
                return Encoding.ASCII.GetBytes("inf", destination);
            if (double.IsNegativeInfinity(value))
                return Encoding.ASCII.GetBytes("-inf", destination);

            // Integral values print without an exponent or fraction, as Valkey does; others round-trip.
            if (value == Math.Floor(value) && Math.Abs(value) < 1e17)
            {
                _ = Utf8Formatter.TryFormat((long)value, destination, out var written);
                return written;
            }

            return Encoding.ASCII.GetBytes(value.ToString("G17", CultureInfo.InvariantCulture), destination);
        }

        public void WriteDouble(double value)
        {
            Span<byte> buffer = stackalloc byte[40];
            var length = FormatDouble(value, buffer);
            if (RespVersion >= 3)
                WriteLine((byte)',', buffer[..length]);
            else
                WriteBulk(buffer[..length]);
        }

        public void WriteBigNumber(ReadOnlySpan<byte> digits)
        {
            if (RespVersion >= 3)
                WriteLine((byte)'(', digits);
            else
                WriteBulk(digits);
        }

        public void WriteVerbatim(ReadOnlySpan<byte> data, ReadOnlySpan<byte> extension)
        {
            if (RespVersion < 3)
            {
                WriteBulk(data);
                return;
            }

            WriteHeader((byte)'=', data.Length + 4);
            var span = Reserve(data.Length + 6);
            span[0] = extension.Length > 0 ? extension[0] : (byte)'t';
            span[1] = extension.Length > 1 ? extension[1] : (byte)'x';
            span[2] = extension.Length > 2 ? extension[2] : (byte)'t';
            span[3] = (byte)':';
            data.CopyTo(span[4..]);
            span[^2] = (byte)'\r';
            span[^1] = (byte)'\n';
        }

        /// <summary>
        /// Start an aggregate reply ('*' array, '%' map, '~' set, '|' attribute). With a postponed length a
        /// placeholder is recorded and the header is inserted by <see cref="SetPostponedLength"/>.
        /// Returns false if the aggregate cannot be expressed in the client's protocol.
        /// </summary>
        public bool WriteAggregate(byte kind, long length)
        {
            if (kind == (byte)'|' && RespVersion < 3)
                return false;

            if (length == Vm.PostponedLen)
            {
                postponed.Add((replyLength, kind));
                return true;
            }

            WriteAggregateHeader(kind, length);
            return true;
        }

        void WriteAggregateHeader(byte kind, long length)
        {
            if (RespVersion >= 3)
            {
                WriteHeader(kind, length);
                return;
            }

            // RESP2: a map is a flat array of key/value pairs and a set is an array
            WriteHeader((byte)'*', kind == (byte)'%' ? length * 2 : length);
        }

        /// <summary>Set the length of the most recent postponed aggregate.</summary>
        public void SetPostponedLength(long length)
        {
            if (postponed.Count == 0)
                return;

            var (offset, kind) = postponed[^1];
            postponed.RemoveAt(postponed.Count - 1);

            // Build the header at the end, then rotate it into place
            var end = replyLength;
            WriteAggregateHeader(kind, length);
            var headerLength = replyLength - end;
            Span<byte> header = stackalloc byte[headerLength];
            reply.AsSpan(end, headerLength).CopyTo(header);
            reply.AsSpan(offset, end - offset).CopyTo(reply.AsSpan(offset + headerLength));
            header.CopyTo(reply.AsSpan(offset));
        }

        #endregion
    }

    /// <summary>
    /// A <c>ValkeyModuleKey</c>: a key a module frame opened. The key's lock is taken when it is opened (shared for
    /// read, exclusive for write) and, as for every lock of an invocation, held to the end of the invocation.
    /// </summary>
    internal sealed unsafe class NativeModuleKey
    {
        public readonly NativeModuleContext Context;
        public readonly NativeString* Name;
        public readonly int Mode;
        public bool Closed;

        // Cached lookup of the value's type
        public bool TypeResolved;
        public int KeyType;
        public NativeModuleValueObject ModuleObject;

        // Direct memory access to a string value: a private copy, written back when the key is closed
        public byte* DmaBuffer;
        public int DmaLength;
        public bool DmaWritable;

        // Sorted set range iterator
        public List<(byte[] Member, double Score)> ZsetRange;
        public int ZsetIndex;

        GCHandle handle;

        public NativeModuleKey(NativeModuleContext context, NativeString* name, int mode)
        {
            Context = context;
            Name = name;
            Mode = mode;
            NativeString.Retain(name);
            handle = GCHandle.Alloc(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public bool Writable => (Mode & Vm.Write) != 0;

        public PinnedSpanByte Slice => PinnedSpanByte.FromPinnedPointer(Name->Ptr, (int)Name->Len);

        public static NativeModuleKey FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleKey;

        public void InvalidateType()
        {
            TypeResolved = false;
            ModuleObject = null;
        }

        public void Close(bool fromContext)
        {
            if (Closed)
                return;
            Closed = true;

            if (DmaBuffer != null)
            {
                if (DmaWritable)
                    NativeModuleApi.FlushDma(this);
                NativeMemory.Free(DmaBuffer);
                DmaBuffer = null;
            }

            ZsetRange = null;
            NativeString.Release(Name);
            if (!fromContext)
                Context.ForgetKey(this);
            handle.Free();
        }
    }
}