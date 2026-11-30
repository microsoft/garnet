// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// A client blocked by a module command (<c>ValkeyModule_BlockClient</c>): the command function has returned without
    /// a final reply, and the client's session waits here until the module unblocks it from any thread, the timeout
    /// passes, or the server stops. The reply and timeout callbacks then run as a new invocation on the module's
    /// owner thread, on the client's own session.
    /// </summary>
    internal sealed unsafe class NativeBlockedClient : IDynamicBlockedClient
    {
        public readonly NativeModule Module;
        public readonly NativeModuleCommand Command;
        public readonly nint ReplyCallback;
        public readonly nint TimeoutCallback;
        public readonly nint FreePrivData;
        public readonly long TimeoutMs;
        public readonly byte[][] Arguments;
        public readonly byte RespVersion;
        public readonly ulong ClientId;

        /// <summary>The session of the blocked client; null for a handle created where blocking is not possible.</summary>
        public readonly RespServerSession Session;

        public nint DisconnectCallback;
        public nint PrivData;
        public nint UserData;

        /// <summary>
        /// Blocked during authentication (BlockClientOnAuth): the callback that finishes the attempt once the module
        /// has unblocked the client.
        /// </summary>
        public nint AuthReplyCallback;

        /// <summary>Blocked on keys: served when a key is signaled ready and the reply callback accepts it.</summary>
        public byte[][] Keys;
        public byte[] ReadyKey;
        public bool UnblockOnDelete;

        readonly ManualResetEventSlim signal = new(false);
        readonly object sync = new();
        GCHandle handle;
        byte[] threadReply = [];
        int threadReplyLength;

        // State, under sync
        bool unblocked;       // UnblockClient was called
        bool aborted;         // AbortBlock was called
        bool finished;        // the session is done with the client (replied, timed out, or gone)
        bool forcedTimeout;   // CLIENT UNBLOCK
        bool forcedError;
        bool released;        // the handle is freed

        public NativeBlockedClient(NativeModule module, NativeModuleCommand command, RespServerSession session, nint replyCallback, nint timeoutCallback,
            nint freePrivData, long timeoutMs, byte[][] arguments, byte respVersion, ulong clientId)
        {
            Module = module;
            Command = command;
            Session = session;
            ReplyCallback = replyCallback;
            TimeoutCallback = timeoutCallback;
            FreePrivData = freePrivData;
            TimeoutMs = timeoutMs;
            Arguments = arguments;
            RespVersion = respVersion;
            ClientId = clientId;
            handle = GCHandle.Alloc(this);
            lock (module.BlockedClients)
                _ = module.BlockedClients.Add(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeBlockedClient FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeBlockedClient;

        public bool IsAborted
        {
            get
            {
                lock (sync)
                    return aborted;
            }
        }

        /// <summary>Replies written through a thread-safe context of this client are kept until it is unblocked.</summary>
        public void AppendThreadReply(ReadOnlySpan<byte> reply)
        {
            if (reply.Length == 0)
                return;
            lock (sync)
            {
                if (threadReplyLength + reply.Length > threadReply.Length)
                    Array.Resize(ref threadReply, Math.Max(threadReply.Length * 2, threadReplyLength + reply.Length));
                reply.CopyTo(threadReply.AsSpan(threadReplyLength));
                threadReplyLength += reply.Length;
            }
        }

        byte[] TakeThreadReply()
        {
            lock (sync)
            {
                var result = threadReply.AsSpan(0, threadReplyLength).ToArray();
                threadReplyLength = 0;
                return result;
            }
        }

        /// <summary>UnblockClient: from any thread. Returns false if the handle is no longer valid.</summary>
        public bool Unblock(nint privdata)
        {
            bool runFreeOnly;
            lock (sync)
            {
                if (released || unblocked)
                    return false;
                unblocked = true;
                PrivData = privdata;

                // The client is gone (it timed out, was aborted, or could never block): only the private data is left to free.
                runFreeOnly = finished || Session == null;
            }

            if (runFreeOnly)
            {
                FreePrivateDataAndRelease();
                return true;
            }

            signal.Set();
            return true;
        }

        /// <summary>AbortBlock: the client is unblocked without any callback.</summary>
        public bool Abort()
        {
            lock (sync)
            {
                if (released || unblocked || aborted)
                    return false;
                aborted = true;
                unblocked = true;
                if (finished || Session == null)
                {
                    ReleaseLocked();
                    return true;
                }
            }
            signal.Set();
            return true;
        }

        /// <summary>CLIENT UNBLOCK: the timeout callback runs (or an error is sent). False if the client cannot be unblocked that way.</summary>
        public bool ForceTimeout(bool error)
        {
            lock (sync)
            {
                if (released || unblocked || finished || Session == null || (TimeoutCallback == 0 && !error))
                    return false;
                forcedTimeout = true;
                forcedError = error;
            }
            signal.Set();
            return true;
        }

        /// <summary>A key this client waits for was signaled ready.</summary>
        public void SignalReady(byte[] key)
        {
            lock (sync)
            {
                if (released || unblocked || finished)
                    return;
                ReadyKey = key;
            }
            signal.Set();
        }

        /// <summary>The server is stopping: wake the session, which then leaves without a reply.</summary>
        public void Shutdown()
        {
            lock (sync)
            {
                if (released)
                    return;
                aborted = true;
            }
            signal.Set();
        }

        void ReleaseLocked()
        {
            if (released)
                return;
            released = true;
            lock (Module.BlockedClients)
                _ = Module.BlockedClients.Remove(this);
            Module.Host.RemoveKeyWaiter(this);
            if (handle.IsAllocated)
                handle.Free();
        }

        /// <summary>Run free_privdata on the module's thread, then release the handle.</summary>
        void FreePrivateDataAndRelease()
        {
            var privdata = PrivData;
            if (FreePrivData != 0 && privdata != 0 && !Module.Unloaded)
            {
                _ = Module.Host.PostCallback(Module, "MODULE.UNBLOCK", context =>
                    ((delegate* unmanaged[Cdecl]<nint, nint, void>)FreePrivData)(context.Pointer, privdata));
            }
            lock (sync)
                ReleaseLocked();
        }

        /// <summary>
        /// Called by the session whose authentication a module blocked: wait until the module unblocks the client
        /// (true), or until the block ends another way: aborted, or the client, the module or the server going away
        /// (false).
        /// </summary>
        public bool WaitForAuthentication(RespServerSession session)
        {
            var host = Module.Host;
            while (true)
            {
                _ = signal.Wait(200);
                lock (sync)
                {
                    if (aborted)
                        return false;
                    if (unblocked)
                        return true;
                }

                if (host.IsDisposed || Module.Unloaded || session.IsDisposing)
                    return false;
            }
        }

        /// <summary>
        /// The session is done with an authentication block: the private data and the handle are freed now, or when
        /// the module unblocks a client that did not wait for it.
        /// </summary>
        public void FinishAuthentication()
        {
            bool freeNow;
            lock (sync)
            {
                if (finished)
                    return;
                finished = true;
                freeNow = unblocked;
            }

            if (freeNow)
                FreePrivateDataAndRelease();
        }

        /// <summary>
        /// Called by the blocked client's session after the command function returned: wait, run the callback the
        /// outcome calls for, and return the reply to send (after anything the command already replied).
        /// </summary>
        public byte[] Complete(RespServerSession session)
        {
            var host = Module.Host;
            var deadline = TimeoutMs > 0 ? Environment.TickCount64 + TimeoutMs : long.MaxValue;
            byte[] reply = null;

            while (true)
            {
                // Wait in slices so that a session that is being closed, or a stopping server, is noticed.
                var remaining = deadline == long.MaxValue ? 200 : Math.Min(200, Math.Max(0, deadline - Environment.TickCount64));
                var signaled = signal.Wait((int)remaining);

                bool isUnblocked, isAborted, isForced, isError;
                byte[] readyKey;
                lock (sync)
                {
                    isUnblocked = unblocked;
                    isAborted = aborted;
                    isForced = forcedTimeout;
                    isError = forcedError;
                    readyKey = ReadyKey;
                    ReadyKey = null;
                    if (signaled)
                        signal.Reset();
                }

                if (isAborted || host.IsDisposed || Module.Unloaded)
                {
                    // No callback: whatever was written through thread-safe contexts is the reply.
                    reply = TakeThreadReply();
                    break;
                }

                if (Keys != null && !isUnblocked && !isForced)
                {
                    if (readyKey != null && ReplyCallback != 0)
                    {
                        // Served only if the reply callback accepts the key
                        var served = false;
                        var output = RunCallback(session, ReplyCallback, readyKey, isReply: true, isTimeout: false, out var result);
                        served = result == Vm.OK;
                        if (served)
                        {
                            reply = output;
                            break;
                        }
                    }
                }
                else if (isUnblocked && Keys == null)
                {
                    reply = ReplyCallback != 0
                        ? RunCallback(session, ReplyCallback, null, isReply: true, isTimeout: false, out _)
                        : [];
                    reply = Concat(reply, TakeThreadReply());
                    break;
                }

                var timedOut = Environment.TickCount64 >= deadline;
                if (timedOut || isForced || (isUnblocked && Keys != null))
                {
                    lock (sync)
                    {
                        // An unblock that raced with the timeout wins for a plain blocked client
                        if (unblocked && Keys == null && !isForced)
                            continue;
                    }

                    if (isForced && isError)
                        reply = "-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n"u8.ToArray();
                    else if (TimeoutCallback != 0)
                        reply = RunCallback(session, TimeoutCallback, null, isReply: false, isTimeout: true, out _);
                    else
                        reply = RespVersion >= 3 ? "_\r\n"u8.ToArray() : "$-1\r\n"u8.ToArray();
                    break;
                }

                if (session.IsDisposing)
                {
                    // The client went away while it was blocked
                    RunDisconnect();
                    reply = [];
                    break;
                }
            }

            bool freeNow;
            lock (sync)
            {
                finished = true;

                // A client blocked on keys is released by the server when its wait ends; any other handle is the
                // module's to release with UnblockClient, which it may already have done.
                freeNow = unblocked || Keys != null;
                unblocked |= Keys != null;
            }
            host.RemoveKeyWaiter(this);

            if (freeNow)
                FreePrivateDataAndRelease();

            return reply ?? [];
        }

        static byte[] Concat(byte[] a, byte[] b)
        {
            if (b.Length == 0)
                return a;
            if (a.Length == 0)
                return b;
            var result = new byte[a.Length + b.Length];
            a.CopyTo(result, 0);
            b.CopyTo(result, a.Length);
            return result;
        }

        /// <summary>Run the reply or timeout callback as an invocation of the module on the client's session.</summary>
        byte[] RunCallback(RespServerSession session, nint callback, byte[] readyKey, bool isReply, bool isTimeout, out int result)
        {
            byte[] reply = [];
            var callbackResult = Vm.ERR;
            var failure = Module.Host.RunInInvocation(session, "MODULE.UNBLOCK", Module.Group, invocation =>
            {
                var context = Module.RentContext();
                try
                {
                    context.Command = Command;
                    context.RespVersion = RespVersion;
                    context.SetArguments(Arguments);
                    context.BlockedClient = this;
                    context.IsBlockedReply = isReply;
                    context.IsBlockedTimeout = isTimeout;
                    context.ReadyKey = readyKey;
                    Module.Host.RunBody(Module, invocation, context, c =>
                        callbackResult = ((delegate* unmanaged[Cdecl]<nint, NativeString**, int, int>)callback)(c.Pointer, c.Argv, c.Argc));
                    if (context.Failure != null)
                        throw context.Failure;
                    reply = context.Reply.ToArray();
                }
                finally
                {
                    Module.ReturnContext(context);
                }
            }, inline: true);

            result = callbackResult;
            if (failure != null)
                reply = Encoding.ASCII.GetBytes($"-ERR {failure}\r\n");
            return reply;
        }

        void RunDisconnect()
        {
            var callback = DisconnectCallback;
            if (callback == 0 || Module.Unloaded)
                return;
            var pointer = Pointer;
            _ = Module.Host.PostCallback(Module, "MODULE.DISCONNECT", context =>
                ((delegate* unmanaged[Cdecl]<nint, nint, void>)callback)(context.Pointer, pointer));
        }
    }

    /// <summary>
    /// Module API: blocking clients and thread-safe contexts.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        #region Blocking clients

        static nint BlockClientCore(nint ctx, nint replyCallback, nint timeoutCallback, nint freePrivdata, long timeoutMs, NativeString** keys, int numKeys, nint privdata, int flags)
        {
            var context = Context(ctx);
            var invocation = context?.Invocation;
            if (context == null || invocation == null || context.Command == null || context.IsThreadSafe || context.BlockedClient != null)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return 0;
            }
            if (context.Blocked != null)
            {
                NativeModuleHost.SetErrno(Vm.ENOTSUP);
                return 0;
            }

            var session = invocation.Session;

            // A command reached through another procedure's Call, or re-run from the log, has no client to block;
            // nor does a server that is shutting down block anyone.
            if (invocation.Depth > 1 || invocation.IsReplaying || context.Module.Host.IsDisposed)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return 0;
            }

            if (timeoutMs < 0 || timeoutMs > long.MaxValue / 2)
            {
                context.WriteError("ERR timeout is out of range"u8);
                timeoutMs = 0;
            }

            // Inside a script or a transaction the client cannot block: the handle is created already aborted and the
            // command replies with an error, as in Valkey.
            var inScript = !session.HasStableReceiveBuffer;
            var inTransaction = invocation.IsJoined;
            var arguments = new byte[context.Argc][];
            for (var i = 0; i < arguments.Length; i++)
                arguments[i] = context.Argv[i]->Span.ToArray();

            var blocked = new NativeBlockedClient(context.Module, context.Command, inScript || inTransaction ? null : session, replyCallback, timeoutCallback,
                freePrivdata, timeoutMs, arguments, context.RespVersion, (ulong)session.Id)
            {
                PrivData = privdata,
            };

            if (inScript || inTransaction)
            {
                context.WriteError(inScript ? "ERR Blocking module command called from Lua script"u8 : "ERR Blocking module command called from transaction"u8);
                return blocked.Pointer;
            }

            if (keys != null && numKeys > 0)
            {
                blocked.Keys = new byte[numKeys][];
                for (var i = 0; i < numKeys; i++)
                    blocked.Keys[i] = keys[i]->Span.ToArray();
                blocked.UnblockOnDelete = (flags & 1) != 0;
                context.Module.Host.AddKeyWaiter(blocked);
            }

            context.Blocked = blocked;
            return blocked.Pointer;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint BlockClient(nint ctx, nint replyCallback, nint timeoutCallback, nint freePrivdata, long timeoutMs)
            => BlockClientCore(ctx, replyCallback, timeoutCallback, freePrivdata, timeoutMs, null, 0, 0, 0);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint BlockClientOnKeys(nint ctx, nint replyCallback, nint timeoutCallback, nint freePrivdata, long timeoutMs, NativeString** keys, int numKeys, nint privdata)
            => BlockClientCore(ctx, replyCallback, timeoutCallback, freePrivdata, timeoutMs, keys, numKeys, privdata, 0);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint BlockClientOnKeysWithFlags(nint ctx, nint replyCallback, nint timeoutCallback, nint freePrivdata, long timeoutMs, NativeString** keys, int numKeys, nint privdata, int flags)
            => BlockClientCore(ctx, replyCallback, timeoutCallback, freePrivdata, timeoutMs, keys, numKeys, privdata, flags);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int UnblockClient(nint blockedClient, nint privdata)
        {
            var blocked = NativeBlockedClient.FromPointer(blockedClient);
            if (blocked == null)
                return ERR;

            // A client blocked on keys is unblocked through its timeout callback, which must exist
            if (blocked.Keys != null && blocked.TimeoutCallback == 0 && blocked.Session != null)
            {
                NativeModuleHost.SetErrno(Vm.ENOTSUP);
                return ERR;
            }
            return blocked.Unblock(privdata) ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int AbortBlock(nint blockedClient)
        {
            var blocked = NativeBlockedClient.FromPointer(blockedClient);
            return blocked != null && blocked.Abort() ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SetDisconnectCallback(nint blockedClient, nint callback)
        {
            var blocked = NativeBlockedClient.FromPointer(blockedClient);
            if (blocked != null)
                blocked.DisconnectCallback = callback;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int IsBlockedReplyRequest(nint ctx) => Context(ctx)?.IsBlockedReply == true ? 1 : 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int IsBlockedTimeoutRequest(nint ctx) => Context(ctx)?.IsBlockedTimeout == true ? 1 : 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetBlockedClientPrivateData(nint ctx) => Context(ctx)?.BlockedClient?.PrivData ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetBlockedClientReadyKey(nint ctx)
        {
            var context = Context(ctx);
            return context?.ReadyKey == null ? null : context.CreateOwnedString(context.ReadyKey);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetBlockedClientHandle(nint ctx) => Context(ctx)?.BlockedClient?.Pointer ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int BlockedClientDisconnected(nint ctx) => 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint BlockClientGetPrivateData(nint blockedClient) => NativeBlockedClient.FromPointer(blockedClient)?.PrivData ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void BlockClientSetPrivateData(nint blockedClient, nint privdata)
        {
            var blocked = NativeBlockedClient.FromPointer(blockedClient);
            if (blocked != null)
                blocked.PrivData = privdata;
        }

        /// <summary>Wake the clients blocked on <paramref name="key"/>; each one's reply callback decides whether it is served.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SignalKeyAsReady(nint ctx, NativeString* key)
        {
            var context = Context(ctx);
            if (context != null && key != null)
                context.Module.Host.SignalKeyReady(key->Span, deleted: false);
        }

        #endregion

        #region Thread-safe contexts

        static nint CreateThreadSafeContext(NativeModule module, NativeBlockedClient blocked)
        {
            if (module == null || module.Unloaded)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return 0;
            }

            var context = new NativeModuleContext(module)
            {
                IsThreadSafe = true,
                BlockedClient = blocked,
                RespVersion = blocked?.RespVersion ?? 2,
            };
            _ = Interlocked.Increment(ref module.ThreadSafeContexts);
            return context.Pointer;
        }

        /// <summary>
        /// A context usable from any thread. With a blocked client, replies written to it are sent to that client
        /// when it is unblocked. Keyspace access requires ThreadSafeContextLock.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetThreadSafeContext(nint blockedClient)
        {
            var blocked = NativeBlockedClient.FromPointer(blockedClient);
            return CreateThreadSafeContext(blocked?.Module ?? NativeModuleHost.ResolveCurrentModule(0), blocked);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetDetachedThreadSafeContext(nint ctx)
            => CreateThreadSafeContext(Context(ctx)?.Module ?? NativeModuleHost.ResolveCurrentModule(0), null);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void FreeThreadSafeContext(nint ctx)
        {
            var context = Context(ctx);
            if (context == null || !context.IsThreadSafe)
                return;

            try
            {
                while (context.LockDepth > 0)
                    context.Module.Host.UnlockThreadSafeContext(context);
                if (context.BlockedClient != null && context.HasReply)
                    context.BlockedClient.AppendThreadReply(context.Reply);
            }
            catch (Exception ex)
            {
                context.Module.Host.Logger?.LogError(ex, "Error freeing a thread-safe context of module {module}", context.Module.Name);
            }

            _ = Interlocked.Decrement(ref context.Module.ThreadSafeContexts);
            context.Dispose();
        }

        /// <summary>
        /// Take the module's global lock: until ThreadSafeContextUnlock the calling thread is the only one running the
        /// module's code, and the context has the keyspace access of a command.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ThreadSafeContextLock(nint ctx)
        {
            var context = Context(ctx);
            if (context == null)
                return;
            try
            {
                _ = context.Module.Host.LockThreadSafeContext(context, wait: true);
            }
            catch (Exception ex)
            {
                context.Module.Host.Logger?.LogError(ex, "ThreadSafeContextLock failed in module {module}", context.Module.Name);
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ThreadSafeContextTryLock(nint ctx)
        {
            var context = Context(ctx);
            if (context == null)
                return ERR;
            try
            {
                if (context.Module.Host.LockThreadSafeContext(context, wait: false))
                    return OK;
            }
            catch (Exception ex)
            {
                context.Module.Host.Logger?.LogError(ex, "ThreadSafeContextTryLock failed in module {module}", context.Module.Name);
            }
            NativeModuleHost.SetErrno(Vm.EBUSY);
            return ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ThreadSafeContextUnlock(nint ctx)
        {
            var context = Context(ctx);
            if (context == null)
                return;
            try
            {
                context.Module.Host.UnlockThreadSafeContext(context);
            }
            catch (Exception ex)
            {
                context.Module.Host.Logger?.LogError(ex, "ThreadSafeContextUnlock failed in module {module}", context.Module.Name);
            }
        }

        #endregion
    }

    internal sealed unsafe partial class NativeModuleHost
    {
        #region Thread-safe context locking

        /// <summary>
        /// Enter the module's code from a thread that is not its owner thread: take the module's run lock (in arrival
        /// order with the module's commands), act as its owner for the duration, and begin an invocation on the
        /// context's own session.
        /// </summary>
        internal bool LockThreadSafeContext(NativeModuleContext context, bool wait)
        {
            var module = context.Module;
            if (disposed || module.Unloaded)
                return false;

            // Already inside the module's code on this thread (its owner thread, or a nested lock)
            if (context.LockDepth > 0 || module.IsActiveThread)
            {
                context.LockDepth++;
                return true;
            }

            // A thread started during OnLoad may get here before the module is published
            var spin = new SpinWait();
            while (module.Group == null)
            {
                if (!wait || disposed || module.Unloaded)
                    return false;
                spin.SpinOnce();
            }

            var group = module.Group;
            var session = context.ManualSession ??= DynamicRegistry.CreateDetachedSession(storeWrapper);
            var runtime = session.DynamicRuntime;

            if (wait)
                group.Owner.Acquire(runtime);
            else if (!group.Owner.TryAcquire(runtime, TimeSpan.Zero))
                return false;

            var previousOwner = DynamicOwner.Impersonate(group.Owner);
            try
            {
                session.BeginManualDynamic(module.ManualDescriptor ??= new DynamicProcedureDescriptor(-1, "MODULE.THREADSAFE", null, DynamicMode.Affine, group,
                    reRunnable: false, DynamicPropagation.Verbatim, commandInfo: null, registeredAfterStart: false, explicitPropagation: true));
            }
            catch
            {
                _ = DynamicOwner.Impersonate(previousOwner);
                group.Owner.Release(runtime);
                throw;
            }

            Monitor.Enter(module.ExecutionLock);
            context.PreviousOwner = previousOwner;
            context.PreviousActive = module.EnterActive(runtime, context);
            context.Invocation = runtime;
            context.ManualLocked = true;
            context.LockDepth = 1;
            return true;
        }

        internal void UnlockThreadSafeContext(NativeModuleContext context)
        {
            if (context.LockDepth == 0)
                return;
            if (context.LockDepth > 1 || !context.ManualLocked)
            {
                context.LockDepth--;
                return;
            }

            var module = context.Module;
            var session = context.ManualSession;
            var failed = false;
            try
            {
                context.RunPostNotificationJobs();
                context.CloseOpenKeys();
                NativeModuleApi.FinishWrites(context, context.ReleaseWriteHeld());
                failed = context.Failure != null;
            }
            catch (Exception ex)
            {
                failed = true;
                Logger?.LogError(ex, "Error ending a thread-safe section of module {module}", module.Name);
            }
            finally
            {
                _ = context.ReleaseWriteHeld();
                module.ExitActive(context.PreviousActive);
                context.PreviousActive = default;
                Monitor.Exit(module.ExecutionLock);

                context.Invocation = null;
                context.ManualLocked = false;
                context.LockDepth = 0;
                context.Failure = null;
                try
                {
                    // Commits what the section did and releases the module's run lock
                    session.EndManualDynamic(failed);
                }
                finally
                {
                    _ = DynamicOwner.Impersonate(context.PreviousOwner);
                    context.PreviousOwner = null;
                }
            }
        }

        #endregion

        #region Clients blocked on keys

        readonly Dictionary<string, List<NativeBlockedClient>> keyWaiters = new(StringComparer.Ordinal);

        /// <summary>Whether any client is blocked on a key (written keys are then signaled).</summary>
        internal volatile bool HasKeyWaiters;

        static string KeyOf(ReadOnlySpan<byte> key) => Encoding.Latin1.GetString(key);

        internal void AddKeyWaiter(NativeBlockedClient blocked)
        {
            lock (keyWaiters)
            {
                foreach (var key in blocked.Keys)
                {
                    var name = KeyOf(key);
                    if (!keyWaiters.TryGetValue(name, out var list))
                        keyWaiters[name] = list = [];
                    list.Add(blocked);
                }
                HasKeyWaiters = true;
                UpdateHooks();
            }
        }

        internal void RemoveKeyWaiter(NativeBlockedClient blocked)
        {
            if (blocked.Keys == null)
                return;
            lock (keyWaiters)
            {
                foreach (var key in blocked.Keys)
                {
                    var name = KeyOf(key);
                    if (keyWaiters.TryGetValue(name, out var list))
                    {
                        _ = list.Remove(blocked);
                        if (list.Count == 0)
                            _ = keyWaiters.Remove(name);
                    }
                }
                if (keyWaiters.Count == 0 && HasKeyWaiters)
                {
                    HasKeyWaiters = false;
                    UpdateHooks();
                }
            }
        }

        /// <summary>A key was written (or deleted): wake the clients blocked on it.</summary>
        internal void SignalKeyReady(ReadOnlySpan<byte> key, bool deleted)
        {
            if (!HasKeyWaiters)
                return;

            NativeBlockedClient[] waiting;
            lock (keyWaiters)
            {
                if (!keyWaiters.TryGetValue(KeyOf(key), out var list))
                    return;
                waiting = [.. list];
            }

            var copy = key.ToArray();
            foreach (var blocked in waiting)
            {
                if (!deleted || blocked.UnblockOnDelete)
                    blocked.SignalReady(copy);
            }
        }

        /// <summary>CLIENT UNBLOCK for a client blocked by a module. Returns false if no such client is blocked.</summary>
        internal bool TryUnblockClient(long clientId, bool error)
        {
            foreach (var module in Modules)
            {
                NativeBlockedClient[] blockedClients;
                lock (module.BlockedClients)
                    blockedClients = [.. module.BlockedClients];

                // Handles of earlier blocks of the same client may still be around (the module has yet to release them)
                foreach (var blocked in blockedClients)
                {
                    if ((long)blocked.ClientId == clientId && blocked.Session != null && blocked.ForceTimeout(error))
                        return true;
                }
            }
            return false;
        }

        #endregion
    }
}