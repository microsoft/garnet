// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Generic;
using Garnet.common;
using Garnet.server.ACL;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Whether the command loop of a session runs the hooks of native modules (command filters, keyspace events).
    /// The loop is instantiated for each mode, so that with no modules (<see cref="NoModuleHooks"/>) it is compiled
    /// with no trace of them: hooks there, though never taken, cost every command.
    /// </summary>
    internal interface IModuleHooksMode
    {
        bool Enabled { get; }
    }

    /// <summary>The server has no native module host.</summary>
    internal readonly struct NoModuleHooks : IModuleHooksMode
    {
        public bool Enabled => false;
    }

    /// <summary>The server has a native module host, whose modules may filter commands or follow the keyspace.</summary>
    internal readonly struct ModuleHooks : IModuleHooksMode
    {
        public bool Enabled => true;
    }

    /// <summary>
    /// Server session for RESP protocol - dynamic procedures are in this file
    /// </summary>
    internal sealed unsafe partial class RespServerSession : ServerSessionBase
    {
        /// <summary>
        /// Current dynamic procedure to be executed in the session.
        /// </summary>
        DynamicProcedureDescriptor currentDynamicProcedure = null;

        /// <summary>
        /// Runtime of dynamic procedure invocations on this session, created at the first one.
        /// </summary>
        DynamicInvocation dynamicRuntime;

        /// <summary>
        /// Affinity groups of the dynamic commands queued by the current MULTI; EXEC takes their run locks before it runs.
        /// </summary>
        List<DynamicGroup> dynamicExecGroups;

        /// <summary>
        /// The database session currently active on this session.
        /// </summary>
        GarnetDatabaseSession activeDatabaseSession;

        SessionParseState dynamicScratchArgs;
        SessionParseState dynamicReplayArgs;

        static bool IsBuiltInCommandName(System.ReadOnlySpan<byte> name)
        {
            fixed (byte* namePtr = name)
                return RespCommandHashLookup.Lookup(namePtr, name.Length, out _, out _) != RespCommand.NONE;
        }

        internal DynamicInvocation DynamicRuntime => dynamicRuntime ??= new DynamicInvocation(this, storeWrapper);

        /// <summary>
        /// False for sessions whose requests are built in a scratch buffer that later operations can grow and move
        /// (script processors, call processors, detached sessions): their argv must be copied before a procedure runs.
        /// </summary>
        internal bool HasStableReceiveBuffer => networkSender is not ScratchBufferNetworkSender;

        internal UserHandle CurrentUserHandle => _userHandle;

        internal bool CanCurrentUserRun(RespCommand cmd) => _userHandle != null && _userHandle.User.CanAccessCommand(cmd);

        internal GarnetDatabaseSession ActiveDatabaseSession => activeDatabaseSession;

        /// <summary>
        /// Attach this (processor) session to another session's database session, so that the commands it runs share
        /// that session's storage session and running transaction, and reply in the given protocol.
        /// </summary>
        internal void AttachDatabaseSession(GarnetDatabaseSession dbSession, byte respVersion)
        {
            respProtocolVersion = respVersion;
            SwitchActiveDatabaseSession(dbSession);
        }

        /// <summary>Return a processor session to its own database session.</summary>
        internal void DetachDatabaseSession()
        {
            var own = databaseSessions.Map[0];
            if (own != null && !ReferenceEquals(own, activeDatabaseSession))
                SwitchActiveDatabaseSession(own);
        }

        /// <summary>
        /// Restore the storage session's reply protocol after a call processor borrowed it.
        /// </summary>
        internal void RestoreStorageProtocol() => storageSession.UpdateRespProtocolVersion(respProtocolVersion);

        /// <summary>
        /// Parse one complete RESP command without running it: returns the command and leaves its arguments in
        /// <see cref="parseState"/>. Used by a dynamic procedure's Call to learn a built-in command's keys before it runs.
        /// </summary>
        internal RespCommand ParseForCall(byte* request, int length, out bool success)
        {
            recvBufferPtr = request;
            bytesRead = length;
            readHead = 0;
            endReadHead = 0;
            try
            {
                return ParseCommand(writeErrorOnFailure: false, out success);
            }
            finally
            {
                recvBufferPtr = null;
                readHead = 0;
                endReadHead = 0;
            }
        }

        /// <summary>
        /// Run a dynamic procedure parsed as a command.
        /// </summary>
        bool NetworkCustomDynamicProc()
        {
            var descriptor = currentDynamicProcedure;
            currentDynamicProcedure = null;

            if (!IsCommandArityValid(descriptor.Name, descriptor.Arity, parseState.Count))
                return true;

            var runtime = DynamicRuntime;
            runtime.Invoke(descriptor, ref parseState);

            // The body left the client blocked: what it replied so far (normally nothing) is sent, then the session
            // waits for the outcome and sends that.
            var blocked = runtime.TakePendingBlock();

            if (runtime.ErrorReply != null)
            {
                WriteError(runtime.ErrorReply);
            }
            else if (runtime.Output.MemoryOwner != null)
            {
                var output = runtime.Output;
                runtime.Output = default;
                SendAndReset(output.MemoryOwner, output.Length);
            }
            else if (blocked != null)
            {
                // No reply yet
            }
            else if (runtime.Ok)
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                WriteError("ERR Command failed."u8);
            }

            while (blocked != null)
            {
                var reply = blocked.Complete(this);
                if (reply != null && reply.Length > 0)
                    WriteDirectLarge(reply);
                blocked = runtime.TakePendingBlock();
            }

            return true;
        }

        byte[] filterBuffer;

        /// <summary>
        /// Run the command filters of native modules over the command just parsed (the bytes from
        /// <paramref name="commandStart"/> to the end of the command in the receive buffer). If a filter rewrites the
        /// command, the rewritten form is parsed in its place: its arguments then live in a buffer of the session's
        /// own, valid until the next command. Returns the command to execute.
        /// </summary>
        RespCommand ApplyCommandFilters(Garnet.server.Module.Native.NativeModuleHost host, RespCommand cmd, int commandStart)
        {
            var rewritten = FilterReceivedCommand(host, commandStart);
            if (rewritten == null || rewritten.Count == 0)
            {
                // Not rewritten. The command was parsed without reporting failure (a filter might have turned an
                // unknown command into a known one): parse it again to report it.
                if (cmd == RespCommand.INVALID)
                {
                    readHead = commandStart;
                    cmd = ParseCommand(writeErrorOnFailure: true, out _);
                }
                return cmd;
            }

            // Serialize the rewritten command into a pinned buffer and parse it in place of the original
            var size = 16;
            foreach (var argument in rewritten)
                size += argument.Length + 16;
            if (filterBuffer == null || filterBuffer.Length < size)
                filterBuffer = System.GC.AllocateUninitializedArray<byte>(System.Math.Max(size, 1024), pinned: true);

            var buffer = (byte*)System.Runtime.CompilerServices.Unsafe.AsPointer(ref System.Runtime.InteropServices.MemoryMarshal.GetArrayDataReference(filterBuffer));
            var curr = buffer;
            var bufferEnd = buffer + filterBuffer.Length;
            _ = RespWriteUtils.TryWriteArrayLength(rewritten.Count, ref curr, bufferEnd);
            foreach (var argument in rewritten)
                _ = RespWriteUtils.TryWriteBulkString(argument, ref curr, bufferEnd);

            var savedBuffer = recvBufferPtr;
            var savedBytesRead = bytesRead;
            var savedReadHead = readHead;
            var savedEndReadHead = endReadHead;
            recvBufferPtr = buffer;
            bytesRead = (int)(curr - buffer);
            readHead = 0;
            endReadHead = 0;
            try
            {
                var filtered = ParseCommand(writeErrorOnFailure: true, out var parsed);
                return parsed ? filtered : RespCommand.INVALID;
            }
            finally
            {
                recvBufferPtr = savedBuffer;
                bytesRead = savedBytesRead;
                readHead = savedReadHead;
                endReadHead = savedEndReadHead;
            }
        }

        /// <summary>The command in the receive buffer, as rewritten by the command filters; null if they left it alone.</summary>
        List<byte[]> FilterReceivedCommand(Garnet.server.Module.Native.NativeModuleHost host, int commandStart)
        {
            var start = recvBufferPtr + commandStart;
            var end = recvBufferPtr + endReadHead;
            if (start >= end || *start != (byte)'*')
                return null;

            // The command as received: the name and every argument
            var ptr = start;
            if (!RespReadUtils.TryReadUnsignedArrayLength(out var count, ref ptr, end) || count <= 0)
                return null;

            var arguments = new List<byte[]>(count);
            for (var i = 0; i < count; i++)
            {
                if (!RespReadUtils.TryReadByteArrayWithLengthHeader(out var argument, ref ptr, end))
                    return null;
                arguments.Add(argument);
            }

            return host.RunFilters(Id, arguments);
        }

        /// <summary>The session is being disposed (its connection closed).</summary>
        internal bool IsDisposing => disposing;

        /// <summary>
        /// Authenticate this session as <paramref name="userHandle"/> on the decision of a native module. Requires the
        /// ACL authenticator (the only one with users).
        /// </summary>
        internal bool TrySetAuthenticatedUser(UserHandle userHandle)
        {
            if (_authenticator is not Garnet.server.Auth.GarnetACLAuthenticator aclAuthenticator)
                return false;
            aclAuthenticator.SetAuthenticatedUser(userHandle);
            _userHandle = userHandle;
            clusterSession?.SetUserHandle(userHandle);
            sessionScriptCache?.SetUserHandle(userHandle);
            return true;
        }

        internal string RemoteEndpoint => networkSender?.RemoteEndpointName;

        internal bool IsTls => storeWrapper.serverOptions.TlsOptions != null;

        internal bool IsSubscribed => isSubscriptionSession;

        internal bool IsInMulti => txnManager.state != TxnState.None;

        internal string ClientName
        {
            get => clientName;
            set => clientName = value;
        }

        volatile bool disposing;

        /// <summary>
        /// Queue a dynamic procedure inside MULTI: arity check with the registry's command info, its key specs added
        /// to the transaction's lock set, every store type, and its affinity group recorded for EXEC planning.
        /// </summary>
        bool NetworkSkipDynamic()
        {
            var descriptor = currentDynamicProcedure;
            currentDynamicProcedure = null;

            var count = parseState.Count;
            var arity = descriptor.Arity;
            if (arity != 0 && (arity > 0 ? count != arity - 1 : count < -arity - 1))
            {
                var err = string.Format(CmdStrings.GenericErrWrongNumArgs, descriptor.Name);
                while (!RespWriteUtils.TryWriteError(err, ref dcurr, dend))
                    SendAndReset();
                txnManager.Abort();
                return true;
            }

            // An unbegun context that refreshes while the index grows would spin, so every context is begun.
            txnManager.AddTransactionStoreTypes(TransactionStoreTypes.Main | TransactionStoreTypes.Object | TransactionStoreTypes.Unified);

            var specs = descriptor.KeySpecs;
            if (specs != null)
            {
                foreach (var spec in specs)
                {
                    if (!parseState.TryGetKeySearchArgsFromSimpleKeySpec(spec, false, out var search))
                        continue;
                    var lockType = (spec.Flags & KeySpecificationFlags.RO) == KeySpecificationFlags.RO ? LockType.Shared : LockType.Exclusive;
                    for (var i = search.firstIdx; i <= search.lastIdx; i += search.step)
                    {
                        var key = parseState.GetArgSliceByRef(i);
                        txnManager.SaveKeyEntryToLock(key, lockType);
                        txnManager.SaveKeyArgSlice(key);
                    }
                }
            }

            if (descriptor.Group != null)
                (dynamicExecGroups ??= []).Add(descriptor.Group);

            // The transaction now has dynamic state (planned groups, later a ledger) that ends with it
            txnManager.DynamicEnclosing = true;

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_QUEUED, ref dcurr, dend))
                SendAndReset();

            txnManager.operationCntTxn++;
            return true;
        }

        /// <summary>
        /// EXEC planning: take the run locks of the groups the queued dynamic commands recorded, in ascending group id,
        /// holding nothing. They are released when the transaction ends.
        /// </summary>
        void DynamicPlanExec()
        {
            var groups = dynamicExecGroups;
            dynamicExecGroups = null;
            txnManager.DynamicEnclosing = true;
            DynamicRuntime.PlanExec(groups);
        }

        /// <summary>
        /// The transaction that dynamic commands were queued in or joined has ended (committed, aborted or discarded).
        /// </summary>
        internal void DynamicOnEnclosingTransactionEnded()
        {
            dynamicExecGroups = null;
            dynamicRuntime?.OnEnclosingTransactionEnded();
        }

        /// <summary>
        /// Run a posted invocation on this (detached) session, as the poster's user and in the poster's database.
        /// </summary>
        internal void RunPostedDynamic(DynamicPost post)
        {
            if (post.User != null)
                SetUserHandle(post.User);

            if (post.DbId != activeDbId && !TrySwitchActiveDatabaseSession(post.DbId))
                return;

            var buffer = post.Buffer;
            if (buffer == null)
                return;

            clusterSession?.AcquireCurrentEpoch();
            try
            {
                fixed (byte* ptr = buffer)
                {
                    var curr = ptr;
                    var argc = *(int*)curr;
                    curr += sizeof(int);
                    dynamicScratchArgs.Initialize(argc);
                    for (var i = 0; i < argc; i++)
                    {
                        var length = *(int*)curr;
                        curr += sizeof(int);
                        dynamicScratchArgs.SetArgument(i, PinnedSpanByte.FromPinnedPointer(curr, length));
                        curr += length;
                    }

                    DynamicRuntime.InvokePosted(post.Target, ref dynamicScratchArgs);
                }
            }
            finally
            {
                clusterSession?.ReleaseCurrentEpoch();
                scratchBufferBuilder.Reset();
                scratchBufferAllocator.Reset();
            }
        }

        /// <summary>
        /// Replay a <see cref="AofEntryType.DynamicProcedure"/> entry: look the procedure up by name and re-run it as a
        /// top-level invocation on this (replay) session, with the recorded lock set and outcome trace.
        /// </summary>
        internal void ReplayDynamicProcedure(byte* payload, int length)
        {
            DynamicProcedureAofEntry.Decode(payload, length, out var name, ref dynamicScratchArgs, out var lockSet, out var outcomes);

            // Part of a transaction group replayed inside one transaction (a replica): the invocation joins it
            var inTransaction = txnManager.state == TxnState.Running;

            if (storeWrapper.customCommandManager.Dynamic.TryGet(name, out var descriptor))
            {
                var replayed = inTransaction
                    ? DynamicRuntime.InvokeReplayJoined(descriptor, ref dynamicScratchArgs, outcomes)
                    : DynamicRuntime.InvokeReplay(descriptor, ref dynamicScratchArgs, lockSet, outcomes);
                if (!replayed)
                    throw new GarnetException($"Dynamic procedure '{descriptor.Name}' could not be replayed");
            }
            else if (IsBuiltInCommandName(name))
            {
                // A built-in command propagated explicitly by an invocation (a native module's Replicate or Call '!')
                dynamicReplayArgs.Initialize(dynamicScratchArgs.Count + 1);
                fixed (byte* namePtr = name)
                {
                    dynamicReplayArgs.SetArgument(0, PinnedSpanByte.FromPinnedPointer(namePtr, name.Length));
                    for (var i = 0; i < dynamicScratchArgs.Count; i++)
                        dynamicReplayArgs.SetArgument(i + 1, dynamicScratchArgs.GetArgSliceByRef(i));
                    var replayed = inTransaction
                        ? DynamicRuntime.InvokeReplayJoined(ReplayBuiltInProcedure.Descriptor, ref dynamicReplayArgs, null)
                        : DynamicRuntime.InvokeReplayBuiltIn(ref dynamicReplayArgs, lockSet);
                    if (!replayed)
                        throw new GarnetException($"Command '{System.Text.Encoding.ASCII.GetString(name)}' could not be replayed");
                }

                var runtime = DynamicRuntime;
                if (runtime.ErrorReply != null)
                    throw new GarnetException($"Replay of propagated command '{System.Text.Encoding.ASCII.GetString(name)}' failed: {System.Text.Encoding.ASCII.GetString(runtime.ErrorReply)}");
            }
            else
            {
                throw new GarnetException($"Dynamic procedure '{System.Text.Encoding.ASCII.GetString(name)}' in the append-only file is not registered; register it (or load its module) before the server starts");
            }

            scratchBufferBuilder.Reset();
            scratchBufferAllocator.Reset();
        }

        /// <summary>
        /// Run an internal procedure (not in the registry) as a top-level invocation on this (detached) session.
        /// Returns the failure, or null.
        /// </summary>
        internal string RunInternalDynamic(DynamicProcedureDescriptor descriptor)
        {
            clusterSession?.AcquireCurrentEpoch();
            try
            {
                dynamicScratchArgs.Initialize(0);
                var runtime = DynamicRuntime;
                runtime.InvokeInternal(descriptor, ref dynamicScratchArgs);
                return runtime.ErrorReply == null ? null : System.Text.Encoding.ASCII.GetString(runtime.ErrorReply);
            }
            finally
            {
                clusterSession?.ReleaseCurrentEpoch();
                scratchBufferBuilder.Reset();
                scratchBufferAllocator.Reset();
            }
        }

        /// <summary>
        /// Run an internal procedure as a top-level invocation on this session from inside its own command processing
        /// (the cluster epoch is already held, and the session's scratch buffers are in use). Returns the failure, or null.
        /// </summary>
        internal string RunInternalDynamicInline(DynamicProcedureDescriptor descriptor)
        {
            dynamicScratchArgs.Initialize(0);
            var runtime = DynamicRuntime;
            runtime.InvokeInternal(descriptor, ref dynamicScratchArgs);
            return runtime.ErrorReply == null ? null : System.Text.Encoding.ASCII.GetString(runtime.ErrorReply);
        }

        /// <summary>Begin a manual invocation on this (detached) session; see <see cref="DynamicInvocation.BeginManual"/>.</summary>
        internal void BeginManualDynamic(DynamicProcedureDescriptor descriptor)
        {
            clusterSession?.AcquireCurrentEpoch();
            try
            {
                DynamicRuntime.BeginManual(descriptor);
            }
            catch
            {
                clusterSession?.ReleaseCurrentEpoch();
                throw;
            }
        }

        /// <summary>End the manual invocation begun with <see cref="BeginManualDynamic"/>.</summary>
        internal void EndManualDynamic(bool failed)
        {
            try
            {
                DynamicRuntime.EndManual(failed);
            }
            finally
            {
                clusterSession?.ReleaseCurrentEpoch();
                scratchBufferBuilder.Reset();
            }
        }

        void DisposeDynamic()
        {
            disposing = true;
            if (storeWrapper.nativeModuleHost is { } moduleHost && networkSender is not ScratchBufferNetworkSender)
                moduleHost.OnSessionClosed(this);
            var runtime = dynamicRuntime;
            dynamicRuntime = null;
            runtime?.Dispose();
        }
    }
}