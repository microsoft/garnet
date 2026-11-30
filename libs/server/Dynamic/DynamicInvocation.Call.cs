// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server.ACL;
using Garnet.server.Auth;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// A queued outermost invocation (see <see cref="DynamicProcedureContext.Post"/>). Owns a pooled copy of its
    /// arguments until the posted invocation ends.
    /// </summary>
    internal sealed class DynamicPost
    {
        public DynamicProcedureDescriptor Target;
        public byte[] Buffer;       // [int argc] ([int len] [bytes])*
        public int Length;
        public UserHandle User;
        public int DbId;
        public TimeSpan Delay;
        public DynamicWorkItem WorkItem;

        public void ReturnBuffer()
        {
            var buffer = Interlocked.Exchange(ref Buffer, null);
            if (buffer != null)
                ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    internal sealed unsafe partial class DynamicInvocation
    {
        /// <summary>Capacity of each post queue (an owner's mailbox share, and the keyed post worker).</summary>
        internal const int PostQueueCapacity = 1024;

        // Processor that runs built-in commands for Call: a RESP session over an in-memory sender, attached to the
        // frame's database session, with an identity that may run every command.
        RespServerSession callProcessor;
        ScratchBufferNetworkSender callSender;
        byte[] requestBuffer;

        static readonly UserHandle CallUserHandle = CreateCallUser();

        static UserHandle CreateCallUser()
        {
            var user = new User("__dynamic_call__") { IsEnabled = true, IsPasswordless = true };
            user.AddCategory(RespAclCategories.All);
            return new UserHandle(user);
        }

        #region Call

        internal DynamicReply Call(DynamicCallFlags flags, string name, string[] args)
        {
            args ??= [];
            var slices = new PinnedSpanByte[args.Length];
            for (var i = 0; i < args.Length; i++)
                slices[i] = session.scratchBufferAllocator.CreateArgSlice(args[i] ?? string.Empty);

            Span<byte> nameBytes = name.Length <= 128 ? stackalloc byte[name.Length] : new byte[name.Length];
            var written = Encoding.ASCII.GetBytes(name, nameBytes);
            return Call(flags, nameBytes[..written], slices);
        }

        internal DynamicReply Call(DynamicCallFlags flags, ReadOnlySpan<byte> name, PinnedSpanByte[] args)
        {
            PreCall();
            args ??= [];

            Span<byte> upper = name.Length <= 128 ? stackalloc byte[name.Length] : new byte[name.Length];
            for (var i = 0; i < name.Length; i++)
            {
                var b = name[i];
                upper[i] = b is >= (byte)'a' and <= (byte)'z' ? (byte)(b - 32) : b;
            }

            return registry.TryGet(upper, out var callee)
                ? CallDynamic(callee, args)
                : CallBuiltIn(flags, upper, args);
        }

        DynamicReply CallDynamic(DynamicProcedureDescriptor callee, PinnedSpanByte[] args)
        {
            // Refusals, before the callee runs
            if (verbatim && callee.RegisteredAfterStart)
                throw Rejected($"ERR dynamic procedure '{callee.Name}' was registered after the server started and cannot be called by a verbatim invocation");
            if (!verbatim && callee.Propagation == DynamicPropagation.Verbatim && callee.Group != null && callee.Group.Stateful)
                throw Rejected($"ERR dynamic procedure '{callee.Name}' is a verbatim procedure of a stateful group and runs only under a verbatim root");
            if (clusterEnabled && !replaying && !callee.ReadOnly && storeWrapper.clusterProvider.IsReplica())
                throw Rejected($"ERR dynamic procedure '{callee.Name}' is not read-only and cannot run on a replica");

            if (!IsArityValid(callee.Arity, args.Length))
                return SetReply(Encoding.ASCII.GetBytes($"-ERR wrong number of arguments for '{callee.Name}' command\r\n"));

            // The callee's argv lives in the scratch allocator, which neither moves nor is reset during the attempt.
            var nestedArgs = new SessionParseState();
            nestedArgs.Initialize(args.Length);
            for (var i = 0; i < args.Length; i++)
                nestedArgs.SetArgument(i, session.scratchBufferAllocator.CreateArgSlice(args[i].ReadOnlySpan));

            // Its declared keys are acquired with bounded waits, since the invocation already holds locks.
            var specs = callee.KeySpecs;
            if (ModuleSlotRules)
                VerifyCallKeys(ref nestedArgs, specs, isSubCommand: false, callee.ReadOnly);
            if (specs != null)
            {
                foreach (var spec in specs)
                {
                    if (!nestedArgs.TryGetKeySearchArgsFromSimpleKeySpec(spec, false, out var search))
                        continue;
                    var mode = (spec.Flags & KeySpecificationFlags.RO) == KeySpecificationFlags.RO ? LockType.Shared : LockType.Exclusive;
                    for (var i = search.firstIdx; i <= search.lastIdx; i += search.step)
                        EnsureLocked(nestedArgs.GetArgSliceByRef(i), mode);
                }
            }

            var output = new MemoryResult<byte>(null, 0);
            bool ok;
            try
            {
                ok = callee.Mode == DynamicMode.Affine
                    ? RunFrameOnOwner(callee, ref nestedArgs, ref output)
                    : RunFrame(callee, ref nestedArgs, ref output);
            }
            catch
            {
                output.MemoryOwner?.Dispose();
                throw;
            }

            if (output.MemoryOwner != null)
            {
                var reply = SetReply(output.MemoryOwner.Memory.Span[..output.Length]);
                output.MemoryOwner.Dispose();
                return reply;
            }

            return SetReply(ok ? CmdStrings.RESP_OK : "-ERR Command failed.\r\n"u8);
        }

        static bool IsArityValid(int arity, int count)
        {
            if (arity == 0)
                return true;
            return arity > 0 ? count == arity - 1 : count >= -arity - 1;
        }

        DynamicReply CallBuiltIn(DynamicCallFlags flags, ReadOnlySpan<byte> upperName, PinnedSpanByte[] args)
        {
            EnsureCallProcessor();

            // Build the RESP request in memory this invocation owns
            var length = 1 + NumUtils.CountDigits(args.Length + 1) + 2;
            length += 1 + NumUtils.CountDigits(upperName.Length) + 2 + upperName.Length + 2;
            foreach (var arg in args)
                length += 1 + NumUtils.CountDigits(arg.Length) + 2 + arg.Length + 2;

            if (requestBuffer == null || requestBuffer.Length < length)
                requestBuffer = GC.AllocateUninitializedArray<byte>(Math.Max(length, 1024), pinned: true);

            var request = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(requestBuffer));
            var curr = request;
            var end = request + requestBuffer.Length;
            _ = RespWriteUtils.TryWriteArrayLength(args.Length + 1, ref curr, end);
            _ = RespWriteUtils.TryWriteBulkString(upperName, ref curr, end);
            foreach (var arg in args)
                _ = RespWriteUtils.TryWriteBulkString(arg.ReadOnlySpan, ref curr, end);
            length = (int)(curr - request);

            var cmd = callProcessor.ParseForCall(request, length, out var parsed);
            if (!parsed || cmd is RespCommand.INVALID or RespCommand.NONE)
                throw Rejected($"ERR unknown command '{Encoding.ASCII.GetString(upperName)}'");

            // A frame that propagates explicitly (a native module) is trusted code that decides itself what replay runs
            var trusted = root != null && root.ExplicitPropagation;
            if (!DynamicCallAllowlist.TryGet(cmd, trusted, out var info))
                throw Rejected($"ERR command '{Encoding.ASCII.GetString(upperName)}' cannot be called from a dynamic procedure");

            if (verbatim && !trusted && info.NonDeterministic)
                throw Rejected($"ERR command '{Encoding.ASCII.GetString(upperName)}' is not deterministic and cannot be called by a verbatim dynamic procedure");

            if ((flags & DynamicCallFlags.CheckAcl) != 0)
            {
                if (verbatim)
                    throw Rejected("ERR CheckAcl is not allowed in a verbatim dynamic procedure");
                if (!replaying && !session.CanCurrentUserRun(cmd))
                    throw Rejected(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_NOPERM));
            }

            // Every key comes from the command's key specs and is locked before the command is forwarded
            ref var callArgs = ref callProcessor.parseState;
            if (ModuleSlotRules)
                VerifyCallKeys(ref callArgs, info.KeySpecs, info.IsSubCommand, !info.IsWrite);
            if (info.KeySpecs != null)
            {
                foreach (var spec in info.KeySpecs)
                {
                    if (!callArgs.TryGetKeySearchArgsFromSimpleKeySpec(spec, info.IsSubCommand, out var search))
                        continue;
                    var mode = (spec.Flags & KeySpecificationFlags.RO) == KeySpecificationFlags.RO ? LockType.Shared : LockType.Exclusive;
                    for (var i = search.firstIdx; i <= search.lastIdx; i += search.step)
                        EnsureLocked(callArgs.GetArgSliceByRef(i), mode);
                }
            }

            if (info.IsWrite)
                MarkDirty();

            // Run through the processor with the transaction running, as a transactional script's commands do
            var respVersion = (flags & DynamicCallFlags.Resp3) != 0 ? (byte)3 : (byte)2;
            callProcessor.AttachDatabaseSession(session.ActiveDatabaseSession, respVersion);

            // A command that scans (DBSIZE, INFO's keyspace section) must not wait for this invocation's own locks
            var policy = InstallScanPolicy(out var previousPolicy);
            DynamicReply reply;
            try
            {
                _ = callProcessor.TryConsumeMessages(request, length);
                var response = callSender.GetResponse();
                reply = SetReply(response.ReadOnlySpan);
                callSender.Reset();
            }
            finally
            {
                Tsavorite.core.ScanLockPolicy.Current = previousPolicy;
                session.RestoreStorageProtocol();
            }

            EndScan(policy);
            return reply;
        }

        void EnsureCallProcessor()
        {
            if (callProcessor != null)
                return;
            callSender = new ScratchBufferNetworkSender(storeWrapper.serverOptions.GetSessionScratchBufferMaxRetainedSize());
            callProcessor = new RespServerSession(0, callSender, storeWrapper, storeWrapper.subscribeBroker, new GarnetNoAuthAuthenticator(), enableScripts: false);
            callProcessor.SetUserHandle(CallUserHandle);
        }

        void DisposeCallProcessor()
        {
            var processor = callProcessor;
            if (processor == null)
                return;
            callProcessor = null;

            // The processor borrowed this session's database session; give it back its own before disposal.
            processor.DetachDatabaseSession();
            processor.Dispose();
            callSender.Dispose();
            callSender = null;
        }

        DynamicReply SetReply(ReadOnlySpan<byte> resp)
        {
            if (replyBuffer == null || replyBuffer.Length < resp.Length)
                replyBuffer = GC.AllocateUninitializedArray<byte>(Math.Max(resp.Length, 256), pinned: true);
            resp.CopyTo(replyBuffer);
            replyLength = resp.Length;
            return new DynamicReply((byte*)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(replyBuffer)), replyLength);
        }

        #endregion

        #region Posts

        internal bool Post(TimeSpan delay, ReadOnlySpan<byte> name, PinnedSpanByte[] args)
        {
            PreCall();
            args ??= [];

            // Posts are not durable: they are no-ops at replay (the posted invocation logged its own effects).
            if (replaying)
                return true;

            Span<byte> upper = name.Length <= 128 ? stackalloc byte[name.Length] : new byte[name.Length];
            for (var i = 0; i < name.Length; i++)
            {
                var b = name[i];
                upper[i] = b is >= (byte)'a' and <= (byte)'z' ? (byte)(b - 32) : b;
            }

            if (!registry.TryGet(upper, out var target))
                throw Rejected($"ERR unknown dynamic procedure '{Encoding.ASCII.GetString(upper)}'");

            // Reserve capacity in the target queue now, so the result does not depend on later events.
            ref var pending = ref PendingPostCount(target);
            if (Interlocked.Increment(ref pending) > PostQueueCapacity)
            {
                _ = Interlocked.Decrement(ref pending);
                if (!verbatim)
                    return false;

                // In a verbatim frame the result cannot steer a body that replay re-runs: report success, drop, count.
                if (frame != null)
                    _ = Interlocked.Increment(ref frame.PostsDropped);
                return true;
            }

            var size = sizeof(int);
            foreach (var arg in args)
                size += sizeof(int) + arg.Length;

            var buffer = ArrayPool<byte>.Shared.Rent(size);
            fixed (byte* ptr = buffer)
            {
                var curr = ptr;
                *(int*)curr = args.Length;
                curr += sizeof(int);
                foreach (var arg in args)
                {
                    *(int*)curr = arg.Length;
                    curr += sizeof(int);
                    arg.ReadOnlySpan.CopyTo(new Span<byte>(curr, arg.Length));
                    curr += arg.Length;
                }
            }

            pendingPosts.Add(new DynamicPost
            {
                Target = target,
                Buffer = buffer,
                Length = size,
                User = session.CurrentUserHandle,
                DbId = session.activeDbId,
                Delay = delay < TimeSpan.Zero ? TimeSpan.Zero : delay,
            });
            return true;
        }

        ref int PendingPostCount(DynamicProcedureDescriptor target)
        {
            if (target.Mode == DynamicMode.Affine)
                return ref target.Group.Owner.PendingPosts;
            return ref registry.PostWorker.PendingPosts;
        }

        /// <summary>The posting invocation ended without an exception: hand its posts to their queues.</summary>
        void ReleasePosts()
        {
            if (pendingPosts.Count == 0)
                return;

            foreach (var post in pendingPosts)
            {
                if (post.Delay > TimeSpan.Zero)
                {
                    var reg = registry;
                    _ = Task.Delay(post.Delay).ContinueWith(_ => reg.EnqueuePost(post), TaskScheduler.Default);
                }
                else
                {
                    registry.EnqueuePost(post);
                }
            }
            pendingPosts.Clear();
        }

        /// <summary>A re-run, an abort or an unhandled exception drops the invocation's posts.</summary>
        void DropPosts()
        {
            if (pendingPosts.Count == 0)
                return;

            foreach (var post in pendingPosts)
            {
                _ = Interlocked.Decrement(ref PendingPostCount(post.Target));
                post.ReturnBuffer();
            }
            pendingPosts.Clear();
        }

        #endregion

        #region Verbatim

        /// <summary>
        /// Append the one entry that stands for a verbatim invocation: procedure name, arguments, the lock set
        /// (hash and strongest mode of every key locked or used) and the outcome trace. Called while locks are held.
        /// </summary>
        void AppendVerbatimEntry(DynamicProcedureDescriptor descriptor, TransactionManager txn)
        {
            var aof = txn.DynamicAppendOnlyFile;
            if (aof == null)
                return;

            // Outside replay no invocation on a replica appends to its AOF, whose addresses mirror the primary's.
            if (clusterEnabled && storeWrapper.clusterProvider.IsReplica())
                return;

            if (descriptor.ExplicitPropagation)
            {
                AppendPropagated(txn, framed: true);
                return;
            }

            var entry = new DynamicProcedureAofEntry(descriptor.NameBytes, ref rootArgs, keySet, trace);
            aof.Log.EnqueueDynamicProcedure(txn.DynamicTxnVersion, txn.DynamicSessionId, ref entry);
        }

        /// <summary>
        /// Native module propagation: exactly the commands the body asked for, in the order it asked. With
        /// <paramref name="framed"/>, several commands are enclosed in a transaction frame of their own, so that they are
        /// applied (and, on a replica, become visible) as one unit; a caller that is already inside a frame passes false.
        /// </summary>
        void AppendPropagated(TransactionManager txn, bool framed)
        {
            var aof = txn.DynamicAppendOnlyFile;
            if (aof == null || propagated == null || propagated.Count == 0)
                return;

            var frame = framed && propagated.Count > 1;
            if (frame)
                txn.DynamicAppendMarker(AofEntryType.TxnStart);
            foreach (var (name, args) in propagated)
            {
                var entry = new DynamicProcedureAofEntry(name, args, keySet, trace);
                aof.Log.EnqueueDynamicProcedure(txn.DynamicTxnVersion, txn.DynamicSessionId, ref entry);
            }
            if (frame)
                txn.DynamicAppendMarker(AofEntryType.TxnCommit);
        }

        /// <summary>
        /// Record a command the body wants propagated (to the append-only file and replicas) when the invocation ends.
        /// Only roots with explicit propagation honour it; under any other root the root's own option governs.
        /// </summary>
        internal void PropagateCommand(ReadOnlySpan<byte> name, byte[][] args)
        {
            if (replaying || root == null || !root.ExplicitPropagation)
                return;
            (propagated ??= []).Add((name.ToArray(), args));
        }

        #endregion
    }
}