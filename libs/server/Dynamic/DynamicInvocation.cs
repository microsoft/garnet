// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Text;
using System.Threading;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// An outcome that depended on run-time conditions (contention, cluster configuration, registrations) rather than
    /// on the arguments, the keyspace and the group state. A verbatim entry records these by the ordinal of the facade
    /// or context call that met them, and replay raises them again at the same ordinal.
    /// </summary>
    internal struct DynamicOutcome
    {
        public const byte Busy = 1;
        public const byte GroupBusy = 2;
        public const byte Slot = 3;
        public const byte Rejected = 4;

        public int Ordinal;
        public byte Kind;
        public string Message;
    }

    /// <summary>
    /// The per-session runtime of dynamic procedure invocations. One invocation is the outermost execution of a
    /// dynamic procedure with its nested frames: one ledger of held locks, one store version per attempt and at most
    /// one AOF frame or verbatim entry. Inside EXEC or a transactional script the invocation joins the enclosing
    /// transaction instead.
    /// </summary>
    internal sealed unsafe partial class DynamicInvocation : IDisposable
    {
        /// <summary>Attempts of a clean, re-runnable invocation before the client gets -TRYAGAIN.</summary>
        internal const int MaxAttempts = 3;

        struct LedgerEntry
        {
            public LockType Mode;
            public int Index;
        }

        sealed class HopCall
        {
            public DynamicInvocation Invocation;
            public DynamicProcedureDescriptor Descriptor;
            public SessionParseState Args;
            public MemoryResult<byte> Output;
            public bool Result;
        }

        readonly RespServerSession session;
        readonly StoreWrapper storeWrapper;
        readonly DynamicRegistry registry;
        readonly DynamicProcedureContext context;
        readonly ILogger logger;
        readonly bool clusterEnabled;

        // Held bucket -> mode and index of the key entry that releases it
        readonly Dictionary<long, LedgerEntry> ledger = [];
        bool joinedLedgerSeeded;

        // Hash and strongest mode of every distinct key the invocation locked or used
        readonly Dictionary<long, LockType> keySet = [];

        // Keys learned by abandoned attempts; they join the next attempt's declared batch
        readonly List<(long Hash, LockType Mode)> learnedKeys = [];

        // Run locks this invocation (or the enclosing EXEC's plan) holds
        readonly List<DynamicGroup> heldGroups = [];

        // Posts made by the invocation, released when it ends without an exception
        readonly List<DynamicPost> pendingPosts = [];

        // Per-session procedure instances, indexed by descriptor id
        CustomDynamicProcedure[] instances = [];

        // State of the current invocation
        DynamicProcedureDescriptor root;
        DynamicProcedureDescriptor frame;
        bool active;
        bool joined;
        bool dirty;
        bool reRunnable;
        bool aborted;
        bool verbatim;
        bool ranStatefulFrame;
        bool replaying;
        bool posted;
        bool clusterSlotFailed;
        int attempt;
        int depth;

        // Outcome trace (recorded for verbatim roots, raised again at replay)
        int ordinal;
        readonly List<DynamicOutcome> trace = [];
        DynamicOutcome[] replayTrace;
        int replayTracePos;
        (long Hash, LockType Mode)[] replayLockSet;

        // Commands the body asked to propagate (roots with explicit propagation: native modules)
        List<(byte[] Name, byte[][] Args)> propagated;

        // Arguments of the root frame, stable for the whole invocation
        SessionParseState rootArgs;
        SessionParseState ownedArgs;
        byte[] ownedArgBuffer;

        // Reply of the last Call
        byte[] replyBuffer;
        int replyLength;

        // Work item used to run a top-level affine invocation on its owner
        readonly DynamicWorkItem topLevelItem = new();

        /// <summary>Output of the last invocation's root frame (RESP), if it produced one.</summary>
        internal MemoryResult<byte> Output;

        /// <summary>Return value of the last invocation's root frame.</summary>
        internal bool Ok;

        /// <summary>Error reply of the last invocation (without the leading '-' and trailing CRLF), or null.</summary>
        internal byte[] ErrorReply;

        internal DynamicInvocation(RespServerSession session, StoreWrapper storeWrapper)
        {
            this.session = session;
            this.storeWrapper = storeWrapper;
            registry = storeWrapper.customCommandManager.Dynamic;
            context = new DynamicProcedureContext(this);
            logger = registry.Logger;
            clusterEnabled = storeWrapper.serverOptions.EnableCluster;
        }

        #region Properties used by the context and the facade

        internal RespServerSession Session => session;

        internal bool IsDirty => dirty;

        internal int Attempt => attempt;

        internal bool InTransaction => joined;

        internal bool IsReplaying => replaying;

        internal DynamicProcedureDescriptor Frame => frame;

        internal DynamicProcedureDescriptor Root => root;

        internal bool IsVerbatim => verbatim;

        internal bool IsActive => active;

        TimeSpan WaitTimeout => storeWrapper.serverOptions.DynamicLockWaitTimeout;

        #endregion

        #region Entry points

        void ResetResult()
        {
            if (Output.MemoryOwner != null)
                Output.MemoryOwner.Dispose();
            Output = default;
            Ok = false;
            ErrorReply = null;
        }

        void SetError(string message) => ErrorReply = Encoding.ASCII.GetBytes(Sanitize(message));

        static string Sanitize(string message)
        {
            if (message == null)
                return "ERR";
            if (message.AsSpan().IndexOfAny('\r', '\n') < 0)
                return message;
            return message.Replace('\r', ' ').Replace('\n', ' ');
        }

        /// <summary>
        /// Run a dynamic procedure that the session parsed as a command. On return <see cref="ErrorReply"/>,
        /// <see cref="Output"/> and <see cref="Ok"/> hold the reply.
        /// </summary>
        internal void Invoke(DynamicProcedureDescriptor descriptor, ref SessionParseState args)
        {
            ResetResult();
            _ = Interlocked.Increment(ref descriptor.Calls);

            if (registry.IsShutdown)
            {
                SetError("ERR server is shutting down");
                return;
            }

            if (active)
            {
                // A session runs one invocation at a time; nested procedures are called through ctx.Call.
                SetError($"ERR dynamic procedure '{descriptor.Name}' cannot be invoked while another invocation runs on this session");
                return;
            }

            var txn = session.txnManager;
            if (txn.ScriptInsideExec)
            {
                // The thread holds the EXEC's buckets, version and planned run locks.
                SetError($"ERR dynamic procedure '{descriptor.Name}' cannot be called from a script that runs inside MULTI/EXEC");
                return;
            }

            if (txn.state == TxnState.Running)
            {
                RunJoined(descriptor, ref args);
                return;
            }

            // Argv that does not come from a network receive buffer is copied into memory the invocation owns.
            if (session.HasStableReceiveBuffer)
                rootArgs = args;
            else
                CopyArgs(ref args);

            if (clusterEnabled && !VerifyAtDispatch(descriptor))
                return;

            posted = false;
            replaying = false;
            replayTrace = null;
            replayLockSet = null;
            RunRoot(descriptor);
        }

        /// <summary>
        /// Run a posted invocation on a detached session (the reply is discarded). Runs on the target group's owner
        /// thread (which took the run lock for this invocation) or on the post worker.
        /// </summary>
        internal void InvokePosted(DynamicProcedureDescriptor descriptor, ref SessionParseState args)
        {
            ResetResult();
            _ = Interlocked.Increment(ref descriptor.Calls);
            if (registry.IsShutdown || active)
                return;

            rootArgs = args;
            posted = true;
            replaying = false;
            replayTrace = null;
            replayLockSet = null;

            if (clusterEnabled && !VerifyAtDispatch(descriptor))
            {
                _ = Interlocked.Increment(ref descriptor.PostsDropped);
                logger?.LogWarning("Posted dynamic invocation of {name} dropped: {error}", descriptor.Name, DescribeResult());
                return;
            }

            root = descriptor;
            RunTopLevel();
            if (ErrorReply != null)
                logger?.LogWarning("Posted dynamic invocation of {name} ended with: {error}", descriptor.Name, DescribeResult());
        }

        /// <summary>
        /// Re-run a logged verbatim invocation at recovery or on a replica. The recorded lock set joins the declared
        /// batch (so the body takes no late lock in the common case) and recorded outcomes are raised again at their
        /// ordinals. Returns false when the invocation could not be replayed.
        /// </summary>
        internal bool InvokeReplay(DynamicProcedureDescriptor descriptor, ref SessionParseState args,
            (long Hash, LockType Mode)[] lockSet, DynamicOutcome[] outcomes)
        {
            ResetResult();
            if (active)
                return false;

            rootArgs = args;
            posted = false;
            replaying = true;
            replayLockSet = lockSet;
            replayTrace = outcomes;
            replayTracePos = 0;
            try
            {
                RunRoot(descriptor);
            }
            finally
            {
                replaying = false;
                replayLockSet = null;
                replayTrace = null;
            }

            // An unhandled exception in the body is a legitimate, recorded outcome of the original run; only an
            // invocation that could not run at all is a replay failure.
            return true;
        }

        /// <summary>
        /// Re-run a logged invocation that is part of a transaction group being replayed on this session (on a
        /// replica, where the group's keys are locked and its operations applied inside one transaction): the
        /// invocation joins that transaction. Its recorded lock set was added to the transaction before it started.
        /// </summary>
        internal bool InvokeReplayJoined(DynamicProcedureDescriptor descriptor, ref SessionParseState args, DynamicOutcome[] outcomes)
        {
            ResetResult();
            if (active)
                return false;

            try
            {
                RunJoined(descriptor, ref args, replay: true, outcomes);
            }
            finally
            {
                replaying = false;
                replayTrace = null;
            }
            return true;
        }

        /// <summary>
        /// Run an internal procedure (one that is not in the registry: a module's OnLoad or timer callback) as a
        /// top-level invocation on this session, so that it has the keyspace access of a command.
        /// </summary>
        internal void InvokeInternal(DynamicProcedureDescriptor descriptor, ref SessionParseState args)
        {
            ResetResult();
            if (active)
                throw new GarnetException("An invocation is already running on this session");

            rootArgs = args;
            posted = true;
            replaying = false;
            replayTrace = null;
            replayLockSet = null;
            RunRoot(descriptor);
        }

        /// <summary>
        /// Replay a built-in command that an invocation propagated explicitly (a native module's Replicate, or its
        /// Call with '!'): the command runs through Call inside a transaction of its own on the replay session.
        /// </summary>
        internal bool InvokeReplayBuiltIn(ref SessionParseState nameAndArgs, (long Hash, LockType Mode)[] lockSet)
            => InvokeReplay(ReplayBuiltInProcedure.Descriptor, ref nameAndArgs, lockSet, null);

        void RunRoot(DynamicProcedureDescriptor descriptor)
        {
            root = descriptor;
            if (descriptor.Mode == DynamicMode.Keyed || ReferenceEquals(DynamicOwner.Current, descriptor.Group.Owner))
            {
                // An affine root reaches this branch already on the owner's thread: a posted or replayed invocation
                // that the owner dequeued (it holds the run lock for this runtime), or one started by code the owner is
                // running for another holder of the run lock (state being loaded). Either way the group's code runs on
                // its one thread, for the one current holder.
                RunTopLevel();
                return;
            }

            // The owner takes the group's run lock for this invocation and runs it; this thread blocks holding nothing.
            topLevelItem.Reset(static state => ((DynamicInvocation)state).RunTopLevel(), this, this);
            if (!descriptor.Group.Owner.Enqueue(topLevelItem))
            {
                root = null;
                SetError("ERR server is shutting down");
                return;
            }

            topLevelItem.Wait();
            if (topLevelItem.Error != null)
            {
                logger?.LogError(topLevelItem.Error.SourceException, "Dynamic procedure {name} failed outside its body", descriptor.Name);
                SetError($"ERR dynamic procedure '{descriptor.Name}' failed: {topLevelItem.Error.SourceException.Message}");
            }
        }

        string DescribeResult()
            => ErrorReply != null ? Encoding.ASCII.GetString(ErrorReply) : (Ok ? "OK" : "failed");

        #endregion

        #region Top-level invocation

        /// <summary>
        /// The top-level sequence: attempts of the root body, each a MULTI/EXEC-style transaction, then the end
        /// sequence. Runs on the caller's thread (keyed) or the root group's owner thread (affine).
        /// </summary>
        void RunTopLevel()
        {
            var descriptor = root;
            var txn = session.txnManager;
            var failed = false;

            active = true;
            joined = false;
            dirty = false;
            ranStatefulFrame = false;
            verbatim = descriptor.Propagation == DynamicPropagation.Verbatim;
            learnedKeys.Clear();
            heldGroups.Clear();
            if (descriptor.Mode == DynamicMode.Affine)
                heldGroups.Add(descriptor.Group);   // the owner took the run lock for this invocation

            try
            {
                for (attempt = 1; ; attempt++)
                {
                    BeginAttempt(descriptor, txn);

                    var abandoned = false;
                    try
                    {
                        Ok = RunFrame(descriptor, ref rootArgs, ref Output);
                    }
                    catch (DynamicAttemptAbortedException)
                    {
                        abandoned = true;
                    }
                    catch (Exception ex)
                    {
                        // Unhandled exception: the invocation ends, its effects stand and are logged.
                        failed = true;
                        _ = Interlocked.Increment(ref descriptor.Failures);
                        logger?.LogError(ex, "Dynamic procedure {name} failed", descriptor.Name);
                        ResetResult();
                        SetError($"ERR dynamic procedure '{descriptor.Name}' failed: {ex.Message}");
                    }

                    if (abandoned)
                    {
                        // Nothing was written: release everything and either re-run or reply.
                        Debug.Assert(!dirty);
                        ResetResult();
                        DropPosts();
                        txn.DynamicIsReplaying = false;
                        txn.DynamicAbandon();
                        ledger.Clear();
                        ReleaseHeldGroups(keepRoot: true);

                        if (clusterSlotFailed)
                        {
                            // A late key failed slot verification: the cluster error is the reply, with no re-run.
                            _ = Interlocked.Increment(ref descriptor.SlotFailures);
                            session.clusterSession.WriteCachedSlotVerificationMessage(ref Output);
                            return;
                        }

                        if (attempt >= MaxAttempts)
                        {
                            _ = Interlocked.Increment(ref descriptor.TryAgains);
                            SetError("TRYAGAIN dynamic procedure could not acquire its keys, try again later");
                            return;
                        }

                        // Every key the attempt locked or waited for joins the next attempt's declared batch.
                        learnedKeys.Clear();
                        foreach (var kv in keySet)
                            learnedKeys.Add((kv.Key, kv.Value));
                        _ = Interlocked.Increment(ref descriptor.ReRuns);
                        continue;
                    }

                    // End sequence, on every other outcome: the verbatim entry while locks are held, then
                    // TxnCommit (if a frame was started), unlock, end contexts and version.
                    try
                    {
                        if (verbatim && (dirty || ranStatefulFrame) && !replaying)
                            AppendVerbatimEntry(descriptor, txn);
                    }
                    finally
                    {
                        txn.DynamicIsReplaying = false;
                        txn.DynamicEnd();
                    }
                    break;
                }
            }
            finally
            {
                ledger.Clear();
                keySet.Clear();
                learnedKeys.Clear();
                trace.Clear();
                propagated?.Clear();
                ReleaseHeldGroups(keepRoot: false);
                if (failed)
                    DropPosts();
                else
                    ReleasePosts();
                active = false;
                root = null;
                frame = null;
            }
        }

        void BeginAttempt(DynamicProcedureDescriptor descriptor, TransactionManager txn)
        {
            // Scratch outputs of the previous attempt are dead; the root's argv never lives in this allocator.
            session.scratchBufferAllocator.Reset();

            keySet.Clear();
            ledger.Clear();
            trace.Clear();
            propagated?.Clear();
            ordinal = 0;
            replayTracePos = 0;
            aborted = false;
            dirty = false;
            clusterSlotFailed = false;
            depth = 0;
            reRunnable = !replaying;

            var entries = txn.DynamicKeyEntries;

            // Declared batch: the command's key-spec keys...
            var specs = descriptor.KeySpecs;
            if (specs != null)
            {
                foreach (var spec in specs)
                {
                    if (!rootArgs.TryGetKeySearchArgsFromSimpleKeySpec(spec, false, out var search))
                        continue;
                    var mode = (spec.Flags & KeySpecificationFlags.RO) == KeySpecificationFlags.RO ? LockType.Shared : LockType.Exclusive;
                    for (var i = search.firstIdx; i <= search.lastIdx; i += search.step)
                    {
                        var key = rootArgs.GetArgSliceByRef(i);
                        txn.DynamicAddDeclaredKey(key, mode);
                        RecordKey(entries.GetKeyHash(key), mode);
                    }
                }
            }

            // ... the keys learned by earlier attempts ...
            foreach (var (hash, mode) in learnedKeys)
            {
                txn.DynamicAddDeclaredKeyHash(hash, mode);
                RecordKey(hash, mode);
            }

            // ... and, at replay, the lock set the original run recorded.
            if (replayLockSet != null)
            {
                foreach (var (hash, mode) in replayLockSet)
                {
                    txn.DynamicAddDeclaredKeyHash(hash, mode);
                    RecordKey(hash, mode);
                }
            }

            // Version, all contexts, batch lock (holding nothing but run locks), version verification. No TxnStart yet.
            txn.DynamicBegin();
            SeedLedger(txn);

            if (verbatim)
                txn.DynamicSuppressRecords = true;
            if (replaying)
                txn.DynamicIsReplaying = true;
        }

        #endregion

        #region Joining EXEC or a transactional script

        /// <summary>
        /// Run a dynamic command inside a running EXEC or transactional script: it joins that transaction's lock set,
        /// version and AOF frame. No re-run: a conflict raises busy, which uncaught becomes this command's error reply.
        /// </summary>
        void RunJoined(DynamicProcedureDescriptor descriptor, ref SessionParseState args, bool replay = false, DynamicOutcome[] outcomes = null)
        {
            var txn = session.txnManager;

            // A procedure that propagates explicitly (a native module command) logs the commands it asks for inside
            // the enclosing transaction's frame, while its own records are suppressed.
            var explicitPropagation = descriptor.ExplicitPropagation;

            if (!explicitPropagation && descriptor.Propagation == DynamicPropagation.Verbatim && descriptor.Group != null && descriptor.Group.Stateful)
            {
                // Its state changes would reach no log: the enclosing transaction logs effects.
                SetError($"ERR dynamic procedure '{descriptor.Name}' is a verbatim procedure of a stateful group and cannot run inside MULTI/EXEC or a transactional script");
                return;
            }

            if (explicitPropagation && descriptor.Group != null && descriptor.Group.Stateful && session.activeDbId != 0)
            {
                SetError($"ERR dynamic procedure '{descriptor.Name}' belongs to a stateful group and runs only in database 0");
                return;
            }

            if (clusterEnabled && !replay && !txn.DynamicIsReplaying && storeWrapper.clusterProvider.IsReplica() && !descriptor.ReadOnly)
            {
                _ = Interlocked.Increment(ref descriptor.ReplicaRefusals);
                ErrorReply = CmdStrings.RESP_ERR_FLUSHALL_READONLY_REPLICA.ToArray();
                return;
            }

            if (session.HasStableReceiveBuffer)
                rootArgs = args;
            else
                CopyArgs(ref args);

            active = true;
            joined = true;
            posted = false;
            replaying = replay;
            replayTrace = outcomes;
            replayTracePos = 0;
            replayLockSet = null;
            root = descriptor;
            verbatim = explicitPropagation;
            dirty = false;
            aborted = false;
            clusterSlotFailed = false;
            ranStatefulFrame = false;
            reRunnable = false;
            attempt = 1;
            ordinal = 0;
            depth = 0;
            var failed = false;
            var suppressedBefore = txn.DynamicSuppressRecords;
            propagated?.Clear();

            try
            {
                EnsureJoinedLedger(txn);
                if (explicitPropagation)
                    txn.DynamicSuppressRecords = true;

                // Declared keys: inside EXEC they are in the EXEC's batch already; inside a script they are taken
                // here with bounded waits.
                var specs = descriptor.KeySpecs;
                if (specs != null)
                {
                    foreach (var spec in specs)
                    {
                        if (!rootArgs.TryGetKeySearchArgsFromSimpleKeySpec(spec, false, out var search))
                            continue;
                        var mode = (spec.Flags & KeySpecificationFlags.RO) == KeySpecificationFlags.RO ? LockType.Shared : LockType.Exclusive;
                        for (var i = search.firstIdx; i <= search.lastIdx; i += search.step)
                            EnsureLocked(rootArgs.GetArgSliceByRef(i), mode, declared: true);
                    }
                }

                Ok = descriptor.Mode == DynamicMode.Affine
                    ? RunFrameOnOwner(descriptor, ref rootArgs, ref Output)
                    : RunFrame(descriptor, ref rootArgs, ref Output);
            }
            catch (DynamicAttemptAbortedException)
            {
                // Only a clean cluster slot failure aborts a joined command.
                failed = true;
                ResetResult();
                _ = Interlocked.Increment(ref descriptor.SlotFailures);
                session.clusterSession.WriteCachedSlotVerificationMessage(ref Output);
            }
            catch (Exception ex)
            {
                failed = true;
                _ = Interlocked.Increment(ref descriptor.Failures);
                if (ex is not (DynamicBusyException or DynamicSlotException or DynamicCallRejectedException))
                    logger?.LogError(ex, "Dynamic procedure {name} failed", descriptor.Name);
                ResetResult();
                SetError($"ERR dynamic procedure '{descriptor.Name}' failed: {ex.Message}");
            }
            finally
            {
                if (explicitPropagation)
                {
                    txn.DynamicSuppressRecords = suppressedBefore;
                    try
                    {
                        // What the body propagated is logged in the enclosing transaction's frame (started here if this
                        // is its first write), whatever the body's outcome: its effects stand.
                        if (propagated != null && propagated.Count > 0 && !replaying &&
                            !(clusterEnabled && storeWrapper.clusterProvider.IsReplica()))
                        {
                            txn.DynamicMarkWrite();
                            AppendPropagated(txn, framed: false);
                        }
                    }
                    catch (Exception ex)
                    {
                        logger?.LogError(ex, "Failed to log the commands propagated by {name}", descriptor.Name);
                    }
                    propagated?.Clear();
                }

                // Locks and run locks stay with the enclosing transaction; they are released when it ends.
                if (failed)
                    DropPosts();
                else
                    ReleasePosts();
                trace.Clear();
                active = false;
                joined = false;
                replaying = false;
                root = null;
                frame = null;
            }
        }

        /// <summary>
        /// Inside an enclosing transaction the ledger is seeded once from that transaction's key entries and then
        /// shared by all its dynamic commands.
        /// </summary>
        void EnsureJoinedLedger(TransactionManager txn)
        {
            if (joinedLedgerSeeded && txn.DynamicEnclosing)
                return;

            ledger.Clear();
            keySet.Clear();
            SeedLedger(txn);
            joinedLedgerSeeded = true;
            txn.DynamicEnclosing = true;

            if (clusterEnabled && !txn.DynamicIsReplaying)
                SeedJoinedSlotCache(txn);
        }

        /// <summary>
        /// Neither EXEC's multi-key check nor a script's dispatch check leaves an iterative result: reset the cache
        /// (once per enclosing transaction, and again after a check that used it for something else) and seed it with
        /// that transaction's first key.
        /// </summary>
        void SeedJoinedSlotCache(TransactionManager txn)
        {
            var cs = session.clusterSession;
            cs.ResetCachedSlotVerificationResult();
            var firstKey = txn.DynamicEnclosingFirstKey();
            if (firstKey != null && firstKey.Length > 0)
            {
                fixed (byte* ptr = firstKey)
                    _ = cs.NetworkIterativeSlotVerify(PinnedSpanByte.FromPinnedPointer(ptr, firstKey.Length), readOnly: true, session.SessionAsking, waitForStableSlot: false);
            }
        }

        /// <summary>
        /// Called by the session when the transaction that dynamic commands joined (or that an EXEC planned run locks
        /// for) has ended: release the run locks and forget the ledger.
        /// </summary>
        internal void OnEnclosingTransactionEnded()
        {
            ledger.Clear();
            keySet.Clear();
            joinedLedgerSeeded = false;
            ReleaseHeldGroups(keepRoot: false);
            if (ReferenceEquals(ThreadRunLockHolder, this))
                ThreadRunLockHolder = null;
        }

        /// <summary>
        /// The runtime, if any, for which the calling thread holds run locks across an EXEC. While it does, the
        /// owner threads of those groups run nothing but this holder's hops, so work the thread must wait for on such
        /// an owner has to be sent as a hop.
        /// </summary>
        [ThreadStatic]
        internal static DynamicInvocation ThreadRunLockHolder;

        /// <summary>
        /// EXEC planning: take the run locks of the groups its queued dynamic commands recorded, in ascending group
        /// id, holding nothing. They are released when the transaction ends.
        /// </summary>
        internal void PlanExec(List<DynamicGroup> groups)
        {
            groups.Sort(static (a, b) => a.Id.CompareTo(b.Id));
            DynamicGroup previous = null;
            foreach (var group in groups)
            {
                if (ReferenceEquals(group, previous))
                    continue;
                previous = group;
                if (group.Owner.IsHeldBy(this))
                    continue;
                group.Owner.Acquire(this);
                heldGroups.Add(group);
            }

            if (heldGroups.Count > 0)
                ThreadRunLockHolder = this;
        }

        #endregion

        #region Frames

        CustomDynamicProcedure GetInstance(DynamicProcedureDescriptor descriptor)
        {
            // Internal procedures are not in the registry and have no id; the descriptor carries their one instance
            if (descriptor.Id < 0)
                return descriptor.InternalInstance ??= descriptor.Factory();

            if (descriptor.Id >= instances.Length)
                Array.Resize(ref instances, Math.Max(descriptor.Id + 1, instances.Length * 2));
            var instance = instances[descriptor.Id];
            if (instance == null)
            {
                instance = descriptor.Factory() ?? throw new GarnetException($"Factory of dynamic procedure '{descriptor.Name}' returned null");
                instance.respServerSession = session;
                instances[descriptor.Id] = instance;
            }
            return instance;
        }

        /// <summary>Run one frame's body on the current thread.</summary>
        bool RunFrame(DynamicProcedureDescriptor descriptor, ref SessionParseState args, ref MemoryResult<byte> output)
        {
            if (descriptor.Group != null && descriptor.Group.Stateful)
            {
                // Group state is saved with database 0's checkpoints, so its procedures run only there.
                if (session.activeDbId != 0)
                    throw new GarnetException($"dynamic procedure '{descriptor.Name}' belongs to a stateful group and runs only in database 0");
                ranStatefulFrame = true;
            }

            var procedure = GetInstance(descriptor);
            var previous = frame;
            frame = descriptor;
            depth++;

            // An attempt is re-runnable only while every frame entered so far is.
            reRunnable &= descriptor.ReRunnable;
            try
            {
                var input = new CustomProcedureInput(ref args, session.respProtocolVersion);
                return procedure.Execute(new DynamicGarnetApi(this), context, ref input, ref output);
            }
            finally
            {
                frame = previous;
                depth--;
            }
        }

        /// <summary>
        /// Run one frame of an affine procedure on its group's owner thread: inline if this is that thread, otherwise a
        /// hop. A group whose run lock the invocation does not hold yet is entered with a bounded wait.
        /// </summary>
        bool RunFrameOnOwner(DynamicProcedureDescriptor descriptor, ref SessionParseState args, ref MemoryResult<byte> output)
        {
            var group = descriptor.Group;
            var owner = group.Owner;

            // On the owner's own thread the frame runs under whoever holds the run lock (this invocation, or the holder
            // whose work the owner is running): nothing to acquire.
            if (!owner.IsHeldBy(this) && !ReferenceEquals(DynamicOwner.Current, owner))
            {
                // The invocation already holds a version (and possibly buckets): the wait is bounded.
                if (!owner.TryAcquire(this, replaying ? Timeout.InfiniteTimeSpan : WaitTimeout))
                {
                    _ = Interlocked.Increment(ref descriptor.BusyErrors);
                    RecordOutcome(DynamicOutcome.GroupBusy, null);
                    throw new DynamicBusyException(DynamicBusyReason.GroupBusy);
                }

                heldGroups.Add(group);

                // Version-shift rule: a checkpoint that saved this group's state without this invocation's changes
                // must not be followed by changes made in the older version.
                if (group.Stateful && session.txnManager.DynamicVersionShifted)
                {
                    _ = heldGroups.Remove(group);
                    owner.Release(this);
                    if (!dirty && reRunnable && !joined)
                    {
                        aborted = true;
                        throw DynamicAttemptAbortedException.Instance;
                    }
                    _ = Interlocked.Increment(ref descriptor.BusyErrors);
                    RecordOutcome(DynamicOutcome.GroupBusy, null);
                    throw new DynamicBusyException(DynamicBusyReason.GroupBusy);
                }
            }

            if (ReferenceEquals(DynamicOwner.Current, owner))
                return RunFrame(descriptor, ref args, ref output);

            var call = new HopCall { Invocation = this, Descriptor = descriptor, Args = args, Output = output };
            owner.Hop(this, static state =>
            {
                var c = (HopCall)state;
                c.Result = c.Invocation.RunFrame(c.Descriptor, ref c.Args, ref c.Output);
            }, call);
            output = call.Output;
            return call.Result;
        }

        void ReleaseHeldGroups(bool keepRoot)
        {
            if (heldGroups.Count == 0)
                return;

            var rootGroup = keepRoot ? root?.Group : null;
            for (var i = heldGroups.Count - 1; i >= 0; i--)
            {
                var group = heldGroups[i];
                if (ReferenceEquals(group, rootGroup))
                    continue;
                group.Owner.Release(this);
                heldGroups.RemoveAt(i);
            }
        }

        #endregion

        #region Ledger and lock-as-you-go

        void SeedLedger(TransactionManager txn)
        {
            // After the batch lock the entries are sorted; the leftmost entry of each bucket run is the one that
            // holds (and releases) the bucket's latch.
            var entries = txn.DynamicKeyEntries;
            var count = entries.Count;
            var previousBucket = -1L;
            for (var i = 0; i < count; i++)
            {
                var bucket = entries.GetBucketIndex(entries.GetKeyHash(i));
                if (bucket == previousBucket)
                    continue;
                previousBucket = bucket;
                ledger[bucket] = new LedgerEntry { Mode = entries.GetLockType(i), Index = i };
            }
        }

        void RecordKey(long hash, LockType mode)
        {
            if (!keySet.TryGetValue(hash, out var existing) || (existing == LockType.Shared && mode == LockType.Exclusive))
                keySet[hash] = mode;
        }

        /// <summary>
        /// Called at the start of every facade and context call: rethrows an attempt abort, and at replay raises the
        /// outcome the original run recorded at this ordinal.
        /// </summary>
        internal void PreCall()
        {
            if (aborted)
                throw DynamicAttemptAbortedException.Instance;
            if (!active)
                throw new InvalidOperationException("The dynamic procedure API is valid only during Execute");

            ordinal++;
            if (replayTrace != null && replayTracePos < replayTrace.Length && replayTrace[replayTracePos].Ordinal == ordinal)
            {
                var outcome = replayTrace[replayTracePos++];
                throw outcome.Kind switch
                {
                    DynamicOutcome.Busy => new DynamicBusyException(DynamicBusyReason.KeyConflict),
                    DynamicOutcome.GroupBusy => new DynamicBusyException(DynamicBusyReason.GroupBusy),
                    DynamicOutcome.Slot => new DynamicSlotException(outcome.Message),
                    _ => new DynamicCallRejectedException(outcome.Message),
                };
            }
        }

        void RecordOutcome(byte kind, string message)
        {
            if (verbatim && !replaying)
                trace.Add(new DynamicOutcome { Ordinal = ordinal, Kind = kind, Message = message });
        }

        internal DynamicCallRejectedException Rejected(string message)
        {
            RecordOutcome(DynamicOutcome.Rejected, message);
            return new DynamicCallRejectedException(message);
        }

        /// <summary>Lock <paramref name="key"/> for reading on first use (shared), held to the end of the invocation.</summary>
        internal void Read(PinnedSpanByte key)
        {
            PreCall();
            EnsureLocked(key, LockType.Shared);
        }

        /// <summary>
        /// Lock <paramref name="key"/> for writing on first use (exclusive) and mark the invocation dirty, starting the
        /// AOF frame at the first write.
        /// </summary>
        internal void Write(PinnedSpanByte key)
        {
            PreCall();
            EnsureLocked(key, LockType.Exclusive);
            MarkDirty();
        }

        /// <summary>Lock two keys for writing before either is written.</summary>
        internal void Write(PinnedSpanByte key1, PinnedSpanByte key2)
        {
            PreCall();
            EnsureLocked(key1, LockType.Exclusive);
            EnsureLocked(key2, LockType.Exclusive);
            MarkDirty();
        }

        /// <summary>Refuse an operation whose result is not a function of the keyspace in a verbatim frame.</summary>
        internal void RefuseIfVerbatim(string what)
        {
            // A frame that propagates explicitly (a native module) decides itself what replay runs.
            if (verbatim && !(root?.ExplicitPropagation ?? false))
            {
                PreCall();
                throw Rejected($"ERR {what} is not deterministic and cannot be used by a verbatim dynamic procedure");
            }
        }

        internal void MarkDirty()
        {
            if (!dirty)
                dirty = true;
            session.txnManager.DynamicMarkWrite();
        }

        /// <summary>
        /// Make sure the invocation holds <paramref name="key"/>'s bucket in at least <paramref name="mode"/>:
        /// nothing to do if it does, a bounded promotion if it holds it shared and needs exclusive, a bounded
        /// acquisition otherwise. In cluster mode the key's slot is verified first, unless the invocation is a native
        /// module's and the key is not one a command line declared (see <see cref="ModuleSlotRules"/>).
        /// </summary>
        internal void EnsureLocked(PinnedSpanByte key, LockType mode, bool declared = false)
        {
            var txn = session.txnManager;
            var entries = txn.DynamicKeyEntries;
            var hash = entries.GetKeyHash(key);

            if (clusterEnabled && !replaying && !txn.DynamicIsReplaying && (declared || !ModuleSlotRules))
                VerifyLateKey(key, hash, mode);

            var bucket = entries.GetBucketIndex(hash);
            if (ledger.TryGetValue(bucket, out var held))
            {
                if (held.Mode == LockType.Shared && mode == LockType.Exclusive)
                {
                    if (!TryPromote(entries, held.Index))
                        Conflict(hash, mode);
                    ledger[bucket] = new LedgerEntry { Mode = LockType.Exclusive, Index = held.Index };
                    if (txn.DynamicVersionShifted)
                        Conflict(hash, mode);
                }
            }
            else
            {
                var index = TryLock(entries, hash, mode);
                if (index < 0)
                    Conflict(hash, mode);
                ledger[bucket] = new LedgerEntry { Mode = mode, Index = index };

                // Version-shift rule: the key may already hold a record of a newer version.
                if (txn.DynamicVersionShifted)
                    Conflict(hash, mode);
            }

            RecordKey(hash, mode);
        }

        int TryLock(TxnKeyEntries entries, long hash, LockType mode)
        {
            if (!replaying)
                return entries.TryLockAndAddKey(hash, mode, WaitTimeout);

            // Replay never fails an acquisition: it holds the recorded lock set already, and whoever holds this key
            // (a reader on a replica) releases it without waiting for replay.
            while (true)
            {
                var index = entries.TryLockAndAddKey(hash, mode, TimeSpan.FromSeconds(1));
                if (index >= 0)
                    return index;
                if (registry.IsShutdown)
                    throw new GarnetException("Server is shutting down");
            }
        }

        bool TryPromote(TxnKeyEntries entries, int index)
        {
            if (!replaying)
                return entries.TryPromoteKey(index, WaitTimeout);

            while (!entries.TryPromoteKey(index, TimeSpan.FromSeconds(1)))
            {
                if (registry.IsShutdown)
                    throw new GarnetException("Server is shutting down");
            }
            return true;
        }

        /// <summary>
        /// A wait timed out, or the store version moved after an acquisition. A clean, re-runnable top-level attempt is
        /// abandoned and re-run with the key in its declared batch; otherwise the operation reports busy.
        /// </summary>
        void Conflict(long hash, LockType mode)
        {
            RecordKey(hash, mode);

            if (!dirty && reRunnable && !joined)
            {
                aborted = true;
                throw DynamicAttemptAbortedException.Instance;
            }

            if (frame != null)
                _ = Interlocked.Increment(ref frame.BusyErrors);
            RecordOutcome(DynamicOutcome.Busy, null);
            throw new DynamicBusyException(DynamicBusyReason.KeyConflict);
        }

        #endregion

        #region Cluster

        /// <summary>
        /// Verify the declared keys once, before the first attempt and holding nothing, and refuse a procedure that is
        /// not read-only on a replica. On failure the reply is set and false is returned.
        /// </summary>
        bool VerifyAtDispatch(DynamicProcedureDescriptor descriptor)
        {
            var txn = session.txnManager;
            if (txn.DynamicIsReplaying)
                return true;

            var cs = session.clusterSession;
            cs.ResetCachedSlotVerificationResult();

            var specs = descriptor.KeySpecs;
            if (specs != null)
            {
                foreach (var spec in specs)
                {
                    if (!rootArgs.TryGetKeySearchArgsFromSimpleKeySpec(spec, false, out var search))
                        continue;
                    var readOnly = (spec.Flags & KeySpecificationFlags.RO) == KeySpecificationFlags.RO;
                    for (var i = search.firstIdx; i <= search.lastIdx; i += search.step)
                    {
                        if (!cs.NetworkIterativeSlotVerify(rootArgs.GetArgSliceByRef(i), readOnly, session.SessionAsking, waitForStableSlot: false))
                        {
                            _ = Interlocked.Increment(ref descriptor.SlotFailures);
                            cs.WriteCachedSlotVerificationMessage(ref Output);
                            return false;
                        }
                    }
                }
            }

            if (!descriptor.ReadOnly && storeWrapper.clusterProvider.IsReplica())
            {
                _ = Interlocked.Increment(ref descriptor.ReplicaRefusals);
                ErrorReply = CmdStrings.RESP_ERR_FLUSHALL_READONLY_REPLICA.ToArray();
                return false;
            }

            return true;
        }

        /// <summary>
        /// A native module's invocation follows Valkey's cluster rules for the keys its command line did not declare,
        /// not those of a dynamic procedure. The key API is not checked against slot ownership (ValkeyModule_OpenKey
        /// is not): a module indexes, scans and answers from the keys the node holds, on a replica too, and whatever
        /// their slots. The keys of a command the module calls are checked for that call alone (see
        /// <see cref="VerifyCallKeys"/>). A dynamic procedure, in contrast, is held to one slot that this node serves
        /// for everything it touches.
        /// </summary>
        bool ModuleSlotRules => root != null && root.ExplicitPropagation;

        /// <summary>
        /// Set while a native module's key API runs a command to do its work (reading a hash's fields, say): that
        /// command is part of the key API, not a call of the module's.
        /// </summary>
        internal bool KeyApiCall;

        /// <summary>
        /// Under <see cref="ModuleSlotRules"/>, verify the keys of one called command by themselves, as
        /// ValkeyModule_Call does: they hash to one slot, which this node serves to the client the invocation runs
        /// for (a replica serves reads to a client that sent READONLY; an invocation without a client is served by a
        /// primary only). A failure fails that call, not the invocation.
        /// </summary>
        void VerifyCallKeys(ref SessionParseState args, SimpleRespKeySpec[] specs, bool isSubCommand, bool readOnly)
        {
            var txn = session.txnManager;
            if (!clusterEnabled || KeyApiCall || replaying || txn.DynamicIsReplaying || specs == null)
                return;

            var cs = session.clusterSession;
            cs.ResetCachedSlotVerificationResult();
            var served = true;
            foreach (var spec in specs)
            {
                if (!args.TryGetKeySearchArgsFromSimpleKeySpec(spec, isSubCommand, out var search))
                    continue;
                for (var i = search.firstIdx; served && i <= search.lastIdx; i += search.step)
                    served = cs.NetworkIterativeSlotVerify(args.GetArgSliceByRef(i), readOnly, session.SessionAsking, waitForStableSlot: false);
                if (!served)
                    break;
            }

            var message = served ? null : CachedSlotMessage(cs);

            // Inside a transaction or a script the cache holds the enclosing transaction's own check
            if (joined)
                SeedJoinedSlotCache(txn);

            if (served)
                return;

            if (frame != null)
                _ = Interlocked.Increment(ref frame.SlotFailures);
            RecordOutcome(DynamicOutcome.Slot, message);
            throw new DynamicSlotException(message);
        }

        /// <summary>The cluster error of the iterative check that just failed, without its RESP framing.</summary>
        static string CachedSlotMessage(IClusterSession cs)
        {
            var output = new MemoryResult<byte>(null, 0);
            cs.WriteCachedSlotVerificationMessage(ref output);
            var message = "TRYAGAIN";
            if (output.MemoryOwner != null)
            {
                // "-<message>\r\n"
                var span = output.MemoryOwner.Memory.Span[..output.Length];
                if (span.Length > 3)
                    message = Encoding.ASCII.GetString(span[1..^2]);
                output.MemoryOwner.Dispose();
            }
            return message;
        }

        /// <summary>
        /// Verify the slot of a key first named after the declared batch, before it is locked, promoted or used under
        /// a bucket the invocation already holds. A key verified in a mode is not verified again in it.
        /// </summary>
        void VerifyLateKey(PinnedSpanByte key, long hash, LockType mode)
        {
            if (keySet.TryGetValue(hash, out var verified) && (verified == LockType.Exclusive || mode == LockType.Shared))
                return;

            var cs = session.clusterSession;
            if (cs.NetworkIterativeSlotVerify(key, mode == LockType.Shared, session.SessionAsking, waitForStableSlot: false))
                return;

            // The first failure sticks: the iterative check keeps its first error.
            clusterSlotFailed = true;
            if (frame != null)
                _ = Interlocked.Increment(ref frame.SlotFailures);

            if (!dirty)
            {
                // Nothing was written: the invocation ends with the cluster error as its reply (no re-run).
                aborted = true;
                throw DynamicAttemptAbortedException.Instance;
            }

            var message = CachedSlotMessage(cs);
            RecordOutcome(DynamicOutcome.Slot, message);
            throw new DynamicSlotException(message);
        }

        #endregion

        #region Arguments

        /// <summary>Copy <paramref name="args"/> into pinned memory owned by this invocation.</summary>
        void CopyArgs(ref SessionParseState args)
        {
            var total = 0;
            for (var i = 0; i < args.Count; i++)
                total += args.GetArgSliceByRef(i).Length;

            if (ownedArgBuffer == null || ownedArgBuffer.Length < total)
                ownedArgBuffer = GC.AllocateUninitializedArray<byte>(Math.Max(total, 256), pinned: true);

            ownedArgs.Initialize(args.Count);
            fixed (byte* buffer = ownedArgBuffer)
            {
                var offset = 0;
                for (var i = 0; i < args.Count; i++)
                {
                    var source = args.GetArgSliceByRef(i).ReadOnlySpan;
                    source.CopyTo(new Span<byte>(buffer + offset, source.Length));
                    ownedArgs.SetArgument(i, PinnedSpanByte.FromPinnedPointer(buffer + offset, source.Length));
                    offset += source.Length;
                }
            }
            rootArgs = ownedArgs;
        }

        #endregion

        public void Dispose()
        {
            ResetResult();
            DropPosts();
            ReleaseHeldGroups(keepRoot: false);
            DisposeCallProcessor();
        }
    }
}