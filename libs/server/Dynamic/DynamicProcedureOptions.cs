// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;

namespace Garnet.server
{
    /// <summary>
    /// How a dynamic procedure is scheduled.
    /// </summary>
    public enum DynamicMode : byte
    {
        /// <summary>Not set; registration fails.</summary>
        Unset = 0,

        /// <summary>
        /// Runs on the calling thread. Invocations on disjoint keys, and same-key readers, run in parallel.
        /// A keyed procedure must not keep unsynchronized shared in-memory state.
        /// </summary>
        Keyed = 1,

        /// <summary>
        /// Runs on the owner thread of its affinity group, one invocation of the group at a time, so the group's
        /// procedures can share in-memory state without synchronization.
        /// </summary>
        Affine = 2,
    }

    /// <summary>
    /// How the writes of a dynamic procedure reach the append-only file (and replicas).
    /// </summary>
    public enum DynamicPropagation : byte
    {
        /// <summary>
        /// Each write is logged as its own record inside a MULTI/EXEC-style frame that starts at the first write.
        /// Replay applies the records and runs no procedure code.
        /// </summary>
        Effects = 0,

        /// <summary>
        /// The invocation is logged as one entry holding the procedure name and arguments; replay re-runs the
        /// procedure. Required for a procedure whose group state must be rebuilt by replay. The body must be
        /// deterministic given its arguments, the keyspace and its group state.
        /// </summary>
        Verbatim = 1,
    }

    /// <summary>
    /// Flags for the <c>Call</c> method of <see cref="DynamicProcedureContext"/>.
    /// </summary>
    [Flags]
    public enum DynamicCallFlags
    {
        /// <summary>Default: no ACL check, RESP2 reply.</summary>
        None = 0,

        /// <summary>Check the built-in command against the invoking user's ACL before it runs (effects frames only).</summary>
        CheckAcl = 1,

        /// <summary>Format the built-in command's reply in RESP3.</summary>
        Resp3 = 2,
    }

    /// <summary>
    /// Registration options of a dynamic procedure.
    /// </summary>
    public sealed class DynamicProcedureOptions
    {
        /// <summary>Scheduling mode. Required.</summary>
        public DynamicMode Mode { get; init; }

        /// <summary>
        /// Affinity group name. Required for <see cref="DynamicMode.Affine"/>, forbidden for <see cref="DynamicMode.Keyed"/>.
        /// Affine procedures naming the same group share its owner thread and run lock.
        /// </summary>
        public string AffinityGroup { get; init; }

        /// <summary>
        /// Whether the body may be re-run invisibly while the invocation has written nothing (after a lock wait timed
        /// out or a checkpoint moved the store version). Defaults to true for keyed and false for affine procedures.
        /// A procedure of a group with registered state cannot be re-runnable.
        /// </summary>
        public bool? ReRunnable { get; init; }

        /// <summary>How writes are logged; only the option of the outermost procedure of an invocation counts.</summary>
        public DynamicPropagation Propagation { get; init; }

        /// <summary>
        /// With <see cref="DynamicPropagation.Verbatim"/>: nothing is logged unless the body asks for it, command by
        /// command (the propagation model of native modules: Replicate, ReplicateVerbatim and Call with '!').
        /// </summary>
        internal bool ExplicitPropagation { get; init; }

        /// <summary>
        /// Allow registering a verbatim procedure after the server started (native modules loaded at runtime). Replay
        /// still needs the procedure registered before recovery, which is then the operator's concern (--loadmodule).
        /// </summary>
        internal bool AllowAfterStart { get; init; }
    }

    /// <summary>
    /// In-memory state owned by an affinity group and saved with every checkpoint. <see cref="Save"/> and
    /// <see cref="Load"/> run on the group's owner thread while no procedure of the group runs, and must touch only
    /// the state object.
    /// </summary>
    public interface IDynamicGroupState
    {
        /// <summary>Serialize the state as of the checkpoint's version.</summary>
        void Save(Stream stream);

        /// <summary>Replace the state with the one a recovered checkpoint saved.</summary>
        void Load(Stream stream);
    }

    /// <summary>
    /// Why an operation of a dynamic procedure could not proceed.
    /// </summary>
    public enum DynamicBusyReason : byte
    {
        /// <summary>A key lock (or a promotion to exclusive) was not granted within the wait timeout, or the store version moved.</summary>
        KeyConflict = 0,

        /// <summary>The run lock of an affinity group was not granted within the wait timeout.</summary>
        GroupBusy = 1,
    }

    /// <summary>
    /// Thrown by a facade or context call of a dynamic procedure, before the call has any effect, when a lock could
    /// not be taken within the wait timeout and the attempt cannot be re-run invisibly. The invocation keeps the locks
    /// it holds; the body may catch this and finish, try other work, or fail.
    /// </summary>
    public sealed class DynamicBusyException : Exception
    {
        /// <summary>What was busy.</summary>
        public DynamicBusyReason Reason { get; }

        /// <inheritdoc cref="DynamicBusyException"/>
        public DynamicBusyException(DynamicBusyReason reason, string message = null)
            : base(message ?? (reason == DynamicBusyReason.GroupBusy ? "BUSY affinity group is busy" : "BUSY key is locked by another operation"))
        {
            Reason = reason;
        }
    }

    /// <summary>
    /// Thrown when a nested call is refused before the callee runs (a command that is not allowed inside a dynamic
    /// procedure, an operation refused in a verbatim frame, an ACL denial, ...).
    /// </summary>
    public sealed class DynamicCallRejectedException : Exception
    {
        /// <inheritdoc cref="DynamicCallRejectedException"/>
        public DynamicCallRejectedException(string message) : base(message) { }
    }

    /// <summary>
    /// Thrown, before the operation has any effect, when a key first used after the invocation's first write fails
    /// cluster slot verification. Carries the cluster error (MOVED, ASK, CROSSSLOT, TRYAGAIN or CLUSTERDOWN).
    /// </summary>
    public sealed class DynamicSlotException : Exception
    {
        /// <inheritdoc cref="DynamicSlotException"/>
        public DynamicSlotException(string message) : base(message) { }
    }

    /// <summary>
    /// Internal: unwinds the body of an attempt that is abandoned (a clean conflict that will be re-run, or a clean
    /// cluster slot failure). Catching it does not help: every later facade or context call rethrows it.
    /// </summary>
    internal sealed class DynamicAttemptAbortedException : Exception
    {
        internal static readonly DynamicAttemptAbortedException Instance = new();

        private DynamicAttemptAbortedException() : base("dynamic procedure attempt abandoned") { }
    }
}
