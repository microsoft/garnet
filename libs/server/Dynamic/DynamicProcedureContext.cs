// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// The context of a dynamic procedure invocation. Valid only during <c>Execute</c>, on the thread running the frame.
    /// </summary>
    public sealed class DynamicProcedureContext
    {
        readonly DynamicInvocation invocation;

        internal DynamicProcedureContext(DynamicInvocation invocation)
        {
            this.invocation = invocation;
        }

        internal DynamicInvocation Invocation => invocation;

        /// <summary>
        /// Run a dynamic procedure, or an allowed built-in command, inside this invocation: the callee shares the
        /// invocation's locks, store version and AOF frame. The reply is valid until the next <c>Call</c> or the end
        /// of <c>Execute</c>.
        /// </summary>
        /// <exception cref="DynamicCallRejectedException">The callee may not be called from a dynamic procedure.</exception>
        /// <exception cref="DynamicBusyException">A key or group of the callee could not be locked within the wait timeout.</exception>
        public DynamicReply Call(ReadOnlySpan<byte> name, params PinnedSpanByte[] args)
            => invocation.Call(DynamicCallFlags.None, name, args);

        /// <summary>
        /// As <see cref="Call(ReadOnlySpan{byte}, PinnedSpanByte[])"/>, with flags that apply to built-in commands:
        /// <see cref="DynamicCallFlags.CheckAcl"/> checks the command against the invoking user's ACL, and
        /// <see cref="DynamicCallFlags.Resp3"/> formats the reply in RESP3 (the default is RESP2, whatever the
        /// client's protocol).
        /// </summary>
        public DynamicReply Call(DynamicCallFlags flags, ReadOnlySpan<byte> name, params PinnedSpanByte[] args)
            => invocation.Call(flags, name, args);

        /// <summary>
        /// As <see cref="Call(ReadOnlySpan{byte}, PinnedSpanByte[])"/>, with string arguments (encoded as UTF-8).
        /// </summary>
        public DynamicReply Call(string name, params string[] args)
            => invocation.Call(DynamicCallFlags.None, name, args);

        /// <summary>
        /// Acquire <paramref name="key"/> in shared or exclusive mode exactly as a first access would. Never makes the
        /// invocation dirty, so locking the keys a body will write before its first write keeps the invocation
        /// re-runnable until then.
        /// </summary>
        public void Lock(PinnedSpanByte key, LockType mode)
        {
            if (mode is not (LockType.Shared or LockType.Exclusive))
                throw new ArgumentOutOfRangeException(nameof(mode));
            invocation.PreCall();
            invocation.EnsureLocked(key, mode);
        }

        /// <summary>
        /// Queue an outermost invocation of a dynamic procedure to run after this invocation ends without an exception.
        /// The name and arguments are copied. Returns false when the target queue is full (always true in a verbatim
        /// frame, where an overflow drops the post instead). Posts are not durable.
        /// </summary>
        public bool Post(ReadOnlySpan<byte> name, params PinnedSpanByte[] args)
            => invocation.Post(TimeSpan.Zero, name, args);

        /// <summary>
        /// As <see cref="Post"/>, but the posted invocation runs no earlier than <paramref name="delay"/> after this
        /// invocation ends.
        /// </summary>
        public bool PostAfter(TimeSpan delay, ReadOnlySpan<byte> name, params PinnedSpanByte[] args)
            => invocation.Post(delay, name, args);

        /// <summary>True once a write was forwarded in any frame of the invocation.</summary>
        public bool IsDirty => invocation.IsDirty;

        /// <summary>The attempt of the root body, 1 to 3. Results must not depend on it.</summary>
        public int Attempt => invocation.Attempt;

        /// <summary>True if the frame runs inside MULTI/EXEC or a transactional script.</summary>
        public bool InTransaction => invocation.InTransaction;

        /// <summary>True while the invocation is being re-run from the append-only file (recovery or a replica).</summary>
        public bool IsReplaying => invocation.IsReplaying;

        /// <summary>Mode of the current frame's procedure.</summary>
        public DynamicMode Mode => invocation.Frame?.Mode ?? DynamicMode.Unset;

        /// <summary>Name of the current frame's procedure.</summary>
        public string ProcedureName => invocation.Frame?.Name;

        /// <summary>Affinity group of the current frame's procedure, or null.</summary>
        public string Group => invocation.Frame?.Group?.Name;

        /// <summary>Propagation of the invocation, which the outermost procedure's option governs.</summary>
        public DynamicPropagation Propagation => invocation.IsVerbatim ? DynamicPropagation.Verbatim : DynamicPropagation.Effects;
    }
}
