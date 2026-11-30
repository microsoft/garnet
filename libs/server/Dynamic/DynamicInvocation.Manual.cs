// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using Garnet.common;

namespace Garnet.server
{
    /// <summary>
    /// A client that a procedure body left blocked: the body has returned without the final reply, and the session
    /// that ran it waits for the outcome.
    /// </summary>
    internal interface IDynamicBlockedClient
    {
        /// <summary>
        /// Wait for the client to be unblocked (or to time out) and return the RESP reply to send. Called on the
        /// client's session thread, with no invocation running on the session.
        /// </summary>
        byte[] Complete(RespServerSession session);
    }

    /// <summary>
    /// Manual invocations and blocked clients: what a native module's thread-safe contexts and blocking commands need
    /// from the invocation runtime.
    /// </summary>
    internal sealed unsafe partial class DynamicInvocation
    {
        SessionParseState manualArgs;

        /// <summary>Nesting depth of the running frame (1: the root's own body).</summary>
        internal int Depth => depth;

        /// <summary>The invocation joined an enclosing EXEC or transactional script.</summary>
        internal bool IsJoined => joined;

        /// <summary>
        /// Set by a procedure body that returned leaving its client blocked. The session that ran the invocation takes
        /// it once the invocation has ended, and completes it.
        /// </summary>
        internal IDynamicBlockedClient PendingBlock;

        internal IDynamicBlockedClient TakePendingBlock()
        {
            var pending = PendingBlock;
            PendingBlock = null;
            return pending;
        }

        /// <summary>
        /// Begin a top-level invocation whose body the caller runs itself, between this call and
        /// <see cref="EndManual"/>, on the calling thread. For an affine descriptor the caller holds the group's run
        /// lock for this runtime and acts as the group's owner (see <see cref="DynamicOwner.Impersonate"/>).
        /// There is no re-run: a conflict raises busy.
        /// </summary>
        internal void BeginManual(DynamicProcedureDescriptor descriptor)
        {
            ResetResult();
            if (active)
                throw new GarnetException("An invocation is already running on this session");
            if (descriptor.Group != null && descriptor.Group.Stateful && session.activeDbId != 0)
                throw new GarnetException($"dynamic procedure '{descriptor.Name}' belongs to a stateful group and runs only in database 0");

            manualArgs.Initialize(0);
            rootArgs = manualArgs;
            posted = true;
            replaying = false;
            replayTrace = null;
            replayLockSet = null;
            root = descriptor;

            var txn = session.txnManager;
            active = true;
            joined = false;
            dirty = false;
            ranStatefulFrame = descriptor.Group != null && descriptor.Group.Stateful;
            verbatim = descriptor.Propagation == DynamicPropagation.Verbatim;
            learnedKeys.Clear();
            heldGroups.Clear();
            if (descriptor.Mode == DynamicMode.Affine)
                heldGroups.Add(descriptor.Group);
            attempt = 1;

            try
            {
                BeginAttempt(descriptor, txn);
            }
            catch
            {
                heldGroups.Clear();
                active = false;
                root = null;
                throw;
            }

            reRunnable = false;
            frame = descriptor;
            depth = 1;
        }

        /// <summary>
        /// End a manual invocation: its propagated commands are logged while the locks are held, the transaction
        /// commits and unlocks, and the run locks it holds (the root group's included) are released.
        /// </summary>
        internal void EndManual(bool failed)
        {
            if (!active)
                return;

            var descriptor = root;
            var txn = session.txnManager;
            try
            {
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
                depth = 0;
                session.scratchBufferAllocator.Reset();
            }
        }
    }
}