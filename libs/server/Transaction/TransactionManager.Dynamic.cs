// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Transaction run mode used by dynamic procedures: a MULTI/EXEC-style transaction whose declared keys are locked
    /// as one sorted batch, after which further keys are locked as the body touches them, with bounded waits.
    /// Everything here is additive; no static (non-dynamic) path reads this state.
    /// </summary>
    sealed unsafe partial class TransactionManager
    {
        /// <summary>
        /// Key entries of a transaction that this manager does not own: a transactional Lua script locks its keys in
        /// its own <see cref="TxnKeyEntries"/> and publishes them here for its duration, so that a dynamic procedure
        /// called by the script can join the script's lock set.
        /// </summary>
        TxnKeyEntries externalKeyEntries;
        long externalTxnVersion;

        /// <summary>First key of the published external transaction (used to seed cluster slot verification).</summary>
        internal byte[] ExternalFirstKey { get; private set; }

        /// <summary>True while the session's transaction was begun by an EXEC that is running a script.</summary>
        internal bool ScriptInsideExec { get; set; }

        /// <summary>Publish the lock set and version of a transaction owned by a transactional script.</summary>
        internal void PublishExternalTransaction(TxnKeyEntries entries, long version, byte[] firstKey)
        {
            externalKeyEntries = entries;
            externalTxnVersion = version;
            ExternalFirstKey = firstKey;
        }

        /// <summary>Withdraw what <see cref="PublishExternalTransaction"/> published.</summary>
        internal void UnpublishExternalTransaction()
        {
            externalKeyEntries = null;
            externalTxnVersion = 0;
            ExternalFirstKey = null;
            if (DynamicEnclosing)
                EndDynamicEnclosing();
        }

        /// <summary>
        /// Set when dynamic commands joined the running transaction, or an EXEC planned run locks for queued dynamic
        /// commands: the session's dynamic runtime then holds state (ledger, run locks) that ends with the transaction.
        /// </summary>
        internal bool DynamicEnclosing;

        void EndDynamicEnclosing()
        {
            DynamicEnclosing = false;
            respSession?.DynamicOnEnclosingTransactionEnded();
        }

        /// <summary>
        /// First key of the enclosing transaction (EXEC: its first queued key; a transactional script: its first KEYS
        /// entry), used to seed cluster slot verification of the keys dynamic commands add. Null if there is none.
        /// </summary>
        internal byte[] DynamicEnclosingFirstKey()
        {
            if (externalKeyEntries != null)
                return ExternalFirstKey;
            return clusterEnabled && txnKeysParseState.Count > 0 ? txnKeysParseState.GetArgSliceByRef(0).ToArray() : null;
        }

        /// <summary>True while a transactional script has published its lock set on this manager.</summary>
        internal bool HasExternalTransaction => externalKeyEntries != null;

        /// <summary>The key entries a dynamic invocation records its locks in.</summary>
        internal TxnKeyEntries DynamicKeyEntries => externalKeyEntries ?? keyEntries;

        /// <summary>The store version the running transaction holds.</summary>
        internal long DynamicTxnVersion => externalKeyEntries != null ? externalTxnVersion : txnVersion;

        /// <summary>
        /// True once a checkpoint has moved the store past the version this transaction holds. A lock first taken after
        /// that point may cover a record of the newer version, which an operation of the older version can never update
        /// (it would retry forever while the checkpoint waits for the transaction), so the caller treats it as a conflict.
        /// </summary>
        internal bool DynamicVersionShifted => stateMachineDriver.SystemState.Version > DynamicTxnVersion;

        /// <summary>Whether this manager is replaying a logged invocation (no slot or ACL checks, no replica refusal).</summary>
        internal bool DynamicIsReplaying
        {
            get => IsReplaying;
            set => IsReplaying = value;
        }

        /// <summary>Whether writes of the running transaction are suppressed from the AOF (verbatim propagation).</summary>
        internal bool DynamicSuppressRecords
        {
            get => functionsState.StoredProcMode;
            set => functionsState.StoredProcMode = value;
        }

        /// <summary>Add a declared key (locked with the sorted batch) without marking the transaction as writing.</summary>
        internal void DynamicAddDeclaredKey(PinnedSpanByte key, LockType type) => keyEntries.AddKey(key, type);

        /// <summary>Add a declared key by hash (a key learned by an earlier attempt, or a replayed lock set).</summary>
        internal void DynamicAddDeclaredKeyHash(long keyHash, LockType type) => keyEntries.AddKeyHash(keyHash, type);

        /// <summary>
        /// Start one attempt of a top-level dynamic invocation: acquire the version, begin every context, lock the
        /// declared batch (holding nothing else) and verify the version. Appends no TxnStart; see <see cref="DynamicMarkWrite"/>.
        /// </summary>
        internal void DynamicBegin()
        {
            Debug.Assert(state == TxnState.None);

            // Every context is begun whatever the key specs declare: an unbegun session that refreshes while the index
            // grows would spin for a grow that waits for this transaction's version.
            AddTransactionStoreTypes(TransactionStoreTypes.Main | TransactionStoreTypes.Object | TransactionStoreTypes.Unified);

            // The frame starts lazily, at the first write.
            PerformWrites = false;

            var started = Run(internal_txn: true);
            Debug.Assert(started, "The unbounded batch lock of an internal transaction cannot fail");
        }

        /// <summary>
        /// Called before the first write of a dynamic invocation is forwarded: starts the AOF frame if one is needed and
        /// has not been started. Inside an EXEC this starts the EXEC's frame when Run appended none; inside a transactional
        /// script nothing is appended, since scripts log ordinary records.
        /// </summary>
        internal void DynamicMarkWrite()
        {
            // While records are suppressed (a verbatim frame) nothing follows that a frame would have to enclose
            if (PerformWrites || externalKeyEntries != null || functionsState.StoredProcMode)
                return;

            PerformWrites = true;
            if (appendOnlyFile != null)
            {
                ComputeSublogAccessVector(out var physicalSublogAccessVector, out var virtualSublogAccessVector, out var virtualSublogParticipantCount);
                appendOnlyFile.Log.EnqueueTxn(AofEntryType.TxnStart, txnVersion, stringBasicContext.Session.ID, physicalSublogAccessVector, virtualSublogAccessVector, virtualSublogParticipantCount);
            }
        }

        /// <summary>
        /// Append a frame marker for a group of entries a dynamic invocation propagates as one unit while its own
        /// records are suppressed. Dynamic procedures require a single log, so the marker carries no access vectors.
        /// </summary>
        internal void DynamicAppendMarker(AofEntryType marker)
            => appendOnlyFile?.Log.EnqueueTxn(marker, DynamicTxnVersion, stringBasicContext.Session.ID, 0, null, 0);

        /// <summary>
        /// End a top-level dynamic invocation: append TxnCommit if a frame was started, unlock every held bucket and end
        /// the contexts and the version. The session's WATCH state is left alone.
        /// </summary>
        internal void DynamicEnd() => Commit(internal_txn: true);

        /// <summary>Abandon an attempt that wrote nothing: unlock everything and end the contexts and the version.</summary>
        internal void DynamicAbandon()
        {
            Debug.Assert(!PerformWrites);
            Reset(true);
        }

        /// <summary>Session id under which this transaction's AOF entries are appended.</summary>
        internal int DynamicSessionId => stringBasicContext.Session.ID;

        /// <summary>The AOF this manager appends to, or null.</summary>
        internal GarnetAppendOnlyFile DynamicAppendOnlyFile => appendOnlyFile;

        /// <summary>Whether the transaction has forwarded a write.</summary>
        internal bool DynamicWrote => PerformWrites;

        /// <summary>Lock wait bound for acquisitions made while holding anything.</summary>
        internal TimeSpan DynamicLockWaitTimeout => serverOptions.DynamicLockWaitTimeout;
    }
}