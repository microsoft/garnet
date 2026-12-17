// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    [Flags]
    public enum TransactionStoreTypes : byte
    {
        None = 0,
        Main = 1,
        Object = 1 << 1,
        Unified = 1 << 2,
    }

    [Flags]
    internal enum TransactionCommandFlags : byte
    {
        None = 0,
        Writes = 1,
        FlushDb = 1 << 1,
        FlushAll = 1 << 2,
    }

    /// <summary>
    /// Transaction manager
    /// </summary>
    public sealed partial class TransactionManager
    {
        /// <summary>
        /// Disposable to allow <see cref="PromoteToTransaction"/> to be handled with a using block.
        /// </summary>
        public readonly struct TransactionGuard : IDisposable
        {
            internal static readonly TransactionGuard Null = new();

            private readonly TransactionManager txnManager;

            internal TransactionGuard(TransactionManager txnManager)
            {
                this.txnManager = txnManager;
            }

            /// <inheritdoc/>
            public void Dispose()
            {
                txnManager?.Commit(true);
            }
        }

        internal bool AofEnabled => appendOnlyFile != null;

        /// <summary>
        /// Basic context for main store
        /// </summary>
        readonly StringBasicContext stringBasicContext;

        /// <summary>
        /// Transactional context for main store
        /// </summary>
        readonly StringTransactionalContext stringTransactionalContext;

        /// <summary>
        /// Basic context for object store
        /// </summary>
        readonly ObjectBasicContext objectBasicContext;

        /// <summary>
        /// Transactional context for object store
        /// </summary>
        readonly ObjectTransactionalContext objectTransactionalContext;

        /// <summary>
        /// Basic context for unified store
        /// </summary>
        readonly UnifiedBasicContext unifiedBasicContext;

        /// <summary>
        /// Transactional context for unified store
        /// </summary>
        readonly UnifiedTransactionalContext unifiedTransactionalContext;

        // Not readonly to avoid defensive copy
        GarnetWatchApi<BasicGarnetApi> garnetTxPrepareApi;

        // Not readonly to avoid defensive copy
        TransactionalGarnetApi garnetTxMainApi;

        // Not readonly to avoid defensive copy
        BasicGarnetApi garnetTxFinalizeApi;

        // Not readonly to avoid defensive copy
        GarnetWatchApi<ConsistentReadGarnetApi> garnetConsistentTxPrepareApi;

        // Not readonly to avoid defensive copy
        TransactionalConsistentReadGarnetApi garnetConsistentTxRunApi;

        // Not readonly to avoid defensive copy
        ConsistentReadGarnetApi garnetConsistentTxFinalizeApi;

        readonly bool enableConsistentRead;

        private readonly RespServerSession respSession;
        readonly FunctionsState functionsState;
        internal readonly ScratchBufferAllocator scratchBufferAllocator;
        internal readonly ScratchBufferAllocator txnScratchBufferAllocator;
        internal SessionParseState txnKeysParseState;
        private readonly GarnetAppendOnlyFile appendOnlyFile;
        internal readonly WatchedKeysContainer watchContainer;
        private readonly StateMachineDriver stateMachineDriver;
        readonly GarnetServerOptions serverOptions;
        internal int txnStartHead;
        internal int operationCntTxn;

        internal TransactionCommandFlags commandFlags;
        bool PerformWrites => (commandFlags & TransactionCommandFlags.Writes) != 0;
        internal bool ContainsDatabaseFlush => (commandFlags & (TransactionCommandFlags.FlushDb | TransactionCommandFlags.FlushAll)) != 0;
        bool ContainsFlushAll => (commandFlags & TransactionCommandFlags.FlushAll) != 0;
        readonly StoreWrapper storeWrapper;
        readonly GarnetDatabase database;
        GarnetDatabase[] flushLockedDatabases;
        int flushLockCount;

        internal bool HasDatabaseFlushLocks => flushLockCount != 0;

        /// <summary>
        /// State
        /// </summary>
        public TxnState state;
        private const int initialSliceBufferSize = 1 << 10;
        private const int initialKeyBufferSize = 1 << 10;
        readonly ILogger logger;
        long txnVersion;
        private TransactionStoreTypes storeTypes;

        internal StringTransactionalContext StringTransactionalContext
            => stringTransactionalContext;
        internal StringTransactionalUnsafeContext TransactionalUnsafeContext
            => stringBasicContext.Session.TransactionalUnsafeContext;
        internal ObjectTransactionalContext ObjectTransactionalContext
            => objectTransactionalContext;
        internal UnifiedTransactionalContext UnifiedTransactionalContext
            => unifiedTransactionalContext;

        bool IsReplaying { get; set; } = false;

        /// <summary>
        /// Array to keep pointer keys in keyBuffer
        /// </summary>
        private TxnKeyEntries keyEntries;

        private readonly VectorManager vectorManager;

        /// <summary>
        /// True if we need to try and lock <see cref="vectorManager"/>'s ContextMetadata before starting the transaction.
        /// </summary>
        private bool lockVectorManagerContextMetadata;

        /// <summary>
        /// True if <see cref="vectorManager"/>'s ContextMetadata is currently locked.
        /// </summary>
        private bool vectorContextMetadataLocked;

        /// <summary>
        /// True if we need to lock the entire keyspace rather than just a subset of keys.
        /// </summary>
        private bool lockEntireKeyspace;

        /// <summary>
        /// True if all keys need an exclusive lock, whatever the commands in the transaction asked for.
        /// </summary>
        private bool lockKeysExclusively;

        /// <summary>
        /// True if the cluster slots of the keys in this transaction were verified for writes, rather than only for reads.
        /// </summary>
        private bool slotsVerifiedForWrites;

        internal TransactionManager(
            StoreWrapper storeWrapper,
            RespServerSession respSession,
            BasicGarnetApi garnetApi,
            TransactionalGarnetApi transactionalGarnetApi,
            StorageSession storageSession,
            ScratchBufferAllocator scratchBufferAllocator,
            bool clusterEnabled,
            bool enableConsistentRead = false,
            ConsistentReadGarnetApi garnetConsistentApi = default,
            TransactionalConsistentReadGarnetApi transactionalConsistentGarnetApi = default,
            ILogger logger = null,
            int dbId = 0)
        {
            serverOptions = storeWrapper.serverOptions;
            var session = storageSession.stringBasicContext.Session;
            stringBasicContext = session.BasicContext;
            stringTransactionalContext = session.TransactionalContext;

            if (!storeWrapper.serverOptions.DisableObjects)
            {
                var objectSession = storageSession.objectBasicContext.Session;
                objectBasicContext = objectSession.BasicContext;
                objectTransactionalContext = objectSession.TransactionalContext;
            }

            var unifiedStoreSession = storageSession.unifiedBasicContext.Session;
            unifiedBasicContext = unifiedStoreSession.BasicContext;
            unifiedTransactionalContext = unifiedStoreSession.TransactionalContext;

            this.functionsState = storageSession.functionsState;
            this.appendOnlyFile = functionsState.appendOnlyFile;
            this.logger = logger;

            this.respSession = respSession;

            txnScratchBufferAllocator = new ScratchBufferAllocator(
                maxInitialCapacity: storeWrapper.serverOptions.GetSessionScratchBufferMaxRetainedSize());
            watchContainer = new WatchedKeysContainer(initialSliceBufferSize, functionsState.watchVersionMap);
            keyEntries = new TxnKeyEntries(initialSliceBufferSize, unifiedTransactionalContext);
            this.scratchBufferAllocator = scratchBufferAllocator;

            var dbFound = storeWrapper.TryGetDatabase(dbId, out var db);
            Debug.Assert(dbFound);
            this.stateMachineDriver = db.StateMachineDriver;
            this.storeWrapper = storeWrapper;
            this.database = db;

            garnetTxMainApi = transactionalGarnetApi;
            garnetTxPrepareApi = new GarnetWatchApi<BasicGarnetApi>(garnetApi);
            garnetTxFinalizeApi = garnetApi;

            this.enableConsistentRead = enableConsistentRead;
            if (enableConsistentRead)
            {
                garnetConsistentTxPrepareApi = new GarnetWatchApi<ConsistentReadGarnetApi>(garnetConsistentApi);
                garnetConsistentTxRunApi = transactionalConsistentGarnetApi;
                garnetConsistentTxFinalizeApi = garnetConsistentApi;
            }

            this.vectorManager = storageSession.vectorManager;

            this.clusterEnabled = clusterEnabled;
            if (clusterEnabled)
            {
                txnKeysParseState.Initialize(initialKeyBufferSize);
                txnKeysParseState.Count = 0;
            }

            Reset(false);
        }

        /// <summary>
        /// Releases the transaction scratch allocator if it is over its cap, idle, and holds nothing live.
        /// Driven from the session's batch boundary; WATCHed key slices span batches, so the allocator
        /// itself declines to shrink while anything is outstanding.
        /// </summary>
        internal void TrimScratchBuffer() => txnScratchBufferAllocator.Trim();

        /// <summary>
        /// Releases both scratch allocators on the AOF replay path. The caller counts the interval, so this
        /// trims every time it is called.
        /// </summary>
        /// <remarks>
        /// AOF replay reaches this manager through replayed transaction procedures, which grow both scratch
        /// allocators: the prepare phase runs against the watch API, copying every watched key into the
        /// transaction allocator, and the procedure itself builds arguments from the session allocator. The
        /// replay session never enters the network batch boundary, so without this the buffers one wide
        /// procedure grew stay pinned for the lifetime of a replica.
        /// <para>
        /// The transaction allocator is safe to trim while a transaction is in flight, because it
        /// shrinks only when nothing is outstanding. The session allocator has no such guard and is reset at
        /// the start of every procedure rather than at the end, so it is quiescent only between
        /// procedures: it is reset here, as the network batch boundary does, and only outside a transaction.
        /// </para>
        /// </remarks>
        internal void TrimReplayBuffers()
        {
            txnScratchBufferAllocator.Trim();

            // Between records nothing the previous one allocated is live, so the reset that makes the
            // trim effective is safe. A transaction still running owns live slices, so skip it.
            if (state != TxnState.Running)
            {
                scratchBufferAllocator.Reset();
                scratchBufferAllocator.Trim();
            }
        }

        internal void Reset(bool isRunning)
        {
            try
            {
                if (isRunning)
                {
                    try
                    {
                        if (lockEntireKeyspace)
                        {
                            keyEntries.UnlockEntireKeyspace();
                        }
                        else
                        {
                            keyEntries.UnlockAllTransactionKeys();
                        }

                        if (vectorContextMetadataLocked)
                        {
                            vectorManager.UnlockContextMetadata();
                        }

                        // Release contexts
                        if ((storeTypes & TransactionStoreTypes.Main) == TransactionStoreTypes.Main)
                            stringTransactionalContext.EndTransaction();
                        if ((storeTypes & TransactionStoreTypes.Object) == TransactionStoreTypes.Object && !objectBasicContext.IsNull)
                            objectTransactionalContext.EndTransaction();
                        unifiedTransactionalContext.EndTransaction();
                    }
                    finally
                    {
                        stateMachineDriver.EndTransaction(txnVersion);
                    }
                }
            }
            finally
            {
                ReleaseFlushLocks();
            }
            this.txnVersion = 0;
            this.txnStartHead = 0;
            this.operationCntTxn = 0;
            this.state = TxnState.None;
            this.storeTypes = TransactionStoreTypes.None;
            functionsState.StoredProcMode = false;
            this.lockVectorManagerContextMetadata = false;
            this.vectorContextMetadataLocked = false;
            this.commandFlags = TransactionCommandFlags.None;
            this.lockEntireKeyspace = false;
            this.lockKeysExclusively = false;
            this.slotsVerifiedForWrites = false;

            // Reset cluster key parse state
            if (clusterEnabled)
            {
                txnKeysParseState.Count = 0;
                txnScratchBufferAllocator.Reset();
            }
        }

        internal bool RunTransactionProc(byte id, ref CustomProcedureInput procInput, CustomTransactionProcedure proc, ref MemoryResult<byte> output, bool isReplaying = false)
        {
            if (enableConsistentRead)
            {
                return RunTransactionProcInternal(
                    ref garnetConsistentTxPrepareApi,
                    ref garnetConsistentTxRunApi,
                    ref garnetConsistentTxFinalizeApi,
                    id,
                    ref procInput,
                    proc,
                    ref output,
                    isReplaying);
            }
            else
            {
                return RunTransactionProcInternal(
                    ref garnetTxPrepareApi,
                    ref garnetTxMainApi,
                    ref garnetTxFinalizeApi,
                    id,
                    ref procInput,
                    proc,
                    ref output,
                    isReplaying);
            }
        }

        private bool RunTransactionProcInternal<TPrepareApi, TRunApi, TFinalizeApi>(
            ref TPrepareApi garnetTxPrepareApi,
            ref TRunApi garnetTxRunApi,
            ref TFinalizeApi garnetTxFinalizeApi,
            byte id,
            ref CustomProcedureInput procInput,
            CustomTransactionProcedure proc,
            ref MemoryResult<byte> output,
            bool isReplaying = false)
            where TPrepareApi : IGarnetReadApi
            where TRunApi : IGarnetApi
            where TFinalizeApi : IGarnetApi
        {
            var running = false;
            scratchBufferAllocator.Reset();
            IsReplaying = isReplaying;
            try
            {
                // If cluster is enabled reset slot verification state cache
                ResetCacheSlotVerificationResult();

                // Reset logAccess for sharded log
                if (serverOptions.MultiLogEnabled)
                {
                    proc.physicalSublogAccessVector = 0UL;
                    proc.virtualSublogParticipantCount = 0;
                    if (proc.replayTaskAccessVector != null)
                    {
                        foreach (var vector in proc.replayTaskAccessVector)
                            vector.Clear();
                    }
                }

                functionsState.StoredProcMode = true;

                // Prepare phase
                if (!proc.Prepare(garnetTxPrepareApi, ref procInput))
                {
                    Reset(running);
                    return false;
                }

                if (state == TxnState.Aborted)
                {
                    WriteCachedSlotVerificationMessage(ref output);
                    Reset(running);
                    return false;
                }

                // Start the TransactionManager
                if (!Run(fail_fast_on_lock: proc.FailFastOnKeyLockFailure, lock_timeout: proc.KeyLockTimeout))
                {
                    Reset(running);
                    return false;
                }

                running = true;

                // Run main procedure on locked data
                proc.Main(garnetTxRunApi, ref procInput, ref output);

                // Log the transaction to AOF
                Log(id, ref procInput, proc);

                // Transaction Commit
                Commit();
            }
            catch (Exception ex)
            {
                Reset(running);
                logger?.LogError(ex, "TransactionManager.RunTransactionProc error in running transaction proc");
                return false;
            }
            finally
            {
                try
                {
                    // Run finalize procedure at the end.
                    // If the transaction was invoked during AOF replay skip the finalize step altogether
                    // Finalize logs to AOF accordingly, so let the replay pick up the commits from AOF as
                    // part of normal AOF replay.
                    if (!isReplaying)
                    {
                        proc.Finalize(garnetTxFinalizeApi, ref procInput, ref output);
                    }
                }
                catch { }

                // Reset scratch buffer for next txn invocation
                scratchBufferAllocator.Reset();
            }

            return true;
        }

        void Log(byte id, ref CustomProcedureInput procInput, CustomTransactionProcedure proc)
        {
            Debug.Assert(functionsState.StoredProcMode);

            if (PerformWrites && appendOnlyFile != null)
                appendOnlyFile.Log.EnqueueStoredProc(AofEntryType.StoredProcedure, id, txnVersion, stringBasicContext.Session.ID, ref procInput, proc);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool IsSkippingOperations()
        {
            return state == TxnState.Started || state == TxnState.Aborted;
        }

        internal void Abort()
        {
            state = TxnState.Aborted;
        }

        internal void Commit(bool internal_txn = false)
        {
            if (PerformWrites && appendOnlyFile != null && !functionsState.StoredProcMode)
            {
                ComputeSublogAccessVector(out var physicalSublogAccessVector, out var virtualSublogAccessVector, out var virtualSublogParticipantCount);
                appendOnlyFile.Log.EnqueueTxn(AofEntryType.TxnCommit, txnVersion, stringBasicContext.Session.ID, physicalSublogAccessVector, virtualSublogAccessVector, virtualSublogParticipantCount);
            }
            if (!internal_txn)
                watchContainer.Reset();
            Reset(true);
        }

        internal void Watch(PinnedSpanByte key)
        {
            watchContainer.AddWatch(key);

            // Release context
            if ((storeTypes & TransactionStoreTypes.Main) == TransactionStoreTypes.Main)
                stringTransactionalContext.ResetModified((FixedSpanByteKey)key);
            if ((storeTypes & TransactionStoreTypes.Object) == TransactionStoreTypes.Object && !objectBasicContext.IsNull)
                objectTransactionalContext.ResetModified((FixedSpanByteKey)key);
            unifiedTransactionalContext.ResetModified((FixedSpanByteKey)key);
        }

        internal void AddTransactionStoreTypes(TransactionStoreTypes transactionStoreTypes)
        {
            this.storeTypes |= transactionStoreTypes;
        }

        internal void AddTransactionStoreType(StoreType storeType)
        {
            var transactionStoreTypes = storeType switch
            {
                StoreType.Main => TransactionStoreTypes.Main,
                StoreType.Object => TransactionStoreTypes.Object,
                StoreType.All => TransactionStoreTypes.Unified,
                _ => TransactionStoreTypes.None
            };

            this.storeTypes |= transactionStoreTypes;
        }

        internal string GetLockset() => keyEntries.GetLockset();

        internal void GetSlotVerificationInput(byte sessionAsking, out ClusterSlotVerificationInput clusterSlotVerificationInput)
        {
            watchContainer.SaveKeysToKeyList(this);
            // A script can write to keys that the commands of the transaction only read. On a replica those writes are redirected.
            slotsVerifiedForWrites = !keyEntries.IsReadOnly || (lockKeysExclusively && !storeWrapper.clusterProvider.IsReplica());
            clusterSlotVerificationInput = new ClusterSlotVerificationInput
            {
                readOnly = !slotsVerifiedForWrites,
                sessionAsking = sessionAsking,
                // We don't specify key specs here as slot verification will know to iterate over all keys in this context
            };
        }

        void BeginTransaction()
        {
            if ((storeTypes & TransactionStoreTypes.Main) == TransactionStoreTypes.Main)
                stringTransactionalContext.BeginTransaction();
            if ((storeTypes & TransactionStoreTypes.Object) == TransactionStoreTypes.Object && !objectBasicContext.IsNull)
                objectTransactionalContext.BeginTransaction();
            unifiedTransactionalContext.BeginTransaction();
        }

        void LocksAcquired(long txnVersion)
        {
            if ((storeTypes & TransactionStoreTypes.Main) == TransactionStoreTypes.Main)
                stringTransactionalContext.LocksAcquired(txnVersion);
            if ((storeTypes & TransactionStoreTypes.Object) == TransactionStoreTypes.Object && !objectBasicContext.IsNull)
                objectTransactionalContext.LocksAcquired(txnVersion);
            unifiedTransactionalContext.LocksAcquired(txnVersion);
        }

        internal bool Run(bool internal_txn = false, bool fail_fast_on_lock = false, TimeSpan lock_timeout = default)
        {
            const int VectorSetMetadataContextKeySpace = 8;

            // Save watch keys to lock list
            if (!internal_txn)
                watchContainer.SaveKeysToLock(this);

            try
            {
                // Checkpoints hold flush exclusion while waiting for older transaction versions to drain.
                if (ContainsDatabaseFlush)
                    AcquireFlushLocks();

                // Acquire transaction version
                txnVersion = stateMachineDriver.AcquireTransactionVersion();

                // Acquire lock sessions
                BeginTransaction();

                if (lockKeysExclusively && HoldsAnyLock)
                {
                    // Scripts can write to keys that other commands in the transaction only read
                    keyEntries.MakeExclusive();
                    commandFlags |= TransactionCommandFlags.Writes;
                }

                bool lockSuccess;
                if (fail_fast_on_lock)
                {
                    if (lockVectorManagerContextMetadata)
                    {
                        Span<TxnKeyEntry> contextMetadataLocks = stackalloc TxnKeyEntry[VectorSetMetadataContextKeySpace];

                        if (vectorManager.TryLockContextMetadata(lock_timeout, ref contextMetadataLocks))
                        {
                            vectorContextMetadataLocked = true;

                            keyEntries.AddKeys(contextMetadataLocks);

                            if (lockEntireKeyspace)
                            {
                                lockSuccess = keyEntries.TryLockEntireKeyspace(lock_timeout);
                            }
                            else
                            {
                                lockSuccess = keyEntries.TryLockAllKeys(lock_timeout);
                            }
                        }
                        else
                        {
                            lockSuccess = false;
                        }
                    }
                    else
                    {
                        if (lockEntireKeyspace)
                        {
                            lockSuccess = keyEntries.TryLockEntireKeyspace(lock_timeout);
                        }
                        else
                        {
                            lockSuccess = keyEntries.TryLockAllKeys(lock_timeout);
                        }
                    }
                }
                else
                {
                    if (lockVectorManagerContextMetadata)
                    {
                        Span<TxnKeyEntry> contextMetadataLocks = stackalloc TxnKeyEntry[VectorSetMetadataContextKeySpace];

                        vectorManager.LockContextMetadata(ref contextMetadataLocks);

                        vectorContextMetadataLocked = true;

                        keyEntries.AddKeys(contextMetadataLocks);
                    }

                    if (lockEntireKeyspace)
                    {
                        keyEntries.LockEntireKeyspace();
                    }
                    else
                    {
                        keyEntries.LockAllKeys();
                    }

                    lockSuccess = true;
                }

                if (!lockSuccess ||
                    (!internal_txn && !watchContainer.ValidateWatchVersion()))
                {
                    if (!lockSuccess)
                    {
                        this.logger?.LogError("Transaction failed to acquire all the locks on keys to proceed.");
                    }
                    Reset(true);
                    if (!internal_txn)
                        watchContainer.Reset();
                    return false;
                }

                // Verify transaction version
                txnVersion = stateMachineDriver.VerifyTransactionVersion(txnVersion);

                // Update sessions with transaction version
                LocksAcquired(txnVersion);

                // Add TxnStart Marker
                if (PerformWrites && appendOnlyFile != null && !functionsState.StoredProcMode)
                {
                    ComputeSublogAccessVector(out var physicalSublogAccessVector, out var virtualSublogAccessVector, out var virtualSublogParticipantCount);
                    appendOnlyFile.Log.EnqueueTxn(AofEntryType.TxnStart, txnVersion, stringBasicContext.Session.ID, physicalSublogAccessVector, virtualSublogAccessVector, virtualSublogParticipantCount);

#if DEBUG
                    ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Aof_Pause_After_TxnStart);
#endif
                }

                state = TxnState.Running;
                return true;

            }
            catch when (HasDatabaseFlushLocks)
            {
                Reset(txnVersion != 0);
                throw;
            }
        }

        void AcquireFlushLocks()
        {
            flushLockedDatabases = ContainsFlushAll ? storeWrapper.GetDatabasesSnapshot() : [database];
            Array.Sort(flushLockedDatabases, static (left, right) => left.Id.CompareTo(right.Id));
            try
            {
                for (; flushLockCount < flushLockedDatabases.Length; flushLockCount++)
                    flushLockedDatabases[flushLockCount].FlushLock.WriteLock();
            }
            catch
            {
                ReleaseFlushLocks();
                throw;
            }
        }

        void ReleaseFlushLocks()
        {
            while (flushLockCount > 0)
                flushLockedDatabases[--flushLockCount].FlushLock.WriteUnlock();
            flushLockedDatabases = null;
        }

        internal void FlushDatabase(RespCommand cmd, bool unsafeTruncateLog)
        {
            Debug.Assert(HasDatabaseFlushLocks);
            if (cmd == RespCommand.FLUSHDB)
            {
                storeWrapper.FlushDatabaseUnderLock(database, unsafeTruncateLog, AofEntryType.FlushDb);
                return;
            }

            foreach (var db in storeWrapper.GetDatabasesSnapshot())
            {
                var lockHeld = Array.IndexOf(flushLockedDatabases, db) >= 0;
                if (!lockHeld)
                    db.FlushLock.WriteLock();
                try
                {
                    storeWrapper.FlushDatabaseUnderLock(db, unsafeTruncateLog, AofEntryType.FlushAll);
                }
                finally
                {
                    if (!lockHeld)
                        db.FlushLock.WriteUnlock();
                }
            }
        }

        /// <summary>
        /// Compute metadata required for sharded log custom transaction replay
        /// </summary>
        /// <param name="key"></param>
        /// <param name="proc"></param>
        public void ComputeCustomProcShardedLogAccess(PinnedSpanByte key, CustomTransactionProcedure proc)
        {
            // Skip if AOF is disabled
            if (appendOnlyFile == null)
                return;

            // Skip if singleLog
            if (!serverOptions.MultiLogEnabled)
                return;

            var keyHash = GarnetLog.HASH(key);
            if (proc.customProcKeyHashCollection == null)
            {
                // Used with parallel replay, this BitVector will track which replay tasks should participate in the parallel replay of this custom proc.
                proc.replayTaskAccessVector ??= [.. Enumerable.Range(0, appendOnlyFile.Log.Size).Select(_ => new BitVector(AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes))];
                var physicalSublogIdx = appendOnlyFile.Log.GetPhysicalSublogIdx(keyHash);
                var replayIdx = appendOnlyFile.Log.GetReplayTaskIdx(keyHash);

                // Mark physical sublog participating in custom txn proc to help with replay coordination.
                proc.physicalSublogAccessVector |= 1UL << physicalSublogIdx;
                // Mark replay task participation and update count replay tasks participating in replay.
                proc.virtualSublogParticipantCount += proc.replayTaskAccessVector[physicalSublogIdx].SetBit(replayIdx) ? 1 : 0;
            }
            else
                // Keep track of key hashes to update sequence numbers of keys at end of replay
                proc.customProcKeyHashCollection.AddHash(keyHash);
        }

        /// <summary>
        /// Compute metadata required for sharded log transaction replay
        /// </summary>
        /// <param name="physicalSublogAccessVector"></param>
        /// <param name="virtualSublogAccessVector"></param>
        /// <param name="participantCount"></param>
        void ComputeSublogAccessVector(out ulong physicalSublogAccessVector, out BitVector[] virtualSublogAccessVector, out int participantCount)
        {
            physicalSublogAccessVector = 0UL;
            virtualSublogAccessVector = null;
            participantCount = 0;
            // Skip if AOF is disabled
            if (appendOnlyFile == null)
                return;

            // If singleLog no computation is necessary
            if (appendOnlyFile.Log.Size == 1 && appendOnlyFile.Log.ReplayTaskCount == 1)
                return;

            // Initialize only for multi-log
            virtualSublogAccessVector = [.. Enumerable.Range(0, appendOnlyFile.Log.Size).Select(_ => new BitVector(AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes))];

            // Scripts can write to any key that shares a lock with the transaction's keys, on any sublog
            if (lockKeysExclusively)
            {
                for (var sublogIdx = 0; sublogIdx < appendOnlyFile.Log.Size; sublogIdx++)
                {
                    physicalSublogAccessVector |= 1UL << sublogIdx;
                    for (var replayIdx = 0; replayIdx < appendOnlyFile.Log.ReplayTaskCount; replayIdx++)
                        participantCount += virtualSublogAccessVector[sublogIdx].SetBit(replayIdx) ? 1 : 0;
                }
                return;
            }

            // Compute the sublog access bitmap from the transaction's locked keys. keyEntries is populated in both
            // standalone and cluster mode (via SaveKeyEntryToLock), unlike txnKeysParseState which is only filled during
            // cluster slot verification (TxnClusterSlotCheck.SaveKeyArgSlice returns early when !clusterEnabled). The
            // stored keyHash equals GarnetLog.HASH of the key, so it is used directly (no re-hashing).
            for (var i = 0; i < keyEntries.Count; i++)
            {
                var keyHash = keyEntries.GetKeyHash(i);
                var physicalSublogIdx = appendOnlyFile.Log.GetPhysicalSublogIdx(keyHash);
                var replayIdx = appendOnlyFile.Log.GetReplayTaskIdx(keyHash);
                physicalSublogAccessVector |= 1UL << physicalSublogIdx;
                // Calculate sublog access vector for participating replay tasks
                participantCount += virtualSublogAccessVector[physicalSublogIdx].SetBit(replayIdx) ? 1 : 0;
            }
        }

        /// <summary>
        /// Helper to DRY-up the common pattern of promoting to a transaction when two (or more) subcommands need to be made atomic.
        /// 
        /// Returns a disposable that, when <see cref="IDisposable.Dispose"/> is called will commit the transaction if it promoted.
        /// </summary>
        internal TransactionGuard PromoteToTransaction(TransactionStoreTypes storeTypes, PinnedSpanByte key, LockType lockType)
        {
            // We're already in a transaction
            if (state == TxnState.Running)
            {
                return TransactionGuard.Null;
            }

            AddTransactionStoreTypes(storeTypes);
            SaveKeyEntryToLock(key, lockType);

            _ = Run(true);

            return new(this);
        }
    }
}