// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server.Metrics;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Base class for logical database management
    /// </summary>
    internal abstract class DatabaseManagerBase : IDatabaseManager
    {
        /// <inheritdoc/>
        public abstract GarnetDatabase DefaultDatabase { get; }

        /// <inheritdoc/>
        public abstract int DatabaseCount { get; }

        /// <inheritdoc/>
        public abstract int MaxDatabaseId { get; }

        /// <inheritdoc/>
        public abstract GarnetDatabase TryGetOrAddDatabase(int dbId, out bool success, out bool added);

        /// <inheritdoc/>
        public abstract bool TryPauseCheckpoints(int dbId);

        /// <inheritdoc/>
        public abstract void ResumeCheckpoints(int dbId);

        /// <inheritdoc/>
        public abstract ValueTask RecoverCheckpointAsync(bool replicaRecover = false, bool recoverFromToken = false, CheckpointMetadata metadata = null);

        /// <inheritdoc/>
        public abstract Task<CheckpointStatus> TakeCheckpointAsync(bool background, int dbId = -1, CancellationToken token = default, ILogger logger = null);

        /// <inheritdoc/>
        public abstract Task TakeOnDemandCheckpointAsync(DateTimeOffset entryTime, int dbId = 0);

        /// <inheritdoc/>
        public abstract Task TaskCheckpointBasedOnAofSizeLimitAsync(long aofSizeLimit,
            CancellationToken token = default, ILogger logger = null);

        /// <inheritdoc/>
        public abstract Task CommitToAofAsync(CancellationToken token = default, ILogger logger = null);

        /// <inheritdoc/>
        public abstract Task CommitToAofAsync(int dbId, CancellationToken token = default, ILogger logger = null);

        /// <inheritdoc/>
        public abstract Task WaitForCommitToAofAsync(CancellationToken token = default, ILogger logger = null);

        /// <inheritdoc/>
        public abstract ValueTask RecoverAOFAsync();

        /// <inheritdoc/>
        public abstract void VerifyRecoveryIsComplete(bool canBeRepairedBySync = false);

        /// <inheritdoc/>
        public abstract AofAddress ReplayAOF(AofAddress untilAddress);

        /// <inheritdoc/>
        public abstract ValueTask DoCompactionAsync(CancellationToken token = default, ILogger logger = null);

        /// <inheritdoc/>
        public abstract ValueTask<bool> GrowIndexesIfNeededAsync(CancellationToken token = default);

        /// <inheritdoc/>
        public abstract void ExecuteObjectCollection();

        /// <inheritdoc/>
        public abstract void ExpiredKeyDeletionScan();

        /// <inheritdoc/>
        public abstract void StartSizeTrackers(CancellationToken token = default);

        /// <inheritdoc/>
        public abstract void Reset(int dbId = 0);

        /// <inheritdoc/>
        public abstract void ResetRevivificationStats();

        /// <inheritdoc/>
        public abstract void EnqueueCommit(AofEntryType entryType, long version, int dbId = 0);

        /// <inheritdoc/>
        public abstract GarnetDatabase[] GetDatabasesSnapshot();

        /// <inheritdoc/>
        public abstract GarnetDatabase TryGetDatabase(int dbId, out bool found);

        /// <inheritdoc/>
        public abstract void FlushDatabase(bool unsafeTruncateLog, int dbId = 0);

        /// <inheritdoc/>
        public abstract void FlushAllDatabases(bool unsafeTruncateLog);

        /// <inheritdoc/>
        public abstract bool TrySwapDatabases(int dbId1, int dbId2, CancellationToken token = default);

        /// <inheritdoc/>
        public abstract FunctionsState CreateFunctionsState(int dbId = 0, byte respProtocolVersion = ServerOptions.DEFAULT_RESP_VERSION);

        /// <inheritdoc/>
        public abstract void Dispose();

        /// <inheritdoc/>
        public abstract IDatabaseManager Clone(bool enableAof);

        /// <inheritdoc/>
        public abstract void RecoverVectorSets();

        /// <inheritdoc/>
        public TsavoriteKV<StoreFunctions, StoreAllocator> Store => DefaultDatabase.Store;

        /// <inheritdoc/>
        public GarnetAppendOnlyFile AppendOnlyFile => DefaultDatabase.AppendOnlyFile;

        /// <inheritdoc/>
        public DateTimeOffset LastSaveTime => DefaultDatabase.LastSaveTime;

        /// <inheritdoc/>
        public CacheSizeTracker SizeTracker => DefaultDatabase.SizeTracker;

        /// <inheritdoc/>
        public WatchVersionMap VersionMap => DefaultDatabase.VersionMap;

        /// <summary>
        /// Store Wrapper
        /// </summary>
        public readonly StoreWrapper StoreWrapper;

        /// <summary>
        /// Delegate for creating a new logical database
        /// </summary>
        public readonly StoreWrapper.DatabaseCreatorDelegate CreateDatabaseDelegate;

        /// <summary>
        /// The main logger instance associated with the database manager.
        /// </summary>
        protected ILogger Logger;

        /// <summary>
        /// The logger factory used to create logger instances
        /// </summary>
        protected ILoggerFactory LoggerFactory;

        /// <summary>
        /// True if instance has been previously disposed
        /// </summary>
        protected bool Disposed;

        /// <summary>
        /// Whether <see cref="GetCompactionTypeToRun"/> has reported that it runs Lookup compaction in place of Scan compaction; nonzero once it has.
        /// </summary>
        int reportedLookupInPlaceOfScan;

        protected DatabaseManagerBase(StoreWrapper.DatabaseCreatorDelegate createDatabaseDelegate, StoreWrapper storeWrapper)
        {
            this.CreateDatabaseDelegate = createDatabaseDelegate;
            this.StoreWrapper = storeWrapper;
            this.LoggerFactory = storeWrapper.loggerFactory;
        }

        /// <summary>
        /// Recover single database from checkpoint
        /// </summary>
        /// <param name="db">Database to recover</param>
        protected async ValueTask<long> RecoverDatabaseCheckpointAsync(GarnetDatabase db)
        {
            var storeVersion = await db.Store.RecoverAsync().ConfigureAwait(false);
            Logger?.LogInformation("Recovered store to version {storeVersion}", storeVersion);

            db.CheckpointRecovery = new CheckpointRecoveryOutcome { StoreVersion = storeVersion };

            if (storeVersion > 0)
                db.LastSaveTime = DateTimeOffset.UtcNow;

            return storeVersion;
        }

        /// <summary>
        /// Verify that what was recovered for a single database can reconstruct everything that was durably
        /// acknowledged before shutdown, and fail startup when it cannot.
        /// </summary>
        /// <param name="db">Database to verify</param>
        /// <param name="canBeRepairedBySync">True if a full sync from a primary will reconcile this node, in which
        /// case an incomplete local recovery is reported but is not fatal</param>
        protected void VerifyDatabaseRecoveryIsComplete(GarnetDatabase db, bool canBeRepairedBySync)
        {
            // The only unambiguous evidence of an unrecoverable prefix is checkpoint tokens that exist on disk but
            // could not be read. An AOF that begins past the first valid address is expected on its own: a completed
            // checkpoint truncates it, and a diskless-sync replica initializes it at its primary's begin address.
            if (!db.CheckpointRecovery.CheckpointTokensRejected)
                return;

            var serverOptions = StoreWrapper.serverOptions;

            // These modes discard AOF history by design and make no promise of full reconstruction from it.
            if (serverOptions.FastAofTruncate || serverOptions.UseAofNullDevice)
                return;

            if (AofCanReconstructFromOrigin(db, out var aofState))
                return;

            var message = $"Recovery is incomplete: {db.CheckpointRecovery.CandidateTokenCount} HybridLog checkpoint " +
                $"token(s) exist on disk but none could be read ({db.CheckpointRecovery.UnreadableTokenCount} unreadable), " +
                $"and {aofState}, so the checkpointed prefix of the database cannot be reconstructed. " +
                $"The checkpoint artifacts under '{serverOptions.GetStoreCheckpointDirectory(db.Id)}' have been preserved for diagnosis.";

            Logger?.LogError("{message} (DB ID: {id})", message, db.Id);

            if (serverOptions.FailOnRecoveryError && !canBeRepairedBySync)
                throw new GarnetException(message);
        }

        /// <summary>
        /// Determine whether replaying the retained AOF in full would reconstruct the database from nothing.
        /// </summary>
        private static bool AofCanReconstructFromOrigin(GarnetDatabase db, out string state)
        {
            if (db.AppendOnlyFile == null)
            {
                state = "the AOF is disabled";
                return false;
            }

            var beginAddress = db.AppendOnlyFile.Log.BeginAddress;
            for (var sublogIdx = 0; sublogIdx < beginAddress.Length; sublogIdx++)
            {
                if (beginAddress[sublogIdx] != LogAddress.FirstValidAddress)
                {
                    state = $"AOF sublog {sublogIdx} begins at address {beginAddress[sublogIdx]} rather than the first valid address {LogAddress.FirstValidAddress}";
                    return false;
                }
            }

            state = null;
            return true;
        }

        /// <summary>
        /// Asynchronously checkpoint a single database
        /// </summary>
        /// <param name="db">Database to checkpoint</param>
        /// <param name="logger">Logger</param>
        /// <param name="token">Cancellation token</param>
        /// <returns>The checkpoint outcome, including the store tail address covered by a full checkpoint</returns>
        /// <remarks>
        /// Failures are reported through the returned <see cref="CheckpointResult"/> rather than thrown, so that a
        /// background checkpoint cannot tear down the server and so that one database's failure does not abort the
        /// bookkeeping of the other databases checkpointed alongside it.
        /// </remarks>
        protected async Task<CheckpointResult> TakeCheckpointAsync(GarnetDatabase db, ILogger logger = null, CancellationToken token = default)
        {
            var flushLockAcquired = false;
            try
            {
                db.FlushLock.WriteLock(token);
                flushLockAcquired = true;
                await DoCompactionAsync(db, isFromCheckpoint: true, logger).ConfigureAwait(false);
                var lastSaveStoreTailAddress = db.Store.Log.TailAddress;

                var full = db.LastSaveStoreTailAddress == 0 ||
                           lastSaveStoreTailAddress - db.LastSaveStoreTailAddress >= StoreWrapper.serverOptions.FullCheckpointLogInterval;

                var checkpointType = StoreWrapper.serverOptions.UseFoldOverCheckpoints ? CheckpointType.FoldOver : CheckpointType.Snapshot;
                if (!await InitiateCheckpointAsync(db, full, checkpointType, logger, token).ConfigureAwait(false))
                    return CheckpointResult.Failed;

                return CheckpointResult.Succeeded(full ? lastSaveStoreTailAddress : null);
            }
            catch (Exception ex)
            {
                // The caller's logger is optional, so fall back to this manager's logger; otherwise a failed
                // checkpoint leaves no trace at all.
                (logger ?? Logger)?.LogError(ex, "Checkpointing threw exception, DB ID: {id}", db.Id);
            }
            finally
            {
                if (flushLockAcquired)
                    db.FlushLock.WriteUnlock();
            }

            return CheckpointResult.Failed;
        }

        /// <summary>
        /// Record the outcome of a checkpoint attempt on the specified database
        /// </summary>
        /// <param name="db">Database that was checkpointed</param>
        /// <param name="result">Outcome of the checkpoint attempt</param>
        /// <remarks>
        /// The last save time is advanced only for a successful checkpoint. Advancing it for a failed one reports
        /// data to clients (through LASTSAVE, and to the cluster through on-demand checkpointing) as durable when
        /// nothing was written.
        /// </remarks>
        protected static void RecordCheckpointOutcome(GarnetDatabase db, CheckpointResult result)
        {
            db.LastSaveSucceeded = result.IsSuccessful;

            if (!result.IsSuccessful)
                return;

            if (result.StoreTailAddress.HasValue)
                db.LastSaveStoreTailAddress = result.StoreTailAddress.Value;

            db.LastSaveTime = DateTimeOffset.UtcNow;
        }

        /// <summary>
        /// Try to take checkpointing lock for specified database
        /// </summary>
        /// <param name="db">Database to checkpoint</param>
        /// <returns>True if acquired a lock</returns>
        protected static bool TryPauseCheckpoints(GarnetDatabase db)
            => db.CheckpointingLock.TryWriteLock();

        /// <summary>
        /// Release existing checkpointing lock for 
        /// </summary>
        /// <param name="db">Database to checkpoint</param>
        protected static void ResumeCheckpoints(GarnetDatabase db)
            => db.CheckpointingLock.WriteUnlock();

        /// <summary>
        /// Recover a single database from AOF
        /// </summary>
        /// <param name="db">Database to recover</param>
        protected async ValueTask RecoverDatabaseAOFAsync(GarnetDatabase db)
        {
            if (db.AppendOnlyFile == null) return;

            await db.AppendOnlyFile.Log.RecoverAsync(clearAboveTail: StoreWrapper.serverOptions.AofReplayClearAboveTail).ConfigureAwait(false);
            Logger?.LogInformation("Recovered AOF: begin address = {beginAddress}, tail address = {tailAddress}, DB ID: {id}",
                db.AppendOnlyFile.Log.BeginAddress, db.AppendOnlyFile.Log.TailAddress, db.Id);
        }

        /// <summary>
        /// Replay AOF for specified database
        /// </summary>
        /// <param name="aofProcessor">AOF processor</param>
        /// <param name="db">Database to replay</param>
        /// <param name="untilAddress">Tail address</param>
        /// <returns>Tail address</returns>
        protected AofAddress ReplayDatabaseAOF(AofProcessor aofProcessor, GarnetDatabase db, AofAddress untilAddress)
        {
            try
            {
                var replicationOffset = aofProcessor.Recover(db, untilAddress);
                db.LastSaveTime = DateTimeOffset.UtcNow;
                return replicationOffset;
            }
            catch (Exception ex)
            {
                Logger?.LogError(ex, "Error during recovery of AofProcessor");
                if (StoreWrapper.serverOptions.FailOnRecoveryError)
                    throw;
            }

            return default;
        }

        /// <summary>
        /// Reset database
        /// </summary>
        /// <param name="db">Database to reset</param>
        protected void ResetDatabase(GarnetDatabase db)
        {
            try
            {
                if (db.Store.Log.TailAddress > 64)
                    db.Store.Reset();
                db.AppendOnlyFile?.Log.Reset();

                var lastSave = DateTimeOffset.FromUnixTimeSeconds(0);
                db.LastSaveTime = lastSave;
            }
            catch (Exception ex)
            {
                Logger?.LogError(ex, "Error during reset of store");
            }
        }

        /// <summary>
        /// Enqueue AOF commit for single database
        /// </summary>
        /// <param name="db">Database to enqueue commit for</param>
        /// <param name="entryType">AOF entry type</param>
        /// <param name="version">Store version</param>
        protected static void EnqueueDatabaseCommit(GarnetDatabase db, AofEntryType entryType, long version)
        {
            if (db.AppendOnlyFile == null) return;

            db.AppendOnlyFile.Log.EnqueueDatabaseCommit(entryType, version);
        }

        /// <summary>
        /// Flush a single database while the caller holds its flush lock.
        /// </summary>
        /// <param name="db">Database to flush</param>
        /// <param name="unsafeTruncateLog">Truncate log</param>
        internal static void FlushDatabaseCore(GarnetDatabase db, bool unsafeTruncateLog)
        {
            using (db.VectorManager?.BeginFlush())
            {
                db.Store.Log.ShiftBeginAddress(db.Store.Log.TailAddress, truncateLog: unsafeTruncateLog);
            }
        }

        /// <summary>
        /// Flush a database and record its selected AOF truncation boundary.
        /// The caller holds the database flush lock.
        /// </summary>
        /// <param name="db">Database to flush.</param>
        /// <param name="unsafeTruncateLog">Physically truncate the store log.</param>
        /// <param name="entryType">Flush marker type.</param>
        protected void FlushDatabaseWithAof(GarnetDatabase db, bool unsafeTruncateLog, AofEntryType entryType)
        {
            var options = StoreWrapper.serverOptions;
            if (options.EnableCluster && StoreWrapper.clusterProvider.IsReplica())
                ExceptionUtils.ThrowException(new InvalidOperationException("Flush operations are not allowed on replicas."));

            FlushDatabaseCore(db, unsafeTruncateLog);

            // Replay copies can omit the AOF independently of the server options.
            if (!options.EnableAOF || db.AppendOnlyFile == null)
                return;

            var log = db.AppendOnlyFile.Log;
            var boundary = log.TailAddress;
            if (options.EnableCluster)
                StoreWrapper.clusterProvider.SafeTruncateAOF(boundary, out boundary);
            else
                log.TruncateUntil(boundary);
            log.EnqueueSafeFlushAOF(entryType, unsafeTruncateLog, db.Id, boundary);
        }

        void IDatabaseManager.FlushDatabaseUnderLock(GarnetDatabase db, bool unsafeTruncateLog, AofEntryType entryType)
            => FlushDatabaseWithAof(db, unsafeTruncateLog, entryType);

        /// <summary>
        /// Replay a database flush without recording another marker or selecting a new AOF boundary.
        /// </summary>
        /// <param name="db">Database to clear.</param>
        /// <param name="unsafeTruncateLog">Physically truncate the store log.</param>
        /// <param name="truncatedUntil">Recorded AOF boundary, or an empty vector for a legacy flush.</param>
        internal static void ReplayFlushDatabase(GarnetDatabase db, bool unsafeTruncateLog, in AofAddress truncatedUntil)
        {
            db.FlushLock.WriteLock();
            try
            {
                if (truncatedUntil.Length != 0)
                {
                    if (db.AppendOnlyFile == null || truncatedUntil.Length != db.AppendOnlyFile.Log.Size)
                        ExceptionUtils.ThrowException(new GarnetException("The recorded flush boundary does not match the database AOF."));
                    for (var i = 0; i < truncatedUntil.Length; i++)
                    {
                        if (truncatedUntil[i] < 0 || truncatedUntil[i] > db.AppendOnlyFile.Log.GetTailAddress(i))
                            ExceptionUtils.ThrowException(new GarnetException("The recorded flush boundary is outside the database AOF."));
                    }
                }

                FlushDatabaseCore(db, unsafeTruncateLog);
                // Keep truncation logical: replay can still borrow unread bytes from the same AOF page.
                // Fast truncation refreshes that log's epoch and can reclaim the page before replay finishes.
                if (truncatedUntil.Length != 0)
                    db.AppendOnlyFile.Log.TruncateUntil(truncatedUntil);
            }
            finally
            {
                db.FlushLock.WriteUnlock();
            }
        }

        /// <summary>
        /// Grow store indexes for specified database, if necessary
        /// </summary>
        /// <param name="db">Database to grow store indexes for</param>
        /// <returns>True if both store indexes are maxed out</returns>
        protected async ValueTask<bool> GrowIndexesIfNeededAsync(GarnetDatabase db)
        {
            var indexesMaxedOut = true;

            if (!DefaultDatabase.StoreIndexMaxedOut)
            {
                var store = DefaultDatabase.Store;
                if (await GrowIndexIfNeededAsync(StoreWrapper.serverOptions.AdjustedIndexMaxCacheLines, store.OverflowBucketAllocations,
                        () => store.IndexSize, () => store.GrowIndexAsync()).ConfigureAwait(false))
                {
                    db.StoreIndexMaxedOut = true;
                }
                else
                {
                    indexesMaxedOut = false;
                }
            }

            return indexesMaxedOut;
        }

        /// <summary>
        /// Executes a store-wide object collect operation for the specified database
        /// </summary>
        /// <param name="db">Database for object collection</param>
        /// <param name="logger">Logger</param>
        protected void ExecuteObjectCollection(GarnetDatabase db, ILogger logger = null)
        {
            if (db.StoreCollectionDbStorageSession == null)
            {
                var scratchBufferBuilder = new ScratchBufferBuilder();
                var scratchBufferAllocator = new ScratchBufferAllocator();
                db.StoreCollectionDbStorageSession =
                    new StorageSession(StoreWrapper, scratchBufferBuilder, scratchBufferAllocator, null, null, db.Id, readSessionState: null, db.VectorManager, Logger);
            }

            ExecuteHashCollect(db.StoreCollectionDbStorageSession);
            ExecuteSortedSetCollect(db.StoreCollectionDbStorageSession);
        }

        /// <summary>
        /// Execute a store-wide expired key deletion scan operation for the specified database
        /// </summary>
        /// <param name="db">Database</param>
        protected void ExpiredKeyDeletionScan(GarnetDatabase db)
        {
            _ = StoreExpiredKeyDeletionScan(db);
        }

        /// <summary>
        /// Run compaction on specified database
        /// </summary>
        /// <param name="db">Database to run compaction on</param>
        /// <param name="logger">Logger</param>
        /// <param name="isFromCheckpoint">True if called from checkpointing, false if called from background task</param>
        protected async ValueTask DoCompactionAsync(GarnetDatabase db, bool isFromCheckpoint = false, ILogger logger = null)
        {
            try
            {
                // If periodic compaction is enabled and this is called from checkpointing, skip compaction
                if (isFromCheckpoint && StoreWrapper.serverOptions.CompactionFrequencySecs > 0) return;

                await DoCompactionAsync(db, StoreWrapper.runtimeConfig.GetInt(ServerConfigType.COMPACTION_MAX_SEGMENTS), 1,
                    GetCompactionTypeToRun(StoreWrapper.runtimeConfig.GetEnum<LogCompactionType>(ServerConfigType.COMPACTION_TYPE)),
                    StoreWrapper.runtimeConfig.GetBool(ServerConfigType.COMPACTION_FORCE_DELETE));
            }
            catch (Exception ex)
            {
                logger?.LogError(ex,
                    "Exception raised during compaction. AOF tail address = {tailAddress}; AOF committed until address = {commitAddress}; DB ID = {id}",
                    db.AppendOnlyFile.Log.TailAddress, db.AppendOnlyFile.Log.CommittedUntilAddress, db.Id);
                throw;
            }
        }

        /// <summary>
        /// The compaction type to run for the configured <paramref name="compactionType"/>: Lookup in place of Scan when range indexes are enabled.
        /// Scan compaction copies each live record from a temporary copy that it holds outside the store, so it cannot hand PostCopyToTail the
        /// source record from which a range index transfers its tree.
        /// </summary>
        /// <param name="compactionType">The configured compaction type.</param>
        /// <returns>The compaction type to run.</returns>
        LogCompactionType GetCompactionTypeToRun(LogCompactionType compactionType)
        {
            // EnableRangeIndexPreview is what tells this method that range indexes may exist. A server on which range indexes are always
            // available must therefore still run Lookup in place of Scan, unless it can tell efficiently that no range index exists, or Scan
            // compaction can transfer a range index's tree.
            if (compactionType != LogCompactionType.Scan || !StoreWrapper.serverOptions.EnableRangeIndexPreview)
                return compactionType;

            if (Interlocked.Exchange(ref reportedLookupInPlaceOfScan, 1) == 0)
                Logger?.LogWarning("Running Lookup compaction in place of the configured Scan compaction, because range indexes are enabled and Scan compaction cannot transfer a range index to the record it copies.");
            return LogCompactionType.Lookup;
        }

        /// <summary>
        /// Grows index if current size is smaller than max size.
        /// Decision is based on whether overflow bucket allocation is more than a threshold which indicates a contention
        /// in the index leading many allocations to the same bucket.
        /// </summary>
        /// <param name="indexMaxSize"></param>
        /// <param name="overflowCount"></param>
        /// <param name="indexSizeRetriever"></param>
        /// <param name="growAction"></param>
        /// <returns>True if index has reached its max size</returns>
        protected async ValueTask<bool> GrowIndexIfNeededAsync(long indexMaxSize, long overflowCount, Func<long> indexSizeRetriever, Func<Task> growAction)
        {
            Logger?.LogDebug(
                $"IndexAutoGrowTask: checking index size {{indexSizeRetriever}} against max {{indexMaxSize}} with overflow {{overflowCount}}",
                indexSizeRetriever(), indexMaxSize, overflowCount);

            if (indexSizeRetriever() < indexMaxSize &&
                overflowCount > (indexSizeRetriever() * StoreWrapper.serverOptions.IndexResizeThreshold / 100))
            {
                Logger?.LogInformation(
                    $"IndexAutoGrowTask: overflowCount {{overflowCount}} ratio more than threshold {{indexResizeThreshold}}%. Doubling index size...",
                    overflowCount, StoreWrapper.serverOptions.IndexResizeThreshold);
                await growAction().ConfigureAwait(false);
            }

            if (indexSizeRetriever() < indexMaxSize) return false;

            Logger?.LogDebug(
                $"IndexAutoGrowTask: checking index size {{indexSizeRetriever}} against max {{indexMaxSize}} with overflow {{overflowCount}}",
                indexSizeRetriever(), indexMaxSize, overflowCount);
            return true;
        }

        private async ValueTask DoCompactionAsync(GarnetDatabase db, int mainStoreMaxSegments, int numSegmentsToCompact, LogCompactionType compactionType, bool compactionForceDelete)
        {
            if (compactionType == LogCompactionType.None) return;

            var storeLog = db.Store.Log;

            var mainStoreMaxLogSize = (1L << StoreWrapper.serverOptions.SegmentSizeBits(isObj: false)) * mainStoreMaxSegments;

            if (storeLog.ReadOnlyAddress - storeLog.BeginAddress > mainStoreMaxLogSize)
            {
                var readOnlyAddress = storeLog.ReadOnlyAddress;
                var compactLength = (1L << StoreWrapper.serverOptions.SegmentSizeBits(isObj: false)) * (mainStoreMaxSegments - numSegmentsToCompact);
                var untilAddress = readOnlyAddress - compactLength;
                Logger?.LogInformation(
                    "Begin main store compact until {untilAddress}, Begin = {beginAddress}, ReadOnly = {readOnlyAddress}, Tail = {tailAddress}",
                    untilAddress, storeLog.BeginAddress, readOnlyAddress, storeLog.TailAddress);

                switch (compactionType)
                {
                    case LogCompactionType.Shift:
                        storeLog.ShiftBeginAddress(untilAddress, true, compactionForceDelete);
                        break;

                    case LogCompactionType.Scan:
                        storeLog.Compact<PinnedSpanByte, Empty, Empty, GarnetRecordTriggers>(GetCompactionFunctions(db), untilAddress, CompactionType.Scan);
                        if (compactionForceDelete)
                        {
                            await CompactionCommitAofAsync(db).ConfigureAwait(false);
                            storeLog.Truncate();
                        }
                        break;

                    case LogCompactionType.Lookup:
                        storeLog.Compact<PinnedSpanByte, Empty, Empty, GarnetRecordTriggers>(GetCompactionFunctions(db), untilAddress, CompactionType.Lookup);
                        if (compactionForceDelete)
                        {
                            await CompactionCommitAofAsync(db).ConfigureAwait(false);
                            storeLog.Truncate();
                        }
                        break;
                }

                Logger?.LogInformation(
                    "End store compact until {untilAddress}, Begin = {beginAddress}, ReadOnly = {readOnlyAddress}, Tail = {tailAddress}",
                    untilAddress, storeLog.BeginAddress, readOnlyAddress, storeLog.TailAddress);
            }
        }

        /// <summary>
        /// The compaction functions for <paramref name="db"/>'s store: its record triggers, which drop records whose expiration has passed, or on a
        /// replica their copy that keeps most of those records (see <see cref="GarnetRecordTriggers.ForReplicaCompaction"/>).
        /// </summary>
        /// <param name="db">The database to compact.</param>
        GarnetRecordTriggers GetCompactionFunctions(GarnetDatabase db)
            => StoreWrapper.serverOptions.EnableCluster && StoreWrapper.clusterProvider.IsReplica()
                ? db.Store.StoreFunctions.recordTriggers.ForReplicaCompaction()
                : db.Store.StoreFunctions.recordTriggers;

        private ValueTask CompactionCommitAofAsync(GarnetDatabase db)
        {
            // If we are the primary, we commit the AOF.
            // TODO: replica should instead wait until the next AOF commit is done via primary
            if (StoreWrapper.serverOptions.EnableAOF)
            {
                // Replica does not commit here because it would clobber AOF addresses.
                if (!(StoreWrapper.serverOptions.EnableCluster && StoreWrapper.clusterProvider.IsReplica()))
                {
                    if (db.AppendOnlyFile != null)
                        return db.AppendOnlyFile.Log.CommitAsync();
                }
            }

            return default;
        }

        /// <summary>
        /// Asynchronously initiate a single database checkpoint
        /// </summary>
        /// <remarks>
        /// If the store's state machine driver is running another state machine, such as an index resize or an index cleanup, the checkpoint
        /// waits for it to end and then runs, unless <paramref name="cancellationToken"/> is cancelled or the server shuts down first.
        /// </remarks>
        /// <param name="db">Database to checkpoint</param>
        /// <param name="full">True if full checkpoint should be initiated</param>
        /// <param name="checkpointType">Type of checkpoint</param>
        /// <param name="logger">Logger</param>
        /// <param name="cancellationToken">Ends a wait for another state machine to end</param>
        /// <returns>True if the checkpoint ran to completion</returns>
        private async Task<bool> InitiateCheckpointAsync(GarnetDatabase db, bool full, CheckpointType checkpointType,
            ILogger logger = null, CancellationToken cancellationToken = default)
        {
            logger?.LogInformation("Initiating checkpoint; full = {full}, type = {checkpointType}, dbId = {dbId}", full, checkpointType, db.Id);

            (bool success, Guid token) checkpointResult = default;

            IStateMachine sm;
            if (full)
            {
                sm = Checkpoint.Full(db.Store, checkpointType, out checkpointResult.token);
            }
            else
            {
                sm = Checkpoint.HybridLogOnly(db.Store, checkpointType, out checkpointResult.token);
            }

            // The driver runs one state machine at a time and refuses another at once, so wait for a running one to end and try again. The AOF
            // address that the checkpoint covers is captured again before each attempt, so that it always precedes the checkpoint's version shift.
            var checkpointCoveredAofAddress = CaptureCheckpointCoveredAofAddress(db, logger);
            CancellationTokenSource waitCts = null;
            try
            {
                for (var attempt = 0; !(checkpointResult.success = await db.StateMachineDriver.RunAsync(sm).ConfigureAwait(false)); attempt++)
                {
                    if (waitCts == null)
                    {
                        (logger ?? Logger)?.LogInformation(
                            "Checkpoint is waiting for another state machine operation to finish, DB ID: {id}", db.Id);
                        waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken,
                            StoreWrapper.ctsCommit?.Token ?? CancellationToken.None);
                    }
                    if (!await GarnetDatabase.WaitToRetryStateMachineAsync(attempt, waitCts.Token).ConfigureAwait(false))
                        break;
                    checkpointCoveredAofAddress = CaptureCheckpointCoveredAofAddress(db, logger);
                }
            }
            finally
            {
                waitCts?.Dispose();
            }

            if (!checkpointResult.success)
            {
                // The wait for another state machine operation (such as an index resize) was cancelled, so the checkpoint never ran.
                // Nothing was written, so the AOF must not be truncated and no checkpoint entry may be registered with the cluster -
                // both would discard data this checkpoint does not cover.
                (logger ?? Logger)?.LogWarning(
                    "Checkpoint did not run: it was cancelled while another state machine operation was in progress, DB ID: {id}", db.Id);
                return false;
            }

            // If cluster is enabled the replication manager is responsible for truncating AOF
            if (StoreWrapper.serverOptions.EnableCluster && StoreWrapper.serverOptions.EnableAOF)
            {
                StoreWrapper.clusterProvider.AddNewCheckpointEntry(full, checkpointCoveredAofAddress,
                    checkpointResult.token, checkpointResult.token);
            }
            else
            {
                db.AppendOnlyFile?.Log.TruncateUntil(checkpointCoveredAofAddress);
                db.AppendOnlyFile?.Log.Commit();
            }

            RunPostCheckpointCleanup(
                () => db.Store.Log.ClearSerializedObjectData(db.Store.Log.ReadOnlyAddress, db.Store.Log.TailAddress),
                db.Id,
                logger ?? Logger);

            logger?.LogInformation("Completed checkpoint for DB ID: {id}", db.Id);
            return true;
        }

        /// <summary>
        /// Capture the AOF address that a checkpoint about to start covers, and record it for the checkpoint's metadata.
        /// </summary>
        /// <param name="db">Database to checkpoint</param>
        /// <param name="logger">Logger</param>
        /// <returns>The AOF address below which every write is in the checkpoint</returns>
        private AofAddress CaptureCheckpointCoveredAofAddress(GarnetDatabase db, ILogger logger)
        {
            var checkpointCoveredAofAddress = AofAddress.Create(StoreWrapper.serverOptions.AofPhysicalSublogCount, 0);
            if (db.AppendOnlyFile != null)
            {
                if (StoreWrapper.serverOptions.EnableCluster)
                    StoreWrapper.clusterProvider.OnCheckpointInitiated(ref checkpointCoveredAofAddress);
                else
                {
                    checkpointCoveredAofAddress = db.AppendOnlyFile.Log.TailAddress;
                    StoreWrapper.StoreCheckpointManager.SetCurrentSafeAofAddress(ref checkpointCoveredAofAddress);
                }

                if (checkpointCoveredAofAddress.AnyGreater(0))
                    logger?.LogInformation("Will truncate AOF to {tailAddress} after checkpoint (files deleted after next commit), dbId = {dbId}", checkpointCoveredAofAddress, db.Id);
            }
            return checkpointCoveredAofAddress;
        }

        internal static void RunPostCheckpointCleanup(Action cleanup, int dbId, ILogger logger)
        {
            try
            {
                cleanup();
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "Unable to clear serialized object data after checkpoint completion, DB ID: {id}", dbId);
            }
        }

        private static void ExecuteHashCollect(StorageSession storageSession)
        {
            var header = new RespInputHeader(GarnetObjectType.Hash) { HashOp = HashOperation.HCOLLECT };
            var input = new ObjectInput(header);

            ReadOnlySpan<PinnedSpanByte> key = [PinnedSpanByte.FromPinnedSpan("*"u8)];
            storageSession.HashCollect(key, ref input, ref storageSession.objectBasicContext);
            storageSession.scratchBufferBuilder.Reset();
        }

        private static void ExecuteSortedSetCollect(StorageSession storageSession)
        {
            storageSession.SortedSetCollect(ref storageSession.objectBasicContext);
            storageSession.scratchBufferBuilder.Reset();
        }

        /// <inheritdoc/>
        public abstract (long numExpiredKeysFound, long totalRecordsScanned) ExpiredKeyDeletionScan(int dbId);

        protected (long numExpiredKeysFound, long totalRecordsScanned) StoreExpiredKeyDeletionScan(GarnetDatabase db)
        {
            if (db.StoreExpiredKeyDeletionDbStorageSession == null)
            {
                var scratchBufferBuilder = new ScratchBufferBuilder();
                var scratchBufferAllocator = new ScratchBufferAllocator();
                db.StoreExpiredKeyDeletionDbStorageSession = new StorageSession(StoreWrapper, scratchBufferBuilder, scratchBufferAllocator, null, null, db.Id, readSessionState: null, db.VectorManager, Logger);
            }

            var scanFrom = StoreWrapper.store.Log.ReadOnlyAddress;
            var scanUntil = StoreWrapper.store.Log.TailAddress;
            var (deletedCount, totalCount) = db.StoreExpiredKeyDeletionDbStorageSession.ExpiredKeyDeletionScan(scanFrom, scanUntil);
            Logger?.LogDebug(
                "Store - Deleted {deletedCount} keys out {totalCount} records in range {scanFrom} to {scanUntil} for DB {id}",
                deletedCount, totalCount, scanFrom, scanUntil, db.Id);

            return (deletedCount, totalCount);
        }

        /// <inheritdoc/>
        public abstract (long KeyCount, long ExpireCount) GetKeyspaceStats(int dbId, bool inTransaction);

        /// <summary>
        /// Count live keys and live keys with an expiration set for the given database via a full store scan.
        /// </summary>
        /// <param name="db">Database to scan.</param>
        /// <returns>A tuple of (live keys, live keys with an expiration set).</returns>
        protected (long keyCount, long expireCount) GetDatabaseKeyspaceStats(GarnetDatabase db, bool inTransaction)
        {
            var session =
                db.RentKeySpaceScanStorageSession(
                    (Self: this, DB: db),
                    static t =>
                    {
                        var scratchBufferBuilder = new ScratchBufferBuilder();
                        var scratchBufferAllocator = new ScratchBufferAllocator();
                        return new StorageSession(t.Self.StoreWrapper, scratchBufferBuilder, scratchBufferAllocator, null, null, t.DB.Id, readSessionState: null, t.DB.VectorManager, t.Self.Logger);
                    }
                );

            try
            {
                return session.KeyspaceStats(inTransaction);
            }
            finally
            {
                db.ReturnKeySpaceScanStorageSession(session);
            }
        }

        /// <inheritdoc/>
        public abstract (HybridLogScanMetrics mainStore, HybridLogScanMetrics objectStore)[] CollectHybridLogStats();

        protected (HybridLogScanMetrics mainStore, HybridLogScanMetrics objectStore) CollectHybridLogStatsForDb(GarnetDatabase db)
        {
            var functionsState = CreateFunctionsState();
            var mainStoreSessionFunctions = new MainSessionFunctions(functionsState);
            var mainStoreStats = CollectHybridLogStats(db, db.Store, mainStoreSessionFunctions);

            var objectSessionFunctions = new ObjectSessionFunctions(functionsState);
            var objectStoreStats = CollectHybridLogStats(db, db.Store, objectSessionFunctions);

            return (mainStoreStats, objectStoreStats);
        }

        private HybridLogScanMetrics CollectHybridLogStats<TFuncs, TAllocator, TInput, TOutput>(
            GarnetDatabase db,
            TsavoriteKV<TFuncs, TAllocator> store,
            ISessionFunctions<TInput, TOutput, long> sessionFunctions)
            where TFuncs : IStoreFunctions
            where TAllocator : IAllocator<TFuncs>
        {
            if (db.HybridLogStatScanStorageSession == null)
            {
                var scratchBufferBuilder = new ScratchBufferBuilder();
                var scratchBufferAllocator = new ScratchBufferAllocator();
                db.HybridLogStatScanStorageSession = new StorageSession(StoreWrapper, scratchBufferBuilder, scratchBufferAllocator, null, null, db.Id, readSessionState: null, db.VectorManager, Logger);
            }

            using var session = store.NewSession<FixedSpanByteKey, TInput, TOutput, long, ISessionFunctions<TInput, TOutput, long>>(sessionFunctions);
            var basicContext = session.BasicContext;
            // region: Immutable || Mutable
            // state: RCUdSealed || RCUdUnsealed || Tombstoned || ElidedFromHashIndex || Live
            var scanMetrics = new HybridLogScanMetrics();
            var fromAddr = store.Log.HeadAddress;
            var toAddr = store.Log.TailAddress;
            using var iter = store.Log.Scan(fromAddr, toAddr, includeClosedRecords: true);
            // Records can be in readonly region, or mutable region
            while (iter.GetNext())
            {
                string region = iter.CurrentAddress >= db.Store.Log.ReadOnlyAddress ? "Mutable" : "Immutable";
                string state = "Live";
                if (iter.Info.IsSealed)
                {
                    // while the server is live, this is true for RCUd records, when we recover from checkpoints, we unseal the records, so some RCUd records may not be sealed
                    state = "RCUdSealed";
                }
                else if (iter.Info.Invalid)
                {
                    // Setting invalid is done when a record has been elided from the hash index
                    state = "ElidedFromHashIndex";
                }
                else if (iter.Info.Tombstone)
                {
                    state = "Tombstoned";
                }
                else if (!basicContext.ContainsKeyInMemory((FixedSpanByteKey)iter.Key, out long tempKeyAddress, fromAddr).Found || iter.CurrentAddress != tempKeyAddress)
                {
                    // check if this was a record that RCUd by checking if the key when queried via hash index points to the same address
                    state = "RCUdUnsealed";
                }
                long size = iter.NextAddress - iter.CurrentAddress;
                scanMetrics.AddScanMetric(region, state, size);
            }
            return scanMetrics;
        }
    }
}