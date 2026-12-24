// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Represents a logical database in Garnet
    /// </summary>
    public class GarnetDatabase : IDisposable
    {
        /// <summary>
        /// Default size for version map
        /// </summary>
        // TODO: Change map size to a reasonable number
        const int DefaultVersionMapSize = 1 << 16;

        /// <summary>
        /// Database ID
        /// </summary>
        public int Id { get; }

        /// <summary>
        /// Store
        /// </summary>
        public TsavoriteKV<StoreFunctions, StoreAllocator> Store { get; }

        /// <summary>
        /// Epoch instance used by server
        /// </summary>
        public LightEpoch Epoch { get; }

        /// <summary>
        /// Common state machine driver used by Garnet
        /// </summary>
        public StateMachineDriver StateMachineDriver { get; }

        /// <summary>
        /// Size Tracker
        /// </summary>
        public CacheSizeTracker SizeTracker { get; }

        /// <summary>
        /// AOF log
        /// </summary>
        public GarnetAppendOnlyFile AppendOnlyFile { get; }

        /// <summary>
        /// Version map
        /// </summary>
        public WatchVersionMap VersionMap { get; }

        /// <summary>
        /// Tail address of store log at last save
        /// </summary>
        public long LastSaveStoreTailAddress;

        /// <summary>
        /// Last time checkpoint of database was taken
        /// </summary>
        public DateTimeOffset LastSaveTime;

        /// <summary>
        /// True if the most recent checkpoint attempt for this database completed, false if it failed. Reported to
        /// clients as <c>rdb_last_bgsave_status</c>; a background save's failure cannot be reported in its reply.
        /// </summary>
        public bool LastSaveSucceeded;

        /// <summary>
        /// What checkpoint recovery found on disk and what it recovered at startup
        /// </summary>
        public CheckpointRecoveryOutcome CheckpointRecovery;

        /// <summary>
        /// True if database's store index has maxed-out
        /// </summary>
        public bool StoreIndexMaxedOut;

        /// <summary>
        /// Reader-Writer lock for database checkpointing
        /// </summary>
        public SingleWriterMultiReaderLock CheckpointingLock;

        /// <summary>
        /// Excludes database flushes from checkpoint and replication snapshot preparation.
        /// </summary>
        public readonly common.ReaderWriterLock FlushLock = new();

        /// <summary>
        /// Per-DB VectorManager
        /// 
        /// Contexts, metadata, and associated namespaces are DB-specific, and meaningless
        /// outside of the container DB.
        /// </summary>
        public readonly VectorManager VectorManager;

        /// <summary>
        /// RangeIndex (BfTree) manager for this database.
        /// Created early and passed to the store's GarnetRecordDisposer for eviction cleanup.
        /// </summary>
        public readonly RangeIndexManager RangeIndexManager;

        /// <summary>
        /// Storage session intended for store-wide object collection operations
        /// </summary>
        internal StorageSession StoreCollectionDbStorageSession;

        /// <summary>
        /// Storage session intended for store expired key deletion operations
        /// </summary>
        internal StorageSession StoreExpiredKeyDeletionDbStorageSession;

        internal StorageSession HybridLogStatScanStorageSession;

        private KVSettings KvSettings;

        bool disposed = false;

        /// <summary>
        /// Cached storage session intended for INFO KEYSPACE scans.
        /// 
        /// Must be obtained via <see cref="RentKeySpaceScanStorageSession"/> and returned via <see cref="ReturnKeySpaceScanStorageSession(StorageSession)"/>.
        /// </summary>
        private StorageSession keyspaceScanStorageSession;

        public GarnetDatabase(int id, TsavoriteKV<StoreFunctions, StoreAllocator> store, KVSettings kvSettings, LightEpoch epoch, StateMachineDriver stateMachineDriver,
                CacheSizeTracker sizeTracker, GarnetAppendOnlyFile appendOnlyFile, bool storeIndexMaxedOut, VectorManager vectorManager, RangeIndexManager rangeIndexManager)
            : this()
        {
            Id = id;
            Store = store;
            KvSettings = kvSettings;
            Epoch = epoch;
            StateMachineDriver = stateMachineDriver;
            SizeTracker = sizeTracker;
            AppendOnlyFile = appendOnlyFile;
            StoreIndexMaxedOut = storeIndexMaxedOut;
            VectorManager = vectorManager;
            RangeIndexManager = rangeIndexManager;
        }

        public GarnetDatabase(int id, GarnetDatabase srcDb, bool enableAof, bool copyLastSaveData = false) : this()
        {
            Id = id;
            Store = srcDb.Store;
            KvSettings = srcDb.KvSettings;
            Epoch = srcDb.Epoch;
            StateMachineDriver = srcDb.StateMachineDriver;
            SizeTracker = srcDb.SizeTracker;
            AppendOnlyFile = enableAof ? srcDb.AppendOnlyFile : null;
            StoreIndexMaxedOut = srcDb.StoreIndexMaxedOut;
            VectorManager = srcDb.VectorManager;
            RangeIndexManager = srcDb.RangeIndexManager;
            FlushLock = srcDb.FlushLock;

            if (copyLastSaveData)
            {
                LastSaveTime = srcDb.LastSaveTime;
                LastSaveStoreTailAddress = srcDb.LastSaveStoreTailAddress;
                LastSaveSucceeded = srcDb.LastSaveSucceeded;
            }
        }

        public GarnetDatabase()
        {
            VersionMap = new WatchVersionMap(DefaultVersionMapSize);
            LastSaveStoreTailAddress = 0;
            LastSaveTime = DateTimeOffset.FromUnixTimeSeconds(0);

            // Matches Redis, which reports rdb_last_bgsave_status as ok until a save actually fails.
            LastSaveSucceeded = true;
        }

        /// <summary>
        /// Obtain a <see cref="StorageSession"/> for scanning the keyspace.
        /// 
        /// Under low concurrency this will reuse previously allocated sessions.
        /// 
        /// Must be returned via <see cref="ReturnKeySpaceScanStorageSession(StorageSession)"/> once no longer in use.
        /// </summary>
        internal StorageSession RentKeySpaceScanStorageSession<TInput>(TInput input, Func<TInput, StorageSession> factory)
        {
            return Interlocked.Exchange(ref keyspaceScanStorageSession, null) ?? factory(input);
        }

        /// <summary>
        /// Return a session (allowing it to be cached for future use) obtained via <see cref="RentKeySpaceScanStorageSession"/>.
        /// 
        /// Cleans up any session that could not be saved off for reuse.
        /// </summary>
        internal void ReturnKeySpaceScanStorageSession(StorageSession session)
        {
            var res = Interlocked.CompareExchange(ref keyspaceScanStorageSession, session, null);

            // Cleanup session if we already have one cached
            if (res != null)
            {
                session.Dispose();
            }
        }

        /// <summary>
        /// Take a streaming checkpoint while excluding database flushes.
        /// </summary>
        /// <param name="iteratorFunctions">Streaming snapshot callbacks.</param>
        /// <param name="cancellationToken">Cancellation token for lock acquisition and checkpoint execution.</param>
        /// <returns>The checkpoint outcome and token.</returns>
        public async ValueTask<(bool success, Guid token)> TakeStreamingCheckpointAsync(
            IStreamingSnapshotIteratorFunctions iteratorFunctions, CancellationToken cancellationToken = default)
        {
            FlushLock.WriteLock(cancellationToken);
            try
            {
                return await TakeStreamingCheckpointUnderFlushLockAsync(iteratorFunctions, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                FlushLock.WriteUnlock();
            }
        }

        /// <summary>
        /// Take a streaming checkpoint while the caller retains the database flush lock until completion.
        /// </summary>
        /// <remarks>
        /// If the store's state machine driver is running another state machine, such as an index resize or an index cleanup, this waits for it to
        /// end and then starts the checkpoint, unless <paramref name="cancellationToken"/> is cancelled first.
        /// </remarks>
        /// <param name="iteratorFunctions">Streaming snapshot callbacks.</param>
        /// <param name="cancellationToken">Cancellation token for checkpoint execution.</param>
        /// <returns>The checkpoint outcome and token.</returns>
        public async ValueTask<(bool success, Guid token)> TakeStreamingCheckpointUnderFlushLockAsync(
            IStreamingSnapshotIteratorFunctions iteratorFunctions, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            bool success;
            Guid checkpointToken;
            Task checkpointCompletion;
            for (var attempt = 0; !(success = Store.TryInitiateFullCheckpoint(out checkpointToken, out checkpointCompletion,
                CheckpointType.StreamingSnapshot, iteratorFunctions, cancellationToken)); attempt++)
            {
                if (!await WaitToRetryStateMachineAsync(attempt, cancellationToken).ConfigureAwait(false))
                    break;
            }

            // Waits for this checkpoint's own outcome, which it reports even if the checkpoint ended before the wait began
            if (success)
                await Store.CompleteCheckpointAsync(checkpointCompletion).ConfigureAwait(false);
            return (success, checkpointToken);
        }

        /// <summary>The longest wait between attempts to start a state machine while another one runs.</summary>
        const int MaxStateMachineRetryDelayMs = 100;

        /// <summary>
        /// Wait before another attempt to start a state machine, such as a checkpoint, that the store's state machine driver refused because
        /// another state machine, such as an index resize or an index cleanup, is running. The driver runs one at a time and refuses another
        /// at once, rather than queue it. The wait doubles with each attempt, from 1 ms to <see cref="MaxStateMachineRetryDelayMs"/>.
        /// </summary>
        /// <param name="attempt">The number of refused attempts before this one: 0 after the first refusal.</param>
        /// <param name="cancellationToken">Ends the wait.</param>
        /// <returns>False if <paramref name="cancellationToken"/> was cancelled, so the caller should stop trying.</returns>
        internal static async Task<bool> WaitToRetryStateMachineAsync(int attempt, CancellationToken cancellationToken)
        {
            try
            {
                await Task.Delay(Math.Min(1 << Math.Min(attempt, 30), MaxStateMachineRetryDelayMs), cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return false;
            }
        }

        /// <summary>
        /// Dispose method
        /// </summary>
        public void Dispose()
        {
            if (disposed)
                return;
            disposed = true;

            // Shutdown vector replays and cleanup operations
            VectorManager?.Dispose();

            // Wait for checkpoints to complete and disable checkpointing
            while (!CheckpointingLock.TryWriteLock())
                _ = Thread.Yield();

            Store?.Dispose();
            KvSettings?.LogDevice?.Dispose();
            KvSettings?.ObjectLogDevice?.Dispose();
            AppendOnlyFile?.Dispose();
            StoreCollectionDbStorageSession?.Dispose();
            StoreExpiredKeyDeletionDbStorageSession?.Dispose();
            keyspaceScanStorageSession?.Dispose();

            SizeTracker?.Stop();
            FlushLock.Dispose();
        }
    }
}