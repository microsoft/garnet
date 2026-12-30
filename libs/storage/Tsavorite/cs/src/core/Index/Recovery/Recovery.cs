// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using static Tsavorite.core.Utility;

namespace Tsavorite.core
{
    internal enum ReadStatus { Pending, Done, Error };
    internal enum FlushStatus { Pending, Done, Error };

    internal sealed class RecoveryStatus
    {
        /// <summary>Main log recovery device, obtained from CheckpointManager.</summary>
        public IDevice recoveryDevice;
        /// <summary>The first page to recover; this is the page index of the snapshotStartAddress and is the page-offset into
        /// the address range of the snapshot file (i.e. the page at the snapshot file's offset 0). This field is populated
        /// from <see cref="HybridLogRecoveryInfo.snapshotFileLogicalStartAddress"/>.</summary>
        public int recoveryDevicePageOffset;
        /// <summary>Object log recovery device, obtained from CheckpointManager.</summary>
        public IDevice objectLogRecoveryDevice;
        /// <summary>For a downlevel checkpoint, the exclusive durable end of <see cref="objectLogRecoveryDevice"/>; a current-format snapshot
        /// object log is bounded by its own tail.</summary>
        public long objectLogRecoveryReadEnd;

        /// <summary>The current head address; updated as pages are evicted during recovery.</summary>
        public long headAddress;

        /// <summary>The checkpoint metadata version being recovered (<see cref="HybridLogRecoveryInfo.hybridLogRecoveryVersion"/>). Selects the
        /// object-log record decode (downlevel cv7 vs current chunk-framed) for pass-2 object loads and recovery flushes. Defaults to the current
        /// version so any path that does not set it never takes a downlevel decode.</summary>
        public int checkpointVersion = HybridLogRecoveryInfo.CheckpointVersion;

        /// <summary>For snapshot recovery, the hybrid-log/snapshot boundary (the snapshot phase's scanFromAddress). Pages at or
        /// above its page are snapshot-region pages that were read from the snapshot file and are not yet durable on the main log,
        /// so they must be flushed before eviction. -1 during hybrid-log recovery, where all read pages are already durable.</summary>
        public long snapshotScanFromAddress = -1;

        /// <summary>For snapshot recovery, the recovered tail. A snapshot-region flush stops here: past it, the Snapshot's image of the
        /// tail page holds the fuzzy next-version suffix, which recovery does not process and whose records carry no snapshot position.</summary>
        public long snapshotUntilAddress = long.MaxValue;

        /// <summary>Circular status buffer of 'capacity' size; the indexing wraps per hlog.GetPageIndexForPage().</summary>
        public ReadStatus[] readStatus;
        /// <summary>Circular status buffer of 'capacity' size; the indexing wraps per hlog.GetPageIndexForPage().</summary>
        public FlushStatus[] flushStatus;
        /// <summary>For each resident snapshot page, whether recovery copied its objects to the main object log and repointed
        /// the live records. Such a page must subsequently deserialize from the main object log.</summary>
        public bool[] snapshotPageFlushedToMain;

        /// <summary>Read buffers reused across every isolated overflow-key read of a downlevel recovery, so the pooled object-log read buffer is
        /// rented once rather than per record. Bound to one device; replaced when the main/snapshot object log alternates.</summary>
        public CircularDiskReadBuffer IsolatedKeyReadBuffers;

        /// <summary>Signals completion of an in-progress page read.</summary>
        private readonly SemaphoreSlim readSemaphore = new(0);
        /// <summary>Signals completion of an in-progress page flush.</summary>
        private readonly SemaphoreSlim flushSemaphore = new(0);

        /// <summary>Page reads and flushes issued for this recovery whose completion callbacks have not yet run. A failed or cancelled recovery can
        /// leave some in flight, and their callbacks use this instance; reads also use its devices and write into log pages.</summary>
        private int outstandingIOCount;

        public RecoveryStatus(int bufferSize)
        {
            readStatus = new ReadStatus[bufferSize];
            flushStatus = new FlushStatus[bufferSize];
            snapshotPageFlushedToMain = new bool[bufferSize];
            for (int i = 0; i < bufferSize; i++)
            {
                flushStatus[i] = FlushStatus.Done;
                readStatus[i] = ReadStatus.Pending;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SignalRead(int pageIndex)
        {
            readStatus[pageIndex] = ReadStatus.Done;
            _ = readSemaphore.Release();
        }

        internal void SignalReadError(int pageIndex)
        {
            readStatus[pageIndex] = ReadStatus.Error;
            _ = readSemaphore.Release();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void WaitRead(int pageIndex)
        {
            while (readStatus[pageIndex] == ReadStatus.Pending)
                readSemaphore.Wait();
            if (readStatus[pageIndex] == ReadStatus.Error)
                ThrowTsavoriteException($"Error reading page {pageIndex} from device");
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal async ValueTask WaitReadAsync(int pageIndex, CancellationToken cancellationToken)
        {
            while (readStatus[pageIndex] == ReadStatus.Pending)
                await readSemaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
            if (readStatus[pageIndex] == ReadStatus.Error)
                ThrowTsavoriteException($"Error reading page {pageIndex} from device");
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SignalFlushed(int pageIndex)
        {
            flushStatus[pageIndex] = FlushStatus.Done;
            _ = flushSemaphore.Release();
        }

        internal void SignalFlushedError(int pageIndex)
        {
            flushStatus[pageIndex] = FlushStatus.Error;
            _ = flushSemaphore.Release();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void WaitFlush(int pageIndex)
        {
            while (flushStatus[pageIndex] == FlushStatus.Pending)
                flushSemaphore.Wait();
            if (flushStatus[pageIndex] == FlushStatus.Error)
                throw new TsavoriteException($"Error flushing page {pageIndex} to device");
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal async ValueTask WaitFlushAsync(int pageIndex, CancellationToken cancellationToken)
        {
            while (flushStatus[pageIndex] == FlushStatus.Pending)
                await flushSemaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
            if (flushStatus[pageIndex] == FlushStatus.Error)
                throw new TsavoriteException($"Error flushing page {pageIndex} to device");
        }

        internal void Dispose()
        {
            // A failed or cancelled recovery can leave reads or flushes in flight: their callbacks signal the semaphores below, and reads use the devices.
            WaitForOutstandingIO();
            recoveryDevice?.Dispose();
            objectLogRecoveryDevice?.Dispose();
            IsolatedKeyReadBuffers?.Dispose();
            readSemaphore.Dispose();
            flushSemaphore.Dispose();
        }

        /// <summary>Count a page read or flush about to be submitted.</summary>
        internal void BeginIO() => Interlocked.Increment(ref outstandingIOCount);

        /// <summary>Retire a page read or flush: from its completion callback, as the last thing it does with this instance, or from its issuer when
        /// the submit threw and no callback will run. Each request is retired once; see <see cref="PageAsyncReadResult{TContext}.TryClaimRecoveryIORetirement"/>.</summary>
        internal void EndIO() => Interlocked.Decrement(ref outstandingIOCount);

        /// <summary>Wait until every page read and flush issued for this recovery has called back. Cancellation abandons waits, not the IO they
        /// wait for, so a recovery that fails or is cancelled must call this before its caller can free the pages or devices that IO uses.</summary>
        internal void WaitForOutstandingIO()
        {
            var spinner = new SpinWait();
            while (Volatile.Read(ref outstandingIOCount) > 0)
                spinner.SpinOnce();
        }
    }

    internal readonly struct RecoveryOptions
    {
        internal readonly long fuzzyRegionStartAddress;
        internal readonly bool undoNextVersion;

        /// <summary>The checkpoint metadata version being recovered (<see cref="HybridLogRecoveryInfo.hybridLogRecoveryVersion"/>). Selects the
        /// object-log record decode (downlevel cv7 vs current chunk-framed) instead of a per-record position-word flag.</summary>
        internal readonly int checkpointVersion;
        internal readonly long snapshotReferenceStart;
        internal readonly long snapshotReferenceEnd;

        internal RecoveryOptions(long fuzzyRegionStartAddress, bool undoNextVersion, int checkpointVersion,
            long snapshotReferenceStart = 0, long snapshotReferenceEnd = 0)
        {
            this.fuzzyRegionStartAddress = fuzzyRegionStartAddress;
            this.undoNextVersion = undoNextVersion;
            this.checkpointVersion = checkpointVersion;
            this.snapshotReferenceStart = snapshotReferenceStart;
            this.snapshotReferenceEnd = snapshotReferenceEnd;
        }
    }

    /// <summary>
    /// Outcome of scanning the HybridLog checkpoint tokens that are present on disk.
    /// </summary>
    internal readonly struct HybridLogCheckpointScanStats
    {
        /// <summary>Number of HybridLog checkpoint tokens present on disk.</summary>
        internal readonly int CandidateTokenCount;

        /// <summary>Number of those tokens whose metadata could not be read.</summary>
        internal readonly int UnreadableTokenCount;

        internal HybridLogCheckpointScanStats(int candidateTokenCount, int unreadableTokenCount)
        {
            CandidateTokenCount = candidateTokenCount;
            UnreadableTokenCount = unreadableTokenCount;
        }
    }

    /// <summary>
    /// Log File info
    /// </summary>
    public struct LogFileInfo
    {
        /// <summary>Snapshot file start address: always 0. The Snapshot flush writes every page from the snapshot file's start, and recovery may read
        /// any of them, so a replica needs the whole file.</summary>
        public long snapshotFileStartAddress;

        /// <summary>Snapshot file end address. Snapshot file addresses are offsets in the snapshot file, whose offset 0 holds the page of
        /// <see cref="HybridLogRecoveryInfo.snapshotFileLogicalStartAddress"/>.</summary>
        public long snapshotFileEndAddress;

        /// <summary>Hybrid log file start address</summary>
        public long hybridLogFileStartAddress;

        /// <summary>Hybrid log file end address</summary>
        public long hybridLogFileEndAddress;

        /// <summary>True if the snapshot object log has data; otherwise <see cref="snapshotObjectFileEndAddress"/> is 0</summary>
        public bool hasSnapshotObjects;

        /// <summary>True if the main object log has data; otherwise its range is empty (<see cref="hybridLogObjectFileStartAddress"/> equals
        /// <see cref="hybridLogObjectFileEndAddress"/>)</summary>
        public bool hasHybridLogObjects;

        /// <summary>Start of the main object-log range: the start of the segment holding the main object log's begin address at PREPARE</summary>
        public long hybridLogObjectFileStartAddress;
        /// <summary>End of the main object-log range: its durable end at PERSISTENCE_CALLBACK, which covers the objects of the main-log range; the
        /// range start when the main object log holds nothing</summary>
        public long hybridLogObjectFileEndAddress;
        /// <summary>End of the snapshot object-log range: the durable end of the checkpoint's own object log, or zero when it holds nothing. (Start
        /// address is always 0.)</summary>
        public long snapshotObjectFileEndAddress;
    }

    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// GetLatestCheckpointTokens
        /// </summary>
        /// <param name="hlogToken"></param>
        /// <param name="indexToken"></param>
        /// <param name="storeVersion"></param>
        public void GetLatestCheckpointTokens(out Guid hlogToken, out Guid indexToken, out long storeVersion)
        {
            GetClosestHybridLogCheckpointInfo(-1, out hlogToken, out var recoveredHlcInfo, out var _, out _);
            try
            {
                if (hlogToken == default)
                {
                    indexToken = default;
                    storeVersion = -1;
                    return;
                }
                using var current = new HybridLogCheckpointInfo();

                current.Recover(hlogToken, checkpointManager, out var _);
                storeVersion = current.info.nextVersion;

                GetClosestIndexCheckpointInfo(ref recoveredHlcInfo, out indexToken, out var recoveredICInfo);
                if (recoveredICInfo.IsDefault)
                    logger?.LogInformation("No index checkpoint found, returning default index token in GetLatestCheckpointTokens");
            }
            finally
            {
                recoveredHlcInfo.Dispose();
            }
        }

        /// <summary>
        /// Inspect checkpoint metadata without creating storage or pinning checkpoints against deletion.
        /// Tokens that disappear before they can be read are skipped. The result reflects metadata observed
        /// during this scan, not a guarantee that its files still exist when the method returns.
        /// </summary>
        /// <param name="hlogToken">Latest readable HybridLog token, or default if none was observed.</param>
        /// <param name="indexToken">Compatible readable index token, or default if none was observed.</param>
        /// <param name="storeVersion">Next version of the selected checkpoint, or -1 if none was observed.</param>
        /// <param name="cookie">Cookie captured from the selected HybridLog metadata.</param>
        public void GetLatestCheckpointTokensForInspection(out Guid hlogToken, out Guid indexToken, out long storeVersion, out byte[] cookie)
        {
            GetClosestHybridLogCheckpointInfo(-1, out hlogToken, out var recoveredHlcInfo, out cookie, out _,
                checkpointManager.ReadLogCheckpointMetadata);
            try
            {
                indexToken = default;
                storeVersion = -1;
                if (hlogToken == default)
                    return;

                storeVersion = recoveredHlcInfo.info.nextVersion;
                GetClosestIndexCheckpointInfo(ref recoveredHlcInfo, out indexToken, out _, checkpointManager.ReadIndexCheckpointMetadata);
            }
            finally
            {
                recoveredHlcInfo.Dispose();
            }
        }

        /// <summary>
        /// Get HLog latest version
        /// </summary>
        public long GetLatestCheckpointVersion()
        {
            GetClosestHybridLogCheckpointInfo(-1, out var hlogToken, out var hlcInfo, out var _, out _);
            hlcInfo.Dispose();
            if (hlogToken == default)
                return -1;
            using var current = new HybridLogCheckpointInfo();

            current.Recover(hlogToken, checkpointManager, out var _);
            return current.info.nextVersion;
        }

        /// <summary>
        /// Get the storage-slot to logical-database mapping recorded by the latest hybrid log checkpoint,
        /// without recovering the store. A mapping is recorded only when a host relabelled its databases,
        /// so its absence means every slot holds the logical database of the same number.
        /// </summary>
        /// <param name="databaseMapping">Mapping, as databaseMapping[storageSlot] = logicalDatabaseId</param>
        /// <param name="swapEpoch">Epoch the mapping belongs to; the highest is authoritative</param>
        /// <returns>True if the latest checkpoint recorded a mapping</returns>
        public bool TryGetLatestCheckpointDatabaseMapping(out int[] databaseMapping, out long swapEpoch)
        {
            databaseMapping = null;
            swapEpoch = 0;

            GetClosestHybridLogCheckpointInfo(-1, out var hlogToken, out var hlcInfo, out var _, out _);
            hlcInfo.Dispose();
            if (hlogToken == default)
                return false;

            using var current = new HybridLogCheckpointInfo();

            current.Recover(hlogToken, checkpointManager, out var _);
            databaseMapping = current.info.databaseMapping;
            swapEpoch = current.info.swapEpoch;
            return databaseMapping is { Length: > 0 };
        }

        /// <summary>
        /// Get size of snapshot files for token
        /// </summary>
        public LogFileInfo GetLogFileSize(Guid token)
        {
            using var current = new HybridLogCheckpointInfo();
            current.Recover(token, checkpointManager, out var _);
            var info = current.info;
            var snapshotDeviceOffset = hlogBase.GetLogicalAddressOfStartOfPage(hlogBase.GetPage(info.snapshotFileLogicalStartAddress));

            // Object log file info. Object-log addresses are device addresses, so each range is a flat byte range of its file:
            //   - The main object log from the start of the segment holding its begin address at PREPARE (a transfer starts sector-aligned) to its
            //     durable end at PERSISTENCE_CALLBACK. That end was sampled after the main log's recovery end, so it covers the objects of every
            //     record in the main-log range, and perhaps of records past it, which recovery does not read.
            //   - The snapshot object log from its start to its durable end at PERSISTENCE_CALLBACK, when the Checkpoint Flush was complete.
            // A checkpoint can have main object-log data and none in the snapshot, or the reverse. An object log that holds nothing ends where it
            // begins: for the current format, at the first valid address, or at the main log's begin address once truncation has moved it, and
            // the main log records a begin of zero when it was created after PREPARE. Its file may not exist, so its range is made empty (start
            // equals end), which transfers nothing. hasHybridLogObjects and hasSnapshotObjects say which has data.
            var isDownlevel = HybridLogRecoveryInfo.UsesDownlevelObjectLog(info.hybridLogRecoveryVersion);
            var objectLogSegmentSize = info.objectLogSegmentSize > 0 ? info.objectLogSegmentSize
                : info.legacyObjectLogSegmentSizeBits > 0 ? 1L << info.legacyObjectLogSegmentSizeBits : 0;
            var hybridLogObjectFileStartAddress = objectLogSegmentSize > 0 ? info.objectLogBeginAddress & ~(objectLogSegmentSize - 1) : 0;
            var emptyMainObjectLogEnd = isDownlevel ? info.objectLogBeginAddress : Math.Max(info.objectLogBeginAddress, LogAddress.FirstValidAddress);
            var mainObjectLogEnd = !isDownlevel && info.useSnapshotFile != 0 && info.snapshotObjectLogStartAddress < info.mainLogRecoveryEndAddress
                ? Math.Max(info.hlogEndObjectLogTail, hlogBase.ObjectLogFlushedUntilAddress) : info.hlogEndObjectLogTail;
            var hybridLogObjectFileEndAddress = mainObjectLogEnd > emptyMainObjectLogEnd
                ? Math.Max(hybridLogObjectFileStartAddress, mainObjectLogEnd)
                : hybridLogObjectFileStartAddress;
            var emptySnapshotObjectLogEnd = isDownlevel ? 0 : LogAddress.FirstValidAddress;
            var snapshotObjectFileEndAddress = info.snapshotEndObjectLogTail > emptySnapshotObjectLogEnd ? info.snapshotEndObjectLogTail : 0;
            var hybridLogFileStartAddress = hlogBase.GetLogicalAddressOfStartOfPage(hlogBase.GetPage(info.beginAddress));
            // Advancing BeginAddress can retire an unwritten prefix without flushing it to the main log.
            var hybridLogFileEndAddress = info.beginAddress < info.mainLogRecoveryEndAddress ? info.mainLogRecoveryEndAddress : hybridLogFileStartAddress;

            return new LogFileInfo
            {
                // Hybrid (main log file) info:
                //   - The main log address range is from:
                //     - BeginAddress at PREPARE to...
                //     - FlushedUntilAddress at PERSISTENCE_CALLBACK, capped at the TailAddress taken at the start of WAIT_FLUSH.
                //   - The snapshot address range starts at 0 in the snapshot files and includes all main-log data until the final TailAddress. In detail, it is from:
                //     - 0, but the start offset is FlushedUntilAddress taken at the start of WAIT_FLUSH (which is used to calculate this.snapshotDeviceOffset) to...
                //     - TailAddress taken at the start of WAIT_FLUSH minus the start offset. This TailAddress is the maximum logical address that will be written to the snapshot.
                // The overlap between the FlushedUntilAddress for the main log being recorded after the flush completes and the FlushedUntilAddress for the snapshot 
                // being recorded before the flush starts ensures there is no gap.
                hybridLogFileStartAddress = hybridLogFileStartAddress,
                hybridLogFileEndAddress = hybridLogFileEndAddress,
                snapshotFileStartAddress = 0,
                snapshotFileEndAddress = info.recoveredTailAddress - snapshotDeviceOffset,

                hasSnapshotObjects = snapshotObjectFileEndAddress > 0,
                hasHybridLogObjects = hybridLogObjectFileEndAddress > hybridLogObjectFileStartAddress,
                hybridLogObjectFileStartAddress = hybridLogObjectFileStartAddress,
                hybridLogObjectFileEndAddress = hybridLogObjectFileEndAddress,
                snapshotObjectFileEndAddress = snapshotObjectFileEndAddress,
            };
        }

        /// <summary>
        /// Get size of index file for token
        /// </summary>
        /// <param name="token"></param>
        /// <returns></returns>
        public long GetIndexFileSize(Guid token)
        {
            var recoveredICInfo = new IndexCheckpointInfo();
            recoveredICInfo.Recover(token, checkpointManager);
            return (long)(recoveredICInfo.info.num_ht_bytes + recoveredICInfo.info.num_ofb_bytes);
        }

        private void GetClosestHybridLogCheckpointInfo(long requestedVersion, out Guid closestToken, out HybridLogCheckpointInfo closest, out byte[] cookie,
            out HybridLogCheckpointScanStats scanStats, Func<Guid, byte[]> readMetadata = null)
        {
            HybridLogCheckpointInfo current;
            var closestVersion = long.MaxValue;
            closest = default;
            closestToken = default;
            cookie = default;

            // Startup recovery is what makes the reject count meaningful as evidence about on-disk state: it runs
            // before any listener or the metrics monitor starts, so no other caller is reading metadata through this
            // checkpoint manager, and this scan issues one read at a time. Callers that run once the server is
            // serving, such as GetLatestCheckpointTokens, have no such exclusivity and remain subject to the
            // concurrent-read race in #2149, so the counts are only trustworthy on the startup path.
            var candidateTokenCount = 0;
            var unreadableTokenCount = 0;

            // Traverse through all current tokens to find either the largest version or the version that's closest to
            // but smaller than the requested version. Need to iterate through all unpruned versions because file system
            // is not guaranteed to return tokens in order of freshness.
            foreach (var hybridLogToken in checkpointManager.GetLogCheckpointTokens())
            {
                ++candidateTokenCount;
                try
                {
                    current = new HybridLogCheckpointInfo();
                    byte[] currCookie;
                    if (readMetadata == null)
                        current.Recover(hybridLogToken, checkpointManager, out currCookie);
                    else
                    {
                        using var reader = new StreamReader(new MemoryStream(readMetadata(hybridLogToken)));
                        current.info.Initialize(reader);
                        currCookie = current.info.cookie;
                    }
                    var distanceToTarget = (requestedVersion == -1 ? long.MaxValue : requestedVersion) - current.info.version;

                    // This is larger than intended version, cannot recover to this.
                    if (distanceToTarget < 0)
                        continue;

                    // We have found the exact version to recover to: the above conditional establishes that the checkpointed version is <= requested version,
                    // and if nextVersion is larger than requestedVersion, there cannot be any closer version.
                    // Recovering to the latest version (-1) has no such target to stop at: every version satisfies
                    // this test, so taking the shortcut would accept whichever token was enumerated first. Enumeration
                    // is ordered by checkpoint directory timestamp, which does not order checkpoints - the timestamps
                    // come from a coarse system clock, so checkpoints taken close together can tie and fall back to
                    // filesystem order. The scan below is what establishes the latest version.
                    if (requestedVersion != -1 && current.info.nextVersion > requestedVersion)
                    {
                        closest.Dispose();
                        closest = current;
                        closestToken = hybridLogToken;
                        cookie = currCookie;
                        break;
                    }

                    // Otherwise, write it down and wait to see if there's a closer one;
                    if (distanceToTarget < closestVersion)
                    {
                        closestVersion = distanceToTarget;
                        closest.Dispose();
                        closest = current;
                        closestToken = hybridLogToken;
                        cookie = currCookie;
                    }
                    else
                    {
                        current.Dispose();
                    }
                }
                catch (FileNotFoundException) when (readMetadata != null)
                {
                    logger?.LogDebug("HybridLog checkpoint disappeared during inspection: {hybridLogToken}", hybridLogToken);
                    continue;
                }
                catch (Exception ex)
                {
                    // A checkpoint whose metadata cannot be read is skipped in favor of an older one. Report it so
                    // that unreadable checkpoints are distinguishable from an empty checkpoint set.
                    ++unreadableTokenCount;
                    logger?.LogWarning(ex, "Skipping unreadable HybridLog checkpoint: {hybridLogToken}", hybridLogToken);
                    continue;
                }

                logger?.LogInformation("HybridLog Checkpoint: {hybridLogToken}", hybridLogToken);
            }

            scanStats = new HybridLogCheckpointScanStats(candidateTokenCount, unreadableTokenCount);
        }

        private void GetClosestIndexCheckpointInfo(ref HybridLogCheckpointInfo recoveredHlcInfo, out Guid closestToken, out IndexCheckpointInfo recoveredICInfo,
            Func<Guid, byte[]> readMetadata = null)
        {
            closestToken = default;
            recoveredICInfo = default;
            foreach (var indexToken in checkpointManager.GetIndexCheckpointTokens())
            {
                try
                {
                    // Recovery appropriate context information
                    recoveredICInfo = new IndexCheckpointInfo();
                    if (readMetadata == null)
                        recoveredICInfo.Recover(indexToken, checkpointManager);
                    else
                    {
                        using var reader = new StreamReader(new MemoryStream(readMetadata(indexToken)));
                        recoveredICInfo.info.Initialize(reader);
                    }
                }
                catch (FileNotFoundException) when (readMetadata != null)
                {
                    logger?.LogDebug("Index checkpoint disappeared during inspection: {indexToken}", indexToken);
                    continue;
                }
                catch (Exception ex)
                {
                    logger?.LogWarning(ex, "Skipping unreadable index checkpoint: {indexToken}", indexToken);
                    continue;
                }

                if (!IsCompatible(recoveredICInfo.info, recoveredHlcInfo.info))
                {
                    recoveredICInfo = default;
                    continue;
                }

                logger?.LogInformation("Index Checkpoint: {indexToken}", indexToken);
                recoveredICInfo.info.DebugPrint(logger);
                closestToken = indexToken;
                break;
            }
        }

        private void FindRecoveryInfo(long requestedVersion, out HybridLogCheckpointInfo recoveredHlcInfo, out IndexCheckpointInfo recoveredICInfo)
        {
            logger?.LogInformation("********* Primary Recovery Information ********");

            GetClosestHybridLogCheckpointInfo(requestedVersion, out var closestToken, out recoveredHlcInfo, out recoveredCommitCookie, out var scanStats);
            if (recoveredHlcInfo.IsDefault)
            {
                // Report what the scan saw: having found no tokens at all is a fresh start, whereas having rejected
                // every token that was present means a checkpointed prefix exists on disk but cannot be read.
                throw new TsavoriteNoHybridLogException(
                    $"Unable to find valid HybridLog token; checkpoint tokens found: {scanStats.CandidateTokenCount}, unreadable: {scanStats.UnreadableTokenCount}",
                    scanStats.CandidateTokenCount, scanStats.UnreadableTokenCount);
            }

            recoveredHlcInfo.info.DebugPrint(logger);
            CaptureRecoveredCheckpointMetadata(in recoveredHlcInfo.info);

            GetClosestIndexCheckpointInfo(ref recoveredHlcInfo, out _, out recoveredICInfo);
            if (recoveredICInfo.IsDefault)
                logger?.LogInformation("No index checkpoint found, recovering from beginning of log");
        }

        /// <summary>
        /// Retain the host-supplied fields of a recovered checkpoint so the host can read them back after
        /// recovery, rather than re-reading the metadata itself.
        /// </summary>
        private void CaptureRecoveredCheckpointMetadata(in HybridLogRecoveryInfo info)
        {
            RecoveredDatabaseMapping = info.databaseMapping;
            RecoveredSwapEpoch = info.swapEpoch;
            RecoveredCheckpointVersion = info.hybridLogRecoveryVersion;
        }

        private static bool IsCompatible(in IndexRecoveryInfo indexInfo, in HybridLogRecoveryInfo recoveryInfo)
            => indexInfo.finalLogicalAddress <= recoveryInfo.recoveredTailAddress;

        private void GetRecoveryInfo(Guid indexToken, Guid hybridLogToken, out HybridLogCheckpointInfo recoveredHLCInfo, out IndexCheckpointInfo recoveredICInfo)
        {
            logger?.LogInformation("********* Primary Recovery Information ********");
            logger?.LogInformation("Index Checkpoint: {indexToken}", indexToken);
            logger?.LogInformation("HybridLog Checkpoint: {hybridLogToken}", hybridLogToken);


            // Recovery appropriate context information
            recoveredHLCInfo = new HybridLogCheckpointInfo();
            recoveredHLCInfo.Recover(hybridLogToken, checkpointManager, out recoveredCommitCookie);
            recoveredHLCInfo.info.DebugPrint(logger);
            CaptureRecoveredCheckpointMetadata(in recoveredHLCInfo.info);
            try
            {
                recoveredICInfo = new IndexCheckpointInfo();
                if (indexToken != default)
                {
                    recoveredICInfo.Recover(indexToken, checkpointManager);
                    recoveredICInfo.info.DebugPrint(logger);
                }
            }
            catch
            {
                recoveredICInfo = default;
            }

            // Verify that the index and log checkpoints are compatible for recovery
            if (recoveredICInfo.IsDefault)
                logger?.LogInformation("Invalid index checkpoint token, recovering from beginning of log");
            else if (!IsCompatible(recoveredICInfo.info, recoveredHLCInfo.info))
                throw new TsavoriteException("Cannot recover from (" + indexToken.ToString() + "," + hybridLogToken.ToString() + ") checkpoint pair!\n");
        }

        /// <inheritdoc />
        public void Reset()
        {
            // Reset the hash index (backend-neutral: managed array vs direct-VM region).
            if (state[resizeInfo.version].tableRaw != null)
                Array.Clear(state[resizeInfo.version].tableRaw, 0, state[resizeInfo.version].tableRaw.Length);
            else
                unsafe
                {
                    DirectVirtualMemory.Clear((nint)state[resizeInfo.version].tableAligned, state[resizeInfo.version].size * sizeof(HashBucket));
                }
            overflowBucketsAllocator.Dispose();
            overflowBucketsAllocator = NewOverflowBucketsAllocator(state[resizeInfo.version].size);

            // The index is now empty, so the next recovery must restore it from its checkpoint. GetInitialRecoveryAddress ignores an index checkpoint
            // while recoveryCountdown is set, taking that to mean the index was already recovered, and would replay the whole log from BeginAddress.
            recoveryCountdown = null;

            // Reset the hybrid log
            hlogBase.Reset();

            // Reset system state
            stateMachineDriver.SetSystemState(SystemState.Make(Phase.REST, 1));
            lastVersion = 0;
        }

        /// <summary>Aynchronous recovery driver</summary>
        private ValueTask<long> InternalRecoverAsync(Guid indexToken, Guid hybridLogToken, int numPagesToPreload, bool undoNextVersion, CancellationToken cancellationToken)
        {
            GetRecoveryInfo(indexToken, hybridLogToken, out var recoveredHLCInfo, out var recoveredICInfo);
            return InternalRecoverAsync(recoveredICInfo, recoveredHLCInfo, numPagesToPreload, undoNextVersion, cancellationToken);
        }

        /// <summary>Asynchronous recovery driver</summary>
        private async ValueTask<long> InternalRecoverAsync(IndexCheckpointInfo recoveredICInfo, HybridLogCheckpointInfo recoveredHLCInfo, int numPagesToPreload, bool undoNextVersion, CancellationToken cancellationToken)
        {
            // A ReadOnly flush can pass the checkpoint's tail before PERSISTENCE_CALLBACK samples FlushedUntilAddress. Everything past
            // the tail belongs to later versions, so the main-log region, and the FlushedUntilAddress recovery restores, end at the tail.
            // Clamping here, not only when the checkpoint is written, also covers checkpoints written before the clamp existed.
            if (recoveredHLCInfo.info.useSnapshotFile != 0 && recoveredHLCInfo.info.mainLogRecoveryEndAddress > recoveredHLCInfo.info.recoveredTailAddress)
                recoveredHLCInfo.info.mainLogRecoveryEndAddress = recoveredHLCInfo.info.recoveredTailAddress;

            hlogBase.VerifyRecoveryInfo(recoveredHLCInfo, false);

            if (hlogBase.GetTailAddress() > hlogBase.GetFirstValidLogicalAddressOnPage(0))
            {
                logger?.LogInformation("Recovery called on non-empty log - resetting to empty state first. Make sure store is quiesced before calling Recover on a running store.");
                Reset();
            }

            if (!GetInitialRecoveryAddress(recoveredICInfo, recoveredHLCInfo, out long recoverFromAddress))
                await RecoverFuzzyIndexAsync(recoveredICInfo, cancellationToken).ConfigureAwait(false);

            // The restored index holds memory charged against the log budget, and the resizer that samples it does not
            // run during recovery. Sample here so the page ranges below size the log against the reduced budget.
            _ = hlogBase.logSizeTracker?.RefreshExternalMemorySize();

            if (!SetRecoveryPageRanges(recoveredHLCInfo, numPagesToPreload, recoverFromAddress, out long tailAddress, out long headAddress, out long scanFromAddress))
                return -1;
            RecoveryOptions options = new(fuzzyRegionStartAddress: recoveredHLCInfo.info.fuzzyRegionStartAddress, undoNextVersion,
                checkpointVersion: recoveredHLCInfo.info.hybridLogRecoveryVersion,
                snapshotReferenceStart: recoveredHLCInfo.info.snapshotObjectLogStartAddress,
                snapshotReferenceEnd: recoveredHLCInfo.info.useSnapshotFile != 0 ? recoveredHLCInfo.info.mainLogRecoveryEndAddress : 0);

            using var snapshotReferencesDevice = options.snapshotReferenceStart < options.snapshotReferenceEnd && hlogBase._wrapper.HasObjectLog
                ? checkpointManager.GetSnapshotObjectLogDevice(recoveredHLCInfo.info.guid) : null;

            // Position the main object log at the checkpoint's tail before anything reads it, so reads are bounded by it and appends -- recovery's
            // copies of snapshot-region objects, and everything after recovery -- start there. Only records in the main-log recovery range
            // reference it, so a Snapshot whose main-log range is empty references nothing below the tail, which may not even be present (the
            // checkpoint may be loaded on fresh devices); it begins at the tail and reads nothing. A downlevel checkpoint's object log is a dense
            // file the downlevel reader reads directly, and its up-conversion writes a fresh object log.
            if (!HybridLogRecoveryInfo.UsesDownlevelObjectLog(recoveredHLCInfo.info.hybridLogRecoveryVersion))
            {
                hlogBase.BeginMainObjectLogRecovery(in recoveredHLCInfo.info);
                if (snapshotReferencesDevice is not null)
                {
                    snapshotReferencesDevice.Initialize(hlogBase.GetObjectLogSegmentSize());
                    hlogBase.OpenRecoverySnapshotObjectLog(snapshotReferencesDevice, recoveredHLCInfo.info.snapshotEndObjectLogTail);
                }
            }

            // Make index consistent for version v
            long readOnlyAddress;
            long finalHeadAddress;
            RecoveryStatus recoveryStatus;
            if (recoveredHLCInfo.info.useSnapshotFile == 0)
            {
                recoveryStatus = await RecoverHybridLogAsync(scanFromAddress, recoverFromAddress, untilAddress: recoveredHLCInfo.info.recoveredTailAddress,
                        recoveredHLCInfo.info.nextVersion, CheckpointType.FoldOver, headAddress, options, cancellationToken).ConfigureAwait(false);
                finalHeadAddress = recoveryStatus.headAddress;
                readOnlyAddress = tailAddress;
                if (!HybridLogRecoveryInfo.UsesDownlevelObjectLog(options.checkpointVersion))
                    hlogBase.CompleteMainObjectLogRecovery(in recoveredHLCInfo.info, finalHeadAddress);
            }
            else
            {
                if (recoveredHLCInfo.info.mainLogRecoveryEndAddress < headAddress)
                    headAddress = recoveredHLCInfo.info.mainLogRecoveryEndAddress;

                // First recover from index starting point (fromAddress) to the main-log recovery end captured at PERSISTENCE_CALLBACK, so it includes
                // any flushes to the hybrid log files due to OnPagesMarkedReadOnly while we were flushing to the snapshot files). Object loading is deferred (see below).
                recoveryStatus = await RecoverHybridLogAsync(scanFromAddress, recoverFromAddress, untilAddress: recoveredHLCInfo.info.mainLogRecoveryEndAddress,
                        recoveredHLCInfo.info.nextVersion, CheckpointType.Snapshot, headAddress, options, cancellationToken).ConfigureAwait(false);
                if (!HybridLogRecoveryInfo.UsesDownlevelObjectLog(options.checkpointVersion))
                    hlogBase.CompleteMainObjectLogRecovery(in recoveredHLCInfo.info, recoveryStatus.headAddress);
                hlogBase.CloseRecoverySnapshotObjectLog();

                // Then recover snapshot into mutable region. The snapshot-region pages are read (without their objects), flushed to the main log with their objects
                // copied into the main object log (so they are durable and can be evicted into a smaller memory budget), and then objects are loaded once over the full
                // recovered range (both the hybrid-log and snapshot regions), honoring the final headAddress.
                finalHeadAddress = await RecoverHybridLogFromSnapshotFileAsync(scanFromAddress: recoveredHLCInfo.info.mainLogRecoveryEndAddress,
                        recoverFromAddress, untilAddress: recoveredHLCInfo.info.recoveredTailAddress,
                        snapshotStartAddress: recoveredHLCInfo.info.snapshotFileLogicalStartAddress, snapshotEndAddress: recoveredHLCInfo.info.recoveredTailAddress,
                        snapshotObjectLogTail: recoveredHLCInfo.info.snapshotEndObjectLogTail,
                        recoveredHLCInfo.info.nextVersion, recoveredHLCInfo.info.guid, headAddress: recoveryStatus.headAddress,
                        beginAddress: recoveredHLCInfo.info.beginAddress, options, cancellationToken).ConfigureAwait(false);

                readOnlyAddress = recoveredHLCInfo.info.mainLogRecoveryEndAddress;
            }

            DoPostRecovery(recoveredICInfo, recoveredHLCInfo, tailAddress, finalHeadAddress, readOnlyAddress);
            return recoveredHLCInfo.info.version;
        }

        private void DoPostRecovery(IndexCheckpointInfo recoveredICInfo, HybridLogCheckpointInfo recoveredHLCInfo, long tailAddress, long headAddress, long readOnlyAddress)
        {
            // HeadAddress has already been adjusted for any evictions but make sure we are below any existing HeadAddress in the log.
            if (headAddress < hlogBase.HeadAddress)
                headAddress = hlogBase.HeadAddress;
            if (readOnlyAddress < headAddress)
                readOnlyAddress = headAddress;

            // If eviction advanced headAddress past the checkpoint's mainLogRecoveryEndAddress to the first valid address of its page, that page is fully
            // resident and was NOT flushed to the main log (recovery flushes only pages it evicts), so the flushed/read-only boundary is the page's start
            // (the end of the last flushed page). Leaving ReadOnlyAddress/FlushedUntilAddress at the first-valid address would mark the page's header region
            // as read-only/flushed while the page is not on disk, so a read up to that boundary (e.g. a Scan up to SafeReadOnlyAddress) would issue a disk
            // read of the un-flushed page and fail with EOF. Aligning down keeps the whole resident page in the mutable region. (A partially-evicted head
            // page, whose headAddress is mid-page, was flushed by RecoverHybridLogFromSnapshotFileAsync's object-load pass and needs no adjustment.)
            if (readOnlyAddress == headAddress && headAddress == hlogBase.GetFirstValidLogicalAddressOnPage(hlogBase.GetPage(headAddress)))
            {
                var headPageStart = hlogBase.GetLogicalAddressOfStartOfPage(hlogBase.GetPage(headAddress));
                if (headPageStart >= recoveredHLCInfo.info.mainLogRecoveryEndAddress)
                    headAddress = readOnlyAddress = headPageStart;
            }

            hlogBase.RecoveryReset(tailAddress, headAddress, recoveredHLCInfo.info.beginAddress, readOnlyAddress);

            // Bring ReadOnlyAddress to the logMutableFraction boundary as in normal operation (CalculateReadOnlyAddress): recovery leaves the whole
            // resident set mutable, but only the top logMutableFraction should be. Shifting ReadOnlyAddress up flushes the pages that thereby become
            // read-only (they are resident with their objects loaded, so this is a normal heap-object flush) so they are durable on the main log; wait
            // for that flush so FlushedUntilAddress is consistent before recovery returns.
            var targetReadOnlyAddress = hlogBase.CalculateReadOnlyAddress(tailAddress, hlogBase.HeadAddress);
            if (targetReadOnlyAddress > hlogBase.ReadOnlyAddress)
                hlogBase.ShiftReadOnlyAddressWithWait(targetReadOnlyAddress, wait: true);

            checkpointManager.OnRecovery(recoveredICInfo.info.token, recoveredHLCInfo.info.guid);
            recoveredHLCInfo.Dispose();
        }

        /// <summary>
        /// Set store version directly. Useful if manually recovering by re-inserting data.
        /// Warning: use only when the system is not taking a checkpoint.
        /// </summary>
        /// <param name="version">Version to set the store to</param>
        public void SetVersion(long version) => stateMachineDriver.SetSystemState(SystemState.Make(Phase.REST, version));

        /// <summary>
        /// Compute recovery address and determine where to recover from
        /// </summary>
        /// <param name="recoveredICInfo">IndexCheckpointInfo</param>
        /// <param name="recoveredHLCInfo">HybridLogCheckpointInfo</param>
        /// <param name="recoverFromAddress">Address from which to perform recovery (undo v+1 records and append to tag-chain tail)</param>
        /// <returns>Whether we are recovering to the initial page</returns>
        private bool GetInitialRecoveryAddress(IndexCheckpointInfo recoveredICInfo, HybridLogCheckpointInfo recoveredHLCInfo, out long recoverFromAddress)
        {
            // Set new system state after recovery
            stateMachineDriver.SetSystemState(SystemState.Make(Phase.REST, recoveredHLCInfo.info.version + 1));

            if (!recoveredICInfo.IsDefault && recoveryCountdown != null)
            {
                Debug.WriteLine("Ignoring index checkpoint as we have already recovered index previously");
                recoveredICInfo = default;
            }

            // Initialize to recover from beginning of log
            recoverFromAddress = recoveredHLCInfo.info.beginAddress;

            if (recoveredICInfo.IsDefault)
            {
                // No index checkpoint - recover from beginning of log unless we recovered previously until some hlog address
                if (hlogBase.FlushedUntilAddress > recoverFromAddress)
                    recoverFromAddress = hlogBase.FlushedUntilAddress;

                // Start recovery at least from beginning of fuzzy log region. Needed if we are recovering to the same checkpoint
                // a second time, with undo set to true during the second time.
                if (recoveredHLCInfo.info.fuzzyRegionStartAddress < recoverFromAddress)
                    recoverFromAddress = recoveredHLCInfo.info.fuzzyRegionStartAddress;
            }
            else
            {
                if (recoveredICInfo.info.startLogicalAddress > recoverFromAddress)
                {
                    // Index checkpoint was given - recover to that
                    recoverFromAddress = recoveredICInfo.info.startLogicalAddress;
                    return false;
                }
            }

            return true;
        }

        private bool SetRecoveryPageRanges(HybridLogCheckpointInfo recoveredHLCInfo, int numPagesToPreload, long recoverFromAddress, out long tailAddress, out long headAddress, out long scanFromAddress)
        {
            if ((recoveredHLCInfo.info.useSnapshotFile == 0) && (recoveredHLCInfo.info.recoveredTailAddress <= hlogBase.GetTailAddress()))
            {
                tailAddress = headAddress = scanFromAddress = default;
                return false;
            }

            tailAddress = recoveredHLCInfo.info.recoveredTailAddress;
            headAddress = recoveredHLCInfo.info.headAddress;

            // Up-converting a downlevel object log must rewrite EVERY record, not just the ones recovery would otherwise bring back.
            // Recovery normally scans down only to the checkpoint's headAddress and leaves colder pages on disk untouched; those pages
            // still carry downlevel records pointing into the object log that the conversion retires, so they would be unreadable
            // afterwards. Scan the whole log instead, ignoring the preload window. The conversion pass evicts each page as it walks up,
            // so this costs IO rather than memory.
            var upgradeObjectLog = HybridLogRecoveryInfo.UsesDownlevelObjectLog(recoveredHLCInfo.info.hybridLogRecoveryVersion) && hlogBase.HasObjectLogDevice;
            if (upgradeObjectLog)
                headAddress = recoveredHLCInfo.info.beginAddress;
            else if (numPagesToPreload != -1)
            {
                var head = hlogBase.GetFirstValidLogicalAddressOnPage(hlogBase.GetPage(tailAddress) - numPagesToPreload);
                if (head > headAddress)
                    headAddress = head;
            }

            scanFromAddress = headAddress;
            if (recoverFromAddress < scanFromAddress)
                scanFromAddress = recoverFromAddress;

            // Adjust head address if we need to anyway preload
            if (scanFromAddress < headAddress)
            {
                headAddress = scanFromAddress;
                if (headAddress < recoveredHLCInfo.info.headAddress)
                    headAddress = recoveredHLCInfo.info.headAddress;
            }

            // Pages already flushed in this process need not be read back -- except when up-converting, where being durable in this
            // process says nothing about the on-disk encoding, and skipping them would leave downlevel records behind.
            if (!upgradeObjectLog && hlogBase.FlushedUntilAddress > scanFromAddress)
                scanFromAddress = hlogBase.FlushedUntilAddress;
            if (!upgradeObjectLog && recoveredHLCInfo.info.useSnapshotFile != 0
                && recoveredHLCInfo.info.snapshotObjectLogStartAddress < recoveredHLCInfo.info.mainLogRecoveryEndAddress)
                scanFromAddress = Math.Min(scanFromAddress, Math.Max(recoveredHLCInfo.info.beginAddress, recoveredHLCInfo.info.snapshotObjectLogStartAddress));
            return true;
        }

        private void ReadPagesWithMemoryConstraint(long endAddress, RecoveryStatus recoveryStatus, int page, int endPage, int numPagesToRead,
            long mergeFromAddress = -1)
        {
            // Before reading in additional pages, trim memory if needed to make room for the inline page space.
            TrimLogPages(recoveryStatus, tailPage: page, numPagesToRead, untilAddress: endAddress);

            // Set all page read statuses to Pending
            for (var p = page; p < endPage; p++)
                recoveryStatus.readStatus[hlogBase.GetPageIndexForPage(p)] = ReadStatus.Pending;

            // Issue request to read pages as much as possible
            hlogBase.AsyncReadPagesForRecovery(page, numPagesToRead, endAddress, recoveryStatus, recoveryStatus.recoveryDevicePageOffset,
                recoveryStatus.recoveryDevice, RecoveryPhase.Pass1, mergeFromAddress);
        }

        /// <summary>
        /// Evict a page during recovery, first flushing it to the main log if it is a snapshot-region page. Snapshot-region pages
        /// (at or above <see cref="RecoveryStatus.snapshotScanFromAddress"/>) were read from the snapshot file and are not yet durable
        /// on the main log, so they are flushed — which also copies their objects from the snapshot object-log into the main object-log —
        /// before eviction, so an evicted record can be re-read from the main log/object-log on demand. Only pages that are actually
        /// evicted are flushed (replacing the former unconditional flush of every snapshot page). Hybrid-log-region pages, and all pages
        /// during hybrid-log recovery, are already durable, so we only await any in-flight flush before evicting. Recovery eviction is
        /// always bottom-up (ascending page order), which matches the object-log append order this copy relies on. The flush is awaited
        /// before <see cref="AllocatorBase{TStoreFunctions, TAllocator}.EvictPageForRecovery"/> frees the page so the async copy cannot
        /// read the page (or its slot, once the read loop reuses it) after it is freed.
        /// </summary>
        private void FlushIfNeededThenEvictPageForRecovery(RecoveryStatus recoveryStatus, int page)
        {
            var pageIndex = hlogBase.GetPageIndexForPage(page);
            if (recoveryStatus.snapshotScanFromAddress >= 0 && page >= hlogBase.GetPage(recoveryStatus.snapshotScanFromAddress))
                FlushSnapshotPageForRecovery(recoveryStatus, page);
            else
                recoveryStatus.WaitFlush(pageIndex);
            hlogBase.EvictPageForRecovery(page);
        }

        /// <summary>
        /// Flush a snapshot-region page to the main log (copying its objects from the snapshot object-log into the main object-log) and wait for the flush
        /// to complete, WITHOUT evicting it. Used both before evicting the page (see <see cref="FlushIfNeededThenEvictPageForRecovery"/>) and for the head
        /// page that straddles the final headAddress: the object-load pass keeps the page resident above the head cutoff but the records below the cutoff are
        /// disk-resident (below headAddress), so the page must be durable for them to be read back. Must be called before the page's objects are deserialized,
        /// while its records still carry their snapshot object-log positions.
        /// </summary>
        private void FlushSnapshotPageForRecovery(RecoveryStatus recoveryStatus, int page)
        {
            var pageIndex = hlogBase.GetPageIndexForPage(page);
            recoveryStatus.flushStatus[pageIndex] = FlushStatus.Pending;
            hlogBase.AsyncFlushPagesForRecovery(recoveryStatus.snapshotScanFromAddress, page, 1, AsyncFlushPageCallbackForRecovery,
                recoveryStatus, recoveryStatus.checkpointVersion, recoveryStatus.objectLogRecoveryDevice, formerFlushedUntilAddress: recoveryStatus.snapshotScanFromAddress,
                untilAddress: recoveryStatus.snapshotUntilAddress);
            recoveryStatus.WaitFlush(pageIndex);
            recoveryStatus.snapshotPageFlushedToMain[pageIndex] = true;
        }

        private void TrimLogPages(RecoveryStatus recoveryStatus, int tailPage, int numPagesToRead, long untilAddress)
        {
            if (hlogBase.logSizeTracker is null)
                return;

            // Recovery rebuilds the index as it replays the log, so re-sample per batch rather than relying on the sample
            // taken before the hybrid log was read.
            _ = hlogBase.logSizeTracker.RefreshExternalMemorySize();

            var headPage = hlogBase.GetPage(recoveryStatus.headAddress);
            var loadedPages = tailPage - headPage + 1;
            var totalPagesNeeded = loadedPages + numPagesToRead;

            // Respect the usual MinEvictionHeadAddressLag tail lag. Snapshot pages that must be evicted here are flushed to the main log
            // first (FlushIfNeededThenEvictPageForRecovery), so read-time eviction is free to evict any page to honor the memory budget.
            var maxHeadAddress = untilAddress - LogSizeTracker.MinEvictionHeadAddressLag;

            // Evict already-resident pages (from prior read batches) from headAddress upward to make room for this batch. Two things bound the eviction:
            //  - headPage < tailPage: only evict pages that have actually been read; never advance headAddress past pages not yet read (this batch and
            //    beyond). Advancing past an un-read page would place it below headAddress (disk-resident) without ever flushing it, so it would read back
            //    empty. Trimming the just-read pages to the memory budget is deferred to the object-load pass, which flushes each page it evicts.
            //  - totalPagesNeeded > BufferSize (or over budget): evict enough that the resident pages plus this batch fit the circular buffer. The budget's
            //    highTargetSize can exceed BufferSize * PageSize (e.g. a power-of-two page budget leaves highTargetSize just over BufferSize pages), and
            //    evicting only to the budget would free fewer than numPagesToRead slots, so the read would reuse a still-resident slot and overwrite it.
            // This is during Pass1, so there are no objects to evict; we're evicting a full page each iteration.
            while (totalPagesNeeded > 1
                && headPage < tailPage
                && (totalPagesNeeded > hlogBase.BufferSize
                    || hlogBase.logSizeTracker.RemainingBudget < (long)numPagesToRead * hlogBase.PageSize)
                && recoveryStatus.headAddress < maxHeadAddress)
            {
                var pageIndex = hlogBase.GetPageIndexForPage(headPage);
                if (hlogBase.IsAllocated(pageIndex))
                    FlushIfNeededThenEvictPageForRecovery(recoveryStatus, headPage);
                headPage++;
                recoveryStatus.headAddress = hlogBase.GetFirstValidLogicalAddressOnPage(headPage);
                totalPagesNeeded--;
            }
        }

        /// <summary>
        /// After the recovery read loop and deferred object load, evict object-free resident pages from headAddress upward until AllocatedPageCount is within
        /// <see cref="AllocatorBase{TStoreFunctions, TAllocator}.MaxAllocatedPageCount"/>, respecting <see cref="LogSizeTracker.MinEvictionHeadAddressLag"/>.
        /// The per-batch <see cref="TrimLogPages"/> reserves room for each upcoming read against the delta-padded highTargetSize budget and does not run after
        /// the final batch, so an object-free (inline) store can settle one page above the hard MaxAllocatedPageCount cap. Object-free snapshot pages are made
        /// durable on the main log by <see cref="FlushIfNeededThenEvictPageForRecovery"/> as they are evicted (re-read on demand); the walk stops at the first
        /// page with live objects, whose budget is governed by <see cref="RecoveryLoadObjectsPass2"/>'s heap-aware eviction. Dead pages below startPage (from
        /// store initialization) are freed up front in RecoverHybridLogAsync, so AllocatedPageCount here reflects only resident data and this budget walk is accurate.
        /// </summary>
        private void TrimResidentPagesToBudget(RecoveryStatus recoveryStatus, long untilAddress)
        {
            if (hlogBase.logSizeTracker is null)
                return;

            var maxHeadAddress = untilAddress - LogSizeTracker.MinEvictionHeadAddressLag;
            while (hlogBase.AllocatedPageCount > hlogBase.MaxAllocatedPageCount && recoveryStatus.headAddress < maxHeadAddress)
            {
                var hp = hlogBase.GetPage(recoveryStatus.headAddress);
                if (hlogBase.IsAllocated(hlogBase.GetPageIndexForPage(hp)))
                {
                    var objectIdMap = hlogBase._wrapper.GetPageObjectIdMap(hp);
                    if (objectIdMap is not null && objectIdMap.Count > 0)
                        break;
                    FlushIfNeededThenEvictPageForRecovery(recoveryStatus, hp);
                }
                recoveryStatus.headAddress = hlogBase.GetFirstValidLogicalAddressOnPage(hp + 1);
            }
        }

        /// <summary>
        /// Evict the pages the read loop brought in below <see cref="RecoveryStatus.headAddress"/>. Recovery reads them only to replay the index
        /// (it starts at the index checkpoint's address, or at BeginAddress without one), and any it changed have been flushed. Nothing else evicts
        /// below headAddress, and <see cref="AllocatorBase{TStoreFunctions, TAllocator}.RecoveryReset"/> starts ClosedUntilAddress there, so a page
        /// left as read would never be freed or cleared, and the tail would later reuse its slot as is: the page header's object-log floor and any
        /// bytes past the last record would be the old page's.
        /// </summary>
        /// <param name="recoveryStatus">The <see cref="RecoveryStatus"/> instance</param>
        /// <param name="startPage">The first page the read loop read</param>
        /// <param name="endPage">The page after the last page the read loop read</param>
        private void EvictPagesReadBelowHeadAddress(RecoveryStatus recoveryStatus, int startPage, int endPage)
        {
            // A later page read into the same slot replaced an earlier one, so only the last BufferSize pages read can still hold their own slots.
            var headPage = hlogBase.GetPage(recoveryStatus.headAddress);
            for (var page = Math.Max(startPage, endPage - hlogBase.BufferSize); page < headPage; page++)
            {
                if (hlogBase.IsAllocated(hlogBase.GetPageIndexForPage(page)))
                    hlogBase.EvictPageForRecovery(page);
            }
        }

        private async ValueTask<long> ReadPagesForRecoveryAsync(long untilAddress, RecoveryStatus recoveryStatus, int endPage,
            int numPagesToReadPerIteration, int page, CancellationToken cancellationToken, long mergeFromAddress = -1)
        {
            var readEndPage = Math.Min(page + numPagesToReadPerIteration, endPage);
            if (page < readEndPage)
            {
                var numPagesToRead = readEndPage - page;

                // Ensure that page slots that will be read into have been flushed from previous reads. Due to the use of a single read semaphore,
                // this must be done in batches of all flushes followed by all reads to ensure proper sequencing of reads when
                // usableCapacity != capacity (and thus the page-read index is not equal to the page-flush index).
                await WaitUntilAllPagesHaveBeenFlushedAsync(page, readEndPage, recoveryStatus, cancellationToken).ConfigureAwait(false);
                ReadPagesWithMemoryConstraint(untilAddress, recoveryStatus, page, readEndPage, numPagesToRead, mergeFromAddress);
            }

            return readEndPage;
        }

        /// <summary>
        /// Asynchronously recover the hybrid log from hybrid log files (not snapshot files).
        /// </summary>
        /// <param name="scanFromAddress">The address to start scanning from; the lowest address at which we will bring pages into the circular buffer (may be in the middle of a page)</param>
        /// <param name="recoverFromAddress">The address from which to perform recovery (undo v+1 records and append to tag-chain tail)</param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="nextVersion">The next version of the database at the time of checkpoint flush</param>
        /// <param name="checkpointType">The type of checkpoint</param>
        /// <param name="options">The recovery options</param>
        /// <param name="cancellationToken">The cancellation token</param>
        private async ValueTask<RecoveryStatus> RecoverHybridLogAsync(long scanFromAddress, long recoverFromAddress, long untilAddress, long nextVersion,
            CheckpointType checkpointType, long headAddress, RecoveryOptions options, CancellationToken cancellationToken)
        {
            var recoveryStatus = GetPageRangesToRead(scanFromAddress, untilAddress, out int startPage, out int endPage, out int numPagesToReadPerIteration);
            recoveryStatus.headAddress = headAddress;
            recoveryStatus.checkpointVersion = options.checkpointVersion;

            try
            {
                // Free any pages still allocated below startPage before reading. The store is freshly constructed for recovery with the allocator's minimum
                // pages allocated at page 0 (Head=Begin=Tail=0); when the checkpoint's BeginAddress is above page 0 those low pages lie below the first page we
                // read (startPage), and the upward-only read/eviction never reaches them. Freeing them up front keeps them out of AllocatedPageCount for the
                // whole budget-checked recovery, instead of carrying the dead pages through every budget check and reclaiming them at the end.
                for (var deadPage = 0; deadPage < startPage && deadPage < hlogBase.BufferSize; deadPage++)
                {
                    if (hlogBase.IsAllocated(hlogBase.GetPageIndexForPage(deadPage)))
                        hlogBase.EvictPageForRecovery(deadPage);
                }

                // A downlevel object log must be up-converted into the upgrade device before any page can be evicted, because an evicted page keeps
                // the object-log positions stamped on it. Recovery has already failed if a downlevel checkpoint has an object log but no upgrade
                // device, so an object log here means the upgrade device is present. This is started even when this phase has no pages to read,
                // because a snapshot recovery whose hybrid-log region is empty still has a snapshot region to convert.
                var upgradeObjectLog = HybridLogRecoveryInfo.UsesDownlevelObjectLog(options.checkpointVersion) && hlogBase.HasObjectLogDevice;
                if (upgradeObjectLog)
                    hlogBase.BeginObjectLogUpgrade();

                if (untilAddress <= scanFromAddress)
                {
                    CompleteObjectLogUpgradeIfDone(recoveryStatus, untilAddress, upgradeObjectLog, checkpointType);
                    return recoveryStatus;
                }

                for (int page = startPage; page < endPage; page += numPagesToReadPerIteration)
                {
                    var end = await ReadPagesForRecoveryAsync(untilAddress, recoveryStatus, endPage, numPagesToReadPerIteration, page, cancellationToken).ConfigureAwait(false);
                    for (var p = page; p < end; p++)
                    {
                        // Ensure page has been read into memory
                        var pageIndex = hlogBase.GetPageIndexForPage(p);
                        await recoveryStatus.WaitReadAsync(pageIndex, cancellationToken).ConfigureAwait(false);

                        // We make an extra pass to clear locks when reading every page back into memory
                        ClearBitsOnPage(p, untilAddress, in options, recoveryStatus.headAddress);
                        if (upgradeObjectLog)
                        {
                            // The conversion rewrites the whole page, so it subsumes the undo flush that ProcessReadPageAndFlush would issue.
                            _ = ProcessReadPage(recoverFromAddress, untilAddress, nextVersion, options, recoveryStatus, p, pageIndex);
                            UpgradeObjectLogPageForRecovery(recoveryStatus, scanFromAddress, untilAddress, p, in options);
                            continue;
                        }
                        ProcessReadPageAndFlush(scanFromAddress, recoverFromAddress, untilAddress, nextVersion, in options, recoveryStatus, p, pageIndex);
                    }
                }

                await WaitUntilAllPagesHaveBeenFlushedAsync(startPage, endPage, recoveryStatus, cancellationToken).ConfigureAwait(false);
                EvictPagesReadBelowHeadAddress(recoveryStatus, startPage, endPage);

                if (upgradeObjectLog)
                {
                    CompleteObjectLogUpgradeIfDone(recoveryStatus, untilAddress, upgradeObjectLog, checkpointType);
                    return recoveryStatus;
                }

                // Defer object loading when this is the hybrid-log phase of a snapshot recovery; RecoverHybridLogFromSnapshotFileAsync
                // loads the objects once after the snapshot pages have also been read (without their objects), so the final headAddress
                // (after eviction over the full recovered range) is honored. For FoldOver there is no following snapshot phase.
                if (checkpointType != CheckpointType.Snapshot)
                {
                    RecoveryLoadObjectsPass2(recoveryStatus, recoveryStatus.headAddress, untilAddress, snapshotObjectLogDevice: null, snapshotBoundaryPage: int.MaxValue);
                    TrimResidentPagesToBudget(recoveryStatus, untilAddress);
                }
                return recoveryStatus;
            }
            catch
            {
                // Reads and flushes this phase issued may still be in flight, writing into pages the caller may free once this throws.
                recoveryStatus.WaitForOutstandingIO();
                throw;
            }
        }

        /// <summary>
        /// Close out a downlevel object-log up-conversion at the end of the hybrid-log recovery phase. Snapshot recovery has a second
        /// region to convert, so its conversion stays open until <see cref="RecoverHybridLogFromSnapshotFileAsync"/> finishes; leaving it
        /// open keeps the snapshot-region flushes appending to the upgrade device and re-stamping each page header. FoldOver has no second
        /// region, so every page now points into the upgrade device and it becomes the live object log.
        /// </summary>
        private void CompleteObjectLogUpgradeIfDone(RecoveryStatus recoveryStatus, long untilAddress, bool upgradeObjectLog, CheckpointType checkpointType)
        {
            if (!upgradeObjectLog || checkpointType == CheckpointType.Snapshot)
                return;
            hlogBase.CompleteObjectLogUpgrade();
            TrimResidentPagesToBudget(recoveryStatus, untilAddress);
        }

        /// <summary>
        /// Up-convert one page of a downlevel checkpoint's object log. The page's objects are deserialized from the downlevel object log and
        /// the page is then rewritten: inline record images go back to the main log in place (the up-conversion is size-stable), while the
        /// objects are re-serialized in the current format and appended to the upgrade object log. Pages are converted one at a time and
        /// awaited, so object-log appends stay in ascending main-log order, which the page floors stamped during conversion assume.
        /// Converting before the page can be evicted is required: an evicted page would keep its downlevel object-log positions, which
        /// resolve against the wrong log once the upgrade log becomes live.
        /// </summary>
        /// <param name="recoveryStatus">The <see cref="RecoveryStatus"/> instance</param>
        /// <param name="scanFromAddress">The lowest address being recovered</param>
        /// <param name="untilAddress">The highest address being recovered</param>
        /// <param name="page">The page to convert</param>
        /// <param name="options">The recovery options</param>
        private void UpgradeObjectLogPageForRecovery(RecoveryStatus recoveryStatus, long scanFromAddress, long untilAddress, int page, in RecoveryOptions options)
        {
            var pageIndex = hlogBase.GetPageIndexForPage(page);
            var pageFromAddress = Math.Max(scanFromAddress, hlogBase.GetFirstValidLogicalAddressOnPage(page));
            var pageUntilAddress = Math.Min(untilAddress, hlogBase.GetLogicalAddressOfStartOfPage(page + 1));
            if (pageFromAddress >= pageUntilAddress)
            {
                recoveryStatus.flushStatus[pageIndex] = FlushStatus.Done;
                return;
            }

            // Deserialize from the downlevel object log, which is still the allocator's read device, using the downlevel decode.
            hlogBase.LoadObjectsForRecoveryPass2(page, pageFromAddress, pageUntilAddress, objectLogDevice: null, recoveryStatus.checkpointVersion);

            // The flush stops where the loaded range does. Past it, the page holds records this recovery did not process, such as next-version
            // records in the sector holding the tail, whose value slots hold object ids from the process that wrote them.
            recoveryStatus.flushStatus[pageIndex] = FlushStatus.Pending;
            hlogBase.AsyncFlushPagesForRecovery(scanFromAddress, page, 1, AsyncFlushPageCallbackForRecovery, recoveryStatus, options.checkpointVersion,
                untilAddress: untilAddress);
            recoveryStatus.WaitFlush(pageIndex);

            // Converted pages are durable and carry current-format positions, so they are safe to evict. Reclaim from the bottom up while
            // over budget, keeping the deserialized objects this pass materializes from accumulating across the whole recovered range.
            if (hlogBase.logSizeTracker is null)
                return;
            var maxHeadAddress = untilAddress - LogSizeTracker.MinEvictionHeadAddressLag;
            while (hlogBase.logSizeTracker.IsOverBudget && recoveryStatus.headAddress < maxHeadAddress)
            {
                var currentHeadPage = hlogBase.GetPage(recoveryStatus.headAddress);
                if (currentHeadPage >= page)
                    break;

                if (hlogBase.IsAllocated(hlogBase.GetPageIndexForPage(currentHeadPage)))
                    FlushIfNeededThenEvictPageForRecovery(recoveryStatus, currentHeadPage);
                recoveryStatus.headAddress = hlogBase.GetFirstValidLogicalAddressOnPage(currentHeadPage + 1);
            }
        }

        /// <summary>
        /// Get the range of pages to read from the hybrid log file(s) for recovery
        /// </summary>
        /// <param name="scanFromAddress">The address to start scanning from; the lowest address at which we will bring pages into the circular buffer (may be in the middle of a page)</param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="startPage">The first page to read</param>
        /// <param name="endPage">The last page to read</param>
        /// <param name="numPagesToReadPerIteration">The number of pages to read per iteration</param>
        /// <returns>The allocated <see cref="RecoveryStatus"/> instance.</returns>
        private RecoveryStatus GetPageRangesToRead(long scanFromAddress, long untilAddress,
            out int startPage, out int endPage, out int numPagesToReadPerIteration)
        {
            startPage = hlogBase.GetPage(scanFromAddress);
            endPage = hlogBase.GetPage(untilAddress);
            if (untilAddress > hlogBase.GetFirstValidLogicalAddressOnPage(endPage) && untilAddress > scanFromAddress)
                endPage++;

            // Read as many pages as buffer allows, leaving room for at least 1 page for eviction.
            numPagesToReadPerIteration = Math.Min(hlogBase.BufferSize - 1, endPage - startPage);

            // Never read more pages per batch than the memory budget allows. BufferSize can exceed MaxAllocatedPageCount when the budget is not a
            // power-of-two page count (e.g. a 23k budget => MaxAllocatedPageCount 5, BufferSize 8); reading a full BufferSize-1 batch would fill the
            // circular buffer above MaxAllocatedPageCount, leaving over-budget pages resident that read-time eviction (TrimLogPages) cannot reclaim
            // because they were read below the eviction floor (untilAddress - MinEvictionHeadAddressLag). MaxAllocatedPageCount is the allocator's hard
            // cap on AllocatedPageCount, so honoring it here keeps recovery within budget at every step (modulo the MinEvictionHeadAddressLag tail).
            if (hlogBase.logSizeTracker is not null && hlogBase.MaxAllocatedPageCount < numPagesToReadPerIteration)
                numPagesToReadPerIteration = hlogBase.MaxAllocatedPageCount;
            return new RecoveryStatus(hlogBase.BufferSize);
        }

        /// <summary>
        /// Process a page that has been read from the hybrid log file (not snapshot), and flush it if necessary
        /// </summary>
        /// <param name="scanFromAddress">The address to start scanning from; the lowest address at which we will bring pages into the circular buffer (may be in the middle of a page)</param>
        /// <param name="recoverFromAddress">The address from which to perform recovery (undo v+1 records and append to tag-chain tail)</param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="nextVersion">The next version of the database at the time of checkpoint flush</param>
        /// <param name="options">The recovery options</param>
        /// <param name="recoveryStatus">The <see cref="RecoveryStatus"/> instance</param>
        /// <param name="page">The page number to process</param>
        /// <param name="pageIndex">The index of <paramref name="page"/> in the allocator's circular page buffer</param>
        private void ProcessReadPageAndFlush(long scanFromAddress, long recoverFromAddress, long untilAddress, long nextVersion, in RecoveryOptions options,
            RecoveryStatus recoveryStatus, int page, int pageIndex)
        {
            if (ProcessReadPage(recoverFromAddress, untilAddress, nextVersion, options, recoveryStatus, page, pageIndex))
            {
                // Page was modified due to undoFutureVersion. Flush it to disk; the callback issues the after-capacity read request if necessary.
                hlogBase.AsyncFlushPagesForRecovery(scanFromAddress, page, 1, AsyncFlushPageCallbackForRecovery, recoveryStatus, options.checkpointVersion);
                return;
            }

            // We do not need to flush
            recoveryStatus.flushStatus[pageIndex] = FlushStatus.Done;
        }

        /// <summary>
        /// Determine address ranges on a page that has been read from the hybrid log file (not snapshot), then recover from that page.
        /// </summary>
        /// <param name="recoverFromAddress">The address from which to perform recovery (undo v+1 records and append to tag-chain tail)</param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="nextVersion">The next version of the database at the time of checkpoint flush</param>
        /// <param name="options">The recovery options</param>
        /// <param name="recoveryStatus">The <see cref="RecoveryStatus"/> instance</param>
        /// <param name="page">The page number to process</param>
        /// <param name="pageIndex">The index of <paramref name="page"/> in the allocator's circular page buffer</param>
        /// <returns></returns>
        private bool ProcessReadPage(long recoverFromAddress, long untilAddress, long nextVersion, in RecoveryOptions options, RecoveryStatus recoveryStatus,
            int page, int pageIndex)
        {
            var startLogicalAddressOfPage = hlogBase.GetLogicalAddressOfStartOfPage(page);    // Do not offset for page header; that's done below and in RecoverFromPage
            var endLogicalAddressOfPage = hlogBase.GetLogicalAddressOfStartOfPage(page + 1);
            var startPhysicalAddressOfPage = hlogBase.GetPhysicalAddress(startLogicalAddressOfPage);

            var inspectFromAddress = options.snapshotReferenceStart < options.snapshotReferenceEnd
                ? Math.Min(recoverFromAddress, options.snapshotReferenceStart) : recoverFromAddress;
            if (inspectFromAddress >= endLogicalAddressOfPage)
                return false;

            var pageFromAddressOffset = (long)hlogBase.pageHeaderSize;
            var pageUntilAddressOffset = hlogBase.GetPageSize();

            if (inspectFromAddress > startLogicalAddressOfPage)
            {
                pageFromAddressOffset = hlogBase.GetOffsetOnPage(inspectFromAddress);
                Debug.Assert(pageFromAddressOffset >= hlogBase.pageHeaderSize, $"pageFromAddressOffset {pageFromAddressOffset} must be >= hlogBase.pageHeaderSize {hlogBase.pageHeaderSize} (which may be 0)");
            }
            if (untilAddress < endLogicalAddressOfPage)
                pageUntilAddressOffset = hlogBase.GetOffsetOnPage(untilAddress);

            if (RecoverFromPage(recoverFromAddress, pageFromAddressOffset, pageUntilAddressOffset, startLogicalAddressOfPage, startPhysicalAddressOfPage,
                options, isSnapshotPage: false, ref recoveryStatus.IsolatedKeyReadBuffers, objectLogRecoveryDevice: null, objectLogRecoveryReadEnd: 0))
            {
                // The current page was modified due to undoFutureVersion; caller will flush it to storage and issue a read request if necessary.
                recoveryStatus.readStatus[pageIndex] = ReadStatus.Pending;
                recoveryStatus.flushStatus[pageIndex] = FlushStatus.Pending;
                return true;
            }

            return false;
        }

        private async ValueTask WaitUntilAllPagesHaveBeenFlushedAsync(int startPage, int endPage, RecoveryStatus recoveryStatus, CancellationToken cancellationToken)
        {
            for (int page = startPage; page < endPage; page++)
                await recoveryStatus.WaitFlushAsync(hlogBase.GetPageIndexForPage(page), cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Asynchronously recover the hybrid log from snapshot files.
        /// </summary>
        /// <param name="scanFromAddress">The address to start scanning from; the lowest address at which we will bring pages into the circular buffer (may be in the middle of a page)</param>
        /// <param name="recoverFromAddress">The address from which to perform recovery (undo v+1 records and append to tag-chain tail)</param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="snapshotStartAddress">The start of the mutable region; the FlushedUntilAddress at the start of the WAIT_FLUSH phase</param>
        /// <param name="snapshotEndAddress">The end of the snapshot; the tailAddress at the start of the WAIT_FLUSH phase</param>
        /// <param name="snapshotObjectLogTail">The tail of the checkpoint's snapshot object log.</param>
        /// <param name="nextVersion">The next version of the database at the time of checkpoint flush</param>
        /// <param name="guid">The checkpoint token guid</param>
        /// <param name="headAddress">The headAddress resulting from the preceding hybrid-log recovery phase (the lowest resident address); seeds eviction tracking here</param>
        /// <param name="beginAddress">The checkpoint's BeginAddress; main-log bytes below it are not read</param>
        /// <param name="options">The recovery options</param>
        /// <returns>The final headAddress (lowest resident address) after reading the snapshot pages and loading objects</returns>
        private async ValueTask<long> RecoverHybridLogFromSnapshotFileAsync(long scanFromAddress, long recoverFromAddress, long untilAddress,
            long snapshotStartAddress, long snapshotEndAddress, long snapshotObjectLogTail,
            long nextVersion, Guid guid, long headAddress, long beginAddress, RecoveryOptions options,
            CancellationToken cancellationToken)
        {
            GetSnapshotPageRangesToRead(scanFromAddress, untilAddress, snapshotStartAddress, snapshotEndAddress, snapshotObjectLogTail, options.checkpointVersion, guid,
                out int startPage, out int endPage, out int snapshotEndPage, out var recoveryStatus, out int numPagesToReadPerIteration);

            try
            {
                // Seed the head from the preceding hybrid-log phase so the snapshot-read loop (TrimLogPages) and the deferred object load
                // evict from, and track, the correct lowest-resident address across the full recovered range.
                recoveryStatus.headAddress = headAddress;
                recoveryStatus.checkpointVersion = options.checkpointVersion;

                // Mark this as snapshot recovery: eviction (read-time and load-time) must flush a snapshot-region page to the main log before freeing
                // it (FlushIfNeededThenEvictPageForRecovery), since it was read from the snapshot file and is not otherwise durable. scanFromAddress is
                // the hybrid-log/snapshot boundary; pages at or above its page are the snapshot region (read from the snapshot device without their
                // objects), pages strictly below it are the hybrid-log region (already durable on the main log/object-log).
                recoveryStatus.snapshotScanFromAddress = scanFromAddress;
                recoveryStatus.snapshotUntilAddress = untilAddress;
                var snapshotBoundaryPage = hlogBase.GetPage(scanFromAddress);

                // The hybrid-log phase leaves a downlevel up-conversion open when there is a snapshot region to convert as well, so that the
                // snapshot-region flushes keep appending to the upgrade device and re-stamping each page header.
                var upgradeObjectLog = hlogBase.IsUpgradingObjectLog;

                // Snapshot recovery overlays the snapshot image only at/above scanFromAddress, which is the recovered
                // mainLogRecoveryEndAddress. Usually the preceding main-log recovery leaves this boundary page resident. An
                // index checkpoint may make that replay unnecessary, however, so load the durable main prefix on demand
                // before issuing the snapshot suffix read. When BeginAddress is at or above the boundary, the prefix holds no
                // live record and may never have been written, since a shift of BeginAddress past records that were never
                // flushed (as FLUSHALL and FLUSHDB do) writes nothing; the page is then allocated empty instead of read.
                if (hlogBase.GetOffsetOnPage(scanFromAddress) > 0)
                {
                    var boundaryPageIndex = hlogBase.GetPageIndexForPage(snapshotBoundaryPage);
                    if (!hlogBase.IsAllocated(boundaryPageIndex))
                    {
                        if (beginAddress >= scanFromAddress)
                        {
                            hlogBase._wrapper.AllocatePage(boundaryPageIndex);
                        }
                        else
                        {
                            recoveryStatus.readStatus[boundaryPageIndex] = ReadStatus.Pending;
                            hlogBase.AsyncReadPagesForRecovery(snapshotBoundaryPage, 1, scanFromAddress, recoveryStatus,
                                recoveryPhase: RecoveryPhase.Pass1);
                            await recoveryStatus.WaitReadAsync(boundaryPageIndex, cancellationToken).ConfigureAwait(false);
                            ClearBitsOnPage(snapshotBoundaryPage, scanFromAddress, in options, recoveryStatus.headAddress);
                        }
                    }
                }

                // Notify application of checkpoint token before processing snapshot records
                if (storeFunctions.CallOnDiskRead)
                    storeFunctions.OnRecovery(guid);

                for (int page = startPage; page < endPage; page += numPagesToReadPerIteration)
                {
                    var batchEnd = Math.Min(page + numPagesToReadPerIteration, endPage);
                    for (var pendingPage = page; pendingPage < batchEnd; pendingPage++)
                        recoveryStatus.snapshotPageFlushedToMain[hlogBase.GetPageIndexForPage(pendingPage)] = false;

                    _ = await ReadPagesForRecoveryAsync(snapshotEndAddress, recoveryStatus, snapshotEndPage, numPagesToReadPerIteration, page,
                        cancellationToken, mergeFromAddress: scanFromAddress).ConfigureAwait(false);
                    var end = batchEnd;

                    for (var p = page; p < end; p++)
                    {
                        int pageIndex = hlogBase.GetPageIndexForPage(p);
                        if (p < snapshotEndPage)
                        {
                            // Ensure the page is read from file
                            await recoveryStatus.WaitReadAsync(pageIndex, cancellationToken).ConfigureAwait(false);

                            // We make an extra pass to clear locks when reading pages back into memory
                            ClearBitsOnPage(p, untilAddress, in options, recoveryStatus.headAddress, snapshotFromAddress: scanFromAddress);
                        }
                        else
                        {
                            await recoveryStatus.WaitFlushAsync(pageIndex, cancellationToken).ConfigureAwait(false);
                            if (!hlogBase.IsAllocated(pageIndex))
                                hlog.AllocatePage(pageIndex);
                            else
                                hlogBase.ClearPage(pageIndex);
                        }
                    }

                    RecoverSnapshotPages(Math.Max(recoverFromAddress, scanFromAddress), untilAddress, nextVersion, in options, recoveryStatus, page, end);

                    if (upgradeObjectLog)
                    {
                        // Convert this batch before the next batch's read can evict any of it; an evicted page would keep its snapshot
                        // object-log positions, which resolve against the wrong file once the upgrade device becomes live.
                        for (var p = page; p < end; p++)
                            UpgradeSnapshotObjectLogPageForRecovery(recoveryStatus, scanFromAddress, untilAddress, p, in options);
                    }
                }

                await WaitUntilAllPagesHaveBeenFlushedAsync(startPage, endPage, recoveryStatus, cancellationToken).ConfigureAwait(false);

                if (upgradeObjectLog)
                {
                    // Both regions are converted, so the conversion's destination becomes the live object log. The conversion pass has already
                    // loaded each page's objects from the current-format bytes it wrote, so the deferred object load has nothing left to do.
                    hlogBase.CompleteObjectLogUpgrade();
                    TrimResidentPagesToBudget(recoveryStatus, untilAddress);
                }
                else
                {
                    // Deferred object load: a single top-down pass over the full recovered range [headAddress, untilAddress), evicting bottom-up to honor the
                    // memory budget and flushing any evicted snapshot page to the main log first. Records on snapshot-region pages (snapshotBoundaryPage and above)
                    // still carry their snapshot object-log positions, so their objects are read from the snapshot object-log device; hybrid-log-region pages (below
                    // the boundary) reference the main object-log (null device). The device is selected per page inside the pass. This leaves a clean, unbroken set
                    // of resident pages down to headAddress with their objects loaded.
                    RecoveryLoadObjectsPass2(recoveryStatus, recoveryStatus.headAddress, untilAddress, recoveryStatus.objectLogRecoveryDevice, snapshotBoundaryPage);

                    // Bring AllocatedPageCount within the hard MaxAllocatedPageCount cap for object-free pages (see TrimResidentPagesToBudget): the per-batch
                    // read-time trim targets the delta-padded highTargetSize and does not run after the final batch, so an inline store can settle one page over.
                    TrimResidentPagesToBudget(recoveryStatus, untilAddress);
                }

                return recoveryStatus.headAddress;
            }
            finally
            {
                // On success and on failure alike. The snapshot object log reads its device, so close it first; Dispose then waits for any read
                // or flush that a failure or cancellation left in flight before it closes the devices.
                hlogBase.CloseRecoverySnapshotObjectLog();
                recoveryStatus.Dispose();
            }
        }

        /// <summary>
        /// Up-convert one snapshot-region page of a downlevel checkpoint. The page's objects are deserialized from the downlevel SNAPSHOT
        /// object log and the page is then flushed to the main log, re-serializing those objects in the current format onto the upgrade
        /// object log. A current-format snapshot's records are copied to the main object log instead, but a downlevel snapshot's object bytes
        /// are not in the current format. Pages are converted one at a time and awaited, in ascending main-log order, which the page floors
        /// stamped during conversion assume.
        /// </summary>
        /// <param name="recoveryStatus">The <see cref="RecoveryStatus"/> instance</param>
        /// <param name="scanFromAddress">The hybrid-log/snapshot boundary; the lowest address of the snapshot region</param>
        /// <param name="untilAddress">The highest address being recovered</param>
        /// <param name="page">The page to convert</param>
        /// <param name="options">The recovery options</param>
        private void UpgradeSnapshotObjectLogPageForRecovery(RecoveryStatus recoveryStatus, long scanFromAddress, long untilAddress, int page, in RecoveryOptions options)
        {
            var pageIndex = hlogBase.GetPageIndexForPage(page);
            var pageFromAddress = Math.Max(scanFromAddress, hlogBase.GetFirstValidLogicalAddressOnPage(page));
            var pageUntilAddress = Math.Min(untilAddress, hlogBase.GetLogicalAddressOfStartOfPage(page + 1));
            if (pageFromAddress >= pageUntilAddress || !hlogBase.IsAllocated(pageIndex))
            {
                recoveryStatus.flushStatus[pageIndex] = FlushStatus.Done;
                return;
            }

            // Deserialize from the downlevel snapshot object log, bounded by its own durable end; that address space is unrelated to the
            // main object log's, so it must be passed explicitly rather than inferred from the allocator's device.
            hlogBase.LoadObjectsForRecoveryPass2(page, pageFromAddress, pageUntilAddress, recoveryStatus.objectLogRecoveryDevice,
                recoveryStatus.checkpointVersion, recoveryStatus.objectLogRecoveryReadEnd);

            // Flush without the snapshot device: the objects are resident now, so they are re-serialized from the page rather than copied. The
            // flush stops at the recovered tail: past it, the Snapshot's image of its tail page holds the next-version records written after the
            // tail was sampled, which recovery does not process and whose value slots hold object ids from the process that wrote them.
            recoveryStatus.flushStatus[pageIndex] = FlushStatus.Pending;
            hlogBase.AsyncFlushPagesForRecovery(scanFromAddress, page, 1, AsyncFlushPageCallbackForRecovery, recoveryStatus, options.checkpointVersion,
                untilAddress: untilAddress);
            recoveryStatus.WaitFlush(pageIndex);

            // The page's records now carry main-object-log positions, so any later load for this page reads from the main (upgrade) device.
            recoveryStatus.snapshotPageFlushedToMain[pageIndex] = true;

            // Converted pages are durable and carry current-format positions, so they are safe to evict. Reclaim from the bottom up while
            // over budget, keeping the deserialized objects this pass materializes from accumulating across the whole recovered range.
            if (hlogBase.logSizeTracker is null)
                return;
            var maxHeadAddress = untilAddress - LogSizeTracker.MinEvictionHeadAddressLag;
            while (hlogBase.logSizeTracker.IsOverBudget && recoveryStatus.headAddress < maxHeadAddress)
            {
                var currentHeadPage = hlogBase.GetPage(recoveryStatus.headAddress);
                if (currentHeadPage >= page)
                    break;

                if (hlogBase.IsAllocated(hlogBase.GetPageIndexForPage(currentHeadPage)))
                    FlushIfNeededThenEvictPageForRecovery(recoveryStatus, currentHeadPage);
                recoveryStatus.headAddress = hlogBase.GetFirstValidLogicalAddressOnPage(currentHeadPage + 1);
            }
        }

        /// <summary>
        /// Load (deserialize) objects for the recovered pages in the address range [<paramref name="fromAddress"/>, <paramref name="untilAddress"/>),
        /// in a single top-down pass, evicting pages bottom-up (flushing any evicted snapshot page first) to honor the memory budget when a size tracker
        /// is attached. The object-log device is selected per page at <paramref name="snapshotBoundaryPage"/>. The page range is derived from the addresses.
        /// </summary>
        /// <param name="recoveryStatus">The <see cref="RecoveryStatus"/> instance; its headAddress is the eviction floor and is advanced as pages are evicted</param>
        /// <param name="fromAddress">The lowest address whose objects are to be loaded (the load floor; pages below it are not loaded by this call)</param>
        /// <param name="untilAddress">The end of the range whose objects are to be loaded</param>
        /// <param name="snapshotObjectLogDevice">The snapshot object-log device used for records at or above the exact snapshot boundary whose
        /// positions have not yet been rewritten to the main object log</param>
        /// <param name="snapshotBoundaryPage">The page containing the hybrid-log/snapshot boundary; int.MaxValue for FoldOver</param>
        private void RecoveryLoadObjectsPass2(RecoveryStatus recoveryStatus, long fromAddress, long untilAddress, IDevice snapshotObjectLogDevice, int snapshotBoundaryPage)
        {
            if (fromAddress >= untilAddress)
                return;

            var startPage = hlogBase.GetPage(fromAddress);
            var endPage = hlogBase.GetPage(untilAddress);
            if (untilAddress > hlogBase.GetFirstValidLogicalAddressOnPage(endPage))
                endPage++;

            // Load all objects from fromAddress to untilAddress with no eviction when there is no size tracker.
            if (hlogBase.logSizeTracker is null)
            {
                for (var page = startPage; page < endPage; page++)
                {
                    var pageIndex = hlogBase.GetPageIndexForPage(page);
                    if (!hlogBase.IsAllocated(pageIndex))
                        continue;

                    var pageFromAddress = page == startPage ? fromAddress : hlogBase.GetFirstValidLogicalAddressOnPage(page);
                    var pageUntilAddress = page == endPage - 1 ? untilAddress : hlogBase.GetLogicalAddressOfStartOfPage(page + 1);
                    LoadPageObjects(page, pageFromAddress, pageUntilAddress);
                }
                return;
            }

            // With a size tracker, iterate pages from highest (untilAddress) to lowest (fromAddress) with budget control, evicting pages (and moving headAddress up) as needed.
            _ = hlogBase.logSizeTracker.RefreshExternalMemorySize();
            var maxHeadAddress = untilAddress - LogSizeTracker.MinEvictionHeadAddressLag;

            for (var page = endPage - 1; page >= startPage; page--)
            {
                var pageIndex = hlogBase.GetPageIndexForPage(page);
                if (!hlogBase.IsAllocated(pageIndex))
                    continue;

                var pageFromAddress = Math.Max(fromAddress, hlogBase.GetFirstValidLogicalAddressOnPage(page));
                var pageUntilAddress = page == endPage - 1 ? untilAddress : hlogBase.GetLogicalAddressOfStartOfPage(page + 1);
                if (pageFromAddress >= pageUntilAddress)
                    continue;

                // Enforce MinEvictionHeadAddressLag: clamp pageFromAddress
                if (pageFromAddress > maxHeadAddress)
                    pageFromAddress = maxHeadAddress;

                var totalPageObjectSize = CalculatePageObjectSizes(page, pageFromAddress, pageUntilAddress);
                if (totalPageObjectSize == 0)
                {
                    LoadPageObjects(page, Math.Max(pageFromAddress, recoveryStatus.headAddress), pageUntilAddress);
                    continue;
                }

                var remainingBudget = hlogBase.logSizeTracker.RemainingBudget;
                var pageCutoff = hlogBase.FindHeadAddressCutoffOnPage(page, pageUntilAddress, totalPageObjectSize, page - hlogBase.GetPage(recoveryStatus.headAddress), remainingBudget, recoveryStatus.checkpointVersion, out var numPagesBelowToEvict);

                // Evict pages below if needed
                var currentHeadPage = hlogBase.GetPage(recoveryStatus.headAddress);
                while (numPagesBelowToEvict > 0 && currentHeadPage < page)
                {
                    var headPageIndex = hlogBase.GetPageIndexForPage(currentHeadPage);
                    if (hlogBase.IsAllocated(headPageIndex))
                        FlushIfNeededThenEvictPageForRecovery(recoveryStatus, currentHeadPage);

                    currentHeadPage++;
                    recoveryStatus.headAddress = hlogBase.GetFirstValidLogicalAddressOnPage(currentHeadPage);
                    numPagesBelowToEvict--;
                }

                // If the cutoff leaves records read from the snapshot file below it on this page, those records become disk-resident (below the final headAddress)
                // while the page stays resident above the cutoff, so flush the page to the main log first — keeping it resident — so they are durable and can be
                // read back. Records below snapshotScanFromAddress are already durable. Must be before deserialization, while the records still carry their snapshot
                // object-log positions.
                if (recoveryStatus.snapshotScanFromAddress >= 0
                        && pageCutoff > Math.Max(recoveryStatus.snapshotScanFromAddress, hlogBase.GetFirstValidLogicalAddressOnPage(page)))
                    FlushSnapshotPageForRecovery(recoveryStatus, page);

                // Load the objects of the records from the cutoff, or from headAddress if that is higher on this page, to pageUntilAddress, with
                // per-record budget checking via DeserializeObjectsOnPage. Records below that are below the final headAddress, so they are read from
                // disk on demand; loading theirs would leave their heap counted, since evicting the page subtracts heap sizes only from headAddress up.
                LoadPageObjects(page, Math.Max(pageCutoff, recoveryStatus.headAddress), pageUntilAddress);

                // After loading, recheck budget. If over budget, evict from headAddress up to and including loaded records.
                if (hlogBase.logSizeTracker.IsOverBudget && recoveryStatus.headAddress < maxHeadAddress)
                {
                    // Evict from headAddress upward until under budget or at the lag limit
                    while (hlogBase.logSizeTracker.IsOverBudget && recoveryStatus.headAddress < maxHeadAddress)
                    {
                        currentHeadPage = hlogBase.GetPage(recoveryStatus.headAddress);
                        if (currentHeadPage >= page)
                            break;

                        var headPageIndex = hlogBase.GetPageIndexForPage(currentHeadPage);
                        if (hlogBase.IsAllocated(headPageIndex))
                            FlushIfNeededThenEvictPageForRecovery(recoveryStatus, currentHeadPage);

                        recoveryStatus.headAddress = hlogBase.GetFirstValidLogicalAddressOnPage(currentHeadPage + 1);
                    }

                }

                // Advance headAddress to the cutoff ONLY when the current page is the head page (all pages below it were evicted above, so
                // headAddress is already on this page). In that case the cutoff is a sub-page boundary: records below it on this page are
                // evicted (and the page was flushed above, keeping it resident) so headAddress moves up to the cutoff. When pages below this
                // one remain resident (we evicted only enough whole pages to get under budget, and the cutoff is this page's start), headAddress
                // must stay at the lowest resident page — jumping it to this page would leave those still-resident pages below headAddress and
                // un-flushed, reading back empty. The loop then continues down to and loads those pages.
                if (pageCutoff > recoveryStatus.headAddress && hlogBase.GetPage(recoveryStatus.headAddress) == page)
                    recoveryStatus.headAddress = pageCutoff;

                // If headAddress is on or above the current page, we're done
                if (recoveryStatus.headAddress >= hlogBase.GetFirstValidLogicalAddressOnPage(page))
                    break;
            }

            void LoadPageObjects(int page, long pageFromAddress, long pageUntilAddress)
            {
                var pageIndex = hlogBase.GetPageIndexForPage(page);
                var readsFromMain = page < snapshotBoundaryPage || recoveryStatus.snapshotPageFlushedToMain[pageIndex];
                if (readsFromMain)
                {
                    hlogBase.LoadObjectsForRecoveryPass2(page, pageFromAddress, pageUntilAddress, objectLogDevice: null, recoveryStatus.checkpointVersion);
                    return;
                }

                var boundaryAddress = recoveryStatus.snapshotScanFromAddress;
                if (page == snapshotBoundaryPage && pageFromAddress < boundaryAddress)
                {
                    hlogBase.LoadObjectsForRecoveryPass2(page, pageFromAddress, Math.Min(pageUntilAddress, boundaryAddress), objectLogDevice: null, recoveryStatus.checkpointVersion);
                    pageFromAddress = boundaryAddress;
                }

                if (pageFromAddress < pageUntilAddress)
                    hlogBase.LoadObjectsForRecoveryPass2(page, pageFromAddress, pageUntilAddress, snapshotObjectLogDevice,
                        recoveryStatus.checkpointVersion, recoveryStatus.objectLogRecoveryReadEnd);

                // This page was never flushed to main, so its header still holds the snapshot object-log position it was checkpointed with
                // while its objects are now resident and will be re-serialized into the main object log by the next flush. Return the header
                // to the freshly-allocated state so that flush stamps the main position itself.
                hlogBase.ResetRecoveredResidentPageHeader(page);
            }

            long CalculatePageObjectSizes(int page, long pageFromAddress, long pageUntilAddress)
            {
                var pageIndex = hlogBase.GetPageIndexForPage(page);
                if (page != snapshotBoundaryPage || recoveryStatus.snapshotPageFlushedToMain[pageIndex])
                    return hlogBase.CalculatePageObjectSizes(page, pageFromAddress, pageUntilAddress, recoveryStatus.checkpointVersion);

                // Main- and snapshot-object-log positions are unrelated address spaces. Size each side independently
                // so neither the budget estimate nor its final-record hint treats the first record across the boundary as a successor.
                var boundaryAddress = recoveryStatus.snapshotScanFromAddress;
                var mainSize = pageFromAddress < boundaryAddress
                    ? hlogBase.CalculatePageObjectSizes(page, pageFromAddress, Math.Min(pageUntilAddress, boundaryAddress), recoveryStatus.checkpointVersion)
                    : 0;
                var snapshotSize = pageUntilAddress > boundaryAddress
                    ? hlogBase.CalculatePageObjectSizes(page, Math.Max(pageFromAddress, boundaryAddress), pageUntilAddress, recoveryStatus.checkpointVersion)
                    : 0;
                return checked(mainSize + snapshotSize);
            }
        }

        /// <summary>
        /// For each page in the snapshot from [page, end), rebuild the index from the page's records. Pages are read from the
        /// snapshot file without their objects; objects are loaded later by the single deferred <see cref="RecoveryLoadObjectsPass2"/>.
        /// Snapshot pages are made durable on the main log only when (and if) they are evicted, by <see cref="FlushIfNeededThenEvictPageForRecovery"/>.
        /// </summary>
        private void RecoverSnapshotPages(long recoverFromAddress, long untilAddress, long nextVersion, in RecoveryOptions options,
            RecoveryStatus recoveryStatus, int page, int end)
        {
            for (var p = page; p < end; p++)
            {
                int pageIndex = hlogBase.GetPageIndexForPage(p);

                var endLogicalAddress = hlogBase.GetLogicalAddressOfStartOfPage(p + 1);
                if (recoverFromAddress < endLogicalAddress && recoverFromAddress < untilAddress)
                    ProcessReadSnapshotPage(recoverFromAddress, untilAddress, nextVersion, options, recoveryStatus, p, pageIndex);
            }
        }

        /// <summary>
        /// Get the range of pages to read from the snapshot file(s) for recovery
        /// </summary>
        /// <param name="scanFromAddress">The address to start scanning from; the lowest address at which we will bring pages into the circular buffer (may be in the middle of a page)</param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="snapshotStartAddress">The start of the mutable region; the FlushedUntilAddress at the start of the WAIT_FLUSH phase</param>
        /// <param name="snapshotEndAddress">The end of the snapshot; the tailAddress at the start of the WAIT_FLUSH phase</param>
        /// <param name="snapshotObjectLogTail">The tail of the checkpoint's snapshot object log</param>
        /// <param name="checkpointVersion">The checkpoint version, which selects the object-log decode</param>
        /// <param name="guid">The checkpoint token guid</param>
        /// <param name="startPage">The first page to read; the page of <paramref name="scanFromAddress"/></param>
        /// <param name="endPage">The last page to read; the page of <paramref name="untilAddress"/></param>
        /// <param name="snapshotEndPage">The page of <paramref name="snapshotEndAddress"/></param>
        /// <param name="recoveryStatus">The allocated <see cref="RecoveryStatus"/> instance</param>
        /// <param name="numPagesToReadPerIteration">The number of pages to read per iteration</param>
        private void GetSnapshotPageRangesToRead(long scanFromAddress, long untilAddress, long snapshotStartAddress, long snapshotEndAddress,
            long snapshotObjectLogTail, int checkpointVersion, Guid guid,
            out int startPage, out int endPage, out int snapshotEndPage, out RecoveryStatus recoveryStatus, out int numPagesToReadPerIteration)
        {
            // Compute startPage and endPage
            startPage = hlogBase.GetPage(scanFromAddress);
            endPage = hlogBase.GetPage(untilAddress);
            if (untilAddress > hlogBase.GetFirstValidLogicalAddressOnPage(endPage) && untilAddress > scanFromAddress)
                endPage++;
            var snapshotStartPage = hlogBase.GetPage(snapshotStartAddress);
            snapshotEndPage = hlogBase.GetPage(snapshotEndAddress);
            if (snapshotEndAddress > hlogBase.GetFirstValidLogicalAddressOnPage(snapshotEndPage) && snapshotEndAddress > snapshotStartAddress)
                snapshotEndPage++;

            // The status owns the snapshot devices from here on, so a failure below disposes them with it.
            var isDownlevel = HybridLogRecoveryInfo.UsesDownlevelObjectLog(checkpointVersion);
            recoveryStatus = new RecoveryStatus(hlogBase.BufferSize)
            {
                recoveryDevice = checkpointManager.GetSnapshotLogDevice(guid),
                objectLogRecoveryReadEnd = isDownlevel ? snapshotObjectLogTail : 0,
                recoveryDevicePageOffset = snapshotStartPage
            };
            try
            {
                var objectLogRecoveryDevice = hlogBase._wrapper.HasObjectLog ? checkpointManager.GetSnapshotObjectLogDevice(guid) : null;
                recoveryStatus.objectLogRecoveryDevice = objectLogRecoveryDevice;
                recoveryStatus.recoveryDevice.Initialize(hlogBase.GetMainLogSegmentSize());
                objectLogRecoveryDevice?.Initialize(hlogBase.GetObjectLogSegmentSize());

                // A current-format snapshot object log is read through an object log positioned at its tail, selected by passing its device.
                if (!isDownlevel && objectLogRecoveryDevice is not null)
                    hlogBase.OpenRecoverySnapshotObjectLog(objectLogRecoveryDevice, snapshotObjectLogTail);
            }
            catch
            {
                recoveryStatus.Dispose();
                throw;
            }

            // Read as many pages as buffer allows, leaving room for at least 1 page for eviction.
            numPagesToReadPerIteration = Math.Min(hlogBase.BufferSize - 1, endPage - startPage);

            // Never read more pages per batch than the memory budget allows (see GetPageRangesToRead for the full rationale): BufferSize can exceed
            // MaxAllocatedPageCount when the budget is not a power-of-two page count, and a full BufferSize-1 batch would fill the circular buffer above
            // MaxAllocatedPageCount with pages read below the eviction floor that TrimLogPages cannot reclaim.
            if (hlogBase.logSizeTracker is not null && hlogBase.MaxAllocatedPageCount < numPagesToReadPerIteration)
                numPagesToReadPerIteration = hlogBase.MaxAllocatedPageCount;
        }

        private void ProcessReadSnapshotPage(long recoverFromAddress, long untilAddress, long nextVersion, in RecoveryOptions options, RecoveryStatus recoveryStatus, int page, int pageIndex)
        {
            // Page at hand
            var startLogicalAddressOfPage = hlogBase.GetLogicalAddressOfStartOfPage(page);    // Do not offset for page header; that's done below and in RecoverFromPage
            var endLogicalAddressOfPage = hlogBase.GetLogicalAddressOfStartOfPage(page + 1);

            // Perform recovery if page is part of the re-do portion of log
            if (recoverFromAddress < endLogicalAddressOfPage && recoverFromAddress < untilAddress)
            {
                /*
                 * Handling corner-cases:
                 * ----------------------
                 * When fromAddress is in the middle of the page, then start recovery only from corresponding offset 
                 * in page. Similarly, if untilAddress falls in the middle of the page, perform recovery only until that
                 * offset. Otherwise, scan the entire page [0, PageSize)
                 */

                long pageFromAddressOffset = hlogBase.pageHeaderSize;
                var pageUntilAddressOffset = hlogBase.GetPageSize();
                var startPhysicalAddressOfPage = hlogBase.GetPhysicalAddress(startLogicalAddressOfPage);

                if (recoverFromAddress > startLogicalAddressOfPage && recoverFromAddress < endLogicalAddressOfPage)
                    pageFromAddressOffset = hlogBase.GetOffsetOnPage(recoverFromAddress);
                if (endLogicalAddressOfPage > untilAddress)
                    pageUntilAddressOffset = hlogBase.GetOffsetOnPage(untilAddress);

                _ = RecoverFromPage(recoverFromAddress, pageFromAddressOffset, pageUntilAddressOffset, startLogicalAddressOfPage, startPhysicalAddressOfPage,
                    options, isSnapshotPage: true, ref recoveryStatus.IsolatedKeyReadBuffers, recoveryStatus.objectLogRecoveryDevice, recoveryStatus.objectLogRecoveryReadEnd);
            }

            recoveryStatus.flushStatus[pageIndex] = FlushStatus.Done;
        }

        /// <param name="page">The page number to process</param>
        /// <param name="untilAddress">The last address to process on this page</param>
        /// <param name="options">Recovery options (headAddress determines if page is in-memory)</param>
        /// <param name="snapshotFromAddress">If > 0, records at or above this address will get OnRecoverySnapshotRead.
        /// Records below this address are main-log records that happened to share the boundary page with the snapshot.</param>
        private void ClearBitsOnPage(int page, long untilAddress, in RecoveryOptions options, long headAddress, long snapshotFromAddress = 0)
        {
            var startLogicalAddress = hlogBase.GetLogicalAddressOfStartOfPage(page);
            var endLogicalAddress = hlogBase.GetLogicalAddressOfStartOfPage(page + 1);
            var physicalAddress = hlogBase.GetPhysicalAddress(startLogicalAddress);

            // No need to clear bits for records that will not end up in main memory
            if (headAddress >= endLogicalAddress)
                return;

            var pageSize = hlogBase.GetPageSize();
            var endOffset = (untilAddress < endLogicalAddress) ? hlogBase.GetOffsetOnPage(untilAddress) : pageSize;

            long recordOffset = hlogBase.pageHeaderSize;
            if (snapshotFromAddress > startLogicalAddress && snapshotFromAddress < endLogicalAddress)
                recordOffset = Math.Max(recordOffset, hlogBase.GetOffsetOnPage(snapshotFromAddress));
            while (recordOffset < endOffset)
            {
                var logRecord = new LogRecord(physicalAddress + recordOffset);
                logRecord.InfoRef.ClearBitsForDiskImages();
                if (storeFunctions.CallOnDiskRead)
                {
                    var recordLogicalAddress = startLogicalAddress + recordOffset;

                    // On the snapshot path, skip records below snapshotFromAddress; they are main-log records on the boundary page
                    // that were already processed (with OnDiskRead) in the main-log recovery pass.
                    if (snapshotFromAddress == 0 || recordLogicalAddress >= snapshotFromAddress)
                    {
                        storeFunctions.OnDiskRead(ref logRecord);

                        // OnRecoverySnapshotRead fires only for snapshot-file records.
                        if (snapshotFromAddress > 0)
                            storeFunctions.OnRecoverySnapshotRead(ref logRecord);
                    }
                }

                long recordSize = logRecord.AllocatedSize;
                Debug.Assert(recordSize > 0 && recordSize <= endOffset - recordOffset,
                    $"recordSize {recordSize} must be > 0 and <= remaining page space (possibly limited by untilAddress) {pageSize - endOffset};" +
                    $" recordOffset {recordOffset}, endOffset {endOffset}, pageSize {pageSize}");
                recordOffset += recordSize;
            }
        }

        /// <summary>
        /// Re-do the necessary log records:
        /// <list>
        ///     <item>If the record is in v+1 *and* is in the fuzzy region (which has v and v+1 records) and we are undoing nextVersion records, invalidate it.
        ///         We do this only in the fuzzy region because the earlier records may have a stale InNewVersion status. </item>
        ///     <item>Otherwise, update the tag chain for the record's hash and tag by inserting the record at the tail of the <see cref="HashBucketEntry"/></item>
        /// </list>
        /// </summary>
        /// <param name="recoverFromAddress">The address from which to perform recovery (undo v+1 records and append to tag-chain tail)</param>
        /// <param name="pageFromAddressOffset">The start address offset on the page to recover from (must be &gt;= <see cref="PageHeader.Size"/> if any</param>
        /// <param name="pageUntilAddressOffset">The end address offset on the page to recover from (must be &lt; PageSize)</param>
        /// <param name="pageStartLogicalAddress">The logical address of the start of the page</param>
        /// <param name="pageStartPhysicalAddress">The physical address of the start of the page</param>
        /// <param name="options">Recovery options</param>
        /// <param name="isSnapshotPage">Whether this page came from the Snapshot file. Snapshot fuzzy v+1 records were historically
        /// invalid in that file and must be rejected before any key or object-log access, independently of FoldOver's
        /// <see cref="RecoveryOptions.undoNextVersion"/> option.</param>
        /// <param name="objectLogRecoveryDevice">The object-log device to read overflow keys from during index build: <c>null</c> for the
        /// main object log (FoldOver/hybrid-log pages), or the snapshot object-log device for snapshot pages. Only used when a record has an
        /// overflow key (whose bytes are not yet in the transient objectIdMap during Pass 1).</param>
        /// <param name="objectLogRecoveryReadEnd">For a downlevel checkpoint, the exclusive durable end of <paramref name="objectLogRecoveryDevice"/>;
        /// zero for the main object log, or for a current-format snapshot object log, which is bounded by its own tail.</param>
        /// <returns>True if we touched the page (and thus it needs to be flushed), else false</returns>
        private unsafe bool RecoverFromPage(long recoverFromAddress, long pageFromAddressOffset, long pageUntilAddressOffset,
                                     long pageStartLogicalAddress, long pageStartPhysicalAddress, in RecoveryOptions options,
                                     bool isSnapshotPage, ref CircularDiskReadBuffer isolatedKeyReadBuffers,
                                     IDevice objectLogRecoveryDevice, long objectLogRecoveryReadEnd)
        {
            Debug.Assert(pageFromAddressOffset >= hlogBase.pageHeaderSize, $"fromLogicalAddressInPage {pageFromAddressOffset} must be >= hlogBase.pageHeaderSize {hlogBase.pageHeaderSize} (which may be 0)");
            Debug.Assert(pageUntilAddressOffset <= hlogBase.GetPageSize(), $"pageSize {pageUntilAddressOffset} must be <= PageSize {hlogBase.GetPageSize()}");
            var touched = false;

            var recordOffset = pageFromAddressOffset;
            while (recordOffset < pageUntilAddressOffset)
            {
                var logRecord = new LogRecord(pageStartPhysicalAddress + recordOffset);
                ref var info = ref logRecord.InfoRef;

                if (info.IsNull)
                {
                    recordOffset += RecordInfo.Size;
                    continue;
                }

                if (!info.Invalid)
                {
                    var recordLogicalAddress = pageStartLogicalAddress + recordOffset;

                    // A marked image outside this checkpoint's [L, M) belongs to another checkpoint, which the marker does not identify, and its
                    // components are in that checkpoint's object log. It was superseded while that checkpoint ran, so it is not live here: leave it
                    // out of the index without reading its key or value. Leave it on the device as it is, too: setting Invalid here would reach the
                    // device if this page were written back, by this pass or by a recovery flush of the snapshot boundary page, and the checkpoint
                    // that marked it, if retained, could no longer recover the record. Every reader of a marked image skips it, and the object load
                    // invalidates it in memory.
                    if (!isSnapshotPage && info.HasSnapshotObjectLogReference
                        && (recordLogicalAddress < options.snapshotReferenceStart || recordLogicalAddress >= options.snapshotReferenceEnd))
                    {
                        recordOffset += logRecord.AllocatedSize;
                        continue;
                    }
                    if (isSnapshotPage && recordLogicalAddress >= options.fuzzyRegionStartAddress && info.IsInNewVersion)
                    {
                        // Snapshot flush leaves the live v+1 record intact. Recreate the historical snapshot image semantics before
                        // hashing an overflow key or reading any payload: only the stable RDH allocation is needed to reach the next record.
                        touched = true;
                        info.SetInvalid();
                        recordOffset += logRecord.AllocatedSize;
                        continue;
                    }

                    var keepRecord = recordLogicalAddress < options.fuzzyRegionStartAddress || !info.IsInNewVersion || !options.undoNextVersion;
                    if (!isSnapshotPage && keepRecord && !HybridLogRecoveryInfo.UsesDownlevelObjectLog(options.checkpointVersion))
                        hlogBase.InspectRecoveryObjectLogReference(in logRecord);
                    if (recordLogicalAddress < recoverFromAddress)
                    {
                        recordOffset += logRecord.AllocatedSize;
                        continue;
                    }

                    // During Pass 1 the transient objectIdMap is not yet populated, so an overflow key cannot be resolved via LogRecord.Key
                    // (that would NRE on a null objectIdMap). Read its bytes on demand from the object log to compute the hash; inline keys
                    // hash directly from the record image.
                    var keyHashCode = logRecord.DataHeader.KeyIsInline
                        ? storeFunctions.GetKeyHashCode64(logRecord)
                        : hlogBase.ComputeRecoveryOverflowKeyHash(in logRecord, ref isolatedKeyReadBuffers, objectLogRecoveryDevice, options.checkpointVersion, objectLogRecoveryReadEnd);
                    HashEntryInfo hei = new(keyHashCode);
                    FindOrCreateTag(ref hei, hlogBase.BeginAddress);

                    if (recordLogicalAddress < options.fuzzyRegionStartAddress || !info.IsInNewVersion || !options.undoNextVersion)
                    {
                        // Update the hash table with this record
                        hei.entry.Set(pageStartLogicalAddress + recordOffset, hei.tag);
                        hei.bucket->bucket_entries[hei.slot] = hei.entry.word;
                    }
                    else
                    {
                        // Ignore this record
                        touched = true;
                        info.SetInvalid();
                        if (info.PreviousAddress < recoverFromAddress)
                        {
                            hei.entry.Set(info.PreviousAddress, hei.tag);
                            hei.bucket->bucket_entries[hei.slot] = hei.entry.word;
                        }
                    }
                }
                recordOffset += logRecord.AllocatedSize;
            }

            return touched;
        }

        private void AsyncFlushPageCallbackForRecovery(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            // A flush completion only publishes, wakes and queues; see FlushCompletionScope.
            FlushCompletionScope.Enter();
            try
            {
                if (errorCode != 0)
                {
                    if (ioException is null)
                        logger?.LogError($"{nameof(AsyncFlushPageCallbackForRecovery)} error: {{errorCode}}", errorCode);
                    else
                        logger?.LogError($"{nameof(AsyncFlushPageCallbackForRecovery)} error: {{exception}}", Utility.GetCallbackExceptionDetail(ioException));
                }

                // Set the page status to "flush done"
                var result = (PageAsyncFlushResult<RecoveryStatus>)context;

                if (result.Release() == 0)
                {
                    var pageIndex = hlogBase.GetPageIndexForPage(result.page);
                    if (errorCode != 0)
                        result.context.SignalFlushedError(pageIndex);
                    else
                        result.context.SignalFlushed(pageIndex);

                    // Last: once retired, a failed recovery may dispose the RecoveryStatus.
                    if (result.TryClaimRecoveryIORetirement())
                        result.context.EndIO();
                }
            }
            finally
            {
                FlushCompletionScope.Exit();
            }
        }
    }

    public abstract partial class AllocatorBase<TStoreFunctions, TAllocator> : IDisposable
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// Restore log; called from TsavoriteLog. TODO: This sync version is invoked via BumpCurrentEpoch, which doesn't have async support.
        /// </summary>
        /// <param name="beginAddress"></param>
        /// <param name="headAddress"></param>
        /// <param name="fromAddress"></param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="numPagesToPreload">Number of pages to preload into memory after recovery</param>
        public void RestoreHybridLog(long beginAddress, long headAddress, long fromAddress, long untilAddress, int numPagesToPreload = -1)
        {
            if (RestoreHybridLogInitializePages(beginAddress, headAddress, fromAddress, untilAddress, numPagesToPreload, out var recoveryStatus, out int headPage, out int fromPage))
            {
                for (int page = headPage; page <= fromPage; page++)
                    recoveryStatus.WaitRead(GetPageIndexForPage(page));
            }

            RecoveryReset(untilAddress, headAddress, beginAddress, untilAddress);
        }

        /// <summary>
        /// Restore log; called from TsavoriteLog
        /// </summary>
        /// <param name="beginAddress"></param>
        /// <param name="headAddress"></param>
        /// <param name="fromAddress"></param>
        /// <param name="untilAddress">The last address to scan; this is initially the tailAddress at the time of checkpoint flush, </param>
        /// <param name="numPagesToPreload">Number of pages to preload into memory after recovery</param>
        /// <param name="cancellationToken"></param>
        public async ValueTask RestoreHybridLogAsync(long beginAddress, long headAddress, long fromAddress, long untilAddress, int numPagesToPreload = -1, CancellationToken cancellationToken = default)
        {
            if (RestoreHybridLogInitializePages(beginAddress, headAddress, fromAddress, untilAddress, numPagesToPreload, out var recoveryStatus, out int headPage, out int fromPage))
            {
                for (int page = headPage; page <= fromPage; page++)
                    await recoveryStatus.WaitReadAsync(GetPageIndexForPage(page), cancellationToken).ConfigureAwait(false);
            }

            RecoveryReset(untilAddress, headAddress, beginAddress, untilAddress);
        }

        private bool RestoreHybridLogInitializePages(long beginAddress, long headAddress, long fromAddress, long untilAddress, int numPagesToPreload,
                                                     out RecoveryStatus recoveryStatus, out int headPage, out int fromPage)
        {
            if (numPagesToPreload != -1)
            {
                var head = GetFirstValidLogicalAddressOnPage(GetPage(untilAddress) - numPagesToPreload);
                if (head > headAddress)
                    headAddress = head;
            }
            Debug.Assert(beginAddress <= headAddress);
            Debug.Assert(headAddress <= untilAddress);

            // Special cases: we do not load any records into memory
            if ((beginAddress == untilAddress) || // Empty log
                ((headAddress == untilAddress) && (GetOffsetOnPage(headAddress) == 0))) // Empty in-memory page
            {
                var pageIndex = GetPageIndexForAddress(headAddress);
                if (!IsAllocated(pageIndex))
                    _wrapper.AllocatePage(pageIndex);
            }
            else if (headAddress < fromAddress)
            {
                fromPage = GetPage(fromAddress);
                headPage = GetPage(headAddress);

                var capacity = logSizeTracker is null ? BufferSize : RoundUp(logSizeTracker.TargetSize, PageSize) / PageSize;

                // Set all ReadStatus to done for the page range we will initially read.
                recoveryStatus = new RecoveryStatus(BufferSize);
                for (int i = 0; i < capacity; i++)
                    recoveryStatus.readStatus[i] = ReadStatus.Done;

                // Set all PendingStatus to Pending for all pages we will read.
                var numPages = 0;
                for (var page = headPage; page <= fromPage; page++)
                {
                    var pageIndex = GetPageIndexForPage(page);
                    recoveryStatus.readStatus[pageIndex] = ReadStatus.Pending;
                    numPages++;
                }

                // Passing no objectLogDevice means we'll use the one in the allocator
                AsyncReadPagesForRecovery(headPage, numPages, untilAddress, recoveryStatus, recoveryPhase: RecoveryPhase.None);
                return true;
            }

            // fromAddress <= headAddress, so no pages to read
            recoveryStatus = default;
            headPage = fromPage = 0;
            return false;
        }

        internal void AsyncReadPagesForRecoveryCallback(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            if (errorCode != 0)
            {
                if (ioException is null)
                    logger?.LogError($"{nameof(AsyncReadPagesForRecoveryCallback)} error: {{errorCode}}", errorCode);
                else
                    logger?.LogError($"{nameof(AsyncReadPagesForRecoveryCallback)} error: {{exception}}", Utility.GetCallbackExceptionDetail(ioException));
            }

            // Set the page status to "read done"
            var result = (PageAsyncReadResult<RecoveryStatus>)context;
            result.RestorePreservedPagePrefix();

            var pageIndex = GetPageIndexForPage(result.page);
            if (errorCode != 0)
                result.context.SignalReadError(pageIndex);
            else
                result.context.SignalRead(pageIndex);

            result.DisposeHandle();

            // Last: once retired, a failed recovery may dispose the RecoveryStatus and the device this read used.
            if (result.TryClaimRecoveryIORetirement())
                result.context.EndIO();
        }
    }
}