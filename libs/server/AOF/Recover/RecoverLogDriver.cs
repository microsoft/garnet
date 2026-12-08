// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Initializes a new instance of the RecoverLogDriver class for replaying a segment of an append-only file
    /// for recovery.
    /// </summary>
    /// <param name="aofProcessor">Processor responsible for handling append-only file operations.</param>
    /// <param name="appendOnlyFile">The append-only file to be scanned for recovery.</param>
    /// <param name="serverOptions">Configuration options for the server.</param>
    /// <param name="runtimeConfig">Runtime-adjustable server configuration.</param>
    /// <param name="dbId">Identifier of the database we are recovering.</param>
    /// <param name="physicalSublogIdx">Index of the physical sublog to scan.</param>
    /// <param name="startAddress">Start address in the append-only file for recovery.</param>
    /// <param name="untilAddress">End address in the append-only file for recovery.</param>
    /// <param name="untilSequenceNumber">Replay all records with sequence number to ensure prefix consistent recovery.</param>
    /// <param name="indexGrowth">Grows the hash index between pages, or null if this driver cannot pause all replay.</param>
    /// <param name="logger">Optional logger for diagnostic output.</param>
    internal sealed partial class RecoverLogDriver(
        AofProcessor aofProcessor,
        GarnetAppendOnlyFile appendOnlyFile,
        GarnetServerOptions serverOptions,
        RuntimeServerConfig runtimeConfig,
        int dbId,
        int physicalSublogIdx,
        long startAddress,
        long untilAddress,
        long untilSequenceNumber,
        ReplayIndexGrowth indexGrowth,
        ILogger logger = null) : IBulkLogEntryConsumer, IDisposable
    {
        readonly int physicalSublogIdx = physicalSublogIdx;
        readonly AofProcessor aofProcessor = aofProcessor;
        readonly GarnetServerOptions serverOptions = serverOptions;
        readonly RuntimeServerConfig runtimeConfig = runtimeConfig;
        readonly GarnetAppendOnlyFile appendOnlyFile = appendOnlyFile;
        readonly TsavoriteLogScanSingleIterator replayIterator = appendOnlyFile.Log.ScanSingle(physicalSublogIdx, startAddress, untilAddress, scanUncommitted: true, recover: false, logger: logger);
        readonly TsavoriteLog physicalSublog = appendOnlyFile.Log.GetSubLog(physicalSublogIdx);
        readonly CancellationTokenSource cts = new();
        readonly ILogger logger = logger;
        readonly long startAddress = startAddress;
        readonly long untilAddress = untilAddress;
        readonly long untilSequenceNumber = untilSequenceNumber;
        readonly int dbId = dbId;
        readonly ReplayIndexGrowth indexGrowth = indexGrowth;
        readonly ReplayBatchContext replayBatchContext = new(serverOptions.AofReplayTaskCount);
        Task[] replayTasks = null;

        /// <summary>
        /// Centralized rendezvous barrier coordinating the recover leader (this driver) and its parallel
        /// replay tasks. The leader is a participant, so the participant count is the number of replay
        /// tasks plus one. Null until the parallel tasks are created.
        /// </summary>
        DoubleTurnstileBarrier barrier = null;

        /// <summary>
        /// Set by a replay task when it encounters an entry whose sequence number exceeds
        /// <see cref="untilSequenceNumber"/> (the prefix-consistency boundary). Because sequence numbers are
        /// monotonically increasing, no further entries need to be applied once this is set. The leader
        /// observes it only after every task has finished the current page (via the barrier's completion
        /// rendezvous, which establishes a happens-before), then cancels to stop handing subsequent pages —
        /// avoiding wasted scans and, importantly, avoiding committing log metadata beyond the intended prefix.
        /// </summary>
        volatile bool prefixConsistencyBoundaryReached = false;

        /// <summary>
        /// First exception that stopped a replay task. The task cancels replay to release the leader from the barrier,
        /// so <see cref="RunAsync"/> rethrows it rather than completing as though replay had been stopped on purpose.
        /// </summary>
        ExceptionDispatchInfo replayTaskFailure = null;

        /// <summary>
        /// Gets the total number of records that have been replayed.
        /// </summary>
        public long ReplayedRecordCount { get; private set; } = 0;

        /// <summary>
        /// Gets the address the replay scan reached, which is below the requested address when the scan ended early.
        /// Multi-log replay is prefix-consistent by sequence number, so records beyond the boundary may be skipped
        /// even though the scan has read past them. The scan position can therefore be ahead of the applied records.
        /// </summary>
        public long RecoveredUntilAddress => Math.Min(replayIterator.NextAddress, untilAddress);

        public void Dispose()
        {
            replayIterator?.Dispose();
            cts?.Dispose();
        }

        /// <summary>
        /// Main consume method for recover driver.
        /// </summary>
        /// <param name="record"></param>
        /// <param name="recordLength"></param>
        /// <param name="currentAddress"></param>
        /// <param name="nextAddress"></param>
        /// <param name="isProtected"></param>
        public unsafe void Consume(byte* record, int recordLength, long currentAddress, long nextAddress, bool isProtected)
        {
            if (serverOptions.AofReplayTaskCount == 1)
            {
                // Recover/Replay on this consume thread
                var ptr = record;
                while (ptr < record + recordLength)
                {
                    var entryLength = appendOnlyFile.HeaderSize;
                    var payloadLength = physicalSublog.UnsafeGetLength(ptr);
                    if (payloadLength > 0)
                    {
                        var entryPtr = ptr + entryLength;
                        var logAddressSequenceNumber = currentAddress + (ptr - record);
                        Debug.Assert(logAddressSequenceNumber > 0, "Entry log address must be positive");
                        if (!aofProcessor.SkipReplay(entryPtr, untilSequenceNumber, logAddressSequenceNumber, out var sequenceNumber))
                        {
                            aofProcessor.ProcessAofRecordInternal(physicalSublogIdx, entryPtr, payloadLength, true, out _, logAddressSequenceNumber);
                        }
                        else
                        {
                            // Sequence numbers are monotonically increasing — all subsequent entries will also exceed the threshold
                            logger?.LogTrace("Skipping entry replay {entrySequenceNumber} > {untilSequenceNumber}, stopping", sequenceNumber, untilSequenceNumber);
                            cts.Cancel();
                            break;
                        }
                        entryLength += TsavoriteLog.UnsafeAlign(payloadLength);
                    }
                    else if (payloadLength < 0)
                    {
                        // Committing metadata can release a protected chunk, so the commit must end it
                        GarnetAsserts.Assert(!isProtected || ptr + entryLength + TsavoriteLog.UnsafeAlign(-payloadLength) == record + recordLength, "Commit metadata must end an epoch-protected replay chunk");
                        TsavoriteLogRecoveryInfo info = new();
                        info.Initialize(new ReadOnlySpan<byte>(ptr + entryLength, -payloadLength));
                        physicalSublog.UnsafeCommitMetadataOnly(info, isProtected);
                        entryLength += TsavoriteLog.UnsafeAlign(-payloadLength);
                    }
                    ptr += entryLength;

                    ReplayedRecordCount++;
                    if (ReplayedRecordCount % 100_000 == 0)
                    {
                        logger?.LogTrace("Completed AOF replay of {count} records, until AOF address {nextAofAddress} (DB ID: {id})", ReplayedRecordCount, untilAddress, dbId);
                    }
                }

                // Completed replay
                if (nextAddress == untilAddress)
                    cts.Cancel();
            }
            else
            {
                CreateAndRunIntraPageParallelReplayTasks();

                replayBatchContext.Record = record;
                replayBatchContext.RecordLength = recordLength;
                replayBatchContext.CurrentAddress = currentAddress;
                replayBatchContext.NextAddress = nextAddress;
                replayBatchContext.IsProtected = isProtected;

                // Rendezvous 1 (ready): publish the page context above, then meet every replay task at the
                // barrier so they may scan the page. The leader is a participant, hence the shared barrier.
                barrier.SignalWorkReadyWait(cancellationToken: cts.Token);

                // Rendezvous 2 (completed): wait for every replay task to finish applying its partition of
                // the page. This establishes a happens-before with prefixConsistencyBoundaryReached and
                // guarantees no task is still reading the shared context before it is recycled for the next
                // page.
                barrier.SignalWorkCompletedWait(cancellationToken: cts.Token);

                // Every task has now finished the current page. If any of them reached the
                // prefix-consistency boundary, stop here so we neither scan further pages nor commit
                // log metadata beyond the intended prefix.
                if (prefixConsistencyBoundaryReached)
                {
                    logger?.LogTrace("Reached prefix-consistency boundary (until sequence number {untilSequenceNumber}), stopping parallel replay", untilSequenceNumber);
                    cts.Cancel();
                    return;
                }

                // Every replay task is between pages, so none holds epoch protection or an open transaction.
                indexGrowth?.GrowIfNeeded();

                // After the last batch, cancel to exit BulkConsumeAllAsync.
                if (nextAddress == untilAddress)
                    cts.Cancel();
            }
        }

        private void CreateAndRunIntraPageParallelReplayTasks()
        {
            if (replayTasks != null)
                return;

            // Leader participates in the barrier alongside every replay task, hence + 1.
            barrier = new DoubleTurnstileBarrier(serverOptions.AofReplayTaskCount + 1);
            replayTasks = [.. Enumerable.Range(0, serverOptions.AofReplayTaskCount).Select(i => Task.Run(() => RecoverReplayTaskAsync(i, physicalSublog)))];
        }

        // Stop between chunks once replay is cancelled, so nothing past the sequence limit is applied
        public void Throttle() => cts.Token.ThrowIfCancellationRequested();

        /// <summary>
        /// Record the exception that stopped a replay task, keeping the first, and cancel replay.
        /// </summary>
        /// <param name="ex">Exception that stopped the replay task.</param>
        private Task FailReplayAsync(Exception ex)
        {
            _ = Interlocked.CompareExchange(ref replayTaskFailure, ExceptionDispatchInfo.Capture(ex), null);
            return cts.CancelAsync();
        }

        /// <summary>
        /// Starts a background task to replay and recover data until a specified address or when cancellation is requested.
        /// </summary>
        /// <returns>A Task representing the asynchronous recovery operation.</returns>
        public Task RunAsync()
        {
            return Task.Run(async () =>
            {
                try
                {
                    if (startAddress == untilAddress) return;
                    logger?.LogInformation("Recover sublog [{physicalSublogIdx}] for addres range ({startAddress},{untilAddress})", physicalSublogIdx, startAddress, untilAddress);
                    while (!cts.IsCancellationRequested)
                    {
                        await replayIterator.BulkConsumeAllAsync(
                            this,
                            stopAtCommitRecord: true,
                            throttleMs: runtimeConfig.GetInt(ServerConfigType.REPLICA_SYNC_DELAY),
                            maxChunkSize: 1 << 20,
                            token: cts.Token).ConfigureAwait(false);

                        // Replay completed
                        if (replayIterator.NextAddress == untilAddress)
                            break;
                    }
                }
                catch (OperationCanceledException) when (cts.IsCancellationRequested)
                { }

                Volatile.Read(ref replayTaskFailure)?.Throw();
            });
        }
    }
}