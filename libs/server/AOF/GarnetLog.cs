// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Provides a unified interface for managing append-only logs in both single-log and sharded-log modes, supporting
    /// operations such as recovery, commit, truncation, and scanning across all sublogs as configured by the server
    /// options.
    /// </summary>
    public sealed class GarnetLog
    {
        readonly GarnetAppendOnlyFile appendOnlyFile;
        readonly GarnetServerOptions serverOptions;
        readonly SingleLog singleLog;
        readonly ShardedLog shardedLog;
        readonly Func<byte[]> cookieGeneratorCallback;
        readonly bool usingSingleLog;
        readonly bool usingSinglePhysicalLog;
        readonly int physicalSublogCount;
        readonly int replayTaskCount;
        readonly AofBackpressure backpressure;

        public static unsafe long GetSequenceNumberFromCookie(byte[] cookie)
        {
            fixed (byte* ptr = cookie)
            {
                return *(long*)ptr;
            }
        }

        /// <summary>
        /// Initializes a new GarnetLog instance with the specified configuration.
        /// </summary>
        /// <param name="appendOnlyFile">Append only file instance.</param>
        /// <param name="serverOptions">Server configuration determining log mode and sharding.</param>
        /// <param name="logSettings">Settings for the underlying log(s).</param>
        /// <param name="logger">Optional logger for recording events.</param>
        public GarnetLog(GarnetAppendOnlyFile appendOnlyFile, GarnetServerOptions serverOptions, TsavoriteLogSettings[] logSettings, ILogger logger = null)
        {
            this.appendOnlyFile = appendOnlyFile;
            this.cookieGeneratorCallback = () =>
            {
                unsafe
                {
                    var cookie = stackalloc byte[8];
                    *(long*)cookie = appendOnlyFile.seqNumGen.GetSequenceNumber();
                    return new Span<byte>(cookie, 8).ToArray();
                }
            };

            this.serverOptions = serverOptions;
            this.usingSingleLog = serverOptions.AofPhysicalSublogCount == 1 && serverOptions.AofReplayTaskCount == 1;
            this.usingSinglePhysicalLog = serverOptions.AofPhysicalSublogCount == 1;

            if (usingSinglePhysicalLog)
                this.singleLog = new SingleLog(logSettings[0], logger);
            else
            {
                this.shardedLog = new ShardedLog(serverOptions.AofPhysicalSublogCount, logSettings, logger: logger);
            }

            physicalSublogCount = serverOptions.AofPhysicalSublogCount;
            replayTaskCount = serverOptions.AofReplayTaskCount;
            // GarnetAppendOnlyFile constructs the gate before this ctor, so it is safe to cache.
            backpressure = appendOnlyFile.backpressure;
            // Give the gate a back-reference so its stall diagnostic can read live tail/safe-tail.
            backpressure?.SetLog(this);
        }

        public TsavoriteLog SingleLog => singleLog.log;
        public long HeaderSize => singleLog != null ? singleLog.HeaderSize : shardedLog.HeaderSize;
        public int Size => singleLog != null ? 1 : shardedLog.Length;
        public int ReplayTaskCount => serverOptions.AofReplayTaskCount;

        /// <summary>
        /// Hash function used for sharded-log
        /// </summary>
        /// <param name="key"></param>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static long HASH(ReadOnlySpan<byte> key)
            => GarnetKeyComparer.StaticGetHashCode64((FixedSpanByteKey)key);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetPhysicalSublogIdx(long hash) => (int)((ulong)hash % (uint)physicalSublogCount);
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetReplayTaskIdx(long hash) => (int)(((ulong)hash / (uint)physicalSublogCount) % (uint)replayTaskCount);
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetVirtualSublogIdx(long hash) => (GetPhysicalSublogIdx(hash) * replayTaskCount) + GetReplayTaskIdx(hash);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetPhysicalSublogIdx(ReadOnlySpan<byte> key) => GetPhysicalSublogIdx(HASH(key));
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetReplayTaskIdx(ReadOnlySpan<byte> key) => GetReplayTaskIdx(HASH(key));
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetVirtualSublogIdx(ReadOnlySpan<byte> key) => GetVirtualSublogIdx(HASH(key));

        public AofAddress BeginAddress
        {
            get
            {
                if (singleLog != null)
                    return singleLog.BeginAddress;
                return shardedLog.BeginAddress;
            }
        }

        public AofAddress TailAddress
        {
            get
            {
                if (singleLog != null)
                    return singleLog.TailAddress;
                return shardedLog.TailAddress;
            }
        }

        public AofAddress CommittedUntilAddress
        {
            get
            {
                if (singleLog != null)
                    return singleLog.CommittedUntilAddress;
                return shardedLog.CommittedUntilAddress;
            }
        }

        public AofAddress CommittedBeginAddress
        {
            get
            {
                if (singleLog != null)
                    return singleLog.CommittedBeginAddress;
                return shardedLog.CommittedBeginAddress;
            }
        }

        public AofAddress FlushedUntilAddress
        {
            get
            {
                if (singleLog != null)
                    return singleLog.FlushedUntilAddress;
                return shardedLog.FlushedUntilAddress;
            }
        }

        public AofAddress MaxMemorySizeBytes
        {
            get
            {
                if (singleLog != null)
                    return singleLog.MaxMemorySizeBytes;
                return shardedLog.MaxMemorySizeBytes;
            }
        }

        public AofAddress MemorySizeBytes
        {
            get
            {
                if (singleLog != null)
                    return singleLog.MemorySizeBytes;
                return shardedLog.MemorySizeBytes;
            }
        }

        /// <summary>
        /// Recover every physical sublog to its latest commit
        /// </summary>
        /// <param name="clearAboveTail">Whether to clear everything each sublog's device holds above its recovered tail, as
        /// <see cref="PrepareToAppend"/> does</param>
        public ValueTask RecoverAsync(bool clearAboveTail)
            => singleLog != null ? singleLog.RecoverAsync(clearAboveTail) : shardedLog.RecoverAsync(clearAboveTail);

        /// <summary>
        /// Clear everything each physical sublog's device holds above its tail (<see cref="TsavoriteLog.PrepareToAppend"/>).
        /// Call after recovery or <see cref="Initialize"/>, before anything is appended. A sublog already cleared since it was
        /// recovered or initialized is left as it is.
        /// </summary>
        public void PrepareToAppend()
        {
            if (singleLog != null)
                singleLog.PrepareToAppend();
            else
                shardedLog.PrepareToAppend();
        }

        public bool RecoverLatestSequenceNumber(out long recoverUntilSequenceNumber)
        {
            recoverUntilSequenceNumber = -1;
            if (serverOptions.AofPhysicalSublogCount == 1)
                return true;
            var sublogCount = shardedLog.sublog.Length;
            for (var physicalSublogIdx = 0; physicalSublogIdx < sublogCount; physicalSublogIdx++)
            {
                var physicalSublog = shardedLog.sublog[physicalSublogIdx];
                var cookie = physicalSublog.RecoveredCookie;
                if (cookie == null)
                    return false;
                var latestSequenceNumber = GetSequenceNumberFromCookie(cookie);
                recoverUntilSequenceNumber = recoverUntilSequenceNumber == -1 ? latestSequenceNumber : Math.Min(recoverUntilSequenceNumber, latestSequenceNumber);
            }
            return true;
        }

        public void Reset()
        {
            if (singleLog != null)
                singleLog.Reset();
            else
                shardedLog.Reset();
        }

        public void Dispose()
        {
            if (singleLog != null)
                singleLog.Dispose();
            else
                shardedLog.Dispose();
        }

        /// <summary>
        /// Get a bitmap having all bits set according to the total number of sublogs being used
        /// </summary>
        /// <returns></returns>
        public ulong AllLogsBitmask() => (ulong)((1L << Size) - 1);

        /// <summary>
        /// Lock sublogs for enqueue operation (bits indicate sublogIdx)
        /// NOTE: Slow; should be used sparingly 
        /// </summary>
        /// <param name="logAccessBitmap"></param>
        public void LockSublogs(ulong logAccessBitmap)
        {
            Debug.Assert(serverOptions != null);
            Debug.Assert(BitOperations.PopCount(logAccessBitmap) <= shardedLog.Length);
            shardedLog.LockSublogs(logAccessBitmap);
        }

        /// <summary>
        /// Unlock sublogs using the provided logAccessBitmap (bits indicate sublogIdx)
        /// </summary>
        /// <param name="logAccessBitmap"></param>
        public void UnlockSublogs(ulong logAccessBitmap)
        {
            Debug.Assert(shardedLog != null);
            Debug.Assert(BitOperations.PopCount(logAccessBitmap) <= shardedLog.Length);
            shardedLog.UnlockSublogs(logAccessBitmap);
        }

        /// <summary>
        /// Get sublog instance indicated by the provided index
        /// </summary>
        /// <param name="sublogIdx"></param>
        /// <returns></returns>
        public TsavoriteLog GetSubLog(int sublogIdx)
        {
            if (singleLog != null)
            {
                Debug.Assert(sublogIdx == 0);
                return singleLog.log;
            }
            else
            {
                Debug.Assert(sublogIdx < shardedLog.Length);
                return shardedLog.sublog[sublogIdx];
            }
        }

        /// <summary>
        /// Gets the tail address for a specific sublog without copying the entire AofAddress struct.
        /// </summary>
        /// <param name="sublogIdx">Index of the physical sublog.</param>
        /// <returns>The tail address of the specified sublog.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetTailAddress(int sublogIdx)
        {
            if (singleLog != null)
            {
                Debug.Assert(sublogIdx == 0);
                return singleLog.log.TailAddress;
            }
            else
            {
                Debug.Assert(sublogIdx < shardedLog.Length);
                return shardedLog.sublog[sublogIdx].TailAddress;
            }
        }

        /// <summary>
        /// Gets the begin address for a specific sublog without copying the entire AofAddress struct.
        /// </summary>
        /// <param name="sublogIdx">Index of the physical sublog.</param>
        /// <returns>The begin address of the specified sublog.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetBeginAddress(int sublogIdx)
        {
            if (singleLog != null)
            {
                Debug.Assert(sublogIdx == 0);
                return singleLog.log.BeginAddress;
            }
            else
            {
                Debug.Assert(sublogIdx < shardedLog.Length);
                return shardedLog.sublog[sublogIdx].BeginAddress;
            }
        }

        /// <summary>
        /// Set log shift tail callbacks
        /// </summary>
        /// <param name="sublogIdx"></param>
        /// <param name="safeTailPageShiftCallback"></param>
        public void SetLogShiftTailCallback(int sublogIdx, Action<long, long> safeTailPageShiftCallback)
        {
            if (singleLog != null)
            {
                singleLog.log.SafeTailPageShiftCallback = safeTailPageShiftCallback;
            }
            else
            {
                shardedLog.sublog[sublogIdx].SafeTailPageShiftCallback = safeTailPageShiftCallback;
            }
        }

        /// <summary>
        /// Scan sublog with the specified parameters
        /// </summary>
        /// <param name="sublogIdx">Sublog index</param>
        /// <param name="beginAddress">Begin address for scan</param>
        /// <param name="endAddress">End address for scan</param>
        /// <param name="recover">Whether to recover named iterator from latest commit</param>
        /// <param name="scanBufferingMode">Use single or double buffering</param>
        /// <param name="scanUncommitted">Whether we scan uncommitted data</param>
        /// <param name="logger">Optional logger</param>
        /// <returns>TsavoriteLogScanIterator instance</returns>
        public TsavoriteLogScanIterator Scan(int sublogIdx, long beginAddress, long endAddress, bool recover = true, DiskScanBufferingMode scanBufferingMode = DiskScanBufferingMode.DoublePageBuffering, bool scanUncommitted = false, ILogger logger = null)
        {
            if (singleLog != null)
            {
                Debug.Assert(sublogIdx == 0);
                return singleLog.log.Scan(beginAddress, endAddress, recover, scanBufferingMode, scanUncommitted, logger);
            }
            else
            {
                Debug.Assert(sublogIdx < shardedLog.Length);
                return shardedLog.sublog[sublogIdx].Scan(beginAddress, endAddress, recover, scanBufferingMode, scanUncommitted, logger);
            }
        }

        /// <summary>
        /// Scan single sublog with the specified parameters
        /// </summary>
        /// <param name="sublogIdx">Sublog index</param>
        /// <param name="beginAddress">Begin address for scan</param>
        /// <param name="endAddress">End address for scan</param>
        /// <param name="recover">Whether to recover named iterator from latest commit</param>
        /// <param name="scanBufferingMode">Use single or double buffering</param>
        /// <param name="scanUncommitted">Whether we scan uncommitted data</param>
        /// <param name="logger">Optional logger</param>
        /// <returns>TsavoriteLogScanSingleIterator instance</returns>
        public TsavoriteLogScanSingleIterator ScanSingle(int sublogIdx, long beginAddress, long endAddress, bool recover = true, DiskScanBufferingMode scanBufferingMode = DiskScanBufferingMode.DoublePageBuffering, bool scanUncommitted = false, ILogger logger = null)
        {
            if (singleLog != null)
            {
                Debug.Assert(sublogIdx == 0);
                return singleLog.log.ScanSingle(beginAddress, endAddress, recover, scanBufferingMode, scanUncommitted, logger);
            }
            else
            {
                Debug.Assert(sublogIdx < shardedLog.Length);
                return shardedLog.sublog[sublogIdx].ScanSingle(beginAddress, endAddress, recover, scanBufferingMode, scanUncommitted, logger);
            }
        }

        /// <summary>
        /// Get log page size bits
        /// TODO: Is this initialized only once? Is it same across sublogs?
        /// </summary>
        /// <returns></returns>
        public int UnsafeGetLogPageSizeBits()
            => GetSubLog(0).UnsafeGetLogPageSizeBits();

        /// <summary>
        /// UnsafeGetReadOnlyAddressAbove
        /// </summary>
        /// <param name="physicalSublogIdx"></param>
        /// <param name="newTailAddress"></param>
        /// <param name="numPagesAbove"></param>
        /// <returns></returns>
        public long UnsafeGetReadOnlyAddressAbove(int physicalSublogIdx, long newTailAddress, int numPagesAbove)
            => GetSubLog(0).UnsafeGetReadOnlyAddressAbove(newTailAddress, numPagesAbove);

        /// <summary>
        /// Shifts the begin address of the specified sublog or single log to the given address.
        /// </summary>
        /// <param name="physicalSublogIdx">Index of the physical sublog to operate on when using a sharded log.</param>
        /// <param name="untilAddress">The address to which the begin address should be shifted.</param>
        /// <param name="snapToPageStart">If true, snaps the begin address to the start of the page containing the specified address.</param>
        /// <param name="truncateLog">If true, truncates the log up to the new begin address.</param>
        public void UnsafeShiftBeginAddress(int physicalSublogIdx, long untilAddress, bool snapToPageStart = false, bool truncateLog = false)
        {
            if (singleLog != null)
                singleLog.log.UnsafeShiftBeginAddress(untilAddress, snapToPageStart: snapToPageStart, truncateLog: truncateLog);
            else
                shardedLog.sublog[physicalSublogIdx].UnsafeShiftBeginAddress(untilAddress, snapToPageStart: snapToPageStart, truncateLog: truncateLog);
        }

        /// <summary>
        /// Truncates the log up to the specified address, either on a single log or a sharded sublog.
        /// </summary>
        /// <param name="physicalSublogIdx">The index of the physical sublog to truncate when using sharded logs.</param>
        /// <param name="untilAddress">The address up to which the log should be truncated.</param>
        public void TruncateUntil(int physicalSublogIdx, long untilAddress)
        {
            if (singleLog != null)
                singleLog.log.TruncateUntil(untilAddress);
            else
                shardedLog.sublog[physicalSublogIdx].TruncateUntil(untilAddress);
        }

        /// <summary>
        /// Safe initialize when FastAofTruncate is enabled
        /// </summary>
        /// <param name="sublogIdx"></param>
        /// <param name="beginAddress"></param>
        /// <param name="committedUntilAddress"></param>
        /// <param name="lastCommitNum"></param>
        public void SafeInitialize(int sublogIdx, long beginAddress, long committedUntilAddress, long lastCommitNum = 0)
        {
            if (singleLog != null)
                singleLog.log.SafeInitialize(beginAddress, committedUntilAddress, lastCommitNum);
            else
                shardedLog.sublog[sublogIdx].SafeInitialize(beginAddress, committedUntilAddress, lastCommitNum);
        }

        /// <summary>
        /// Conditional initialize
        /// </summary>
        /// <param name="recoveredSafeAofAddress"></param>
        public void InitializeIf(ref AofAddress recoveredSafeAofAddress)
        {
            if (singleLog != null)
            {
                if (TailAddress[0] < recoveredSafeAofAddress[0])
                    singleLog.log.Initialize(TailAddress[0], recoveredSafeAofAddress[0]);
            }
            else
            {
                for (var i = 0; i < shardedLog.Length; i++)
                    if (TailAddress[i] < recoveredSafeAofAddress[i])
                        shardedLog.sublog[i].Initialize(TailAddress[i], recoveredSafeAofAddress[i]);
            }
        }

        /// <summary>
        /// Initialize
        /// </summary>
        /// <param name="beginAddress"></param>
        /// <param name="committedUntilAddress"></param>
        /// <param name="lastCommitNum"></param>
        public void Initialize(in AofAddress beginAddress, in AofAddress committedUntilAddress, long lastCommitNum = 0)
        {
            if (singleLog != null)
            {
                Debug.Assert(beginAddress.Length == 1);
                singleLog.log.Initialize(beginAddress[0], committedUntilAddress[0], lastCommitNum);
            }
            else
            {
                Debug.Assert(beginAddress.Length == shardedLog.Length);
                for (var i = 0; i < shardedLog.Length; i++)
                    shardedLog.sublog[i].Initialize(beginAddress[i], committedUntilAddress[i], lastCommitNum);
            }
        }

        /// <summary>
        /// Commit all physical sublogs
        /// </summary>
        /// <param name="spinWait"></param>
        /// <param name="cookie"></param>
        public void Commit(bool spinWait = false, byte[] cookie = null)
        {
            if (singleLog != null)
            {
                singleLog.log.Commit(spinWait, cookie);
            }
            else
            {
                var _cookie = cookieGeneratorCallback();
                for (var i = 0; i < shardedLog.Length; i++)
                    shardedLog.sublog[i].Commit(spinWait, cookie: _cookie);
            }
        }

        /// <summary>
        /// Blocks the calling thread until the log is committed up to the specified address or commit number.
        /// </summary>
        /// <param name="untilAddress">The address up to which to wait for the commit. Defaults to 0.</param>
        /// <param name="commitNum">The commit number up to which to wait. Defaults to -1.</param>
        public void WaitForCommit(long untilAddress = 0, long commitNum = -1)
        {
            if (singleLog != null)
            {
                singleLog.log.WaitForCommit(untilAddress, commitNum);
            }
            else
            {
                for (var i = 0; i < shardedLog.Length; i++)
                    shardedLog.sublog[i].WaitForCommit(untilAddress, commitNum);
            }
        }

        /// <summary>
        /// Commit async all physical sublogs
        /// </summary>
        /// <param name="cookie"></param>
        /// <param name="token"></param>
        /// <returns></returns>
        public async ValueTask CommitAsync(byte[] cookie = null, CancellationToken token = default)
        {
            if (singleLog != null)
            {
                // Optimization for single log case
                await singleLog.log.CommitAsync(cookie: cookie, token).ConfigureAwait(false);
            }
            else
            {
                var _cookie = cookieGeneratorCallback();
                // Create tasks for all sublogs
                var tasks = new Task[shardedLog.Length];
                for (var i = 0; i < shardedLog.Length; i++)
                    tasks[i] = shardedLog.sublog[i].CommitAsync(token: token, cookie: _cookie).AsTask();

                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Wait for commit asycn of all sublogs
        /// </summary>
        /// <param name="untilAddress"></param>
        /// <param name="commitNum"></param>
        /// <param name="token"></param>
        /// <returns></returns>
        public async ValueTask WaitForCommitAsync(long untilAddress = 0, long commitNum = -1, CancellationToken token = default)
        {
            if (singleLog != null)
            {
                // Optimization for single log case
                await singleLog.log.WaitForCommitAsync(untilAddress, commitNum, token).ConfigureAwait(false);
            }
            else
            {
                // Create tasks for all sublogs
                var tasks = new Task[shardedLog.Length];
                for (var i = 0; i < shardedLog.Length; i++)
                    tasks[i] = shardedLog.sublog[i].WaitForCommitAsync(untilAddress, commitNum, token).AsTask();

                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Shift begin address of all physical sublogs
        /// </summary>
        /// <param name="untilAddress"></param>
        /// <param name="snapToPageStart"></param>
        /// <param name="truncateLog"></param>
        public void UnsafeShiftBeginAddress(AofAddress untilAddress, bool snapToPageStart = false, bool truncateLog = false)
        {
            if (singleLog != null)
            {
                singleLog.log.UnsafeShiftBeginAddress(untilAddress[0], snapToPageStart, truncateLog);
            }
            else
            {
                for (var i = 0; i < shardedLog.Length; i++)
                    shardedLog.sublog[i].UnsafeShiftBeginAddress(untilAddress[i], snapToPageStart, truncateLog);
            }
        }

        /// <summary>
        /// Truncate until address for all physical sublogs
        /// </summary>
        /// <param name="untilAddress"></param>
        public void TruncateUntil(AofAddress untilAddress)
        {
            if (singleLog != null)
            {
                singleLog.log.TruncateUntil(untilAddress[0]);
            }
            else
            {
                for (var i = 0; i < shardedLog.Length; i++)
                    shardedLog.sublog[i].TruncateUntil(untilAddress[i]);
            }
        }

        // Fail-safe backpressure self-check for a single-key append: stall on the key's sublog
        // when its lag (tail minus the published min-shipped watermark) exceeds the per-sublog
        // budget. A stale watermark only over-estimates the lag, so this never permits a wrap.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void BackpressureWaitKey(ReadOnlySpan<byte> key)
        {
            if (backpressure == null)
                return;
            var sublogIdx = GetPhysicalSublogIdx(key);
            backpressure.Wait(sublogIdx, GetTailAddress(sublogIdx));
        }

        // As BackpressureWaitKey, but for a caller that has already hashed the key (the object-store
        // chunked path computes the key hash up front for the chunk header, so reuse it here).
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void BackpressureWaitKeyHash(long keyHash)
        {
            if (backpressure == null)
                return;
            var sublogIdx = GetPhysicalSublogIdx(keyHash);
            backpressure.Wait(sublogIdx, GetTailAddress(sublogIdx));
        }

        // Fail-safe backpressure self-check for a multi-sublog append (transaction / stored proc /
        // database commit / broadcast marker): stall on every participating sublog before acquiring
        // sublog locks.
        void BackpressureWaitVector(ulong physicalSublogAccessVector)
        {
            if (backpressure == null)
                return;
            var vector = physicalSublogAccessVector;
            while (vector > 0)
            {
                var sublogIdx = vector.GetNextOffset();
                backpressure.Wait(sublogIdx, GetTailAddress(sublogIdx));
            }
        }

        /// <summary>
        /// Enqueue an upsert-style record (key + value + input). If the combined data is "large" (see
        /// <see cref="TsavoriteLog.MinPartialAllocSize"/>) it is written as chunk records; otherwise it uses the single-record fast path.
        /// </summary>
        internal void Enqueue<TInput, TEpochAccessor>(AofEntryType opType, long version, int sessionId, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, ref TInput input, TEpochAccessor epochAccessor, out long logicalAddress)
            where TInput : IStoreInput
            where TEpochAccessor : IEpochAccessor
        {
            BackpressureWaitKey(key);

            if (IsChunkable(key, value, input.SerializedLength))
            {
                EnqueueSpanChunked(opType, version, sessionId, key, value, opType.HasChunkValue(), ref input, opType.HasChunkInput(), epochAccessor, out logicalAddress);
                return;
            }

            // Single physical log (covers both single-log and single-physical-log + multi-replay)
            // Uses BasicHeader — log addresses provide ordering for multi-replay consistency
            if (usingSinglePhysicalLog)
            {
                var header = new AofHeader
                {
                    HeaderType = AofHeaderType.BasicHeader,
                    opType = opType,
                    storeVersion = version,
                    sessionID = sessionId
                };

                singleLog.log.Enqueue(
                    header,
                    key,
                    value,
                    ref input,
                    epochAccessor,
                    out logicalAddress);
            }
            // Multi physical sublogs and multi-replay support
            else
            {
                var shardedHeader = new AofShardedHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.ShardedHeader,
                        opType = opType,
                        storeVersion = version,
                        sessionID = sessionId
                    },
                    sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber()
                };

                var physicalSublogIdx = GetPhysicalSublogIdx(key);
                shardedLog.sublog[physicalSublogIdx].Enqueue(
                    shardedHeader,
                    key,
                    value,
                    ref input,
                    epochAccessor,
                    out logicalAddress);

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        // Chunk when the combined currentComponent data would exceed the minimum partial-allocation size. Chunking applies to ALL op
        // shapes so that a large key (or key+value/input) is split across page-sized chunk records; the exact components written
        // are determined by the op type (HasChunkValue/HasChunkInput), matching the layout the replay parsers expect.
        static bool IsChunkable(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, int inputSerializedLength)
            => (long)key.TotalSize() + value.TotalSize() + inputSerializedLength > TsavoriteLog.MinPartialAllocSize;

        // Write a large record as chunk records. writeValue/writeInput select the components (key is always written). The full
        // currentComponent lengths are stamped into the chunk header up front so the reader can pre-allocate one buffer per currentComponent.
        void EnqueueSpanChunked<TInput>(AofEntryType opType, long version, int sessionId, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, bool writeValue, ref TInput input, bool writeInput, IEpochAccessor epochAccessor, out long logicalAddress)
            where TInput : IStoreInput
        {
            var chunkHeader = new AofChunkHeader
            {
                overflowKeyLength = (uint)key.Length,
                overflowValueLength = writeValue ? (uint)value.Length : 0,
                inputLength = writeInput ? (uint)input.SerializedLength : 0,
            };

            if (usingSinglePhysicalLog)
            {
                // Stamp the key hash so parallel replay can route all of this record's chunks to the same task (they cannot
                // expose the key directly since it is spread across the chunk data).
                chunkHeader.keyHash = HASH(key);
                var header = new AofBasicChunkHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.BasicChunkHeader,
                        opType = opType,
                        storeVersion = version,
                        sessionID = sessionId
                    },
                    chunkHeader = chunkHeader
                };
                singleLog.log.EnqueueChunkedSpan(header, AofBasicChunkHeader.ObjectIdOffset, (FixedSpanByteKey)key, value, writeValue, ref input, writeInput, epochAccessor, out logicalAddress);
            }
            else
            {
                chunkHeader.keyHash = HASH(key);
                var physicalSublogIdx = GetPhysicalSublogIdx(chunkHeader.keyHash);
                var header = new AofShardedChunkHeader
                {
                    shardedHeader = new AofShardedHeader
                    {
                        basicHeader = new AofHeader
                        {
                            HeaderType = AofHeaderType.ShardedChunkHeader,
                            opType = opType,
                            storeVersion = version,
                            sessionID = sessionId
                        },
                        sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber()
                    },
                    chunkHeader = chunkHeader
                };
                shardedLog.sublog[physicalSublogIdx].EnqueueChunkedSpan(header, AofShardedChunkHeader.ObjectIdOffset, (FixedSpanByteKey)key, value, writeValue, ref input, writeInput, epochAccessor, out logicalAddress);

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        internal void Enqueue<TInput, TEpochAccessor>(AofEntryType opType, long version, int sessionId, ReadOnlySpan<byte> key, ref TInput input, TEpochAccessor epochAccessor, out long logicalAddress)
            where TInput : IStoreInput
            where TEpochAccessor : IEpochAccessor
        {
            BackpressureWaitKey(key);

            // RMW shape (key + input, no value). Chunk when large so a big key/input is split across page-sized records.
            if (IsChunkable(key, default, input.SerializedLength))
            {
                EnqueueSpanChunked(opType, version, sessionId, key, default, opType.HasChunkValue(), ref input, opType.HasChunkInput(), epochAccessor, out logicalAddress);
                return;
            }

            // Single physical log (covers both single-log and single-physical-log + multi-replay)
            if (usingSinglePhysicalLog)
            {
                var header = new AofHeader
                {
                    HeaderType = AofHeaderType.BasicHeader,
                    opType = opType,
                    storeVersion = version,
                    sessionID = sessionId
                };

                singleLog.log.Enqueue(
                    header,
                    key,
                    ref input,
                    epochAccessor,
                    out logicalAddress);
            }
            // Multi physical sublogs and multi-replay support
            else
            {
                var shardedHeader = new AofShardedHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.ShardedHeader,
                        opType = opType,
                        storeVersion = version,
                        sessionID = sessionId
                    },
                    sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber()
                };

                var physicalSublogIdx = GetPhysicalSublogIdx(key);
                shardedLog.sublog[physicalSublogIdx].Enqueue(
                    shardedHeader,
                    key,
                    ref input,
                    epochAccessor,
                    out logicalAddress);

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        internal void Enqueue<TEpochAccessor>(AofEntryType opType, long version, int sessionId, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, TEpochAccessor epochAccessor, out long logicalAddress)
            where TEpochAccessor : IEpochAccessor
        {
            BackpressureWaitKey(key);

            // Delete shape (key only; value is unused on replay). Chunk when the key is large so it is split across page-sized
            // records. This overload has no input; a dummy input is passed and never written (HasChunkInput is false for deletes).
            if (IsChunkable(key, value, 0))
            {
                var dummyInput = default(StringInput);
                EnqueueSpanChunked(opType, version, sessionId, key, value, opType.HasChunkValue(), ref dummyInput, opType.HasChunkInput(), epochAccessor, out logicalAddress);
                return;
            }

            // Single physical log (covers both single-log and single-physical-log + multi-replay)
            if (usingSinglePhysicalLog)
            {
                var header = new AofHeader
                {
                    HeaderType = AofHeaderType.BasicHeader,
                    opType = opType,
                    storeVersion = version,
                    sessionID = sessionId,
                };

                singleLog.log.Enqueue(
                    header,
                    key,
                    value,
                    epochAccessor,
                    out logicalAddress);
            }
            // Multi physical sublogs and multi-replay support
            else
            {
                var shardedHeader = new AofShardedHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.ShardedHeader,
                        opType = opType,
                        storeVersion = version,
                        sessionID = sessionId
                    },
                    sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber()
                };

                var physicalSublogIdx = GetPhysicalSublogIdx(key);
                shardedLog.sublog[physicalSublogIdx].Enqueue(
                    shardedHeader,
                    key,
                    value,
                    epochAccessor,
                    out logicalAddress);

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        /// <summary>
        /// Enqueue an object-store upsert whose (possibly large) value object is streamed into chunk records via the AOF's
        /// chunked serializer. The key is carried into the serializer via a <see cref="ConditionallyHoistedKey"/> (no copy for a
        /// pinned key; hoisted for a non-pinned one).
        /// </summary>
        internal unsafe void EnqueueObjectChunked<TKey, TInput>(AofEntryType opType, long version, int sessionId, TKey key, IHeapObject value,
                ref TInput input, IObjectSerializer<IHeapObject> objectSerializer, IEpochAccessor epochAccessor, out long logicalAddress)
            where TKey : IKey, allows ref struct
            where TInput : IStoreInput
        {
            // Carry the key into the (struct-field-based) chunked serializer via ConditionallyHoistedKey. A pinned key (the common
            // case — object-store upserts pass FixedSpanByteKey) is referenced by pointer with zero allocation; a non-pinned key
            // (e.g. an overflow key from a migration/replication SET(in DiskLogRecord), whose IsPinned is false) is safely hoisted
            // into the log allocator's buffer pool — a heap key cannot be referenced by raw pointer across the write, so a copy is
            // required there. Disposed after the (synchronous) write.
            var keyHash = HASH(key.KeyBytes);

            // Apply the same per-key replication backpressure wait as the span Enqueue overloads, before selecting/
            // writing the sublog, so a large-object upsert cannot advance its sublog past the shipped watermark.
            BackpressureWaitKeyHash(keyHash);
            // The object value is streamed (its length is not known up front), so overflowValueLength is left 0 and the reader
            // accumulates the value; the key length is known, and object upserts carry no replayed input (inputLength 0).
            var chunkHeader = new AofChunkHeader
            {
                overflowKeyLength = (uint)key.KeyBytes.Length,
                overflowValueLength = 0,
                inputLength = 0,
                keyHash = keyHash,
            };

            // Single physical log (covers both single-log and single-physical-log + multi-replay)
            if (usingSinglePhysicalLog)
            {
                var log = singleLog.log;
                var header = new AofBasicChunkHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.BasicChunkHeader,
                        opType = opType,
                        storeVersion = version,
                        sessionID = sessionId
                    },
                    chunkHeader = chunkHeader
                };
                var chKey = ConditionallyHoistedKey.Create(key, log.BufferPool);
                log.EnqueueChunkedObject(header, AofBasicChunkHeader.ObjectIdOffset, in chKey, ref input, objectSerializer, value, writeInput: opType.HasChunkInput(), epochAccessor, out logicalAddress);
                chKey.Dispose();
            }
            // Multi physical sublogs and multi-replay support
            else
            {
                var physicalSublogIdx = GetPhysicalSublogIdx(keyHash);
                var log = shardedLog.sublog[physicalSublogIdx];
                var header = new AofShardedChunkHeader
                {
                    shardedHeader = new AofShardedHeader
                    {
                        basicHeader = new AofHeader
                        {
                            HeaderType = AofHeaderType.ShardedChunkHeader,
                            opType = opType,
                            storeVersion = version,
                            sessionID = sessionId
                        },
                        sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber()
                    },
                    chunkHeader = chunkHeader
                };
                var chKey = ConditionallyHoistedKey.Create(key, log.BufferPool);
                log.EnqueueChunkedObject(header, AofShardedChunkHeader.ObjectIdOffset, in chKey, ref input, objectSerializer, value, writeInput: opType.HasChunkInput(), epochAccessor, out logicalAddress);
                chKey.Dispose();

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        internal unsafe void EnqueueStoredProc(AofEntryType opType, byte procedureId, long txnVersion, int sessionId, ref CustomProcedureInput procInput, CustomTransactionProcedure proc)
        {
            if (usingSinglePhysicalLog)
                backpressure?.Wait(0, GetTailAddress(0));
            else
                BackpressureWaitVector(proc.physicalSublogAccessVector);

            if (usingSingleLog)
            {
                var header = new AofHeader
                {
                    HeaderType = AofHeaderType.BasicHeader,
                    opType = opType,
                    procedureId = procedureId,
                    storeVersion = txnVersion,
                    sessionID = sessionId,
                };
                singleLog.log.Enqueue(header, ref procInput, out _);
            }
            else if (usingSinglePhysicalLog)
            {
                // Single physical log + multi-replay: use lightweight header without sequence number
                var singleLogTxnHeader = new AofSingleLogTransactionHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.SingleLogTransactionHeader,
                        opType = opType,
                        procedureId = procedureId,
                        storeVersion = txnVersion,
                        sessionID = sessionId,
                    },
                    participantCount = (short)proc.virtualSublogParticipantCount
                };

                proc.replayTaskAccessVector[0].CopyTo(
                    new Span<byte>(singleLogTxnHeader.replayTaskAccessVector, AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes));
                singleLog.log.Enqueue(singleLogTxnHeader, ref procInput, out _);
            }
            else
            {
                var txnHeader = new AofShardedLogTransactionHeader
                {
                    shardedHeader = new AofShardedHeader
                    {
                        basicHeader = new AofHeader
                        {
                            HeaderType = AofHeaderType.ShardedLogTransactionHeader,
                            opType = opType,
                            procedureId = procedureId,
                            storeVersion = txnVersion,
                            sessionID = sessionId,
                        },
                        sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber(),
                    },
                    participantCount = (short)proc.virtualSublogParticipantCount
                };

                try
                {
                    if (serverOptions.AofPhysicalSublogCount > 1)
                        LockSublogs(proc.physicalSublogAccessVector);
                    var _physicalSublogAccessVector = proc.physicalSublogAccessVector;
                    while (_physicalSublogAccessVector > 0)
                    {
                        var physicalSublogIdx = _physicalSublogAccessVector.GetNextOffset();
                        proc.replayTaskAccessVector[physicalSublogIdx].CopyTo(
                            new Span<byte>(txnHeader.replayTaskAccessVector, AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes));
                        shardedLog.sublog[physicalSublogIdx].Enqueue(txnHeader, ref procInput, out _);
                    }
                }
                finally
                {
                    if (serverOptions.AofPhysicalSublogCount > 1)
                        UnlockSublogs(proc.physicalSublogAccessVector);
                }

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        internal unsafe void EnqueueTxn(AofEntryType opType, long txnVersion, int sessionId, ulong physicalSublogAccessVector, BitVector[] virtualSublogAccessVector, int virtualSublogParticipantCount)
        {
            if (usingSinglePhysicalLog)
                backpressure?.Wait(0, GetTailAddress(0));
            else
                BackpressureWaitVector(physicalSublogAccessVector);

            if (usingSingleLog)
            {
                var header = new AofHeader
                {
                    HeaderType = AofHeaderType.BasicHeader,
                    opType = opType,
                    storeVersion = txnVersion,
                    sessionID = sessionId,
                };
                appendOnlyFile.Log.SingleLog.Enqueue(header, out _);
            }
            else if (usingSinglePhysicalLog)
            {
                // Single physical log + multi-replay: use lightweight header without sequence number
                var singleLogTxnHeader = new AofSingleLogTransactionHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.SingleLogTransactionHeader,
                        opType = opType,
                        storeVersion = txnVersion,
                        sessionID = sessionId,
                    },
                    participantCount = (short)virtualSublogParticipantCount
                };

                virtualSublogAccessVector[0].CopyTo(new Span<byte>(singleLogTxnHeader.replayTaskAccessVector, AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes));
                singleLog.log.Enqueue(singleLogTxnHeader, out _);
            }
            else
            {
                var txnHeader = new AofShardedLogTransactionHeader
                {
                    shardedHeader = new AofShardedHeader
                    {
                        basicHeader = new AofHeader
                        {
                            HeaderType = AofHeaderType.ShardedLogTransactionHeader,
                            opType = opType,
                            storeVersion = txnVersion,
                            sessionID = sessionId,
                        },
                        sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber(),
                    },
                    participantCount = (short)virtualSublogParticipantCount
                };

                try
                {
                    if (serverOptions.AofPhysicalSublogCount > 1)
                        LockSublogs(physicalSublogAccessVector);
                    var _physicalSublogAccessVector = physicalSublogAccessVector;
                    while (_physicalSublogAccessVector > 0)
                    {
                        var physicalSublogIdx = _physicalSublogAccessVector.GetNextOffset();
                        virtualSublogAccessVector[physicalSublogIdx].CopyTo(new Span<byte>(txnHeader.replayTaskAccessVector, AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes));
                        shardedLog.sublog[physicalSublogIdx].Enqueue(txnHeader, out _);
                    }
                }
                finally
                {
                    if (serverOptions.AofPhysicalSublogCount > 1)
                        UnlockSublogs(physicalSublogAccessVector);
                }

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        internal void Enqueue<TInput>(AofEntryType opType, long version, int sessionId, ReadOnlySpan<byte> key, ref TInput input, out long logicalAddress)
            where TInput : IStoreInput
        {
            BackpressureWaitKey(key);

            // RMW shape (key + input, no value). Chunk when large so a big key/input is split across page-sized records.
            if (IsChunkable(key, default, input.SerializedLength))
            {
                // No caller store epoch on this path (e.g. replication replay), so nothing to suspend during a flush wait.
                EnqueueSpanChunked(opType, version, sessionId, key, default, opType.HasChunkValue(), ref input, opType.HasChunkInput(), epochAccessor: null, out logicalAddress);
                return;
            }

            // Single physical log (covers both single-log and single-physical-log + multi-replay)
            if (usingSinglePhysicalLog)
            {
                var header = new AofHeader
                {
                    HeaderType = AofHeaderType.BasicHeader,
                    opType = opType,
                    storeVersion = version,
                    sessionID = sessionId,
                };

                singleLog.log.Enqueue(
                    header,
                    key,
                    ref input,
                    out logicalAddress);
            }
            // Multi physical sublogs and multi-replay support
            else
            {
                var shardedHeader = new AofShardedHeader
                {
                    basicHeader = new AofHeader
                    {
                        HeaderType = AofHeaderType.ShardedHeader,
                        opType = opType,
                        storeVersion = version,
                        sessionID = sessionId,
                    },
                    sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber()
                };

                var physicalSublogIdx = GetPhysicalSublogIdx(key);
                shardedLog.sublog[physicalSublogIdx].Enqueue(
                    shardedHeader,
                    key,
                    ref input,
                    out logicalAddress);

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        static bool ShouldApplyBackpressure(AofEntryType opType)
            => opType is not (AofEntryType.MainStoreStreamingCheckpointStartCommit or
                AofEntryType.MainStoreStreamingCheckpointEndCommit or
                AofEntryType.ObjectStoreStreamingCheckpointStartCommit or
                AofEntryType.ObjectStoreStreamingCheckpointEndCommit);

        /// <summary>
        /// Enqueues an entry to all physical sublogs (broadcast). Used for markers that must
        /// be visible to all replay tasks (e.g., database commit, safe-flush, checkpoint).
        /// </summary>
        private unsafe void EnqueueBroadcastEntry(AofHeader basicHeader, ReadOnlySpan<byte> payload = default)
        {
            // Streaming snapshot markers must progress before provisional drivers can start shipping.
            if (ShouldApplyBackpressure(basicHeader.opType))
            {
                if (usingSinglePhysicalLog)
                    backpressure?.Wait(0, GetTailAddress(0));
                else
                    BackpressureWaitVector(AllLogsBitmask());
            }

            if (usingSingleLog)
            {
                if (payload.IsEmpty)
                    singleLog.log.Enqueue(basicHeader, out _);
                else
                    singleLog.log.Enqueue(basicHeader, payload, out _);
            }
            else if (usingSinglePhysicalLog)
            {
                // Single physical log + multi-replay: use lightweight header without sequence number
                basicHeader.HeaderType = AofHeaderType.SingleLogTransactionHeader;
                var singleLogTxnHeader = new AofSingleLogTransactionHeader
                {
                    basicHeader = basicHeader,
                    participantCount = (short)appendOnlyFile.serverOptions.AofVirtualSublogCount
                };
                new Span<byte>(singleLogTxnHeader.replayTaskAccessVector, AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes).Fill(0xFF);

                if (payload.IsEmpty)
                    singleLog.log.Enqueue(singleLogTxnHeader, out _);
                else
                    singleLog.log.Enqueue(singleLogTxnHeader, payload, out _);
            }
            else
            {
                basicHeader.HeaderType = AofHeaderType.ShardedLogTransactionHeader;
                var header = new AofShardedLogTransactionHeader
                {
                    shardedHeader = new AofShardedHeader
                    {
                        basicHeader = basicHeader,
                        sequenceNumber = appendOnlyFile.seqNumGen.GetSequenceNumber()
                    },
                    participantCount = (short)appendOnlyFile.serverOptions.AofVirtualSublogCount
                };
                new Span<byte>(header.replayTaskAccessVector, AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes).Fill(0xFF);

                var physicalSublogAccessVector = AllLogsBitmask();
                try
                {
                    if (serverOptions.AofPhysicalSublogCount > 1)
                        LockSublogs(physicalSublogAccessVector);
                    var _physicalSublogAccessVector = physicalSublogAccessVector;

                    while (_physicalSublogAccessVector > 0)
                    {
                        var physicalSublogIdx = _physicalSublogAccessVector.GetNextOffset();
                        if (payload.IsEmpty)
                            shardedLog.sublog[physicalSublogIdx].Enqueue(header, out _);
                        else
                            shardedLog.sublog[physicalSublogIdx].Enqueue(header, payload, out _);
                    }
                }
                finally
                {
                    if (serverOptions.AofPhysicalSublogCount > 1)
                        UnlockSublogs(physicalSublogAccessVector);
                }

                if (serverOptions.AofAutoCommit)
                    Commit();
            }
        }

        internal void EnqueueDatabaseCommit(AofEntryType opType, long version)
        {
            var basicHeader = new AofHeader
            {
                HeaderType = AofHeaderType.BasicHeader,
                opType = opType,
                storeVersion = version,
                sessionID = -1
            };
            EnqueueBroadcastEntry(basicHeader);
        }

        /// <summary>
        /// Enqueue the label this AOF's database carries after a swap. The record describes only the
        /// database whose log it is written into, so no mapping has to be carried and a log that is
        /// replayed on its own still states its own label.
        /// </summary>
        /// <param name="swapEpoch">Swap epoch the label was assigned at</param>
        /// <param name="logicalDatabaseId">Logical database id this database now carries</param>
        internal void EnqueueSwapDb(long swapEpoch, int logicalDatabaseId)
        {
            var basicHeader = new AofHeader
            {
                HeaderType = AofHeaderType.BasicHeader,
                opType = AofEntryType.SwapDb,
                storeVersion = swapEpoch,
                sessionID = -1,
                databaseId = (byte)logicalDatabaseId
            };
            EnqueueBroadcastEntry(basicHeader);
        }

        /// <summary>
        /// Enqueue a flush marker in the format that precedes recorded truncation boundaries. Replay applies such a marker to the
        /// database in its header.
        /// </summary>
        internal void EnqueueSafeFlushAOF(AofEntryType opType, bool unsafeTruncateLog, int dbId)
        {
            var basicHeader = new AofHeader
            {
                aofHeaderVersion = AofHeader.FlushTruncationAddressVersion - 1,
                HeaderType = AofHeaderType.BasicHeader,
                opType = opType,
                storeVersion = 0,
                sessionID = -1,
                UnsafeTruncateLog = unsafeTruncateLog,
                databaseId = (byte)dbId
            };
            EnqueueBroadcastEntry(basicHeader);
        }

        /// <summary>
        /// Record a database-scoped flush with its selected logical AOF truncation boundary.
        /// </summary>
        /// <param name="opType">Flush command represented by the marker.</param>
        /// <param name="unsafeTruncateLog">Physically truncate the store log.</param>
        /// <param name="dbId">Database to clear during replay.</param>
        /// <param name="truncatedUntil">Selected per-sublog truncation boundary.</param>
        internal void EnqueueSafeFlushAOF(AofEntryType opType, bool unsafeTruncateLog, int dbId, in AofAddress truncatedUntil)
        {
            if (opType is not (AofEntryType.FlushDb or AofEntryType.FlushAll))
                ExceptionUtils.ThrowException(new ArgumentOutOfRangeException(nameof(opType)));
            if ((uint)dbId > byte.MaxValue)
                ExceptionUtils.ThrowException(new ArgumentOutOfRangeException(nameof(dbId)));
            if (truncatedUntil.Length != physicalSublogCount)
                ExceptionUtils.ThrowException(new ArgumentException("The flush boundary must contain one address per physical AOF sublog.", nameof(truncatedUntil)));
            for (var i = 0; i < truncatedUntil.Length; i++)
            {
                if (truncatedUntil[i] < 0 || truncatedUntil[i] > GetTailAddress(i))
                    ExceptionUtils.ThrowException(new ArgumentOutOfRangeException(nameof(truncatedUntil), "The flush boundary must be within the AOF."));
            }

            var basicHeader = new AofHeader
            {
                HeaderType = AofHeaderType.BasicHeader,
                opType = opType,
                storeVersion = 0,
                sessionID = -1,
                UnsafeTruncateLog = unsafeTruncateLog,
                databaseId = (byte)dbId
            };
            var boundary = truncatedUntil;
            EnqueueBroadcastEntry(basicHeader, boundary.Span);
        }
    }
}