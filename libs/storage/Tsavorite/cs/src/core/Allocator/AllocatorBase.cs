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
#pragma warning disable IDE0065 // Misplaced using directive
    using static LogAddress;

    /// <summary>
    /// Type-free base class for hybrid log memory allocator. Contains utility methods that do not need type args and are not performance-critical
    /// so can be virtual.
    /// </summary>
    public abstract class AllocatorBase
    {
        /// <summary>Maximum number of Snapshot page writes to issue concurrently while coordinating with ReadOnly flushing.
        /// Zero means this allocator does not require Snapshot/ReadOnly page coordination.</summary>
        internal int SnapshotFlushWindowSize = 0;

        /// <summary>Create the object log a Snapshot checkpoint writes its objects to, over <paramref name="snapshotObjectLogDevice"/>; null if this
        /// allocator has no out-of-line data. Only implemented by ObjectAllocator.</summary>
        internal virtual ObjectLog CreateSnapshotObjectLog(IDevice snapshotObjectLogDevice) => null;

        /// <summary>Recreate the main object log positioned at a recovered checkpoint's object-log tail. Only implemented by ObjectAllocator.</summary>
        /// <param name="beginAddress">The checkpoint's object-log begin address</param>
        /// <param name="tailAddress">The checkpoint's object-log tail; zero if it recorded none</param>
        internal virtual void RestoreObjectLog(long beginAddress, long tailAddress) { }

        /// <summary>Open a checkpoint's snapshot object log for recovery to read, selected afterwards by passing <paramref name="snapshotObjectLogDevice"/>.
        /// Only implemented by ObjectAllocator.</summary>
        /// <param name="snapshotObjectLogDevice">The checkpoint's snapshot object-log device</param>
        /// <param name="tailAddress">The snapshot object log's recorded tail; zero if it recorded none</param>
        internal virtual void OpenRecoverySnapshotObjectLog(IDevice snapshotObjectLogDevice, long tailAddress) { }

        /// <summary>Close the snapshot object log <see cref="OpenRecoverySnapshotObjectLog"/> opened. Must precede disposing its device.</summary>
        internal virtual void CloseRecoverySnapshotObjectLog() { }

        /// <summary>The object log a recovery flush copies or writes objects to; null if none. Only implemented by ObjectAllocator.</summary>
        internal virtual ObjectLog RecoveryFlushObjectLog => null;

        /// <summary>The recovery snapshot object log open over <paramref name="snapshotObjectLogDevice"/>, or null.</summary>
        internal virtual ObjectLog GetRecoverySnapshotObjectLog(IDevice snapshotObjectLogDevice) => null;

        /// <summary>The main object log's begin address; zero if this allocator has none.</summary>
        internal virtual long ObjectLogBeginAddress => 0;

        /// <summary>The main object log's durable end, its FlushedUntilAddress; zero if this allocator has none.</summary>
        internal virtual long ObjectLogFlushedUntilAddress => 0;

        /// <summary>Publish captures for a Snapshot checkpoint whose object log is <paramref name="snapshotObjectLog"/>, so its (v+1) CopyUpdates
        /// write superseded (v) values there. Returns null, and publishes nothing, if this allocator has no out-of-line data. Only implemented by
        /// ObjectAllocator.</summary>
        internal virtual SnapshotObjectLogState BeginSnapshotObjectLog(ObjectLog snapshotObjectLog) => null;

        /// <summary>The captures of the Snapshot checkpoint in progress, or null.</summary>
        internal virtual SnapshotObjectLogState ActiveSnapshotObjectLog => null;

        /// <summary>Stop publishing <paramref name="captures"/>, if they are still published.</summary>
        internal virtual void EndSnapshotObjectLog(SnapshotObjectLogState captures) { }

        /// <summary>Begin capturing the (v) object value of <paramref name="sourceRecord"/>, the source of a (v+1) CopyUpdate, for the Snapshot
        /// checkpoint <paramref name="captures"/>. Only implemented by ObjectAllocator.</summary>
        /// <param name="captures">The checkpoint's capture state</param>
        /// <param name="sourceRecord">The source record</param>
        /// <param name="logicalAddress">The source record's address</param>
        /// <param name="capture">Set to the capture; see <see cref="CopyUpdateCapture"/>. If it holds a claim, the caller must end it with
        /// <see cref="CompleteCopyUpdateCapture"/> once PostCopyUpdater returns, or with <see cref="AbortCopyUpdateCapture"/> if it throws.
        /// It holds none if the checkpoint no longer admits captures.</param>
        internal virtual void BeginCopyUpdateCapture(SnapshotObjectLogState captures, ref LogRecord sourceRecord, long logicalAddress, out CopyUpdateCapture capture)
            => capture = default;

        /// <summary>Begin capturing the (v) overflow value of <paramref name="sourceRecord"/>, the source of a (v+1) CopyUpdate whose new record
        /// shares the value's array, for the Snapshot checkpoint <paramref name="captures"/>. Only implemented by ObjectAllocator.</summary>
        /// <param name="captures">The checkpoint's capture state</param>
        /// <param name="sourceRecord">The source record</param>
        /// <param name="logicalAddress">The source record's address</param>
        /// <param name="capture">Set to the capture, as for <see cref="BeginCopyUpdateCapture"/>. It holds a claim only if the checkpoint holds
        /// the source's value; otherwise the caller releases the source as one no checkpoint captured.</param>
        internal virtual void BeginCopyUpdateOverflowCapture(SnapshotObjectLogState captures, ref LogRecord sourceRecord, long logicalAddress, out CopyUpdateCapture capture)
            => capture = default;

        /// <summary>End a capture that holds a claim, once PostCopyUpdater has returned: the new record supersedes the source. Stamp a captured
        /// source with its capture and mark it, detach an overflow source from the array the new record now owns, and release the claim.
        /// Only implemented by ObjectAllocator.</summary>
        /// <param name="sourceRecord">The source record</param>
        /// <param name="capture">The capture, which no longer holds a claim on return</param>
        internal virtual void CompleteCopyUpdateCapture(ref LogRecord sourceRecord, ref CopyUpdateCapture capture) { }

        /// <summary>End a capture that holds a claim, after PostCopyUpdater threw: the source is the key's latest record again. Fail the
        /// checkpoint if it captured the source, and restore the phase the claim found, changing nothing in the source. Only implemented by
        /// ObjectAllocator.</summary>
        /// <param name="capture">The capture, which no longer holds a claim on return</param>
        /// <param name="exception">What PostCopyUpdater threw, which the checkpoint reports as its failure</param>
        internal virtual void AbortCopyUpdateCapture(ref CopyUpdateCapture capture, Exception exception) { }

        /// <summary>Inspect a main-log reference before the recovery append tail is established.</summary>
        internal virtual void InspectRecoveryObjectLogReference(in LogRecord record) { }

        /// <summary>Open read-only main-object-log recovery before its append tail is known.</summary>
        internal virtual void BeginMainObjectLogRecovery(in HybridLogRecoveryInfo info) { }

        /// <summary>Establish the append tail and repair Snapshot references after the main-log recovery walk.</summary>
        internal virtual void CompleteMainObjectLogRecovery(in HybridLogRecoveryInfo info, long residentHeadAddress) { }

        /// <summary>The object-log page size, in bytes; zero if this allocator has no object log.</summary>
        internal virtual long ObjectLogPageSize => 0;

        /// <summary>Begin up-converting a downlevel object log: subsequent recovery flushes append current-format object bytes to the
        /// conversion's destination while reads continue to resolve against the downlevel device.</summary>
        internal virtual void BeginObjectLogUpgrade() { }

        /// <summary>Whether a downlevel object-log up-conversion is in progress.</summary>
        internal virtual bool IsUpgradingObjectLog => false;

        /// <summary>Finish up-converting a downlevel object log, making the conversion's destination the live object log.</summary>
        internal virtual void CompleteObjectLogUpgrade() { }

        /// <summary>Whether a downlevel object-log up-conversion completed, making the upgrade device the live object log.</summary>
        internal virtual bool ObjectLogWasUpgraded => false;

        /// <summary>Calculate the total serialized object size on a loaded page. Only implemented by ObjectAllocator.</summary>
        internal virtual long CalculatePageObjectSizes(int page, long startAddress, long untilAddress, int checkpointVersion) => 0;
        /// <summary>Load objects for records on an already-loaded page for recovery pass 2.</summary>
        /// <param name="page">The page</param>
        /// <param name="fromAddress">The first address to load</param>
        /// <param name="untilAddress">The end of the range to load</param>
        /// <param name="objectLogDevice">Null for the main object log; otherwise the snapshot object-log device being recovered</param>
        /// <param name="checkpointVersion">The checkpoint version, which selects the object-log decode</param>
        /// <param name="legacyReadEnd">For a downlevel snapshot object log, its exclusive durable end</param>
        internal virtual void LoadObjectsForRecoveryPass2(int page, long fromAddress, long untilAddress, IDevice objectLogDevice, int checkpointVersion,
            long legacyReadEnd = 0)
        { }

        /// <summary>Return a recovered snapshot-region page that stays resident to the state a freshly allocated page would have, so a
        /// later flush stamps its object-log position itself. Only implemented by ObjectAllocator.</summary>
        /// <remarks>
        /// Such a page carries the header it was checkpointed with, whose position is in the snapshot object log. Its objects are now
        /// resident and the next flush re-serializes them into the main object log, so the stale stamp must not survive to be read as a
        /// main-log position. Only for pages that were NOT flushed to main during recovery: a flushed page's header already holds the
        /// correct main position, and clearing it would let a later flush stamp a higher one and truncate segments still in use.
        /// </remarks>
        internal virtual void ResetRecoveredResidentPageHeader(int page) { }

        /// <summary>Lowest source address whose <c>(v)</c> image was cached by CopyUpdate since the last post-checkpoint
        /// <c>ClearSerializedObjectData</c> sweep, or <see cref="long.MaxValue"/> when none.</summary>
        /// <remarks>This pair both gates and bounds the sweep: the empty sentinels mean nothing was cached and the walk can be
        /// skipped outright. That works only because the pair is consumed and reset by each sweep. A never-reset high-water could
        /// not gate here: a CopyUpdate source may sit at any address at or above HeadAddress, so cached addresses are not monotonic
        /// in time, and such a high-water would be raised past a later cache at a lower address and strand it.</remarks>
        private protected long serializedObjectCacheMinAddress = long.MaxValue;

        /// <summary>Highest source address whose <c>(v)</c> image was cached since the last sweep, or 0 when none.</summary>
        /// <remarks>Held as an inclusive record start: the sweep's exclusive end becomes this plus one so that the record
        /// beginning here is still walked.</remarks>
        private protected long serializedObjectCacheMaxAddress;

        /// <summary>Record that a CopyUpdate cached the <c>(v)</c> image of the source at <paramref name="logicalAddress"/>, so
        /// the next post-checkpoint sweep runs and covers it.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void NoteSerializedObjectCache(long logicalAddress)
        {
            var min = Volatile.Read(ref serializedObjectCacheMinAddress);
            while (logicalAddress < min)
            {
                var prior = Interlocked.CompareExchange(ref serializedObjectCacheMinAddress, logicalAddress, min);
                if (prior == min)
                    break;
                min = prior;
            }

            _ = MonotonicUpdate(ref serializedObjectCacheMaxAddress, logicalAddress, out _);
        }

        /// <summary>Compute the hash code of a record's overflow key during recovery Pass 1 (index build) by reading the key bytes from
        /// the object log, since the objectIdMap is not yet populated so <see cref="LogRecord.Key"/> cannot resolve it. Only implemented
        /// by the object allocator; other allocators never have overflow keys, so this is never called for them.</summary>
        /// <param name="logRecord">The disk-image record</param>
        /// <param name="legacyReadBuffers">Read buffers reused across a downlevel recovery's key reads; created on demand</param>
        /// <param name="objectLogDevice">Null for the main object log; otherwise the snapshot object-log device being recovered</param>
        /// <param name="checkpointVersion">The checkpoint version, which selects the object-log decode</param>
        /// <param name="legacyReadEnd">For a downlevel snapshot object log, its exclusive durable end</param>
        internal virtual long ComputeRecoveryOverflowKeyHash(in LogRecord logRecord, ref CircularDiskReadBuffer legacyReadBuffers, IDevice objectLogDevice,
            int checkpointVersion, long legacyReadEnd = 0)
            => throw new TsavoriteException("Overflow keys are only supported by the object allocator");
    }

    /// <summary>
    /// Base class for hybrid log memory allocator. Contains utility methods, some of which are not performance-critical so can be virtual.
    /// </summary>
    public abstract unsafe partial class AllocatorBase<TStoreFunctions, TAllocator> : AllocatorBase, IDisposable
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>The epoch we are operating with</summary>
        internal readonly LightEpoch epoch;
        /// <summary>Whether we own (and thus must dispose) <see cref="epoch"/></summary>
        private readonly bool isEpochOwned;

        /// <summary>The store functions for this instance of TsavoriteKV</summary>
        internal readonly TStoreFunctions storeFunctions;

        /// <summary>The fully-derived allocator struct wrapper (so calls on it are inlined rather than virtual) for this log.</summary>
        internal readonly TAllocator _wrapper;

        /// <summary>The <see cref="ObjectIdMap"/> to hold the objects for transient <see cref="LogRecord"/> instances.</summary>
        internal ObjectIdMap transientObjectIdMap;

        /// <summary>Sometimes it's useful to know this explicitly rather than rely on method overrides etc.</summary>
        internal bool IsObjectAllocator => transientObjectIdMap is not null;

        /// <summary>If true, then this allocator has <see cref="PageHeader"/> as the first bytes on a page, so allocating a logical address
        ///     in <see cref="HandlePageOverflow"/> must skip these bytes.</summary>
        internal int pageHeaderSize;

        #region Protected size definitions
        /// <summary>Buffer size</summary>
        internal readonly int BufferSize;

        /// <summary>Log page size</summary>
        internal readonly int LogPageSizeBits;

        /// <summary>Page size</summary>
        internal readonly int PageSize;

        /// <summary>Page size mask</summary>
        internal readonly int PageSizeMask;

        /// <summary>Buffer size mask</summary>
        protected readonly int BufferSizeMask;

        /// <summary>Aligned (to sector size) page size in bytes</summary>
        protected readonly int AlignedPageSizeBytes;

        /// <summary>Segment size in bits</summary>
        protected readonly int LogSegmentSizeBits;

        /// <summary>Segment size</summary>
        protected readonly long SegmentSize;

        /// <summary>Log mutable fraction</summary>
        internal readonly double logMutableFraction;

        /// <summary>Circular buffer definition</summary>
        /// <remarks>The long is actually a byte*, but storing as 'long' makes going through logicalAddress/physicalAddress translation more easily</remarks>
        protected long* pagePointers;

        /// <summary>Array of longs which are actually the byte* of the parallel index in <see cref="pageArrays"/></summary>
        private long[] pagePointersArray;

        /// <summary>Array of pages kept to ensure the pinned pages are not garbage collected.</summary>
        protected readonly byte[][] pageArrays;

        /// <summary>Direct-VM ownership of this allocator's circular-buffer pages, indexed by page index, when
        /// direct-VM log pages are in use; null for the managed backend, which is therefore what
        /// <see cref="useNativeLogPages"/> tests. A page's block is freed deterministically in <c>ReturnPage</c> when
        /// the page is evicted (post-flush, epoch-drained via OnPagesClosed — no MAIN-log IO), which bounds the
        /// footprint; the parallel <see cref="pageArrays"/> entry is null. The outstanding-IO the owner tracks is
        /// snapshot-checkpoint flush, which reads page pointers directly and is NOT gated by
        /// <see cref="FlushedUntilAddress"/>, so a page evicted mid-snapshot is parked rather than unmapped. See
        /// <see cref="DirectVmBlockOwner"/> for the protocol; <see cref="FreeNativeLogPage"/> and
        /// <see cref="BeginNativeSnapshotFlush"/>/<see cref="EndNativeSnapshotFlush"/> are this allocator's uses of
        /// it, and <see cref="RecycleOrFreeNativeBlock"/> is its allocator-specific terminal disposition.</summary>
        readonly DirectVmBlockOwner nativeLog;

        /// <summary>Whether this allocator's circular-buffer pages use the direct-VM backend, captured once at
        /// construction by whether <see cref="nativeLog"/> was created. Read on the (possibly concurrent)
        /// page-alloc/return hot paths instead of the process-global
        /// <see cref="NativeAllocatorInitializer.Enabled"/>. Production sets that global once at startup
        /// (GarnetServer.Initialize) and never changes it, but test fixtures do flip it between runs in a single
        /// process, so capturing keeps this allocator on the backend that was in effect when it was built (and
        /// never dereferences a null owner if the global is flipped afterwards).</summary>
        protected bool useNativeLogPages => nativeLog is not null;

        /// <summary>Bounded pool of evicted direct-VM page blocks kept for reuse by <see cref="AllocatePinnedPageArray"/>,
        /// so the common free-head/alloc-tail churn reuses a still-mapped (THP-backed) block instead of
        /// munmap+mmap+re-fault. A block enters the pool only when no snapshot IO references it (the fast path in
        /// <see cref="FreeNativeLogPage"/>, or on snapshot completion in <see cref="EndNativeSnapshotFlush"/>), so a
        /// reused block is never one a snapshot write is still reading; it was zeroed by ClearPage before being
        /// freed, so no re-zero is needed on reuse. Overflow beyond the cap is munmap'd by the disposer. Null for the
        /// managed backend. This recycling is what distinguishes the log's terminal disposition from the hash
        /// index's, which unmaps a superseded table outright.</summary>
        OverflowPool<DirectVmBlock> nativeFreePagePool;

        /// <summary>Capacity of <see cref="nativeFreePagePool"/>.</summary>
        const int NativeFreePagePoolSize = 4;

        /// <summary>Faults in fresh direct-VM pages before appenders reach them (see <see cref="LogPagePrefaulter"/>). Null for the managed
        /// backend, and where pages are too small for transparent huge pages or the kernel cannot populate memory.</summary>
        readonly LogPagePrefaulter logPagePrefaulter;

        /// <summary>Set (under the owner's gate) when <see cref="Dispose"/> has disposed
        /// <see cref="nativeFreePagePool"/>. A block offered for recycling after this must be munmap'd directly
        /// rather than enqueued into the drained pool, which would silently leak it. See
        /// <see cref="RecycleOrFreeNativeBlock"/>.</summary>
        bool nativeFreePoolDisposed;

        #endregion

        #region Public addresses
        /// <summary>The maximum address of the immutable in-memory log region</summary>
        public long ReadOnlyAddress;

        /// <summary>The lowest fuzzy mutable address. This is set by OnPagesMarkedReadOnly as the address to which we are setting the
        /// <see cref="ReadOnlyAddress"/> prior to actually doing the flushes. If it is less than <see cref="ReadOnlyAddress"/> then it
        /// is the low address of the "fuzzy region" (<see cref="ReadOnlyAddress"/> is the high address of the "fuzzy region").</summary>
        public long SafeReadOnlyAddress;

        /// <summary>
        /// The lowest in-memory address in the log. While we hold the epoch this may be changed by other threads as part of ShiftHeadAddress,
        /// but as long as an address was >= HeadAddress while we held the epoch, it cannot be actually evicted until we release the epoch.
        /// </summary>
        public long HeadAddress;

        /// <summary>
        /// The lowest reliable in-memory address. This is set by OnPagesClosed as the highest address of the range it is starting to close;
        /// thus it leads <see cref="ClosedUntilAddress"/>. As long as we hold the epoch, records above this address will not be evicted.
        /// </summary>
        public long SafeHeadAddress;

        /// <summary>Flushed until address</summary>
        public long FlushedUntilAddress;

        /// <summary>
        /// The highest address that has been closed by <see cref="OnPagesClosed"/>. It will catch up to <see cref="SafeHeadAddress"/>
        /// when a region is closed.
        /// </summary>
        public long ClosedUntilAddress;

        /// <summary>The lowest valid address in the log</summary>
        public long BeginAddress;

        /// <summary>
        /// Address until which we are currently closing. Used to coordinate linear closing of pages.
        /// Only one thread will be closing pages at a time.
        /// </summary>
        long OngoingCloseUntilAddress;

        /// <summary>
        /// True while <see cref="Reset"/> is rebuilding allocator state (page free + per-allocator
        /// <see cref="Initialize"/>). Operations that want to be resilient to a concurrent Reset
        /// can observe this flag (after acquiring epoch protection) and bail out — Reset is a
        /// wholesale wipe, so any pre-Reset work or cached state is no longer meaningful. Scan
        /// iterators do exactly this: they terminate the iteration (return false from
        /// <c>GetNext</c>) when this flag is set.
        ///
        /// IMPORTANT: this flag is opt-in defense. Tsavorite's hot-path RMW / Read / Upsert /
        /// Delete do NOT consult it (cost on the hot path), so they remain unsafe to call
        /// concurrently with Reset and can dereference freed pages mid-Initialize. Callers of
        /// Reset must still quiesce all non-iterator operations on the store (per Reset's
        /// docstring contract). For Garnet, <c>VectorManager.PauseCleanupAsync</c> serializes
        /// the cleanup task — including its post-iterate RMWs — with Reset.
        /// </summary>
        internal volatile bool Initializing;

        /// <inheritdoc/>
        public override string ToString() => BaseToString();

        protected string BaseToString(string fuaDetails = "")
        {
            var tailAddress = UnstableGetTailAddress(out var isUnstable);
            var unstableTailStr = isUnstable ? "(u)" : "";
            return $"TA {AddressString(tailAddress)}{unstableTailStr}, ROA {AddressString(ReadOnlyAddress)}, SafeROA {AddressString(SafeReadOnlyAddress)}, HA {AddressString(HeadAddress)},"
                     + $" SafeHA {AddressString(SafeHeadAddress)}, CUA {AddressString(ClosedUntilAddress)},"
                     + $" FUA {AddressString(FlushedUntilAddress)}{fuaDetails},"
                     + $" BA {AddressString(BeginAddress)}, PgSz {PageSize}, BufSz {BufferSize}, APC {AllocatedPageCount}, MAPC {MaxAllocatedPageCount}";
        }
        #endregion

        #region Protected device info
        /// <summary>Log Device</summary>
        protected readonly IDevice device;

        /// <summary>Sector size</summary>
        protected readonly int sectorSize;

        /// <summary>
        /// The number of times <see cref="Reset"/> has reset the device. A truncation records it when requested, and is skipped if
        /// it has changed by the time the truncation runs: the reset device truncates from segment 0, so the truncation would remove
        /// the new log's segments.
        /// </summary>
        long resetCount;

        /// <summary>Held by a truncation from its check of <see cref="resetCount"/> through the device truncation, and by
        /// <see cref="ResetCore"/> while it resets the device, so the device cannot be reset between the check and the truncation</summary>
        readonly object truncationLock = new();
        #endregion

        #region Private page metadata

        // Array that indicates the status of each buffer page
        internal readonly FullPageStatus[] PageStatusIndicator;
        internal readonly PendingFlushList[] PendingFlush;

        /// <summary>Global address of the current tail (next element to be allocated from the circular buffer) </summary>
        internal PageOffset TailPageOffset;

        /// <summary>Whether log is disposed</summary>
        private volatile bool disposed = false;

        /// <summary>
        /// Whether the allocator has begun disposal. Allocation retry loops test this because disposing
        /// <see cref="flushEvent"/> leaves it permanently signaled, so their waits stop blocking and they would
        /// otherwise spin on a flush or page close that can no longer happen.
        /// </summary>
        internal bool IsDisposed => disposed;

        /// <summary>
        /// Terminate an allocation retry loop waiting on a flush or page close that disposal has made
        /// unreachable. By the time this throws, the buffer pool the allocation would have used is being freed,
        /// so there is no outcome left to wait for.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void ThrowIfDisposed()
        {
            if (disposed)
                ThrowDisposed();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void ThrowDisposed()
            => throw new ObjectDisposedException(GetType().Name,
                "The allocator was disposed while an allocation was waiting for a flush or page close to complete");

        /// <summary>Whether device is a null device</summary>
        internal readonly bool IsNullDevice;

        #endregion

        #region Contained classes and related
        /// <summary>Buffer pool</summary>
        internal SectorAlignedBufferPool bufferPool;

        /// <summary>
        /// Cached delegate for <see cref="AsyncGetFromDiskCallback"/>. The C# compiler does
        /// not cache method-group conversions to delegates for <em>instance</em> methods
        /// (only for static), so without this field every <see cref="AsyncGetFromDisk"/>
        /// call would allocate a fresh ~48 B <see cref="DeviceIOCompletionCallback"/>
        /// delegate. Pre-binding it once in the ctor removes that per-pending-op
        /// allocation from the disk-read hot path.
        /// </summary>
        readonly DeviceIOCompletionCallback asyncGetFromDiskCallbackDelegate;

        /// <summary>Address type for this hlog's records'</summary>
        /// <summary>Read cache eviction callback</summary>
        protected readonly Action<long, long> EvictCallback = null;

        /// <summary>Flush callback</summary>
        protected readonly Action<CommitInfo> FlushCallback = null;

        /// <summary>Whether to preallocate log on initialization</summary>
        private readonly bool PreallocateLog = false;

        /// <summary>Error handling</summary>
        private readonly ErrorList errorList = new();

        /// <summary>Observer for records entering read-only region</summary>
        internal IObserver<ITsavoriteScanIterator> onReadOnlyObserver;

        /// <summary>Observer for records getting evicted from memory (page closed). May be the same object as <see cref="logSizeTracker"/>.</summary>
        internal IObserver<ITsavoriteScanIterator> onEvictionObserver;

        /// <summary>
        /// Whether this allocator is the read cache (as opposed to the main hybrid log).
        /// Set once at construction from <see cref="AllocatorSettings.IsReadCache"/>.
        /// </summary>
        internal readonly bool IsReadCache;

        /// <summary>Log size tracker; called when an operation at the Tsavorite-internal level adds or removes heap memory size 
        /// (e.g. copying to log tail or read cache, which do not call <see cref="ISessionFunctions{TInputOutput, TContext}"/>).
        /// May be the same object as <see cref="onEvictionObserver"/>.</summary>
        internal LogSizeTracker<TStoreFunctions, TAllocator> logSizeTracker;

        /// <summary>While a streaming snapshot's second scan runs, the lowest address it may still push; <see cref="long.MaxValue"/>
        /// otherwise.</summary>
        /// <remarks>The scan pushes the latest version of each key below the tail it sampled, so it pushes a record that an operation
        /// supersedes after the sample, value and all. A record at or above this address is therefore frozen until the scan ends: it is not
        /// elided, a deletion of it is marked rather than run, and the drain leaves those marks, which the end of the hold drains.
        /// <para>The hold is published before the scan samples the tail, with a full fence between the two, and an operation reads it after
        /// the compare-and-swap that inserts its new record. So an operation that does not see the hold inserted its new record below the
        /// sampled tail, where the scan finds it and does not push the superseded record. A drain reads the hold after it claims a mark; see
        /// <see cref="DeferredDisposeHoldAddress"/>.</para></remarks>
        private protected long streamingScanHoldAddress = long.MaxValue;

        /// <summary>Hold releases at or above <paramref name="fromAddress"/> for a streaming snapshot's second scan; see
        /// <see cref="streamingScanHoldAddress"/>. Call before the scan samples the tail.</summary>
        internal void BeginStreamingScanHold(long fromAddress) => _ = Interlocked.Exchange(ref streamingScanHoldAddress, fromAddress);

        /// <summary>End the hold <see cref="BeginStreamingScanHold"/> began, once the scan has ended, and run the deferred disposals that the
        /// drains after flush completions left to it.</summary>
        internal void EndStreamingScanHold()
        {
            var holdAddress = Interlocked.Exchange(ref streamingScanHoldAddress, long.MaxValue);
            if (holdAddress != long.MaxValue)
                _wrapper.DrainDeferredDisposes(holdAddress, FlushedUntilAddress);
        }

        /// <summary>Whether a streaming snapshot's second scan may still push the record at <paramref name="logicalAddress"/>.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool IsHeldForStreamingScan(long logicalAddress) => logicalAddress >= Volatile.Read(ref streamingScanHoldAddress);

        /// <summary>On a NullDevice main log, 0 while a checkpoint is in progress, so the drain leaves every deferred disposal to the
        /// checkpoint's end; <see cref="long.MaxValue"/> otherwise, and always on a real main-log device.</summary>
        /// <remarks>
        /// <para>On a real device, FlushedUntilAddress passing a record means no checkpoint flush still reads it: a Snapshot flush completes a
        /// page before that page's ReadOnly flush can, and reads nothing below its start. A NullDevice main log advances FlushedUntilAddress
        /// without writing anything, and its Snapshot flush reads every resident page, so FlushedUntilAddress says nothing about the
        /// checkpoint. Outside a checkpoint it still means the OnFlush trigger and the read-only observer are done with the record, so the
        /// drain runs a NullDevice's marks then.</para>
        /// <para>The hold begins before the checkpoint publishes PREPARE. A drain that read no hold before that held the epoch, so the
        /// checkpoint cannot advance past PREPARE, mark a record for its own sake, or start its flush, until the drain refreshes or suspends
        /// its epoch. A drain reads the hold again after each claim, in case a delete trigger refreshed its epoch; see
        /// <see cref="DeferredDisposeHoldAddress"/>.</para>
        /// </remarks>
        private protected long checkpointHoldAddress = long.MaxValue;

        /// <summary>On a NullDevice main log, hold deferred disposals for a checkpoint; see <see cref="checkpointHoldAddress"/>. Call before
        /// the checkpoint publishes PREPARE. No-op on a real main-log device.</summary>
        internal void BeginCheckpointHold()
        {
            if (IsNullDevice)
                _ = Interlocked.Exchange(ref checkpointHoldAddress, 0);
        }

        /// <summary>End the hold <see cref="BeginCheckpointHold"/> began, once the checkpoint reads no more records, and run the deferred
        /// disposals it held.</summary>
        internal void EndCheckpointHold()
        {
            if (Interlocked.Exchange(ref checkpointHoldAddress, long.MaxValue) != long.MaxValue)
                _wrapper.DrainDeferredDisposes(0, FlushedUntilAddress);
        }

        /// <summary>The lowest address whose deferred disposal a hold leaves to the hold's end; <see cref="long.MaxValue"/> when nothing
        /// is held.</summary>
        /// <remarks>A drain reads this after it claims a mark, and gives the mark back if the record is held. The streaming hold begins
        /// with no epoch barrier before its scan reads records, but an operation that marks a record the scan may push read the hold
        /// before marking, so a drain that claims that mark sees the hold too.</remarks>
        internal long DeferredDisposeHoldAddress
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get
            {
                var streamingHold = Volatile.Read(ref streamingScanHoldAddress);
                var checkpointHold = Volatile.Read(ref checkpointHoldAddress);
                return streamingHold < checkpointHold ? streamingHold : checkpointHold;
            }
        }

        /// <summary>Keep deferred-disposal drains from running across a reset or reposition of the log's addresses: drop the drains that flush
        /// completions scheduled and that have not started, and wait for one that is running. Only the object allocator drains off the
        /// completion path, on its drain worker.</summary>
        /// <remarks>The caller must not hold the epoch, or the override suspends it while it waits.</remarks>
        internal virtual void QuiesceDeferredDisposeDrains() { }

        /// <summary>Test hook: wait until every deferred-disposal drain that a flush completion scheduled before this call has run.</summary>
        /// <param name="timeout">How long to wait</param>
        /// <returns>False if <paramref name="timeout"/> passed first. True at once for an allocator that drains on no worker.</returns>
        internal virtual bool WaitForDeferredDisposeDrains(TimeSpan timeout) => true;

        /// <summary>The "event" to be waited on for flush completion by the initiator of an operation</summary>
        internal CompletionEvent flushEvent;

        /// <summary>If set, this is a function to call to determine whether the object size tracker reports maximum memory size has been exceeded.</summary>
        public Func<bool> IsSizeBeyondLimit;
        #endregion

        #region Abstract and virtual methods
        /// <summary>Write async to device for snapshot checkpoint</summary>
        /// <typeparam name="TContext"></typeparam>
        /// <param name="startPage"></param>
        /// <param name="flushPage"></param>
        /// <param name="pageSize"></param>
        /// <param name="callback"></param>
        /// <param name="result"></param>
        /// <param name="device"></param>
        /// <param name="fuzzyStartLogicalAddress">Start address of fuzzy region, which contains old and new version records (we use this to selectively flush only old-version records during snapshot checkpoint)</param>
        protected abstract void WriteAsyncToDeviceForSnapshot<TContext>(int startPage, int flushPage, int pageSize, DeviceIOCompletionCallback callback,
            PageAsyncFlushResult<TContext> result, IDevice device, long fuzzyStartLogicalAddress);

        /// <summary>Read page from device (async)</summary>
        protected abstract void ReadAsync<TContext>(ulong alignedSourceAddress, IntPtr destinationPtr, uint aligned_read_length,
            DeviceIOCompletionCallback callback, PageAsyncReadResult<TContext> asyncResult, IDevice device);

        /// <summary>Write page to device (async)</summary>
        protected abstract void WriteAsync<TContext>(int flushPage, DeviceIOCompletionCallback callback, PageAsyncFlushResult<TContext> asyncResult);

        /// <summary>
        /// Reset the hybrid log to empty.
        ///
        /// Concurrent-safety contract:
        ///   * SCAN ITERATORS are safe end-to-end. The two-phase epoch cascade below
        ///     (PR #1765) protects the page-free section, and the <see cref="Initializing"/>
        ///     flag (set across this whole method including the per-allocator
        ///     <see cref="Initialize"/> rewind) lets iterators terminate cleanly during the
        ///     post-Phase-2 non-monotonic Initialize that would otherwise expose freed
        ///     pagePointers.
        ///   * RMW / Read / Upsert / Delete are NOT safe — Tsavorite's hot paths do not
        ///     consult <see cref="Initializing"/>. They can race with Initialize and
        ///     dereference freed pages. Callers MUST quiesce all non-iterator operations
        ///     on the store before invoking Reset (per the original docstring contract).
        ///     For Garnet, <c>VectorManager.PauseCleanupAsync</c> serializes the cleanup
        ///     task — including its post-iterate RMWs — with Reset.
        ///
        /// Phase breakdown (executed by <see cref="ResetCore"/>):
        ///
        ///   Phase 1: publish new ReadOnlyAddress synchronously, then under
        ///            BumpCurrentEpoch — i.e. after writers caching the OLD ReadOnlyAddress
        ///            have drained — publish SafeReadOnlyAddress and FlushedUntilAddress.
        ///            Mirrors OnPagesMarkedReadOnly's invariant that "by the time
        ///            SafeReadOnlyAddress advances, no thread is mutating below it".
        ///
        ///   Drains:  drop the deferred-disposal drains that flush completions scheduled, and
        ///            wait for one that is running (<see cref="QuiesceDeferredDisposeDrains"/>),
        ///            so that none runs across the rewind. A completion that advanced
        ///            FlushedUntilAddress before Phase 1 can still hand its range over after
        ///            this; the drain clamps a range to FlushedUntilAddress, which the rewind
        ///            lowers below it.
        ///
        ///   Phase 2: publish new HeadAddress synchronously (now safe — writers have observed
        ///            the new ReadOnlyAddress, so no writer holds a cached old ReadOnlyAddress
        ///            that would leave HeadAddress > cached ReadOnlyAddress). Then under
        ///            BumpCurrentEpoch — i.e. after readers caching the OLD HeadAddress have
        ///            drained — close pages (advancing SafeHeadAddress and ClosedUntilAddress)
        ///            and free pages. Mirrors OnPagesClosed's invariant.
        ///
        ///   Device:  reset the device, which forgets its open handles and truncated range,
        ///            and skip any truncation requested before this (see <see cref="resetCount"/>).
        ///
        ///   Final:   publish new BeginAddress synchronously. Publishing it last (rather than
        ///            up front) means an iterator with a stale nextAddress sees
        ///            currentAddress &gt; OLD BeginAddress and does not snap forward into the
        ///            just-freed in-memory range — instead the currentAddress &lt; NEW HeadAddress
        ///            check routes it through LoadPageIfNeeded's disk-frame branch (frame is
        ///            iterator-owned, disk segment is intact). The invariant
        ///            BeginAddress &lt;= HeadAddress holds throughout.
        ///
        /// Then per-allocator <see cref="Initialize"/> runs (re-allocates pages 0/1, rewinds
        /// addresses to FirstValidAddress). The whole sequence is wrapped in
        /// <c>Initializing = true / false</c> so iterators that opt in to checking the flag
        /// terminate during the rewind window.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        public void Reset()
        {
            // Gate Initializing-aware operations (e.g., scan iterators) for the entire
            // reset+initialize sequence. Cleared in finally so a throw cannot leave them
            // permanently terminating their next call.
            Initializing = true;
            try
            {
                ResetCore();

                // Per-allocator Initialize re-allocates pages 0/1, resets all addresses to
                // FirstValidAddress, and resets TailPageOffset. This non-monotonically rewinds
                // multiple fields and is unsafe for concurrent operations — that's exactly
                // what the Initializing flag guards iterator-aware callers against.
                Initialize();
            }
            finally
            {
                // Volatile.Write semantics (the field is volatile) ensure all our state
                // mutations are visible BEFORE callers observe Initializing == false.
                Initializing = false;
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void ResetCore()
        {
            var newBeginAddress = GetTailAddress();

            // To use BumpCurrentEpoch we must be epoch-protected; conversely to wait for the
            // queued action to drain we must NOT be holding the prior epoch. We toggle the
            // protection per phase. If the caller arrived already protected, restore at the end.
            var wasProtected = epoch.ThisInstanceProtected();
            if (wasProtected)
                epoch.Suspend();

            // -------- Phase 1: ReadOnly -> wait for writer drain -> SafeReadOnly + FlushedUntil --------
            _ = MonotonicUpdate(ref ReadOnlyAddress, newBeginAddress, out _);

            using (var phase1Done = new ManualResetEventSlim(initialState: false))
            {
                epoch.Resume();
                try
                {
                    epoch.BumpCurrentEpoch(() =>
                    {
                        try
                        {
                            _ = MonotonicUpdate(ref SafeReadOnlyAddress, newBeginAddress, out _);
                            _ = MonotonicUpdate(ref FlushedUntilAddress, newBeginAddress, out _);
                        }
                        finally { phase1Done.Set(); }
                    });
                }
                finally { epoch.Suspend(); }
                phase1Done.Wait();
            }

            // -------- Deferred-disposal drains: none may run across the rewind below --------
            // Drop the drains scheduled so far, and wait for one that is running: Initialize rewinds the addresses a drain reads, with no epoch
            // barrier. The epoch is not held here, which the wait requires. FlushedUntilAddress is now the tail, so a flush that completes from
            // here on advances nothing and schedules nothing. A completion that advanced it before phase 1 can still hand its range over after
            // this returns. Before Initialize, that drain walks only pages at or above HeadAddress, under the epoch, and phase 2 frees pages only
            // once it leaves; after Initialize, its range ends at the rewound FlushedUntilAddress. Only a drain that starts during Initialize
            // itself is unguarded, as every operation but a scan is.
            QuiesceDeferredDisposeDrains();

            // -------- Phase 2: HeadAddress -> wait for reader drain -> OnPagesClosed + FreeAllPages --------
            var headShifted = MonotonicUpdate(ref HeadAddress, newBeginAddress, out _);

            using (var phase2Done = new ManualResetEventSlim(initialState: false))
            {
                epoch.Resume();
                try
                {
                    epoch.BumpCurrentEpoch(() =>
                    {
                        try
                        {
                            if (headShifted)
                                OnPagesClosed(newBeginAddress);

                            // Wait for ClosedUntilAddress to catch up to newBeginAddress before
                            // freeing remaining pages. Two scenarios make this necessary:
                            //   (a) headShifted==true: OnPagesClosed may have returned immediately
                            //       because another thread already owned OnPagesClosedWorker for our
                            //       range — that worker is still freeing pages on the other thread.
                            //   (b) headShifted==false: a concurrent Reset (or other ShiftHeadAddress
                            //       caller) already advanced HeadAddress past newBeginAddress and its
                            //       OnPagesClosedWorker may still be running.
                            // In both cases, calling FreeAllAllocatedPages while the worker is mid-flight
                            // would race with its FreePage calls and corrupt page state.
                            while (ClosedUntilAddress < newBeginAddress)
                                _ = Thread.Yield();

                            FreeAllAllocatedPages();
                        }
                        finally { phase2Done.Set(); }
                    });
                }
                finally { epoch.Suspend(); }
                phase2Done.Wait();
            }

            // -------- Device: forget open handles and the truncated range --------
            // The device then truncates from segment 0, so a truncation requested before this would remove the new log's segments.
            // Advancing resetCount makes such a truncation skip, and taking the lock waits for one already past that check. The
            // lock is taken with the epoch released: a truncation in progress waits for an epoch drain.
            _ = Interlocked.Increment(ref resetCount);
            lock (truncationLock)
                device.Reset();

            // Restore caller's epoch state if they were protected on entry.
            if (wasProtected)
                epoch.Resume();

            // -------- Final: publish BeginAddress (see XML doc on Reset for why this happens last) --------
            _ = MonotonicUpdate(ref BeginAddress, newBeginAddress, out _);

            // Retire the current generation rather than installing a fresh event: Initialize() would overwrite
            // the field without releasing the outgoing semaphore, stranding anyone parked on it, since every
            // later Set() signals the new instance.
            flushEvent.Set();
            Array.Clear(PageStatusIndicator, 0, BufferSize);
            if (PendingFlush != null)
            {
                for (int i = 0; i < BufferSize; i++)
                    PendingFlush[i]?.list?.Clear();
            }
        }

        /// <summary>
        /// Free any pages still allocated after <see cref="OnPagesClosed"/> has run. Subclasses
        /// override to call their per-allocator FreePage. Invoked from inside Reset's
        /// epoch.BumpCurrentEpoch action so it is safe against concurrent iterators.
        /// </summary>
        protected virtual void FreeAllAllocatedPages() { }

        /// <summary>Asynchronously wraps <see cref="TruncateUntilAddressBlocking(long)"/>; fires
        /// <see cref="IRecordTriggers.OnTruncate(long)"/> AFTER the device truncation completes when
        /// <see cref="IStoreFunctions.CallOnTruncate"/> is true.</summary>
        /// <param name="toAddress">The address to truncate the log below</param>
        /// <param name="requestResetCount">The value of <see cref="resetCount"/> when the truncation was requested. If a
        /// <see cref="Reset"/> has happened since, the truncation and OnTruncate are skipped.</param>
        internal void TruncateUntilAddress(long toAddress, long requestResetCount) => _ = Task.Run(() =>
        {
            lock (truncationLock)
            {
                if (requestResetCount != Volatile.Read(ref resetCount))
                    return;
                TruncateUntilAddressBlocking(toAddress);
            }
            if (storeFunctions.CallOnTruncate)
                storeFunctions.OnTruncate(toAddress);
        });

        /// <summary>Synchronously (blocking) wraps <see cref="IDevice.TruncateUntilAddress(long)"/>; overridden when an allocator potentially has to interact with multiple devices</summary>
        protected virtual void TruncateUntilAddressBlocking(long toAddress) => device.TruncateUntilAddress(toAddress);

        internal virtual bool TryComplete() => device.TryComplete();

        /// <summary>Drain only the calling thread's affine device completion context (see <see cref="IDevice.TryCompleteMine"/>).</summary>
        internal virtual bool TryCompleteMine() => device.TryCompleteMine();

        /// <summary>
        /// Mark the allocator disposed, release anyone parked on <see cref="flushEvent"/>, and stop the size-tracker resizer,
        /// waiting for it to exit, BEFORE tearing down the epoch, buffer pool (and, by the owner, the log device) that they use;
        /// otherwise a still-running resizer or a woken allocation waiter can spin on or dereference these cleared resources.
        /// Setting disposed = true first makes the resizer's eviction spin-waits bail out and makes the allocation retry loops
        /// terminate, so this Stop(wait: true) cannot itself hang even if an in-flight eviction target is no longer reachable.
        /// The device is still alive at this point, so any already-issued resizer flush completes and the resizer terminates
        /// promptly.
        /// <para>
        /// <see cref="flushEvent"/> is released here rather than in <see cref="Dispose"/> because releasing it makes parked
        /// waiters runnable, and a waiter's <c>epoch.Resume()</c> drains pending epoch actions -- including the page-close
        /// callbacks that dereference allocator state. Waking them from here means that happens before any state is reclaimed,
        /// including a derived allocator's: <c>ObjectAllocatorImpl.Dispose()</c> clears <c>objectPages</c> before calling
        /// <c>base.Dispose()</c>, and a page-close callback drained against a null <c>objectPages</c> is escalated to FailFast.
        /// </para>
        /// <para>
        /// This narrows that window rather than closing it: a thread may still begin a fresh allocation at any point during
        /// teardown and drain a callback on its way in. Disposing an allocator with operations still in flight is unsafe by
        /// contract and must be prevented by the owner, which is why the resizer -- the one actor this class does own -- is
        /// stopped and waited for here.
        /// </para>
        /// <para>
        /// Idempotent: disposed is already true on a second call, <see cref="CompletionEvent.Dispose"/> no-ops once its
        /// tombstone is installed, and Stop() compare-exchanges runState from Running, so it takes neither the signal path nor
        /// the wait loop once the resizer has stopped. A derived Dispose() that tears down its own resizer-visible state must
        /// call this before doing so, then still call base.Dispose().
        /// </para>
        /// </summary>
        protected void StopSizeTrackerForDispose()
        {
            disposed = true;

            // Before Stop(wait: true): a resizer parked on flushEvent would otherwise keep that wait spinning.
            flushEvent.Dispose();

            logSizeTracker?.Stop(wait: true);
        }

        /// <summary>Dispose allocator</summary>
        public virtual void Dispose()
        {
            // Publishes disposal, releases flushEvent waiters, and drains the resizer, all before anything below is reclaimed.
            StopSizeTrackerForDispose();

            if (isEpochOwned)
                epoch.Dispose();
            bufferPool.Free();

            notifyFlushedUntilAddressTcs?.TrySetCanceled();
            notifyFlushedUntilAddressTcs = null;

            onReadOnlyObserver?.OnCompleted();
            onEvictionObserver?.OnCompleted();

            // Direct-VM log-page blocks that are STILL INSTALLED at Dispose, and any parked by an in-flight snapshot
            // flush that has not completed, are not freed here: a device flush/read may still reference such a page,
            // and the device is disposed by the owner AFTER this allocator. Hand them to the owner's finalization
            // registry, which frees them once the store and device are unreachable. Pages that were already evicted
            // were freed deterministically in ReturnPage (post-flush), so only the live tail pages reach here.
            if (nativeLog is not null)
            {
                // A populate must not run against a block after it is handed off for unmapping.
                logPagePrefaulter?.CancelAll();
                nativeLog.HandOffInstalledBlocks();
                nativeLog.HandOffDeferredBlocks();

                // Pooled blocks are evicted and IO-free (they only enter the pool once no snapshot references them and
                // after the main-log flush), so they can be unmapped now rather than deferred to finalization; the
                // pool's disposer munmaps each. Set nativeFreePoolDisposed and dispose under the owner's gate so a
                // page eviction or snapshot completion racing this teardown (RecycleOrFreeNativeBlock) frees its
                // block directly instead of enqueuing it into the just-drained pool (which would leak the mapping).
                lock (nativeLog.Gate)
                {
                    nativeFreePoolDisposed = true;
                    nativeFreePagePool.Dispose();
                }
            }
        }

        #endregion abstract and virtual methods

        private protected void VerifyCompatibleSectorSize(IDevice device)
        {
            if (sectorSize % device.SectorSize != 0)
                throw new TsavoriteException($"Allocator with sector size {sectorSize} cannot flush to device with sector size {device.SectorSize}");
        }

        /// <summary>
        /// This writes data from a page (or pages) for allocators that support only inline data.
        /// </summary>
        /// <param name="alignedSourceAddress">The source address, aligned to start of allocator page</param>
        /// <param name="alignedDestinationAddress">The destination address, aligned to start of allocator page</param>
        /// <param name="numBytesToWrite">Number of bytes to be written, based on allocator page range</param>
        /// <param name="callback">The callback for the operation</param>
        /// <param name="asyncResult">The callback state information, including information for the flush operation</param>
        /// <param name="device">The device to write to</param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal void WriteInlinePageAsync<TContext>(IntPtr alignedSourceAddress, ulong alignedDestinationAddress, uint numBytesToWrite,
                DeviceIOCompletionCallback callback, PageAsyncFlushResult<TContext> asyncResult, IDevice device)
        {
            if (asyncResult.partial)
            {
                // Write only required bytes within the page
                int aligned_start = (int)(asyncResult.fromAddress - GetLogicalAddressOfStartOfPage(asyncResult.page));
                aligned_start = (aligned_start / sectorSize) * sectorSize;

                int aligned_end = (int)(asyncResult.untilAddress - GetLogicalAddressOfStartOfPage(asyncResult.page));
                aligned_end = (aligned_end + (sectorSize - 1)) & ~(sectorSize - 1);

                numBytesToWrite = (uint)(aligned_end - aligned_start);
                device.WriteAsync(alignedSourceAddress + aligned_start, alignedDestinationAddress + (ulong)aligned_start, numBytesToWrite, callback, asyncResult);
            }
            else
            {
                // Write the whole page
                device.WriteAsync(alignedSourceAddress, alignedDestinationAddress, numBytesToWrite, callback, asyncResult);
            }
        }

        /// <summary>
        /// Writes a ReadOnly flush of part of an inline page, as <see cref="WriteInlinePageAsync"/> does, except that a flush starting mid-sector
        /// writes the durable bytes below its start as they were made durable rather than from the live page; see <see cref="partialSectorImages"/>.
        /// </summary>
        /// <param name="flushPage">The page being flushed</param>
        /// <param name="alignedDestinationAddress">The device address of the start of the page</param>
        /// <param name="callback">The flush's completion callback</param>
        /// <param name="asyncResult">The flush's result</param>
        /// <param name="device">The device to write to</param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private protected void WriteInlinePartialPageForReadOnlyAsync<TContext>(int flushPage, ulong alignedDestinationAddress, DeviceIOCompletionCallback callback,
                PageAsyncFlushResult<TContext> asyncResult, IDevice device)
        {
            Debug.Assert(asyncResult.partial && asyncResult.flushRequestState == FlushRequestState.ReadOnly, "Expected a ReadOnly flush of part of a page");
            var pageStart = GetLogicalAddressOfStartOfPage(asyncResult.page);
            var logPagePointer = (byte*)pagePointers[flushPage % BufferSize];
            var startOffset = (int)(asyncResult.fromAddress - pageStart);
            var endOffset = (int)(asyncResult.untilAddress - pageStart);

            // A flush from the page's first record writes the page header below it from the live page: no record below it is durable.
            if (startOffset <= pageHeaderSize)
                startOffset = 0;

            // Partial flushes of the main log pad to its device's sector size, which can be smaller than the allocator's; see partialSectorImages.
            var deviceSectorSize = (int)device.SectorSize;
            var alignedStartOffset = RoundDown(startOffset, deviceSectorSize);
            var alignedEndOffset = RoundUp(endOffset, deviceSectorSize);

            SectorAlignedMemory firstSector = null;
            if (alignedStartOffset != startOffset)
            {
                if (!TryGetDurableSectorPrefix(flushPage, pageStart + alignedStartOffset, startOffset - alignedStartOffset,
                        alignedDestinationAddress + (ulong)alignedStartOffset, device, callback, asyncResult, out firstSector))
                    return;

                // Complete the first sector with the live bytes from the start of the flush.
                if (firstSector is not null)
                {
                    var prefixLength = startOffset - alignedStartOffset;
                    Buffer.MemoryCopy(logPagePointer + startOffset, firstSector.aligned_pointer + prefixLength, deviceSectorSize - prefixLength, deviceSectorSize - prefixLength);
                }
            }

            RecordPartialSectorImage(flushPage, pageStart, alignedStartOffset, endOffset, logPagePointer, firstSector);

            if (firstSector is null)
            {
                device.WriteAsync((IntPtr)(logPagePointer + alignedStartOffset), alignedDestinationAddress + (ulong)alignedStartOffset,
                    (uint)(alignedEndOffset - alignedStartOffset), callback, asyncResult);
                return;
            }

            // Write the first sector from firstSector and the rest of the span from the live page, as parts of one flush.
            var restOffset = alignedStartOffset + deviceSectorSize;
            var join = new PageFlushJoin(callback, asyncResult);
            try
            {
                SubmitFlushPart(join, device, firstSector.aligned_pointer, alignedDestinationAddress + (ulong)alignedStartOffset, deviceSectorSize);
                if (alignedEndOffset > restOffset)
                    SubmitFlushPart(join, device, logPagePointer + restOffset, alignedDestinationAddress + (ulong)restOffset, alignedEndOffset - restOffset);
            }
            finally
            {
                // The issuer's sentinel; held until every part is submitted, so an early completion cannot finish the join.
                join.Complete(errorCode: 0, ioException: null);
            }
        }

        /// <summary>Submits one device write of a page flush whose parts are joined by <paramref name="join"/>.</summary>
        /// <remarks>A submission that throws completes its part with the error, so the join still runs the page's callback, and rethrows to the issuer.</remarks>
        private protected static void SubmitFlushPart(PageFlushJoin join, IDevice device, byte* source, ulong destinationAddress, int length)
        {
            join.Add();
            try
            {
                device.WriteAsync((IntPtr)source, destinationAddress, (uint)length, PageFlushJoin.PartCallback, join);
            }
            catch (Exception ex)
            {
                join.Complete(uint.MaxValue, ex);
                throw;
            }
        }

        /// <summary>
        /// For each buffer page, indexed by page % <see cref="BufferSize"/>, the durable part of the sector its last ReadOnly flush ended in, which the
        /// next flush of the page starts in and writes again. Null for an allocator whose records do not change once flushed, as in TsavoriteLog. An
        /// element is null if that flush ended on a sector boundary, or no ReadOnly flush of the page has run since the allocator was initialized,
        /// reset, or recovered.
        /// </summary>
        /// <remarks>
        /// Device writes are sector-aligned, so a ReadOnly flush that starts mid-sector writes the bytes below its start again. Those bytes are durable
        /// and may be a completed checkpoint's image, while the records they hold may since have changed in memory: elided, or their optional fields
        /// cleared, after being superseded, or rewritten by recovery's object load. So the flush writes them from here, or reads them back from the
        /// device when it has no image of them, never from the live page.
        /// <para>
        /// One element per page suffices because the flushes of a page are issued in address order, and one that starts mid-page is not issued until
        /// the flush before it has recorded its image. The image is keyed by its address, so one recorded for an earlier use of the buffer page is never
        /// taken for this one.
        /// </para>
        /// <para>
        /// Sectors here are the main log device's: a ReadOnly flush pads to them, although the allocator's sector size can be larger, to match a
        /// checkpoint device's. So a flush's image, its alignment and its read-back all use the device's sector size.
        /// </para>
        /// </remarks>
        private protected PartialSectorImage[] partialSectorImages;

        /// <summary>
        /// The bytes a ReadOnly flush wrote for the durable part of the sector it ended in: [<see cref="SectorStart"/>, <see cref="SectorStart"/> +
        /// <see cref="Bytes"/>.Length).
        /// </summary>
        private protected sealed class PartialSectorImage
        {
            /// <summary>Logical address of the start of the sector.</summary>
            internal readonly long SectorStart;

            /// <summary>The bytes written, from the start of the sector to the end of the flush.</summary>
            internal readonly byte[] Bytes;

            internal PartialSectorImage(long sectorStart, byte[] bytes)
            {
                SectorStart = sectorStart;
                Bytes = bytes;
            }
        }

        /// <summary>Makes this allocator's ReadOnly flushes write the durable bytes below a mid-sector start as they were made durable; see
        /// <see cref="partialSectorImages"/>.</summary>
        private protected void KeepPartialSectorImages() => partialSectorImages = new PartialSectorImage[BufferSize];

        private void ClearPartialSectorImages()
        {
            if (partialSectorImages is not null)
                Array.Clear(partialSectorImages);
        }

        /// <summary>
        /// Gets the bytes that a ReadOnly flush starting mid-sector writes again below its start: the durable part of that sector, from
        /// <see cref="partialSectorImages"/>, or read back from the device when there is no image of it. None if those bytes are all below
        /// BeginAddress: nothing reads them, and they may never have been written, as when the flush of the range below BeginAddress was skipped.
        /// </summary>
        /// <param name="flushPage">The page being flushed</param>
        /// <param name="sectorStartAddress">Logical address of the sector the flush starts in</param>
        /// <param name="prefixLength">Number of bytes from the start of the sector to the start of the flush</param>
        /// <param name="deviceAddress">Device address of the sector</param>
        /// <param name="device">The device the flush writes</param>
        /// <param name="callback">The flush's completion callback, which receives a read-back failure</param>
        /// <param name="asyncResult">The flush's result, which returns <paramref name="firstSector"/> to the pool when the flush completes</param>
        /// <param name="firstSector">A sector buffer starting with the durable bytes; null if the bytes may come from the live page</param>
        /// <returns>False if the read-back failed, in which case the failure has been reported to <paramref name="callback"/></returns>
        private protected bool TryGetDurableSectorPrefix<TContext>(int flushPage, long sectorStartAddress, int prefixLength, ulong deviceAddress, IDevice device,
            DeviceIOCompletionCallback callback, PageAsyncFlushResult<TContext> asyncResult, out SectorAlignedMemory firstSector)
        {
            firstSector = null;
            if (sectorStartAddress + prefixLength <= BeginAddress)
                return true;

            firstSector = bufferPool.Get((int)device.SectorSize);
            asyncResult.freeBuffer1 = firstSector;
            var image = Volatile.Read(ref partialSectorImages[flushPage % BufferSize]);
            if (image is not null && image.SectorStart == sectorStartAddress && image.Bytes.Length == prefixLength)
            {
                image.Bytes.AsSpan().CopyTo(new Span<byte>(firstSector.aligned_pointer, prefixLength));
                return true;
            }

            // No image of this sector, as for the first flush after recovery: read it back once its earlier write has completed. Neither the wait nor
            // the read may hold the epoch. The page stays resident without it, because eviction cannot pass FlushedUntilAddress, which is below it.
            // Both wait for other completions, so a flush completion must never get here.
            FlushCompletionScope.AssertNotInCompletion("A partial-sector flush's read-back");
            var resumeEpoch = epoch.TrySuspend();
            try
            {
                WaitForWritesBelow(sectorStartAddress + prefixLength);
                if (TryReadDevice(device, deviceAddress, (IntPtr)firstSector.aligned_pointer, device.SectorSize, "Partial-sector flush read-back",
                        out var errorCode, out var numBytesRead, out var ioException))
                    return true;
                callback(errorCode, numBytesRead, asyncResult, ioException);
                return false;
            }
            finally
            {
                if (resumeEpoch)
                    epoch.Resume();
            }
        }

        /// <summary>
        /// Keeps what a ReadOnly flush writes for the durable part of the sector it ends in, which the next flush of the page writes again. Call it
        /// before submitting the flush's writes, so the image is in place before the flush can complete.
        /// </summary>
        /// <param name="flushPage">The page being flushed</param>
        /// <param name="pageStart">Logical address of the start of the page</param>
        /// <param name="alignedStartOffset">Page offset of the sector the flush starts in</param>
        /// <param name="endOffset">Page offset where the flush ends</param>
        /// <param name="logPagePointer">The live page</param>
        /// <param name="firstSector">The flush's completed first sector, or null</param>
        private protected void RecordPartialSectorImage(int flushPage, long pageStart, int alignedStartOffset, int endOffset, byte* logPagePointer,
            SectorAlignedMemory firstSector)
        {
            // A ReadOnly flush writes the main log device, whose sector the next flush of the page starts in.
            var endSectorOffset = RoundDown(endOffset, (int)device.SectorSize);
            var length = endOffset - endSectorOffset;
            PartialSectorImage image = null;
            if (length > 0)
            {
                // A flush that ends in the sector it composed writes that sector from firstSector, not the live page.
                var source = firstSector is not null && endSectorOffset == alignedStartOffset ? firstSector.aligned_pointer : logPagePointer + endSectorOffset;
                image = new PartialSectorImage(pageStart + endSectorOffset, new ReadOnlySpan<byte>(source, length).ToArray());
            }
            Volatile.Write(ref partialSectorImages[flushPage % BufferSize], image);
        }

        /// <summary>
        /// Blocks until every flush write below <paramref name="address"/> has completed, so that a write of the sector holding it cannot be
        /// overtaken by an earlier write of the same sector that is still in flight.
        /// </summary>
        /// <remarks>The caller must not hold the epoch, and must not be a flush completion: the wait is for other completions. Returns early if
        /// the allocator is disposed, or if a failed flush below <paramref name="address"/> means FlushedUntilAddress can never reach it.</remarks>
        private protected void WaitForWritesBelow(long address)
        {
            Debug.Assert(!epoch.ThisInstanceProtected(), "WaitForWritesBelow must not hold the epoch");
            FlushCompletionScope.AssertNotInCompletion(nameof(WaitForWritesBelow));
            var spins = 0;
            var localFlushEvent = flushEvent;
            while (FlushedUntilAddress < address)
            {
                if (IsDisposed || HasFlushFailedBelow(address))
                    return;
                if (++spins < Constants.kFlushSpinCount)
                    _ = Thread.Yield();
                else
                    localFlushEvent.Wait();
                localFlushEvent = flushEvent;
            }
        }

        private static void SyncReadCallback(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            var result = (PageAsyncReadResult<Empty>)context;
            result.errorCode = errorCode;
            result.numBytesRead = numBytes;
            result.ioException = ioException;
            _ = result.handle.Signal();
        }

        /// <summary>Reads <paramref name="readLength"/> bytes from <paramref name="readDevice"/> and waits for them.</summary>
        /// <returns>False, with the failure logged, if the read failed or was short; a short read is reported as an <see cref="EndOfStreamException"/>.</returns>
        private protected bool TryReadDevice(IDevice readDevice, ulong sourceAddress, IntPtr destinationAddress, uint readLength, string operation,
            out uint errorCode, out uint numBytesRead, out Exception ioException)
        {
            PageAsyncReadResult<Empty> result = new() { handle = new CountdownEvent(1) };
            try
            {
                readDevice.ReadAsync(sourceAddress, destinationAddress, readLength, SyncReadCallback, result);
                result.handle.Wait();

                errorCode = result.errorCode;
                numBytesRead = result.numBytesRead;
                ioException = result.ioException;

                if (errorCode == 0 && numBytesRead == readLength)
                    return true;

                if (errorCode == 0)
                {
                    errorCode = uint.MaxValue;
                    ioException = new EndOfStreamException($"{operation} read {numBytesRead} of {readLength} bytes at device offset {sourceAddress}");
                }

                if (ioException is null)
                {
                    logger?.LogError("{operation} failed reading {readLength} bytes at device offset {sourceAddress}: error {errorCode}; transferred {numBytesRead} bytes",
                        operation, readLength, sourceAddress, errorCode, numBytesRead);
                }
                else
                {
                    logger?.LogError("{operation} failed reading {readLength} bytes at device offset {sourceAddress}: {exception}; transferred {numBytesRead} bytes",
                        operation, readLength, sourceAddress, Utility.GetCallbackExceptionDetail(ioException), numBytesRead);
                }

                return false;
            }
            finally
            {
                result.DisposeHandle();
            }
        }

        /// <summary>Write <paramref name="writeLength"/> sector-aligned bytes to <paramref name="writeDevice"/> and wait for the write to complete.</summary>
        /// <returns>False if the write failed, with the device's error code and exception.</returns>
        private protected bool TryWriteDevice(IDevice writeDevice, IntPtr sourceAddress, ulong destinationAddress, uint writeLength,
            out uint errorCode, out Exception ioException)
        {
            // The read result and callback record any device completion.
            PageAsyncReadResult<Empty> result = new() { handle = new CountdownEvent(1) };
            try
            {
                writeDevice.WriteAsync(sourceAddress, destinationAddress, writeLength, SyncReadCallback, result);
                result.handle.Wait();
                errorCode = result.errorCode;
                ioException = result.ioException;
                return errorCode == 0;
            }
            finally
            {
                result.DisposeHandle();
            }
        }

        internal readonly ILogger logger;

        /// <summary>Instantiate base allocator implementation</summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private protected AllocatorBase(AllocatorSettings allocatorSettings, TStoreFunctions storeFunctions, Func<object, TAllocator> wrapperCreator,
                ILogger logger = null, ObjectIdMap transientObjectIdMap = null)
        {
            var logSettings = allocatorSettings.LogSettings;
            var evictCallback = allocatorSettings.evictCallback;
            var epoch = allocatorSettings.epoch;
            var flushCallback = allocatorSettings.flushCallback;
            IsReadCache = allocatorSettings.IsReadCache;

            this.storeFunctions = storeFunctions;
            _wrapper = wrapperCreator(this);

            // Pre-bind the instance-method delegate once so the pending-IO hot path does
            // not allocate a fresh DeviceIOCompletionCallback per AsyncGetFromDisk call.
            asyncGetFromDiskCallbackDelegate = AsyncGetFromDiskCallback;

            this.transientObjectIdMap = transientObjectIdMap;

            // Validation
            if (logSettings.PageCount == 0 && logSettings.MemorySize == 0)
                throw new TsavoriteException($"{nameof(logSettings.PageCount)} or {nameof(logSettings.MemorySize)} must be specified");
            if (logSettings.PageSizeBits < LogSettings.kMinPageSizeBits || logSettings.PageSizeBits > LogSettings.kMaxPageSizeBits)
                throw new TsavoriteException($"{nameof(logSettings.PageSizeBits)} must be between {LogSettings.kMinPageSizeBits} and {LogSettings.kMaxPageSizeBits}");
            if (logSettings.PageSizeBits < PageHeader.SizeBits)
                throw new TsavoriteException($"{nameof(logSettings.PageSizeBits)} must be >= PageHeader.SizeBits {PageHeader.SizeBits}");
            if (logSettings.PageCount > MemoryUtils.ArrayMaxLength)
                throw new TsavoriteException($"{nameof(logSettings.PageCount)} must be less than or equal to the maximum array length ({MemoryUtils.ArrayMaxLength})");
            if (logSettings.SegmentSizeBits < LogSettings.kMinMainLogSegmentSizeBits || logSettings.SegmentSizeBits > LogSettings.kMaxSegmentSizeBits)
                throw new TsavoriteException($"{nameof(logSettings.SegmentSizeBits)} must be between {LogSettings.kMinMainLogSegmentSizeBits} and {LogSettings.kMaxSegmentSizeBits}");
            if (logSettings.MemorySize != 0 && (logSettings.MemorySize < 1L << LogSettings.kMinMemorySizeBits || logSettings.MemorySize > 1L << LogSettings.kMaxMemorySizeBits))
                throw new TsavoriteException($"{nameof(logSettings.MemorySize)} must be between {1L << LogSettings.kMinMemorySizeBits} and {1L << LogSettings.kMaxMemorySizeBits}, or may be 0 for ReadOnly TsavoriteLog");
            if ((logSettings.MemorySize != 0) && (logSettings.MemorySize < (1L << logSettings.PageSizeBits) * LogSettings.kMinPageCount))
                throw new TsavoriteException($"{nameof(logSettings.MemorySize)} must be at least {LogSettings.kMinPageCount}x the page size ({1L << logSettings.PageSizeBits})");
            if (logSettings.MutableFraction < 0.0 || logSettings.MutableFraction > 1.0)
                throw new TsavoriteException($"{nameof(logSettings.MutableFraction)} must be >= 0.0 and <= 1.0");
            if (logSettings.ReadCacheSettings is not null)
            {
                var rcs = logSettings.ReadCacheSettings;
                if (rcs.PageCount == 0 && rcs.MemorySize == 0)
                    throw new TsavoriteException($"{nameof(rcs.PageCount)} or {nameof(rcs.MemorySize)} must be specified");
                if (rcs.PageSizeBits < LogSettings.kMinPageSizeBits || rcs.PageSizeBits > LogSettings.kMaxPageSizeBits)
                    throw new TsavoriteException($"{nameof(rcs.PageSizeBits)} must be between {LogSettings.kMinPageSizeBits} and {LogSettings.kMaxPageSizeBits}");
                if (rcs.PageCount > MemoryUtils.ArrayMaxLength)
                    throw new TsavoriteException($"{nameof(rcs.PageCount)} must be less than or equal to the maximum array length ({MemoryUtils.ArrayMaxLength})");
                if (rcs.MemorySize != 0 && (rcs.MemorySize < 1L << LogSettings.kMinMemorySizeBits || rcs.MemorySize > 1L << LogSettings.kMaxMemorySizeBits))
                    throw new TsavoriteException($"{nameof(rcs.MemorySize)} must be between {1L << LogSettings.kMinMemorySizeBits} and {1L << LogSettings.kMaxMemorySizeBits}");
                if ((rcs.MemorySize != 0) && (rcs.MemorySize < (1L << rcs.PageSizeBits) * 2))
                    throw new TsavoriteException($"{nameof(logSettings.MemorySize)} must be at least twice the page size ({1L << rcs.PageSizeBits})");
                if (rcs.SecondChanceFraction < 0.0 || rcs.SecondChanceFraction > 1.0)
                    throw new TsavoriteException($"{rcs.SecondChanceFraction} must be >= 0.0 and <= 1.0");
            }

            if (logSettings.MaxInlineKeySize < LogSettings.MinMaxInlineSize || logSettings.MaxInlineKeySize > LogSettings.MaxInlineKeySizeLimit)
                throw new TsavoriteException($"{nameof(logSettings.MaxInlineKeySize)} must be between {LogSettings.MinMaxInlineSize} and {LogSettings.MaxInlineKeySizeLimit}");
            if (logSettings.MaxInlineValueSize < LogSettings.MinMaxInlineSize || logSettings.MaxInlineValueSize > LogSettings.MaxInlineValueSizeLimit)
                throw new TsavoriteException($"{nameof(logSettings.MaxInlineValueSize)} must be between {LogSettings.MinMaxInlineSize} and {LogSettings.MaxInlineValueSizeLimit}");

            this.logger = logger;
            if (logSettings.LogDevice == null)
                throw new TsavoriteException("LogSettings.LogDevice needs to be specified (e.g., use Devices.CreateLogDevice, AzureStorageDevice, or NullDevice)");

            EvictCallback = evictCallback;

            FlushCallback = flushCallback;
            PreallocateLog = logSettings.PreallocateLog;
            flushEvent.Initialize();

            IsNullDevice = logSettings.LogDevice is NullDevice;

            if (epoch == null)
            {
                this.epoch = new LightEpoch();
                isEpochOwned = true;
            }
            else
                this.epoch = epoch;

            logSettings.LogDevice.Initialize(1L << logSettings.SegmentSizeBits, epoch);
            logSettings.ObjectLogDevice?.Initialize(1L << logSettings.ObjectLogSegmentSizeBits, epoch);

            // The up-converted log replaces the object log, so it must share its segment size for object-log positions to resolve identically.
            logSettings.UpgradeObjectLogDevice?.Initialize(1L << logSettings.ObjectLogSegmentSizeBits, epoch);

            // Page size
            LogPageSizeBits = logSettings.PageSizeBits;
            PageSize = 1 << LogPageSizeBits;
            PageSizeMask = PageSize - 1;

            // Total HLOG size and MaxAllocatedPageCount. There are a couple ways MaxAllocatedPageCount can be set here; once set it
            // will never be exceeded by AllocatedPageCount, even if memory usage falls below logSettings.MemorySize. Memory
            // size tracking will be enforced only if this.logSizeTracker is set; otherwise, we set the MaxAllocatedPageCount here and
            // do not control heap memory usage.
            if (logSettings.MemorySize > 0)
            {
                // If LogSettings.PageCount is specified it becomes MaxAllocatedPageCount; otherwise MaxAllocatedPageCount will be
                // MaxMemorySize divided by page size.
                MaxAllocatedPageCount = logSettings.PageCount > 0 ? logSettings.PageCount : (int)(logSettings.MemorySize / PageSize);
            }
            else
            {
                if (logSettings.PageCount <= 0)
                    throw new TsavoriteException($"Log Memory size or PageCount must be specified");
                MaxAllocatedPageCount = logSettings.PageCount;
            }
            BufferSize = (int)NextPowerOf2(MaxAllocatedPageCount);

            BufferSizeMask = BufferSize - 1;

            logMutableFraction = logSettings.MutableFraction;

            // Segment size
            LogSegmentSizeBits = logSettings.SegmentSizeBits;
            SegmentSize = 1L << LogSegmentSizeBits;
            if (SegmentSize < PageSize)
                throw new TsavoriteException($"Segment ({SegmentSize}) must be at least of page size ({PageSize})");

            PageStatusIndicator = new FullPageStatus[BufferSize];

            if (!IsNullDevice)
            {
                PendingFlush = new PendingFlushList[BufferSize];
                for (int i = 0; i < BufferSize; i++)
                    PendingFlush[i] = new PendingFlushList();
            }
            device = logSettings.LogDevice;
            sectorSize = (int)Math.Max(device.SectorSize, logSettings.ObjectLogDevice?.SectorSize ?? 0u);

            if (PageSize < sectorSize)
                throw new TsavoriteException($"Page size must be at least of device sector size ({sectorSize} bytes). Set PageSizeBits accordingly.");

            // Pages are snapshotted to, and recovered from, the checkpoint devices directly, so they must also be aligned
            // and rounded for those devices. A checkpoint sector larger than a page cannot be served; leave startup working
            // and let a checkpoint fail with the explicit sector-size error instead.
            var checkpointSectorSize = logSettings.CheckpointSectorSize;
            if (checkpointSectorSize > sectorSize)
            {
                if (!Utility.IsPowerOfTwo(checkpointSectorSize))
                    throw new TsavoriteException($"Checkpoint sector size {checkpointSectorSize} must be a power of two");
                if (checkpointSectorSize <= PageSize)
                {
                    sectorSize = checkpointSectorSize;
                    logger?.LogInformation("Using sector size {sectorSize} for log pages and IO to match the checkpoint devices", sectorSize);
                }
                else
                {
                    logger?.LogWarning("Checkpoint devices require sector size {checkpointSectorSize}, which exceeds the page size {pageSize}; checkpoints will fail until the page size is at least the checkpoint sector size",
                        checkpointSectorSize, PageSize);
                }
            }

            AlignedPageSizeBytes = RoundUp(PageSize, sectorSize);

            if (BufferSize > 0)
            {
                pageArrays = new byte[BufferSize][];
                pagePointersArray = GC.AllocateArray<long>(BufferSize, pinned: true);
                pagePointers = (long*)Unsafe.AsPointer(ref pagePointersArray[0]);

                // Capture the backend decision once, up front (see useNativeLogPages), by creating the direct-VM
                // block owner only when direct-VM log pages are in use. Doing this in the constructor (not lazily on
                // the hot path) avoids a racing ??= publishing two owners.
                if (NativeAllocatorInitializer.Enabled)
                {
                    nativeLog = new DirectVmBlockOwner(BufferSize);
                    nativeFreePagePool = new OverflowPool<DirectVmBlock>(NativeFreePagePoolSize, static block => DirectVirtualMemory.Free(block));
                    if (LogPagePrefaulter.IsUseful(AlignedPageSizeBytes))
                        logPagePrefaulter = new LogPagePrefaulter(BufferSize, AlignedPageSizeBytes);
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long GetPhysicalAddress(long logicalAddress)
        {
            // if (disposed)    // TODO: Clean up dispose sequence
            //     ThrowTsavoriteException("GetPhysicalAddress called when disposed");

            // Index of page within the circular buffer, and offset on the page.
            var pageIndex = GetPageIndexForAddress(logicalAddress);
            var offset = GetOffsetOnPage(logicalAddress);
            return *(pagePointers + pageIndex) + offset;
        }
        internal bool IsAllocated(int pageIndex) => pagePointers[pageIndex] != 0;

        internal virtual void ClearPage(int page, int offset = 0)
        {
            var idx = page % BufferSize;
            var pageArray = pageArrays[idx];
            if (pageArray is not null)
            {
                // If the offset is 0, we can clear everything in the array including the cache-alignment padding.
                // Otherwise, we have to adjust the offset for the initial cache alignment.
                if (offset != 0)
                    offset += (int)(pagePointers[idx] - (long)Unsafe.AsPointer(ref pageArray[0]));
                Array.Clear(pageArray, offset, pageArray.Length - offset);
            }
            else
            {
                // Native-backed page (LogPages full mode): pagePointers[idx] is the aligned page start and the
                // caller's offset is page-relative, so clear directly from there.
                var len = AlignedPageSizeBytes - offset;
                if (len > 0)
                    DirectVirtualMemory.Clear((nint)(pagePointers[idx] + offset), len);
            }
        }

        /// <summary>
        /// Verify that this store's log geometry matches the geometry recorded in the checkpoint being recovered. A mismatch
        /// resolves main-log addresses and object-log positions differently than they were written, silently reading the wrong
        /// bytes, so it must fail recovery rather than proceed.
        /// </summary>
        /// <remarks>
        /// Checkpoints below <see cref="HybridLogRecoveryInfo.LogGeometryCheckpointVersion"/> record no geometry (all values are zero),
        /// so nothing can be verified for them. That is unavoidable: such a checkpoint's object log is a dense file whose positions split
        /// at <c>ObjectLogSegmentSize</c>, taken solely from settings at construction, so a downlevel recovery with the wrong value
        /// misresolves every object-log position with nothing to detect it. The assumed values are logged so an operator can confirm them
        /// against the original configuration. A current object log is addressed flat, but its page size still decides where an extent
        /// may lie, and its segment size names its files.
        /// </remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private void VerifyLogGeometry(HybridLogRecoveryInfo info)
        {
            // Allocators with no object log report -1; the checkpoint records 0 for "not applicable".
            var actualObjectLogSegmentSize = GetObjectLogSegmentSize();
            if (actualObjectLogSegmentSize < 0)
                actualObjectLogSegmentSize = 0;

            if (info.hybridLogRecoveryVersion < HybridLogRecoveryInfo.LogGeometryCheckpointVersion)
            {
                logger?.LogInformation("Checkpoint version {cversion} records no log geometry; recovering with the configured PageSize {pageSize}, "
                    + "SegmentSize {segmentSize}, ObjectLogSegmentSize {objectLogSegmentSize}. These must match the store that wrote the checkpoint.",
                    info.hybridLogRecoveryVersion, PageSize, SegmentSize, actualObjectLogSegmentSize);
                return;
            }

            if (info.pageSize != PageSize)
                throw new TsavoriteLogGeometryMismatchException($"Recovery PageSize mismatch: checkpoint (version {info.hybridLogRecoveryVersion}) was written with {info.pageSize} but this store is configured with {PageSize}");
            if (info.segmentSize != SegmentSize)
                throw new TsavoriteLogGeometryMismatchException($"Recovery SegmentSize mismatch: checkpoint (version {info.hybridLogRecoveryVersion}) was written with {info.segmentSize} but this store is configured with {SegmentSize}");
            if (info.objectLogSegmentSize != actualObjectLogSegmentSize)
                throw new TsavoriteLogGeometryMismatchException($"Recovery ObjectLogSegmentSize mismatch: checkpoint (version {info.hybridLogRecoveryVersion}) was written with {info.objectLogSegmentSize} but this store is configured with {actualObjectLogSegmentSize}");
            if (info.objectLogPageSize != ObjectLogPageSize)
                throw new TsavoriteLogGeometryMismatchException($"Recovery ObjectLogPageSize mismatch: checkpoint (version {info.hybridLogRecoveryVersion}) was written with {info.objectLogPageSize} but this store is configured with {ObjectLogPageSize}");
        }

        /// <summary>
        /// Verify that a downlevel checkpoint carrying object-log data can actually be up-converted. A downlevel object log stores
        /// records headerless above the size that now requires a chunk header, so it cannot be rewritten in place; the converted
        /// bytes need a separate destination device. Recovering without one would leave the object log in a format that a later
        /// release, which no longer carries the per-record downlevel selector, cannot decode. The refusal is a dedicated
        /// <see cref="TsavoriteObjectLogUpgradeRequiredException"/>, so a host can treat it as fatal regardless of its
        /// fail-on-recovery-error policy -- the data is intact and recovers once an upgrade device is configured -- instead of
        /// falling back to an empty store.
        /// </summary>
        /// <remarks>
        /// A store with no object-log device has nothing to convert and needs no upgrade device; any checkpoint it later takes is
        /// stamped with the current version regardless. A self-contained snapshot also needs no separate device: its object bytes live
        /// entirely in the checkpoint's snapshot object log and its main object log is empty, so the conversion writes the converted
        /// bytes into that empty main device in place of a separate upgrade device.
        /// </remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private void VerifyUpgradeCapability(HybridLogRecoveryInfo info)
        {
            if (!HybridLogRecoveryInfo.UsesDownlevelObjectLog(info.hybridLogRecoveryVersion) || !HasObjectLogDevice || HasUpgradeObjectLogDevice)
                return;

            // A self-contained snapshot keeps every object byte in the checkpoint's snapshot object log and leaves the main object log
            // empty, so the up-conversion can target that empty main device and no separate upgrade device is required. The main
            // object-log tail captured at the hybrid-log/snapshot boundary is unset exactly when the main object log carries no downlevel
            // bytes to rewrite in place; a FoldOver checkpoint, or a snapshot with a non-empty hybrid-log region, has them and still needs
            // a separate device to avoid an unsupported in-place rewrite.
            if (info.useSnapshotFile != 0 && info.hlogEndObjectLogTail == 0)
                return;

            throw new TsavoriteObjectLogUpgradeRequiredException($"Recovering checkpoint version {info.hybridLogRecoveryVersion} requires up-converting its object log,"
                + $" but no {nameof(KVSettings.UpgradeObjectLogDevice)} was configured to receive the converted object bytes");
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        internal void VerifyRecoveryInfo(HybridLogCheckpointInfo recoveredHLCInfo, bool trimLog = false)
        {
            // Note: trimLog is unused right now. Can be used to trim the log to the minimum
            // segment range necessary for recovery to given checkpoint

            VerifyLogGeometry(recoveredHLCInfo.info);
            VerifyUpgradeCapability(recoveredHLCInfo.info);

            var diskBeginAddress = recoveredHLCInfo.info.beginAddress;
            var diskFlushedUntilAddress = recoveredHLCInfo.info.useSnapshotFile == 0
                ? recoveredHLCInfo.info.recoveredTailAddress
                : recoveredHLCInfo.info.mainLogRecoveryEndAddress;

            // Delete disk segments until specified disk begin address

            // First valid disk segment required for recovery
            long firstValidSegment = (int)GetSegment(diskBeginAddress);

            // Last valid disk segment required for recovery
            var lastValidSegment = (int)GetSegment(diskFlushedUntilAddress);
            if (GetOffsetOnSegment(diskFlushedUntilAddress) == 0)
                lastValidSegment--;

            logger?.LogInformation("Recovery requires disk segments in range [{firstSegment}--{tailStartSegment}]", firstValidSegment, lastValidSegment);

            var firstAvailSegment = device.StartSegment;
            var lastAvailSegment = device.EndSegment;

            if (FlushedUntilAddress > GetFirstValidLogicalAddressOnPage(0))
            {
                var flushedUntilAddress = FlushedUntilAddress;
                int currTailSegment = (int)GetSegment(flushedUntilAddress);
                if (GetOffsetOnSegment(flushedUntilAddress) == 0)
                    currTailSegment--;

                if (currTailSegment > lastAvailSegment)
                    lastAvailSegment = currTailSegment;
            }

            logger?.LogInformation("Available segment range on device: [{firstAvailSegment}--{lastAvailSegment}]", firstAvailSegment, lastAvailSegment);

            if (firstValidSegment < firstAvailSegment)
                throw new TsavoriteException($"Unable to set first valid segment to {firstValidSegment}, first available segment on disk is {firstAvailSegment}");

            if (lastAvailSegment >= 0 && lastValidSegment > lastAvailSegment)
                throw new TsavoriteException($"Unable to set last valid segment to {lastValidSegment}, last available segment on disk is {lastAvailSegment}");

            if (trimLog)
            {
                logger?.LogInformation("Trimming disk segments until (not including) {firstSegment}", firstValidSegment);
                var toAddress = GetStartLogicalAddressOfSegment(firstValidSegment);
                TruncateUntilAddressBlocking(toAddress);
                if (storeFunctions.CallOnTruncate)
                    storeFunctions.OnTruncate(toAddress);

                logger?.LogInformation("Trimming disk segments above {lastSegment}", lastValidSegment);
                TrimSegmentsAbove(recoveredHLCInfo, lastValidSegment, lastAvailSegment);
            }
        }

        /// <summary>
        /// Remove the log's segments above <paramref name="lastValidSegment"/>, which hold only data written after the checkpoint
        /// being recovered
        /// </summary>
        /// <param name="recoveredHLCInfo">The checkpoint being recovered</param>
        /// <param name="lastValidSegment">The highest segment that recovery needs</param>
        /// <param name="lastAvailSegment">The highest segment the device is known to hold. Segments are removed one at a time up
        /// to it only if the device cannot list its segments.</param>
        private protected virtual void TrimSegmentsAbove(in HybridLogCheckpointInfo recoveredHLCInfo, int lastValidSegment, int lastAvailSegment)
        {
            if (device.TryRemoveSegmentsAbove(lastValidSegment, out _))
                return;

            // TryRemoveSegmentsAbove returns false only when the device cannot list its segments. So remove the segments known to
            // exist, up to lastAvailSegment, one at a time, highest first, so that an interruption leaves the remaining segments
            // contiguous. This relies on RemoveSegment removing only the segment named, as IDevice requires.
            //
            // A NativeStorageDevice with an older native library instead removes every open segment through the one named, valid
            // ones included. It lists its own segments, and a composite device has each component remove its own, so it gets here
            // only as a component of a composite device another of whose components cannot list its segments. That case is
            // deliberately left unhandled: recovery itself never trims (it passes trimLog false; only tests pass true), Garnet
            // builds no composite devices, and current native libraries remove only the segment named.
            for (var segment = lastAvailSegment; segment > lastValidSegment; segment--)
            {
                logger?.LogInformation("Trimming tail segment {s} on disk", segment);
                device.RemoveSegment(segment);
            }
        }

        /// <summary>Allocate a pinned byte[] for the page at <paramref name="index"/></summary>
        protected void AllocatePinnedPageArray(int index)
        {
            var adjustedSize = PageSize + 2 * sectorSize;
            if (useNativeLogPages)
            {
                // Direct-VM (mmap/VirtualAlloc): demand-zero, first-touch-placed pages matching GC.AllocateArray.
                // Reuse a still-mapped block from the recycle pool when available (the common free-head/alloc-tail
                // case), avoiding munmap+mmap+re-fault; the block was zeroed by ClearPage before it was pooled, so no
                // re-zero is needed. Otherwise allocate fresh. Track the block per-slot so ReturnPage can pool/free it
                // deterministically on eviction (post-flush, epoch-drained, so no in-flight IO). Any block still
                // installed at Dispose is handed to the nativeLog owner's finalization registry there (it may have an in-flight flush/read).
                // useNativeLogPages is captured at construction, so this possibly-concurrent path never re-reads the
                // process-global flag.
                if (!nativeFreePagePool.TryGet(out var block))
                {
                    block = DirectVirtualMemory.Allocate(adjustedSize, sectorSize);
                    // A pooled block was fully written by ClearPage, but a fresh one is unmapped until first touch. An allocator with a page
                    // header writes it as it allocates the page, which faults in the start of the page on this thread.
                    logPagePrefaulter?.MarkPending(index, block.AlignedPtr, firstChunkWritten: pageHeaderSize > 0);
                }
                else
                    _ = Interlocked.Increment(ref NativeLogPageReuseCount);
                nativeLog.Blocks[index] = block;
                pagePointersArray[index] = block.AlignedPtr;
                pageArrays[index] = null;
                return;
            }
            var tmp = GC.AllocateArray<byte>(adjustedSize, true);
            var p = (long)Unsafe.AsPointer(ref tmp[0]);
            pagePointersArray[index] = (p + (sectorSize - 1)) & ~((long)sectorSize - 1);
            pageArrays[index] = tmp;
        }

        /// <summary>
        /// Free the direct-VM block backing circular-buffer page <paramref name="index"/>, if any. Called from the
        /// derived allocators' <c>ReturnPage</c> when a page is evicted: at that point the page has been closed by
        /// OnPagesClosed (post main-log flush, after the epoch drain), so no MAIN-log IO references it. However a
        /// snapshot-checkpoint write (which reads the page pointer directly and is NOT gated by FlushedUntilAddress)
        /// may still be in flight, so if a snapshot flush is in progress we park the block and free it when the
        /// snapshot's writes complete (<see cref="EndNativeSnapshotFlush"/>). No-op for the managed backend.
        /// </summary>
        protected void FreeNativeLogPage(int index)
        {
            if (nativeLog is null)
                return;
            _ = Interlocked.Increment(ref NativeLogPageFreeCount);
            logPagePrefaulter?.Cancel(index);
            var block = nativeLog.Blocks[index];
            nativeLog.Blocks[index] = default;

            // A snapshot write may still reference the page -> park it and reclaim when the snapshot drains.
            if (nativeLog.TryDeferFree(block))
            {
                _ = Interlocked.Increment(ref NativeLogPageDeferredCount);
                return;
            }

            // Fast path: no snapshot IO outstanding -> recycle into the pool (reused by a future AllocatePinnedPageArray,
            // avoiding munmap+mmap+re-fault; the block is IO-free here since the page was closed post main-log flush).
            // Overflow beyond the pool cap is munmap'd by the pool's disposer.
            RecycleOrFreeNativeBlock(block);
        }

        /// <summary>Recycle an evicted, IO-free direct-VM page block into <see cref="nativeFreePagePool"/> for reuse,
        /// or munmap it directly if the pool is already disposed by teardown. Serialized with the pool's disposal via
        /// the owner's gate so a block can never be enqueued into an already-drained pool (which would leak
        /// the mapping). Cold path (page eviction, snapshot completion, teardown) — never the record read/write or
        /// <see cref="AllocatePinnedPageArray"/> allocation path, which reads the pool lock-free via TryGet.</summary>
        void RecycleOrFreeNativeBlock(in DirectVmBlock block)
        {
            lock (nativeLog.Gate)
            {
                if (!nativeFreePoolDisposed)
                {
                    // At capacity, TryAdd hands the block to the pool's disposer, which is DirectVirtualMemory.Free
                    // (see the nativeFreePagePool construction) — so an overflow block is unmapped, never leaked.
                    _ = nativeFreePagePool.TryAdd(block);
                    return;
                }
            }
            // Teardown already drained and disposed the pool: free directly rather than leak into a dead pool.
            DirectVirtualMemory.Free(block);
        }

        /// <summary>Mark the start of a snapshot-checkpoint flush that issues device writes from native page
        /// pointers (a producer sentinel held until issuance completes), so evicted pages are parked instead of
        /// unmapped for the duration. No-op for the managed backend.</summary>
        void BeginNativeSnapshotFlush()
        {
            nativeLog?.BeginIo();
        }

        /// <summary>Release one unit of outstanding snapshot IO (the producer sentinel when issuance ends, or one
        /// issued page write when its completion callback fires — including the error path). When the last unit is
        /// released, free any pages that were evicted while snapshot writes were in flight.</summary>
        void EndNativeSnapshotFlush()
        {
            if (nativeLog is null || !nativeLog.EndIo())
                return;
            var toFree = nativeLog.TryDrainDeferred();
            // Snapshot writes have all completed, so these evicted pages are now IO-free: recycle them into the pool
            // for reuse (overflow beyond the cap is munmap'd by the pool's disposer) rather than unmapping outright.
            // RecycleOrFreeNativeBlock serializes with pool teardown so a block completing here concurrently with
            // Dispose is never lost into a drained pool.
            if (toFree is not null)
                foreach (var block in toFree)
                    RecycleOrFreeNativeBlock(block);
        }

        /// <summary>Diagnostic counter of direct-VM log-page frees on eviction (see <see cref="FreeNativeLogPage"/>);
        /// used by tests to assert the native eviction-unmap path is actually exercised.</summary>
        internal static long NativeLogPageFreeCount;

        /// <summary>Diagnostic counter of direct-VM log-page frees that were deferred because a snapshot flush was in
        /// progress; used by tests to assert the snapshot-deferral path is actually exercised.</summary>
        internal static long NativeLogPageDeferredCount;

        /// <summary>Diagnostic counter of direct-VM log-page allocations satisfied by reusing a pooled block instead of
        /// a fresh mmap (see <see cref="nativeFreePagePool"/>); used by tests to assert the recycle path is exercised.</summary>
        internal static long NativeLogPageReuseCount;

        /// <summary>Initialize allocator</summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        protected internal virtual void Initialize()
        {
            bufferPool ??= new SectorAlignedBufferPool(1, sectorSize);
            var firstValidAddress = FirstValidAddress;

            if (BufferSize > 0)
            {
                int tailPage = GetPage(firstValidAddress);
                int tailPageIndex = GetPageIndexForPage(tailPage);
                if (!IsAllocated(tailPageIndex))
                    _wrapper.AllocatePage(tailPageIndex);

                // Allocate next page as well
                int nextPageIndex = GetPageIndexForPage(tailPage + 1);
                if (!IsAllocated(nextPageIndex))
                    _wrapper.AllocatePage(nextPageIndex);
                EnsureTailPagePopulated(tailPage);
            }

            if (PreallocateLog)
            {
                for (int pageIndex = 0; pageIndex < BufferSize; pageIndex++)
                {
                    if (!IsAllocated(pageIndex))
                        _wrapper.AllocatePage(pageIndex);
                }
            }

            SafeReadOnlyAddress = firstValidAddress;
            ReadOnlyAddress = firstValidAddress;
            SafeHeadAddress = firstValidAddress;
            HeadAddress = firstValidAddress;
            ClosedUntilAddress = firstValidAddress;
            FlushedUntilAddress = firstValidAddress;
            BeginAddress = firstValidAddress;
            ClearPartialSectorImages();

            // Initialize TailAddress (the address of the next allocaton); this will always be nonzero.
            TailPageOffset.Page = (int)GetPage(firstValidAddress);
            TailPageOffset.Offset = (int)GetOffsetOnPage(firstValidAddress);
        }

        /// <summary>
        /// Max allocated page count; less than or equal to <see cref="BufferSize"/>. <see cref="AllocatedPageCount"/> will never exceed this,
        /// even if <see cref="logSizeTracker"/> is set and memory usage falls below its TargetSize. This is also used to handle non-powerOf2
        /// inline log sizes..
        /// </summary>
        internal int MaxAllocatedPageCount;

        /// <summary>
        /// The number of memory pages that are currently allocated in the circular buffer. Will never exceed <see cref="MaxAllocatedPageCount"/>.
        /// If there is a <see cref="logSizeTracker"/> then it manages combined inline and heap memory, and <see cref="AllocatedPageCount"/>
        /// may increase or decrease (but again, will never exceed <see cref="MaxAllocatedPageCount"/>).
        /// </summary>
        public int AllocatedPageCount;

        /// <summary>High-water mark of the number of memory pages that were allocated in the circular buffer</summary>
        public int HighWaterAllocatedPageCount;

        /// <summary>Maximum memory size in bytes</summary>
        // (long) cast required: MaxAllocatedPageCount and PageSize are both int, so the multiply would
        // otherwise be evaluated in 32-bit and overflow (e.g. 2048 pages * 64 MiB = 128 GiB).
        // Use MaxAllocatedPageCount (the actual page-count cap) rather than BufferSize, which is rounded
        // up to the next power of 2 and so overestimates the real maximum.
        public long MaxMemorySizeBytes => (long)MaxAllocatedPageCount * PageSize;

        /// <summary>Increments AllocatedPageCount. Updates HighWaterAllocatedPageCount if a higher number of pages have been allocated.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected void IncrementAllocatedPageCount()
        {
            var newAllocatedPageCount = Interlocked.Increment(ref AllocatedPageCount);
            var currHighWaterCount = HighWaterAllocatedPageCount;
            while (currHighWaterCount < newAllocatedPageCount)
            {
                if (Interlocked.CompareExchange(ref HighWaterAllocatedPageCount, newAllocatedPageCount, currHighWaterCount) == currHighWaterCount)
                    return;
                currHighWaterCount = HighWaterAllocatedPageCount;
            }
        }

        /// <summary>Main log segment size</summary>
        public long GetMainLogSegmentSize() => SegmentSize;

        /// <summary>Object log segment size</summary>
        public virtual long GetObjectLogSegmentSize() => -1;

        /// <summary>Whether an object-log device is configured. False for allocators that store no out-of-line objects, and for an
        /// object allocator whose objects are held entirely in memory.</summary>
        internal virtual bool HasObjectLogDevice => false;

        /// <summary>Whether a device is configured to receive up-converted object bytes when recovering a downlevel checkpoint.</summary>
        internal virtual bool HasUpgradeObjectLogDevice => false;

        /// <summary>Get tail address</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetTailAddress()
        {
            var local = TailPageOffset;
            if (local.Offset >= PageSize)
                local = GetStableTailPageOffset(local);
            return GetLogicalAddressOfStartOfPage(local.Page) | (uint)local.Offset;
        }

        /// <summary>Resolves a tail page offset observed during page overflow.</summary>
        /// <remarks>
        /// Kept out of line because <see cref="Thread.Yield"/> is a P/Invoke: a method that inlines it sets up a P/Invoke
        /// frame, a thread-static lookup, on every call, whether or not it yields.
        /// </remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        PageOffset GetStableTailPageOffset(PageOffset local)
        {
            // The while loop is guaranteed to terminate because HandlePageOverflow ensures that it fixes the unstable TailPageOffset immediately.
            while (local.Offset >= PageSize)
            {
                if (local.Offset == PageSize)
                {
                    local.Page++;
                    local.Offset = 0;
                    break;
                }
                // Offset is being adjusted by overflow thread: rather than spin, populate part of a fresh page ahead of the tail
                if (logPagePrefaulter is null || !TryPopulateAheadOfTail())
                    _ = Thread.Yield();
                local = TailPageOffset;
            }
            return local;
        }

        /// <summary>Get tail address without considering whether it is unstable; this is called during HandlePageOverflow as part of determining
        /// whether we must evict, which we may not be able to do; if <see cref="GetTailAddress()"/> is called on the thread that owns the tail-address
        /// stabilization, it will infinite-loop.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long UnstableGetTailAddress(out bool isUnstable)
        {
            var local = TailPageOffset;
            var address = GetLogicalAddressOfStartOfPage(local.Page);
            isUnstable = local.Offset >= PageSize;
            if (!isUnstable)
                return address | (uint)local.Offset;

            // It is unstable so stay on the same page, because we will likely restabilize before size tracker evictions commence.
            return address | (uint)(PageSize - Constants.kRecordAlignment);
        }

        /// <summary>Get page index from <paramref name="logicalAddress"/></summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetPage(long logicalAddress) => _wrapper.GetPageOfAddress(logicalAddress, LogPageSizeBits);

        /// <summary>Get page index for page</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetPageIndexForPage(long page) => (int)(page % BufferSize);

        /// <summary>Get page index for address</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetPageIndexForAddress(long logicalAddress) => GetPageIndexForPage(_wrapper.GetPageOfAddress(logicalAddress, LogPageSizeBits));

        /// <summary>Get page size</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetPageSize() => PageSize;

        /// <summary>Get logical address of start of page</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetAddressOfStartOfPageOfAddress(long address) => address & ~PageSizeMask;

        /// <summary>Get offset in page</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetOffsetOnPage(long address) => address & PageSizeMask;

        /// <summary>Get start logical address; this is the 0'th byte on the page, i.e. the <see cref="PageHeader"/> start; it is *not* a valid record address
        /// (for that see <see cref="GetFirstValidLogicalAddressOnPage"/>).</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetLogicalAddressOfStartOfPage(long page) => page << LogPageSizeBits;

        /// <summary>Get first valid address on a page (which is the start of the page plus sizeof(<see cref="PageHeader"/>)).</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetFirstValidLogicalAddressOnPage(int page) => ((long)page << LogPageSizeBits) + FirstValidAddress;

        /// <summary>Byte offset of the start of <paramref name="page"/> within the log device's file address space.</summary>
        /// <remarks>Both <paramref name="page"/> and <see cref="AlignedPageSizeBytes"/> are <see cref="int"/>, so the product must be
        /// widened before multiplying; a 32-bit multiply would silently overflow for pages beyond the first 2 GB of the file.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected long GetFileOffsetOfPage(long page) => (long)AlignedPageSizeBytes * page;

        /// <summary>Get log segment index from <paramref name="logicalAddress"/></summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetSegment(long logicalAddress) => logicalAddress >> LogSegmentSizeBits;

        /// <summary>Get offset in page</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetOffsetOnSegment(long address) => address & (SegmentSize - 1);

        /// <summary>Get start logical address</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetStartLogicalAddressOfSegment(long segment) => segment << LogSegmentSizeBits;

        /// <summary>Get sector size for main hlog device</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetDeviceSectorSize() => sectorSize;

        /// <summary>Have the derived allocator allocate the current and next page, if needed.</summary>
        /// <remarks>The derived allocator "owns" the actual memory for the pages in its circular buffer, as it knows the details of their use,
        ///     although for efficiency we keep the <see cref="pagePointers"/> and some utility operations here in
        ///     <see cref="AllocatorBase{TStoreFunctions, TAllocator}"/> (as well as manage <see cref="TailPageOffset"/>).</remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        void AllocatePagesWithException(int pageIndex, PageOffset localTailPageOffset, int numSlots)
        {
            try
            {
                AllocateCurrentAndNextPage(pageIndex);
            }
            catch
            {
                // Reset to previous tail
                localTailPageOffset.PageAndOffset -= numSlots;
                _ = Interlocked.Exchange(ref TailPageOffset.PageAndOffset, localTailPageOffset.PageAndOffset);
                throw;
            }
        }

        /// <summary>
        /// Allocate the page containing <paramref name="page"/> and, as the allocator's allocate-ahead invariant, the page following it, each only if it is
        /// not already allocated.
        /// </summary>
        /// <param name="page">The page number whose page (and the next page) should be allocated.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void AllocateCurrentAndNextPage(int page)
        {
            // Allocate the current page, if needed.
            var pageIndex = page % BufferSize;
            if (!IsAllocated(pageIndex))
                _wrapper.AllocatePage(pageIndex);

            // Allocate the next page in advance (an invariant in the allocator), if needed.
            var nextPageIndex = (pageIndex + 1) % BufferSize;
            if (!IsAllocated(nextPageIndex))
                _wrapper.AllocatePage(nextPageIndex);
        }

        /// <summary>
        /// Make sure the page that the tail moves onto, <paramref name="page"/>, is populated before appenders use it, so they do not race each
        /// other through first-touch faults (see <see cref="LogPagePrefaulter"/>).
        /// </summary>
        void EnsureTailPagePopulated(long page) => logPagePrefaulter?.EnsurePopulated(GetPageIndexForPage(page));

        /// <summary>
        /// Populate the chunks not yet claimed of the page allocated after <paramref name="page"/>, once the tail has moved onto
        /// <paramref name="page"/> (see <see cref="LogPagePrefaulter"/>).
        /// </summary>
        void PopulateNextPage(long page) => logPagePrefaulter?.PopulateUnclaimed(GetPageIndexForPage(page + 1));

        /// <summary>
        /// Populate a chunk of the page the tail is turning onto, or else of the page after it, for a thread that would otherwise spin while it
        /// waits for the page turn (see <see cref="LogPagePrefaulter"/>). False if neither has a chunk left to populate.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        bool TryPopulateAheadOfTail()
        {
            var page = TailPageOffset.Page;
            return logPagePrefaulter.TryPopulateChunk(GetPageIndexForPage(page + 1)) || logPagePrefaulter.TryPopulateChunk(GetPageIndexForPage(page + 2));
        }

        /// <summary>
        /// Shift log read-only address, with an optional wait
        /// </summary>
        /// <param name="newReadOnlyAddress">Address to shift read-only until</param>
        /// <param name="wait">Wait to ensure shift is complete (may involve page flushing)</param>
        internal void ShiftReadOnlyAddressWithWait(long newReadOnlyAddress, bool wait)
        {
            // If we don't have the epoch, acquire it only long enough to launch the shift.
            if (epoch.ResumeIfNotProtected())
            {
                try
                {
                    _ = ShiftReadOnlyAddress(newReadOnlyAddress);
                }
                finally
                {
                    epoch.Suspend();
                }

                // Wait for flush to complete
                while (wait && !disposed && FlushedUntilAddress < newReadOnlyAddress)
                {
                    ThrowIfFlushFailedBelow(newReadOnlyAddress);
                    _ = Thread.Yield();
                }
                return;
            }

            // Epoch already protected, so launch the shift and wait for flush to complete
            _ = ShiftReadOnlyAddress(newReadOnlyAddress);
            while (wait && !disposed && FlushedUntilAddress < newReadOnlyAddress)
            {
                ThrowIfFlushFailedBelow(newReadOnlyAddress);
                epoch.ProtectAndDrain();
            }
        }

        /// <summary>Throw if a recorded flush error makes <paramref name="untilAddress"/> unreachable.</summary>
        /// <param name="untilAddress">The address a caller is waiting for <see cref="FlushedUntilAddress"/> to reach.</param>
        /// <remarks>
        /// A failed flush deliberately does not set <c>LastFlushedUntilAddress</c>, which is what stops later ranges being marked
        /// flushed -- so <see cref="FlushedUntilAddress"/> can never advance past the failure. Without this check a caller waiting on
        /// that address waits forever, and the error is visible only to a registered flush callback. Mirrors the error handling in
        /// <c>SnapshotFlushCoordination</c>.
        /// </remarks>
        internal void ThrowIfFlushFailedBelow(long untilAddress)
        {
            if (errorList.Empty)
                return;
            var error = errorList.GetEarliestError();
            if (error.FromAddress < untilAddress)
                throw new TsavoriteException(
                    $"Flush [{error.FromAddress}, {error.UntilAddress}) failed with error code {error.ErrorCode}; FlushedUntilAddress cannot reach {untilAddress}",
                    error.Exception);
        }

        /// <summary>Whether a recorded flush error makes <paramref name="untilAddress"/> unreachable for <see cref="FlushedUntilAddress"/>.</summary>
        private protected bool HasFlushFailedBelow(long untilAddress)
            => !errorList.Empty && errorList.GetEarliestError().FromAddress < untilAddress;

        /// <summary>Throw if a recorded flush error blocks the minimum progress an allocation retry needs.</summary>
        /// <remarks>
        /// An allocation that cannot proceed is waiting for a buffer page to be flushed and closed, which requires
        /// <see cref="FlushedUntilAddress"/> to advance by at least one page. An error below that boundary makes the
        /// advance impossible, so the retry would spin or park forever.
        /// <para>
        /// Call this only from a retry loop outside <see cref="HandlePageOverflow"/>. The thread that owns a page
        /// overflow publishes an unstable <see cref="TailPageOffset"/> (Offset &gt; PageSize) and every
        /// <see cref="GetTailAddress()"/> caller spins until that thread restores it, so a throw from inside the
        /// overflow would wedge the allocator permanently. By the time a retry status has been returned, the owner
        /// has already restored a stable value and holds no such obligation.
        /// </para>
        /// </remarks>
        internal void ThrowIfFlushFailedForAllocation()
        {
            if (errorList.Empty)
                return;
            ThrowIfFlushFailedBelow(GetLogicalAddressOfStartOfPage(GetPage(FlushedUntilAddress) + 1));
        }

        /// <summary>
        /// Shift log readonly and head addresses, with an optional wait on the head address shift
        /// </summary>
        /// <param name="newReadOnlyAddress">New ReadOnlyAddress</param>
        /// <param name="newHeadAddress">New HeadAddress</param>
        /// <param name="waitForEviction">Wait for eviction to complete, i.e., until ClosedUntilAddress catches up (may involve page flushing, closing, and eviction callbacks)</param>
        public void ShiftAddressesWithWait(long newReadOnlyAddress, long newHeadAddress, bool waitForEviction)
        {
            Debug.Assert(newHeadAddress <= newReadOnlyAddress, $"new HeadAddress {newHeadAddress} must not be ahead of newReadOnlyAddress {newReadOnlyAddress}");

            // First shift read-only; force wait so that we do not close unflushed page
            ShiftReadOnlyAddressWithWait(newReadOnlyAddress, wait: true);

            // Then shift head address. If we don't have the epoch, acquire it only long enough to launch the shift.
            if (epoch.ResumeIfNotProtected())
            {
                try
                {
                    // ShiftHeadAddress caps the shift at FlushedUntilAddress and returns where it actually shifted to.
                    // ClosedUntilAddress can only reach that capped value, so the wait below must use it.
                    newHeadAddress = ShiftHeadAddress(newHeadAddress);
                }
                finally
                {
                    epoch.Suspend();
                }

                while (waitForEviction && !disposed && ClosedUntilAddress < newHeadAddress)
                    _ = Thread.Yield();
                return;
            }

            // Epoch already protected, so launch the shift and wait for eviction to complete
            newHeadAddress = ShiftHeadAddress(newHeadAddress);

            // We wait for ClosedUntilAddress here to ensure eviction scan is complete
            while (waitForEviction && !disposed && ClosedUntilAddress < newHeadAddress)
                epoch.ProtectAndDrain();
        }

        /// <summary>
        /// Whether we need to shift HeadAddress and ReadOnlyAddress to higher addresses when turning the page.
        /// </summary>
        /// <param name="pageIndex">The page we are turning to; it has just been allocated and TailAddress will be moving to this page</param>
        /// <param name="localTailPageOffset">Local copy of PageOffset (includes the addition of numSlots)</param>
        /// <param name="numSlots">Size of new allocation</param>
        /// <returns></returns>
        bool NeedToShiftAddress(int pageIndex, PageOffset localTailPageOffset, int numSlots)
        {
            var tailAddress = GetLogicalAddressOfStartOfPage(localTailPageOffset.Page) | ((long)(localTailPageOffset.Offset - numSlots));
            var shiftAddress = GetLogicalAddressOfStartOfPage(pageIndex);

            // First check whether we need to shift HeadAddress. If we have a logSizeTracker that's over budget then we have already issued
            // a shift if needed (and allowed by allocated page count); otherwise make sure we stay in the MaxAllocatedPageCount (which may be less than BufferSize).
            // When the background resizer is not running (before it is started, or after it has been stopped for shutdown) it will not issue that shift, and
            // NeedToWaitForClose does not wait on it either, so we must request the MaxAllocatedPageCount-based shift here as we do when there is no logSizeTracker;
            // otherwise the page count would grow past the cap unchecked.
            var desiredHeadAddress = HeadAddress;
            if (logSizeTracker is null || !logSizeTracker.IsRunning || !logSizeTracker.IsOverBudget)
            {
                var headPage = GetPage(desiredHeadAddress);
                if (pageIndex - headPage >= MaxAllocatedPageCount)
                {
                    desiredHeadAddress = GetFirstValidLogicalAddressOnPage(headPage + 1);
                    if (desiredHeadAddress > tailAddress)
                        desiredHeadAddress = tailAddress;
                    return desiredHeadAddress > HeadAddress;
                }
            }

            // Check whether we need to shift ROA based on desiredHeadAddress.
            var desiredReadOnlyAddress = CalculateReadOnlyAddress(shiftAddress, desiredHeadAddress);
            if (desiredReadOnlyAddress > tailAddress)
                desiredReadOnlyAddress = tailAddress;
            return desiredReadOnlyAddress > ReadOnlyAddress;
        }

        /// <summary>
        /// Shift log addresses when turning the page.
        /// </summary>
        /// <param name="pageIndex">The page we are turning to</param>
        /// <param name="needSHA">If true, we have determined that we must call <see cref="ShiftHeadAddress(long)"/> to Close and evict a
        ///     page before we can allocate a new one. This is done for checks that do not issue a signal to the size tracker, such as a
        ///     Flush or Close via normal wrapping operations.</param>
        void IssueShiftAddress(int pageIndex, bool needSHA)
        {
            // Issue the shift of address
            var shiftAddress = GetLogicalAddressOfStartOfPage(pageIndex);
            var tailAddress = GetTailAddress();

            // First check whether we need to shift HeadAddress. If we are not forcing for flush and have a logSizeTracker that's over budget then we have already issued
            // a shift if needed (and allowed by allocated page count); otherwise make sure we stay in the MaxAllocatedPageCount (which may be less than BufferSize).
            // When the background resizer is not running (e.g. before it is started, or after it has been stopped for shutdown), we cannot defer eviction to it, so we
            // evict synchronously here based on MaxAllocatedPageCount; otherwise the allocation retry loop would livelock waiting for a page close that never happens.
            var desiredHeadAddress = HeadAddress;
            if (needSHA || logSizeTracker is null || !logSizeTracker.IsRunning || !logSizeTracker.IsOverBudget)
            {
                var headPage = GetPage(desiredHeadAddress);
                if (pageIndex - headPage >= MaxAllocatedPageCount)
                {
                    // Snapping to start of page rather than PageHeader.Size means that HA being middle-of-page implies a partial page.
                    desiredHeadAddress = GetLogicalAddressOfStartOfPage(headPage + 1);
                    if (desiredHeadAddress > tailAddress)
                        desiredHeadAddress = tailAddress;
                }
            }

            // Check whether we need to shift ROA based on desiredHeadAddress.
            var desiredReadOnlyAddress = CalculateReadOnlyAddress(shiftAddress, desiredHeadAddress);
            if (desiredReadOnlyAddress > tailAddress)
                desiredReadOnlyAddress = tailAddress;
            if (desiredReadOnlyAddress > ReadOnlyAddress)
                _ = ShiftReadOnlyAddress(desiredReadOnlyAddress);

            // Now shift HeadAddress if needed
            if (desiredHeadAddress > HeadAddress)
                _ = ShiftHeadAddress(desiredHeadAddress);
        }

        /// <summary>
        /// If the page we are trying to allocate is past the last page with an unflushed address region, we have to wait for the flushEvent.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool NeedToWaitForFlush(int page)
            => page >= BufferSize + GetPage(FlushedUntilAddress);   // wraps around the BufferSize

        /// <summary>
        /// If the page we are trying to allocate is past the last page with an unclosed address region, then we can retry immediately
        /// because this is called after NeedToWait, so we know we've completed the wait on flushEvent for the necessary pages to be flushed,
        /// and are waiting for OnPagesClosed to be completed. Similarly, if the log size tracker is over budget and its background resizer
        /// is running, that resizer will issue the ShiftHeadAddress that closes pages, so we can retry immediately.
        /// </summary>
        /// <param name="page">The page we are about to move to</param>
        /// <param name="needSHA">Returns whether we need to call <see cref="ShiftHeadAddress(long)"/> to advance HeadAddress so ClosedUntilAddress will advance</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool NeedToWaitForClose(int page, out bool needSHA)
        {
            if (page >= BufferSize + GetPage(ClosedUntilAddress))   // wraps around the BufferSize
            {
                needSHA = HeadAddress == ClosedUntilAddress;    // Need SHA to advance HeadAddress to advance ClosedUntilAddress
                return true;
            }

            needSHA = false;

            // If the resizer is not running (before it is started, or after it has been stopped for shutdown) nobody will act on the Signal() below,
            // so waiting for it would livelock the allocation retry loop when we are over budget because of heap size rather than page count.
            // NeedToShiftAddress and IssueShiftAddress still enforce MaxAllocatedPageCount synchronously in that case, as they do when there is no
            // size tracker at all. Test IsRunning before IsBeyondSizeLimitAndCanEvict: that method reads HeadAddress and TailAddress, which Recovery
            // has not set up yet, so the short-circuit keeps it off the recovery path.
            if (logSizeTracker is null || !logSizeTracker.IsRunning || !logSizeTracker.IsBeyondSizeLimitAndCanEvict(addingPage: true))
                return false;

            logSizeTracker.Signal();
            return true;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        long HandlePageOverflow(ref PageOffset localTailPageOffset, int numSlots, int partialSlots)
        {
            var pageIndex = localTailPageOffset.Page + 1;

            // See if this thread is trying to allocate at an offset past where one or more previous threads
            // already overflowed; if so, exit and allow the first overflow thread to proceed. Do not try to
            // remove the update to TailPageOffset that was done by this thread; that will be overwritten when
            // the first overflow thread finally completes and updates TailPageOffset.
            if (localTailPageOffset.Offset - numSlots > PageSize)
            {
                if (NeedToWaitForFlush(pageIndex))
                    return 0; // RETRY_LATER
                return -1; // RETRY_NOW
            }

            // We are the single thread that "owns" the page-increment. This is the thread for which:
            // 1. Old image of offset (pre-Interlocked.Increment) is <= PageSize, and
            // 2. New image of offset (post-Interlocked.Increment) is > PageSize.
            // We have an implicit latch because other threads exited in TryAllocate, so we can safely proceed.

            // First see if partialSlots is > 0. If so, and the amount remaining on the page would split numSlots
            // into two parts each of which is >= partialSlots, then we can satisfy the allocation by allocating
            // the first part on this page and returning to the caller the length of that allocation. The caller
            // will then allocate the second part on the next page after populating the first part.
            if (partialSlots > 0)
            {
                var remainingOnPage = PageSize - (localTailPageOffset.Offset - numSlots);
                if (remainingOnPage >= partialSlots && numSlots - remainingOnPage >= partialSlots)
                {
                    // Get the logical address using the original offset.
                    var logicalAddress = GetLogicalAddressOfStartOfPage(localTailPageOffset.Page) | ((long)(localTailPageOffset.Offset - numSlots));

                    // Reset to end of page
                    localTailPageOffset.Offset = PageSize;
                    _ = Interlocked.Exchange(ref TailPageOffset.PageAndOffset, localTailPageOffset.PageAndOffset);

                    // We have satisfied the allocation on this page so we do not need to do size tracking, and can simply return the address.
                    return logicalAddress;
                }
            }

            // If we need to wait for the flushEvent, we have to RETRY_LATER
            if (NeedToWaitForFlush(pageIndex))
            {
                // Reset to previous tail so that next attempt can retry
                localTailPageOffset.PageAndOffset -= numSlots;
                _ = Interlocked.Exchange(ref TailPageOffset.PageAndOffset, localTailPageOffset.PageAndOffset);

                // Shift only after TailPageOffset is reset to a valid state
                IssueShiftAddress(pageIndex, needSHA: true);
                return 0; // RETRY_LATER
            }

            // We next verify that:
            // 1. The next page (pageIndex) is ready to use (i.e., closed)
            // 2. We have issued any necessary address shifting at the page-turn boundary.
            // If either cannot be verified, we can ask the caller to retry now (immediately), because it is
            // an ephemeral state.
            if (NeedToWaitForClose(pageIndex, out bool needSHA) || NeedToShiftAddress(pageIndex, localTailPageOffset, numSlots))
            {
                // Reset to previous tail so that next attempt can retry
                localTailPageOffset.PageAndOffset -= numSlots;
                _ = Interlocked.Exchange(ref TailPageOffset.PageAndOffset, localTailPageOffset.PageAndOffset);

                // Shift only after TailPageOffset is reset to a valid state
                IssueShiftAddress(pageIndex, needSHA);
                return -1; // RETRY_NOW
            }

            // TODO: Here we can "allocate" the last chunk on the page as an invalid record, and enqueue it into the revivification freelist if enabled,
            // before we proceed to the next page. This will speed up scan by letting it jump to the end of the page rather than relying on the end of
            // the page to be zero-initialized and traversing it by 8-byte IsNull RecordInfo increments.
            // NOTE: this filler must be written differently per allocator. The main store uses a RecordInfo/RecordDataHeader invalid record
            // (KeyLength=0, ValueLength=tail, PreviousAddress=kTempInvalidAddress, Filler unset). TsavoriteLog does NOT use RecordInfo records —
            // its scan (TsavoriteLogScanIterator.GetNextInternal) already skips a zero-length page tail by jumping to the next page — so for
            // TsavoriteLog the filler must be an entry-length-prefixed record (or left as a zero tail), not a RecordInfo record. Deferred for now
            // (only exercised once a partialSlots caller wastes a sub-partialSlots tail; the AOF chunk writer's zero tails are already handled).

            // Allocate next page, finish populating the page the tail moves onto, and set new tail
            if (!IsAllocated(pageIndex % BufferSize) || !IsAllocated((pageIndex + 1) % BufferSize))
                AllocatePagesWithException(pageIndex, localTailPageOffset, numSlots);
            EnsureTailPagePopulated(pageIndex);

            // Set up the TailPageOffset to account for the page header and then this allocation.
            localTailPageOffset.Page++;
            localTailPageOffset.Offset = numSlots + pageHeaderSize;
            TailPageOffset = localTailPageOffset;

            // If the logSizeTracker is active then we may have expanded the AllocatedPageCount, and thus may be able to increase ReadOnlyAddress
            // and flush, which will allow the logSizeTracker to evict more records when needed, such as when we add the page's size to the tracker.
            if (logSizeTracker is not null)
            {
                var newReadOnlyAddress = CalculateReadOnlyAddress(GetTailAddress(), HeadAddress);
                if (newReadOnlyAddress > ReadOnlyAddress)
                    _ = ShiftReadOnlyAddress(newReadOnlyAddress);
            }

            // Now that the tail is stable again, populate what the waiting appenders left of the page allocated after the one the tail moved onto
            PopulateNextPage(localTailPageOffset.Page);

            // At this point the slot is allocated and we are not allowed to refresh epochs any longer.
            // Return the first logical address after the page header.
            return GetLogicalAddressOfStartOfPage(localTailPageOffset.Page) + pageHeaderSize;   // Same as GetFirstValidLogicalAddressOnPage(localTailPageOffset.Page) but faster
        }

        /// <summary>Try allocate, no thread spinning allowed</summary>
        /// <param name="numSlots">Number of slots to allocate</param>
        /// <param name="partialSlots">If nonzero, the number of partial slots to allocate if we are at the end of a page and we would split <paramref name="numSlots"/>
        ///     into two parts, on this page and on the following page, each of size at least <paramref name="partialSlots"/>. If this condition is met we satisfy the
        ///     allocation and the caller will also receive the length of the allocation so it can allocate the second part after populating the first.</param>
        /// <returns>The allocated logical address, or 0 in case of inability to allocate</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private long TryAllocate(int numSlots, int partialSlots)
        {
            if (numSlots > PageSize)
                ThrowTsavoriteException("Entry does not fit on page");

            PageOffset localTailPageOffset = default;
            localTailPageOffset.PageAndOffset = TailPageOffset.PageAndOffset;
            Debug.Assert(localTailPageOffset.Offset >= pageHeaderSize, $"TailPageOffset consistency error: Offset {localTailPageOffset.Offset} should equal be >= pageHeaderSize {pageHeaderSize}");

            // If the TailAddress.Offset is already past PageSize, another thread has incremented it and is working in HandlePageOverflow.
            // Necessary to check because threads keep retrying and we do not want to overflow the offset more than once per thread.
            if (localTailPageOffset.Offset > PageSize)
            {
                if (NeedToWaitForFlush(localTailPageOffset.Page + 1))
                    return 0; // RETRY_LATER
                return -1; // RETRY_NOW
            }

            // Determine insertion index. Note that this forms a kind of "lock"; after the first thread does this, other threads that do
            // it will see that another thread got there first because the subsequent "back up by numSlots" will still be past PageSize,
            // so they will exit and RETRY in HandlePageOverflow; the first thread "owns" the overflow operation and must stabilize it.
            localTailPageOffset.PageAndOffset = Interlocked.Add(ref TailPageOffset.PageAndOffset, numSlots);

            // Slow path when we reach the end of a page.
            if (localTailPageOffset.Offset > PageSize)
            {
                // Note that TailPageOffset is now unstable -- there may be a GetTailAddress call spinning for
                // it to stabilize. Therefore, HandlePageOverflow needs to stabilize TailPageOffset immediately,
                // before performing any epoch bumps or system calls.
                return HandlePageOverflow(ref localTailPageOffset, numSlots, partialSlots);
            }

            return GetLogicalAddressOfStartOfPage(localTailPageOffset.Page) | ((long)(localTailPageOffset.Offset - numSlots));
        }

        /// <summary>Try allocate, spin for RETRY_NOW (logicalAddress is less than 0) case</summary>
        /// <param name="numSlots">Number of slots to allocate</param>
        /// <param name="logicalAddress">Returned address, or RETRY_LATER (if 0) indicator</param>
        /// <returns>True if we were able to allocate, else false</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryAllocateRetryNow(int numSlots, out long logicalAddress)
        {
            var spins = 0;
            var localFlushEvent = flushEvent;
            while ((logicalAddress = TryAllocate(numSlots, partialSlots: 0)) < 0)
            {
                // -1: RETRY_NOW
                WaitToRetryNow(ref spins, ref localFlushEvent);
            }

            // 0: RETRY_LATER
            return logicalAddress != 0;
        }

        /// <summary>Try allocate, spin for RETRY_NOW (logicalAddress is less than 0) case</summary>
        /// <param name="numSlots">Number of slots to allocate</param>
        /// <param name="partialSlots">If nonzero, the number of partial slots to allocate if we are at the end of a page and we would split <paramref name="numSlots"/>
        ///     into two parts, on this page and on the following page, each of size at least <paramref name="partialSlots"/>. If this condition is met we satisfy the
        ///     allocation and the caller will also receive the length of the allocation so it can allocate the second part after populating the first.</param>
        /// <param name="logicalAddress">Returned address, or RETRY_LATER (if 0) indicator</param>
        /// <param name="length">Length of the allocation, if successful</param>
        /// <returns>True if we were able to allocate, else false</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryAllocateRetryNow(int numSlots, int partialSlots, out long logicalAddress, out long length)
        {
            var spins = 0;
            var localFlushEvent = flushEvent;
            while ((logicalAddress = TryAllocate(numSlots, partialSlots)) < 0)
            {
                // -1: RETRY_NOW
                WaitToRetryNow(ref spins, ref localFlushEvent);
            }

            if (logicalAddress != 0)
            {
                // If we are at the end of a page, we may have allocated only a partial amount of the requested numSlots.
                var offsetOnPage = GetOffsetOnPage(logicalAddress);
                length = (offsetOnPage + numSlots > PageSize) ? (PageSize - offsetOnPage) : numSlots;
                return true;
            }

            // 0: RETRY_LATER
            length = 0;
            return logicalAddress != 0;
        }

        void WaitToRetryNow(ref int spins, ref CompletionEvent localFlushEvent)
        {
            // Bounded backoff: yield kFlushSpinCount times, then suspend the epoch and wait on flushEvent.
            // This eliminates CPU burn from all 64 inserter threads spinning while a flush is in flight
            // (typically ~900us for libaio). We use a short timeout to handle the case where flushEvent was
            // already Set() and replaced (no further flush coming) but we still need to drain OnPagesClosed.
            _ = TryComplete();
            epoch.ProtectAndDrain();

            // Rather than yield, populate part of a fresh page ahead of the tail; that takes longer than a yield, so retry at once
            if (logPagePrefaulter is not null && TryPopulateAheadOfTail())
                return;

            if (++spins < Constants.kFlushSpinCount)
            {
                _ = Thread.Yield();
                return;
            }
            try
            {
                epoch.Suspend();
                _ = localFlushEvent.Wait(TimeSpan.FromMilliseconds(1));
            }
            finally
            {
                epoch.Resume();
            }

            // Disposal permanently signals flushEvent, so without this the wait above would stop blocking and
            // this loop would spin on a flush and page close that will never come.
            ThrowIfDisposed();

            // A failed flush likewise never frees the page this retry is waiting for. Checked here, after the finally,
            // so the epoch is resumed exactly once before the throw unwinds.
            ThrowIfFlushFailedForAllocation();

            localFlushEvent = flushEvent;
            spins = 0;
        }

        /// <summary>
        /// Calculate the new ReadOnlyAddress from the inputs. This may be called when <see cref="AllocatedPageCount"/> has changed due to memory
        /// size limits, so we cannot use a constant lag approach.
        /// </summary>
        /// <param name="tailAddress">Either the next TailAddress if doing an allocation, or the current TailAddress if trimming memory size.</param>
        /// <param name="headAddress">Either the current HeadAddress if doing an allocation, or the calculated HeadAddress if trimming memory size.</param>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long CalculateReadOnlyAddress(long tailAddress, long headAddress)
        {
            // Defensive clamp: during normal operation HeadAddress is strictly behind TailAddress. If a caller passes an
            // out-of-range headAddress (e.g. the long.MaxValue "never evict" sentinel that fast-commit recovery leaves in
            // place, or that a read-only-mode log carries), the page arithmetic below overflows to a negative address.
            // Clamp so we never return an out-of-range ReadOnlyAddress that would corrupt the log's address invariants
            // (or, in Debug, trip the asserts below).
            if (headAddress >= tailAddress)
                return tailAddress;

            // Snap ReadOnlyAddress to the start of the page that this calculation on logMutableFraction ends up in. If this is below HeadAddress,
            // then make it the end of the HeadAddress page. If tailAddress is still on the first page, return HeadAddress.
            if (tailAddress <= PageSize + PageHeader.Size)
                return headAddress;

            // First we try to set ReadOnlyAddress to the lower page boundary, to maximize mutable space.
            var readOnlyAddress = RoundDown(headAddress + (long)((1.0 - logMutableFraction) * (tailAddress - headAddress)), PageSize);

            // If are at the beginning we will have only a small number of pages, so it's even more important to maximize mutable space.
            // If the new readOnlyAddress is less than or equal to the current one, make sure we have handled the boundary case where
            // we had to tweak it to handle this.
            // TODO: Currently we keep ReadOnlyAddress at page boundaries unless we can't (HeadAddress has grown but TailAddress is still
            // on the first page); consider changing to fine-grained ReadOnlyAddress.
            if (readOnlyAddress <= headAddress)
            {
                var headPage = GetPage(headAddress);

                // If HeadAddress hasn't moved, currentReadOnlyAddress is either HeadAddress or at a page boundary, unless we have the case where
                // we've gone beyond size budget on a single page; in that case we must remain at headAddress.
                if ((GetOffsetOnPage(headAddress) <= PageHeader.Size) || GetPage(tailAddress) == headPage)
                    readOnlyAddress = headAddress;
                else
                {
                    // HeadAddress has moved and tailAddress is on another page.
                    readOnlyAddress = GetLogicalAddressOfStartOfPage(headPage + 1);
                }
            }

            // The HeadAddress page is always calculated to be below the TailAddress page once we have more than a page of records.
            Debug.Assert(readOnlyAddress <= tailAddress, $"ReadOnlyAddress {readOnlyAddress} must not exceed TailAddress {tailAddress}");
            Debug.Assert(readOnlyAddress >= headAddress, $"ReadOnlyAddress {readOnlyAddress} must not be less than HeadAddress {headAddress}");

            //Debug.WriteLine($"Calcalating ROA: tailAddress={tailAddress}, headAddress={headAddress}, readOnlyAddress={readOnlyAddress}");
            return readOnlyAddress;
        }

        /// <summary>Used by applications to make the current state of the database immutable quickly</summary>
        public bool ShiftReadOnlyToTail(out long tailAddress, out Task notifyDone)
        {
            notifyDone = null;
            tailAddress = GetTailAddress();
            var localTailAddress = tailAddress;
            if (MonotonicUpdate(ref ReadOnlyAddress, tailAddress, out _))
            {
                notifyFlushedUntilAddressTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                notifyDone = notifyFlushedUntilAddressTcs.Task;
                notifyFlushedUntilAddress = localTailAddress;
                epoch.BumpCurrentEpoch(() => OnPagesMarkedReadOnly(localTailAddress));
                return true;
            }
            return false;
        }

        /// <summary>Used by applications to move read-only forward</summary>
        public bool ShiftReadOnlyAddress(long newReadOnlyAddress, bool noFlush = false)
        {
            if (MonotonicUpdate(ref ReadOnlyAddress, newReadOnlyAddress, out _))
            {
                epoch.BumpCurrentEpoch(() => OnPagesMarkedReadOnly(newReadOnlyAddress, noFlush));
                return true;
            }
            return false;
        }

        /// <summary>Shift begin address</summary>
        public void ShiftBeginAddress(long newBeginAddress, bool truncateLog, bool noFlush = false)
        {
            // Recorded with the request, so the truncation is skipped if a Reset rewinds the log before it runs
            var requestResetCount = Volatile.Read(ref resetCount);

            // First update the begin address
            if (!MonotonicUpdate(ref BeginAddress, newBeginAddress, out _))
            {
                if (truncateLog)
                    epoch.BumpCurrentEpoch(() => TruncateUntilAddress(newBeginAddress, requestResetCount));
                return;
            }

            // Shift read-only address
            var localFlushEvent = flushEvent;
            _ = ShiftReadOnlyAddress(newBeginAddress, noFlush);

            if (!noFlush)
            {
                // Wait for flush to complete
                var spins = 0;
                while (true)
                {
                    if (FlushedUntilAddress >= newBeginAddress)
                        break;

                    // A failed flush can never advance FlushedUntilAddress to the target, so waiting on it would never end.
                    ThrowIfFlushFailedBelow(newBeginAddress);

                    // Disposal permanently signals flushEvent, so the wait below would stop blocking and no
                    // further flush can advance FlushedUntilAddress; stop waiting rather than spin.
                    if (IsDisposed)
                        break;

                    if (++spins < Constants.kFlushSpinCount)
                    {
                        _ = Thread.Yield();
                        continue;
                    }
                    try
                    {
                        epoch.Suspend();
                        localFlushEvent.Wait();
                    }
                    finally
                    {
                        epoch.Resume();
                    }
                    localFlushEvent = flushEvent;
                }
            }

            // Checked on every exit from the wait above, including the flush-completed break and the noFlush path,
            // because the hazard is disposal rather than how we got here. The head shift below is uncapped (unlike
            // ShiftHeadAddress, which clamps to FlushedUntilAddress), and its OnPagesClosed would free pages
            // concurrently with the teardown Dispose is already performing. BeginAddress and ReadOnlyAddress are
            // published by this point; the remaining head shift and truncate are teardown work Dispose does itself.
            if (IsDisposed)
                return;

            // Then shift head address
            var h = MonotonicUpdate(ref HeadAddress, newBeginAddress, out _);
            if (h || truncateLog)
            {
                epoch.BumpCurrentEpoch(() =>
                {
                    if (h)
                        OnPagesClosed(newBeginAddress);
                    if (truncateLog)
                        TruncateUntilAddress(newBeginAddress, requestResetCount);
                });
            }
        }

        /// <summary>Find the head address cutoff on a page for partial object loading. Only implemented by ObjectAllocator.</summary>
        internal virtual long FindHeadAddressCutoffOnPage(int page, long untilAddress, long totalPageObjectSize, int numPagesBelowCurrentPage, long remainingBudget, int checkpointVersion, out int numPagesBelowToEvict)
        {
            numPagesBelowToEvict = 0;
            return GetFirstValidLogicalAddressOnPage(page);
        }

        /// <summary>Invokes eviction observer if set and then frees the page.</summary>
        internal void EvictPageForRecovery(int page)
        {
            var start = GetLogicalAddressOfStartOfPage(page);
            var end = GetLogicalAddressOfStartOfPage(page + 1);

            var source = IsReadCache ? EvictionSource.ReadCache : EvictionSource.MainLog;

            // Per-record eviction walk handles internal heap accounting (key + value via
            // logSizeTracker) and optionally notifies the application via OnEvict; it returns at once when it has nothing to do. isRecovery: true
            // so that pages whose object load was deferred (empty ObjectIdMap, un-deserialized object/overflow slots) are skipped.
            _wrapper.EvictRecordsInRange(start, end, source, isRecovery: true);
            if (onEvictionObserver is not null)
            {
                MemoryPageScan(start, end, onEvictionObserver);
            }

            _wrapper.FreePage(page);
        }

        /// <summary>
        /// Action to be performed when pages move into the immutable region.
        /// Seal: make sure there are no longer any threads writing to the page
        /// Flush: send page to secondary store
        /// </summary>
        internal virtual void OnPagesMarkedReadOnly(long newSafeReadOnlyAddress, bool noFlush = false)
        {
            if (MonotonicUpdate(ref SafeReadOnlyAddress, newSafeReadOnlyAddress, out var oldSafeReadOnlyAddress))
            {
                try
                {
                    // Debug.WriteLine("SafeReadOnly shifted from {0:X} to {1:X}", oldSafeReadOnlyAddress, newSafeReadOnlyAddress);
                    if (onReadOnlyObserver != null)
                    {
                        // This scan does not need a store because it does not lock; it is epoch-protected so by the time it runs no current thread
                        // will have seen a record below the new ReadOnlyAddress as "in mutable region".
                        using var iter = Scan(store: null, oldSafeReadOnlyAddress, newSafeReadOnlyAddress, DiskScanBufferingMode.NoBuffering);
                        onReadOnlyObserver?.OnNext(iter);
                    }
                    AsyncFlushPagesForReadOnly(oldSafeReadOnlyAddress, newSafeReadOnlyAddress, noFlush);
                }
                catch (Exception ex)
                {
                    // SafeReadOnlyAddress has passed a range that may not be flushed, and FlushedUntilAddress cannot pass an unflushed
                    // range, so the log would stall silently. Crash instead: a dump is the only practical way to diagnose this.
                    FailFastOnWorkerException($"OnPagesMarkedReadOnly failed; allocator state is unrecoverable. Range [{oldSafeReadOnlyAddress}, {newSafeReadOnlyAddress}) "
                        + $"may not be flushed. FlushedUntilAddress={FlushedUntilAddress}", ex);
                }
            }
        }

        /// <summary>Action to be performed when all threads have agreed that a page range is closed.</summary>
        private void OnPagesClosed(long newSafeHeadAddress)
        {
            Debug.Assert(newSafeHeadAddress > 0);
            if (MonotonicUpdate(ref SafeHeadAddress, newSafeHeadAddress, out _ /*oldSafeHeadAddress*/))
            {
                // This thread is responsible for [oldSafeHeadAddress -> newSafeHeadAddress]
                while (true)
                {
                    var _ongoingCloseUntilAddress = OngoingCloseUntilAddress;

                    // If we are closing in the middle of an ongoing OPCWorker loop, exit.
                    if (_ongoingCloseUntilAddress >= newSafeHeadAddress)
                        break;

                    // We'll continue the loop if we fail the CAS here; that means another thread extended the Ongoing range.
                    if (Interlocked.CompareExchange(ref OngoingCloseUntilAddress, newSafeHeadAddress, _ongoingCloseUntilAddress) == _ongoingCloseUntilAddress)
                    {
                        // If _ongoingCloseUntilAddress != 0 then another thread is runnning the OPCWorker loop and will see the OngoingCloseUntilAddress increment to
                        // include newSafeHeadAddress so we are done here. Otherwise, this thread is responsible for closing [ClosedUntilAddress -> newSafeHeadAddress]
                        // and any other ranges that OngoingCloseUntilAddress is incremented to, and we are done here when that concludes.
                        if (_ongoingCloseUntilAddress == 0)
                            OnPagesClosedWorker();
                        return;
                    }
                    _ = Thread.Yield();
                }
            }
        }

        private void OnPagesClosedWorker()
        {
            try
            {
                OnPagesClosedWorkerCore();
            }
            catch (Exception ex)
            {
                // Page closing cannot resume after a failure here, so the log would stall silently. Crash instead: a dump is the
                // only practical way to diagnose this.
                FailFastOnWorkerException(
                    $"OnPagesClosedWorker failed; allocator state is unrecoverable. ClosedUntilAddress={ClosedUntilAddress}, OngoingCloseUntilAddress={OngoingCloseUntilAddress}", ex);
            }
        }

        /// <summary>
        /// Terminates the process for an exception that escapes a page flush or close. These run in epoch drains on whichever thread
        /// drains them, and the log cannot advance past the range they failed on.
        /// </summary>
        /// <param name="state">The failed operation and the allocator state it leaves.</param>
        /// <param name="ex">The exception.</param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private protected static void FailFastOnWorkerException(string state, Exception ex)
        {
            // Exception.ToString() is virtual, so an application exception can throw while formatting itself. FailFast formats the
            // exception it is given and throws instead of terminating if that throws, so such an exception is reported by type only.
            var exceptionType = ex.GetType().FullName ?? ex.GetType().Name;
            string exceptionDetails;
            var reportedException = ex;
            try
            {
                exceptionDetails = ex.ToString() ?? exceptionType;
            }
            catch (Exception formatException)
            {
                exceptionDetails = $"{exceptionType}; its ToString() threw {formatException.GetType().FullName}";
                reportedException = null;
            }

            Environment.FailFast($"{state}{Environment.NewLine}Caught exception:{Environment.NewLine}{exceptionDetails}", reportedException);
        }

        private void OnPagesClosedWorkerCore()
        {
            while (true)
            {
                var closeStartAddress = ClosedUntilAddress;
                var closeEndAddress = OngoingCloseUntilAddress;

                if (EvictCallback is not null)
                    EvictCallback(closeStartAddress, closeEndAddress);

                // Process a page (possibly fragment) at a time.
                for (var closePageAddress = GetAddressOfStartOfPageOfAddress(closeStartAddress); closePageAddress < closeEndAddress; closePageAddress += PageSize)
                {
                    // Get the range on this page: the start may be 0 or greater, and the end may be end-of-page or less.
                    var start = closeStartAddress > closePageAddress ? closeStartAddress : closePageAddress;
                    var end = closeEndAddress < closePageAddress + PageSize ? closeEndAddress : closePageAddress + PageSize;

                    // Legacy observer path — skip if the observer IS the logSizeTracker, since
                    // EvictRecordsInRange below already handles heap accounting via logSizeTracker.
                    if (onEvictionObserver is not null)
                        MemoryPageScan(start, end, onEvictionObserver);

                    // Per-record eviction walk: handles internal heap-size accounting (key overflow
                    // and value heap via logSizeTracker) and optionally notifies the application
                    // via OnEvict for app-level cleanup. It also runs any deferred disposal still marked
                    // on the page. It returns at once when it has none of these to do.
                    var evictSource = IsReadCache ? EvictionSource.ReadCache : EvictionSource.MainLog;
                    _wrapper.EvictRecordsInRange(start, end, evictSource, isRecovery: false);

                    // If we are using a null storage device, we must also shift BeginAddress (leave it in-memory)
                    if (IsNullDevice)
                        _ = MonotonicUpdate(ref BeginAddress, end, out _);

                    // If the end of the closing range is at the end of the page, free the page
                    if (end == closePageAddress + PageSize)
                        _wrapper.FreePage((int)GetPage(closePageAddress));

                    _ = MonotonicUpdate(ref ClosedUntilAddress, end, out _);
                }

                // End if we have exhausted co-operative work. This includes the case where OngoingCloseUntilAddress and closeEndAddress are already 0.
                if (Interlocked.CompareExchange(ref OngoingCloseUntilAddress, 0, closeEndAddress) == closeEndAddress)
                    break;
                _ = Thread.Yield();
            }
        }

        private void DebugPrintAddresses()
        {
            var _begin = BeginAddress;
            var _closedUntil = ClosedUntilAddress;
            var _safehead = SafeHeadAddress;
            var _head = HeadAddress;
            var _flush = FlushedUntilAddress;
            var _safereadonly = SafeReadOnlyAddress;
            var _readonly = ReadOnlyAddress;
            var _tail = GetTailAddress();

            Console.WriteLine("BeginAddress: {0}.{1}", GetPage(_begin), GetOffsetOnPage(_begin));
            Console.WriteLine("ClosedUntilAddress: {0}.{1}", GetPage(_closedUntil), GetOffsetOnPage(_closedUntil));
            Console.WriteLine("SafeHead: {0}.{1}", GetPage(_safehead), GetOffsetOnPage(_safehead));
            Console.WriteLine("Head: {0}.{1}", GetPage(_head), GetOffsetOnPage(_head));
            Console.WriteLine("FlushedUntil: {0}.{1}", GetPage(_flush), GetOffsetOnPage(_flush));
            Console.WriteLine("SafeReadOnly: {0}.{1}", GetPage(_safereadonly), GetOffsetOnPage(_safereadonly));
            Console.WriteLine("ReadOnly: {0}.{1}", GetPage(_readonly), GetOffsetOnPage(_readonly));
            Console.WriteLine("Tail: {0}.{1}", GetPage(_tail), GetOffsetOnPage(_tail));
        }

        /// <summary>
        /// Tries to shift head address to specified value
        /// </summary>
        /// <param name="desiredHeadAddress"></param>
        public long ShiftHeadAddress(long desiredHeadAddress)
        {
            long newHeadAddress;
            bool updated;
            var coordination = IsNullDevice ? Volatile.Read(ref snapshotFlushCoordination) : null;
            if (coordination is null || coordination.IsClosed)
            {
                // Real devices need no Snapshot lock: FlushedUntilAddress already carries the watermark restriction
                // into this HeadAddress cap. NullDevice uses the lock only while nonterminal coordination is installed.
                var currentFlushedUntilAddress = FlushedUntilAddress;
                newHeadAddress = desiredHeadAddress;
                if (newHeadAddress > currentFlushedUntilAddress)
                    newHeadAddress = currentFlushedUntilAddress;
                updated = MonotonicUpdate(ref HeadAddress, newHeadAddress, out _);
            }
            else
            {
                lock (snapshotFlushSync)
                {
                    // PREPARE publishes coordination before its epoch barrier and WAIT_FLUSH arms it only after that
                    // barrier. Thus a no-coordination fast-path shift completes before a newly published gate can arm.
                    var currentFlushedUntilAddress = FlushedUntilAddress;
                    newHeadAddress = CapHeadAddressForSnapshot(desiredHeadAddress);
                    if (newHeadAddress > currentFlushedUntilAddress)
                        newHeadAddress = currentFlushedUntilAddress;
                    updated = MonotonicUpdate(ref HeadAddress, newHeadAddress, out _);
                }
            }

            if (updated)
            {
                // Debug.WriteLine("Allocate: Moving head offset from {0:X} to {1:X}", oldHeadAddress, newHeadAddress);
                epoch.BumpCurrentEpoch(() => OnPagesClosed(newHeadAddress));
            }

            return newHeadAddress;
        }

        /// <summary>
        /// Every async flush callback tries to update the flushed until address to the latest value possible, draining any
        /// deferred disposals the shift makes eligible before returning.
        /// </summary>
        /// <remarks>Only for a flush that writes nothing -- a NullDevice main log, a noFlush shift, or a range below BeginAddress -- which
        /// completes here, on the thread that issues it: that thread runs an epoch action and holds the epoch, so it may drain inline. A device
        /// write's completion hands its drain to the allocator's drain worker instead; see <see cref="AsyncFlushPageCallback"/>.</remarks>
        protected void ShiftFlushedUntilAddress()
        {
            ShiftFlushedUntilAddress(out var drainFromAddress, out var drainUntilAddress);
            _wrapper.DrainDeferredDisposes(drainFromAddress, drainUntilAddress);
        }

        /// <summary>
        /// Every async flush callback tries to update the flushed until address to the latest value possible
        /// TODO: Is there a better way to do this with enabling fine-grained addresses (not necessarily at page boundaries)?
        /// </summary>
        /// <param name="drainFromAddress">Start of the range whose deferred disposals the caller must drain</param>
        /// <param name="drainUntilAddress">End of that range; not greater than <paramref name="drainFromAddress"/> when there is nothing to drain</param>
        protected void ShiftFlushedUntilAddress(out long drainFromAddress, out long drainUntilAddress)
        {
            drainFromAddress = drainUntilAddress = 0;

            var currentFlushedUntilAddress = FlushedUntilAddress;
            var page = GetPage(currentFlushedUntilAddress);

            var update = false;
            var pageLastFlushedAddress = PageStatusIndicator[page % BufferSize].LastFlushedUntilAddress;
            while (pageLastFlushedAddress >= currentFlushedUntilAddress && currentFlushedUntilAddress >= GetLogicalAddressOfStartOfPage(page))
            {
                currentFlushedUntilAddress = pageLastFlushedAddress;
                update = true;
                page++;
                pageLastFlushedAddress = PageStatusIndicator[page % BufferSize].LastFlushedUntilAddress;
            }

            if (update)
            {
                // Anything here must be valid flushes because error flushes do not set LastFlushedUntilAddress, which
                // prevents future ranges from being marked as flushed
                if (MonotonicUpdate(ref FlushedUntilAddress, currentFlushedUntilAddress, out long oldFlushedUntilAddress))
                {
                    FlushCallback?.Invoke(
                        new CommitInfo
                        {
                            FromAddress = oldFlushedUntilAddress,
                            UntilAddress = currentFlushedUntilAddress,
                            ErrorCode = 0
                        });

                    flushEvent.Set();

                    if ((oldFlushedUntilAddress < notifyFlushedUntilAddress) && (currentFlushedUntilAddress >= notifyFlushedUntilAddress))
                        _ = notifyFlushedUntilAddressTcs?.TrySetResult(true);

                    // A deleted record whose disposal was declined while frozen becomes disposable once no flush can read it from the live
                    // page. On a real main-log device that also ends a checkpoint's hold on it, because the Snapshot flush completes a page
                    // before the page's ReadOnly flush can. This delta is that range,
                    // and it is contiguous by construction because FlushedUntilAddress advances only over completed writes -- unlike
                    // anything page-scoped, which cannot be sound when a page is flushed in fragments that are neither tracked nor
                    // coalesced, so a callback cannot tell whether it holds the last one. A later flush that rewrites the sector holding
                    // FlushedUntilAddress takes the bytes below it from a copy, not the live page, so the range ends exactly here.
                    // The successful MonotonicUpdate is what makes concurrent flush completions take disjoint ranges. A mark made below
                    // FlushedUntilAddress after the drain has read its page is disposed by the operation that made it. The caller hands the
                    // range to the drain: a device write's completion schedules it on the drain worker, which takes the epoch so this thread
                    // need not, and it is never in front of the next chained flush.
                    drainFromAddress = oldFlushedUntilAddress;
                    drainUntilAddress = currentFlushedUntilAddress;
                }
            }

            if (!errorList.Empty)
            {
                var info = errorList.GetEarliestError();
                if (info.FromAddress == FlushedUntilAddress)
                {
                    // All requests before error range has finished successfully -- this is the earliest error and we can invoke callback on it.
                    FlushCallback?.Invoke(info);
                }

                // Wake anyone parked on flushEvent. A failed flush never advances FlushedUntilAddress, so the success path above --
                // and its Set() -- is skipped; without this a waiter sleeps until some unrelated flush happens to signal, or forever.
                // Waiters re-check errorList on wake and throw, so this only makes the failure observable promptly.
                flushEvent.Set();
            }
        }

        /// <summary>Address for notification of flushed-until</summary>
        public long notifyFlushedUntilAddress;

        /// <summary>TaskCompletionSource for notification of flushed-until</summary>
        public TaskCompletionSource<bool> notifyFlushedUntilAddressTcs;

        /// <summary>Reset for recovery</summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        protected internal virtual void RecoveryReset(long tailAddress, long headAddress, long beginAddress, long readonlyAddress)
        {
            var tailPage = GetPage(tailAddress);
            var offsetInPage = GetOffsetOnPage(tailAddress);
            TailPageOffset.Page = tailPage;
            TailPageOffset.Offset = (int)offsetInPage;
            // Sometimes the tailAddress calculation ends on a page boundary and this gets into the RecoveryInfo.
            // Don't change GetTailAddress() as that may affect other calculations; instead, ensure it's set correctly here.
            if (pageHeaderSize > 0 && TailPageOffset.Offset == 0)
                TailPageOffset.Offset = pageHeaderSize;

            // Allocate the current page and the next page (the allocate-ahead invariant) if necessary.
            AllocateCurrentAndNextPage(TailPageOffset.Page);
            EnsureTailPagePopulated(TailPageOffset.Page);

            BeginAddress = beginAddress;
            HeadAddress = headAddress;
            SafeHeadAddress = headAddress;
            ClosedUntilAddress = headAddress;
            FlushedUntilAddress = readonlyAddress;
            ReadOnlyAddress = readonlyAddress;
            SafeReadOnlyAddress = readonlyAddress;

            // The first flush after recovery starts at readonlyAddress, usually mid-sector. It has no image of the durable bytes below its start,
            // and the resident copy of them may have changed in memory before it runs, so it reads them back from the device.
            ClearPartialSectorImages();

            // for the last page which contains tailoffset, it must be open
            var pageIndex = GetPageIndexForAddress(tailAddress);

            // clear the last page starting from tail address
            ClearPage(pageIndex, (int)GetOffsetOnPage(tailAddress));

            // Printing debug info
            logger?.LogInformation("******* Recovered HybridLog Stats *******");
            logger?.LogInformation("Head Address: {HeadAddress}", HeadAddress);
            logger?.LogInformation("Safe Head Address: {SafeHeadAddress}", SafeHeadAddress);
            logger?.LogInformation("ReadOnly Address: {ReadOnlyAddress}", ReadOnlyAddress);
            logger?.LogInformation("Safe ReadOnly Address: {SafeReadOnlyAddress}", SafeReadOnlyAddress);
            logger?.LogInformation("Tail Address: {tailAddress}", tailAddress);
        }

        /// <summary>Read a main log record to <see cref="SectorAlignedMemory"/> - used for RUMD operations.</summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal void AsyncReadRecordToMemory(long fromLogicalAddress, int numBytes, DeviceIOCompletionCallback callback, ref AsyncIOContext context)
        {
            context.record = GetAndPopulateReadBuffer(fromLogicalAddress, numBytes, out var alignedFileOffset, out var alignedReadLength);
            // The AsyncIOContext is itself the object-context handed to the device; it is carried back to
            // the completion callback and (for async ops) on to the run thread via readyResponses.
            device.ReadAsync(alignedFileOffset, (IntPtr)context.record.aligned_pointer, alignedReadLength, callback, context);
        }

        /// <summary>Read inline blittable record to <see cref="SectorAlignedMemory"/> - simple read context version. Used by TsavoriteLog.</summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal void AsyncReadBlittableRecordToMemory(long fromLogicalAddress, int numBytes, DeviceIOCompletionCallback callback, ref SimpleReadContext context)
        {
            context.record = GetAndPopulateReadBuffer(fromLogicalAddress, numBytes, out var alignedReadStart, out var alignedReadLength);
            device.ReadAsync(alignedReadStart, (IntPtr)context.record.aligned_pointer, alignedReadLength, callback, context);
        }

        private SectorAlignedMemory GetAndPopulateReadBuffer(long fromLogicalAddress, int numBytes, out ulong alignedReadStart, out uint alignedReadLength)
        {
            ComputeAlignedReadExtent(fromLogicalAddress, numBytes, out alignedReadStart, out alignedReadLength, out var validOffset);

            // Rent the read-destination buffer with clearOnReturn=false: the device read
            // will fully overwrite [aligned_pointer .. aligned_pointer + alignedReadLength)
            // and downstream consumers bound their access by valid_offset / available_bytes,
            // so the historical Array.Clear on Return is pure waste here (~4-8 KB of memory
            // bandwidth per pending read).
            var record = bufferPool.Get((int)alignedReadLength, clearOnReturn: false);
            record.valid_offset = validOffset;
            record.available_bytes = (int)alignedReadLength - validOffset;
            record.required_bytes = numBytes;
            return record;
        }

        /// <summary>
        /// Translate a logical address and byte count into the sector-aligned device read that covers them.
        /// </summary>
        /// <remarks>
        /// Separated from <see cref="GetAndPopulateReadBuffer"/> so a caller that reads into a buffer it already owns
        /// can reuse the translation without renting one from <see cref="bufferPool"/>.
        /// </remarks>
        /// <param name="fromLogicalAddress">Logical address of the first byte wanted.</param>
        /// <param name="numBytes">Number of bytes wanted from <paramref name="fromLogicalAddress"/>.</param>
        /// <param name="alignedReadStart">Sector-aligned device offset to read from.</param>
        /// <param name="alignedReadLength">Sector-aligned length to read, clamped so it cannot cross the page end.</param>
        /// <param name="validOffset">Offset within the read at which <paramref name="fromLogicalAddress"/> lands.</param>
        internal void ComputeAlignedReadExtent(long fromLogicalAddress, int numBytes, out ulong alignedReadStart, out uint alignedReadLength, out int validOffset)
        {
            var readStart = (ulong)(GetFileOffsetOfPage(GetPage(fromLogicalAddress)) + GetOffsetOnPage(fromLogicalAddress));
            alignedReadStart = (ulong)RoundDown((long)readStart, sectorSize);
            var alignedReadEnd = (ulong)RoundUp((long)readStart + numBytes, sectorSize);
            alignedReadLength = (uint)(alignedReadEnd - alignedReadStart);

            // Records never span page boundaries (HandlePageOverflow guarantees this), but the
            // sector-aligned read window above can over-extend past the page-end on records near
            // the end of a page. When the device segment size is a multiple of the page size
            // (e.g. 4MB pages, 1GB segments — the Garnet default), an over-extended read at the
            // last page of a segment also crosses the device's segment boundary; native devices
            // that implement segmented files (FileSystemSegmentedFile in NativeStorageDevice)
            // reject such reads with IOError and the engine spins retrying the same address
            // forever. Clamp the read length so it never crosses page-end. pageEnd is
            // sector-aligned (PageSizeBits >= SectorSize), so the clamped length stays
            // sector-aligned.
            var pageEndInFile = (ulong)GetFileOffsetOfPage(GetPage(fromLogicalAddress) + 1);
            if (alignedReadStart + alignedReadLength > pageEndInFile)
                alignedReadLength = (uint)(pageEndInFile - alignedReadStart);

            validOffset = (int)(readStart - alignedReadStart);
        }

        /// <summary>Read pages from specified device(s) for recovery, with no output of the countdown event (but it is still created in the
        ///     <see cref="PageAsyncReadResult{TContext}"/> and thus must be Dispose()d).</summary>
        internal void AsyncReadPagesForRecovery<TContext>(int readPageStart, int numPages, long untilAddress, TContext context,
            int devicePageOffset = 0, IDevice logDevice = null, RecoveryPhase recoveryPhase = RecoveryPhase.Pass1,
            long mergeFromAddress = -1)
            => AsyncReadPagesForRecovery(readPageStart, numPages, untilAddress, context, out _, devicePageOffset, logDevice,
                recoveryPhase, mergeFromAddress);

        /// <summary>Read pages from specified device for recovery, returning the countdown event</summary>
        /// <typeparam name="TContext">The type of <paramref name="context"/></typeparam>
        /// <param name="readPageStart">The first page to read</param>
        /// <param name="numPages">The number of pages to read</param>
        /// <param name="untilAddress">The end of the data to read; the page holding it is read only up to it, rounded up to a sector</param>
        /// <param name="context">The context passed to the read completion callback</param>
        /// <param name="completed">Outputs the countdown event for the page reads; see <see cref="PageAsyncReadResult{TContext}.handle"/></param>
        /// <param name="devicePageOffset">For a snapshot <paramref name="logDevice"/>, the page at its offset 0</param>
        /// <param name="logDevice">The snapshot device to read from; null for the main log device</param>
        /// <param name="recoveryPhase">The recovery phase of the read</param>
        /// <param name="mergeFromAddress">For a <see cref="RecoveryPhase.Pass1"/> read of the snapshot file, the address from which the snapshot's copy of
        ///     its page replaces the resident main-log page; the page's bytes below it are kept, including those of its sector. -1 to read whole pages.</param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private void AsyncReadPagesForRecovery<TContext>(int readPageStart, int numPages, long untilAddress, TContext context,
            out CountdownEvent completed, int devicePageOffset = 0, IDevice logDevice = null,
            RecoveryPhase recoveryPhase = RecoveryPhase.Pass1, long mergeFromAddress = -1)
        {
            var usedDevice = logDevice ?? this.device;
            var mergePage = mergeFromAddress >= 0 ? GetPage(mergeFromAddress) : -1;
            Debug.Assert(mergeFromAddress < 0 || recoveryPhase == RecoveryPhase.Pass1,
                "Snapshot suffix merge is performed during recovery Pass 1");
            var recoveryStatus = context as RecoveryStatus;

            completed = new CountdownEvent(numPages);
            for (int readPage = readPageStart; readPage < (readPageStart + numPages); readPage++)
            {
                var pageIndex = readPage % BufferSize;
                var mergeSnapshotSuffix = readPage == mergePage;
                if (!IsAllocated(pageIndex))
                {
                    if (mergeSnapshotSuffix && GetOffsetOnPage(mergeFromAddress) > 0)
                        throw new TsavoriteException($"Cannot merge snapshot suffix at {mergeFromAddress}: main-log page {readPage} is not resident");
                    _wrapper.AllocatePage(pageIndex);
                }
                else if (!mergeSnapshotSuffix)
                    ClearPage(readPage, offset: 0);

                var asyncResult = new PageAsyncReadResult<TContext>()
                {
                    page = readPage,
                    devicePageOffset = devicePageOffset,
                    context = context,
                    handle = completed,
                    maxAddressOffsetOnPage = PageSize,
                    recoveryPhase = recoveryPhase
                };

                var offsetInFile = (ulong)GetFileOffsetOfPage(readPage);
                var readLength = (uint)AlignedPageSizeBytes;
                long adjustedUntilAddress = GetFileOffsetOfPage(GetPage(untilAddress)) + GetOffsetOnPage(untilAddress);

                if (adjustedUntilAddress > 0 && ((adjustedUntilAddress - (long)offsetInFile) < PageSize))
                {
                    readLength = (uint)(adjustedUntilAddress - (long)offsetInFile);
                    asyncResult.maxAddressOffsetOnPage = readLength;
                    readLength = (uint)((readLength + (sectorSize - 1)) & ~(sectorSize - 1));
                }

                // If device != null then it is the snapshot file device. In that case we may have an offset into it due to FlushedUntilAddress
                // having advanced; see Recovery.cs:RecoverHybridLog.
                if (logDevice != null)
                    offsetInFile = (ulong)GetFileOffsetOfPage(readPage - devicePageOffset);

                var destinationPtr = (IntPtr)pagePointers[pageIndex];
                if (mergeSnapshotSuffix)
                {
                    var mergeOffset = GetOffsetOnPage(mergeFromAddress);
                    var alignedMergeOffset = RoundDown(mergeOffset, sectorSize);
                    var prefixLength = (int)(mergeOffset - alignedMergeOffset);
                    if (prefixLength > 0)
                    {
                        var preservedPrefix = bufferPool.Get(sectorSize, clearOnReturn: false);
                        new ReadOnlySpan<byte>((byte*)destinationPtr + alignedMergeOffset, prefixLength)
                            .CopyTo(preservedPrefix.TotalValidSpan);
                        asyncResult.preservedPagePrefix = preservedPrefix;
                        asyncResult.preservedPagePrefixDestination = destinationPtr + (int)alignedMergeOffset;
                        asyncResult.preservedPagePrefixLength = prefixLength;
                    }

                    offsetInFile += (ulong)alignedMergeOffset;
                    destinationPtr += (int)alignedMergeOffset;
                    readLength -= (uint)alignedMergeOffset;
                }

                asyncResult.destinationPtr = destinationPtr;

                // Call the overridden ReadAsync for the derived allocator class
                recoveryStatus?.BeginIO();
                try
                {
                    ReadAsync(offsetInFile, destinationPtr, readLength, AsyncReadPagesForRecoveryCallback, asyncResult, usedDevice);
                }
                catch
                {
                    // A submit that throws runs no callback, unless the device ran it synchronously first; retire the read once either way.
                    if (asyncResult.TryClaimRecoveryIORetirement())
                        recoveryStatus?.EndIO();
                    asyncResult.Free();
                    throw;
                }
            }
        }

        /// <summary>
        /// Flush page range to disk. Called when all threads have agreed that a page range is sealed.
        /// </summary>
        /// <remarks>
        /// This is called synchronously from OnPagesMarkedReadOnly to kick off a flush sequence of (possibly multiple and/or partial) pages.
        /// </remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal virtual void AsyncFlushPagesForReadOnly(long fromAddress, long untilAddress, bool noFlush = false)
        {
            // This is the base implementation, used by TsavoriteLog and SpanByteAllocator; it is overridden by ObjectAllocatorImpl to handle object log flushes.
            GetFlushPageRange(fromAddress, untilAddress, out var startPage, out var numPages);

            // Write each page (or partial page) in the range.
            for (var flushPage = startPage; flushPage < (startPage + numPages); flushPage++)
            {
                if (!PrepareFlushAsyncResult(fromAddress, untilAddress, noFlush, flushPage, out var asyncResult))
                    continue;

                // If there are partial pages, we need to wait until the ongoing prior adjacent flush is completed to ensure correctness; otherwise, given
                // that we write in multiples of sector size, if the adjacent fragments do not end/start on sector alignment there may be a race where the
                // final sector in the prior fragment (which is incomplete) overwrites the same sector (which was completed) in the next adjacent fragment.
                // To accomplish this we use PendingFlush and AsyncFlushPageCallback chains to the next fragment in the sequence. TsavoriteLog in particular
                // does fine-grained flushing and this is critical for its performance and correctness.
                var index = GetPageIndexForAddress(asyncResult.fromAddress);
                if (GetOffsetOnPage(asyncResult.fromAddress) > 0)
                {
                    // Try to merge request with existing adjacent (earlier) pending requests (these have not yet begun or they would not be in the queue).
                    while (PendingFlush[index].RemovePreviousAdjacent(asyncResult.fromAddress, out var existingRequest))
                        asyncResult.fromAddress = existingRequest.fromAddress;

                    // Enqueue the (possibly merged) new work item into the queue.
                    PendingFlush[index].Add(asyncResult);

                    // Perform work from shared queue if possible: When a flush completes it updates FlushedUntilAddress. If there is an item in the shared
                    // queue that starts at FlushedUntilAddress, it can now be flushed. Flush callbacks will RemoveNextAdjacent(FlushedUntilAddress, ...)
                    // to continue the chain of flushes until the queue is empty. This will issue a write that completes in the background as we move to the
                    // next adjacent chunk (or page if this is the last chunk on the current page).
                    if (PendingFlush[index].RemoveNextAdjacent(FlushedUntilAddress, out PageAsyncFlushResult<Empty> request))
                        WriteAsync(GetPage(request.fromAddress), AsyncFlushPageCallback, request);  // Call the overridden WriteAsync for the derived allocator class
                    continue;
                }

                // This is the start of a possibly partial page range; if partial, there may be elements in the PendingFlush array for this index.
                // The flush will issue a write that completes in the background as we move to the next range to flush; if this was a partial range
                // then the PendingFlush list will be drained via chained WriteAsync in the callbacks.
                WriteAsync(flushPage, AsyncFlushPageCallback, asyncResult);                     // Call the overridden WriteAsync for the derived allocator class
            }
        }

        private protected void GetFlushPageRange(long fromAddress, long untilAddress, out int startPage, out int numPages)
        {
            startPage = GetPage(fromAddress);
            var endPage = GetPage(untilAddress);
            numPages = endPage - startPage;

            // Extra (partial) page being flushed
            if (GetOffsetOnPage(untilAddress) > 0)
                numPages++;
        }

        private protected bool PrepareFlushAsyncResult(long fromAddress, long untilAddress, bool noFlush, int flushPage, out PageAsyncFlushResult<Empty> asyncResult)
        {
            // Default to writing the full page.
            var pageStartAddress = GetLogicalAddressOfStartOfPage(flushPage);
            var pageEndAddress = GetLogicalAddressOfStartOfPage(flushPage + 1);

            asyncResult = new PageAsyncFlushResult<Empty>
            {
                page = flushPage,
                count = 1,
                partial = false,
                fromAddress = pageStartAddress,
                untilAddress = pageEndAddress
            };

            // If either fromAddress or untilAddress is in the middle of the page, this will be a partial page flush.
            asyncResult.partial = ((fromAddress > pageStartAddress) && (fromAddress < pageEndAddress))
                                || ((untilAddress > pageStartAddress) && (untilAddress < pageEndAddress));
            if (asyncResult.partial)
            {
                if (untilAddress < pageEndAddress)
                    asyncResult.untilAddress = untilAddress;
                if (fromAddress > pageStartAddress)
                    asyncResult.fromAddress = fromAddress;
            }

            // We skip if either of the following, and need to check both.
            var skip = false;
            if (asyncResult.untilAddress <= BeginAddress)
            {
                // Short circuit as no flush needed; just advance the flushed until address to BeginAddress.
                _ = MonotonicUpdate(ref PageStatusIndicator[flushPage % BufferSize].LastFlushedUntilAddress, BeginAddress, out _);
                ShiftFlushedUntilAddress();
                skip = true;
            }

            if (IsNullDevice || noFlush)
            {
                // Short circuit as no flush needed; just advance the flushed until address to untilAddress.
                _ = MonotonicUpdate(ref PageStatusIndicator[flushPage % BufferSize].LastFlushedUntilAddress, asyncResult.untilAddress, out _);
                ShiftFlushedUntilAddress();
                skip = true;
            }

            return !skip;
        }

        /// <summary>
        /// Flush pages asynchronously for recovery (such as when we have invalidated v+1 records, or when replaying snapshot pages into the main log).
        /// </summary>
        /// <param name="scanFromAddress">The lowest address being flushed on <paramref name="flushPageStart"/></param>
        /// <param name="flushPageStart">First page to flush</param>
        /// <param name="numPages">Number of pages to flush</param>
        /// <param name="callback">Flush completion callback</param>
        /// <param name="context">Callback context</param>
        /// <param name="checkpointVersion">The checkpoint metadata version being recovered; selects the downlevel-vs-current object-log record decode
        ///     for the records being flushed.</param>
        /// <param name="snapshotObjectLogDevice">For the snapshot-replay flush, the snapshot object-log device whose object bytes (for records at/above
        ///     <paramref name="formerFlushedUntilAddress"/>) are copied into the main object log during the flush; recovery has opened the snapshot
        ///     object log over it. Null for non-object or hybrid-log-only flushes.</param>
        /// <param name="formerFlushedUntilAddress">The former FlushedUntilAddress (hybrid-log/snapshot boundary); records at/above it have their objects copied.</param>
        /// <param name="untilAddress">Exclusive end of the flush; a page that contains it is flushed only up to it.</param>
        public void AsyncFlushPagesForRecovery<TContext>(long scanFromAddress, int flushPageStart, int numPages, DeviceIOCompletionCallback callback, TContext context,
            int checkpointVersion, IDevice snapshotObjectLogDevice = null, long formerFlushedUntilAddress = long.MaxValue, long untilAddress = long.MaxValue)
        {
            Debug.Assert(scanFromAddress < GetLogicalAddressOfStartOfPage(flushPageStart + 1), $"scanFromAddress ({scanFromAddress}) must be on flushPageStart ({flushPageStart})");

            // Copying snapshot object bytes into the main object log, or up-converting a downlevel object log by re-serializing each record in the
            // current format, writes object bytes; the hybrid-log region writes none.
            var snapshotObjectLog = snapshotObjectLogDevice is null ? null : GetRecoverySnapshotObjectLog(snapshotObjectLogDevice);
            var destinationObjectLog = snapshotObjectLogDevice is not null || IsUpgradingObjectLog ? RecoveryFlushObjectLog : null;
            var recoveryStatus = context as RecoveryStatus;
            for (var flushPage = flushPageStart; flushPage < (flushPageStart + numPages); flushPage++)
            {
                var pageStartAddress = GetLogicalAddressOfStartOfPage(flushPage);
                var pageEndAddress = GetLogicalAddressOfStartOfPage(flushPage + 1);
                var flushFromAddress = Math.Max(scanFromAddress, pageStartAddress);
                var flushUntilAddress = Math.Min(untilAddress, pageEndAddress);

                var asyncResult = new PageAsyncFlushResult<TContext>()
                {
                    page = flushPage,
                    context = context,
                    count = 1,
                    // A recovery flush starts at scanFromAddress, which may be mid-page at the first record past the PageHeader.
                    // In that case it is a front-partial flush: the write length is derived from untilAddress rather than a full
                    // page, and the PageHeader is re-included when the page is written. It is back-partial when untilAddress ends
                    // inside the page. The snapshot/hybrid-log boundary that selects which records copy their objects is carried
                    // separately via formerFlushedUntilAddress.
                    partial = flushFromAddress > pageStartAddress || flushUntilAddress < pageEndAddress,
                    fromAddress = flushFromAddress,
                    untilAddress = flushUntilAddress,
                    flushRequestState = FlushRequestState.Recovery,
                    objectLog = destinationObjectLog,
                    recoverySnapshotObjectLog = snapshotObjectLog,
                    recoveryFormerFlushedUntilAddress = formerFlushedUntilAddress,
                    checkpointVersion = checkpointVersion,
                };

                // For the snapshot region (records at/above formerFlushedUntilAddress) we copy object bytes from the snapshot object log to the main
                // object log; otherwise (hybrid-log region) we reuse the stored positions without writing object bytes.
                recoveryStatus?.BeginIO();
                try
                {
                    WriteAsync(flushPage, callback, asyncResult);
                }
                catch
                {
                    // Once a write is submitted the callback runs, and retires the flush, even if the submission then throws. Before that no callback
                    // runs, unless the device ran it synchronously and then threw; retire the flush once either way.
                    if (!asyncResult.snapshotDeviceWriteIssued && asyncResult.TryClaimRecoveryIORetirement())
                        recoveryStatus?.EndIO();
                    throw;
                }
            }
        }

        /// <summary>
        /// Flush pages from startPage (inclusive) to endPage (exclusive) to specified log device and obj device for a snapshot checkpoint.
        /// </summary>
        /// <param name="objectLog">The checkpoint's object log, which receives the pages' out-of-line components; null if there are none</param>
        /// <param name="startPage"></param>
        /// <param name="endPage"></param>
        /// <param name="startLogicalAddress"></param>
        /// <param name="endLogicalAddress"></param>
        /// <param name="fuzzyStartLogicalAddress"></param>
        /// <param name="logDevice"></param>
        /// <param name="completedTask">Task that completes when all pages are flushed, or faults if an exception occurs</param>
        /// <param name="throttleCheckpointFlushDelayMs"></param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal void AsyncFlushPagesForSnapshot(ObjectLog objectLog, int startPage, int endPage, long startLogicalAddress, long endLogicalAddress,
            long fuzzyStartLogicalAddress, IDevice logDevice, SnapshotFlushCoordination coordination,
            out Task completedTask, int throttleCheckpointFlushDelayMs)
        {
            logger?.LogTrace("Starting async full log flush with throttling {throttlingEnabled}", throttleCheckpointFlushDelayMs >= 0 ? $"enabled ({throttleCheckpointFlushDelayMs}ms)" : "disabled");

            var pageCompletionTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var finalCompletionTcs = coordination is null
                ? pageCompletionTcs
                : new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            if (coordination is not null)
            {
                // The coordinated path exposes finalCompletionTcs only after the completion window closes. Observe
                // pageCompletionTcs separately so a page-write fault is not left as an unobserved task exception.
                _ = pageCompletionTcs.Task.ContinueWith(static task => _ = task.Exception,
                    CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously | TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);
            }
            completedTask = finalCompletionTcs.Task;

            // Park (do not munmap) any native page evicted while this snapshot's writes are in flight; free them only
            // once EVERY issued write has called back (see DirectVmBlockOwner). Snapshot IO reads page
            // pointers directly and is not gated by FlushedUntilAddress, so a page could otherwise be unmapped under
            // an in-flight snapshot write. BeginNativeSnapshotFlush holds a producer sentinel for the issuance; the
            // FlushRunner releases it when issuance ends, and each issued write's callback releases its own unit.
            BeginNativeSnapshotFlush();

            // A coordinated Snapshot may wait for completion-window capacity, so issue it outside the state-machine transition.
            // An uncoordinated, unthrottled Snapshot only submits IO and retains the original synchronous-issuance fast path.
            if (throttleCheckpointFlushDelayMs >= 0 || coordination is not null)
                _ = Task.Run(FlushRunner);
            else
                FlushRunner();

            void FlushRunner()
            {
                var totalNumPages = endPage - startPage;

                var throttled = throttleCheckpointFlushDelayMs >= 0;
                var flushCompletionTracker = new FlushCompletionTracker(pageCompletionTcs, enableThrottling: throttled, totalNumPages);

                try
                {
                    // Flush each page in sequence
                    for (var flushPage = startPage; flushPage < endPage; flushPage++)
                    {
                        // For the first page, startLogicalAddress may be in the middle of the page; for the last page, endLogicalAddress may be in the middle of the page;
                        // for middle pages, we flush the entire page.
                        var flushStartAddress = GetLogicalAddressOfStartOfPage(flushPage);
                        if (startLogicalAddress > flushStartAddress)
                            flushStartAddress = startLogicalAddress;
                        var flushEndAddress = GetLogicalAddressOfStartOfPage(flushPage + 1);
                        if (endLogicalAddress < flushEndAddress)
                            flushEndAddress = endLogicalAddress;
                        var flushSize = flushEndAddress - flushStartAddress;
                        coordination?.WaitForWindowCapacity(flushPage);
                        if (flushSize <= 0)
                        {
                            coordination?.ReservePage(flushPage);
                            // No data to flush for this page. Signal completion and drain the
                            // throttle semaphore so the next real page's WaitOneFlush is not
                            // satisfied by this page's release.
                            flushCompletionTracker.CompleteOneFlush();
                            flushCompletionTracker.WaitOneFlush();
                            coordination?.CompletePage(flushPage);
                            continue;
                        }

                        var asyncResult = new PageAsyncFlushResult<Empty>
                        {
                            flushCompletionTracker = flushCompletionTracker,
                            page = flushPage,
                            fromAddress = flushStartAddress,
                            untilAddress = flushEndAddress,
                            count = 1,
                            flushRequestState = FlushRequestState.Snapshot,
                            objectLog = objectLog,
                            snapshotFlushCoordination = coordination
                        };

                        // Intended destination is flushPage
                        // Count this native page write as outstanding snapshot IO BEFORE issuing, so an eviction that
                        // races the issue parks the page instead of unmapping it. The unit is released exactly once:
                        // by the write's completion callback iff the write was actually submitted
                        // (snapshotDeviceWriteIssued), otherwise (WriteNotIssued, or the issue threw before the
                        // submit) by the issuing thread here. The TryClaimSnapshotUnitRelease guards the exotic
                        // overlap where a synchronously-invoked callback released and then threw back out of the submit.
                        BeginNativeSnapshotFlush();
                        try
                        {
                            coordination?.ReservePage(flushPage);
                            WriteAsyncToDeviceForSnapshot(startPage, flushPage, (int)flushSize, AsyncFlushPageForSnapshotCallback, asyncResult, logDevice, fuzzyStartLogicalAddress);
                        }
                        catch (Exception writeEx)
                        {
                            // Fault the flush FIRST so a racing callback's Release()->CompleteOneFlush cannot report
                            // success for this page before we mark it failed. If the main device write was submitted,
                            // its callback owns releasing this page's IO unit and buffers — releasing here too would
                            // underflow the nativeLog owner's outstanding-IO count and could unmap a page under an in-flight write.
                            // If it was NOT submitted, no callback will fire, so release the unit (exactly once) and
                            // the buffers here. Then rethrow into the outer catch for logging + SetException.
                            flushCompletionTracker.SetException(writeEx);
                            if (!asyncResult.snapshotDeviceWriteIssued)
                            {
                                coordination?.FailPage(flushPage, writeEx);
                                if (asyncResult.TryClaimSnapshotUnitRelease())
                                    EndNativeSnapshotFlush();
                                _ = asyncResult.Release();
                            }
                            throw;
                        }

                        var writeIssued = asyncResult.snapshotDeviceWriteIssued;

                        // If we did not issue a flush write (due to HeadAddress moving past flushPage), then WriteAsync set isForSnapshot false and we release the asyncResult here;
                        // otherwise, we wait for the completion of the flush (and the callback will release the asyncResult).
                        if (writeIssued)
                        {
                            flushCompletionTracker.WaitOneFlush();
                            if (throttled)
                                Thread.Sleep(throttleCheckpointFlushDelayMs);
                        }
                        else if (!writeIssued)
                        {
                            // WriteNotIssued: no callback will fire, so release this page's IO unit (exactly once)
                            // and the asyncResult buffers here.
                            if (asyncResult.TryClaimSnapshotUnitRelease())
                                EndNativeSnapshotFlush();
                            _ = asyncResult.Release();
                            coordination?.CompletePage(flushPage);
                            // Release() called CompleteOneFlush() which released the throttle semaphore, if present.
                            // Drain it so the next real page's WaitOneFlush is not satisfied by this no-op.
                            flushCompletionTracker.WaitOneFlush();
                        }
                    }
                    if (coordination is not null)
                    {
                        coordination.WaitForAllPages(endPage);
                        coordination.CloseSuccessfully(endPage);
                        _ = finalCompletionTcs.TrySetResult(true);
                    }
                }
                catch (Exception ex)
                {
                    logger?.LogError(ex, "{method} failed while flushing snapshot pages from {startPage} to {endPage}", nameof(AsyncFlushPagesForSnapshot), startPage, endPage);
                    coordination?.RecordFailure(ex);
                    flushCompletionTracker.SetException(ex);
                    coordination?.WaitForInFlightPages();
                    _ = finalCompletionTcs.TrySetException(ex);
                }
                finally
                {
                    ClearSnapshotFlushCoordination(coordination);
                    // Release the issuance producer sentinel taken by the outer BeginNativeSnapshotFlush. Any writes
                    // still in flight keep the nativeLog owner's outstanding-IO count > 0 until their callbacks fire; the last one
                    // drains the deferred frees — independent of completionTcs faulting early on the error path.
                    EndNativeSnapshotFlush();
                }
            }
        }

        /// <summary>
        /// Get a single record from the disk.
        /// </summary>
        /// <param name="fromLogicalAddress">Start of the record</param>
        /// <param name="numBytes">Number of bytes to be read (may be less than actual record size)</param>
        /// <param name="context">The <see cref="AsyncIOContext"/> of the operation (a reference type). In the iterator/completion-event
        ///     case it IS the completionEvent's request instance, and the completed record is read back through it.</param>
        internal void AsyncGetFromDisk(long fromLogicalAddress, int numBytes, AsyncIOContext context)
        {
            // A protected thread waits until the device is not throttled, reaping its own completions; there is no
            // completion signal to block on. The wait releases the epoch so it does not hold an epoch-table entry;
            // no caller depends on epoch-protected state across this call.
            if (epoch.ThisInstanceProtected() && device.Throttle())
            {
                epoch.Suspend();
                try
                {
                    while (device.Throttle())
                    {
                        _ = device.TryCompleteMine();
                        _ = Thread.Yield();
                    }
                }
                finally
                {
                    epoch.Resume();
                }
            }

            AsyncReadRecordToMemory(fromLogicalAddress, numBytes, asyncGetFromDiskCallbackDelegate, ref context);
        }

        /// <summary>
        /// Prepare a frame's page-load completion event for a new read, reusing the frame's existing event rather than
        /// allocating one per page.
        /// </summary>
        /// <remarks>
        /// Reuse is safe because a frame is only re-read once its previous load has completed: the scanning thread
        /// awaits the current frame in <c>WaitForFrameLoad</c> and any read-ahead frame in <c>WaitForPriorFrameLoad</c>
        /// before re-claiming it, so no completion callback still references the event when it is reset. This keeps one
        /// event, and so at most one lazily-created kernel wait handle, per frame for the iterator's lifetime; the scan
        /// iterator's Dispose releases them.
        /// </remarks>
        private protected static void PrepareFrameLoadCompletionEvent(ref CountdownEvent completed)
        {
            if (completed is null)
                completed = new CountdownEvent(1);
            else
                completed.Reset();
        }

        /// <summary>
        /// Compute the device read length, and the extent of in-range data, for loading <paramref name="readPage"/> into a scan frame.
        /// </summary>
        /// <param name="readPage">The page to read</param>
        /// <param name="untilAddress">The address the scan stops at; it may be mid-page and may fall inside a record</param>
        /// <param name="maxAddressOffsetOnPage">Receives the offset on the page at which record parsing must stop: the offset of
        ///     <paramref name="untilAddress"/> when it falls on this page, else <see cref="PageSize"/>.</param>
        /// <returns>The sector-aligned number of bytes to read from the device</returns>
        /// <remarks>
        /// The parse extent and the transfer length are two different bounds.
        /// <para>Parsing stops at <paramref name="untilAddress"/>: records starting at or above it are outside the scan's range, and the
        /// sector-aligned read pulls some of them in only partially. For the object allocator those partial records are actively harmful --
        /// the ObjectLogPosition word and the R11 value-length high bits sit near a record's tail, so a straddling record yields a bogus
        /// position and length read from the un-transferred (only incidentally zeroed) buffer tail.</para>
        /// <para>The transfer must go further, because the last record that starts below <paramref name="untilAddress"/> can end above it and
        /// the scan returns that record whole. Reading only to <paramref name="untilAddress"/> leaves that record's tail in the cleared frame,
        /// so it is handed out zero-filled -- the same Scan call then returns different bytes depending on whether the page is in memory.</para>
        /// <para>The read therefore extends to the end of the page's valid data: the lesser of the page end and <see cref="FlushedUntilAddress"/>,
        /// past which this page has nothing on the device. That always covers the straddling record, because records never span pages and
        /// FlushedUntilAddress is a record boundary. It stops short of a blanket full-page read, which would run past what was written for a page
        /// that is only partially flushed. And it never shortens a read below what <paramref name="untilAddress"/> alone would require.</para>
        /// </remarks>
        private protected uint GetFrameReadLength(long readPage, long untilAddress, out long maxAddressOffsetOnPage)
        {
            var offsetInFile = GetFileOffsetOfPage(readPage);
            var adjustedUntilAddress = GetFileOffsetOfPage(GetPage(untilAddress)) + GetOffsetOnPage(untilAddress);

            maxAddressOffsetOnPage = PageSize;
            if (adjustedUntilAddress <= 0 || adjustedUntilAddress - offsetInFile >= PageSize)
                return (uint)AlignedPageSizeBytes;
            maxAddressOffsetOnPage = adjustedUntilAddress - offsetInFile;

            var pageEndAddress = GetLogicalAddressOfStartOfPage(readPage + 1);
            var validUntilAddress = Math.Min(FlushedUntilAddress, pageEndAddress);
            var adjustedValidUntilAddress = GetFileOffsetOfPage(GetPage(validUntilAddress)) + GetOffsetOnPage(validUntilAddress);

            var readLength = RoundUp(Math.Max(adjustedValidUntilAddress, adjustedUntilAddress) - offsetInFile, sectorSize);
            return (uint)Math.Min(readLength, AlignedPageSizeBytes);
        }

        /// <summary>
        /// Read pages from specified device
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal void AsyncReadPageFromDeviceToFrame<TContext>(
                                        long readPage,
                                        long untilAddress,
                                        DeviceIOCompletionCallback callback,
                                        TContext context,
                                        BlittableFrame frame,
                                        ref CountdownEvent completed,
                                        long devicePageOffset = 0,
                                        IDevice device = null, IDevice objectLogDevice = null, CancellationTokenSource cts = null,
                                        ObjectScanFrame objectFrame = null)
        {
            var usedDevice = device ?? this.device;

            PrepareFrameLoadCompletionEvent(ref completed);

            int pageIndex = (int)(readPage % frame.frameSize);
            if (!frame.IsAllocated(pageIndex))
                frame.Allocate(pageIndex);
            else
                frame.Clear(pageIndex);

            // The read length covers whole records; maxAddressOffsetOnPage bounds the object-record walk in
            // ObjectAllocatorImpl.DeserializeObjectsOnPage to the data this scan actually requested.
            var readLength = GetFrameReadLength(readPage, untilAddress, out var maxAddressOffsetOnPage);

            var asyncResult = new PageAsyncReadResult<TContext>()
            {
                page = readPage,
                context = context,
                handle = completed,
                cts = cts,
                objectFrame = objectFrame,
                maxAddressOffsetOnPage = maxAddressOffsetOnPage
            };

            var offsetInFile = (ulong)GetFileOffsetOfPage(device != null ? readPage - devicePageOffset : readPage);

            ReadAsync(offsetInFile, (IntPtr)frame.GetPhysicalAddress(pageIndex), readLength, callback, asyncResult, usedDevice);
        }

        /// <summary>
        /// Checks to see if we have a full record, or at least enough to compare the key.
        /// </summary>
        /// <param name="ctx">The context from the IO operation</param>
        /// <param name="prevAddressToRead">If we return false, the address to issue the next IO for</param>
        /// <param name="prevLengthToRead">If we return false, the number of bytes to issue the next IO for</param>
        /// <returns>True if we have the full record and the key was the requested key; if the record is fully inline, then the ctx.diskLogRecord is set and the ctx.record is transferred to it.
        /// Otherwise it is false, and:
        /// <list type="bullet">
        ///     <item>If the key was present, it did not match ctx.requestKey; <paramref name="prevAddressToRead"/> is recordInfo.PreviousAddress, and <paramref name="prevLengthToRead"/>
        ///         is the initial IO size.</item>
        ///     <item>Otherwise, the data we have is not sufficient to determine record length, or we know the length and it is greater than the data we have now.
        ///         <paramref name="prevAddressToRead"/> is the same address we just read, and <paramref name="prevLengthToRead"/>is one of:</item>
        ///         <list type="bullet">
        ///             <item>If we did not have enough data to determine required length, we use the initial IO size. This should seldom happen as we issue the initial
        ///                 IO request with this size, but perhaps this is called with a partial buffer.</item>
        ///             <item>Otherwise, we know the data length needed, and we set <paramref name="prevLengthToRead"/> to that.</item>
        ///         </list>
        /// </list>
        /// </returns>
        /// <remarks>If we have a complete record and the key passes the comparison and we have overflow or objects, then this will be overridden by a derived class (see 
        ///     <see cref="ObjectAllocatorImpl{TStoreFunctions}"/>) which will issue additional reads to retrieve those objects.</remarks>
        private protected virtual bool VerifyRecordFromDiskCallback(ref AsyncIOContext ctx, out long prevAddressToRead, out int prevLengthToRead)
        {
            // TODO: Optimize for non-ReadAtAddress tombstoned records to not have to retrieve the full record or, if we have it, not deserialize objects.

            // Initialize to "key is not present (data too small) or does not match so get previous record" length to read
            prevLengthToRead = IStreamBuffer.DefaultInitialIORecordSize;

            // See if we have a complete record.
            var currentLength = ctx.record.available_bytes;
            if (currentLength >= Constants.FixedHeaderSize)
            {
                var ptr = ctx.record.GetValidPointer();
                var recordInfo = *(RecordInfo*)ptr;
                var dataHeader = *(RecordDataHeader*)(ptr + RecordInfo.Size);
                var headerLength = RecordDataHeader.Size;

                // GetRecordLength is always safe, because it is in the second sizeof(ulong) and we round up to 8-byte alignment.
                var recordLength = dataHeader.GetRecordLength();
                if (currentLength <= headerLength)
                {
                    prevLengthToRead = recordLength;
                    goto RereadCurrent;
                }

                // Initialize to "invalid record or key does not match so get previous record" address to read
                prevAddressToRead = recordInfo.PreviousAddress;

                // Follow past copies outside a bounded scan even when they match the requested key.
                if (recordInfo.Invalid || ctx.logicalAddress >= ctx.maxAddress) // Invalid includes IsNull
                    return false;

                var offsetToKeyStart = dataHeader.GetOffsetToKeyStart();

                // If the length is up to offsetToKeyStart, we can read the full lengths. If not, we'll fall through to reread the current record.
                if (currentLength >= offsetToKeyStart)
                {
                    var keyLength = dataHeader.KeyLength;

                    if ((offsetToKeyStart + keyLength) <= currentLength)
                    {
                        // We have the full key if it is inline, so check for a match if we had a requested key, and return if not.
                        if (!ctx.requestKey.IsEmpty && dataHeader.KeyIsInline)
                        {
                            var diskLogRecord = new LogRecord((long)ptr);
                            if (!storeFunctions.KeysEqual(ctx.requestKey, diskLogRecord))
                                return false;
                        }

                        // Keys match. If we have the full record, return success; otherwise we'll drop through to read the full record with the length we now know.
                        if (currentLength >= recordLength)
                        {
                            ctx.diskLogRecord = DiskLogRecord.TransferFrom(ref ctx.record, transientObjectIdMap);
                            ctx.diskLogRecord.InfoRef.ClearBitsForDiskImages();
                            if (storeFunctions.CallOnDiskRead)
                                storeFunctions.OnDiskRead(ref ctx.diskLogRecord.logRecord);
                            return true;
                        }
                    }

                    // We didn't have the full key so drop through to read the full record with the length we now know.
                    prevLengthToRead = recordLength;
                }
            }

        RereadCurrent:
            // Either we didn't have the full record size, or we didn't have enough bytes to even read the full record size. Either way, prevLengthToRead
            // is set for a re-read of the same record.
            prevAddressToRead = ctx.logicalAddress;
            return false;
        }

        /// <summary>
        /// Verify a pending read's record and, on an incomplete record or key mismatch, re-issue the next disk
        /// read on the SAME op (walking the disk hash chain). Returns true if the op is resolved and ready for
        /// completion (full record with a key match, or walked below the resolvable range); false if a new IO was
        /// issued and the op is therefore still pending. Called on the thread that waits for the read, never on its
        /// completion thread: verifying an object record reads its out-of-line components from the object log, and the
        /// walk submits reads. Shared by the synchronous iterator/scan path (<c>GetFromDiskAndPushToReader</c>)
        /// and the asynchronous run-thread drain (<see cref="TsavoriteKV{TStoreFunctions,TAllocator}.InternalCompletePendingRequest{TInput,TOutput,TContext,TSessionFunctionsWrapper}"/>).
        /// </summary>
        internal bool TryVerifyOrReissuePendingRead(ref AsyncIOContext ctx)
        {
            if (!VerifyRecordFromDiskCallback(ref ctx, out var prevAddressToRead, out var prevLengthToRead))
            {
                // Either we had an incomplete record (re-read the current record) or the key didn't match (read the
                // previous record in the chain). If that address is in range, issue the read; else fall through to
                // "IO complete" and let ContinuePending* detect the below-range case.
                ctx.logicalAddress = prevAddressToRead;
                if (ctx.logicalAddress >= BeginAddress && ctx.logicalAddress >= ctx.minAddress)
                {
                    _wrapper.OnDisposeDiskRecord(ref ctx.diskLogRecord, DisposeReason.DeserializedFromDisk);
                    ctx.DisposeRecord();
                    // Re-issue this same op (a reference), repopulating its read buffer; all fields propagate.
                    AsyncGetFromDisk(ctx.logicalAddress, prevLengthToRead, ctx);
                    return false;
                }
                else
                {
                    // We're at the end of the chain; dispose the diskLogRecord so it is not taken as the result.
                    _wrapper.OnDisposeDiskRecord(ref ctx.diskLogRecord, DisposeReason.DeserializedFromDisk);
                    ctx.diskLogRecord.Dispose();
                }
            }
            return true;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void AsyncGetFromDiskCallback(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            // A read completion only records the device's result and wakes the thread that waits for it, as a flush completion only
            // publishes, wakes and queues; see FlushCompletionScope.
            FlushCompletionScope.Enter();
            try
            {
                if (errorCode != 0)
                {
                    if (ioException is null)
                        logger?.LogError("AsyncGetFromDiskCallback error: {errorCode}", errorCode);
                    else
                        logger?.LogError("AsyncGetFromDiskCallback error: {exception}", Utility.GetCallbackExceptionDetail(ioException));
                }

                // The AsyncIOContext is the object-context handed to the device; it comes back here directly.
                var ctx = (AsyncIOContext)context;

                // available_bytes is the count of valid bytes starting at GetValidPointer() (= aligned_pointer + valid_offset),
                // so subtract valid_offset from the device's reported transfer count (total bytes written from aligned_pointer).
                Debug.Assert(numBytes <= (uint)(ctx.record.available_bytes + ctx.record.valid_offset),
                    $"Expected numBytes ({numBytes}) <= (available_bytes ({ctx.record.available_bytes}) + valid_offset ({ctx.record.valid_offset})), per {nameof(GetAndPopulateReadBuffer)}()");
                Debug.Assert(numBytes >= (uint)ctx.record.valid_offset,
                    $"Short read: {numBytes} bytes were read, which is below the valid_offset ({ctx.record.valid_offset}); the record start was not delivered by the device");
                ctx.record.available_bytes = (int)numBytes - ctx.record.valid_offset;

                if (ctx.record.available_bytes >= RecordInfo.Size)
                {
                    // A chain reaches an invalid record only when an exception after the record's insertion invalidated it (HandleNewRecordOnException),
                    // which leaves it unsealed; the read then follows its PreviousAddress. An elided or freed record is sealed as well as invalid, and no
                    // chain reaches it.
                    var recordInfo = *(RecordInfo*)ctx.record.GetValidPointer();
                    Debug.Assert(!recordInfo.Invalid || !recordInfo.IsSealed,
                        $"Elided records should not be in the hash chain for pending IO; address {ctx.logicalAddress}, recordInfo {recordInfo}");
                }

                if (ctx.completionEvent is null)
                {
                    // Asynchronous path: keep the completion thread minimal — record the device result and hand the op
                    // to the run thread via the per-session ready queue. The run-thread drain verifies the record,
                    // walks the disk chain, and runs ContinuePending*; it returns the op to the per-session pool.
                    ctx.callbackQueue.Enqueue(ctx);
                    return;
                }

                // Synchronous iterator/scan path: wake the waiting scan thread, which verifies the record and walks the disk chain itself
                // (GetFromDiskAndPushToReader). Neither may run here. Verifying an object record waits for object-log reads, and the walk
                // submits reads to this device: on the Linux native device this thread is a drainer, normally the only thread that reaps its
                // rings' completions, so a wait here stops all of them, and a submission can wait for this thread itself.
                ctx.completionEvent.Set(ctx);
            }
            finally
            {
                FlushCompletionScope.Exit();
            }
        }

        /// <summary>
        /// IOCompletion callback for page flush
        /// </summary>
        /// <param name="errorCode"></param>
        /// <param name="numBytes"></param>
        /// <param name="context"></param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private protected void AsyncFlushPageCallback(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            // A flush completion only publishes, wakes and queues; see FlushCompletionScope.
            FlushCompletionScope.Enter();
            try
            {
                if (errorCode != 0)
                {
                    if (ioException is null)
                        logger?.LogError("AsyncFlushPageCallback error: {errorCode}", errorCode);
                    else
                        logger?.LogError("AsyncFlushPageCallback error: {exception}", Utility.GetCallbackExceptionDetail(ioException));
                }

                long drainFromAddress = 0, drainUntilAddress = 0;

                // Set the page status to flushed
                var result = (PageAsyncFlushResult<Empty>)context;
                errorCode = result.RecordError(errorCode);

                if (result.Release() == 0)
                {
                    if (errorCode != 0)
                    {
                        // Note down error details and trigger handling only when we are certain this is the earliest error among currently issued flushes
                        // Surface the device's underlying exception so an opaque numeric code carries the real fault for diagnosis.
                        errorList.Add(new CommitInfo
                        {
                            FromAddress = result.fromAddress,
                            UntilAddress = result.untilAddress,
                            ErrorCode = errorCode,
                            Exception = ioException
                        });
                    }
                    else
                    {
                        // There is no failure so update the page's last flushed until address.
                        _ = MonotonicUpdate(ref PageStatusIndicator[result.page % BufferSize].LastFlushedUntilAddress, result.untilAddress, out _);
                    }

                    ShiftFlushedUntilAddress(out drainFromAddress, out drainUntilAddress);
                }

                // Continue the chained flushes, popping the next request from the queue if it is adjacent.
                var _flush = FlushedUntilAddress;
                if (GetOffsetOnPage(_flush) > 0 && PendingFlush[GetPage(_flush) % BufferSize].RemoveNextAdjacent(_flush, out PageAsyncFlushResult<Empty> request))
                {
                    request.objectLog = result.objectLog;  // Reuse the object log of the completed flush to continue the flush chain
                    WriteAsync(GetPage(request.fromAddress), AsyncFlushPageCallback, request);  // Call the overridden WriteAsync for the derived allocator class
                }

                // Deferred disposals last, and only handed off. The records are released once their flush is durable, but the drain takes the
                // store epoch, which runs any eligible epoch action here, including the start of a ReadOnly flush that can wait for completions
                // this thread, or work queued behind it, must deliver. So the drain runs on the allocator's drain worker, not this thread.
                _wrapper.ScheduleDeferredDisposeDrain(drainFromAddress, drainUntilAddress);
            }
            catch when (disposed) { }
            finally
            {
                FlushCompletionScope.Exit();
            }
        }

        internal void UnsafeSkipError(CommitInfo info)
        {
            try
            {
                errorList.TruncateUntil(info.UntilAddress);
                var page = GetPage(info.FromAddress);
                _ = MonotonicUpdate(ref PageStatusIndicator[page % BufferSize].LastFlushedUntilAddress, info.UntilAddress, out _);
                ShiftFlushedUntilAddress(out var drainFromAddress, out var drainUntilAddress);
                var _flush = FlushedUntilAddress;
                if (GetOffsetOnPage(_flush) > 0 && PendingFlush[GetPage(_flush) % BufferSize].RemoveNextAdjacent(_flush, out PageAsyncFlushResult<Empty> request))
                {
                    // Reuse the flush buffers from the completed flush to continue the flush chain
                    WriteAsync(GetPage(request.fromAddress), AsyncFlushPageCallback, request);  // Call the overridden WriteAsync for the derived allocator class
                }

                _wrapper.ScheduleDeferredDisposeDrain(drainFromAddress, drainUntilAddress);
            }
            catch when (disposed) { }
        }

        /// <summary>
        /// IOCompletion callback for page flush for snapshot checkpoint
        /// </summary>
        /// <param name="errorCode"></param>
        /// <param name="numBytes"></param>
        /// <param name="context"></param>
        protected void AsyncFlushPageForSnapshotCallback(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            var result = (PageAsyncFlushResult<Empty>)context;

            // A flush completion only publishes, wakes and queues; see FlushCompletionScope.
            FlushCompletionScope.Enter();
            try
            {
                errorCode = result.RecordError(errorCode);
                if (errorCode != 0)
                {
                    if (ioException is null)
                        logger?.LogError("AsyncFlushPageToDeviceCallback error: {errorCode}", errorCode);
                    else
                        logger?.LogError("AsyncFlushPageToDeviceCallback error: {exception}", Utility.GetCallbackExceptionDetail(ioException));

                    // Fault before Release(): the final Release calls CompleteOneFlush, which must not win the
                    // TaskCompletionSource race and report a checkpoint with an unwritten page as successful.
                    var exception = new TsavoriteException($"Snapshot page flush failed with error code {errorCode}", ioException);
                    result.snapshotFlushCoordination?.RecordFailure(exception);
                    result.flushCompletionTracker?.SetException(exception);
                }

                var finalWrite = result.Release() == 0;
                if (finalWrite)
                {
                    // Another span may have recorded an error after this callback's initial sticky-error read.
                    errorCode = result.RecordError(0);
                    if (errorCode == 0)
                        result.snapshotFlushCoordination?.CompletePage(result.page);
                    else
                    {
                        // Fault only after every span in this page batch has completed, so the completion window does not
                        // release coordination or native-page protection while another span still reads this page.
                        var exception = new TsavoriteException($"Snapshot page flush failed with error code {errorCode}", ioException);
                        result.snapshotFlushCoordination?.FailPage(result.page, exception);
                    }
                }
            }
            catch when (disposed) { }
            finally
            {
                // Release this issued page write's unit of outstanding snapshot IO. In an OUTERMOST finally so it
                // runs on every path (success, error, disposed, or a cleanup exception in the inner finally), since
                // this callback fires exactly once per issued write. The TryClaim guards the exotic overlap where
                // this callback ran synchronously during the submit, then threw back out so the issuing thread also
                // attempts the release. When the last unit is released, pages parked while snapshot writes were in
                // flight are freed.
                try
                {
                    if (result.TryClaimSnapshotUnitRelease())
                        EndNativeSnapshotFlush();
                }
                finally
                {
                    FlushCompletionScope.Exit();
                }
            }
        }

        internal string PrettyPrintLogicalAddress(long logicalAddress) => $"{logicalAddress}:{GetPage(logicalAddress)}.{GetOffsetOnPage(logicalAddress)}";
    }
}