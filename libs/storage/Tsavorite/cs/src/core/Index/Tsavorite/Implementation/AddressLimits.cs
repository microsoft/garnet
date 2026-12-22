// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
#pragma warning disable IDE0065 // Misplaced using directive
    using static LogAddress;

    // Partial file for the address limits, which keep every stored address expandable, and for the index cleanup that raises them.
    // A stored address keeps the low 47 bits of an address (see LogAddress), so the log may hold at most 2^47 bytes above the index floor.
    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>Default compaction reserve below the allocation limit: 8 TiB.</summary>
        internal const long DefaultCompactionReserve = 1L << 43;

        /// <summary>Default <see cref="indexCleanupTriggerSpan"/>: 16 TiB.</summary>
        internal const long DefaultIndexCleanupTriggerSpan = 1L << 44;

        /// <summary>The longest wait between attempts to start an index cleanup while another state machine runs.</summary>
        const int MaxIndexCleanupRetryDelayMs = 100;

        /// <summary>The span of addresses above the safe index floor that the log may allocate: <see cref="kAddressLap"/>, or less in tests.</summary>
        internal long addressLimitSpan;

        /// <summary>The configured compaction reserve; <see cref="UpdateAddressLimits"/> uses less where a device ends the log sooner.</summary>
        internal long compactionReserve;

        /// <summary>A background index cleanup runs when BeginAddress is this far or more above the index floor.</summary>
        internal long indexCleanupTriggerSpan;

        /// <summary>See <see cref="KVSettings.CompactTriggerSpan"/>.</summary>
        internal long compactTriggerSpan;

        /// <summary>Appends by user operations are refused once the tail's page starts at or above this address.</summary>
        internal long writeLimitAddress;

        /// <summary>Tombstone appends are refused once the tail's page starts at or above this address.</summary>
        internal long deleteLimitAddress;

        /// <summary>Set while a background index cleanup is requested or running; see <see cref="RequestIndexCleanup"/>.</summary>
        int indexCleanupRequested;

        /// <summary>Set when a refused append asks for an index cleanup, which then runs even if none is due (see <see cref="IsIndexCleanupDue"/>).</summary>
        int indexCleanupForced;

        /// <summary>The background task that runs requested index cleanups, if one has started.</summary>
        Task indexCleanupTask;

        /// <summary>Cancelled to stop index cleanups, by <see cref="Dispose"/> and by <see cref="Reset"/>.</summary>
        CancellationTokenSource indexCleanupCts = new();

        /// <summary>
        /// Appends by user operations, which an insert or a copy-update needs, are refused with <see cref="TsavoriteAddressSpaceFullException"/> once
        /// the tail reaches this address. Reads, in-place updates and record revivification continue, and a read skips copying its record to the tail.
        /// </summary>
        /// <remarks>
        /// A stored address keeps 47 bits, so the log may hold at most 2^47 bytes above the <see cref="TsavoriteBase.IndexFloor"/>, which follows
        /// BeginAddress. The write limit is the <see cref="AllocationLimitAddress"/> less a reserve that compaction copies and tombstones may use.
        /// Compacting or truncating the log moves BeginAddress, and an index cleanup then raises the index floor to it, which raises every limit.
        /// Tsavorite runs that cleanup in the background (see <see cref="RunIndexCleanupAsync"/>).
        /// </remarks>
        public long WriteLimitAddress => Volatile.Read(ref writeLimitAddress);

        /// <summary>
        /// Tombstone appends, which a Delete (or an RMW that deletes) needs for a record outside the mutable region, are refused with
        /// <see cref="TsavoriteAddressSpaceFullException"/> once the tail reaches this address, halfway between <see cref="WriteLimitAddress"/> and
        /// <see cref="AllocationLimitAddress"/>. So a store that is full of live data can delete keys and then compact.
        /// </summary>
        public long DeleteLimitAddress => Volatile.Read(ref deleteLimitAddress);

        /// <summary>
        /// No allocation reaches this address, compaction copies included: the index floor plus 2^47, rounded down to a page, or less for a log on a
        /// storage device whose 2^31 segments end sooner.
        /// </summary>
        public long AllocationLimitAddress => Volatile.Read(ref hlogBase.allocationLimitAddress);

        /// <summary>The live span of the log: TailAddress - BeginAddress. Compaction keeps it below the address limits; see <see cref="IsCompactionNeeded"/>.</summary>
        public long LiveSpan => hlogBase.GetTailAddress() - hlogBase.BeginAddress;

        /// <summary>The space left for appends by user operations: <see cref="WriteLimitAddress"/> - TailAddress, or 0 once the tail is past the write limit.</summary>
        public long WriteHeadroom => Math.Max(0, WriteLimitAddress - hlogBase.GetTailAddress());

        /// <summary>
        /// Whether <see cref="LiveSpan"/> has reached <see cref="KVSettings.CompactTriggerSpan"/>, so the application should compact the log.
        /// Tsavorite does not compact on its own.
        /// </summary>
        public bool IsCompactionNeeded => LiveSpan >= compactTriggerSpan;

        /// <summary>Validate the address-limit settings, and set the initial limits.</summary>
        /// <param name="kvSettings">The store's settings: <see cref="KVSettings.CompactTriggerSpan"/>, and the test hooks that shrink the limits.</param>
        private void InitializeAddressLimits(KVSettings kvSettings)
        {
            addressLimitSpan = kvSettings.AddressLimitSpan > 0 ? kvSettings.AddressLimitSpan : kAddressLap;
            compactionReserve = kvSettings.CompactionReserve > 0 ? kvSettings.CompactionReserve : DefaultCompactionReserve;
            indexCleanupTriggerSpan = kvSettings.IndexCleanupTriggerSpan > 0 ? kvSettings.IndexCleanupTriggerSpan : DefaultIndexCleanupTriggerSpan;
            compactTriggerSpan = kvSettings.CompactTriggerSpan;

            var pageSize = hlogBase.GetPageSize();
            if (addressLimitSpan > kAddressLap)
                throw new TsavoriteException($"{nameof(KVSettings.AddressLimitSpan)} {addressLimitSpan} must not exceed 2^{kStoredAbsAddressBits}");
            if (compactionReserve < 4 * pageSize || compactionReserve % (2 * pageSize) != 0 || compactionReserve > addressLimitSpan / 8)
                throw new TsavoriteException($"The compaction reserve {compactionReserve} must be a multiple of 2 log pages ({2 * pageSize}), at least 4 log pages"
                    + $" ({4 * pageSize}), and at most an eighth of the address limit span {addressLimitSpan}");
            if (compactTriggerSpan <= 0)
                throw new TsavoriteException($"{nameof(KVSettings.CompactTriggerSpan)} must be positive");

            // An index entry's read-cache address is expanded within 2^46 of the read cache's HeadAddress.
            if (UseReadCache && readcacheBase.MaxMemorySizeBytes >= kAddressLap / 2)
                throw new TsavoriteException($"The read cache memory size {readcacheBase.MaxMemorySizeBytes} must be less than 2^{kStoredAbsAddressBits - 1}");

            hlogBase.beginAddressAdvancedCallback = OnBeginAddressAdvanced;
            UpdateAddressLimits();
        }

        /// <summary>
        /// Set the address limits from the safe index floor. The allocation limit is the floor plus <see cref="addressLimitSpan"/>, or the device
        /// limit if that is lower; the write limit is the compaction reserve below it, and the delete limit is halfway between them. The allocation
        /// limit is page-aligned and the reserve is a multiple of 2 pages, so each limit is page-aligned, because appends are refused, and the tail
        /// stops, at the start of a page.
        /// </summary>
        internal void UpdateAddressLimits()
        {
            var floor = Volatile.Read(ref safeIndexFloor);
            var allocationLimit = GetAllocationLimitForFloor(floor);
            hlogBase.SetAllocationLimitAddress(allocationLimit);

            // A device whose segment ids end the log sooner gets a proportionally smaller reserve: an eighth of the span from the start of the index
            // floor's page, so that the floor's offset within its page does not change it.
            var span = Math.Max(0, allocationLimit - RoundDownToPage(floor));
            var reserve = Math.Min(compactionReserve, span / 8) & ~(2 * hlogBase.GetPageSize() - 1);
            Volatile.Write(ref writeLimitAddress, allocationLimit - reserve);
            Volatile.Write(ref deleteLimitAddress, allocationLimit - reserve / 2);
        }

        /// <summary>The allocation limit for an index floor at <paramref name="floor"/>.</summary>
        /// <param name="floor">The index floor that the limit is computed for.</param>
        private long GetAllocationLimitForFloor(long floor) => Math.Min(RoundDownToPage(floor + addressLimitSpan), hlogBase.deviceAddressLimit);

        /// <summary>The start of the log page that holds <paramref name="address"/>.</summary>
        /// <param name="address">A logical address in the main log.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private long RoundDownToPage(long address) => address - hlogBase.GetOffsetOnPage(address);

        /// <summary>Raise the index floor; an index cleanup calls this once no index entry or free-list entry below it remains.</summary>
        /// <param name="floor">The new index floor; a value at or below the current floor leaves it unchanged.</param>
        internal void RaiseIndexFloor(long floor) => _ = Utility.MonotonicUpdate(ref indexFloor, floor, out _);

        /// <summary>Raise the safe index floor, and with it the address limits; an index cleanup calls this once every thread expands with a floor at or above it.</summary>
        /// <param name="floor">The new safe index floor; a value at or below the current one leaves it, and the limits, unchanged.</param>
        internal void RaiseSafeIndexFloor(long floor)
        {
            if (Utility.MonotonicUpdate(ref safeIndexFloor, floor, out _))
                UpdateAddressLimits();
        }

        /// <summary>Set both index floors and the address limits, for a store that is not running: after recovery, Reset, or the start of a log at an address.</summary>
        /// <param name="floor">The index floor, which may be lower than the current one.</param>
        internal void SetIndexFloor(long floor)
        {
            Volatile.Write(ref indexFloor, floor);
            Volatile.Write(ref safeIndexFloor, floor);
            UpdateAddressLimits();
        }

        /// <summary>An index cleanup's scan: clear the index entries below <paramref name="targetFloor"/>, and empty the revivification free lists.</summary>
        /// <param name="targetFloor">The address to which the cleanup will raise the index floor.</param>
        /// <param name="cancellationToken">Cancels the scan of the hash index; a cancelled scan throws <see cref="OperationCanceledException"/>.</param>
        internal void ClearAddressesBelowFloorTarget(long targetFloor, CancellationToken cancellationToken)
        {
            ClearIndexEntriesBelow(targetFloor, cancellationToken);
            RevivificationManager.ClearFreeRecordPool();
        }

        /// <summary>
        /// Refuse an append at the write or delete limit. A read's copy to the tail is skipped with <see cref="OperationStatus.SUCCESS"/>; any other
        /// append throws <see cref="TsavoriteAddressSpaceFullException"/>.
        /// </summary>
        /// <param name="isCopyToTail">Whether the append is a read's copy of its record to the tail, which is skipped rather than refused.</param>
        /// <param name="isTombstone">Whether the append is a tombstone, which is refused at the delete limit rather than the write limit.</param>
        /// <param name="status">The status of a skipped copy to the tail.</param>
        /// <returns>False, for a skipped copy to the tail; any other append throws.</returns>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool RefuseAppend(bool isCopyToTail, bool isTombstone, out OperationStatus status)
        {
            // Only an index cleanup raises the limits, by raising the index floor to BeginAddress. Request one only if that raises the allocation
            // limit, which it does not if BeginAddress is within a page of the floor or a device ends the log.
            if (GetAllocationLimitForFloor(hlogBase.BeginAddress) > Volatile.Read(ref hlogBase.allocationLimitAddress))
                RequestIndexCleanup(force: true);

            if (isCopyToTail)
            {
                status = OperationStatus.SUCCESS;
                return false;
            }

            var limitName = isTombstone ? "delete" : "write";
            var limitAddress = isTombstone ? DeleteLimitAddress : WriteLimitAddress;
            throw new TsavoriteAddressSpaceFullException($"The log address space is full: TailAddress {hlogBase.GetTailAddress()} has reached the {limitName} limit"
                + $" {limitAddress} (BeginAddress {hlogBase.BeginAddress}, index floor {IndexFloor}). Compact or truncate the log so that BeginAddress"
                + " advances; an index cleanup then raises the limits.");
        }

        /// <summary>
        /// Start a background index cleanup if one is due (see <see cref="IsIndexCleanupDue"/>). Called when BeginAddress advances: by
        /// <see cref="LogAccessor{TStoreFunctions, TAllocator}.ShiftBeginAddress(long, bool, bool)"/>, and by page eviction in a store without a storage device.
        /// </summary>
        internal void OnBeginAddressAdvanced()
        {
            if (IsIndexCleanupDue())
                RequestIndexCleanup(force: false);
        }

        /// <summary>Whether BeginAddress is <see cref="indexCleanupTriggerSpan"/> or more above the index floor.</summary>
        internal bool IsIndexCleanupDue() => hlogBase.BeginAddress - Volatile.Read(ref indexFloor) >= indexCleanupTriggerSpan;

        /// <summary>
        /// Start a background task that runs index cleanups until none is due (see <see cref="IsIndexCleanupDue"/>), unless one is running.
        /// </summary>
        /// <param name="force">Run a cleanup even if none is due; a refused append sets this, because only a cleanup raises the limits.</param>
        internal void RequestIndexCleanup(bool force)
        {
            if (force)
                Volatile.Write(ref indexCleanupForced, 1);
            if (Interlocked.CompareExchange(ref indexCleanupRequested, 1, 0) != 0)
                return;
            indexCleanupTask = Task.Run(RunRequestedIndexCleanupsAsync);
        }

        /// <summary>
        /// The background task that <see cref="RequestIndexCleanup"/> starts: run index cleanups while one is forced or due, until
        /// <see cref="StopIndexCleanups"/> cancels them. A failed cleanup is logged and ends the task.
        /// </summary>
        private async Task RunRequestedIndexCleanupsAsync()
        {
            var token = indexCleanupCts.Token;
            var failed = false;
            try
            {
                while (!token.IsCancellationRequested)
                {
                    var force = Interlocked.Exchange(ref indexCleanupForced, 0) != 0;
                    if (!force && !IsIndexCleanupDue())
                        break;
                    _ = await RunIndexCleanupAsync(token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
            }
            catch (Exception ex)
            {
                failed = true;
                logger?.LogError(ex, "Background index cleanup failed");
            }
            finally
            {
                Volatile.Write(ref indexCleanupRequested, 0);
            }

            // A request made after the loop's last check, while the flag was still set, did not start a task, so check once more.
            if (!failed && !token.IsCancellationRequested && (Volatile.Read(ref indexCleanupForced) != 0 || IsIndexCleanupDue()))
                RequestIndexCleanup(force: false);
        }

        /// <summary>
        /// Run an index cleanup: empty the read cache, clear the index entries that refer below BeginAddress, empty the revivification free lists, and
        /// raise the index floor to BeginAddress, which raises the address limits (see <see cref="WriteLimitAddress"/>). Tsavorite runs a cleanup in the
        /// background when BeginAddress is 16 TiB or more above the index floor, and when an append is refused at a limit; this
        /// method is for operators and tests.
        /// </summary>
        /// <remarks>A cleanup scans the whole hash index. It runs through the store's state machine driver, so if a checkpoint or another state
        /// machine is running, this waits for it to finish first.</remarks>
        /// <param name="cancellationToken">Cancels the wait for the driver, or the cleanup's scan; a cancelled scan aborts the cleanup and throws.</param>
        /// <returns>False if the index floor is already at BeginAddress, so there is nothing to do; otherwise true once a cleanup has completed.</returns>
        public async Task<bool> RunIndexCleanupAsync(CancellationToken cancellationToken = default)
        {
            if (epoch.ThisInstanceProtected())
                throw new TsavoriteException("Cannot run an index cleanup from an epoch-protected thread");

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, indexCleanupCts.Token);
            var token = linkedCts.Token;
            var retryDelayMs = 1;
            while (true)
            {
                if (Volatile.Read(ref indexFloor) >= hlogBase.BeginAddress)
                    return false;

                IndexCleanupSMTask<TStoreFunctions, TAllocator> cleanupTask = new(this, token);

                // Only the scan observes the token: the driver then always waits for the scan to end, so the scan cannot outlive a cancelled cleanup.
                if (await stateMachineDriver.RunAsync(new IndexCleanupSM(cleanupTask)).ConfigureAwait(false))
                    return true;

                // Another state machine is running; try again after it ends.
                await Task.Delay(retryDelayMs, token).ConfigureAwait(false);
                retryDelayMs = Math.Min(2 * retryDelayMs, MaxIndexCleanupRetryDelayMs);
            }
        }

        /// <summary>Stop index cleanups, waiting for a running one to end unless this thread is epoch-protected.</summary>
        private void StopIndexCleanups()
        {
            indexCleanupCts.Cancel();
            var task = indexCleanupTask;
            if (task is not null && !epoch.ThisInstanceProtected())
            {
                // The task logs its own failures.
                try { task.GetAwaiter().GetResult(); } catch { }
            }
        }

        /// <summary>
        /// Allow index cleanups to be requested again after <see cref="StopIndexCleanups"/>, for a store that continues after Reset. This starts no
        /// cleanup: the next advance of BeginAddress or refused append requests one if it is due (see <see cref="RequestIndexCleanup"/>).
        /// </summary>
        private void ReenableIndexCleanups()
        {
            indexCleanupCts = new();
            indexCleanupTask = null;
            Volatile.Write(ref indexCleanupForced, 0);
            Volatile.Write(ref indexCleanupRequested, 0);
        }

        /// <summary>
        /// Test hook: start the log of an empty store at <paramref name="startAddress"/>, a page-aligned address, as if earlier history had been
        /// truncated. The index floor starts there too, and the log device treats its segments below it as truncated. If
        /// <paramref name="readCacheStartAddress"/> is nonzero, the read cache's log starts there.
        /// </summary>
        /// <param name="startAddress">The page-aligned address at which the log starts; its first record is at the page's first valid address.</param>
        /// <param name="readCacheStartAddress">If nonzero, the page-aligned address at which the read cache's log starts.</param>
        internal void StartLogAtAddress(long startAddress, long readCacheStartAddress = 0)
        {
            // A store that the test hook started is still empty, and a test may start it elsewhere, lower included.
            var startedByTestHook = IsEmptyAtTestLogStart();
            if (!startedByTestHook && (hlogBase.GetTailAddress() != FirstValidAddress || hlogBase.BeginAddress != FirstValidAddress))
                throw new TsavoriteException("The log can be started at an address only while the store is empty");
            if (hlogBase.GetOffsetOnPage(startAddress) != 0 || startAddress < 0)
                throw new TsavoriteException($"The log start address {startAddress} must be page-aligned");

            var address = startAddress + FirstValidAddress;
            hlogBase.RecoveryReset(address, address, address, address);
            if (startedByTestHook)
                hlogBase.SetDeviceSegmentsSkippedBelow(address);
            else
                hlogBase.SkipDeviceSegmentsBelow(address);
            SetIndexFloor(address);
            testLogStartAddress = 0;

            if (readCacheStartAddress != 0)
            {
                if (!UseReadCache || readcacheBase.GetOffsetOnPage(readCacheStartAddress) != 0 || readCacheStartAddress < 0)
                    throw new TsavoriteException($"The read cache start address {readCacheStartAddress} must be page-aligned, in a store with a read cache");
                var readCacheAddress = readCacheStartAddress + FirstValidAddress;
                readcacheBase.RecoveryReset(readCacheAddress, readCacheAddress, readCacheAddress, readCacheAddress);
            }
        }

        /// <summary>
        /// Test hook: move the tail of a log whose records are all flushed and evicted up to <paramref name="pageStart"/>, a page-aligned address
        /// below the allocation limit, as if the addresses between had been written. BeginAddress, the index and the records on the device are kept.
        /// </summary>
        /// <param name="pageStart">The page-aligned address to which the tail moves; the new tail is the page's first valid address.</param>
        internal void AdvanceLogTail(long pageStart)
        {
            var tailAddress = hlogBase.GetTailAddress();
            if (hlogBase.HeadAddress < tailAddress || hlogBase.FlushedUntilAddress < tailAddress)
                throw new TsavoriteException("The log tail can be advanced only after every record is flushed and evicted");
            if (hlogBase.GetOffsetOnPage(pageStart) != 0 || pageStart <= tailAddress || pageStart >= AllocationLimitAddress)
                throw new TsavoriteException($"The new tail page {pageStart} must be page-aligned, above TailAddress {tailAddress} and below the allocation limit {AllocationLimitAddress}");

            var address = pageStart + FirstValidAddress;
            hlogBase.RecoveryReset(address, address, hlogBase.BeginAddress, address);
        }

        /// <summary>The address at which <see cref="ApplyTestLogStart"/> started this store's log, until the log moves or a test restarts it; else 0.</summary>
        long testLogStartAddress;

        /// <summary>Whether <see cref="ApplyTestLogStart"/> started this store's log and the store is still empty.</summary>
        private bool IsEmptyAtTestLogStart()
            => testLogStartAddress != 0 && hlogBase.GetTailAddress() == testLogStartAddress && hlogBase.BeginAddress == testLogStartAddress;

        /// <summary>
        /// Test hook: if <see cref="TsavoriteBase.TestLogStartAddress"/> is set, start the log of this new store, and its read cache, four pages below
        /// that address. A store whose device cannot reach a lap above that start, or has a fixed capacity, keeps its usual start.
        /// </summary>
        private void ApplyTestLogStart()
        {
            var target = Volatile.Read(ref TestLogStartAddress);
            if (target <= 0)
                return;

            var start = RoundDownToPage(target) - 4 * hlogBase.GetPageSize();
            if (start <= 0 || start + kAddressLap > hlogBase.deviceAddressLimit || hlogBase.HasBoundedDevice)
                return;

            var readCacheStart = UseReadCache ? Math.Max(0, target - readcacheBase.GetOffsetOnPage(target) - 4 * readcacheBase.GetPageSize()) : 0;
            StartLogAtAddress(start, readCacheStart);
            testLogStartAddress = start + FirstValidAddress;
        }

        /// <summary>
        /// Test hook: before recovery, return a store whose log <see cref="ApplyTestLogStart"/> started, and that is still empty, to the state of a new
        /// store, so that recovery treats it as it treats a new store. The device then treats its segments below the recovered BeginAddress's
        /// segment as truncated, as a store that truncated its log to that address would: a checkpoint written at any address passes recovery's
        /// check of the segments it needs, and a later truncation does not visit each segment below a high log.
        /// </summary>
        /// <param name="recoveredBeginAddress">The BeginAddress of the checkpoint being recovered.</param>
        private void UndoTestLogStartForRecovery(long recoveredBeginAddress)
        {
            if (!IsEmptyAtTestLogStart())
                return;
            hlogBase.RecoveryReset(FirstValidAddress, FirstValidAddress, FirstValidAddress, FirstValidAddress);
            hlogBase.SetDeviceSegmentsSkippedBelow(recoveredBeginAddress);
            SetIndexFloor(0);
            if (UseReadCache)
                readcacheBase.RecoveryReset(FirstValidAddress, FirstValidAddress, FirstValidAddress, FirstValidAddress);
            testLogStartAddress = 0;
        }
    }
}