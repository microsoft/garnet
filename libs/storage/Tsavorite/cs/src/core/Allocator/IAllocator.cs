// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;

namespace Tsavorite.core
{
    /// <summary>
    /// Non-generic interface for hybrid log memory allocator struct wrapper for inlining. This contains the performance-critical methods that must be inlined;
    /// abstract/virtual methods may be called via <see cref="AllocatorBase{TStoreFunctions, TAllocator}"/>.
    /// </summary>
    public interface IAllocator
    {
        /// <summary>Get record size required to allocate a new record. Includes allocator-specific information such as key and value overflow.</summary>
        /// <remarks>Requires <see cref="RecordSizeInfo.FieldInfo"/> to be populated already.</remarks>
        void PopulateRecordSizeInfo(ref RecordSizeInfo sizeInfo);

        /// <summary>Allocate the page in the circular buffer slot at <paramref name="pageIndex"/></summary>
        void AllocatePage(int pageIndex);

        /// <summary>Free the page at <paramref name="pageIndex"/></summary>
        void FreePage(int pageIndex);

        /// <summary>Number of extra overflow pages allocated</summary>
        int OverflowPageCount { get; }

        /// <summary>Get the page number of a logical address, using the allocator-specific address interpretation.
        /// Main-store allocators mask off the read-cache bit (via <see cref="LogAddress"/>); TsavoriteLog has no read
        /// cache and uses the full address range.</summary>
        int GetPageOfAddress(long logicalAddress, int logPageSizeBits);
    }

    /// <summary>
    /// Generic interface for hybrid log memory allocator struct wrapper for inlining. This contains the performance-critical methods that must be inlined;
    /// abstract/virtual methods may be called via <see cref="AllocatorBase{TStoreFunctions, TAllocator}"/>.
    /// </summary>
    public interface IAllocator<TStoreFunctions> : IAllocator
        where TStoreFunctions : IStoreFunctions
    {
        /// <summary>The base class instance of the allocator implementation</summary>
        AllocatorBase<TStoreFunctions, TAllocator> GetBase<TAllocator>()
            where TAllocator : IAllocator<TStoreFunctions>;

        /// <summary>Whether this allocator uses a separate object log</summary>
        bool HasObjectLog { get; }

        /// <summary>Initialize the RecordDataHeader lengths to key length and a value that spans the address range, and the serialize the key into the record.</summary>
        /// <param name="key">The key to be copied into the record</param>
        /// <param name="logicalAddress">The logical address of the new record</param>
        /// <param name="sizeInfo">The record size info, which tells us the value size and whether that is overflow.</param>
        /// <param name="logRecord">The new log record being initialized</param>
        void InitializeRecord<TKey>(TKey key, long logicalAddress, in RecordSizeInfo sizeInfo, ref LogRecord logRecord)
            where TKey : IKey, allows ref struct
            ;

        /// <summary>Get copy destination size for RMW, taking Input into account</summary>
        RecordSizeInfo GetRMWCopyRecordSize<TSourceLogRecord, TInput, TVariableLengthInput>(in TSourceLogRecord srcLogRecord, ref TInput input, TVariableLengthInput varlenInput)
            where TSourceLogRecord : ISourceLogRecord
            where TVariableLengthInput : IVariableLengthInput<TInput>;

        /// <summary>Get initial record size for RMW, given the <paramref name="key"/> and <paramref name="input"/></summary>
        RecordSizeInfo GetRMWInitialRecordSize<TKey, TInput, TVariableLengthInput>(TKey key, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TVariableLengthInput : IVariableLengthInput<TInput>;

        /// <summary>Get record size required for the given <paramref name="key"/>, <paramref name="value"/>, and <paramref name="input"/></summary>
        RecordSizeInfo GetUpsertRecordSize<TKey, TInput, TVariableLengthInput>(TKey key, ReadOnlySpan<byte> value, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TVariableLengthInput : IVariableLengthInput<TInput>;

        /// <summary>Get record size required for the given <paramref name="key"/>, <paramref name="value"/>, and <paramref name="input"/></summary>
        RecordSizeInfo GetUpsertRecordSize<TKey, TInput, TVariableLengthInput>(TKey key, IHeapObject value, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TVariableLengthInput : IVariableLengthInput<TInput>;

        /// <summary>Get record size required for the given <paramref name="key"/>, <paramref name="inputLogRecord"/>, and <paramref name="input"/></summary>
        RecordSizeInfo GetUpsertRecordSize<TKey, TSourceLogRecord, TInput, TVariableLengthInput>(TKey key, in TSourceLogRecord inputLogRecord, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TSourceLogRecord : ISourceLogRecord
            where TVariableLengthInput : IVariableLengthInput<TInput>;

        /// <summary>Get record size required for a new tombstone record</summary>
        RecordSizeInfo GetDeleteRecordSize<TKey>(TKey key)
            where TKey : IKey, allows ref struct
            ;

        /// <summary>Return the <see cref="LogRecord"/> for the allocator page at <paramref name="logicalAddress"/></summary>
        LogRecord CreateLogRecord(long logicalAddress);

        /// <summary>Return the <see cref="LogRecord"/> for the allocator page at <paramref name="physicalAddress"/></summary>
        LogRecord CreateLogRecord(long logicalAddress, long physicalAddress);

        /// <summary>Create the <see cref="LogRecord"/> for a transient copy (e.g. by an iterator) at <paramref name="physicalAddress"/> of the record at
        /// <paramref name="logicalAddress"/>, moving its out-of-line components to <see cref="TransientObjectIdMap"/>.</summary>
        /// <returns>False if the record's overflow key had been released when it was copied, so the record cannot be reported; see
        /// <see cref="LogRecord.TryRemapOverPinnedTransientMemory"/>.</returns>
        bool TryCreateRemappedLogRecordOverPinnedTransientMemory(long logicalAddress, long physicalAddress, out LogRecord logRecord);

        /// <summary>Return the <see cref="ObjectIdMap"/> for transient log records (e.g. iterator)</summary>
        ObjectIdMap TransientObjectIdMap { get; }

        /// <summary>Return the <see cref="ObjectIdMap"/> for a specific page number (not index)</summary>
        ObjectIdMap GetPageObjectIdMap(int pageNumber);

        /// <summary>Dispose an in-memory log record by an exclusive reset: credit the size tracker, run the application's dispose trigger, free the
        /// slots of its out-of-line fields (keeping a deleted record's key) and convert them to inline, and clear its optionals. Only for a record
        /// nothing else can read; a record that a scan, a flush or the drain may still read is released with <see cref="ReleaseInPlace"/>.</summary>
        void OnDispose(ref LogRecord logRecord, DisposeReason disposeReason);

        /// <summary>
        /// Release the out-of-line value of a record that is superseded, deleted or elided, without changing any of the record's bytes: a
        /// terminal release. It credits the size tracker and runs the delete trigger as <see cref="OnDispose"/> does for
        /// <paramref name="disposeReason"/>, but changes only the page's <see cref="ObjectIdMap"/>: the value's slot gets a placeholder and is
        /// not freed, and the key and the optionals stay.
        /// </summary>
        /// <param name="logRecord">The record, on its page</param>
        /// <param name="disposeReason"><see cref="DisposeReason.Deleted"/> or <see cref="DisposeReason.Elided"/></param>
        void ReleaseInPlace(ref LogRecord logRecord, DisposeReason disposeReason);

        /// <summary>
        /// Whether a flush may be reading <paramref name="logicalAddress"/> from the live page, now or as soon as it starts, so the
        /// record's image must not be mutated or its heap freed.
        /// </summary>
        /// <remarks>
        /// Declared here rather than as an <c>AllocatorBase</c> virtual because callers reach it through the
        /// <c>TAllocator</c> struct type constraint, which the JIT devirtualizes and inlines; a virtual call would not be.
        /// This is on the operation hot path -- <c>IsFrozen</c> reaches it from <c>CanElide</c>, <c>TryRevivifyInChain</c> and
        /// <c>DetachBypassedSource</c>, and <c>ReleaseSupersededSource</c> calls it directly for a deleted source, so it runs per
        /// RMW/Upsert/Delete that finds an in-memory source, not once per flushed page.
        /// </remarks>
        bool IsFrozenForFlush(long logicalAddress);

        /// <summary>Dispose an on-disk / transient log record. Invokes the store's
        /// <see cref="IStoreFunctions.OnDisposeDiskRecord"/> trigger; the caller should then call
        /// <see cref="DiskLogRecord.Dispose"/> to release the record buffer.</summary>
        void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason disposeReason);

        /// <summary>
        /// Iterate records in the given logical address range and invoke the application-level
        /// <see cref="IRecordTriggers.OnEvict"/> hook for each valid, non-tombstoned record.
        /// Used during page eviction to allow cleanup of external resources.
        /// </summary>
        /// <param name="startAddress">Start logical address of the range.</param>
        /// <param name="endAddress">End logical address of the range (exclusive).</param>
        /// <param name="source">Identifies whether this eviction is from the main log or the read cache.</param>
        /// <param name="isRecovery">True when called during recovery, where a page's object load may have been deferred — such a page has an empty
        /// ObjectIdMap and per-record object/overflow slots that still hold raw on-disk values (not valid ObjectIdMap ids) and is skipped. False for
        /// normal eviction, where an empty map simply means an object-free page whose inline records must still be visited.</param>
        void EvictRecordsInRange(long startAddress, long endAddress, EvictionSource source, bool isRecovery);

        /// <summary>
        /// Release the value of a read-cache source record that a CopyUpdate has superseded. Only the object allocator has heap values to release.
        /// </summary>
        void ReleaseCopyUpdatedSourceValue(ref LogRecord logRecord);

        /// <summary>
        /// Release the value of a main-log source record that a CopyUpdate has superseded, without changing the record's bytes, so that no flush
        /// or checkpoint reading the record holds the release back. Only the object allocator has heap values to release.
        /// </summary>
        /// <param name="source">The superseded record</param>
        /// <param name="capturingSnapshot">The Snapshot checkpoint that captured the source's object value into its object log, or null</param>
        /// <remarks>Internal because <see cref="SnapshotObjectLogState"/> is.</remarks>
        internal void ReleaseCopyUpdatedSourceInPlace(ref LogRecord source, SnapshotObjectLogState capturingSnapshot);

        /// <summary>
        /// Release the value of a record that an Upsert has superseded, without changing the record's bytes, and without disposing the value,
        /// which came from the Upsert's caller. Only the object allocator has heap values to release.
        /// </summary>
        /// <param name="source">The superseded record: a main-log record, or a read-cache copy that the Upsert dropped from its chain</param>
        void ReleaseUpsertSourceInPlace(ref LogRecord source);

        /// <summary>
        /// Mark the deleted source record at <paramref name="logicalAddress"/> for deferred disposal, because a flush or a checkpoint still reads
        /// it. The caller holds the epoch.
        /// </summary>
        void DeferDispose(ref LogRecord source, long logicalAddress);

        /// <summary>
        /// Dispose the records marked for deferred disposal in <paramref name="fromAddress"/> .. <paramref name="untilAddress"/>: a range flush
        /// completions advanced FlushedUntilAddress over, or the range a hold covered. Called without the epoch, and never on a flush completion
        /// thread, because it may take the epoch; see <see cref="ScheduleDeferredDisposeDrain"/>.
        /// </summary>
        void DrainDeferredDisposes(long fromAddress, long untilAddress);

        /// <summary>
        /// Hand <paramref name="fromAddress"/> .. <paramref name="untilAddress"/>, the range a flush completion advanced FlushedUntilAddress
        /// over, to the drain of deferred disposals, which runs off the completion thread. Called on every flush completion, without the epoch;
        /// it neither takes the epoch nor waits, and returns at once when the range holds no mark.
        /// </summary>
        void ScheduleDeferredDisposeDrain(long fromAddress, long untilAddress);
    }
}