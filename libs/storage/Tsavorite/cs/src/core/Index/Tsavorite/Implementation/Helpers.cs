// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Runtime.CompilerServices;
using static Tsavorite.core.LogAddress;

namespace Tsavorite.core
{
    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        private enum LatchDestination
        {
            CreateNewRecord,
            NormalProcessing,
            Retry
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static LogRecord WriteNewRecordInfo<TKey>(TKey key, AllocatorBase<TStoreFunctions, TAllocator> log, long logicalAddress, long physicalAddress,
            in RecordSizeInfo sizeInfo, bool inNewVersion, long previousAddress)
            where TKey : IKey, allows ref struct
        {
            var logRecord = log._wrapper.CreateLogRecord(logicalAddress, physicalAddress);
            logRecord.InitializeHeadersForNewRecord(inNewVersion, previousAddress);
            log._wrapper.InitializeRecord(key, logicalAddress, in sizeInfo, ref logRecord);
            Debug.Assert(logRecord.AllocatedSize == sizeInfo.AllocatedInlineRecordSize, $"Framed record length {logRecord.AllocatedSize} does not match the allocated size {sizeInfo.AllocatedInlineRecordSize}");
            return logRecord;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void OnDispose(ref LogRecord logRecord, DisposeReason disposeReason) => hlog.OnDispose(ref logRecord, disposeReason);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void ReleaseInPlace(ref LogRecord logRecord, DisposeReason disposeReason) => hlog.ReleaseInPlace(ref logRecord, disposeReason);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason disposeReason) => hlog.OnDisposeDiskRecord(ref logRecord, disposeReason);

        /// <summary>
        /// Whether a copy-on-read's source has a released value: its value slot holds a placeholder, a <see cref="SupersededObjectValue"/> for an
        /// object, which <see cref="ISourceLogRecord.ValueObject"/> reads as null, or a sentinel for an overflow value, which reads as empty.
        /// </summary>
        /// <remarks>
        /// <para>A placeholder marks a released value: a superseded record's, a deleted or elided record's, or that of the source of a checkpoint's
        /// capture. A copy of such a source would serve the released value, as null or empty, to later reads of the key, so
        /// <see cref="TryCopyToReadCache{TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord}"/> and
        /// <see cref="TryCopyToTail{TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord}"/> copy none, in every build, and a
        /// Debug build also fails an assertion (<see cref="OnPlaceholderSourceNotCopied"/>).</para>
        /// <para>A read by key should not find one. It copies the key's latest record and holds the bucket's shared lock from its lookup through
        /// the copy, so no update can supersede and release the source meanwhile; and the compare-and-swap that publishes an update detaches the
        /// read-cache prefix, so no later read finds a read-cache source that the update released. Compaction copies a record only if it is not
        /// a tombstone and has no newer version, and a released record is one or the other. A ReadAtAddress reads the record at an address,
        /// which can be an older version, so with copying enabled it can find one, and the assertion flags that too.</para>
        /// <para>A disk image carries a released object as <see cref="SupersededObjectValue.Released"/>, but a released overflow value as an
        /// empty one, which an in-place update can also make, so a disk image's released overflow value is not recognized here.</para>
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool ValueSlotHoldsPlaceholder<TSourceLogRecord>(in TSourceLogRecord srcLogRecord)
            where TSourceLogRecord : ISourceLogRecord
        {
            var dataHeader = srcLogRecord.DataHeader;
            return dataHeader.ValueIsObject ? srcLogRecord.ValueObject is null : dataHeader.ValueIsOverflow && srcLogRecord.ValueOverflow.IsSentinel;
        }

        /// <summary>Flag a copy-on-read that found a source whose value slot holds a placeholder; see
        /// <see cref="ValueSlotHoldsPlaceholder{TSourceLogRecord}(in TSourceLogRecord)"/> for when one can. Compiled out of Release builds. A test
        /// that gives a copy such a source sets <c>testOnPlaceholderSourceNotCopied</c>, which is called instead of failing the assertion.</summary>
        [Conditional("DEBUG")]
        private void OnPlaceholderSourceNotCopied()
        {
#if DEBUG
            if (testOnPlaceholderSourceNotCopied is { } testHook)
                testHook();
            else
                Debug.Fail("A copy-on-read found a source whose value slot holds a placeholder");
#endif
        }

#if DEBUG
        /// <summary>Test only, DEBUG builds only: if set, a copy-on-read that does not copy a source whose value slot holds a placeholder calls
        /// it instead of failing a Debug assertion; see <see cref="OnPlaceholderSourceNotCopied"/>.</summary>
        internal System.Action testOnPlaceholderSourceNotCopied;
#endif

        /// <summary>
        /// This is a wrapper for checking the record's version instead of just peeking at the latest record at the tail of the bucket.
        /// By calling with the address of the traced record, we can prevent a different key sharing the same bucket from deceiving 
        /// the operation to think that the version of the key has reached v+1 and thus to incorrectly update in place.
        /// </summary>
        /// <param name="logicalAddress">The logical address of the traced record for the key</param>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsRecordVersionNew(long logicalAddress)
        {
            HashBucketEntry entry = new() { word = logicalAddress };
            return IsEntryVersionNew(ref entry);
        }

        /// <summary>
        /// Check the version of the passed-in entry. 
        /// The semantics of this function are to check the tail of a bucket (indicated by entry), so we name it this way.
        /// </summary>
        /// <param name="entry">the last entry of a bucket</param>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.NoInlining)]  // Called only if in PREPARE, so don't inline for the usual case
        private bool IsEntryVersionNew(ref HashBucketEntry entry)
        {
            // A version shift can only happen in an address after the checkpoint starts, as v_new threads RCU entries to the tail.
            if (entry.Address < _hybridLogCheckpoint.info.fuzzyRegionStartAddress)
                return false;

            // Read cache entries are not in new version
            if (UseReadCache && entry.IsReadCache)
                return false;

            // If the record is in memory, check if it has the new version bit set
            if (entry.Address < hlogBase.HeadAddress)
                return false;
            return LogRecord.GetInfo(hlogBase.GetPhysicalAddress(entry.Address)).IsInNewVersion;
        }

        // Can only elide the record if it is the tail of the tag chain (i.e. is the record in the hash bucket entry) and its
        // PreviousAddress does not point to a valid record. Otherwise an earlier record for this key could be reachable again.
        // Also, it cannot be elided if it is frozen by a checkpoint or an in-flight flush.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CanElide<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, RecordInfo srcRecordInfo)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(!stackCtx.recSrc.HasReadCacheSrc, "Should not call CanElide() for readcache records");
            return stackCtx.hei.Address == stackCtx.recSrc.LogicalAddress && srcRecordInfo.PreviousAddress < hlogBase.BeginAddress
                        && !IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcRecordInfo);
        }

        // If the record is in a checkpoint range, it must not be modified. If it is in the fuzzy region, it can only be modified
        // if it is a new record. A record an allocator is still flushing from the live page is frozen for the same reason:
        // releasing its heap, rewriting its layout, or invalidating it would persist a torn record, or alter the image a
        // checkpoint recovers. So is a record a streaming snapshot's scan may still push. Such a record's release is marked for
        // later; see ReleaseSupersededSource.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, RecordInfo srcRecordInfo)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(!stackCtx.recSrc.HasReadCacheSrc, "Should not call IsFrozen() for readcache records");
            return IsFrozenForCheckpoint<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, stackCtx.recSrc.LogicalAddress, srcRecordInfo)
                || hlog.IsFrozenForFlush(stackCtx.recSrc.LogicalAddress)
                || hlogBase.IsHeldForStreamingScan(stackCtx.recSrc.LogicalAddress);
        }

        // An ongoing checkpoint still needs the record's (v) image: it is in the checkpoint range, or in the fuzzy region and an old version.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsFrozenForCheckpoint<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                long logicalAddress, RecordInfo srcRecordInfo)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            => sessionFunctions.Ctx.IsInV1
                && (logicalAddress <= _hybridLogCheckpoint.info.fuzzyRegionStartAddress     // In checkpoint range
                    || !srcRecordInfo.IsInNewVersion);                                      // In fuzzy region and an old version

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long GetMinRevivifiableAddress()
            => RevivificationManager.GetMinRevivifiableAddress(hlogBase.GetTailAddress(), hlogBase.ReadOnlyAddress);

        /// <summary>
        /// Whether an ongoing checkpoint still needs the <c>(v)</c> image of a CopyUpdate source, so its bytes must be
        /// cached before <c>PostCopyUpdater</c> can mutate the structures the new record shallow-copied from it.
        /// </summary>
        /// <remarks>
        /// This only ever *narrows* caching within a checkpoint; the caller still requires the destination to be in the new
        /// version before consulting it, so behaviour outside a checkpoint is unchanged.
        /// <para>
        /// Being frozen for flush does not make the image needed. The CopyUpdate releases a source whose image is not needed at once, without
        /// changing its bytes, and with no checkpoint image at stake a flush still walking the source writes a null value for it, exactly as
        /// it does outside a checkpoint.
        /// </para>
        /// <para>
        /// The fuzzy-region test mirrors <see cref="IsFrozen{TInput, TOutput, TContext, TSessionFunctionsWrapper}"/>:
        /// <see cref="RecordInfo.IsInNewVersion"/> is never cleared, so on its own it cannot distinguish a record written after
        /// *this* checkpoint's transaction start from one left over from an earlier checkpoint; the fuzzy-region start is what
        /// scopes it to the current one.
        /// </para>
        /// <para>
        /// Snapshot having written the source's page does not make the image unnecessary. Snapshot recovery reads the main log
        /// below the <c>FlushedUntilAddress</c> sampled at <see cref="Phase.PERSISTENCE_CALLBACK"/> and the snapshot file only
        /// above it, so a page the ReadOnly flush writes again before that sample is recovered from the ReadOnly image, and that
        /// flush still needs the <c>(v)</c> content. A Snapshot checkpoint provides it by capturing the value; see
        /// <see cref="BeginCopyUpdateSourceCapture"/>.
        /// </para>
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CheckpointNeedsSourceImage(long srcLogicalAddress, RecordInfo srcRecordInfo)
            => srcLogicalAddress <= _hybridLogCheckpoint.info.fuzzyRegionStartAddress || !srcRecordInfo.IsInNewVersion;

        /// <summary>
        /// For a Snapshot checkpoint that captures CopyUpdate sources, give the new record its clone of this main-log source's object, and begin
        /// capturing the source's <c>(v)</c> value into the checkpoint's object log unless its main-log image is durable.
        /// </summary>
        /// <remarks>
        /// <para>A durable main-log image holds the <c>(v)</c> value: the ReadOnly flush wrote it before this CopyUpdate could change the
        /// shared object, and recovery reads it there, below the main-log recovery end that PERSISTENCE_CALLBACK samples later. A NullDevice
        /// main log has no durable image, so its sources are always captured.</para>
        /// <para>A durable source is released as when no checkpoint needs its image, because no flush walks it again. The Checkpoint Flush
        /// starts at <c>snapshotFileLogicalStartAddress</c>, which is no lower than the <c>FlushedUntilAddress</c> of any CopyUpdate before it
        /// was sampled; and above it, the ReadOnly flush that made the source durable waited for the Checkpoint Flush to complete its page.
        /// A source whose ReadOnly flush has written it but is not yet durable is not captured either: that flush has already written its value.</para>
        /// <para>The capture holds the object's claim until PostCopyUpdater has returned or thrown; see <see cref="CopyUpdateCapture"/>. A
        /// captured source is then released, as every CopyUpdate source is: its value slot gets the checkpoint's placeholder
        /// (<see cref="SnapshotObjectLogState.ObjectSentinel"/>), and its bytes do not change. The Checkpoint Flush and the ReadOnly flush may
        /// both still walk the record; each finds the capture through the object's phase, or through the placeholder, and keeps the record's
        /// reference to it.</para>
        /// <para>The clone is made before the claim: <see cref="HeapObjectBase.Clone"/> is application code, and an exception from it then
        /// leaves no claim to release.</para>
        /// </remarks>
        /// <param name="capture">Set to the capture. If it holds no claim, because the source is durable or the checkpoint has stopped
        /// capturing, the caller supersedes the object as when no checkpoint needs its image.</param>
        private void BeginCopyUpdateSourceCapture(SnapshotObjectLogState captures, HeapObjectBase sourceObject, ref LogRecord sourceRecord, long sourceAddress,
            ref LogRecord newLogRecord, out CopyUpdateCapture capture)
        {
            capture = default;
            if (!hlogBase.IsNullDevice && sourceAddress < hlogBase.FlushedUntilAddress)
                return;
            Debug.Assert(newLogRecord.DataHeader.ValueIsObject, "A captured object's CopyUpdate must give its new record an object value");
            if (!newLogRecord.ValueObjectIsSet)
                _ = newLogRecord.TrySetValueObject(sourceObject.Clone());
            hlogBase.BeginCopyUpdateCapture(captures, ref sourceRecord, sourceAddress, out capture);
        }

        /// <summary>
        /// For a Snapshot checkpoint, begin capturing this main-log source's <c>(v)</c> overflow value into the checkpoint's object log if the
        /// CopyUpdate's new record shares the value's array, unless the source's main-log image is durable.
        /// </summary>
        /// <remarks>
        /// <para><see cref="LogRecord.TryCopyFrom{TSourceLogRecord}"/> gives the new record the source's array when the value keeps its length,
        /// and PostCopyUpdater then changes that array, which is the source's <c>(v)</c> value until a flush writes it. A value whose length
        /// changed was copied into the new record's own array, so the source's value stays intact and needs no capture. A durable source needs
        /// none either, as for an object; see <see cref="BeginCopyUpdateSourceCapture"/>.</para>
        /// </remarks>
        /// <param name="capture">Set to the capture. It holds a claim only if the checkpoint holds the source's value; the caller then ends it
        /// once PostCopyUpdater has returned, which detaches the source from the array, or aborts it if PostCopyUpdater throws. Otherwise the
        /// caller releases the source as when no checkpoint needs its image, unless <paramref name="sourceKeepsArray"/>.</param>
        /// <param name="sourceKeepsArray">Set when the source is not captured because the new record has an array of its own: the source's array
        /// then still holds the <c>(v)</c> value that the checkpoint's flushes write, so the source keeps it.</param>
        private void BeginCopyUpdateOverflowSourceCapture(SnapshotObjectLogState captures, ref LogRecord sourceRecord, long sourceAddress, ref LogRecord newLogRecord,
            out CopyUpdateCapture capture, out bool sourceKeepsArray)
        {
            capture = default;
            sourceKeepsArray = false;
            if (!hlogBase.IsNullDevice && sourceAddress < hlogBase.FlushedUntilAddress)
                return;
            if (!newLogRecord.DataHeader.ValueIsOverflow
                    || !sourceRecord.TryGetOutOfLineComponents(out _, out var sourceValue, out _)
                    || !newLogRecord.TryGetOutOfLineComponents(out _, out var newValue, out _)
                    || !ReferenceEquals(sourceValue.Array, newValue.Array))
            {
                sourceKeepsArray = true;
                return;
            }
            hlogBase.BeginCopyUpdateOverflowCapture(captures, ref sourceRecord, sourceAddress, out capture);
        }

        /// <summary>
        /// For a Snapshot checkpoint that still needs the <c>(v)</c> value of a source that a Delete supersedes, and that another record now
        /// holds (<see cref="DeleteInfo.ValueHandedOver"/>), capture the value into the checkpoint's object log now, before the other record can
        /// change it.
        /// </summary>
        /// <remarks>
        /// <para>RENAME gives the new key a shallow clone of the old record's object, which shares its collections, or the old record's overflow
        /// array, then deletes the old key, holding both keys' locks throughout. Once it ends, a write to the new key may change the collections
        /// or the array in place, and a flush of the old record would write the changed value as the old key's <c>(v)</c> image. So the delete
        /// captures that image as a CopyUpdate captures its source, under the same conditions (see <see cref="BeginCopyUpdateSourceCapture"/>):
        /// the tombstone is in the new version, the checkpoint needs the source's image, and the source is not durable. Nothing runs between
        /// the capture's begin and its completion.</para>
        /// <para>The caller then releases a captured source as deleted, which waits, as for a captured CopyUpdate source that PostCopyUpdater
        /// expires, until no flush of the checkpoint still reads it.</para>
        /// </remarks>
        /// <returns>The checkpoint that captured the value, or null.</returns>
        private SnapshotObjectLogState CaptureHandedOverValue(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord source,
            RecordInfo newRecordInfo)
        {
            var address = stackCtx.recSrc.LogicalAddress;
            if (!newRecordInfo.IsInNewVersion || !CheckpointNeedsSourceImage(address, source.Info) || hlogBase.ActiveSnapshotObjectLog is not { } captures
                    || (!hlogBase.IsNullDevice && address < hlogBase.FlushedUntilAddress))
                return null;

            CopyUpdateCapture capture;
            if (source.DataHeader.ValueIsObject)
            {
                if (source.ValueObject is not HeapObjectBase)
                    return null;
                hlogBase.BeginCopyUpdateCapture(captures, ref source, address, out capture);
            }
            else if (source.DataHeader.ValueIsOverflow)
                hlogBase.BeginCopyUpdateOverflowCapture(captures, ref source, address, out capture);
            else
                return null;

            if (capture.Claimed)
                hlogBase.CompleteCopyUpdateCapture(ref source, ref capture);
            return capture.Captured ? capture.Captures : null;
        }

        /// <summary>
        /// Charge the size tracker with the overflow key of a new record that is committed: in the chain, and no longer invalidated if the
        /// operation throws. Session functions track only in-place changes to values.
        /// </summary>
        /// <remarks>A new record is charged only once committed, because one that an exception invalidates is never credited: eviction and the
        /// releases skip invalid records.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ChargeNewRecordKey(ref LogRecord newLogRecord)
        {
            if (newLogRecord.DataHeader.KeyIsOverflow)
                hlogBase.logSizeTracker?.IncrementSize(newLogRecord.KeyOverflow.HeapMemorySize);
        }

        /// <summary>
        /// Charge the size tracker with the value heap of a new record that is committed, once its Post* callback has populated the value; see
        /// <see cref="ChargeNewRecordKey"/>.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ChargeNewRecordValue(ref LogRecord newLogRecord)
        {
            var valueHeap = newLogRecord.GetValueHeapMemorySize();
            if (valueHeap != 0)
                hlogBase.logSizeTracker?.IncrementSize(valueHeap);
        }

        /// <summary>
        /// Release the in-memory source record that an operation has just superseded. A CopyUpdate's source has its value released at once; a
        /// deleted source is disposed, or marked to be disposed later while a flush, a checkpoint or a streaming snapshot's scan still reads the
        /// record.
        /// </summary>
        /// <param name="sessionFunctions">The session, whose phase says whether a checkpoint is in progress</param>
        /// <param name="stackCtx">The operation's context, whose record source is the superseded record</param>
        /// <param name="source">The superseded record</param>
        /// <param name="deleted">True if the key is gone: a Delete, an expiration, or a PostCopyUpdater that returned
        /// <see cref="RMWAction.ExpireAndStop"/>. The source is then disposed as deleted, which runs the application's delete trigger.
        /// Otherwise a CopyUpdate's new record holds the key's value, and only the source's value is released.</param>
        /// <param name="capturingSnapshot">The Snapshot checkpoint that captured the source's object into its object log, or null. That checkpoint's
        /// flushes keep the source's reference to the capture: a released value leaves the checkpoint's placeholder in the source's value slot,
        /// and a deleted source waits, as one the checkpoint still needs does.</param>
        /// <remarks>
        /// <para>Every operation that supersedes an in-memory record ends here, after its last callback, so a callback that throws cannot leave
        /// a released source that the exception has made live again:</para>
        /// <list type="bullet">
        /// <item>A CopyUpdate, after PostCopyUpdater, when a Snapshot checkpoint captured the source's value or no checkpoint needs its
        /// <c>(v)</c> image. A source whose <c>(v)</c> bytes CacheSerializedObjectData cached keeps its value until eviction, as does an
        /// overflow source whose <c>(v)</c> array a checkpoint still needs.</item>
        /// <item>A Delete, and the expirations, once the new record is in the chain. An expiration that elides its source in place, with no new
        /// record, disposes the source itself, and only when the source is not frozen.</item>
        /// </list>
        /// <para>A CopyUpdate's release does not wait for a flush or a checkpoint that reads the source: it points the value's slot at a
        /// placeholder and changes none of the record's bytes; see the allocator's <c>ReleaseCopyUpdatedSourceInPlace</c>. A read-cache source,
        /// which nothing flushes, has its value cleared.</para>
        /// <para>A deleted source's disposal is a terminal release (the allocator's <c>ReleaseInPlace</c>): it runs the delete trigger, then
        /// points the value's slot at a placeholder, and changes none of the record's bytes. It waits while the record is frozen, and is marked on
        /// the record to run later, so that what still reads the record sees its value, and any external state that the delete trigger
        /// removes:</para>
        /// <list type="bullet">
        /// <item><b>By a flush:</b> a ReadOnly flush is reading the record from the live page, or may start to: it runs the OnFlush trigger and
        /// the read-only observer on the record, then writes it. The disposal waits until FlushedUntilAddress passes the record, so the flush
        /// writes the value, and the delete trigger runs after the OnFlush trigger. On a NullDevice main log, whose flush writes nothing, the
        /// record is frozen only while the OnFlush trigger and the read-only observer may still read it.</item>
        /// <item><b>By a checkpoint:</b> a Snapshot checkpoint captured the record, or the checkpoint still needs the record's <c>(v)</c> image,
        /// which includes its value and, for an application such as Garnet's RangeIndex, external state that the delete trigger would remove.
        /// On a real main-log device the disposal also waits only until FlushedUntilAddress passes the record: the Snapshot flush completes a
        /// page before that page's ReadOnly flush can, and below the Snapshot's range it reads nothing. So a record already below
        /// FlushedUntilAddress, whose <c>(v)</c> image is on disk, is disposed at once. On a NullDevice main log, FlushedUntilAddress advances
        /// without anything being written, so the disposal waits until the checkpoint ends.</item>
        /// <item><b>By a streaming snapshot's scan:</b> the scan pushes the latest version of each key below the tail it sampled, so it pushes
        /// a record that an operation supersedes after the sample. While it runs, the disposal of a record at or above where it started waits,
        /// durable or not, until the scan ends.</item>
        /// </list>
        /// <para>The drain that follows a flush completion, which the allocator's drain worker runs, runs a marked disposal once FlushedUntilAddress
        /// passes the record. It leaves one that a hold
        /// covers: the streaming scan's, or a checkpoint's on a NullDevice main log. The drain at the end of the hold runs those, and eviction
        /// runs any mark it reaches first. Marking a frozen record is safe although the flush writes the live page, <see cref="RecordInfo"/>
        /// included: the flush never changes <see cref="RecordInfo"/> in memory, it is one aligned word, so a device sees it with or without the
        /// mark, and every read from disk strips the mark. The freeze holds back what the record's readers must not see: the disposal, which
        /// releases the value and runs the delete trigger, and an elision, which invalidates the record.</para>
        /// <para>A marked source must stay valid, because the drain and eviction skip invalid records; see <see cref="DetachBypassedSource{TInput, TOutput, TContext, TSessionFunctionsWrapper}"/>.</para>
        /// </remarks>
        /// <returns>True if the disposal of a deleted source was marked to run later, rather than run now</returns>
        private bool ReleaseSupersededSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord source, bool deleted, SnapshotObjectLogState capturingSnapshot = null)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // A read-cache copy is never frozen, because no flush or checkpoint reads the read cache, and its main-log record keeps the key's
            // delete trigger. Release only its value, through the read cache, which charged that value's heap at promotion.
            if (stackCtx.recSrc.HasReadCacheSrc)
            {
                readcache.ReleaseCopyUpdatedSourceValue(ref source);
                return false;
            }

            if (!deleted)
            {
                hlog.ReleaseCopyUpdatedSourceInPlace(ref source, capturingSnapshot);
                return false;
            }

            var address = stackCtx.recSrc.LogicalAddress;

            // A streaming snapshot's scan may still push the record, whether or not the record is durable, so the disposal waits.
            var heldByCheckpoint = hlogBase.IsHeldForStreamingScan(address)
                || ((capturingSnapshot is not null || IsFrozenForCheckpoint<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, address, source.Info))
                    && (hlogBase.IsNullDevice || address >= hlogBase.FlushedUntilAddress));
            if (!heldByCheckpoint && !hlog.IsFrozenForFlush(address))
            {
                ReleaseInPlace(ref source, DisposeReason.Deleted);
                return false;
            }

            // The drain and eviction run the mark. If the drain has already passed the record, the allocator sees that and disposes the record
            // itself, unless a hold covers it, whose end runs the mark.
            hlog.DeferDispose(ref source, address);
            return true;
        }

        /// <summary>
        /// Detach a source record that the operation's new record now bypasses, the new record having taken the source's PreviousAddress before
        /// the compare-and-swap that put it in the chain. The source is elided, or sealed if it must stay valid.
        /// </summary>
        /// <param name="sessionFunctions">The session, whose phase says whether a checkpoint is in progress</param>
        /// <param name="stackCtx">The operation's context, whose record source is the bypassed record</param>
        /// <param name="source">The bypassed record, already released by <see cref="ReleaseSupersededSource{TInput, TOutput, TContext, TSessionFunctionsWrapper}"/> if the operation releases it</param>
        /// <param name="disposalDeferred">What <see cref="ReleaseSupersededSource{TInput, TOutput, TContext, TSessionFunctionsWrapper}"/> returned for a deleted source; false otherwise</param>
        /// <remarks>
        /// <para>The operation chose to bypass the source before it allocated the new record, when nothing froze the source. A freeze can begin
        /// after that choice. The allocation can refresh the epoch, which can run a ReadOnly flush's start; another thread can run that start, for
        /// an epoch bump this operation did not hold back; and a streaming snapshot's scan publishes its hold at any time. So the source is elided
        /// only if its disposal was not deferred and it is still not frozen.</para>
        /// <para>A source that stays is sealed, not invalidated. A marked source must stay valid, because the drain and eviction skip invalid
        /// records, so its delete trigger would never run, and the drain may already be disposing it. A frozen source must stay valid because a
        /// flush, a checkpoint or a scan still reads it. The new record bypasses the source, so no operation reaches it through the chain.</para>
        /// <para>The freeze is read after the compare-and-swap. A streaming snapshot publishes its hold before it samples the tail, with a full
        /// fence between, so if this does not see the hold, the new record is below the sampled tail and the scan pushes it, not the source.</para>
        /// </remarks>
        /// <returns>True if the source stays valid, sealed. False if it was elided: it may already be on the free list, and another thread may
        /// be reusing it, so the caller must not read it again.</returns>
        private bool DetachBypassedSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord source, bool disposalDeferred)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (disposalDeferred || IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, source.Info))
            {
                source.InfoRef.Seal();
                return true;
            }

            source.InfoRef.SealAndInvalidate();

            // Decide once whether the source is reused, so that it is always either reset for reuse or released. A source at or above the
            // revivifiable range is reset, which frees its fields, and put on the free list if the pool takes it. One below it is released in place
            // (ReleaseInPlace), because a scan may still copy it without a lock or resolve a copy's ids: only its value's slot changes, and its key
            // stays. The release credits the key and any value the source still holds, because eviction skips invalid records.
            var address = stackCtx.recSrc.LogicalAddress;
            if (address >= GetMinRevivifiableAddress())
                _ = TryAddToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, address, ref source);
            else
                ReleaseInPlace(ref source, DisposeReason.Elided);
            return false;
        }

        /// <summary>
        /// Release the out-of-line value of the record that an Upsert's new record has just superseded, without disposing it, so that the value
        /// does not stay in memory, counted by the size tracker, until the record's page is evicted.
        /// </summary>
        /// <param name="key">The Upsert's key</param>
        /// <param name="sessionFunctions">The session, whose phase says whether a checkpoint is in progress</param>
        /// <param name="stackCtx">The Upsert's context, whose record source is the source the Upsert found, if any</param>
        /// <param name="srcLogRecord">The source the Upsert found, if any: a read-cache copy, or a main-log record at or above ReadOnlyAddress
        /// that the Upsert sealed or that has since slipped below SafeReadOnlyAddress. Never an elided source, which may already be reused.</param>
        /// <param name="previousAddress">The new record's PreviousAddress: the head of the main-log chain that the new record was put in front of</param>
        /// <remarks>
        /// <para>The superseded main-log record is the source the Upsert found in the main log. For an Upsert that found none there, it is the
        /// chain's head, if that is in memory and is the key's record. Upsert searches only down to ReadOnlyAddress, so the head is read only
        /// here, after the new record is in the chain: first its header, and its key only if its value is out of line. A key's record that lies
        /// behind another key's record at the head keeps its value until eviction.</para>
        /// <para>A read-cache source is a copy that the new record's compare-and-swap dropped from the chain. Nothing flushes or checkpoints
        /// it, so its value is released through the read cache, whose tracker charged the value. The key's main-log record may also be in
        /// memory, at the head, so the head is checked as well.</para>
        /// <para>A tombstone's value was released when it was deleted. A closed head is already superseded or elided.</para>
        /// <para>The value is kept while a streaming snapshot's scan may still push the record, or a checkpoint still needs the record's
        /// <c>(v)</c> image and that image is not yet durable. These are the conditions under which a deleted source's disposal waits; see
        /// <see cref="ReleaseSupersededSource{TInput, TOutput, TContext, TSessionFunctionsWrapper}"/>. A kept value stays until eviction. A
        /// flush that is walking the record does not hold the release back, as it does not hold back a CopyUpdate's: the release changes none
        /// of the record's bytes and does not dispose the value, so the flush writes either the value or a null value.</para>
        /// <para>The Upsert holds its bucket's lock, so no other operation changes the superseded record meanwhile. A scan that copies the
        /// record without a lock may report it with its value or without it, as it may a CopyUpdate's source.</para>
        /// </remarks>
        private void ReleaseUpsertSupersededValue<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TKey key, TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord srcLogRecord, long previousAddress)
            where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (!hlog.HasObjectLog)
                return;

            if (stackCtx.recSrc.HasMainLogSrc)
            {
                Debug.Assert(srcLogRecord.Info.Valid, "An Upsert's found source stays valid unless it was elided");
                if (!srcLogRecord.Info.Tombstone)
                    ReleaseUpsertSupersededMainLogValue<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref srcLogRecord, stackCtx.recSrc.LogicalAddress);
                return;
            }

            if (stackCtx.recSrc.HasReadCacheSrc)
                readcache.ReleaseUpsertSourceInPlace(ref srcLogRecord);

            if (previousAddress < hlogBase.HeadAddress)
                return;
            var head = hlog.CreateLogRecord(previousAddress);
            var info = head.Info;
            if (info.IsClosed || info.Tombstone || head.DataHeader.ValueIsInline || !storeFunctions.KeysEqual(key, head))
                return;

            // A deleted source whose disposal waits is superseded by the record that deleted it, which lies above it in the chain.
            Debug.Assert(!info.DeferredDispose, "A record whose disposal is deferred is never the head of its chain");
            ReleaseUpsertSupersededMainLogValue<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref head, previousAddress);
        }

        /// <summary>Release the value of a main-log record that an Upsert has superseded, unless a streaming snapshot's scan or a checkpoint still
        /// needs it; see <see cref="ReleaseUpsertSupersededValue{TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper}"/>.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ReleaseUpsertSupersededMainLogValue<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref LogRecord record, long address)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (hlogBase.IsHeldForStreamingScan(address)
                    || (IsFrozenForCheckpoint<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, address, record.Info)
                        && (hlogBase.IsNullDevice || address >= hlogBase.FlushedUntilAddress)))
                return;
            hlog.ReleaseUpsertSourceInPlace(ref record);
        }

        /// <summary>
        /// Delete an expired source in place and elide it, when an RMW expires it and no new record replaces it: an ExpireAndStop from
        /// NeedCopyUpdate, or an expiration after which NeedInitialUpdate declines. The caller has checked that the source is elidable and not
        /// frozen.
        /// </summary>
        /// <remarks>
        /// The source is disposed here rather than released through <see cref="ReleaseSupersededSource{TInput, TOutput, TContext, TSessionFunctionsWrapper}"/>,
        /// which would mark the disposal of a source frozen since the check: the elision invalidates the source, and the drain and eviction skip
        /// invalid records. Below ReadOnlyAddress a scan may copy the source without a lock, so its value is released in place. At or above it
        /// the source is converted: if the elision fails, the tombstone left in the chain may be revivified there, which needs an inline value.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void DeleteAndElideExpiredSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord source)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (stackCtx.recSrc.LogicalAddress < hlogBase.ReadOnlyAddress)
                ReleaseInPlace(ref source, DisposeReason.Deleted);
            else
                OnDispose(ref source, DisposeReason.Deleted);
            source.InfoRef.SetTombstone();
            source.InfoRef.SetModified();

            // Elide from hei, and try to either do in-chain tombstoning or free list transfer.
            HandleRecordElision<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref source);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private (bool elided, bool added) TryElideAndTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Try to CAS out of the hashtable and if successful, add it to the free list.
            Debug.Assert(logRecord.Info.IsSealed, "Expected a Sealed record in TryElideAndTransferToFreeList");

            if (!stackCtx.hei.TryElide())
                return (false, false);

            return (true, TryTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, stackCtx.recSrc.LogicalAddress, ref logRecord));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, long logicalAddress, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // The record has been CAS'd out of the hashtable or elided from the chain, so add it to the free list.
            Debug.Assert(logRecord.Info.IsClosed, "Expected a Closed record in TryTransferToFreeList");

            // If its address is not revivifiable, leave it orphaned and invalid, and untouched: the caller releases it, or credits what it holds.
            if (logicalAddress < GetMinRevivifiableAddress())
                return false;
            return TryAddToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, logicalAddress, ref logRecord);
        }

        /// <summary>Reset the closed record at <paramref name="logicalAddress"/> for reuse, freeing its out-of-line fields, and add it to the free
        /// list if the pool takes it.</summary>
        /// <returns>Whether the free list took the record. If it did not, the record stays invalid, with its fields freed and its heap credited.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryAddToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, long logicalAddress, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(logRecord.Info.IsClosed, "Expected a Closed record in TryAddToFreeList");

            // Application-level dispose (storeFunctions.OnDispose) was already called at the delete site. Call hlog.OnDispose with
            // RevivificationFreeList to free the record's out-of-line fields for freelist reuse: a deletion leaves the key, and a deletion
            // released in place (ReleaseInPlace) also leaves the value's slot, holding a placeholder.
            OnDispose(ref logRecord, DisposeReason.RevivificationFreeList);

            return RevivificationManager.TryAdd(logicalAddress, ref logRecord, ref sessionFunctions.Ctx.RevivificationStats);
        }

        /// <summary>Credit the size tracker with the overflow key of an elided record that keeps it. An insert charged the key, and eviction skips
        /// invalid records, so the key would otherwise stay counted after its page is freed.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void CreditElidedKeyHeapSpace(ref LogRecord logRecord)
        {
            if (logRecord.DataHeader.KeyIsOverflow)
                hlogBase.logSizeTracker?.IncrementSize(-logRecord.KeyOverflow.HeapMemorySize);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]      // Do not try to inline this, to keep TryAllocateRecord lean
        bool TryTakeFreeRecord<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, in RecordSizeInfo sizeInfo, long minRevivAddress,
                    out long logicalAddress, out long physicalAddress)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Caller checks for UseFreeRecordPool
            if (RevivificationManager.TryTake(sizeInfo.ActualInlineRecordSize, minRevivAddress, out logicalAddress, ref sessionFunctions.Ctx.RevivificationStats))
            {
                var logRecord = hlog.CreateLogRecord(logicalAddress);
                Debug.Assert(logRecord.Info.IsSealed, "TryTakeFreeRecord: recordInfo should still have the revivification Seal");

                // Preserve the Sealed bit due to checkpoint/recovery; see RecordInfo.WriteInfo.
                physicalAddress = logRecord.physicalAddress;
                return true;
            }

            // No free record available.
            logicalAddress = physicalAddress = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SetRecordInvalid(long logicalAddress)
        {
            // This is called on exception recovery for a newly-inserted record.
            var localLog = IsReadCache(logicalAddress) ? readcacheBase : hlogBase;
            LogRecord.GetInfoRef(localLog.GetPhysicalAddress(logicalAddress)).SetInvalid();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CASRecordIntoChain(long newLogicalAddress, ref LogRecord newLogRecord, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            // Latch-free read cache: the only structural CAS is on the hash-table entry. The new record's PreviousAddress is
            // already the first main-log address (recSrc.LatestLogicalAddress), so CAS'ing it into the hash entry atomically
            // commits the record and *detaches* (drops) any read-cache prefix from the reachable chain. We never splice into
            // the read-cache/main-log boundary (no interior-record CAS). Dropped read-cache records are orphaned and reclaimed
            // by ReadCacheEvict when their page is closed. This keeps the head monotonic (it only advances to the new record,
            // never back to a superseded read-cache address), which is what makes the operation correct without a bucket latch.
            var result = stackCtx.hei.TryCAS(newLogicalAddress);
            if (result)
                newLogRecord.InfoRef.UnsealAndValidate();
            return result;
        }

        // Called after BlockAllocate or anything else that could shift HeadAddress, to return false for RETRY as needed.
        // The caller still rechecks that the BlockAllocated address is above the position it will insert at.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool VerifyInMemoryAddresses(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            // If we have an in-memory source that fell below HeadAddress, return false and the caller will RETRY_LATER.
            // (We no longer need to guard the read-cache prefix boundary here: with the latch-free design nothing
            // consumes the boundary after FindInReadCache - the update detaches and the promotion head-inserts via the
            // hash-entry CAS, which itself fails if the prefix was concurrently evicted and the head changed.)
            // Read-cache source addresses carry a flag bit; HeadAddress is an absolute allocator address.
            return !(stackCtx.recSrc.HasInMemorySrc && AbsoluteAddress(stackCtx.recSrc.LogicalAddress) < stackCtx.recSrc.AllocatorBase.HeadAddress);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindOrCreateTagAndTryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Ephemeral must lock the bucket before traceback, to prevent revivification from yanking the record out from underneath us.
            // Manual locking already automatically locks the bucket. hei already has the key's hashcode.
            FindOrCreateTag(ref stackCtx.hei, hlogBase.BeginAddress);
            if (!TryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the record in hei.entry may have been elided, so make sure we don't have a stale address in hei.entry.
            stackCtx.hei.SetToCurrent();
            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindTagAndTryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Ephemeral must lock the bucket before traceback, to prevent revivification from yanking the record out from underneath us.
            // Manual locking already automatically locks the bucket. hei already has the key's hashcode.
            internalStatus = OperationStatus.NOTFOUND;
            if (!FindTag(ref stackCtx.hei) || !TryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the record in hei.entry may have been elided, so make sure we don't have a stale address in hei.entry.
            stackCtx.hei.SetToCurrent();
            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindTagAndTryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Ephemeral must lock the bucket before traceback, to prevent revivification from yanking the record out from underneath us.
            // Manual locking already automatically locks the bucket. hei already has the key's hashcode.
            internalStatus = OperationStatus.NOTFOUND;
            if (!FindTag(ref stackCtx.hei) || !TryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the record in hei.entry may have been elided, so make sure we don't have a stale address in hei.entry.
            stackCtx.hei.SetToCurrent();
            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            return true;
        }


        // Note: We do not currently consider this reuse for mid-chain records (records past the HashBucket), because TracebackForKeyMatch would need
        //  to return the next-higher record whose .PreviousAddress points to this one, *and* we'd need to make sure that record was not revivified out.
        //  Also, we do not consider this in-chain reuse for records with different keys, because we don't get here if the keys don't match.
        [MethodImpl(MethodImplOptions.NoInlining)]  // Do not inline, to keep caller lean
        private void HandleRecordElision<TInput, TOutput, TContext, TSessionFunctionsWrapper>(
            TSessionFunctionsWrapper sessionFunctions, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord srcLogRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // The record was released where it was deleted: disposed (OnDispose with DisposeReason.Deleted) in the mutable region, or released in
            // place (ReleaseInPlace) below ReadOnlyAddress. Either way it keeps its key. This method only handles chain management, and credits the
            // overflow key of a record it leaves invalid, because eviction skips invalid records.

            if (!RevivificationManager.IsEnabled)
            {
                // We are not doing revivification, so we just want to remove the record from the tag chain so we don't potentially do an IO later for key 
                // traceback. If we succeed, we need to SealAndInvalidate. It's fine if we don't succeed here; this is just tidying up the HashBucket. 
                if (stackCtx.hei.TryElide())
                {
                    srcLogRecord.InfoRef.SealAndInvalidate();
                    CreditElidedKeyHeapSpace(ref srcLogRecord);
                }
                return;
            }

            if (RevivificationManager.UseFreeRecordPool)
            {
                // For non-FreeRecordPool revivification, we leave the record in as a normal tombstone so we can revivify it in the chain for the same key.
                // For FreeRecord Pool we must first Seal here, even if we're using the LockTable, because the Sealed state must survive this Delete() call.
                // We invalidate it also for checkpoint/recovery consistency (this removes Sealed bit so Scan would enumerate records that are not in any
                // tag chain--they would be in the freelist if the freelist survived Recovery), but we restore the Valid bit if it is returned to the chain,
                // which due to epoch protection is guaranteed to be done before the record can be written to disk and violate the "No Invalid records in
                // tag chain" invariant.
                srcLogRecord.InfoRef.SealAndInvalidate();

                // TODO: Reviv stats are added to SessionFunction's stats and not revivification manager - check why
                Debug.Assert(stackCtx.recSrc.LogicalAddress < hlogBase.ReadOnlyAddress || srcLogRecord.Info.Tombstone, $"Unexpected loss of Tombstone; Record should have been XLocked or SealInvalidated. RecordInfo: {srcLogRecord.Info.ToString()}");
                var (isElided, isAdded) = TryElideAndTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord);

                if (!isElided)
                {
                    // Leave this in the chain as a normal Tombstone; we aren't going to add a new record so we can't leave this one sealed.
                    srcLogRecord.InfoRef.UnsealAndValidate();
                    return;
                }

                // The free list has the record, and another thread may already be reusing it.
                if (isAdded)
                    return;

                if (RevivificationManager.restoreDeletedRecordsIfBinIsFull)
                {
                    // The record was not added to the freelist, but was elided. See if we can put it back in as a normal Tombstone. Since we just
                    // elided it and the elision criteria is that it is the only above-BeginAddress record in the chain, and elision sets the
                    // HashBucketEntry.word to 0, it means we do not expect any records for this key's tag to exist after the elision. Therefore,
                    // we can re-insert the record iff the HashBucketEntry's address is <= kTempInvalidAddress.
                    // TODO: If the key was Overflow, it was cleared if isElided
                    stackCtx.hei = new(stackCtx.hei.hash);
                    FindOrCreateTag(ref stackCtx.hei, hlogBase.BeginAddress);

                    if (stackCtx.hei.entry.Address <= kTempInvalidAddress && stackCtx.hei.TryCAS(stackCtx.recSrc.LogicalAddress))
                    {
                        srcLogRecord.InfoRef.UnsealAndValidate();
                        return;
                    }
                }

                // The record stays out of the chain and off the free list, invalid. If the pool refused it, its transfer has already freed and
                // credited the key; if it is below the revivifiable range, it was not transferred and still holds the key.
                CreditElidedKeyHeapSpace(ref srcLogRecord);
            }
        }
    }
}