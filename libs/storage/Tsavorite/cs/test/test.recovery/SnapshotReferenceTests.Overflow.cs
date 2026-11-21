// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;
using SharedListSerializer = Tsavorite.test.recovery.CheckpointSharedObjectMutationTests.SharedListSerializer;

namespace Tsavorite.test.recovery
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;

    /// <summary>
    /// The overflow-value counterparts of the object tests. A (v+1) CopyUpdate that keeps an overflow value's length gives the new record the
    /// source's array, and its PostCopyUpdater then changes that array, so a Snapshot checkpoint captures the source's (v) value first and
    /// points the source's value slot at its sentinel.
    /// </summary>
    internal partial class SnapshotReferenceTests
    {
        const int OverflowValueLength = 1000;
        const byte InitialFill = 1;
        const byte CapturedFill = 2;
        const byte LaterFill = 3;

        /// <summary>RMW input: the byte every byte of the value becomes, and how many bytes a CopyUpdate adds to the value.</summary>
        internal struct FillInput
        {
            internal byte fill;
            internal int growBy;
        }

        /// <summary>Read output: the value, and the address of the record it came from.</summary>
        internal sealed class FillOutput
        {
            internal byte[] value;
            internal long address;
        }

        /// <summary>
        /// RMW fills the value with <see cref="FillInput.fill"/>, keeping its length unless <see cref="FillInput.growBy"/> asks a CopyUpdate to
        /// grow it. As Garnet's SETBIT, BITFIELD and SETRANGE do, CopyUpdater only copies the source, which shares its overflow array with the
        /// new record when the length is kept, and PostCopyUpdater makes the change.
        /// </summary>
        internal sealed class FillFunctions : SessionFunctionsBase<FillInput, FillOutput, Empty>
        {
            /// <summary>If set, PostCopyUpdater throws before it changes the value, as a faulty application's might.</summary>
            internal bool ThrowInPostCopyUpdater;

            /// <summary>If set, PostCopyUpdater returns <see cref="RMWAction.WrongType"/> before it changes the value.</summary>
            internal bool WrongTypeInPostCopyUpdater;

            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref FillInput input, ref FillOutput output, ref ReadInfo readInfo)
            {
                output.value = srcLogRecord.ValueSpan.ToArray();
                output.address = readInfo.Address;
                return true;
            }

            public override bool InitialUpdater(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref FillInput input, ref FillOutput output, ref RMWInfo rmwInfo)
            {
                logRecord.ValueSpan.Fill(input.fill);
                return true;
            }

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref FillInput input, ref FillOutput output, ref RMWInfo rmwInfo)
            {
                if (input.growBy != 0)
                    return false;
                logRecord.ValueSpan.Fill(input.fill);
                return true;
            }

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo,
                    ref FillInput input, ref FillOutput output, ref RMWInfo rmwInfo)
                => dstLogRecord.TryCopyFrom(in srcLogRecord, in sizeInfo);

            public override bool PostCopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo,
                ref FillInput input, ref FillOutput output, ref RMWInfo rmwInfo)
            {
                if (ThrowInPostCopyUpdater)
                    throw new InvalidOperationException("Injected PostCopyUpdater failure");
                if (WrongTypeInPostCopyUpdater)
                {
                    rmwInfo.Action = RMWAction.WrongType;
                    return false;
                }
                dstLogRecord.ValueSpan.Fill(input.fill);
                return true;
            }

            public override RecordFieldInfo GetRMWModifiedFieldInfo<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref FillInput input)
                => new() { KeySize = srcLogRecord.Key.Length, ValueSize = srcLogRecord.ValueSpan.Length + input.growBy };

            public override RecordFieldInfo GetRMWInitialFieldInfo<TKey>(TKey key, ref FillInput input)
                => new() { KeySize = key.KeyBytes.Length, ValueSize = OverflowValueLength };
        }

        TsavoriteKV<ClassStoreFunctions, ClassAllocator> CreateOverflowStore(bool overflowKeys = false)
            => new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                MutableFraction = 0.9,
                LogMemorySize = 1L << 16,
                PageSize = 1L << 13,
                SegmentSize = MainLogSegmentSize,
                ObjectLogSegmentSize = ObjectLogSegmentSize,
                MaxInlineKeySize = overflowKeys ? 0 : KVSettings.DefaultMaxInlineKeySize,
                MaxInlineValueSize = 0,
                CheckpointDir = dir
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new SharedListSerializer())
             , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        static long UpsertOverflow(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, int key, byte fill)
        {
            using var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions());
            var address = store.Log.TailAddress;
            var value = new byte[OverflowValueLength];
            value.AsSpan().Fill(fill);
            _ = session.BasicContext.Upsert(new TestObjectKey { key = key }, value.AsSpan(), Empty.Default);
            return address;
        }

        static void FillRmw(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, int key, byte fill, int growBy = 0)
        {
            using var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions());
            FillInput input = new() { fill = fill, growBy = growBy };
            FillOutput output = new();
            var status = session.BasicContext.RMW(new TestObjectKey { key = key }, ref input, ref output);
            if (status.IsPending)
                _ = session.BasicContext.CompletePending(wait: true);
        }

        static OverflowByteArray GetValueOverflow(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, long address)
        {
            Assert.That(store.hlogBase._wrapper.CreateLogRecord(address).TryGetOutOfLineComponents(out _, out var valueOverflow, out _), Is.True,
                $"The record at {address} has no resolvable value");
            return valueOverflow;
        }

        /// <summary>Run a (v+1) CopyUpdate of the overflow source at <paramref name="sourceAddress"/>, and check what it left in the source.</summary>
        /// <param name="store">The store</param>
        /// <param name="sourceAddress">The source record's address</param>
        /// <param name="expectCapture">Whether the CopyUpdate captures the source, which marks it and detaches it from the shared array</param>
        /// <param name="key">The source's key</param>
        /// <param name="expectStampUnchanged">Whether a flush of this checkpoint already published the source, so the CopyUpdate must leave its
        /// stamp alone</param>
        static void RmwOverflowSource(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, long sourceAddress, bool expectCapture, int key = 1,
            bool expectStampUnchanged = false)
        {
            var priorStamp = store.hlogBase._wrapper.CreateLogRecord(sourceAddress).GetObjectLogRecordRef();
            var newRecordAddress = store.Log.TailAddress;
            FillRmw(store, key, CapturedFill);
            Assert.That(store.hlogBase._wrapper.CreateLogRecord(newRecordAddress).Info.IsInNewVersion, Is.True, "The RMW was not a (v+1) CopyUpdate");

            Assert.That(store.hlogBase.ActiveSnapshotObjectLog, Is.Not.Null, "The Snapshot checkpoint is not capturing");
            Assert.That(SourceIsMarked(store, sourceAddress), Is.EqualTo(expectCapture),
                expectCapture ? "The RMW did not capture the source's (v) value" : "The RMW captured a source whose (v) value a ReadOnly flush had written");
            if (expectStampUnchanged)
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(sourceAddress).GetObjectLogRecordRef(), Is.EqualTo(priorStamp),
                    "The RMW restamped a source that a flush had already published");

            // A captured source is detached from the array its new record changes. Any other source here was declined because a ReadOnly flush
            // had written it, so the checkpoint needs no image of it, and the CopyUpdate releases its share of the array.
            var sourceValue = GetValueOverflow(store, sourceAddress);
            var newValue = GetValueOverflow(store, newRecordAddress);
            Assert.That(sourceValue.IsSentinel, Is.True, "The source still references the array its new record changes");
            if (expectCapture)
                Assert.That(ReferenceEquals(sourceValue.Array, store.hlogBase.ActiveSnapshotObjectLog.OverflowSentinel.Array), Is.True,
                    "The captured source references another checkpoint's sentinel");
            else
                Assert.That(ReferenceEquals(sourceValue.Array, OverflowByteArray.Released.Array), Is.True,
                    "The source that was not captured must hold the released sentinel");
            Assert.That(newValue.IsSentinel, Is.False, "The new record lost its array");
        }

        /// <summary>
        /// A CopyUpdate that changes an overflow value's length copies the value into the new record's own array, so it captures nothing, and
        /// the source keeps its array, which still holds the (v) value the checkpoint's flushes write; recovery returns that value.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoveryReadsTheSupersededOverflowValueWhenTheCopyUpdateChangesItsLength([Values] bool overflowKeys)
        {
            Guid token;
            long sourceAddress;
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                // A first record, so that the source's address is the tail its upsert reads.
                _ = UpsertOverflow(store, 2, InitialFill);
                sourceAddress = UpsertOverflow(store, 1, InitialFill);

                var pause = new PauseAtPhase(Phase.WAIT_INDEX_CHECKPOINT);
                store.stateMachineDriver.UnsafeRegisterCallback(pause);
                try
                {
                    Assert.That(store.TryInitiateFullCheckpoint(out token, CheckpointType.Snapshot), Is.True);
                    Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True, "The checkpoint did not reach IN_PROGRESS");
                    var newAddress = store.Log.TailAddress;
                    FillRmw(store, 1, LaterFill, growBy: 8);
                    Assert.That(store.hlogBase._wrapper.CreateLogRecord(newAddress).Info.IsInNewVersion, Is.True, "The RMW was not a (v+1) CopyUpdate");
                    Assert.That(SourceIsMarked(store, sourceAddress), Is.False, "A source whose new record has its own array needs no capture");
                    Assert.That(GetValueOverflow(store, sourceAddress).IsSentinel, Is.False, "The source must keep the array that holds its (v) value");
                }
                finally
                {
                    pause.Release.Set();
                }
                await store.CompleteCheckpointAsync().ConfigureAwait(false);
            }
            finally
            {
                store.Dispose();
            }

            store = CreateOverflowStore(overflowKeys);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                ReadOverflowVersion(store, 1, sourceAddress, InitialFill, "a CopyUpdate that changed the value's length");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// A PostCopyUpdater that throws after the CopyUpdate captured a shared overflow value leaves the source as it was: unmarked, with its
        /// stamp, and still holding the array, which is the key's live value again; a read finds it in memory and, once the ReadOnly flush has
        /// written it, on disk. The checkpoint fails, because PostCopyUpdater may have changed the array before it threw.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task PostCopyUpdaterThatThrowsUndoesTheOverflowCaptureAndFailsTheCheckpoint([Values] bool overflowKeys)
        {
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                // A first record, so that the source's address is the tail its upsert reads.
                _ = UpsertOverflow(store, 2, InitialFill);
                var sourceAddress = UpsertOverflow(store, 1, InitialFill);
                var sourceArray = GetValueOverflow(store, sourceAddress).Array;
                var priorStamp = store.hlogBase._wrapper.CreateLogRecord(sourceAddress).GetObjectLogRecordRef();

                var pause = new PauseAtPhase(Phase.WAIT_INDEX_CHECKPOINT);
                store.stateMachineDriver.UnsafeRegisterCallback(pause);
                ValueTask completion;
                try
                {
                    Assert.That(store.TryInitiateFullCheckpoint(out _, CheckpointType.Snapshot), Is.True);
                    Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True, "The checkpoint did not reach IN_PROGRESS");

                    var newAddress = store.Log.TailAddress;
                    using (var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions { ThrowInPostCopyUpdater = true }))
                    {
                        FillInput input = new() { fill = CapturedFill };
                        FillOutput output = new();
                        _ = Assert.Throws<InvalidOperationException>(() => session.BasicContext.RMW(new TestObjectKey { key = 1 }, ref input, ref output));
                    }
                    Assert.That(store.Log.TailAddress, Is.GreaterThan(newAddress), "Precondition: the RMW was a CopyUpdate");
                    Assert.That(store.hlogBase.ActiveSnapshotObjectLog, Is.Not.Null, "Precondition: the Snapshot checkpoint is capturing");

                    Assert.That(SourceIsMarked(store, sourceAddress), Is.False, "The aborted capture marked the source");
                    Assert.That(store.hlogBase._wrapper.CreateLogRecord(sourceAddress).GetObjectLogRecordRef(), Is.EqualTo(priorStamp),
                        "The aborted capture stamped the source");
                    Assert.That(GetValueOverflow(store, sourceAddress).Array, Is.SameAs(sourceArray), "The aborted capture detached the source from its array");

                    // Observe the checkpoint before releasing it: once it has aborted, CompleteCheckpointAsync has no checkpoint to report on.
                    completion = store.CompleteCheckpointAsync();
                }
                finally
                {
                    pause.Release.Set();
                }
                _ = Assert.CatchAsync<TsavoriteException>(async () => await completion.ConfigureAwait(false),
                    "A checkpoint whose capture was aborted must not complete");

                // The source is the key's live record again. A read in memory reports the address of the chain's head, here the new record that
                // the exception invalidated, so check the value it returns; a read from disk reports the source's address.
                using (var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions()))
                {
                    FillInput input = new();
                    FillOutput output = new();
                    var status = session.BasicContext.Read(new TestObjectKey { key = 1 }, ref input, ref output);
                    Assert.That(status.Found, Is.True, "The key was not found in memory after the aborted capture");
                    Assert.That(output.value, Has.Length.EqualTo(OverflowValueLength).And.All.EqualTo(InitialFill),
                        "A read in memory after the aborted capture must return the source's value");
                }
                store.Log.FlushAndEvict(wait: true);
                ReadOverflowVersion(store, 1, sourceAddress, InitialFill, "from disk after the aborted capture");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// A PostCopyUpdater that returns <see cref="RMWAction.WrongType"/> after the CopyUpdate captured a shared overflow value still leaves the
        /// new record in the chain, holding the array. The capture's completion credits the source's share of the array, as on success, so the
        /// new record is charged for the array, as on success: the size tracker counts the array once, and evicting every record credits
        /// exactly what the records were charged.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task PostCopyUpdaterWrongTypeAfterAnOverflowCaptureCountsTheArrayOnce()
        {
            const long TargetSize = 1L << 16;
            var store = CreateOverflowStore();
            try
            {
                var tracker = new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, TargetSize, TargetSize / 8, TargetSize / 16, logger: null);
                store.Log.SetLogSizeTracker(tracker);

                // A first record, so that the source's address is the tail its upsert reads.
                _ = UpsertOverflow(store, 2, InitialFill);
                var sourceAddress = UpsertOverflow(store, 1, InitialFill);
                var sharedArray = GetValueOverflow(store, sourceAddress).Array;
                var heapBefore = tracker.LogHeapSizeBytes;

                var pause = new PauseAtPhase(Phase.WAIT_INDEX_CHECKPOINT);
                store.stateMachineDriver.UnsafeRegisterCallback(pause);
                try
                {
                    Assert.That(store.TryInitiateFullCheckpoint(out _, CheckpointType.Snapshot), Is.True);
                    Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True, "The checkpoint did not reach IN_PROGRESS");

                    var newAddress = store.Log.TailAddress;
                    using (var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions { WrongTypeInPostCopyUpdater = true }))
                    {
                        FillInput input = new() { fill = CapturedFill };
                        FillOutput output = new();
                        _ = session.BasicContext.RMW(new TestObjectKey { key = 1 }, ref input, ref output);
                    }
                    Assert.That(SourceIsMarked(store, sourceAddress), Is.True, "Precondition: the CopyUpdate captured the source");
                    Assert.That(GetValueOverflow(store, newAddress).Array, Is.SameAs(sharedArray), "Precondition: the new record keeps the shared array");
                    Assert.That(tracker.LogHeapSizeBytes, Is.EqualTo(heapBefore),
                        "The array the new record keeps must be counted once: charged to the new record as the capture credits the source");
                }
                finally
                {
                    pause.Release.Set();
                }
                await store.CompleteCheckpointAsync().ConfigureAwait(false);

                store.Log.FlushAndEvict(wait: true);
                Assert.That(tracker.LogHeapSizeBytes, Is.Zero, "Eviction must credit exactly what the records were charged");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// A CopyUpdate that keeps an overflow value's length gives the new record the source's array. Outside a checkpoint it releases the
        /// source's share at once, leaving the released sentinel in the source's slot, so the size tracker counts the array once rather than
        /// once per record; and evicting every record credits exactly what the records were charged.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void CopyUpdateOfASharedOverflowValueCountsTheArrayOnce()
        {
            const long TargetSize = 1L << 16;
            var store = CreateOverflowStore();
            try
            {
                var tracker = new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, TargetSize, TargetSize / 8, TargetSize / 16, logger: null);
                store.Log.SetLogSizeTracker(tracker);

                // An earlier record for the key keeps the source in a chain, so the CopyUpdate does not elide it.
                _ = UpsertOverflow(store, 1, InitialFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                var sourceAddress = UpsertOverflow(store, 1, CapturedFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                var sharedArray = GetValueOverflow(store, sourceAddress).Array;
                var heapBefore = tracker.LogHeapSizeBytes;

                var newAddress = store.Log.TailAddress;
                FillRmw(store, 1, LaterFill);
                Assert.That(GetValueOverflow(store, newAddress).Array, Is.SameAs(sharedArray), "Precondition: the new record shares the source's array");
                Assert.That(GetValueOverflow(store, sourceAddress).Array, Is.SameAs(OverflowByteArray.Released.Array),
                    "The CopyUpdate did not release the source's share of the array");
                Assert.That(tracker.LogHeapSizeBytes, Is.EqualTo(heapBefore),
                    "The array the two records share must be counted once, and the released sentinel not at all");

                store.Log.FlushAndEvict(wait: true);
                Assert.That(tracker.LogHeapSizeBytes, Is.Zero, "Eviction must credit exactly what the records were charged");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// A Delete of a durable source releases its overflow value in place: the source's slot gets the released sentinel, and the size tracker
        /// is credited the array at once. The sentinel counts as no heap, so evicting every record then credits exactly what the records were
        /// charged, overflow keys included.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void DeleteReleasesAnOverflowValueInPlaceAndEvictionCreditsTheRest([Values] bool overflowKeys)
        {
            const long TargetSize = 1L << 16;
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                var tracker = new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, TargetSize, TargetSize / 8, TargetSize / 16, logger: null);
                store.Log.SetLogSizeTracker(tracker);

                // An earlier record for the key keeps the source in a chain, so the Delete seals the source rather than eliding it.
                _ = UpsertOverflow(store, 1, InitialFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                var sourceAddress = UpsertOverflow(store, 1, CapturedFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                var arraySize = GetValueOverflow(store, sourceAddress).HeapMemorySize;
                var heapBefore = tracker.LogHeapSizeBytes;

                var tombstoneAddress = store.Log.TailAddress;
                using (var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions()))
                    _ = session.BasicContext.Delete(new TestObjectKey { key = 1 });

                Assert.That(GetValueOverflow(store, sourceAddress).Array, Is.SameAs(OverflowByteArray.Released.Array),
                    "The Delete did not release the source's value in place");
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(tombstoneAddress).TryGetOutOfLineComponents(out var tombstoneKey, out _, out _), Is.True,
                    "Precondition: the Delete wrote a tombstone with a resolvable key");
                Assert.That(tracker.LogHeapSizeBytes, Is.EqualTo(heapBefore - arraySize + tombstoneKey.HeapMemorySize),
                    "The Delete must credit the source's array once, and charge only the tombstone's key");

                store.Log.FlushAndEvict(wait: true);
                Assert.That(tracker.LogHeapSizeBytes, Is.Zero, "Eviction must credit exactly what the records were charged");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// An Upsert of a key whose record is below ReadOnlyAddress releases that record's overflow value in place: the record's slot gets the
        /// released sentinel, and the size tracker is credited the array at once. Evicting every record then credits exactly what the records
        /// were charged, overflow keys included.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void UpsertReleasesTheOverflowValueOfTheRecordItSupersedes([Values] bool overflowKeys)
        {
            const long TargetSize = 1L << 16;
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                var tracker = new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, TargetSize, TargetSize / 8, TargetSize / 16, logger: null);
                store.Log.SetLogSizeTracker(tracker);

                // A first record, so that the source's address is the tail its upsert reads.
                _ = UpsertOverflow(store, 2, InitialFill);
                var sourceAddress = UpsertOverflow(store, 1, InitialFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                var heapBefore = tracker.LogHeapSizeBytes;

                var newAddress = UpsertOverflow(store, 1, CapturedFill);
                Assert.That(GetValueOverflow(store, sourceAddress).Array, Is.SameAs(OverflowByteArray.Released.Array),
                    "The Upsert did not release the overflow value of the record it superseded");
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(newAddress).TryGetOutOfLineComponents(out var newKey, out _, out _), Is.True,
                    "Precondition: the Upsert wrote a record with a resolvable key");
                Assert.That(tracker.LogHeapSizeBytes, Is.EqualTo(heapBefore + newKey.HeapMemorySize),
                    "The Upsert must charge the new record and credit the superseded array, which is the size of the new one");

                store.Log.FlushAndEvict(wait: true);
                Assert.That(tracker.LogHeapSizeBytes, Is.Zero, "Eviction must credit exactly what the records were charged");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// Scan compaction copies every record in its range into a temporary store, whose inline limit is the default, far above this store's,
        /// so the copies of overflow values are inline there; and it copies a record whose value a CopyUpdate released, whose sentinel reads as
        /// empty, as an empty value. Compaction then moves each key's latest record to the tail with its value.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("Compaction")]
        public void ScanCompactionCopiesOverflowValuesThatItsTemporaryStoreHoldsInline([Values] bool overflowKeys)
        {
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                // An earlier record for the key keeps the CopyUpdate's source in a chain, so the CopyUpdate does not elide it.
                _ = UpsertOverflow(store, 2, LaterFill);
                _ = UpsertOverflow(store, 1, InitialFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                var releasedAddress = UpsertOverflow(store, 1, CapturedFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                FillRmw(store, 1, LaterFill);
                Assert.That(GetValueOverflow(store, releasedAddress).IsSentinel, Is.True, "Precondition: the CopyUpdate released its source's value");
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

                long compactedUntil;
                using (var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions()))
                    compactedUntil = session.Compact(store.Log.SafeReadOnlyAddress, CompactionType.Scan);
                Assert.That(store.Log.BeginAddress, Is.EqualTo(compactedUntil), "Compaction did not advance BeginAddress");

                foreach (var key in new[] { 1, 2 })
                {
                    using var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions());
                    FillInput input = new();
                    FillOutput output = new();
                    var status = session.BasicContext.Read(new TestObjectKey { key = key }, ref input, ref output);
                    if (status.IsPending)
                    {
                        Assert.That(session.BasicContext.CompletePendingWithOutputs(out var completed, wait: true), Is.True);
                        (status, output) = GetSinglePendingResult(completed);
                    }
                    Assert.That(status.Found, Is.True, $"Compaction lost key {key}");
                    Assert.That(output.address, Is.GreaterThanOrEqualTo(compactedUntil), $"Key {key} was not moved above the compacted range");
                    Assert.That(output.value, Has.Length.EqualTo(OverflowValueLength), $"Key {key}'s compacted value has the wrong length");
                    Assert.That(output.value, Has.All.EqualTo(LaterFill), $"Key {key}'s compacted value holds the wrong version");
                }
            }
            finally
            {
                store.Dispose();
            }
        }

        static void ReadOverflowVersion(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, int key, long expectedAddress, byte expectedFill, string when)
        {
            using var session = store.NewSession<TestObjectKey, FillInput, FillOutput, Empty, FillFunctions>(new FillFunctions());
            FillInput input = new();
            FillOutput output = new();
            var status = session.BasicContext.Read(new TestObjectKey { key = key }, ref input, ref output);
            if (status.IsPending)
            {
                Assert.That(session.BasicContext.CompletePendingWithOutputs(out var completed, wait: true), Is.True);
                (status, output) = GetSinglePendingResult(completed);
            }
            Assert.That(status.Found, Is.True, $"The key was not found ({when})");
            Assert.That(output.address, Is.EqualTo(expectedAddress), $"Recovery resolved the key to the wrong record ({when})");
            Assert.That(output.value, Has.Length.EqualTo(OverflowValueLength), $"The recovered value has the wrong length ({when})");
            Assert.That(output.value, Has.All.EqualTo(expectedFill), $"The recovered value holds the wrong version ({when})");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task RecoveryReadsTheSupersededOverflowValue([Values] RmwOrder order, [Values] bool overflowKeys)
        {
            if (!ObjectFlushInjection.IsAvailable)
                Assert.Ignore("ObjectFlushInjection is compiled out in Release, so the flushes cannot be held.");

            var rmwBeforeCheckpointFlush = order is RmwOrder.BeforeCheckpointFlush or RmwOrder.BeforeCheckpointFlushWithoutReadOnlyFlush;
            var readOnlyFlushesTheSource = order != RmwOrder.BeforeCheckpointFlushWithoutReadOnlyFlush;
            var rmwDuringReadOnlyFlush = order is RmwOrder.DuringReadOnlyFlushBeforeSource or RmwOrder.DuringReadOnlyFlush;
            var expectCapture = order is not (RmwOrder.AfterReadOnlyFlush or RmwOrder.DuringReadOnlyFlush);
            var expectMainReference = expectCapture && readOnlyFlushesTheSource;

            using var checkpointFlushAtSource = new ManualResetEventSlim(false);
            using var releaseCheckpointFlushAtSource = new ManualResetEventSlim(false);
            using var checkpointFlushAtNextPage = new ManualResetEventSlim(false);
            using var releaseCheckpointFlushAtNextPage = new ManualResetEventSlim(false);
            using var readOnlyFlushAtSource = new ManualResetEventSlim(false);
            using var releaseReadOnlyFlushAtSource = new ManualResetEventSlim(false);

            Guid token;
            long sourceAddress;
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                var earlierAddress = UpsertOverflow(store, 2, InitialFill);
                sourceAddress = UpsertOverflow(store, 1, InitialFill);

                // Fill the source's page, then put one record on the next page for the Checkpoint Flush to be held on.
                var nextKey = 3;
                while (store.hlogBase.GetPage(store.Log.TailAddress) == store.hlogBase.GetPage(sourceAddress))
                    _ = UpsertOverflow(store, nextKey++, InitialFill);
                var nextPageAddress = UpsertOverflow(store, nextKey, InitialFill);

                var sourcePage = store.hlogBase.GetPage(sourceAddress);
                var sourcePageEnd = store.hlogBase.GetLogicalAddressOfStartOfPage(sourcePage + 1);
                Assert.That(store.hlogBase.GetPage(earlierAddress), Is.EqualTo(sourcePage), "The earlier record must share the source's page");
                Assert.That(store.hlogBase.GetPage(nextPageAddress), Is.EqualTo(sourcePage + 1));
                Assert.That(store.Log.ReadOnlyAddress, Is.LessThanOrEqualTo(sourceAddress), "The source must start in the mutable region");
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(sourceAddress).DataHeader.ValueIsOverflow, Is.True);
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(sourceAddress).DataHeader.KeyIsOverflow, Is.EqualTo(overflowKeys));

                // The same holds as in the object test: until the Checkpoint Flush is held on the next page no ReadOnly flush runs.
                var checkpointFlushHoldAddress = order switch
                {
                    RmwOrder.BeforeCheckpointFlush or RmwOrder.BeforeCheckpointFlushWithoutReadOnlyFlush => earlierAddress,
                    RmwOrder.DuringCheckpointFlush => sourceAddress,
                    _ => -1,
                };
                var nextPage = sourcePage + 1;
                var readOnlyFlushHoldPhase = order == RmwOrder.DuringReadOnlyFlushBeforeSource ? ObjectFlushPhase.AfterCapture : ObjectFlushPhase.AfterRecordWritten;
                ObjectFlushInjection.Hook = (phase, logicalAddress) =>
                {
                    if (rmwDuringReadOnlyFlush && phase == readOnlyFlushHoldPhase && logicalAddress == sourceAddress && checkpointFlushAtNextPage.IsSet
                        && !readOnlyFlushAtSource.IsSet)
                    {
                        readOnlyFlushAtSource.Set();
                        _ = releaseReadOnlyFlushAtSource.Wait(TimeSpan.FromSeconds(30));
                        return;
                    }
                    if (phase != ObjectFlushPhase.AfterRecordWritten)
                        return;
                    if (logicalAddress == checkpointFlushHoldAddress && !checkpointFlushAtSource.IsSet)
                    {
                        checkpointFlushAtSource.Set();
                        _ = releaseCheckpointFlushAtSource.Wait(TimeSpan.FromSeconds(30));
                    }
                    else if (store.hlogBase.GetPage(logicalAddress) == nextPage && !checkpointFlushAtNextPage.IsSet)
                    {
                        checkpointFlushAtNextPage.Set();
                        _ = releaseCheckpointFlushAtNextPage.Wait(TimeSpan.FromSeconds(30));
                    }
                };

                Assert.That(store.TryInitiateFullCheckpoint(out token, CheckpointType.Snapshot), Is.True);

                if (checkpointFlushHoldAddress >= 0)
                {
                    Assert.That(checkpointFlushAtSource.Wait(TimeSpan.FromSeconds(30)), Is.True, "The Checkpoint Flush never reached its hold point");
                    if (rmwBeforeCheckpointFlush || order == RmwOrder.DuringCheckpointFlush)
                        RmwOverflowSource(store, sourceAddress, expectCapture, expectStampUnchanged: order == RmwOrder.DuringCheckpointFlush);
                    releaseCheckpointFlushAtSource.Set();
                }

                Assert.That(checkpointFlushAtNextPage.Wait(TimeSpan.FromSeconds(30)), Is.True, "The Checkpoint Flush never reached the next page");
                var coordination = store._hybridLogCheckpoint.snapshotFlushCoordination;
                Assert.That(coordination, Is.Not.Null, "Snapshot coordination was not created");
                var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
                while (coordination.ReadOnlyFlushPageLimit <= sourcePage && DateTime.UtcNow < deadline)
                    Thread.Sleep(1);
                Assert.That(coordination.ReadOnlyFlushPageLimit, Is.GreaterThan(sourcePage), "The Checkpoint Flush did not complete the source's page");

                switch (order)
                {
                    case RmwOrder.BeforeCheckpointFlush:
                    case RmwOrder.DuringCheckpointFlush:
                        store.Log.ShiftReadOnlyAddress(sourcePageEnd, wait: true);
                        break;

                    case RmwOrder.DuringReadOnlyFlushBeforeSource:
                    case RmwOrder.DuringReadOnlyFlush:
                        var readOnlyShift = Task.Run(() => store.Log.ShiftReadOnlyAddress(sourcePageEnd, wait: true));
                        Assert.That(readOnlyFlushAtSource.Wait(TimeSpan.FromSeconds(30)), Is.True, "The ReadOnly flush never reached the source");

                        // Before the ReadOnly flush claims the value, the walk has already read the source's slot; the capture detaches the
                        // source, and the flush must find the sentinel when it checks the slot again.
                        RmwOverflowSource(store, sourceAddress, expectCapture, expectStampUnchanged: true);
                        releaseReadOnlyFlushAtSource.Set();
                        Assert.That(readOnlyShift.Wait(TimeSpan.FromSeconds(30)), Is.True, "The ReadOnly shift did not complete");
                        break;

                    case RmwOrder.AfterReadOnlyFlush:
                        store.Log.ShiftReadOnlyAddress(sourcePageEnd, wait: true);
                        Assert.That(store.Log.FlushedUntilAddress, Is.GreaterThanOrEqualTo(sourcePageEnd));
                        RmwOverflowSource(store, sourceAddress, expectCapture);
                        break;
                }
                if (readOnlyFlushesTheSource)
                    Assert.That(store.Log.FlushedUntilAddress, Is.GreaterThanOrEqualTo(sourcePageEnd), "The ReadOnly flush did not write the source's page");
                Assert.That(SourceIsMarked(store, sourceAddress), Is.EqualTo(expectCapture), "A flush replaced the capture of the active checkpoint");

                releaseCheckpointFlushAtNextPage.Set();
                await store.CompleteCheckpointAsync().ConfigureAwait(false);

                HybridLogCheckpointInfo persisted = default;
                try
                {
                    persisted.Recover(token, store.checkpointManager);
                    Assert.That(persisted.info.mainLogRecoveryEndAddress > sourceAddress, Is.EqualTo(readOnlyFlushesTheSource),
                        "Recovery must read the source from the main log exactly when the ReadOnly flush wrote it before the checkpoint ended");
                    Assert.That(persisted.info.snapshotObjectLogStartAddress < persisted.info.mainLogRecoveryEndAddress, Is.EqualTo(expectMainReference),
                        "Only a main-log image that references the snapshot extends its ownership range");
                }
                finally
                {
                    persisted.Dispose();
                }
            }
            finally
            {
                releaseCheckpointFlushAtSource.Set();
                releaseCheckpointFlushAtNextPage.Set();
                releaseReadOnlyFlushAtSource.Set();
                ObjectFlushInjection.Reset();
                store.Dispose();
            }

            // Recover twice. Before the second recovery, the first recovered store appends to both logs, which the second must discard.
            for (var recovery = 1; recovery <= 2; recovery++)
            {
                store = CreateOverflowStore(overflowKeys);
                try
                {
                    _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                    ReadOverflowVersion(store, 1, sourceAddress, InitialFill, $"recovery {recovery}, in memory");

                    store.Log.FlushAndEvict(wait: true);
                    ReadOverflowVersion(store, 1, sourceAddress, InitialFill, $"recovery {recovery}, after eviction");

                    if (recovery == 1)
                    {
                        for (var ii = 0; ii < 64; ii++)
                            _ = UpsertOverflow(store, 1000 + ii, LaterFill);
                        store.Log.FlushAndEvict(wait: true);
                    }
                }
                finally
                {
                    store.Dispose();
                }
            }
        }

        /// <summary>
        /// An overflow array's publication phase describes only the record that published it. Here a ReadOnly flush publishes the source, and a
        /// CopyUpdate outside a checkpoint then gives a new record the source's array; the source, durable and alone in its chain, is elided,
        /// and the array keeps the source's phase. A checkpoint's CopyUpdate of the new record must capture it: nothing has written it.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task CaptureIgnoresThePublicationOfAnotherRecordSharingTheValue([Values] bool overflowKeys)
        {
            Guid token;
            long sharedAddress;
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                _ = UpsertOverflow(store, 1, InitialFill);

                // The ReadOnly flush publishes the first record, and the CopyUpdate of the now read-only record takes its array.
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                sharedAddress = store.Log.TailAddress;
                FillRmw(store, 1, CapturedFill);
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(sharedAddress).DataHeader.ValueIsOverflow, Is.True,
                    "The CopyUpdate did not create the record expected");

                var pause = new PauseAtPhase(Phase.WAIT_INDEX_CHECKPOINT);
                store.stateMachineDriver.UnsafeRegisterCallback(pause);
                try
                {
                    Assert.That(store.TryInitiateFullCheckpoint(out token, CheckpointType.Snapshot), Is.True);
                    Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True);
                    var newAddress = store.Log.TailAddress;
                    FillRmw(store, 1, LaterFill);
                    Assert.That(store.hlogBase._wrapper.CreateLogRecord(newAddress).Info.IsInNewVersion, Is.True, "The RMW was not a (v+1) CopyUpdate");
                    Assert.That(SourceIsMarked(store, sharedAddress), Is.True, "The capture took the first record's ReadOnly publication as its source's");
                    Assert.That(GetValueOverflow(store, sharedAddress).IsSentinel, Is.True, "The captured source still references the array its new record changes");
                }
                finally
                {
                    pause.Release.Set();
                }
                await store.CompleteCheckpointAsync().ConfigureAwait(false);
            }
            finally
            {
                store.Dispose();
            }

            store = CreateOverflowStore(overflowKeys);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                ReadOverflowVersion(store, 1, sharedAddress, CapturedFill, "capture of a record sharing a published array");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// A Snapshot flush's publication of an overflow value outlives its checkpoint while the record stays mutable, and an in-place update then
        /// changes the value. The next checkpoint's capture must write the updated value rather than take the earlier checkpoint's stamp.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task CaptureAfterAnInPlaceUpdateWritesTheUpdatedOverflowValue([Values] bool overflowKeys)
        {
            Guid token;
            long sourceAddress;
            var store = CreateOverflowStore(overflowKeys);
            try
            {
                // Another record ahead of the source, so the first checkpoint's object log holds the source at a position the second
                // checkpoint's capture, which writes first to its own object log, does not reproduce.
                _ = UpsertOverflow(store, 2, InitialFill);
                sourceAddress = UpsertOverflow(store, 1, InitialFill);

                Assert.That(store.TryInitiateFullCheckpoint(out _, CheckpointType.Snapshot), Is.True);
                await store.CompleteCheckpointAsync().ConfigureAwait(false);
                var firstStamp = store.hlogBase._wrapper.CreateLogRecord(sourceAddress).GetObjectLogRecordRef();

                var tail = store.Log.TailAddress;
                FillRmw(store, 1, CapturedFill);
                Assert.That(store.Log.TailAddress, Is.EqualTo(tail), "The RMW did not update the source in place");

                var pause = new PauseAtPhase(Phase.WAIT_INDEX_CHECKPOINT);
                store.stateMachineDriver.UnsafeRegisterCallback(pause);
                try
                {
                    Assert.That(store.TryInitiateFullCheckpoint(out token, CheckpointType.Snapshot), Is.True);
                    Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True);
                    FillRmw(store, 1, LaterFill);
                    Assert.That(SourceIsMarked(store, sourceAddress), Is.True, "The RMW did not capture the source");
                    Assert.That(store.hlogBase._wrapper.CreateLogRecord(sourceAddress).GetObjectLogRecordRef(), Is.Not.EqualTo(firstStamp),
                        "The capture took the earlier checkpoint's stamp as its own");
                }
                finally
                {
                    pause.Release.Set();
                }
                await store.CompleteCheckpointAsync().ConfigureAwait(false);
            }
            finally
            {
                store.Dispose();
            }

            store = CreateOverflowStore(overflowKeys);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                ReadOverflowVersion(store, 1, sourceAddress, CapturedFill, "capture after an in-place update");
            }
            finally
            {
                store.Dispose();
            }
        }

        /// <summary>
        /// A capture acts on the publication its claim takes over. As in <see cref="CaptureIgnoresThePublicationOfAnotherRecordSharingTheValue"/>,
        /// the shared array carries an older version's ReadOnly publication. Here the ReadOnly flush publishes the shared record after its capture
        /// reads the array's phase word and before its CAS. The word has the same value both times, so the CAS succeeds, and the capture must see
        /// that the ReadOnly flush published its source: it captures nothing and leaves the stamp the flush's page write carries, and recovery
        /// reads the source's (v) value from the main log. Acting on the older version's publication instead, it would restamp and mark the
        /// source, and recovery would invalidate the marked image and return the older version's value.
        /// <para>The source must be below <c>S</c>, so the ReadOnly flush that publishes it is issued before <c>WAIT_FLUSH</c>. Above <c>S</c>,
        /// the Snapshot flush publishes it first, which changes the word.</para>
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task CaptureSkipsASourceTheReadOnlyFlushPublishesBeforeTheClaim([Values] bool overflowKeys)
        {
            if (!ObjectFlushInjection.IsAvailable)
                Assert.Ignore("ObjectFlushInjection is compiled out in Release, so the flush and the capture cannot be interleaved.");

            using var flushAtSource = new ManualResetEventSlim(false);
            using var releaseFlushAtSource = new ManualResetEventSlim(false);
            using var captureSampledWord = new ManualResetEventSlim(false);
            using var releaseCapture = new ManualResetEventSlim(false);
            using var flushPublishedSource = new ManualResetEventSlim(false);
            using var releaseFlushAfterSource = new ManualResetEventSlim(false);
            var rmwThreadId = -1;

            Guid token;
            long sharedAddress;
            var store = CreateOverflowStore(overflowKeys);
            var pause = new PauseAtPhase(Phase.WAIT_INDEX_CHECKPOINT);
            try
            {
                // The ReadOnly flush publishes the first record, and the CopyUpdate of the now read-only record takes its array.
                _ = UpsertOverflow(store, 1, InitialFill);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                sharedAddress = store.Log.TailAddress;
                FillRmw(store, 1, CapturedFill);
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(sharedAddress).DataHeader.ValueIsOverflow, Is.True,
                    "The CopyUpdate did not create the record expected");

                ObjectFlushInjection.Hook = (phase, logicalAddress) =>
                {
                    // The capture's claim runs on the RMW's thread; the flush's claim, on a flush thread, passes.
                    if (phase == ObjectFlushPhase.PublicationClaimSampled)
                    {
                        if (Environment.CurrentManagedThreadId == Volatile.Read(ref rmwThreadId) && !captureSampledWord.IsSet)
                        {
                            captureSampledWord.Set();
                            _ = releaseCapture.Wait(TimeSpan.FromSeconds(30));
                        }
                        return;
                    }
                    if (logicalAddress != sharedAddress)
                        return;
                    if (phase == ObjectFlushPhase.AfterCapture && !flushAtSource.IsSet)
                    {
                        flushAtSource.Set();
                        _ = releaseFlushAtSource.Wait(TimeSpan.FromSeconds(30));
                    }
                    else if (phase == ObjectFlushPhase.AfterRecordWritten && !flushPublishedSource.IsSet)
                    {
                        flushPublishedSource.Set();
                        _ = releaseFlushAfterSource.Wait(TimeSpan.FromSeconds(30));
                    }
                };

                store.stateMachineDriver.UnsafeRegisterCallback(pause);
                Assert.That(store.TryInitiateFullCheckpoint(out token, CheckpointType.Snapshot), Is.True);
                Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True);

                // Issued before WAIT_FLUSH, the ReadOnly flush of the shared record keeps it below S. Hold it before it claims the array.
                var readOnlyShift = Task.Run(() => store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true));
                Assert.That(flushAtSource.Wait(TimeSpan.FromSeconds(30)), Is.True, "The ReadOnly flush never reached the shared record");

                // The (v+1) CopyUpdate's capture reads the array's phase word, the first record's ReadOnly publication, and is held before its CAS.
                var newAddress = store.Log.TailAddress;
                var rmw = Task.Run(() =>
                {
                    Volatile.Write(ref rmwThreadId, Environment.CurrentManagedThreadId);
                    FillRmw(store, 1, LaterFill);
                });
                Assert.That(captureSampledWord.Wait(TimeSpan.FromSeconds(30)), Is.True, "The CopyUpdate did not try to capture the shared record");

                // The ReadOnly flush publishes the shared record, which leaves the same phase word with the shared record as its owner.
                releaseFlushAtSource.Set();
                Assert.That(flushPublishedSource.Wait(TimeSpan.FromSeconds(30)), Is.True, "The ReadOnly flush did not publish the shared record");
                var publishedStamp = store.hlogBase._wrapper.CreateLogRecord(sharedAddress).GetObjectLogRecordRef();

                releaseCapture.Set();
                Assert.That(rmw.Wait(TimeSpan.FromSeconds(30)), Is.True, "The CopyUpdate did not complete");
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(newAddress).Info.IsInNewVersion, Is.True, "The RMW was not a (v+1) CopyUpdate");
                Assert.That(SourceIsMarked(store, sharedAddress), Is.False,
                    "The capture marked a source that the ReadOnly flush published before the capture's claim");
                Assert.That(store.hlogBase._wrapper.CreateLogRecord(sharedAddress).GetObjectLogRecordRef(), Is.EqualTo(publishedStamp),
                    "The capture restamped a source that the ReadOnly flush had published");

                releaseFlushAfterSource.Set();
                Assert.That(readOnlyShift.Wait(TimeSpan.FromSeconds(30)), Is.True, "The ReadOnly shift did not complete");
                pause.Release.Set();
                await store.CompleteCheckpointAsync().ConfigureAwait(false);

                HybridLogCheckpointInfo checkpoint = default;
                try
                {
                    checkpoint.Recover(token, store.checkpointManager);
                    Assert.That(checkpoint.info.snapshotFileLogicalStartAddress, Is.GreaterThan(sharedAddress),
                        "The shared record must be below S, where only the ReadOnly flush writes it");
                }
                finally
                {
                    checkpoint.Dispose();
                }
            }
            finally
            {
                releaseFlushAtSource.Set();
                releaseCapture.Set();
                releaseFlushAfterSource.Set();
                pause.Release.Set();
                ObjectFlushInjection.Reset();
                store.Dispose();
            }

            store = CreateOverflowStore(overflowKeys);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                ReadOverflowVersion(store, 1, sharedAddress, CapturedFill, "after the ReadOnly flush published the source during its capture's claim");
            }
            finally
            {
                store.Dispose();
            }
        }
    }
}