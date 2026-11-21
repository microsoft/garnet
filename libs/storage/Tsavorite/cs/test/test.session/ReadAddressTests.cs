// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.readaddress
{
    // Must be in a separate block so the "using StructStoreFunctions" is the first line in its namespace declaration.
    public struct KeyStruct(long first) : IKey
    {
        public long key = first;

        /// Not always pinned, so don't assume it is
        public readonly bool IsPinned => false;

        /// <inheritdoc/>
        public readonly bool IsEmpty => false;

        [UnscopedRef]
        public readonly ReadOnlySpan<byte> KeyBytes => MemoryMarshal.Cast<long, byte>(new(in key));

        /// <inheritdoc/>
        public bool HasNamespace => false;

        /// <inheritdoc/>
        public ReadOnlySpan<byte> NamespaceBytes => [];

        public override readonly string ToString() => key.ToString();
    }

    public struct ValueStruct(long value)
    {
        public long value = value;

        public override readonly string ToString() => value.ToString();
    }
}

namespace Tsavorite.test.readaddress
{
    using StructAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>>;
    using StructStoreFunctions = StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>;
    [TestFixture]
    internal class ReadAddressTests : TestBase
    {
        const int NumKeys = 1000;
        const int KeyMod = 100;
        const int MaxLap = NumKeys / KeyMod;
        const int DeleteLap = MaxLap / 2;
        const int DefaultKeyToScan = 42;

        private static int LapOffset(int lap) => lap * NumKeys * 100;

        public struct Output
        {
            public long value;
            public long address;
            public RecordInfo recordInfo;

            public override readonly string ToString() => $"val {value}; addr {address}; RecordInfo {recordInfo}";
        }

        private static long SetReadOutput(long key, long value) => (key << 32) | value;

        internal class Functions : SessionFunctionsBase<ValueStruct, Output, Empty>
        {
            internal long lastWriteAddress = LogAddress.kInvalidAddress;
            readonly bool useReadCache;
            internal ReadCopyOptions readCopyOptions = ReadCopyOptions.None;
            readonly bool preserveCopyUpdaterSource;

            internal Functions(bool preserveCopyUpdaterSource = false)
            {
                this.preserveCopyUpdaterSource = preserveCopyUpdaterSource;
                foreach (var arg in TestContext.CurrentContext.Test.Arguments)
                {
                    if (arg is ReadCacheMode urc)
                    {
                        useReadCache = urc == ReadCacheMode.UseRC;
                        continue;
                    }
                }
            }

            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref ValueStruct input, ref Output output, ref ReadInfo readInfo)
            {
                output.value = SetReadOutput(srcLogRecord.Key.AsRef<KeyStruct>().key, srcLogRecord.ValueSpan.AsRef<ValueStruct>().value);
                output.address = readInfo.Address;
                output.recordInfo = srcLogRecord.Info;
                return true;
            }

            // Return false to force a chain of values.
            public override bool InPlaceWriter(ref LogRecord logRecord, ref ValueStruct input, ReadOnlySpan<byte> src, ref Output output, ref UpsertInfo upsertInfo) => false;

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref ValueStruct input, ref Output output, ref RMWInfo rmwInfo) => false;

            // Record addresses
            public override bool InitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref ValueStruct input, ReadOnlySpan<byte> src, ref Output output, ref UpsertInfo upsertInfo)
            {
                dstLogRecord.ValueSpan.AsRef<ValueStruct>() = src.AsRef<ValueStruct>();
                output.address = upsertInfo.Address;
                output.recordInfo = dstLogRecord.Info;
                lastWriteAddress = upsertInfo.Address;
                return true;
            }

            public override bool InitialUpdater(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref ValueStruct input, ref Output output, ref RMWInfo rmwInfo)
            {
                lastWriteAddress = rmwInfo.Address;
                output.address = rmwInfo.Address;
                output.value = logRecord.ValueSpan.AsRef<ValueStruct>().value = input.value;
                output.recordInfo = logRecord.Info;
                return true;
            }

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref ValueStruct input, ref Output output, ref RMWInfo rmwInfo)
            {
                lastWriteAddress = rmwInfo.Address;
                output.address = rmwInfo.Address;
                output.value = dstLogRecord.ValueSpan.AsRef<ValueStruct>().value = input.value;
                output.recordInfo = dstLogRecord.Info;
                rmwInfo.PreserveCopyUpdaterSourceRecord = preserveCopyUpdaterSource;
                return true;
            }

            /// <inheritdoc/>
            public override unsafe RecordFieldInfo GetRMWModifiedFieldInfo<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref ValueStruct input)
                => new() { KeySize = srcLogRecord.Key.Length, ValueSize = sizeof(ValueStruct), ValueIsObject = false };
            /// <inheritdoc/>
            public override unsafe RecordFieldInfo GetRMWInitialFieldInfo<TKey>(TKey key, ref ValueStruct input)
                => new() { KeySize = key.KeyBytes.Length, ValueSize = sizeof(ValueStruct), ValueIsObject = false };
            /// <inheritdoc/>
            public override RecordFieldInfo GetUpsertFieldInfo<TKey>(TKey key, ReadOnlySpan<byte> value, ref ValueStruct input)
                => new() { KeySize = key.KeyBytes.Length, ValueSize = value.Length, ValueIsObject = false };

            public override void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref ValueStruct input, ref Output output, Empty ctx, Status status, RecordMetadata recordMetadata)
            {
                Assert.That(output.recordInfo.IsNull, Is.Not.True);
                if (status.Found)
                {
                    if (useReadCache && readCopyOptions.CopyTo == ReadCopyTo.ReadCache)
                        ClassicAssert.AreEqual(LogAddress.kInvalidAddress, recordMetadata.Address, $"key {diskLogRecord.Key.ToShortString()}");
                    else
                        ClassicAssert.AreEqual(output.address, recordMetadata.Address, $"key {diskLogRecord.Key.ToShortString()}");  // Should agree with what InitialWriter set
                }
            }

            public override void RMWCompletionCallback(ref DiskLogRecord diskLogRecord, ref ValueStruct input, ref Output output, Empty ctx, Status status, RecordMetadata recordMetadata)
            {
                Assert.That(output.recordInfo.IsNull, Is.Not.True);
                if (status.Found)
                    ClassicAssert.AreEqual(output.address, recordMetadata.Address);
            }
        }

        private class TestStore : IDisposable
        {
            internal TsavoriteKV<StructStoreFunctions, StructAllocator> store;
            internal IDevice logDevice;
            private readonly bool flush;

            internal long[] insertAddresses = new long[NumKeys];

            internal TestStore(bool useReadCache, ReadCopyOptions readCopyOptions, bool flush)
            {
                DeleteDirectory(MethodTestDir, wait: true);
                logDevice = Devices.CreateLogDevice(Path.Join(MethodTestDir, "hlog.log"));
                this.flush = flush;

                store = new(new()
                {
                    IndexSize = 1L << 26,
                    LogDevice = logDevice,
                    ReadCacheEnabled = useReadCache,
                    ReadCopyOptions = readCopyOptions,
                    // Use small-footprint values
                    PageSize = 1L << 12, // (4K pages)
                    LogMemorySize = 1L << 20, // (1M memory for main log)

                    CheckpointDir = Path.Join(MethodTestDir, "chkpt")
                }, StoreFunctions.Create(LongKeyComparer.Instance, SpanByteRecordTriggers.Instance)
                    , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
                );
            }

            internal async ValueTask Flush()
            {
                if (flush)
                {
                    if (!store.UseReadCache)
                        _ = await store.TakeFullCheckpointAsync(CheckpointType.FoldOver).ConfigureAwait(false);
                    store.Log.FlushAndEvict(wait: true);
                }
            }

            internal async Task Populate(bool useRMW, bool preserveCopyUpdaterSource = false)
            {
                var functions = new Functions(preserveCopyUpdaterSource);
                using var session = store.NewSession<KeyStruct, ValueStruct, Output, Empty, Functions>(functions);
                var bContext = session.BasicContext;

                var prevLap = 0;
                // Locals in an async method can be moved by the GC, so the value must live in pinned storage
                var values = GC.AllocateArray<ValueStruct>(1, pinned: true);
                for (int ii = 0; ii < NumKeys; ii++)
                {
                    // lap is used to illustrate the changing values
                    var lap = ii / KeyMod;

                    if (lap != prevLap)
                    {
                        await Flush().ConfigureAwait(false);
                        prevLap = lap;
                    }

                    var key = new KeyStruct(ii % KeyMod);
                    values[0] = new ValueStruct(key.key + LapOffset(lap));

                    var status = useRMW
                        ? bContext.RMW(key, ref values[0])
                        : bContext.Upsert(key, SpanByte.FromPinnedVariable(ref values[0]));

                    if (status.IsPending)
                        await bContext.CompletePendingAsync().ConfigureAwait(false);

                    insertAddresses[ii] = functions.lastWriteAddress;
                    //ClassicAssert.IsTrue(session.ctx.HasNoPendingRequests);

                    // Illustrate that deleted records can be shown as well (unless overwritten by in-place operations, which are not done here)
                    if (lap == DeleteLap)
                        _ = bContext.Delete(key);
                }

                await Flush().ConfigureAwait(false);
            }

            internal bool ProcessChainRecord(int lap, ref Output actualOutput)
            {
                var recordInfo = actualOutput.recordInfo;
                ClassicAssert.GreaterOrEqual(lap, 0);
                long expectedValue = SetReadOutput(DefaultKeyToScan, LapOffset(lap) + DefaultKeyToScan);

                ClassicAssert.AreEqual(lap == DeleteLap, recordInfo.Tombstone, $"lap({lap}) == deleteLap({DeleteLap}) != Tombstone ({recordInfo.Tombstone})");
                if (!recordInfo.Tombstone)
                    ClassicAssert.AreEqual(expectedValue, actualOutput.value, $"lap({lap})");

                // Check for end of loop
                return recordInfo.PreviousAddress >= store.Log.BeginAddress;
            }

            internal static void ProcessNoKeyRecord(Status status, RecordInfo recordInfo, ref Output actualOutput, int keyOrdinal)
            {
                if (status.Found)
                {
                    var keyToScan = keyOrdinal % KeyMod;
                    var lap = keyOrdinal / KeyMod;
                    long expectedValue = SetReadOutput(keyToScan, LapOffset(lap) + keyToScan);
                    if (!recordInfo.Tombstone)
                        ClassicAssert.AreEqual(expectedValue, actualOutput.value, $"keyToScan {keyToScan}, lap({lap})");
                }
            }

            public void Dispose()
            {
                store?.Dispose();
                store = null;
                logDevice?.Dispose();
                logDevice = null;
                DeleteDirectory(MethodTestDir);
            }
        }

        // readCache and copyReadsToTail are mutually exclusive and orthogonal to populating by RMW vs. Upsert.
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.RMW, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.OnDisk)]
        [Category("TsavoriteKV"), Category("Read")]
        public void VersionedReadTests(ReadCacheMode urc, ReadCopyFrom readCopyFrom, ReadCopyTo readCopyTo, UpdateOp updateOp, FlushMode flushMode)
        {
            var useReadCache = urc == ReadCacheMode.UseRC;
            var readCopyOptions = new ReadCopyOptions(readCopyFrom, readCopyTo);
            using var testStore = new TestStore(useReadCache, readCopyOptions, flushMode == FlushMode.OnDisk);
            testStore.Populate(updateOp == UpdateOp.RMW).GetAwaiter().GetResult();
            using var session = testStore.store.NewSession<KeyStruct, ValueStruct, Output, Empty, Functions>(new Functions());
            var bContext = session.BasicContext;

            // Two iterations to ensure no issues due to read-caching or copying to tail.
            for (int iteration = 0; iteration < 2; ++iteration)
            {
                var output = default(Output);
                var input = default(ValueStruct);
                var key = new KeyStruct(DefaultKeyToScan);
                RecordMetadata recordMetadata = default;
                ReadOptions readOptions = new() { CopyOptions = session.functions.readCopyOptions };
                long readAtAddress = 0;

                for (int lap = MaxLap - 1; /* tested in loop */; --lap)
                {
                    // We need a non-AtAddress read to start the loop of returning the previous address to read at.
                    var status = readAtAddress == 0
                        ? bContext.Read(key, ref input, ref output, ref readOptions, out _)
                        : bContext.ReadAtAddress(readAtAddress, key, ref input, ref output, ref readOptions, out _);

                    if (status.IsPending)
                    {
                        // This will wait for each retrieved record; not recommended for performance-critical code or when retrieving multiple records unless necessary.
                        _ = bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
                        (status, output) = GetSinglePendingResult(completedOutputs, out recordMetadata);
                    }
                    if (!testStore.ProcessChainRecord(lap, ref output))
                        break;
                    readAtAddress = output.recordInfo.PreviousAddress;
                }
            }
        }

        struct IterateKeyTestScanIteratorFunctions : IScanIteratorFunctions
        {
            readonly TestStore testStore;
            internal int numRecords;
            internal int stopAt;

            internal IterateKeyTestScanIteratorFunctions(TestStore ts) => testStore = ts;

            public readonly bool OnStart(long beginAddress, long endAddress) => true;

            public bool Reader<TSourceLogRecord>(in TSourceLogRecord logRecord, RecordMetadata recordMetadata, long numberOfRecords, out CursorRecordResult cursorRecordResult)
                where TSourceLogRecord : ISourceLogRecord
            {
                cursorRecordResult = CursorRecordResult.Accept; // default; not used here
                Output output = new() { address = recordMetadata.Address, value = SetReadOutput(logRecord.Key.AsRef<KeyStruct>().key, logRecord.ValueSpan.AsRef<ValueStruct>().value), recordInfo = logRecord.Info };
                int lap = MaxLap - ++numRecords;
                ClassicAssert.AreEqual(lap != 0, testStore.ProcessChainRecord(lap, ref output), $"lap ({lap}) == 0 != ProcessChainRecord(...)");
                ClassicAssert.AreEqual(numRecords, numberOfRecords, "mismatched record count");
                return stopAt != numRecords;
            }

            public readonly void OnException(Exception exception, long numberOfRecords) { }

            public readonly void OnStop(bool completed, long numberOfRecords) { }
        }

        [Test, Category(TsavoriteKVTestCategory), Category(ReadTestCategory)]
        public void IterateKeyTests([Values(FlushMode.NoFlush, FlushMode.OnDisk)] FlushMode flushMode, [Values(UpdateOp.Upsert, UpdateOp.RMW)] UpdateOp updateOp)
        {
            // Upsert does not provide the preserveCopyUpdaterSource option, so we cannot check it in NoFlush; the record will always be elided.
            if (flushMode == FlushMode.NoFlush && updateOp == UpdateOp.Upsert)
                Assert.Ignore("Cannot test NoFlush with Upsert");

            using var testStore = new TestStore(useReadCache: false, ReadCopyOptions.None, flushMode != FlushMode.NoFlush);
            testStore.Populate(useRMW: updateOp == UpdateOp.RMW, preserveCopyUpdaterSource: true).GetAwaiter().GetResult();

            for (int iteration = 0; iteration < 2; ++iteration)
            {
                var key = new KeyStruct(DefaultKeyToScan);
                IterateKeyTestScanIteratorFunctions scanFunctions = new(testStore);
                ClassicAssert.IsTrue(testStore.store.Log.IterateKeyVersions(ref scanFunctions, key));
                ClassicAssert.AreEqual(MaxLap, scanFunctions.numRecords);
            }
        }

        [Test, Category(TsavoriteKVTestCategory), Category(ReadTestCategory)]
        public void IterateKeyStopTests([Values(FlushMode.NoFlush, FlushMode.OnDisk)] FlushMode flushMode, [Values(UpdateOp.Upsert, UpdateOp.RMW)] UpdateOp updateOp)
        {
            // Upsert does not provide the preserveCopyUpdaterSource option, so we cannot check it in NoFlush; the record will always be elided.
            if (flushMode == FlushMode.NoFlush && updateOp == UpdateOp.Upsert)
                Assert.Ignore("Cannot test NoFlush with Upsert");

            using var testStore = new TestStore(useReadCache: false, ReadCopyOptions.None, flushMode != FlushMode.NoFlush);
            testStore.Populate(updateOp == UpdateOp.RMW, preserveCopyUpdaterSource: true).GetAwaiter().GetResult();

            for (int iteration = 0; iteration < 2; ++iteration)
            {
                var key = new KeyStruct(DefaultKeyToScan);
                IterateKeyTestScanIteratorFunctions scanFunctions = new(testStore) { stopAt = 4 };
                ClassicAssert.IsFalse(testStore.store.Log.IterateKeyVersions(ref scanFunctions, key));
                ClassicAssert.AreEqual(scanFunctions.stopAt, scanFunctions.numRecords);
            }
        }

        // readCache and copyReadsToTail are mutually exclusive and orthogonal to populating by RMW vs. Upsert.
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.RMW, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.OnDisk)]
        [Category("TsavoriteKV"), Category("Read")]
        public void ReadAtAddressTests(ReadCacheMode urc, ReadCopyFrom readCopyFrom, ReadCopyTo readCopyTo, UpdateOp updateOp, FlushMode flushMode)
        {
            var useReadCache = urc == ReadCacheMode.UseRC;
            var readCopyOptions = new ReadCopyOptions(readCopyFrom, readCopyTo);
            using var testStore = new TestStore(useReadCache, readCopyOptions, flushMode == FlushMode.OnDisk);
            testStore.Populate(updateOp == UpdateOp.RMW).GetAwaiter().GetResult();
            using var session = testStore.store.NewSession<KeyStruct, ValueStruct, Output, Empty, Functions>(new Functions());
            var bContext = session.BasicContext;

            // Two iterations to ensure no issues due to read-caching or copying to tail.
            for (int iteration = 0; iteration < 2; ++iteration)
            {
                var output = default(Output);
                var input = default(ValueStruct);
                var key = new KeyStruct(DefaultKeyToScan);
                RecordMetadata recordMetadata = default;
                ReadOptions readOptions = new() { CopyOptions = session.functions.readCopyOptions };
                long readAtAddress = 0;

                for (int lap = MaxLap - 1; /* tested in loop */; --lap)
                {
                    var status = readAtAddress == 0
                        ? bContext.Read(key, ref input, ref output, ref readOptions, out recordMetadata)
                        : bContext.ReadAtAddress(readAtAddress, ref input, ref output, ref readOptions, out recordMetadata);
                    if (status.IsPending)
                    {
                        // This will wait for each retrieved record; not recommended for performance-critical code or when retrieving multiple records unless necessary.
                        _ = bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
                        (status, output) = GetSinglePendingResult(completedOutputs, out recordMetadata);
                    }

                    if (!testStore.ProcessChainRecord(lap, ref output))
                        break;
                    readAtAddress = output.recordInfo.PreviousAddress;
                }
            }
        }

        // Test is similar to others but tests the Overload where RadCopy*.None is set -- probably don't need all combinations of test but doesn't hurt
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.RMW, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.OnDisk)]
        [Category("TsavoriteKV"), Category("Read")]
        public async Task ReadAtAddressCopyOptNoRcTest(ReadCacheMode urc, ReadCopyFrom readCopyFrom, ReadCopyTo readCopyTo, UpdateOp updateOp, FlushMode flushMode)
        {
            var useReadCache = urc == ReadCacheMode.UseRC;
            var readCopyOptions = new ReadCopyOptions(readCopyFrom, readCopyTo);
            using var testStore = new TestStore(useReadCache, readCopyOptions, flushMode == FlushMode.OnDisk);
            await testStore.Populate(updateOp == UpdateOp.RMW).ConfigureAwait(false);
            using var session = testStore.store.NewSession<KeyStruct, ValueStruct, Output, Empty, Functions>(new Functions());
            var bContext = session.BasicContext;

            // Two iterations to ensure no issues due to read-caching or copying to tail.
            for (int iteration = 0; iteration < 2; ++iteration)
            {
                var input = default(ValueStruct);
                var key = new KeyStruct(DefaultKeyToScan);
                RecordMetadata recordMetadata = default;
                ReadOptions readOptions = new() { CopyOptions = session.functions.readCopyOptions };
                long readAtAddress = 0;

                for (int lap = MaxLap - 1; /* tested in loop */; --lap)
                {
                    Output output = new();
                    Status status = readAtAddress == 0
                        ? bContext.Read(key, ref input, ref output, ref readOptions, out recordMetadata)
                        : bContext.ReadAtAddress(readAtAddress, ref input, ref output, ref readOptions, out recordMetadata);
                    if (status.IsPending)
                        (status, output) = bContext.GetSinglePendingResult(out recordMetadata);
                    Assert.That(output.recordInfo.Tombstone, Is.EqualTo(lap == DeleteLap), $"lap {lap}");

                    if (!testStore.ProcessChainRecord(lap, ref output))
                        break;
                    readAtAddress = output.recordInfo.PreviousAddress;
                }
            }
        }

        // readCache and copyReadsToTail are mutually exclusive and orthogonal to populating by RMW vs. Upsert.
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.NoFlush)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.NoRC, ReadCopyFrom.Device, ReadCopyTo.MainLog, UpdateOp.RMW, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.Upsert, FlushMode.OnDisk)]
        [TestCase(ReadCacheMode.UseRC, ReadCopyFrom.None, ReadCopyTo.None, UpdateOp.RMW, FlushMode.OnDisk)]
        [Category("TsavoriteKV"), Category("Read")]
        public async ValueTask ReadNoKeyTests(ReadCacheMode urc, ReadCopyFrom readCopyFrom, ReadCopyTo readCopyTo, UpdateOp updateOp, FlushMode flushMode)
        {
            var useReadCache = urc == ReadCacheMode.UseRC;
            var readCopyOptions = new ReadCopyOptions(readCopyFrom, readCopyTo);
            using var testStore = new TestStore(useReadCache, readCopyOptions, flushMode == FlushMode.OnDisk);
            await testStore.Populate(updateOp == UpdateOp.RMW).ConfigureAwait(false);
            using var session = testStore.store.NewSession<KeyStruct, ValueStruct, Output, Empty, Functions>(new Functions());
            var bContext = session.BasicContext;

            // Two iterations to ensure no issues due to read-caching or copying to tail.
            for (int iteration = 0; iteration < 2; ++iteration)
            {
                var rng = new Random(101);
                var output = default(Output);
                var input = default(ValueStruct);

                for (int ii = 0; ii < NumKeys; ++ii)
                {
                    var keyOrdinal = rng.Next(NumKeys);

                    ReadOptions readOptions = new()
                    {
                        CopyOptions = session.functions.readCopyOptions
                    };
                    var status = bContext.ReadAtAddress(testStore.insertAddresses[keyOrdinal], ref input, ref output, ref readOptions, out RecordMetadata recordMetadata);
                    if (status.IsPending)
                    {
                        // This will wait for each retrieved record; not recommended for performance-critical code or when retrieving multiple records unless necessary.
                        _ = bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
                        (status, output) = GetSinglePendingResult(completedOutputs);
                    }

                    TestStore.ProcessNoKeyRecord(status, output.recordInfo, ref output, keyOrdinal);
                }

                await testStore.Flush().AsTask().ConfigureAwait(false);
            }
        }

        /// <summary>Functions whose read completion skips the base class's address checks, which assume the store's own copy settings.</summary>
        sealed class ReadAtAddressCopyFunctions : Functions
        {
            // The base class checks addresses against its own copy settings; this test sets copy options per read and checks values instead.
            public override void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref ValueStruct input, ref Output output, Empty ctx, Status status, RecordMetadata recordMetadata) { }
        }

        /// <summary>
        /// A read at an address with copying enabled must copy the record only if it is the key's latest version. Copying an older version to
        /// the main-log tail or the read cache would make later reads of the key return that version. The latest version is still copied.
        /// </summary>
        /// <param name="readCopyTo">Copy to the main-log tail or to the read cache.</param>
        [Test]
        [Category("TsavoriteKV"), Category("Read")]
        public void ReadAtAddressCopiesOnlyTheLatestVersion([Values(ReadCopyTo.MainLog, ReadCopyTo.ReadCache)] ReadCopyTo readCopyTo)
        {
            using var testStore = new TestStore(useReadCache: readCopyTo == ReadCopyTo.ReadCache, ReadCopyOptions.None, flush: false);
            var store = testStore.store;
            var functions = new ReadAtAddressCopyFunctions();
            using var session = store.NewSession<KeyStruct, ValueStruct, Output, Empty, ReadAtAddressCopyFunctions>(functions);
            var bContext = session.BasicContext;
            var key = new KeyStruct(DefaultKeyToScan);

            // Evict each version before writing the next, so the older version stays on disk in the key's chain instead of being elided.
            var addresses = new long[2];
            for (var version = 0; version < addresses.Length; ++version)
            {
                var value = new ValueStruct(version + 1);
                _ = bContext.Upsert(key, SpanByte.FromPinnedVariable(ref value));
                addresses[version] = functions.lastWriteAddress;
                store.Log.FlushAndEvict(wait: true);
            }

            var copyOptions = new ReadCopyOptions(ReadCopyFrom.Device, readCopyTo);

            // The tail of the log that copies go to; it grows only when a read copies its record.
            long CopyTail() => readCopyTo == ReadCopyTo.MainLog ? store.Log.TailAddress : store.ReadCache.TailAddress;

            // Reads the key at an address, or its latest version for kInvalidAddress, completing any IO; returns the value read.
            long Read(long address, ReadCopyOptions options, out bool pending)
            {
                var input = default(ValueStruct);
                var output = default(Output);
                ReadOptions readOptions = new() { CopyOptions = options };
                var status = address == LogAddress.kInvalidAddress
                    ? bContext.Read(key, ref input, ref output, ref readOptions, out _)
                    : bContext.ReadAtAddress(address, key, ref input, ref output, ref readOptions, out _);
                pending = status.IsPending;
                if (pending)
                {
                    _ = bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
                    (status, output) = GetSinglePendingResult(completedOutputs);
                }
                ClassicAssert.IsTrue(status.Found, status.ToString());
                return output.value;
            }

            // Reading the older version with copying must not publish it as the key's latest.
            var copyTail = CopyTail();
            ClassicAssert.AreEqual(SetReadOutput(DefaultKeyToScan, 1), Read(addresses[0], copyOptions, out _));
            Assert.Multiple(() =>
            {
                ClassicAssert.AreEqual(copyTail, CopyTail(), "The older version was copied");
                ClassicAssert.AreEqual(SetReadOutput(DefaultKeyToScan, 2), Read(LogAddress.kInvalidAddress, ReadCopyOptions.None, out _),
                    "A later read must return the latest version");
            });

            // Reading the latest version at its address still copies it.
            ClassicAssert.AreEqual(SetReadOutput(DefaultKeyToScan, 2), Read(addresses[1], copyOptions, out _));
            ClassicAssert.Greater(CopyTail(), copyTail, "The latest version was not copied");
            ClassicAssert.AreEqual(SetReadOutput(DefaultKeyToScan, 2), Read(LogAddress.kInvalidAddress, ReadCopyOptions.None, out var pending));
            ClassicAssert.IsFalse(pending, "The copy did not serve the next read from memory");
        }

        internal struct ReadCopyOptionsMerge
        {
            internal ReadCopyOptions store, Session, Read, Expected;
        }

        [Test]
        [Category("TsavoriteKV"), Category("Read")]
        public void ReadCopyOptionssMergeTest()
        {
            ReadCopyOptionsMerge[] merges =
            [
                new()
                {
                    store = ReadCopyOptions.None,
                    Session = default,
                    Read = default,
                    Expected = ReadCopyOptions.None
                },
                new()
                {
                    store = new(ReadCopyFrom.Device, ReadCopyTo.MainLog),
                    Session = default,
                    Read = default,
                    Expected = new(ReadCopyFrom.Device, ReadCopyTo.MainLog)
                },
                new()
                {
                    store = new(ReadCopyFrom.Device, ReadCopyTo.MainLog),
                    Session = ReadCopyOptions.None,
                    Read = default,
                    Expected = ReadCopyOptions.None
                },
                new()
                {
                    store = new(ReadCopyFrom.Device, ReadCopyTo.MainLog),
                    Session = default,
                    Read = ReadCopyOptions.None,
                    Expected = ReadCopyOptions.None
                },
                new()
                {
                    store = new(ReadCopyFrom.Device, ReadCopyTo.MainLog),
                    Session = new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache),
                    Read = default,
                    Expected = new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache)
                },
                new()
                {
                    store = new(ReadCopyFrom.Device, ReadCopyTo.MainLog),
                    Session = default,
                    Read = new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache),
                    Expected = new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache)
                },
                new()
                {
                    store = ReadCopyOptions.None,
                    Session = new(ReadCopyFrom.Device, ReadCopyTo.MainLog),
                    Read = new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache),
                    Expected = new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache)
                },
            ];

            for (var ii = 0; ii < merges.Length; ++ii)
            {
                var merge = merges[ii];
                var options = ReadCopyOptions.Merge(ReadCopyOptions.Merge(merge.store, merge.Session), merge.Read);
                ClassicAssert.AreEqual(merge.Expected, options, $"iter {ii}");
            }
        }
    }
}