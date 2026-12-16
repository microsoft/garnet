// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.Threading;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Garnet.test
{
    [TestFixture]
    public class VectorMigrationSerializationTests : TestBase
    {
        [Test]
        public void DeserializeMigratedElementKeyRoundTripsValidPayload()
        {
            Span<byte> ns = stackalloc byte[sizeof(uint)];
            BinaryPrimitives.WriteUInt32LittleEndian(ns, 0x01020304);
            var key = "element-key"u8;
            var value = "element-value"u8;

            var size = VectorManager.GetMigratedElementKeySerializationSize(key, value);
            var buffer = new byte[size];
            VectorManager.SerializeMigratedElementKey(buffer, ns, key, value);

            VectorManager.DeserializeMigratedElementKey(buffer, out var actualNs, out var actualKey, out var actualValue);

            ClassicAssert.AreEqual(ns.ToArray(), actualNs.ToArray());
            ClassicAssert.AreEqual(key.ToArray(), actualKey.ToArray());
            ClassicAssert.AreEqual(value.ToArray(), actualValue.ToArray());
        }

        [TestCase(0)]
        [TestCase(1)]
        [TestCase(3)]
        [TestCase(5)]
        [TestCase(8)]
        [TestCase(-1)]
        public void DeserializeMigratedElementKeyRejectsInvalidNamespaceLength(int nsLength)
        {
            // Provide enough bytes so an unchecked slice with a wrong non-negative length would otherwise succeed.
            var buffer = new byte[64];
            BinaryPrimitives.WriteInt32LittleEndian(buffer, nsLength);

            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(buffer, out _, out _, out _));
        }

        [Test]
        public void DeserializeMigratedElementKeyRejectsTruncatedNegativeAndTrailingPayloads()
        {
            // Truncated before namespace length
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(new byte[3], out _, out _, out _));

            // Truncated namespace bytes
            var truncatedNs = new byte[sizeof(int) + 2];
            BinaryPrimitives.WriteInt32LittleEndian(truncatedNs, sizeof(uint));
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(truncatedNs, out _, out _, out _));

            // Truncated before key length
            var truncatedKeyLen = new byte[sizeof(int) + sizeof(uint) + 2];
            BinaryPrimitives.WriteInt32LittleEndian(truncatedKeyLen, sizeof(uint));
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(truncatedKeyLen, out _, out _, out _));

            // Negative key length
            var negativeKeyLen = new byte[sizeof(int) + sizeof(uint) + sizeof(int) + sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(negativeKeyLen, sizeof(uint));
            BinaryPrimitives.WriteInt32LittleEndian(negativeKeyLen.AsSpan(sizeof(int) + sizeof(uint)), -1);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(negativeKeyLen, out _, out _, out _));

            // Key length exceeding remaining buffer
            var oversizedKeyLen = new byte[sizeof(int) + sizeof(uint) + sizeof(int) + 2];
            BinaryPrimitives.WriteInt32LittleEndian(oversizedKeyLen, sizeof(uint));
            BinaryPrimitives.WriteInt32LittleEndian(oversizedKeyLen.AsSpan(sizeof(int) + sizeof(uint)), 16);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(oversizedKeyLen, out _, out _, out _));

            // Negative value length
            var negativeValueLen = new byte[sizeof(int) + sizeof(uint) + sizeof(int) + sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(negativeValueLen, sizeof(uint));
            BinaryPrimitives.WriteInt32LittleEndian(negativeValueLen.AsSpan(sizeof(int) + sizeof(uint)), 0);
            BinaryPrimitives.WriteInt32LittleEndian(negativeValueLen.AsSpan(sizeof(int) + sizeof(uint) + sizeof(int)), -1);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(negativeValueLen, out _, out _, out _));

            // Value length exceeding remaining buffer
            var oversizedValueLen = new byte[sizeof(int) + sizeof(uint) + sizeof(int) + sizeof(int) + 2];
            BinaryPrimitives.WriteInt32LittleEndian(oversizedValueLen, sizeof(uint));
            BinaryPrimitives.WriteInt32LittleEndian(oversizedValueLen.AsSpan(sizeof(int) + sizeof(uint)), 0);
            BinaryPrimitives.WriteInt32LittleEndian(oversizedValueLen.AsSpan(sizeof(int) + sizeof(uint) + sizeof(int)), 16);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(oversizedValueLen, out _, out _, out _));

            // Trailing unconsumed byte after valid payload
            var trailing = new byte[sizeof(int) + sizeof(uint) + sizeof(int) + sizeof(int) + 1];
            BinaryPrimitives.WriteInt32LittleEndian(trailing, sizeof(uint));
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedElementKey(trailing, out _, out _, out _));
        }

        [Test]
        public void DeserializeMigratedIndexKeyRoundTripsAndRejectsMalformedPayloads()
        {
            var key = "vset-key"u8;
            var value = new byte[VectorManager.IndexSize];
            value[0] = 0x5A;
            var expectedExpiration = new DateTime(2030, 1, 2, 3, 4, 5, DateTimeKind.Utc);

            var size = VectorManager.GetMigratedIndexKeySerializationSize(key, value);
            var buffer = new byte[size];
            VectorManager.SerializeMigratedIndexKey(buffer, key, value, expectedExpiration);

            VectorManager.DeserializeMigratedIndexKey(buffer, out var actualKey, out var actualValue, out var actualExpiration);
            ClassicAssert.AreEqual(key.ToArray(), actualKey.ToArray());
            ClassicAssert.AreEqual(value, actualValue.ToArray());
            ClassicAssert.AreEqual(expectedExpiration, actualExpiration);

            // Truncated buffer
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedIndexKey(buffer.AsSpan(0, size - 1), out _, out _, out _));

            // Trailing byte
            var trailing = new byte[size + 1];
            buffer.CopyTo(trailing, 0);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedIndexKey(trailing, out _, out _, out _));

            // Negative expiration ticks
            var badExpiration = (byte[])buffer.Clone();
            BinaryPrimitives.WriteInt64LittleEndian(badExpiration.AsSpan(size - sizeof(long)), -1);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedIndexKey(badExpiration, out _, out _, out _));

            // Out-of-range expiration ticks (> DateTime.MaxValue.Ticks)
            BinaryPrimitives.WriteInt64LittleEndian(badExpiration.AsSpan(size - sizeof(long)), DateTime.MaxValue.Ticks + 1);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedIndexKey(badExpiration, out _, out _, out _));

            // Negative key length
            var badKeyLen = new byte[16];
            BinaryPrimitives.WriteInt32LittleEndian(badKeyLen, -1);
            _ = Assert.Throws<GarnetException>(() =>
                VectorManager.DeserializeMigratedIndexKey(badKeyLen, out _, out _, out _));
        }

        [Test]
        public void ArgSliceVectorTryAddItemWithNamespaceHandlesBoundaryAndLargeKeysWithoutStackOverflow()
        {
            Exception threadException = null;

            // 256 KiB stack guarantees a 512 KiB stackalloc would trigger StackOverflowException.
            var thread = new Thread(() =>
            {
                try
                {
                    var ns = new byte[sizeof(uint)];
                    BinaryPrimitives.WriteUInt32LittleEndian(ns, 0x11223344);

                    // Exact stackalloc boundary (4 + 4 + 4 + 1012 = 1024), just above (1025), and > thread stack size (512 KiB).
                    int[] keyLengths = [1012, 1013, 512 * 1024];
                    var keys = new byte[keyLengths.Length][];
                    var vector = new ArgSliceVector();

                    for (var i = 0; i < keyLengths.Length; i++)
                    {
                        keys[i] = new byte[keyLengths[i]];
                        keys[i][0] = (byte)(i + 1);
                        keys[i][^1] = (byte)(0xF0 + i);
                        ClassicAssert.IsTrue(vector.TryAddItem(ns, keys[i]));
                    }

                    var index = 0;
                    foreach (var (namespaceBytes, keyBytes, hasNamespace) in vector)
                    {
                        ClassicAssert.IsTrue(hasNamespace);
                        ClassicAssert.AreEqual(ns, namespaceBytes.ReadOnlySpan.ToArray());
                        ClassicAssert.AreEqual(keys[index], keyBytes.ReadOnlySpan.ToArray());
                        index++;
                    }

                    ClassicAssert.AreEqual(keyLengths.Length, index);
                }
                catch (Exception ex)
                {
                    threadException = ex;
                }
            }, maxStackSize: 256 * 1024);

            thread.Start();
            thread.Join();

            if (threadException != null)
                throw threadException;
        }

        [Test]
        public void HandleMigratedElementKeyHandlesLargeKeyAboveStackAllocThreshold()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                using var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, enableVectorSetPreview: true);
                server.Start();
                var storeWrapper = server.Provider.StoreWrapper;
                var db = storeWrapper.DefaultDatabase;
                var vectorManager = db.VectorManager;
                var aofLog = storeWrapper.appendOnlyFile.Log;

                var localContext = vectorManager.ResolveMigratedContextForTest(VectorManager.ContextStep);
                var ns = new byte[sizeof(uint)];
                BinaryPrimitives.WriteUInt32LittleEndian(ns, (uint)localContext);

                // Key larger than the 1024-byte stackalloc threshold exercises the pinned ArrayPool path.
                var largeKey = GC.AllocateArray<byte>(16 * 1024, pinned: true);
                for (var i = 0; i < largeKey.Length; i++)
                    largeKey[i] = (byte)((i * 31 + 17) & 0xFF);
                var value = GC.AllocateArray<byte>(64, pinned: true);
                for (var i = 0; i < value.Length; i++)
                    value[i] = (byte)((i * 13 + 7) & 0xFF);

                var beforeTail = aofLog.GetTailAddress(0);

                using var storageSession = new StorageSession(storeWrapper, new(), new(), null, null, db.Id, null, vectorManager, null);
                Assert.DoesNotThrow(() =>
                    vectorManager.HandleMigratedElementKey(
                        ref storageSession.stringBasicContext,
                        ref storageSession.vectorBasicContext,
                        ns,
                        largeKey,
                        value));

                aofLog.Commit(spinWait: true);

                var migratedRecordCount = 0;
                using (var scan = aofLog.Scan(0, beforeTail, aofLog.GetTailAddress(0)))
                {
                    while (scan.GetNext(out var record, out _, out _))
                    {
                        unsafe
                        {
                            fixed (byte* recordPtr = record)
                            {
                                var header = *(AofHeader*)recordPtr;
                                if (header.opType != AofEntryType.StoreRMW)
                                    continue;

                                var keyPtr = recordPtr + sizeof(AofHeader);
                                var loggedKey = SpanByte.FromLengthPrefixedPinnedPointer(keyPtr);
                                var payloadPtr = keyPtr + loggedKey.TotalSize();

                                var parseState = new SessionParseState();
                                parseState.Initialize();
                                var stringInput = new StringInput { parseState = parseState };
                                _ = stringInput.DeserializeFrom(payloadPtr);

                                if (stringInput.header.cmd != RespCommand.VADD || stringInput.arg1 != VectorManager.MigrateElementKeyLogArg)
                                    continue;

                                migratedRecordCount++;
                                ClassicAssert.AreEqual(0, loggedKey.Length);
                                ClassicAssert.AreEqual(2, stringInput.parseState.Count);

                                var elementNamespaceAndKey = stringInput.parseState.GetArgSliceByRef(0).ReadOnlySpan;
                                var elementNsLen = BinaryPrimitives.ReadInt32LittleEndian(elementNamespaceAndKey);
                                ClassicAssert.AreEqual(sizeof(uint), elementNsLen);
                                var elementNsBytes = elementNamespaceAndKey.Slice(sizeof(int), elementNsLen);
                                var elementKeyLen = BinaryPrimitives.ReadInt32LittleEndian(elementNamespaceAndKey[(sizeof(int) + elementNsLen)..]);
                                ClassicAssert.AreEqual(largeKey.Length, elementKeyLen);
                                ClassicAssert.AreEqual(sizeof(int) + elementNsLen + sizeof(int) + elementKeyLen, elementNamespaceAndKey.Length);
                                var elementKeyBytes = elementNamespaceAndKey.Slice(sizeof(int) + elementNsLen + sizeof(int), elementKeyLen);
                                var loggedValue = stringInput.parseState.GetArgSliceByRef(1).ReadOnlySpan;

                                ClassicAssert.AreEqual(ns, elementNsBytes.ToArray());
                                ClassicAssert.AreEqual(largeKey, elementKeyBytes.ToArray());
                                ClassicAssert.AreEqual(value, loggedValue.ToArray());
                            }
                        }
                    }
                }

                ClassicAssert.AreEqual(1, migratedRecordCount, "Expected exactly one AOF StoreRMW entry for the migrated Vector Set element key.");
            }
            finally
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
                TestUtils.OnTearDown();
            }
        }
    }
}