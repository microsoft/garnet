// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Numerics.Tensors;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using static Garnet.test.TestUtils;

namespace Garnet.test
{
    [TestFixture]
    public class GarnetBitmapTests : TestBase
    {
        GarnetServer server;
        Random rng;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            var useReviv = false;
            foreach (var arg in TestContext.CurrentContext.Test.Arguments)
            {
                if (arg is RevivificationMode revivMode)
                {
                    useReviv = revivMode == RevivificationMode.UseReviv;
                    continue;
                }
            }

            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, useReviv: useReviv);
            server.Start();
            rng = new Random(674386);
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        private long LongRandom() => rng.NextInt64(long.MinValue, long.MaxValue);

        private ulong ULongRandom() => (ulong)LongRandom();

        private unsafe long ResponseToLong(byte[] response, int offset)
        {
            fixed (byte* ptr = response)
                return NumUtils.BytesToLong(ptr + offset);
        }

        [Test, Order(1)]
        [Category("SETBIT")]
        public void BitmapSetBitResponseTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "setResponseTest";
            ClassicAssert.IsFalse(db.StringSetBit(key, 7, true));
            ClassicAssert.IsFalse(db.StringSetBit(key, 14, true));
            ClassicAssert.IsFalse(db.StringSetBit(key, 37, true));
            ClassicAssert.IsFalse(db.StringSetBit(key, 144, true));
            ClassicAssert.IsFalse(db.StringSetBit(key, 777, true));
            ClassicAssert.IsFalse(db.StringSetBit(key, 1444, true));
            ClassicAssert.IsFalse(db.StringSetBit(key, 9999, true));


            ClassicAssert.IsTrue(db.StringSetBit(key, 7, true));
            ClassicAssert.IsTrue(db.StringSetBit(key, 14, true));
            ClassicAssert.IsTrue(db.StringSetBit(key, 37, true));
            ClassicAssert.IsTrue(db.StringSetBit(key, 144, true));
            ClassicAssert.IsTrue(db.StringSetBit(key, 777, true));
            ClassicAssert.IsTrue(db.StringSetBit(key, 1444, true));
            ClassicAssert.IsTrue(db.StringSetBit(key, 9999, true));

            ClassicAssert.IsTrue(db.StringGetBit(key, 7));
            ClassicAssert.IsFalse(db.StringGetBit(key, 8));
            ClassicAssert.IsTrue(db.StringGetBit(key, 14));
            ClassicAssert.IsFalse(db.StringGetBit(key, 15));

            ClassicAssert.IsTrue(db.StringGetBit(key, 37));
            ClassicAssert.IsFalse(db.StringGetBit(key, 42));
            ClassicAssert.IsFalse(db.StringGetBit(key, 52));

            ClassicAssert.IsTrue(db.StringGetBit(key, 144));
            ClassicAssert.IsFalse(db.StringGetBit(key, 164));
            ClassicAssert.IsFalse(db.StringGetBit(key, 174));

            ClassicAssert.IsTrue(db.StringGetBit(key, 777));
            ClassicAssert.IsFalse(db.StringGetBit(key, 888));
            ClassicAssert.IsFalse(db.StringGetBit(key, 999));

            ClassicAssert.IsTrue(db.StringGetBit(key, 1444));
            ClassicAssert.IsFalse(db.StringGetBit(key, 2444));
            ClassicAssert.IsFalse(db.StringGetBit(key, 3444));
            ClassicAssert.IsFalse(db.StringGetBit(key, 4444));

            ClassicAssert.IsFalse(db.StringGetBit(key, 6999));
            ClassicAssert.IsFalse(db.StringGetBit(key, 7999));
            ClassicAssert.IsFalse(db.StringGetBit(key, 8999));
            ClassicAssert.IsTrue(db.StringGetBit(key, 9999));

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("SETBIT", key, "-1", "1"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute("SETBIT", key, "9223372036854775807", "1"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);
        }

        [Test]
        [Category("SETBIT")]
        public void BitmapSetBitBoundaryValidationNegativeTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            const long offsetBeyondMax = (512L * 1024 * 1024 * 8);
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("SETBIT", "setbit_boundary_neg", offsetBeyondMax.ToString(), "1"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);
        }

        [Test]
        [Category("BITOP")]
        public void BitmapBitOpNotRejectsMultipleSourceKeys()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            db.StringSet("bitop_not_a", "ab");          // length 2
            db.StringSet("bitop_not_b", "abcdefghij");  // length 10

            // NOT is unary: a single source key works.
            ClassicAssert.AreEqual(2, (long)db.Execute("BITOP", "NOT", "bitop_not_dst", "bitop_not_a"));

            // More than one source key must be rejected, matching Redis. On unpatched
            // main the extra keys are silently accepted and NOT produces an undefined
            // result (destination length becomes that of the longest source).
            var ex = Assert.Throws<RedisServerException>(() =>
                db.Execute("BITOP", "NOT", "bitop_not_dst", "bitop_not_a", "bitop_not_b"));
            ClassicAssert.AreEqual("ERR BITOP NOT must be called with a single source key.", ex.Message);

            ex = Assert.Throws<RedisServerException>(() =>
                db.Execute("BITOP", "NOT", "bitop_not_dst", "bitop_not_a", "bitop_not_b", "bitop_not_a"));
            ClassicAssert.AreEqual("ERR BITOP NOT must be called with a single source key.", ex.Message);

            // The rejected commands leave the destination as the unary call left it.
            ClassicAssert.AreEqual(2, (long)db.Execute("STRLEN", "bitop_not_dst"));

            // AND/OR/XOR remain variadic and still accept multiple source keys.
            ClassicAssert.AreEqual(10, (long)db.Execute("BITOP", "AND", "bitop_and_dst", "bitop_not_a", "bitop_not_b"));
            ClassicAssert.AreEqual(10, (long)db.Execute("BITOP", "OR", "bitop_or_dst", "bitop_not_a", "bitop_not_b"));
            ClassicAssert.AreEqual(10, (long)db.Execute("BITOP", "XOR", "bitop_xor_dst", "bitop_not_a", "bitop_not_b"));
        }

        [Test, Order(2)]
        [Category("GETBIT")]
        public void BitmapGetBitResponseTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "getResponseTest";
            for (long i = 0; i < (1 << 5); i++)
            {
                ClassicAssert.IsFalse(db.StringGetBit(key, i));
            }

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("GETBIT", key, "-1"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute("GETBIT", key, "9223372036854775807"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);
        }

        [Test, Order(3)]
        [Category("SET+GET+BIT")]
        public void BitmapSetGetBitResponseTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "setGetResponseTest";
            long span = 1 << 10;
            for (long i = 0; i < span; i += 2)
            {
                ClassicAssert.IsFalse(db.StringSetBit(key, i, true));
            }

            for (long i = 0; i < span; i += 2)
            {
                ClassicAssert.IsTrue(db.StringGetBit(key, i));
                ClassicAssert.IsFalse(db.StringSetBit(key, i + 1, true));
            }

            for (long i = 0; i < span; i += 2)
            {
                ClassicAssert.IsTrue(db.StringSetBit(key, i, false));
                ClassicAssert.IsFalse(db.StringGetBit(key, i));
            }
        }

        [Test, Order(4)]
        [TestCase(10)]
        [TestCase(20)]
        [TestCase(30)]
        public void BitmapSimpleSetGet_PCT(int bytesPerSend)
        {
            using var lightClientRequest = TestUtils.CreateRequest();

            var expectedResponse = ":0\r\n";
            var response = lightClientRequest.SendCommandChunks("SETBIT mykey 7 1", bytesPerSend);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);

            expectedResponse = ":1\r\n";
            response = lightClientRequest.SendCommandChunks("GETBIT mykey 7", bytesPerSend);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test, Order(5)]
        [TestCase(false)]
        [TestCase(true)]
        [Category("SET+GET+BIT")]
        public void BitmapSetGetBitTest_LTM(bool preSet)
        {
            int bitmapBytes = 512;
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int keyCount = 8;
            int keyIter = 256;
            byte[] bitmap = new byte[bitmapBytes];
            Dictionary<int, Dictionary<long, bool>> state = [];

            if (preSet)
            {
                for (int i = 0; i < bitmapBytes; i++)
                    bitmap[i] = 0;
                for (int i = 0; i < keyCount; i++)
                {
                    string sKey = i.ToString();
                    db.StringSet(sKey, bitmap);
                }
            }

            //1. test SETBIT
            for (int i = 0; i < keyCount; i++)
            {
                int key = i;
                string sKey = key.ToString();

                for (int j = 0; j < keyIter; j++)
                {
                    long offset = rng.Next(0, bitmapBytes << 3);
                    bool set = rng.Next(0, 1) == 0 ? false : true;

                    bool returnedVal = db.StringSetBit(sKey, offset, set);
                    bool expectedVal = false;

                    if (state.ContainsKey(key) && state[key].ContainsKey(offset))
                    {
                        expectedVal = state[key][offset];
                        state[key][offset] = set;
                    }
                    else if (state.ContainsKey(key))
                    {
                        state[key].Add(offset, set);
                    }
                    else
                    {
                        state.Add(key, []);
                        state[key].Add(offset, set);
                    }

                    ClassicAssert.AreEqual(returnedVal, expectedVal);
                }
            }

            //2. Test GETBIT
            for (int i = 0; i < keyCount; i++)
            {
                int key = i;
                string sKey = key.ToString();

                for (int j = 0; j < keyIter; j++)
                {
                    long offset = rng.Next(0, bitmapBytes << 3);
                    bool returnedVal = db.StringGetBit(sKey, offset);
                    bool expectedVal = false;
                    if (state.ContainsKey(key) && state[key].ContainsKey(offset))
                        expectedVal = state[key][offset];
                    ClassicAssert.AreEqual(expectedVal, returnedVal, $"offset {offset}");
                }
            }
        }

        [Test, Order(6)]
        [Category("BITCOUNT")]
        [TestCase("DOTNET_EnableAVX2", "0")]
        [TestCase("DOTNET_EnableHWIntrinsic", "1")]
        [TestCase("DOTNET_EnableHWIntrinsic", "0")]
        public void BitmapSimpleBitCountTest(string arg, string val)
        {
            // Dispose the [SetUp] server to free the port for the external GarnetServerTestProcess
            server.Dispose();
            server = null;
            using var testProcess = new GarnetServerTestProcess(new() { [arg] = val }, TestUtils.TestPort);
            try
            {
                using var redis = ConnectionMultiplexer.Connect(testProcess.Options);

                var db = redis.GetDatabase(0);
                var maxBitmapLen = 1 << 12;
                var iter = 1024;
                var expectedCount = 0;
                var key = "SimpleBitCountTest";

                for (var i = 0; i < iter; i++)
                {
                    var offset = rng.Next(1, maxBitmapLen);
                    var set = !db.StringSetBit(key, offset, true);
                    expectedCount += set ? 1 : 0;
                }

                var count = db.StringBitCount(key);
                ClassicAssert.AreEqual(expectedCount, count);
            }
            catch
            {
                testProcess.RecordTestOutput();
                throw;
            }
        }

        private static int Index(long offset) => (int)(offset >> 3);

        private static unsafe long Count(byte[] bitmap, int startOffset = 0, int endOffset = -1)
        {
            fixed (byte* b = bitmap)
                return Count(b, bitmap.Length, startOffset, endOffset);
        }

        private static unsafe long Count(byte* bitmap, int bitmapLen, int startOffset = 0, int endOffset = -1)
        {
            long count = 0;
            if (startOffset < 0 && endOffset < 0 && startOffset > endOffset)
                return 0;

            int start = startOffset < 0 ? Math.Max(bitmapLen + startOffset, 0) : startOffset;
            int end = endOffset < 0 ? Math.Max(bitmapLen + endOffset, 0) : endOffset;
            end = Math.Min(end, bitmapLen - 1);

            if (start >= bitmapLen) // If startOffset greater that valLen always bitcount zero
                return 0;

            if (start > end) // If start offset beyond endOffset return 0
                return 0;

            for (int i = start; i < end + 1; i++)
            {
                byte byteVal = bitmap[i];
                count += (byteVal & 1);
                count += ((byteVal & 2) >> 1);
                count += ((byteVal & 4) >> 2);
                count += ((byteVal & 8) >> 3);
                count += ((byteVal & 16) >> 4);
                count += ((byteVal & 32) >> 5);
                count += ((byteVal & 64) >> 6);
                count += ((byteVal & 128) >> 7);
            }
            return count;
        }

        [Test, Order(7)]
        [Category("BITCOUNT")]
        public void BitmapBitCountBetweenOffsetsTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "BitCountBetweenOffsetsTest";

            long count = db.StringBitCount(key);
            ClassicAssert.AreEqual(count, 0);

            int maxBitmapLen = 1 << 12;
            int iter = 1024;

            List<long> offsets = [];
            long maxOffset = 0;
            for (int i = 0; i < iter; i++)
            {
                long offset = rng.Next(1, maxBitmapLen);
                db.StringSetBit(key, offset, true);
                maxOffset = Math.Max(offset, maxOffset);
                offsets.Add(offset);
            }

            long maxSizeInBytes = (maxOffset >> 3) + 1;
            byte[] bitmap = new byte[maxSizeInBytes];
            for (int i = 0; i < iter; i++)
            {
                long offset = offsets[i];
                int byteIndex = Index(offset);
                int bitIndex = (int)(offset & 7);

                byte byteVal = bitmap[byteIndex];
                byteVal = (byte)((byteVal & ~(1 << bitIndex)) | (1 << bitIndex));
                bitmap[byteIndex] = byteVal;
            }

            long expectedCount = Count(bitmap, 0, -1);
            count = db.StringBitCount(key, 0, -1);
            ClassicAssert.AreEqual(expectedCount, count, $"startOffset {0}, endOffset {-1}, bitmapLength {bitmap.Length}");

            //Test with startOffset
            for (int i = 0; i < iter; i++)
            {
                int startOffset = rng.Next(1, (int)maxSizeInBytes);
                expectedCount = Count(bitmap, startOffset, -1);
                count = db.StringBitCount(key, startOffset);

                ClassicAssert.AreEqual(expectedCount, count, $"startOffset {startOffset}, endOffset {-1}, maxSizeInBytes {maxSizeInBytes}");
            }

            //Test with startOffset and endOffset
            for (int i = 0; i < iter; i++)
            {
                int startOffset = rng.Next(1, (int)maxSizeInBytes);
                int endOffset = rng.Next(startOffset, (int)maxSizeInBytes);
                expectedCount = Count(bitmap, startOffset, endOffset);
                count = db.StringBitCount(key, startOffset, endOffset);

                ClassicAssert.AreEqual(expectedCount, count, $"startOffset {startOffset}, endOffset {endOffset}, maxSizeInBytes {maxSizeInBytes}");
            }
        }

        [Test, Order(8)]
        [Category("BITCOUNT")]
        public void BitmapBitCountBetweenOffsetsTestV2()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "BitCountBetweenOffsetsTestV2";

            long count = db.StringBitCount(key);
            ClassicAssert.AreEqual(count, 0);

            int maxBitmapLen = 1 << 12;
            int iter = 1 << 5;
            byte[] buf = new byte[maxBitmapLen >> 3];

            for (int j = 0; j < iter; j++)
            {
                for (int i = 0; i < buf.Length; i++)
                    buf[i] = (byte)rng.Next(0, 128);

                db.StringSet(key, buf);

                int startOffset = rng.Next(1, buf.Length);
                int endOffset = rng.Next(startOffset, buf.Length);

                long expectedCount = Count(buf, startOffset, endOffset);
                count = db.StringBitCount(key, startOffset, endOffset);

                ClassicAssert.AreEqual(expectedCount, count, $"{startOffset} {endOffset}");
            }
        }

        [Test, Order(9)]
        [Category("BITCOUNT")]
        public void BitmapBitCountNegativeOffsets()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "BitmapBitCountNegativeOffsets";
            int maxBitmapLen = 1 << 12;
            int maxByteLen = maxBitmapLen >> 3;
            int iter = 1 << 5;
            byte[] buf = new byte[maxByteLen];
            long expectedCount;
            long count;

            //check offsets in range
            for (int j = 0; j < iter; j++)
            {
                rng.NextBytes(buf);
                db.StringSet(key, buf);

                int startOffset = j == 0 ? -10 : rng.Next(-maxByteLen, 0);
                int endOffset = j == 0 ? -1 : rng.Next(startOffset, 0);

                expectedCount = Count(buf, startOffset, endOffset);
                count = db.StringBitCount(key, startOffset, endOffset);

                ClassicAssert.AreEqual(expectedCount, count, $"{startOffset} {endOffset}");
            }

            //check negative offsets beyond range
            for (int j = 0; j < iter; j++)
            {
                rng.NextBytes(buf);
                db.StringSet(key, buf);

                int startOffset = j == 0 ? -10 : rng.Next(-maxByteLen << 1, -maxByteLen);
                int endOffset = j == 0 ? -1 : rng.Next(startOffset, -maxByteLen);

                expectedCount = Count(buf, startOffset, endOffset);
                count = db.StringBitCount(key, startOffset, endOffset);

                ClassicAssert.AreEqual(expectedCount, count, $"{startOffset} {endOffset}");
            }
        }

        [Test, Order(10)]
        [Category("BITCOUNT")]
        public void BitmapBitCountTest_LTM()
        {
            int bitmapBytes = 512;
            server.Dispose();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir,
                lowMemory: true,
                pageCount: 2,  // Specify pageCount instead of memorySize to avoid LogSizeTracker.MinTargetPageCount requirement
                pageSize: MinKvLogPageSize.ToString());
            server.Start();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int keyCount = 64;
            byte[] bitmap = new byte[bitmapBytes];
            List<long> bitmapList = [];

            for (int i = 0; i < keyCount; i++)
            {
                string sKey = i.ToString();
                rng.NextBytes(bitmap);

                bitmapList.Add(Count(bitmap));
                db.StringSet(sKey, bitmap);
            }

            int iter = 128;
            for (int i = 0; i < iter; i++)
            {
                int key = rng.Next(0, keyCount);
                string sKey = key.ToString();
                long count = db.StringBitCount(sKey);
                long expectedCount = bitmapList[key];
                ClassicAssert.AreEqual(expectedCount, count);
            }
        }

        [Test, Order(11)]
        [TestCase(10)]
        [TestCase(20)]
        [TestCase(30)]
        public unsafe void BitmapSimpleBITCOUNT_PCT(int bytesPerSend)
        {
            //*2\r\n$8\r\nBITCOUNT\r\n
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            using var lightClientRequest = TestUtils.CreateRequest();
            var db = redis.GetDatabase(0);

            string key = "mykey";
            int maxBitmapLen = 1 << 12;
            byte[] buf = new byte[maxBitmapLen >> 3];
            rng.NextBytes(buf);
            db.StringSet(key, buf);

            long expectedCount = Count(buf);
            long count = 0;
            byte[] response = lightClientRequest.SendCommandChunks("BITCOUNT mykey", bytesPerSend);
            count = ResponseToLong(response, 1);
            ClassicAssert.AreEqual(expectedCount, count);
        }

        private static unsafe long Bitpos(byte[] bitmap, int startOffset = 0, int endOffset = -1, bool set = true)
        {
            long pos = 0;
            var start = startOffset < 0 ? Math.Max(bitmap.Length + startOffset, 0) : startOffset;
            var end = endOffset < 0 ? Math.Max(bitmap.Length + endOffset, 0) : endOffset;
            end = Math.Min(end, bitmap.Length - 1);

            if (start >= bitmap.Length) // If startOffset greater that valLen alway bitcount zero
                return -1;

            if (start > end) // If start offset beyond endOffset return 0
                return -1;

            var mask = (byte)(!set ? 0xFF : 0x00);
            var setbit = set ? 1 : 0;
            fixed (byte* b = bitmap)
            {
                var curr = b + start;
                var vend = b + end + 1;
                while (curr < vend)
                {
                    if (*curr != mask) break;
                    curr++;
                }

                if (curr > vend) return -1;

                pos = (curr - b) << 3;

                var value = *curr;
                for (var i = 7; i >= 0; i--)
                {
                    if (((value & (1 << i)) >> i) == setbit)
                        return pos;
                    pos++;
                }
            }

            return pos;
        }

        [Test, Order(12)]
        [Category("BITPOS")]
        public void BitmapSimpleBitPosTests()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "SimpleBitPosTests";

            byte[] buf;
            var maxBitmapLen = 1 << 10;
            var iter = 256;
            long maxOffset = 0;
            for (var i = 0; i < iter; i++)
            {
                long offset = rng.Next(1, maxBitmapLen);
                _ = db.StringSetBit(key, offset, true);
                buf = db.StringGet(key);

                var offsetPos = db.StringBitPosition(key, true);
                ClassicAssert.AreEqual(offset, offsetPos, $"iter:{i}");

                buf = db.StringGet(key);
                var expectedPos = Bitpos(buf, set: true);
                ClassicAssert.AreEqual(expectedPos, offsetPos, $"iter:{i}");

                _ = db.StringSetBit(key, offset, false);
                maxOffset = Math.Max(maxOffset, offset);
            }

            for (var i = 0; i < maxOffset; i++)
                _ = db.StringSetBit(key, i, true);

            var count = db.StringBitCount(key);
            ClassicAssert.AreEqual(count, maxOffset);

            for (var i = 0; i < iter; i++)
            {
                long offset = rng.Next(1, (int)maxOffset);
                _ = db.StringSetBit(key, offset, false);

                buf = db.StringGet(key);
                var offsetPos = db.StringBitPosition(key, false);
                ClassicAssert.AreEqual(offset, offsetPos, $"iter:{i}");

                buf = db.StringGet(key);
                var expectedPos = Bitpos(buf, set: false);
                ClassicAssert.AreEqual(expectedPos, offsetPos, $"iter:{i}");

                _ = db.StringSetBit(key, offset, true);
            }
        }

        [Test, Order(13)]
        [Category("BITPOS")]
        public void BitmapBitPosOffsetsTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitPosNegativeOffsets";

            var maxBitmapLen = 1 << 12;
            var maxByteLen = maxBitmapLen >> 3;
            var iter = 1 << 5;
            var buf = new byte[maxByteLen];
            long expectedPos;
            long pos;

            for (var j = 0; j < iter; j++)
            {
                rng.NextBytes(buf);
                _ = db.StringSet(key, buf);

                var startOffset = rng.Next(0, maxByteLen);
                var endOffset = rng.Next(startOffset, maxByteLen);

                var set = rng.Next(0, 1) == 0 ? false : true;
                expectedPos = Bitpos(buf, startOffset, endOffset, set);
                pos = db.StringBitPosition(key, set, startOffset, endOffset);

                ClassicAssert.AreEqual(expectedPos, pos, $"{j} {set} {startOffset} {endOffset}");

                var startBitOffset = startOffset << 3;
                var endBitOffset = endOffset << 3;
                pos = db.StringBitPosition(key, set, startBitOffset, endBitOffset, StringIndexType.Bit);
                ClassicAssert.AreEqual(expectedPos, pos, $"{j} {set} {startBitOffset} {endBitOffset} bit");
            }

            // check negative offsets in range
            for (var j = 0; j < iter; j++)
            {
                rng.NextBytes(buf);
                _ = db.StringSet(key, buf);

                int startOffset = j == 0 ? -10 : rng.Next(-maxByteLen, 0);
                var endOffset = j == 0 ? -1 : rng.Next(startOffset, 0);

                var set = rng.Next(0, 1) != 0;
                expectedPos = Bitpos(buf, startOffset, endOffset, set);
                pos = db.StringBitPosition(key, set, startOffset, endOffset);
                ClassicAssert.AreEqual(expectedPos, pos, $"{j} {set} {startOffset} {endOffset}");

                var startBitOffset = startOffset << 3;
                var endBitOffset = endOffset << 3;
                pos = db.StringBitPosition(key, set, startBitOffset, endBitOffset, StringIndexType.Bit);
                ClassicAssert.AreEqual(expectedPos, pos, $"{j} {set} {startBitOffset} {endBitOffset} bit");
            }
        }

        [Test, Order(14)]
        [Category("BITPOS")]
        public void BitmapBitPosTest_LTM()
        {
            var bitmapBytes = 512;
            server.Dispose();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir,
                lowMemory: true,
                memorySize: (MinKvLogPageSize << 3).ToString(),  // Must be at least LogSizeTracker.MinTargetPageCount pages due to memory size tracking
                pageSize: MinKvLogPageSize.ToString());
            server.Start();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var keyCount = 64;
            var bitmap = new byte[bitmapBytes];
            List<long> bitmapList = [];

            for (var i = 0; i < keyCount; i++)
            {
                string sKey = i.ToString();
                rng.NextBytes(bitmap);

                bitmapList.Add(Bitpos(bitmap, set: true));
                _ = db.StringSet(sKey, bitmap);
            }

            var iter = 128;
            for (var i = 0; i < iter; i++)
            {
                int key = rng.Next(0, keyCount);
                var sKey = key.ToString();
                var pos = db.StringBitPosition(sKey, true);
                var expectedPos = bitmapList[key];
                ClassicAssert.AreEqual(expectedPos, pos);
            }
        }

        [Test]
        [Category("BITPOS")]
        public void BitmapBitPosTest_BoundaryConditions()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            const int bitmapSize = 24;
            byte[] bitmap = new byte[bitmapSize];

            string key = "mybitmap";
            ClassicAssert.IsTrue(db.StringSet(key, bitmap));

            // first unset bit, should increment
            for (int i = 0; i < bitmapSize; i++)
            {
                // first unset bit
                ClassicAssert.AreEqual(i, db.StringBitPosition(key, false));
                ClassicAssert.IsFalse(db.StringSetBit(key, i, true));
            }
        }

        [Test, Order(15)]
        [TestCase(10)]
        [TestCase(20)]
        [TestCase(30)]
        public unsafe void BitmapSimpleBITPOS_PCT(int bytesPerSend)
        {
            //*2\r\n$8\r\nBITCOUNT\r\n
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            using var lightClientRequest = TestUtils.CreateRequest();
            var db = redis.GetDatabase(0);

            string key = "mykey";
            var maxBitmapLen = 1 << 12;
            var buf = new byte[maxBitmapLen >> 3];
            rng.NextBytes(buf);
            db.StringSet(key, buf);

            var expectedPos = Bitpos(buf);
            long pos = 0;
            var response = lightClientRequest.SendCommandChunks("BITPOS mykey 1", bytesPerSend);
            pos = ResponseToLong(response, 1);
            ClassicAssert.AreEqual(expectedPos, pos);
        }

        private static byte[] CopyBitmap(byte[] sourceBitmap, bool invert = false)
        {
            var dst = new byte[sourceBitmap.Length];
            if (invert)
                TensorPrimitives.OnesComplement<byte>(sourceBitmap, dst);
            else
                sourceBitmap.AsSpan().CopyTo(dst);

            return dst;
        }

        private static void ApplyBitop(ref byte[] dst, byte[] src, Func<byte, byte, byte> op)
        {
            if (dst.Length < src.Length)
            {
                var newDst = new byte[src.Length];
                dst.AsSpan().CopyTo(newDst);
                dst = newDst;
            }

            for (var i = 0; i < src.Length; i++)
            {
                dst[i] = op(dst[i], src[i]);
            }

            for (var i = src.Length; i < dst.Length; i++)
            {
                dst[i] = op(dst[i], 0);
            }
        }

        [Test, Order(19)]
        [Category("BITOP")]
        public void BitOp_Unary_BitwiseNot(
            [Values(Bitwise.Not)] Bitwise op,
            [Values(1, 2, 16, 32 + 3, 128 + 32 + 3, 256 + 32 + 3, 512 + 32 + 3, 4096, 4096 + 32, 4096 + 32 + 3)] int bitmapLength)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var srcKey = "src";
            var dstKey = "dst";

            var srcKeyBitmap = new byte[bitmapLength];
            rng.NextBytes(srcKeyBitmap);
            var expectedBitmap = CopyBitmap(srcKeyBitmap, invert: true);
            db.StringSet(srcKey, srcKeyBitmap);

            var size = db.StringBitOperation(op, dstKey, srcKey);
            ClassicAssert.AreEqual(expectedBitmap.Length, size);

            byte[] actualBitmap = db.StringGet(dstKey);
            ClassicAssert.AreEqual(expectedBitmap.Length, actualBitmap.Length);
            ClassicAssert.AreEqual(expectedBitmap, actualBitmap);
        }

        [Test]
        [Category("BITOP")]
        public void BitOp_Binary_SameSize(
            [Values(new[] { "DOTNET_EnableHWIntrinsic", "1" }, new[] { "DOTNET_PreferredVectorBitWidth", "128" }, new[] { "DOTNET_EnableHWIntrinsic", "0" })] string[] environment,
            [Values(Bitwise.And, Bitwise.Or, Bitwise.Xor, Bitwise.Diff)] Bitwise op,
            [Values(512 + 32 + 3)] int bitmapSize,
            [Values(2, 3, 4)] int keys)
        {
            Dictionary<string, string> args = [];
            for (var i = 0; i < environment.Length; i += 2)
            {
                args[environment[i]] = environment[i + 1];
            }

            // Dispose the [SetUp] server to free the port for the external GarnetServerTestProcess
            server.Dispose();
            server = null;
            using var testProcess = new GarnetServerTestProcess(args, TestUtils.TestPort);
            try
            {
                BitOp_Binary_SameSize(testProcess.Options, op, bitmapSize, keys);
            }
            catch
            {
                testProcess.RecordTestOutput();
                throw;
            }
        }

        [Test]
        [Category("BITOP")]
        public void BitOp_Binary_SameSize(
            [Values(Bitwise.And, Bitwise.Or, Bitwise.Xor, Bitwise.Diff)] Bitwise op,
            [Values(1, 2, 16, 32 + 3, 128 + 32 + 3, 256 + 32 + 3, 512 + 32 + 3, 4096, 4096 + 32, 4096 + 32 + 3)] int bitmapSize,
            [Values(2, 3, 4)] int keys)
        {
            BitOp_Binary_SameSize(TestUtils.GetConfig(), op, bitmapSize, keys);
        }

        private void BitOp_Binary_SameSize(
            ConfigurationOptions configOptions,
            Bitwise op,
            int bitmapSize,
            int keys)
        {
            Func<byte, byte, byte> opFunc = op switch
            {
                Bitwise.And => static (a, b) => (byte)(a & b),
                Bitwise.Or => static (a, b) => (byte)(a | b),
                Bitwise.Xor => static (a, b) => (byte)(a ^ b),
                Bitwise.Diff => static (a, b) => (byte)(a & ~b),

                _ => throw new NotSupportedException()
            };

            using var redis = ConnectionMultiplexer.Connect(configOptions);
            var db = redis.GetDatabase(0);

            var srcKeys = new RedisKey[keys];
            var srcKeyBitmaps = new byte[keys][];

            var dstKey = "dst";
            var expectedBitmap = new byte[bitmapSize];

            for (var i = 0; i < srcKeys.Length; i++)
            {
                srcKeyBitmaps[i] = new byte[bitmapSize];
                rng.NextBytes(srcKeyBitmaps[i]);

                srcKeys[i] = "src" + i;
                db.StringSet(srcKeys[i], srcKeyBitmaps[i]);

                if (i == 0)
                    srcKeyBitmaps[i].AsSpan().CopyTo(expectedBitmap);
                else
                    ApplyBitop(ref expectedBitmap, srcKeyBitmaps[i], opFunc);
            }

            var size = db.StringBitOperation(op, dstKey, srcKeys);
            ClassicAssert.AreEqual(expectedBitmap.Length, size);

            byte[] actualBitmap = db.StringGet(dstKey);
            ClassicAssert.AreEqual(expectedBitmap.Length, actualBitmap.Length);
            ClassicAssert.AreEqual(expectedBitmap, actualBitmap);
        }


        [Test, Order(20)]
        [Category("BITOP")]
        public void BitOp_Binary_DifferentTails(
            [Values(Bitwise.And, Bitwise.Or, Bitwise.Xor, Bitwise.Diff)] Bitwise op,
            [Values(1, 2, 16, 32 + 3, 128 + 32 + 3, 256 + 32 + 3, 512 + 32 + 3, 4096, 4096 + 32, 4096 + 32 + 3)] int sharedLength,
            [Values(new int[] { 0, 7 }, new int[] { 16, 0, 7 }, new int[] { 1, 16, 1, 32 })] int[] additionalLengths)
        {
            Func<byte, byte, byte> opFunc = op switch
            {
                Bitwise.And => static (a, b) => (byte)(a & b),
                Bitwise.Or => static (a, b) => (byte)(a | b),
                Bitwise.Xor => static (a, b) => (byte)(a ^ b),
                Bitwise.Diff => static (a, b) => (byte)(a & ~b),

                _ => throw new NotSupportedException()
            };

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var srcKeyCount = additionalLengths.Length;
            var srcKeys = new RedisKey[srcKeyCount];
            var srcKeyBitmaps = new byte[srcKeyCount][];
            var srcMaxLength = sharedLength + Enumerable.Max(additionalLengths);

            var dstKey = "dst";
            var expectedBitmap = new byte[srcMaxLength];

            for (var i = 0; i < srcKeys.Length; i++)
            {
                srcKeyBitmaps[i] = new byte[sharedLength + additionalLengths[i]];
                rng.NextBytes(srcKeyBitmaps[i]);

                srcKeys[i] = "src" + i;
                db.StringSet(srcKeys[i], srcKeyBitmaps[i]);

                if (i == 0)
                    srcKeyBitmaps[i].AsSpan().CopyTo(expectedBitmap);
                else
                    ApplyBitop(ref expectedBitmap, srcKeyBitmaps[i], opFunc);
            }

            var size = db.StringBitOperation(op, dstKey, srcKeys);
            ClassicAssert.AreEqual(expectedBitmap.Length, size);

            byte[] actualBitmap = db.StringGet(dstKey);
            ClassicAssert.AreEqual(expectedBitmap.Length, actualBitmap.Length);
            ClassicAssert.AreEqual(expectedBitmap, actualBitmap);
        }

        // Regression test for a use-after-fixed bug in the BITOP read callback:
        // for overflow values (byte[] > MaxInlineValueSize, default 4 KB) the callback used to
        // capture a pointer inside a `fixed` block and dereference it later from the BITOP
        // execution path; GC compaction between the two could relocate the byte[], causing
        // BITOP to read garbage. Running BITOP on overflow-sized values while a background
        // thread periodically triggers compacting GCs must produce stable, correct results.
        [Test, Order(21)]
        [Category("BITOP")]
        public void BitOp_OverflowValues_StableUnderGCCompaction(
            [Values(Bitwise.And, Bitwise.Or, Bitwise.Xor, Bitwise.Diff)] Bitwise op)
        {
            // Pick lengths that exceed the default ObjectAllocator MaxInlineValueSize (4 KB),
            // which forces values into the overflow (heap byte[]) path inside Tsavorite.
            const int sharedLength = 4096 + 32 + 3;
            var additionalLengths = new[] { 0, 7 };

            Func<byte, byte, byte> opFunc = op switch
            {
                Bitwise.And => static (a, b) => (byte)(a & b),
                Bitwise.Or => static (a, b) => (byte)(a | b),
                Bitwise.Xor => static (a, b) => (byte)(a ^ b),
                Bitwise.Diff => static (a, b) => (byte)(a & ~b),
                _ => throw new NotSupportedException()
            };

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var srcKeyCount = additionalLengths.Length;
            var srcKeys = new RedisKey[srcKeyCount];
            var srcKeyBitmaps = new byte[srcKeyCount][];
            var srcMaxLength = sharedLength + Enumerable.Max(additionalLengths);

            const string dstKey = "dst";
            var expectedBitmap = new byte[srcMaxLength];

            for (var i = 0; i < srcKeys.Length; i++)
            {
                srcKeyBitmaps[i] = new byte[sharedLength + additionalLengths[i]];
                rng.NextBytes(srcKeyBitmaps[i]);

                srcKeys[i] = "src" + i;
                db.StringSet(srcKeys[i], srcKeyBitmaps[i]);

                if (i == 0)
                    srcKeyBitmaps[i].AsSpan().CopyTo(expectedBitmap);
                else
                    ApplyBitop(ref expectedBitmap, srcKeyBitmaps[i], opFunc);
            }

            // Background thread that periodically forces compacting GCs to maximize the chance
            // of the GC running between the BITOP read callback's `fixed` block and the
            // subsequent in-server BITOP execution. Before the fix this exposed a stale-pointer
            // dereference that produced wrong bytes.
            using var stop = new System.Threading.CancellationTokenSource();
            var gcThread = new System.Threading.Thread(() =>
            {
                while (!stop.IsCancellationRequested)
                {
                    System.Runtime.GCSettings.LargeObjectHeapCompactionMode =
                        System.Runtime.GCLargeObjectHeapCompactionMode.CompactOnce;
                    GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
                    System.Threading.Thread.Sleep(1);
                }
            })
            { IsBackground = true, Name = "BitOpGCStress" };
            gcThread.Start();

            try
            {
                const int iterations = 100;
                for (var iter = 0; iter < iterations; iter++)
                {
                    var size = db.StringBitOperation(op, dstKey, srcKeys);
                    ClassicAssert.AreEqual(expectedBitmap.Length, size, $"Iteration {iter}: BITOP returned wrong size");

                    byte[] actualBitmap = db.StringGet(dstKey);
                    ClassicAssert.AreEqual(expectedBitmap.Length, actualBitmap.Length, $"Iteration {iter}: GET returned wrong length");
                    ClassicAssert.AreEqual(expectedBitmap, actualBitmap, $"Iteration {iter}: BITOP {op} produced incorrect bytes");
                }
            }
            finally
            {
                stop.Cancel();
                gcThread.Join();
            }
        }

        // BITOP holds the epoch while it uses pointers into the log. A source that has to be read from disk must not
        // leave the epoch acquired after BITOP returns: pages could then never be evicted, so writes from every
        // client would hang once the log is full.
        [Test, Order(22)]
        [Category("BITOP")]
        public void BitOp_SourcesOnDisk(
            [Values(Bitwise.And, Bitwise.Or, Bitwise.Xor, Bitwise.Diff, Bitwise.Not)] Bitwise op,
            [Values] bool inTransaction)
        {
            server.Dispose();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, lowMemory: true);
            server.Start();

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            const int length = 64;
            const string dstKey = "dst";
            var srcKeys = op == Bitwise.Not ? new RedisKey[] { "src0" } : ["src0", "src1", "src2"];
            var expectedBitmap = new byte[length];

            for (var i = 0; i < srcKeys.Length; i++)
            {
                var srcBitmap = new byte[length];
                rng.NextBytes(srcBitmap);
                db.StringSet(srcKeys[i], srcBitmap);

                if (i == 0)
                    srcBitmap.AsSpan().CopyTo(expectedBitmap);
                else
                    ApplyBitop(ref expectedBitmap, srcBitmap, op switch
                    {
                        Bitwise.And => static (a, b) => (byte)(a & b),
                        Bitwise.Or => static (a, b) => (byte)(a | b),
                        Bitwise.Xor => static (a, b) => (byte)(a ^ b),
                        Bitwise.Diff => static (a, b) => (byte)(a & ~b),
                        _ => throw new NotSupportedException()
                    });
            }

            if (op == Bitwise.Not)
            {
                for (var i = 0; i < length; i++)
                    expectedBitmap[i] = (byte)~expectedBitmap[i];
            }

            // Push the sources out of memory. This also has to keep working after each BITOP.
            var filler = new byte[512];
            void FillLog()
            {
                for (var i = 0; i < 256; i++)
                    db.StringSet("filler" + i, filler);
            }

            FillLog();

            for (var iter = 0; iter < 5; iter++)
            {
                long size;
                if (inTransaction)
                {
                    var txn = db.CreateTransaction();
                    var sizeTask = txn.StringBitOperationAsync(op, dstKey, srcKeys);
                    ClassicAssert.IsTrue(txn.Execute());
                    size = sizeTask.GetAwaiter().GetResult();
                }
                else
                {
                    size = db.StringBitOperation(op, dstKey, srcKeys);
                }

                ClassicAssert.AreEqual(length, size, $"Iteration {iter}: BITOP returned wrong size");
                ClassicAssert.AreEqual(expectedBitmap, (byte[])db.StringGet(dstKey), $"Iteration {iter}: BITOP {op} produced incorrect bytes");

                FillLog();
            }
        }

        [Order(42)]
        [Test]
        [Category("BITFIELD")]
        public async Task BitopNotTransactionAsync()
        {
            const string Key = nameof(BitopNotTransactionAsync);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();

            _ = await db.StringSetAsync(Key, new byte[] { 0 }).ConfigureAwait(false);

            // BITOP in transaction
            {
                var trans = db.CreateTransaction();
                var opRes = trans.ExecuteAsync("BITOP", "NOT", Key, Key).ConfigureAwait(false);

                _ = await trans.ExecuteAsync();

                _ = await opRes;
            }

            // Check result
            var res = (byte[])await db.StringGetAsync(Key).ConfigureAwait(false);
            ClassicAssert.AreEqual(new byte[] { 255 }, res);
        }

        [Order(43)]
        [Test]
        [Category("BITFIELD")]
        public async Task BitopAndTransactionAsync()
        {
            const string Key = nameof(BitopAndTransactionAsync);
            const string KeyA = nameof(BitopAndTransactionAsync) + "A";
            const string KeyB = nameof(BitopAndTransactionAsync) + "B";

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();

            _ = await db.StringSetAsync(KeyA, new byte[] { 0b1001_1001 }).ConfigureAwait(false);
            _ = await db.StringSetAsync(KeyB, new byte[] { 0b0111_1110 }).ConfigureAwait(false);

            // BITOP in transaction
            {
                var trans = db.CreateTransaction();
                var opRes = trans.ExecuteAsync("BITOP", "AND", Key, KeyA, KeyB).ConfigureAwait(false);

                _ = await trans.ExecuteAsync();

                _ = await opRes;
            }

            // Check result
            var res = (byte[])await db.StringGetAsync(Key).ConfigureAwait(false);
            ClassicAssert.AreEqual(new byte[] { 0b0001_1000 }, res);
        }

        [Test]
        [Category("BITFIELD")]
        [TestCase("BITFIELD {0}")]
        [TestCase("BITFIELD_RO {0}")]
        [TestCase("BITFIELD {0} OVERFLOW SAT")]
        public void BitFieldWithoutSubcommandsReturnsEmptyArray(string command)
        {
            const string Key = nameof(BitFieldWithoutSubcommandsReturnsEmptyArray);

            using var lightClientRequest = TestUtils.CreateRequest();

            var response = lightClientRequest.SendCommands(string.Format(command, Key), "PING");
            TestUtils.AssertEqualUpToExpectedLength("*0\r\n+PONG\r\n", response);
        }

        [TestCase("4142", "INCRBY u8 0 200 OVERFLOW FAIL", "*1\r\n:9\r\n", "0942")]
        [TestCase("4142", "OVERFLOW FAIL INCRBY i8 0 100 OVERFLOW WRAP INCRBY u8 8 1", "*2\r\n$-1\r\n:67\r\n", "4143")]
        [TestCase("414243", "OVERFLOW SAT SET i8 0 200 OVERFLOW FAIL SET i8 8 200 OVERFLOW WRAP SET u8 16 300",
            "*3\r\n:65\r\n$-1\r\n:67\r\n", "7F422C")]
        [TestCase("4142", "GET u8 0 INCRBY u8 0 200 OVERFLOW SAT INCRBY u8 8 200 GET u8 8 OVERFLOW FAIL",
            "*4\r\n:65\r\n:9\r\n:255\r\n:255\r\n", "09FF")]
        [TestCase("4142", "OVERFLOW FAIL INCRBY i8 0 100 GET u8 0 INCRBY i8 8 100 OVERFLOW SAT INCRBY i8 0 100 INCRBY i8 8 100",
            "*5\r\n$-1\r\n:65\r\n$-1\r\n:127\r\n:127\r\n", "7F7F")]
        [Category("BITFIELD")]
        public void BitFieldOverflowScopesFollowingSubcommands(string initialHex, string subcommands, string expectedResponse, string expectedHex)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = nameof(BitFieldOverflowScopesFollowingSubcommands);
            using var lightClientRequest = TestUtils.CreateRequest(countResponseType: CountResponseType.Bytes);

            foreach (var useTransaction in new[] { false, true })
            {
                db.StringSet(key, Convert.FromHexString(initialHex));
                var command = $"BITFIELD {key} {subcommands}";
                if (useTransaction)
                {
                    var queued = lightClientRequest.SendCommands("MULTI", command, numTokensCmd1: 5, numTokensCmd2: 9);
                    TestUtils.AssertEqualUpToExpectedLength("+OK\r\n+QUEUED\r\n", queued);
                }

                var expected = useTransaction ? "*1\r\n" + expectedResponse : expectedResponse;
                var response = lightClientRequest.SendCommands(useTransaction ? "EXEC" : command, "PING", numTokensCmd1: expected.Length, numTokensCmd2: 7);
                TestUtils.AssertEqualUpToExpectedLength(expected + "+PONG\r\n", response);
                ClassicAssert.AreEqual(Convert.FromHexString(expectedHex), (byte[])db.StringGet(key));
            }
        }

        [Test]
        [Category("BITFIELD")]
        public void BitFieldOverflowResetsToWrapBetweenCommands()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = nameof(BitFieldOverflowResetsToWrapBetweenCommands);

            for (var i = 1; i <= 4; i++)
            {
                var result = (RedisResult[])db.Execute("BITFIELD", key, "INCRBY", "u2", 100, 1, "OVERFLOW", "SAT", "INCRBY", "u2", 102, 1);
                ClassicAssert.AreEqual(i % 4, (long)result[0]);
                ClassicAssert.AreEqual(Math.Min(i, 3), (long)result[1]);
            }

            var expectedBytes = new byte[13];
            expectedBytes[12] = 3;
            ClassicAssert.AreEqual(expectedBytes, (byte[])db.StringGet(key));
        }

        [Test]
        [Category("BITFIELD")]
        public async Task BitFieldMaxOffsetGetAsync()
        {
            const string Key = nameof(BitFieldMaxOffsetGetAsync);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();

            ClassicAssert.IsFalse(await db.StringSetBitAsync(Key, 4294967288, true).ConfigureAwait(false));

            var missingKey = (RedisResult[])(await db.ExecuteAsync("BITFIELD", Key + "missing", "GET", "u1", 4294967295).ConfigureAwait(false));
            ClassicAssert.AreEqual(0, (long)missingKey[0]);

            var boundary = (RedisResult[])(await db.ExecuteAsync("BITFIELD", Key, "GET", "u1", 4294967295).ConfigureAwait(false));
            ClassicAssert.AreEqual(0, (long)boundary[0]);

            var readback = (RedisResult[])(await db.ExecuteAsync("BITFIELD", Key, "GET", "u1", 4294967288).ConfigureAwait(false));
            ClassicAssert.AreEqual(1, (long)readback[0]);

            await db.KeyDeleteAsync(Key).ConfigureAwait(false);
        }

        private static long GetValueFromBitmap(ref byte[] bitmap, long offset, int bitCount, bool signed)
        {
            long startBit = offset;
            long endBit = offset + bitCount;

            long indexBit = 0;
            long value = 0;
            int bI = 63;
            byte[] si = [1, 2, 4, 8, 16, 32, 64, 128];
            while (indexBit < (bitmap.Length << 3))
            {
                for (int i = 7; i >= 0; i--)
                {
                    if (indexBit >= startBit && indexBit < endBit)
                    {
                        long indexByte = indexBit >> 3;
                        byte bVal = bitmap[indexByte];
                        byte bit = (byte)((bVal & si[i]) > 0 ? 1 : 0);
                        long or = (long)((long)bit << bI);
                        value = value | or;
                        bI--;
                    }
                    indexBit++;
                }
            }

            int shf = 64 - bitCount;
            if (signed)
            {
                return value >> shf;
            }
            else
            {
                return (long)(((ulong)value) >> shf);
            }
        }

        private static ulong getUnsigned(ref byte[] p, ulong offset, ulong bits)
        {
            ulong byteIndex = 0;
            ulong bit = 0;
            ulong byteval = 0;
            ulong bitval = 0;
            ulong j = 0;
            ulong value = 0;

            for (j = 0; j < bits; j++)
            {
                byteIndex = offset >> 3;
                bit = 7 - (offset & 0x7);
                byteval = byteIndex < (ulong)p.Length ? (p[byteIndex]) : (ulong)0;
                bitval = (byteval >> ((byte)bit)) & 1;
                value = (value << 1) | bitval;
                offset++;
            }
            return value;
        }

        private static long getSigned(ref byte[] bitmap, ulong offset, ulong bits)
        {
            ulong value = getUnsigned(ref bitmap, offset, bits);

            if (bits < 64 && (value & (1UL << (int)(bits - 1))) != 0)
            {
                value |= ulong.MaxValue << (byte)bits;
            }

            return (long)value;
        }

        private static long GetFromBitmapRedis(ref byte[] bitmap, ulong offset, ulong bits, bool signed)
        {
            return signed ? getSigned(ref bitmap, offset, bits) : (long)getUnsigned(ref bitmap, offset, bits);
        }

        [Test, Order(21)]
        [Category("BITFIELD")]
        public void BitmapBitfieldGetTest([Values(RespCommand.BITFIELD, RespCommand.BITFIELD_RO)] RespCommand testCmd)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            string key = "BitmapBitFieldGetTest";

            byte[] bitmapData = null;
            long expectedValue;
            long returnedValue;
            long redisValue;
            rng = new Random(Guid.NewGuid().GetHashCode());

            bitmapData = new byte[16];
            rng.NextBytes(bitmapData);
            db.StringSet(key, bitmapData);
            for (int i = 0; i < (bitmapData.Length << 3) + 64; i++)//offset in bits
            {
                for (int j = 1; j <= 64; j++)//bitcount
                {
                    //signed
                    expectedValue = GetValueFromBitmap(ref bitmapData, i, j, true);
                    redisValue = GetFromBitmapRedis(ref bitmapData, (ulong)i, (ulong)j, true);
                    returnedValue = (long)(db.Execute($"{testCmd}", (RedisKey)key, "get", $"i{j}", $"{i}"));
                    ClassicAssert.AreEqual(expectedValue, redisValue);
                    ClassicAssert.AreEqual(expectedValue, returnedValue);

                    //unsigned
                    if (j < 64)
                    {
                        expectedValue = GetValueFromBitmap(ref bitmapData, i, j, false);
                        redisValue = GetFromBitmapRedis(ref bitmapData, (ulong)i, (ulong)j, false);
                        returnedValue = ((long)db.Execute($"{testCmd}", (RedisKey)key, "GET", $"u{j}", $"{i}"));
                        ClassicAssert.AreEqual(expectedValue, redisValue);
                        ClassicAssert.AreEqual(expectedValue, returnedValue);
                    }
                }
            }
        }

        private unsafe (int, int) SingleBitfieldReceive(byte* buf, int bytesRead, int opType)
        {
            int count = 0;
            for (int i = 0; i < bytesRead; i++)
            {
                if (buf[i] == '*')
                    count++;
            }
            return (bytesRead, count);
        }

        [Test, Order(22)]
        [Category("BITFIELD")]
        public unsafe void BitmapBitfieldGetTest_PCT([Values(RespCommand.BITFIELD, RespCommand.BITFIELD_RO)] RespCommand testCmd, [Values(100)] int bytesPerSend)
        {
            var lighClientOnResponseDelegate = new LightClient.OnResponseDelegateUnsafe(SingleBitfieldReceive);
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            using var lightClientRequest = TestUtils.CreateRequest(lighClientOnResponseDelegate);
            var db = redis.GetDatabase(0);
            string key = "BitmapBitFieldGetTest";

            byte[] bitmapData = null;
            long expectedValue;
            long returnedValue;
            long redisValue;
            //r = new Random(Guid.NewGuid().GetHashCode());

            bitmapData = new byte[16];
            rng.NextBytes(bitmapData);
            db.StringSet(key, bitmapData);
            for (int i = 0; i < (bitmapData.Length << 3) + 64; i++)//offset in bits
            {
                for (int j = 1; j <= 64; j++)//bitcount
                {
                    //signed
                    expectedValue = GetValueFromBitmap(ref bitmapData, i, j, true);
                    redisValue = GetFromBitmapRedis(ref bitmapData, (ulong)i, (ulong)j, true);
                    byte[] response = lightClientRequest.SendCommandChunks($"{testCmd} {key} GET i{j} {i}", bytesPerSend);
                    returnedValue = ResponseToLong(response, 5);

                    ClassicAssert.AreEqual(expectedValue, redisValue);
                    ClassicAssert.AreEqual(expectedValue, returnedValue);

                    //unsigned
                    if (j < 64)
                    {
                        expectedValue = GetValueFromBitmap(ref bitmapData, i, j, false);
                        redisValue = GetFromBitmapRedis(ref bitmapData, (ulong)i, (ulong)j, false);
                        response = lightClientRequest.SendCommandChunks($"{testCmd} {key} GET u{j} {i}", bytesPerSend);
                        returnedValue = ResponseToLong(response, 5);

                        ClassicAssert.AreEqual(expectedValue, redisValue);
                        ClassicAssert.AreEqual(expectedValue, returnedValue);
                    }
                }
            }
        }

        [Test, Order(23)]
        [Category("BITFIELD")]
        public void BitmapBitfieldGetTest_LTM([Values(RespCommand.BITFIELD, RespCommand.BITFIELD_RO)] RespCommand testCmd)
        {
            int bitmapBytes = 512;
            server.Dispose();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir,
                lowMemory: true,
                memorySize: (MinKvLogPageSize << 3).ToString(),  // Must be at least LogSizeTracker.MinTargetPageCount pages due to memory size tracking
                pageSize: MinKvLogPageSize.ToString());
            //LogMemorySize: "16g",
            //PageSize: "32m");
            server.Start();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int keyCount = 16;
            byte[][] bitmapData = new byte[keyCount][];
            long expectedValue;
            long returnedValue;

            //0. Initialize bitmapData            
            for (int i = 0; i < keyCount; i++)
            {
                bitmapData[i] = new byte[bitmapBytes];
                rng.NextBytes(bitmapData[i]);

                int key = i;
                string sKey = i.ToString();
                db.StringSet(sKey, bitmapData[i]);
            }

            int iter = 1 << 12;
            for (int i = 0; i < iter; i++)
            {
                int key = rng.Next(0, keyCount);
                byte[] currBitmap = bitmapData[key];
                string sKey = key.ToString();
                int offset = rng.Next(0, (bitmapData.Length << 3));
                int bitCount = rng.Next(1, 65);

                //signed
                expectedValue = GetValueFromBitmap(ref currBitmap, offset, bitCount, true);
                returnedValue = (long)(db.Execute(testCmd.ToString(), (RedisKey)sKey, "get", $"i{bitCount}", $"{offset}"));
                ClassicAssert.AreEqual(expectedValue, returnedValue);

                //unsigned
                if (bitCount < 64)
                {
                    expectedValue = GetValueFromBitmap(ref currBitmap, offset, bitCount, false);
                    returnedValue = ((long)db.Execute(testCmd.ToString(), (RedisKey)sKey, "GET", $"u{bitCount}", $"{offset}"));
                    ClassicAssert.AreEqual(expectedValue, returnedValue);
                }
            }
        }

        private long RandomIntBitRange(int bitCount, bool signed)
        {
            if (signed)
            {
                long maxVal = bitCount == 64 ? long.MaxValue : (1L << (bitCount - 1)) - 1;
                long minVal = -maxVal - 1;

                long value = LongRandom();

                value = (rng.Next() & 0x1) == 0x1 ? -value : value;
                value = value >> (64 - bitCount);

                ClassicAssert.IsTrue(value >= minVal);
                ClassicAssert.IsTrue(value <= maxVal);
                return value;
            }
            else
            {
                ulong minVal = 0;
                ulong maxVal = (1UL << bitCount);

                ulong value = ULongRandom();
                value = value >> (64 - bitCount);

                ClassicAssert.IsTrue(value >= minVal);
                ClassicAssert.IsTrue(value <= maxVal);
                return (long)value;
            }
        }

        private static void setUnsignedBitfield(ref byte[] bitmap, ulong offset, ulong bitCount, ulong value)
        {
            ulong byteIndex, bit, byteVal, bitVal, j;

            for (j = 0; j < bitCount; j++)
            {
                bitVal = (value & (1UL << (int)(bitCount - 1 - j))) == 0 ? 0UL : 1UL;
                byteIndex = offset >> 3;
                bit = 7 - (offset & 0x7);
                byteVal = bitmap[byteIndex];
                byteVal &= ~(1UL << (int)bit);
                byteVal |= bitVal << (int)bit;
                bitmap[byteIndex] = (byte)(byteVal & 0xff);
                offset++;
            }
        }

        private static void setSignedBitfield(ref byte[] bitmap, ulong offset, ulong bitCount, long value)
        {
            ulong uv = (ulong)value; /* Casting will add UINT64_MAX + 1 if v is negative. */
            setUnsignedBitfield(ref bitmap, offset, bitCount, uv);
        }

        [Test, Order(24)]
        [Category("BITFIELD")]
        [TestCase(100)]
        public unsafe void BitmapBitfieldSetTest_PCT(int bytesPerSend)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            using var lightClientRequest = TestUtils.CreateRequest(SingleBitfieldReceive);
            var db = redis.GetDatabase(0);
            string key = "BitmapBitFieldSetTest";
            int tests = 1024;

            byte[] bitmapData = null;
            byte[] expectedBitmap = null;
            byte[] response;
            //r = new Random(Guid.NewGuid().GetHashCode());        

            bitmapData = new byte[16];
            rng.NextBytes(bitmapData);
            db.StringSet(key, bitmapData);

            long oldVal, expectedOldVal;
            long returnVal, expectedReturnVal;

            //1. Test signed set bitfield
            for (int i = 0; i < tests; i++)
            {
                int bitCount = rng.Next(1, 64);
                long offset = rng.Next(0, (bitmapData.Length << 3) - bitCount - 1);
                //expectedReturnVal = RandomIntBitRange(bitCount);
                expectedReturnVal = RandomIntBitRange(bitCount, true);

                //expectedOldVal = (long)(db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), $"{offset}"));
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " GET i" + bitCount.ToString() + " " + $"{offset}", bytesPerSend);
                expectedOldVal = ResponseToLong(response, 5);

                setSignedBitfield(ref bitmapData, (ulong)offset, (ulong)bitCount, expectedReturnVal);
                //oldVal = (long)(db.Execute("BITFIELD", (RedisKey)key, "set", "i" + bitCount.ToString(), $"{offset}", expectedReturnVal));
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " SET i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{expectedReturnVal}", bytesPerSend);
                oldVal = ResponseToLong(response, 5);
                ClassicAssert.AreEqual(expectedOldVal, oldVal);

                //returnVal = (long)(db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), $"{offset}"));
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " GET i" + bitCount.ToString() + " " + $"{offset}", bytesPerSend);
                returnVal = ResponseToLong(response, 5);
                ClassicAssert.AreEqual(expectedReturnVal, returnVal);

                expectedBitmap = db.StringGet(key);
                ClassicAssert.AreEqual(expectedBitmap, bitmapData);
            }
        }

        [Test, Order(25)]
        [Category("BITFIELD")]
        public void BitmapBitfieldSetTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            string key = "BitmapBitFieldSetTest";
            int tests = 1024;

            byte[] bitmapData = null;
            byte[] expectedBitmap = null;
            //r = new Random(Guid.NewGuid().GetHashCode());        

            bitmapData = new byte[16];
            rng.NextBytes(bitmapData);
            db.StringSet(key, bitmapData);

            long oldVal, expectedOldVal;
            long returnVal, expectedReturnVal;

            //1. Test signed set bitfield
            for (int i = 0; i < tests; i++)
            {
                int bitCount = rng.Next(1, 64);
                long offset = rng.Next(0, (bitmapData.Length << 3) - bitCount - 1);
                //expectedReturnVal = RandomIntBitRange(bitCount);
                expectedReturnVal = RandomIntBitRange(bitCount, true);

                expectedOldVal = (long)(db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), $"{offset}"));
                setSignedBitfield(ref bitmapData, (ulong)offset, (ulong)bitCount, expectedReturnVal);
                oldVal = (long)(db.Execute("BITFIELD", (RedisKey)key, "set", "i" + bitCount.ToString(), $"{offset}", expectedReturnVal));
                ClassicAssert.AreEqual(expectedOldVal, oldVal);

                returnVal = (long)(db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), $"{offset}"));
                ClassicAssert.AreEqual(expectedReturnVal, returnVal);

                expectedBitmap = db.StringGet(key);
                ClassicAssert.AreEqual(expectedBitmap, bitmapData);
            }
        }

        [TestCase("i8", 200L)]
        [TestCase("i8", -200L)]
        [TestCase("i8", 127L)]
        [TestCase("u8", 300L)]
        [TestCase("u8", -1L)]
        [TestCase("i1", 1L)]
        [TestCase("u63", long.MinValue)]
        [TestCase("i64", long.MinValue)]
        [TestCase("i64", long.MaxValue)]
        [Category("BITFIELD")]
        public void BitmapBitfieldSetOverflowTest(string encoding, long newValue)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = nameof(BitmapBitfieldSetOverflowTest);
            const int Offset = 4;
            var initialValue = Convert.FromHexString("4142434445464748494A4B4C4D4E4F50");
            var signed = encoding[0] == 'i';
            var bitCount = int.Parse(encoding.AsSpan(1));
            var minValue = signed ? -((Int128)1 << (bitCount - 1)) : 0;
            var maxValue = signed ? -minValue - 1 : ((Int128)1 << bitCount) - 1;
            var outOfRange = newValue < minValue || newValue > maxValue;
            db.StringSet(key, initialValue);
            var oldValue = (long)db.Execute("BITFIELD", key, "GET", encoding, Offset);

            foreach (var overflowMode in new[] { "WRAP", "SAT", "FAIL" })
            {
                db.StringSet(key, initialValue);
                var result = (RedisResult[])db.Execute("BITFIELD", key, "OVERFLOW", overflowMode, "SET", encoding, Offset, newValue);
                var rejected = overflowMode == "FAIL" && outOfRange;
                var expectedBytes = (byte[])initialValue.Clone();
                if (!rejected)
                {
                    var storedValue = overflowMode == "SAT" ? (long)Int128.Clamp(newValue, minValue, maxValue) : newValue;
                    setSignedBitfield(ref expectedBytes, Offset, (ulong)bitCount, storedValue);
                }

                ClassicAssert.AreEqual(rejected, result[0].IsNull, overflowMode);
                if (!rejected)
                    ClassicAssert.AreEqual(oldValue, (long)result[0], overflowMode);
                ClassicAssert.AreEqual(expectedBytes, (byte[])db.StringGet(key), overflowMode);
            }
        }

        [Test, Order(26)]
        [Category("BITFIELD")]
        public void BitmapBitfieldSetTest_LTM()
        {
            int bitmapBytes = 512;
            server.Dispose();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir,
                lowMemory: true,
                pageCount: 2,   // Specify pageCount instead of memorySize to avoid LogSizeTracker.MinTargetPageCount requirement
                pageSize: MinKvLogPageSize.ToString());
            //LogMemorySize: "16g",
            //PageSize: "32m");
            server.Start();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int keyCount = 16;
            byte[][] bitmapData = new byte[keyCount][];

            //0. Initialize bitmapData            
            for (int i = 0; i < keyCount; i++)
            {
                bitmapData[i] = new byte[bitmapBytes];
                rng.NextBytes(bitmapData[i]);

                int key = i;
                string sKey = i.ToString();
                db.StringSet(sKey, bitmapData[i]);
            }

            long expectedOldValue;
            long returnedOldValue;
            long setNewValue;
            long returnedValue;

            int iter = 1 << 12;
            for (int i = 0; i < iter; i++)
            {
                int key = rng.Next(0, keyCount);
                byte[] currBitmap = bitmapData[key];
                string sKey = key.ToString();
                int offset = rng.Next(0, (bitmapData.Length << 3));
                int bitCount = rng.Next(1, 65);

                setNewValue = RandomIntBitRange(bitCount, true);

                //signed
                expectedOldValue = GetValueFromBitmap(ref currBitmap, offset, bitCount, true);
                returnedOldValue = (long)(db.Execute("BITFIELD", (RedisKey)sKey, "get", "i" + bitCount.ToString(), $"{offset}"));
                ClassicAssert.AreEqual(expectedOldValue, returnedOldValue);

                setSignedBitfield(ref currBitmap, (ulong)offset, (ulong)bitCount, setNewValue);
                returnedOldValue = (long)(db.Execute("BITFIELD", (RedisKey)sKey, "set", "i" + bitCount.ToString(), $"{offset}", setNewValue));
                ClassicAssert.AreEqual(expectedOldValue, returnedOldValue);

                returnedValue = (long)(db.Execute("BITFIELD", (RedisKey)sKey, "GET", "i" + bitCount.ToString(), $"{offset}"));
                ClassicAssert.AreEqual(setNewValue, returnedValue);
            }
        }

        private static (long, bool) CheckSignedBitfieldOverflowRedis(long value, long incrBy, byte bitCount, byte overflowType)
        {
            long maxVal = bitCount == 64 ? long.MaxValue : (1L << (bitCount - 1)) - 1;
            long minVal = -maxVal - 1;

            long maxAdd = maxVal - value;
            long maxSub = minVal - value;

            switch (overflowType)
            {
                case 0://wrap
                    if ((bitCount < 64 && incrBy > maxAdd) || (bitCount == 64 && value >= 0 && incrBy > 0 && (value + incrBy) < 0) ||
                        ((bitCount < 64 && incrBy < maxSub) || (value < 0 && incrBy < 0 && incrBy < maxSub)))
                    {
                        ulong signb = 1UL << (bitCount - 1);
                        ulong opA = (ulong)value;
                        ulong opB = (ulong)incrBy;
                        ulong res = opA + opB;

                        if (bitCount < 64)
                        {
                            ulong mask = (1UL << bitCount) - 1;
                            res = (res & signb) > 0 ? (res | ~mask) : (res & mask);
                        }
                        return ((long)res, true);
                    }
                    return ((value + incrBy), false);
                case 1://sat                                   
                    if ((bitCount < 64 && incrBy > maxAdd) || (bitCount == 64 && value >= 0 && incrBy > 0 && (value + incrBy) < 0))
                        return (maxVal, true);
                    if ((bitCount < 64 && incrBy < maxSub) || (value < 0 && incrBy < 0 && incrBy < maxSub))
                        return (minVal, true);
                    return ((value + incrBy), false);
                case 2://fail // detect overflow/underflow do not do anything else
                    if ((bitCount < 64 && incrBy > maxAdd) || (bitCount == 64 && value >= 0 && incrBy > 0 && (value + incrBy) < 0) ||
                        ((bitCount < 64 && incrBy < maxSub) || (value < 0 && incrBy < 0 && incrBy < maxSub)))
                        return (0, true);
                    return ((value + incrBy), false);
            }
            return (0, true);
        }

        private static (long, bool) CheckSignedBitfieldOverflow(long value, long incrBy, byte bitCount, byte overflowType)
        {
            long signbit = 1L << (bitCount - 1);
            long mask = bitCount == 64 ? -1 : (signbit - 1);
            long maxVal = bitCount == 64 ? long.MaxValue : (signbit - 1);
            long minVal = -maxVal - 1;

            long result = (value + incrBy);
            // Sign-guarded bound subtractions stay within Int64 even for extreme increments.
            bool underflow = incrBy < 0 && value < minVal - incrBy;
            bool overflow = incrBy > 0 && value > maxVal - incrBy;

            switch (overflowType)
            {
                case 0://wrap
                    if (underflow || overflow)
                    {
                        ulong res = (ulong)result;
                        if (bitCount < 64)
                        {
                            ulong msb = (ulong)signbit;
                            ulong smask = (ulong)mask;
                            res = (res & msb) > 0 ? (res | ~smask) : (res & smask);
                        }
                        return ((long)res, true);
                    }
                    return (result, false);
                case 1://sat                                       
                    if (overflow) //overflow
                    {
                        return (maxVal, true);
                    }
                    else if (underflow) //underflow
                    {
                        return (minVal, true);
                    }
                    return (result, false);
                case 2://fail
                    if (underflow || overflow)
                        return (0, true);
                    return (result, false);
            }
            return (0, true);
        }

        [TestCase(8, 65L, -200L)]
        [TestCase(8, -5L, 200L)]
        [TestCase(8, -100L, -200L)]
        [TestCase(8, 0L, long.MinValue)]
        [TestCase(8, 0L, long.MaxValue)]
        [TestCase(1, 0L, -2L)]
        [TestCase(1, -1L, 2L)]
        [TestCase(63, 1L, long.MinValue)]
        [TestCase(63, -1L, long.MaxValue)]
        [TestCase(64, 1L, long.MaxValue)]
        [TestCase(64, -1L, long.MinValue)]
        [TestCase(64, long.MinValue, long.MaxValue)]
        [TestCase(64, long.MaxValue, long.MinValue)]
        [Category("BITFIELD")]
        public void BitmapBitfieldSignedIncrementRangeTest(int bitCount, long initialValue, long increment)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = nameof(BitmapBitfieldSignedIncrementRangeTest);
            var encoding = $"i{bitCount}";
            var sum = (Int128)initialValue + increment;
            var minValue = -((Int128)1 << (bitCount - 1));
            var maxValue = -minValue - 1;
            var outOfRange = sum < minValue || sum > maxValue;

            foreach (var overflowMode in new[] { "WRAP", "SAT", "FAIL" })
            {
                db.Execute("BITFIELD", key, "SET", encoding, 0, initialValue);
                var result = (RedisResult[])db.Execute("BITFIELD", key, "OVERFLOW", overflowMode, "INCRBY", encoding, 0, increment);
                var rejected = overflowMode == "FAIL" && outOfRange;
                var expectedValue = rejected ? initialValue
                    : overflowMode == "SAT" ? (long)Int128.Clamp(sum, minValue, maxValue)
                    : unchecked((long)sum << (64 - bitCount)) >> (64 - bitCount);

                ClassicAssert.AreEqual(rejected, result[0].IsNull, overflowMode);
                if (!rejected)
                    ClassicAssert.AreEqual(expectedValue, (long)result[0], overflowMode);
                ClassicAssert.AreEqual(expectedValue, (long)db.Execute("BITFIELD", key, "GET", encoding, 0), overflowMode);
            }
        }

        [Test, Order(27)]
        [Category("BITFIELD")]
        [TestCase(10)]
        [TestCase(50)]
        [TestCase(90)]
        [TestCase(100)]
        public unsafe void BitmapBitfieldSignedIncrTest_PCT(int bytesPerSend)
        {
            using var lightClientRequest = TestUtils.CreateRequest(SingleBitfieldReceive);
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            string key = "x";
            int tests = 1 << 10;

            byte[] response;
            byte[] bitmapData = new byte[16];
            for (int i = 0; i < 16; i++) bitmapData[i] = 0;

            int bitCount = 0;
            long offset = 0;
            long incrementValue = 0;
            long result;
            long expectedResult;
            db.KeyDelete(key);
            db.StringSet(key, bitmapData);

            int testCheckOverflow = 1 << 15;
            for (int i = 0; i < testCheckOverflow; i++)
            {
                bitCount = rng.Next(1, 64);

                long value = RandomIntBitRange(bitCount, true);
                long incrBy = RandomIntBitRange(bitCount, true);

                //wrap
                long resV1, resV2;
                bool overflowV1, overflowV2;
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);

                //sat
                value = RandomIntBitRange(bitCount, true);
                incrBy = RandomIntBitRange(bitCount, true);
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 1);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 1);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
            }

            //signed overflow-underflow tests
            for (int i = 1; i <= 64; i++)
            {
                bitCount = i;
                long maxValue = (1L << bitCount - 1) - 1;
                long minValue = -maxValue - 1;
                long resV1, resV2;
                bool overflowV1, overflowV2;

                //overflow wrap test
                incrementValue = 1;
                //db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", maxValue);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " SET i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{maxValue}", bytesPerSend);
                //result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "wrap", "incrby", "i" + bitCount.ToString(), $"{offset}", incrementValue);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW wrap INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrementValue}", bytesPerSend);
                result = ResponseToLong(response, 5);

                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(maxValue, incrementValue, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(maxValue, incrementValue, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
                ClassicAssert.AreEqual(result, resV2);

                //underflow wrap test
                incrementValue = -1;
                //db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", minValue);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " SET i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{minValue}", bytesPerSend);
                //long get = (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), $"{offset}");
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " GET i" + bitCount.ToString() + " " + $"{offset}", bytesPerSend);
                long get = ResponseToLong(response, 5);
                //result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrementValue);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW wrap INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrementValue}", bytesPerSend);
                result = ResponseToLong(response, 5);

                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(minValue, incrementValue, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(minValue, incrementValue, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
                ClassicAssert.AreEqual(result, resV2);

                //overflow wrap test
                incrementValue = maxValue + 2;
                //db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", maxValue);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " SET i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{maxValue}", bytesPerSend);
                //result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrementValue);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW wrap INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrementValue}", bytesPerSend);
                result = ResponseToLong(response, 5);

                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(maxValue, incrementValue, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(maxValue, incrementValue, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
                ClassicAssert.AreEqual(result, resV2);
            }

            //signed overflow with wrap and sat
            for (int i = 0; i < tests; i++)
            {
                bitCount = rng.Next(1, 64);

                long value = RandomIntBitRange(bitCount, true);
                long incrBy = RandomIntBitRange(bitCount, true);
                bool overflow;
                long resV1;
                bool overflowV1;

                //wrap overflowtype
                //db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", value);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " SET i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{value}", bytesPerSend);
                //expectedResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW wrap INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrBy}", bytesPerSend);
                expectedResult = ResponseToLong(response, 5);
                (result, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 0);
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, result);
                ClassicAssert.AreEqual(result, expectedResult);

                //sat overflowtype
                value = RandomIntBitRange(bitCount, true);
                incrBy = RandomIntBitRange(bitCount, true);
                //db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", value);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " SET i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{value}", bytesPerSend);
                //if ((i & 0x1) == 0x1)
                //    expectedResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "sat", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                //else
                //    expectedResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                if ((i & 0x1) == 0x1)
                    response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW sat INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrBy}", bytesPerSend);
                else
                    response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW SAT INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrBy}", bytesPerSend);
                expectedResult = ResponseToLong(response, 5);
                (result, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 1);
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 1);
                ClassicAssert.AreEqual(resV1, result);
                ClassicAssert.AreEqual(result, expectedResult);

                //fail overflowtype
                value = RandomIntBitRange(bitCount, true);
                incrBy = RandomIntBitRange(bitCount, true);
                //db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", value);
                response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " SET i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{value}", bytesPerSend);
                //RedisResult[] redisResult;
                //if ((i & 0x1) == 0x1)
                //    redisResult = (RedisResult[])db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "fail", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                //else
                //    redisResult = (RedisResult[])db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "FAIL", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                //if (!overflow)
                //    ClassicAssert.AreEqual(result, (long)redisResult[0]);
                //else
                //    ClassicAssert.AreEqual(redisResult[0].IsNull, true);
                if ((i & 0x1) == 0x1)
                    response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW fail INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrBy}", bytesPerSend);
                else
                    response = lightClientRequest.SendCommandChunks("BITFIELD " + key + " OVERFLOW FAIL INCRBY i" + bitCount.ToString() + " " + $"{offset}" + " " + $"{incrBy}", bytesPerSend);
                //expectedResult = ResponseToLong(response, 5);
                (result, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 2);

                //Debug.WriteLine(System.Text.Encoding.ASCII.GetString(response, 4, 3));
                if (!overflow)
                    ClassicAssert.AreEqual(result, ResponseToLong(response, 5));
                else
                    ClassicAssert.AreEqual(System.Text.Encoding.ASCII.GetString(response, 4, 3), "$-1");
            }
        }

        [Test, Order(28)]
        [Category("BITFIELD")]
        public void BitmapBitfieldSignedIncrTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            string key = "x";
            int tests = 1 << 10;

            byte[] bitmapData = new byte[16];
            for (int i = 0; i < 16; i++) bitmapData[i] = 0;

            int bitCount = 0;
            long offset = 0;
            long incrementValue = 0;
            long result;
            long expectedResult;
            db.KeyDelete(key);
            db.StringSet(key, bitmapData);

            int testCheckOverflow = 1 << 15;
            for (int i = 0; i < testCheckOverflow; i++)
            {
                bitCount = rng.Next(1, 64);

                long value = RandomIntBitRange(bitCount, true);
                long incrBy = RandomIntBitRange(bitCount, true);

                //wrap
                long resV1, resV2;
                bool overflowV1, overflowV2;
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);

                //sat
                value = RandomIntBitRange(bitCount, true);
                incrBy = RandomIntBitRange(bitCount, true);
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 1);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 1);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
            }

            //signed overflow-underflow tests
            for (int i = 1; i <= 64; i++)
            {
                bitCount = i;
                long maxValue = (1L << bitCount - 1) - 1;
                long minValue = -maxValue - 1;
                long resV1, resV2;
                bool overflowV1, overflowV2;

                //overflow wrap test
                incrementValue = 1;
                db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", maxValue);
                result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "wrap", "incrby", "i" + bitCount.ToString(), $"{offset}", incrementValue);

                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(maxValue, incrementValue, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(maxValue, incrementValue, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
                ClassicAssert.AreEqual(result, resV2);

                //underflow wrap test
                incrementValue = -1;
                db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", minValue);
                long get = (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), $"{offset}");
                result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrementValue);

                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(minValue, incrementValue, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(minValue, incrementValue, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
                ClassicAssert.AreEqual(result, resV2);

                //overflow wrap test
                incrementValue = maxValue + 2;
                db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", maxValue);
                result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrementValue);

                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(maxValue, incrementValue, (byte)bitCount, 0);
                (resV2, overflowV2) = CheckSignedBitfieldOverflow(maxValue, incrementValue, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, resV2);
                ClassicAssert.AreEqual(overflowV1, overflowV2);
                ClassicAssert.AreEqual(result, resV2);
            }

            //signed overflow with wrap and sat
            for (int i = 0; i < tests; i++)
            {
                bitCount = rng.Next(1, 64);

                long value = RandomIntBitRange(bitCount, true);
                long incrBy = RandomIntBitRange(bitCount, true);
                bool overflow;
                long resV1;
                bool overflowV1;

                //wrap overflowtype
                db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", value);
                expectedResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                (result, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 0);
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 0);
                ClassicAssert.AreEqual(resV1, result);
                ClassicAssert.AreEqual(result, expectedResult);

                //sat overflowtype
                value = RandomIntBitRange(bitCount, true);
                incrBy = RandomIntBitRange(bitCount, true);
                db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", value);
                if ((i & 0x1) == 0x1)
                    expectedResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "sat", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                else
                    expectedResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                (result, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 1);
                (resV1, overflowV1) = CheckSignedBitfieldOverflowRedis(value, incrBy, (byte)bitCount, 1);
                ClassicAssert.AreEqual(resV1, result);
                ClassicAssert.AreEqual(result, expectedResult);

                //fail overflowtype
                value = RandomIntBitRange(bitCount, true);
                incrBy = RandomIntBitRange(bitCount, true);
                db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), $"{offset}", value);
                RedisResult[] redisResult;
                if ((i & 0x1) == 0x1)
                    redisResult = (RedisResult[])db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "fail", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);
                else
                    redisResult = (RedisResult[])db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "FAIL", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrBy);

                (result, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 2);

                if (!overflow)
                    ClassicAssert.AreEqual(result, (long)redisResult[0]);
                else
                    ClassicAssert.AreEqual(redisResult[0].IsNull, true);
            }
        }

        [Test, Order(29)]
        [Category("BITFIELD")]
        public void BitmapBitfieldIncrTest_LTM()
        {
            int bitmapBytes = 512;
            server.Dispose();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir,
                lowMemory: true,
                pageCount: 2,   // Specify pageCount instead of memorySize to avoid LogSizeTracker.MinTargetPageCount requirement
                pageSize: MinKvLogPageSize.ToString());
            //LogMemorySize: "16g",
            //PageSize: "32m");
            server.Start();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int keyCount = 16;
            byte[][] bitmapData = new byte[keyCount][];

            //0. Initialize bitmapData            
            for (int i = 0; i < keyCount; i++)
            {
                bitmapData[i] = new byte[bitmapBytes];
                rng.NextBytes(bitmapData[i]);

                int key = i;
                string sKey = i.ToString();
                db.StringSet(sKey, bitmapData[i]);
            }

            long setNewValue;
            long incrByValue;
            long expectedValue;
            long returnedValue;
            bool overflow;

            int iter = 1 << 12;
            for (int i = 0; i < iter; i++)
            {
                int key = rng.Next(0, keyCount);
                byte[] currBitmap = bitmapData[key];
                string sKey = key.ToString();
                int offset = rng.Next(0, (bitmapData.Length << 3));
                int bitCount = rng.Next(1, 65);

                setNewValue = RandomIntBitRange(bitCount, true);
                incrByValue = RandomIntBitRange(bitCount, true);

                db.Execute("BITFIELD", (RedisKey)sKey, "SET", "i" + bitCount.ToString(), $"{offset}", setNewValue);
                returnedValue = (long)db.Execute("BITFIELD", (RedisKey)sKey, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), $"{offset}", incrByValue);
                (expectedValue, overflow) = CheckSignedBitfieldOverflow(setNewValue, incrByValue, (byte)bitCount, 0);
                ClassicAssert.AreEqual(expectedValue, returnedValue);
            }
        }

        private static (ulong, bool) CheckUnsignedBitfieldOverflow(ulong value, long incrBy, byte bitCount, byte overflowType)
        {
            ulong maxVal = bitCount == 64 ? ulong.MaxValue : (1UL << bitCount) - 1;
            ulong maxAdd = maxVal - value;

            bool neg = incrBy < 0 ? true : false;
            //get absolute value of given increment
            ulong absIncrBy = incrBy < 0 ? (ulong)(~incrBy) + 1UL : (ulong)incrBy;
            // Positive increments overflow when they exceed the remaining range.
            bool overflow = !neg && absIncrBy > maxAdd;
            //underflow if absolute increment bigger than increment and increment is negative
            bool underflow = (absIncrBy > value) && neg;

            ulong result;
            ulong mask = maxVal;
            result = neg ? value - absIncrBy : value + absIncrBy;
            result &= mask;
            switch (overflowType)
            {
                case 0://wrap                    
                    if (overflow || underflow)
                        return (result, true);
                    return (result, false);
                case 1://sat
                    if (overflow) return (maxVal, true);
                    else if (underflow) return (0, true);
                    return (result, false);
                case 2://fail 
                    if (overflow || underflow)
                        return (0, true);
                    return (result, false);
            }
            return (0, true);
        }

        [TestCase("u8", 250L, -10L, "SAT", 240L)]
        [TestCase("u8", 250L, -10L, "FAIL", 240L)]
        [TestCase("u8", 250L, -250L, "SAT", 0L)]
        [TestCase("u8", 250L, -250L, "FAIL", 0L)]
        [TestCase("u8", 250L, -251L, "SAT", 0L)]
        [TestCase("u8", 250L, -251L, "FAIL", null)]
        [TestCase("u8", 250L, long.MinValue, "SAT", 0L)]
        [TestCase("u8", 250L, long.MinValue, "FAIL", null)]
        [TestCase("u63", long.MaxValue, -long.MaxValue, "SAT", 0L)]
        [TestCase("u63", long.MaxValue, -long.MaxValue, "FAIL", 0L)]
        [Category("BITFIELD")]
        public void BitmapBitfieldUnsignedDecrementTest(string encoding, long initialValue, long increment, string overflowMode, long? expectedResult)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = nameof(BitmapBitfieldUnsignedDecrementTest);
            db.Execute("BITFIELD", key, "SET", encoding, 0, initialValue);

            var result = (RedisResult[])db.Execute("BITFIELD", key, "OVERFLOW", overflowMode, "INCRBY", encoding, 0, increment);
            ClassicAssert.AreEqual(!expectedResult.HasValue, result[0].IsNull);
            if (expectedResult.HasValue)
                ClassicAssert.AreEqual(expectedResult.Value, (long)result[0]);
            ClassicAssert.AreEqual(expectedResult ?? initialValue, (long)db.Execute("BITFIELD", key, "GET", encoding, 0));
        }

        [Test, Order(30)]
        [Category("BITFIELD")]
        public void BitmapBitfieldUnsignedIncrTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            string key = "x";
            int tests = 1 << 10;

            byte[] bitmapData = new byte[16];
            for (int i = 0; i < 16; i++) bitmapData[i] = 0;

            int bitCount = 0;
            long offset = 0;
            long result;
            ulong expectedResult;
            db.KeyDelete(key);
            db.StringSet(key, bitmapData);

            for (int i = 0; i < tests; i++)
            {
                bitCount = rng.Next(1, 63);

                long value = RandomIntBitRange(bitCount, false);
                long incrBy = RandomIntBitRange(bitCount, true);
                bool overflow;

                //wrap overflowtype
                db.Execute("BITFIELD", (RedisKey)key, "SET", "u" + bitCount.ToString(), $"{offset}", value);
                result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "u" + bitCount.ToString(), $"{offset}", incrBy);

                (expectedResult, overflow) = CheckUnsignedBitfieldOverflow((ulong)value, incrBy, (byte)bitCount, 0);
                ClassicAssert.AreEqual(result, expectedResult);

                //sat overflowtype
                db.Execute("BITFIELD", (RedisKey)key, "SET", "u" + bitCount.ToString(), $"{offset}", value);
                result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "u" + bitCount.ToString(), $"{offset}", incrBy);

                (expectedResult, overflow) = CheckUnsignedBitfieldOverflow((ulong)value, incrBy, (byte)bitCount, 1);
                ClassicAssert.AreEqual(result, expectedResult);

                //fail overflowtype
                db.Execute("BITFIELD", (RedisKey)key, "SET", "u" + bitCount.ToString(), $"{offset}", value);
                RedisResult[] redisResult = (RedisResult[])db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "FAIL", "INCRBY", "u" + bitCount.ToString(), $"{offset}", incrBy);

                (expectedResult, overflow) = CheckUnsignedBitfieldOverflow((ulong)value, incrBy, (byte)bitCount, 2);
                if (!overflow)
                    ClassicAssert.AreEqual((long)redisResult[0], expectedResult);
                else
                    ClassicAssert.AreEqual(redisResult[0].IsNull, true);
            }
        }

        [Test, Order(31)]
        [Category("BITFIELD")]
        public void BitmapBitfieldGrowingTest([Values] RevivificationMode revivificationModeUsedBySetupOnly)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            string key = "x";
            int tests = 1 << 5;

            int bitCount = 0;
            long offset = 0;
            long result;
            long expectedResult;
            bool overflow;

            //set signed growing
            for (int j = 1; j <= 64; j++)
            {
                db.KeyDelete(key);
                List<long> values = [];
                bitCount = j;
                for (int i = 0; i < tests; i++)
                {
                    offset = i;
                    long value = RandomIntBitRange(bitCount, true);
                    values.Add(value);
                    db.Execute("BITFIELD", (RedisKey)key, "SET", "i" + bitCount.ToString(), "#" + offset.ToString(), value);
                }

                for (int i = 0; i < tests; i++)
                {
                    offset = i;
                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), "#" + offset.ToString());
                    expectedResult = values[i];
                    ClassicAssert.AreEqual(result, expectedResult);
                }
            }

            //incrby signed growing
            for (int j = 1; j <= 64; j++)
            {
                bitCount = j;

                //wrap incrby
                db.KeyDelete(key);
                for (int i = 0; i < tests; i++)
                {
                    offset = i;
                    long value = RandomIntBitRange(bitCount, true);
                    long incrBy = RandomIntBitRange(bitCount, true);

                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), value);
                    ClassicAssert.AreEqual(value, result);

                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "WRAP", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), incrBy);
                    (expectedResult, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 0);
                    ClassicAssert.AreEqual(expectedResult, result);
                }

                //sat incrby
                db.KeyDelete(key);
                for (int i = 0; i < tests; i++)
                {
                    offset = i;
                    long value = RandomIntBitRange(bitCount, true);
                    long incrBy = RandomIntBitRange(bitCount, true);

                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), value);
                    ClassicAssert.AreEqual(result, value);

                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), incrBy);
                    (expectedResult, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 1);
                    ClassicAssert.AreEqual(result, expectedResult);
                }

                db.KeyDelete(key);
                for (int i = 0; i < tests; i++)
                {
                    offset = i;
                    long value = RandomIntBitRange(bitCount, true);
                    long incrBy = RandomIntBitRange(bitCount, true);

                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), value);
                    ClassicAssert.AreEqual(result, value);

                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), incrBy);
                    (expectedResult, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 1);
                    ClassicAssert.AreEqual(result, expectedResult);
                }
            }

            // incrby growing fail test
            for (int j = 1; j <= 64; j++)
            {
                bitCount = j;
                List<long> values = [];

                db.KeyDelete(key);
                for (int i = 0; i < tests; i++)
                {
                    offset = i;
                    long value = RandomIntBitRange(bitCount, true);
                    long incrBy = RandomIntBitRange(bitCount, true);

                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "FAIL", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), value);
                    ClassicAssert.AreEqual(result, value);

                    db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "FAIL", "INCRBY", "i" + bitCount.ToString(), "#" + offset.ToString(), incrBy);
                    (expectedResult, overflow) = CheckSignedBitfieldOverflow(value, incrBy, (byte)bitCount, 2);

                    if (overflow) values.Add(value);
                    else values.Add(expectedResult);
                }

                for (int i = 0; i < tests; i++)
                {
                    offset = i;
                    result = (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i" + bitCount.ToString(), "#" + offset.ToString());
                    expectedResult = values[i];
                    ClassicAssert.AreEqual(result, expectedResult);
                }
            }
        }

        [Test, Order(31)]
        [Category("BITFIELD")]
        public void BitmapGrowKeepsExpirationTest([Values("SETBIT", "BITFIELD")] string cmd, [Values(1, 2 << 20)] int length, [Values] bool roomInRecord)
        {
            // The longer value exceeds the default inline limit of 1 MiB, so it is stored outside the record
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            const string key = "bitmap";
            var newLength = length + 8;
            var expireTime = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds();

            var expectedBitmap = new byte[newLength];
            rng.NextBytes(expectedBitmap.AsSpan(0, length));

            // Overwriting a longer value leaves unused space in the record
            if (roomInRecord)
                ClassicAssert.IsTrue(db.StringSet(key, new byte[length + 64]));
            ClassicAssert.IsTrue(db.StringSet(key, expectedBitmap[..length]));
            ClassicAssert.IsTrue((bool)db.Execute("PEXPIREAT", key, expireTime));

            // Set the last bit of the longer value
            _ = cmd == "SETBIT"
                ? db.Execute(cmd, key, (newLength * 8) - 1, 1)
                : db.Execute(cmd, key, "SET", "u8", $"#{newLength - 1}", 1);
            expectedBitmap[^1] = 1;

            ClassicAssert.AreEqual(expireTime, (long)db.Execute("PEXPIRETIME", key));
            ClassicAssert.AreEqual(expectedBitmap, (byte[])db.StringGet(key));
        }

        [Test, Order(32)]
        [Category("BITMAPPROC")]
        public void BitmapCmdsProcedureTest()
        {
            server.Register.NewTransactionProc("BITMAPPROC", () => new TestProcedureBitmap(), new RespCommandsInfo { Arity = 6 });
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string bitmapA = "user:Activity";
            string bitmapB = "user:KeyOperation";
            string bitmapC = "bitmapB";

            var result = db.Execute("BITMAPPROC", bitmapA, DateTime.Now.Day, 1, bitmapB, bitmapC);
            ClassicAssert.AreEqual("SUCCESS", (string)result);
        }

        [Test, Order(33)]
        [Category("BITCOUNT")]
        public void BitmapBitCountSimpleTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "mykey";
            db.StringSet(key, "foobar");

            long count = db.StringBitCount(key);
            ClassicAssert.AreEqual(26, count);

            count = db.StringBitCount(key, 0, int.MaxValue);
            ClassicAssert.AreEqual(26, count);

            count = db.StringBitCount(key, 0, 0);
            ClassicAssert.AreEqual(4, count);

            count = db.StringBitCount(key, 1, 1);
            ClassicAssert.AreEqual(6, count);

            count = db.StringBitCount(key, 1, 1, StringIndexType.Byte);
            ClassicAssert.AreEqual(6, count);

            count = db.StringBitCount(key, 5, 30, StringIndexType.Bit);
            ClassicAssert.AreEqual(17, count);

            count = db.StringBitCount(key, 16, 22, StringIndexType.Bit);
            ClassicAssert.AreEqual(5, count);

            count = db.StringBitCount(key, -30, -5, StringIndexType.Bit);
            ClassicAssert.AreEqual(14, count);
        }

        [TestCase(8, 31, 10)]
        [TestCase(9, 26, 9)]
        [TestCase(0, 23, 10)]
        [TestCase(-24, -1, 10)]
        [TestCase(8, 100, 10)]
        [TestCase(0, 7, 3)]
        [TestCase(0, 15, 6)]
        [TestCase(0, 31, 13)]
        [Category("BITCOUNT")]
        public void BitmapBitCountInteriorByteTest(int start, int end, long expected)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = nameof(BitmapBitCountInteriorByteTest);
            db.StringSet(key, "abcd");

            ClassicAssert.AreEqual(expected, db.StringBitCount(key, start, end, StringIndexType.Bit));
            using var lightClientRequest = TestUtils.CreateRequest();
            var response = lightClientRequest.SendCommands($"BITCOUNT {key} {start} {end} BIT", "PING");
            TestUtils.AssertEqualUpToExpectedLength($":{expected}\r\n+PONG\r\n", response);
        }

        [TestCase("61626364")]
        [TestCase("FFFFFFFF")]
        [TestCase("00FF00FF")]
        [TestCase("FF00FF00")]
        [TestCase("00000000")]
        [Category("BITCOUNT")]
        public unsafe void BitmapBitCountShortRangesTest(string hex)
        {
            var bitmap = Convert.FromHexString(hex);
            fixed (byte* value = bitmap)
            {
                for (var start = 0; start < bitmap.Length * 8; start++)
                {
                    long expected = 0;
                    for (var end = start; end < bitmap.Length * 8; end++)
                    {
                        expected += (bitmap[end / 8] >> (7 - (end & 7))) & 1;
                        var actual = BitmapManager.BitCountDriver(start, end, 1, value, bitmap.Length);
                        ClassicAssert.AreEqual(expected, actual, $"Bit range [{start}, {end}]");
                    }
                }
            }
        }

        [Test]
        [Category("BITCOUNT")]
        public void BitmapBitCountBitBoundaryUnderflowTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitCountBitBoundaryUnderflowTest";
            // 0x80 = 10000000b: only the most-significant bit (bit index 0) is set.
            _ = db.StringSet(key, new byte[] { 0x80 });

            // Single-bit range ending on a byte boundary (endOffset % 8 == 7).
            // Regression: a byte-mask integer underflow made this return 1 for an unset bit.
            var count = db.StringBitCount(key, 7, 7, StringIndexType.Bit);
            ClassicAssert.AreEqual(0, count);

            // The set bit (index 0) must still be counted correctly.
            count = db.StringBitCount(key, 0, 0, StringIndexType.Bit);
            ClassicAssert.AreEqual(1, count);

            // Full-byte range crossing the boundary must count exactly the one set bit.
            count = db.StringBitCount(key, 0, 7, StringIndexType.Bit);
            ClassicAssert.AreEqual(1, count);

            // Full-key BIT range (0 -1) whose end lands on a byte boundary.
            count = db.StringBitCount(key, 0, -1, StringIndexType.Bit);
            ClassicAssert.AreEqual(1, count);
        }

        [Test]
        [Category("BITCOUNT")]
        public void BitmapBitCountLongBitOffsetParsingTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitCountLongBitOffsetParsingTest";
            _ = db.StringSet(key, new byte[] { 0xff });

            var offset = (long)int.MaxValue + 1024;
            var count = (long)db.Execute("BITCOUNT", key, (-offset).ToString(), "-1", "BIT");

            // Negative offsets before the start of the value clamp to bit index 0.
            ClassicAssert.AreEqual(8, count);
        }

        [Test]
        [Category("BITCOUNT")]
        public void BitmapBitCountNegativeOffsetClampingTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitCountNegativeOffsetClampingTest";
            _ = db.StringSet(key, new byte[] { 0x80, 0x01 });

            ClassicAssert.AreEqual(1, db.StringBitCount(key, -2, -2, StringIndexType.Byte));
            ClassicAssert.AreEqual(2, db.StringBitCount(key, -3, -1, StringIndexType.Byte));
            ClassicAssert.AreEqual(0, db.StringBitCount(key, -1, -2, StringIndexType.Byte));

            ClassicAssert.AreEqual(1, db.StringBitCount(key, -16, -16, StringIndexType.Bit));
            ClassicAssert.AreEqual(2, db.StringBitCount(key, -17, -1, StringIndexType.Bit));
            ClassicAssert.AreEqual(0, db.StringBitCount(key, -1, -2, StringIndexType.Bit));
        }

        [Test]
        [Category("BITCOUNT")]
        public void BitmapBitCountInvalidArityTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("BITCOUNT", "mykey", "0"));
            ClassicAssert.AreEqual("ERR wrong number of arguments for 'BITCOUNT' command", ex.Message);
        }

        [Test, Order(34)]
        [Category("BITPOS")]
        public void BitmapBitPosFixedTests()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            byte[] value = [0x00, 0xff, 0xf0];
            db.StringSet(key, value);

            var pos = db.StringBitPosition(key, true, 0);
            ClassicAssert.AreEqual(8, pos);

            pos = db.StringBitPosition(key, true, 2, -1, StringIndexType.Byte);
            ClassicAssert.AreEqual(16, pos);

            pos = db.StringBitPosition(key, true, 0, 0, StringIndexType.Byte);
            ClassicAssert.AreEqual(-1, pos);

            pos = db.StringBitPosition(key, false, 0, 0, StringIndexType.Byte);
            ClassicAssert.AreEqual(0, pos);

            pos = db.StringBitPosition(key, true, 7, 15, StringIndexType.Bit);
            ClassicAssert.AreEqual(8, pos);

            value = [0xf8, 0x6f, 0xf0];
            _ = db.StringSet(key, value);
            pos = db.StringBitPosition(key, true, 5, 17, StringIndexType.Bit);
            ClassicAssert.AreEqual(9, pos);

            pos = db.StringBitPosition(key, true, 10, 12, StringIndexType.Bit);
            ClassicAssert.AreEqual(10, pos);

            pos = db.StringBitPosition(key, true, 20, 25, StringIndexType.Bit);
            ClassicAssert.AreEqual(-1, pos);

            key = "mykey2";
            _ = db.StringSetBit(key, 63, false);
            pos = db.StringBitPosition(key, false, 1);
            ClassicAssert.AreEqual(8, pos);

            pos = db.StringBitPosition(key, false, 0);
            ClassicAssert.AreEqual(0, pos);

            value = [0xff, 0x7f, 0xf0];
            _ = db.StringSet(key, value);
            pos = db.StringBitPosition(key, false, 7, 15, StringIndexType.Bit);
            ClassicAssert.AreEqual(8, pos);
        }

        [Test]
        [Category("BITPOS")]
        public void BitmapBitPosLongBitOffsetParsingTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitPosLongBitOffsetParsingTest";
            _ = db.StringSet(key, new byte[] { 0xff });

            var longOffset = (long)int.MaxValue + 1;
            var pos = (long)db.Execute("BITPOS", key, "1", longOffset.ToString(), longOffset.ToString(), "BIT");

            ClassicAssert.AreEqual(-1, pos);
        }

        [Test]
        [Category("BITPOS")]
        public void BitmapBitPosLongOffsetBoundaryValidationTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitPosLongOffsetBoundaryValidationTest";
            _ = db.StringSet(key, new byte[] { 0xff });

            var maxBitOffset = BitmapManager.MaxOffsetForBitmapLength;
            var maxByteOffset = BitmapManager.MaxBitmapPayloadBytes - 1L;

            var pos = (long)db.Execute("BITPOS", key, "1", (maxBitOffset + 1).ToString(), (maxBitOffset + 1).ToString(), "BIT");
            ClassicAssert.AreEqual(-1, pos);

            pos = (long)db.Execute("BITPOS", key, "1", (maxByteOffset + 1).ToString(), (maxByteOffset + 1).ToString(), "BYTE");
            ClassicAssert.AreEqual(-1, pos);

            pos = (long)db.Execute("BITPOS", key, "1", (-maxBitOffset - 1).ToString(), "-1", "BIT");
            ClassicAssert.AreEqual(0, pos);

            pos = (long)db.Execute("BITPOS", key, "1", (-maxByteOffset - 1).ToString(), "-1", "BYTE");
            ClassicAssert.AreEqual(0, pos);

            pos = (long)db.Execute("BITPOS", key, "1", (-maxBitOffset - 2).ToString(), "-1", "BIT");
            ClassicAssert.AreEqual(-1, pos);

            pos = (long)db.Execute("BITPOS", key, "1", (-maxByteOffset - 2).ToString(), "-1", "BYTE");
            ClassicAssert.AreEqual(-1, pos);
        }

        [Test]
        [Category("BITPOS")]
        public void BitmapBitPosNegativeOffsetClampingTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitPosNegativeOffsetClampingTest";
            _ = db.StringSet(key, new byte[] { 0x80, 0x01 });

            ClassicAssert.AreEqual(0, db.StringBitPosition(key, true, -2, -2, StringIndexType.Byte));
            ClassicAssert.AreEqual(0, db.StringBitPosition(key, true, -3, -2, StringIndexType.Byte));

            ClassicAssert.AreEqual(0, db.StringBitPosition(key, true, -16, -16, StringIndexType.Bit));
            ClassicAssert.AreEqual(0, db.StringBitPosition(key, true, -17, -16, StringIndexType.Bit));
        }

        /// <summary>
        /// Regression test for an off-by-one clamp in BitPosDriver's BYTE-mode path: an explicit end
        /// offset greater than or equal to the value's length was clamped to <c>inputLen</c> instead of
        /// <c>inputLen - 1</c>, allowing BitPosByteSearch to read one byte past the end of the value
        /// when no matching bit exists within the real data (mirrors the fix applied to BitCountDriver
        /// in #1138, which was never mirrored to BITPOS).
        ///
        /// Calls BitmapManager.BitPosDriver directly against an unmanaged buffer with a known "canary"
        /// byte placed immediately past the declared value length, so the out-of-bounds read is
        /// deterministically observable: a matching bit hides in the canary byte, so the buggy driver
        /// reports a real (non -1) position instead of -1, while the fixed driver never looks at it.
        /// A plain end-to-end BITPOS call would rely on whatever bytes happen to follow the value on
        /// the managed heap, which is not reliable enough to catch a one-byte overread.
        /// </summary>
        [Test]
        [Category("BITPOS")]
        public unsafe void BitmapBitPosOutOfBoundsEndOffsetByteModeTest()
        {
            const int valueLen = 8;
            var buf = (byte*)NativeMemory.Alloc(valueLen + 1);
            try
            {
                // Real value: no set bits anywhere within its declared bounds.
                for (var i = 0; i < valueLen; i++)
                    buf[i] = 0x00;

                // Canary byte, one past the declared length. All bits set, so if the driver reads it
                // while searching for a set bit, it will incorrectly report a position inside it.
                buf[valueLen] = 0xFF;

                var pos = BitmapManager.BitPosDriver(buf, valueLen, startOffset: 0, endOffset: 1_000_000, searchFor: 1, offsetType: 0x0);

                ClassicAssert.AreEqual(-1, pos, "BITPOS BYTE mode must not read past the end of the value");
            }
            finally
            {
                NativeMemory.Free(buf);
            }
        }

        /// <summary>
        /// Same regression as <see cref="BitmapBitPosOutOfBoundsEndOffsetByteModeTest"/>, but for
        /// BitPosDriver's BIT-mode path, whose equivalent clamp had the same off-by-one
        /// (<c>bitLen</c> instead of <c>bitLen - 1</c>).
        /// </summary>
        [Test]
        [Category("BITPOS")]
        public unsafe void BitmapBitPosOutOfBoundsEndOffsetBitModeTest()
        {
            const int valueLen = 3;
            var buf = (byte*)NativeMemory.Alloc(valueLen + 1);
            try
            {
                // Real value: no set bits anywhere within its declared bounds (24 valid bit positions).
                for (var i = 0; i < valueLen; i++)
                    buf[i] = 0x00;

                // Canary byte, one past the declared length. All bits set.
                buf[valueLen] = 0xFF;

                var pos = BitmapManager.BitPosDriver(buf, valueLen, startOffset: 0, endOffset: 1_000_000, searchFor: 1, offsetType: 0x1);

                ClassicAssert.AreEqual(-1, pos, "BITPOS BIT mode must not read past the end of the value");
            }
            finally
            {
                NativeMemory.Free(buf);
            }
        }

        [Test]
        [Category("BITPOS")]
        public void BitmapBitPosBitModifierRequiresStartAndEndTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "BitmapBitPosBitModifierRequiresStartAndEndTest";
            _ = db.StringSet(key, new byte[] { 0xff });

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("BITPOS", key, "1", "0", "BIT"));
            ClassicAssert.AreEqual("ERR value is not an integer or out of range.", ex.Message);
        }

        [Test, Order(35)]
        [Category("BITOP")]
        public void BitmapOperationNonExistentSourceKeys()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            RedisKey dstKey = "dstKey";
            RedisKey[] sourceKeys = ["a", "b", "c"];
            var size = db.StringBitOperation(Bitwise.And, dstKey, sourceKeys);
            ClassicAssert.AreEqual(0, size);
        }

        [Test, Order(36)]
        [Category("BITOP")]
        public void BitmapOperationInvalidOption()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var args = new List<object> { "INVALID_OPTION", "a", "b", "c" };
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("BITOP", args));
            ClassicAssert.AreEqual("ERR syntax error", ex.Message);
        }

        [Test, Order(37)]
        [Category("BITOP")]
        public void BitmapOperationTooManyKeys()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var args = new List<object> { "AND", "a" };

            for (var i = 0; i < 128; i++)
                args.Add(i.ToString());

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("BITOP", args));
            ClassicAssert.AreEqual("ERR Bitop source key limit (64) exceeded", ex.Message);
        }

        [Test, Order(38)]
        [Category("BITPOS")]
        public void BitmapBitPosBitOffsetTests([Values] bool searchFor)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            byte[] value = searchFor ?
                [0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00] :
                [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
            _ = db.StringSet(key, value);

            var bitLength = value.Length * 8;
            var expectedPosOffset = 5;

            for (var i = 0; i < 10; i++)
            {
                // Set or clear bit
                _ = db.StringSetBit(key, offset: expectedPosOffset, bit: searchFor);

                // Find pos of bit set/clear
                var pos = db.StringBitPosition(key, bit: searchFor, 0, 19, StringIndexType.Bit);
                ClassicAssert.AreEqual(expectedPosOffset, pos);

                // Toggle bit back to initial value
                _ = db.StringSetBit(key, offset: expectedPosOffset, bit: !searchFor);

                expectedPosOffset++;
            }
        }

        [Test, Order(38)]
        [Category("BITPOS")]
        public void BitmapBitPosBitInvalidMaskTests()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            // 0x3e = 00111110
            byte[] value = [0x3e];
            _ = db.StringSet(key, value);

            // 0x3e = 00111110
            var pos = db.StringBitPosition(key, bit: false, start: 0, end: 5, StringIndexType.Bit);
            ClassicAssert.AreEqual(0, pos);

            pos = db.StringBitPosition(key, bit: false, start: 1, end: 5, StringIndexType.Bit);
            ClassicAssert.AreEqual(1, pos);

            pos = db.StringBitPosition(key, bit: false, start: 2, end: 5, StringIndexType.Bit);
            ClassicAssert.AreEqual(-1, pos);

            pos = db.StringBitPosition(key, bit: false, start: 2, end: 6, StringIndexType.Bit);
            ClassicAssert.AreEqual(-1, pos);

            pos = db.StringBitPosition(key, bit: false, start: 2, end: 7, StringIndexType.Bit);
            ClassicAssert.AreEqual(7, pos);

            // 0x7e02 = 0111111000000010
            value = [0x7e, 0x02];
            _ = db.StringSet(key, value);
            pos = db.StringBitPosition(key, bit: true, start: 7, end: 13, StringIndexType.Bit);
            ClassicAssert.AreEqual(-1, pos);

            pos = db.StringBitPosition(key, bit: true, start: 7, end: 14, StringIndexType.Bit);
            ClassicAssert.AreEqual(14, pos);
        }

        [Test, Order(39)]
        [Category("BITPOS")]
        public void BitmapBitPosBitSearchSingleBitRangeTests()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            var valueLen = 1 << 12;
            var value = new byte[valueLen];
            for (var i = 0; i < valueLen; i++)
                value[i] = 0xAA;

            _ = db.StringSet(key, value);

            var iter = 1 << 12;
            var valueLenBits = valueLen << 3;
            for (var i = 0; i < iter; i++)
            {
                var offset = rng.NextInt64(0, valueLenBits);
                BitSearch(offset, searchFor: true);
                BitSearch(offset, searchFor: false);
            }

            void BitSearch(long offset, bool searchFor)
            {
                var pos = db.StringBitPosition(key, bit: searchFor, start: offset, end: offset, StringIndexType.Bit);
                var equalsSearchFor = (offset & 0x1) == (searchFor ? 0 : 1);

                if (equalsSearchFor)
                    ClassicAssert.AreEqual(offset, pos);
                else
                    ClassicAssert.AreEqual(-1, pos);
            }
        }

        [Test, Order(40)]
        [Category("BITFIELD")]
        public void BitmapBitfieldBoundaryTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = "key";
            var bit = db.StringSetBit(key, offset: 0, bit: true);
            ClassicAssert.AreEqual(expected: false, actual: bit);
            bit = db.StringSetBit(key, offset: 8, bit: true);
            ClassicAssert.AreEqual(expected: false, actual: bit);

            var ret = db.Execute("BITFIELD", (RedisKey)key, "SET", "u8", 0, 1);
            ClassicAssert.AreEqual(1, ((string[])ret).Length);
            ClassicAssert.AreEqual("128", ret[0].ToString());

            ret = db.Execute("BITFIELD", (RedisKey)key, "SET", "u8", 0, 128);
            ClassicAssert.AreEqual(1, ((string[])ret).Length);
            ClassicAssert.AreEqual("1", ret[0].ToString());

            ret = db.Execute("BITFIELD", (RedisKey)key, "SET", "u8", 8, 1);
            ClassicAssert.AreEqual(1, ((string[])ret).Length);
            ClassicAssert.AreEqual("128", ret[0].ToString());

            var result = (byte[])db.StringGet(key);
            ClassicAssert.AreEqual(expected: new byte[] { 0x80, 0x01 }, actual: result);

            ret = db.Execute("BITFIELD", (RedisKey)key, "SET", "u8", 8, 128, "GET", "u8", 8);
            ClassicAssert.AreEqual(2, ((string[])ret).Length);
            ClassicAssert.AreEqual("1", ret[0].ToString());
            ClassicAssert.AreEqual("128", ret[1].ToString());

            result = (byte[])db.StringGet(key);
            ClassicAssert.AreEqual(expected: new byte[] { 0x80, 0x80 }, actual: result);
        }

        /// <summary>
        /// Regression test for a signed 64-bit-specific gap in overflow detection: at
        /// bitCount == 64 there are no "extra" high bits above the field to check (the field
        /// spans the whole word), so the general-purpose overflow check silently never fired,
        /// making OVERFLOW SAT clamp to nothing (silently wrapping instead) and OVERFLOW FAIL
        /// silently succeed (instead of rejecting the write) whenever a signed 64-bit INCRBY
        /// actually overflowed. WRAP was unaffected, since its result value already comes from
        /// plain two's-complement long addition regardless of the overflow flag.
        /// </summary>
        [Test, Order(41)]
        [Category("BITFIELD")]
        public void BitmapBitfieldSigned64OverflowTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = "BitmapBitfieldSigned64OverflowTest";

            // Overflow direction: SAT clamps to long.MaxValue and stores the clamped value.
            db.Execute("BITFIELD", (RedisKey)key, "SET", "i64", 0, long.MaxValue - 5);
            var satResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i64", 0, 100);
            ClassicAssert.AreEqual(long.MaxValue, satResult);
            ClassicAssert.AreEqual(long.MaxValue, (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i64", 0));

            // Overflow direction: FAIL returns nil and preserves the stored value.
            db.Execute("BITFIELD", (RedisKey)key, "SET", "i64", 0, long.MaxValue - 5);
            var failResult = (RedisResult[])db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "FAIL", "INCRBY", "i64", 0, 100);
            ClassicAssert.IsTrue(failResult[0].IsNull);
            ClassicAssert.AreEqual(long.MaxValue - 5, (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i64", 0));

            // Underflow direction: SAT clamps to long.MinValue and stores the clamped value.
            db.Execute("BITFIELD", (RedisKey)key, "SET", "i64", 0, long.MinValue + 5);
            var satUnderflowResult = (long)db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "SAT", "INCRBY", "i64", 0, -100);
            ClassicAssert.AreEqual(long.MinValue, satUnderflowResult);
            ClassicAssert.AreEqual(long.MinValue, (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i64", 0));

            // Underflow direction: FAIL returns nil and preserves the stored value.
            db.Execute("BITFIELD", (RedisKey)key, "SET", "i64", 0, long.MinValue + 5);
            var failUnderflowResult = (RedisResult[])db.Execute("BITFIELD", (RedisKey)key, "OVERFLOW", "FAIL", "INCRBY", "i64", 0, -100);
            ClassicAssert.IsTrue(failUnderflowResult[0].IsNull);
            ClassicAssert.AreEqual(long.MinValue + 5, (long)db.Execute("BITFIELD", (RedisKey)key, "GET", "i64", 0));
        }

        [TestCase("FA", "u8", 0, 10)]
        [TestCase("4142434445464748", "u16", 4, 65535)]
        [TestCase("7F42", "i8", 0, 1)]
        [TestCase("8042", "i8", 0, -1)]
        [Category("BITFIELD")]
        public void BitmapBitfieldFailedIncrementPreservesValue(string initialHex, string encoding, int offset, long increment)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = nameof(BitmapBitfieldFailedIncrementPreservesValue);
            var initialValue = Convert.FromHexString(initialHex);
            db.StringSet(key, initialValue);

            var result = (RedisResult[])db.Execute("BITFIELD", key, "OVERFLOW", "FAIL", "INCRBY", encoding, offset, increment);
            ClassicAssert.IsTrue(result[0].IsNull);
            ClassicAssert.AreEqual(initialValue, (byte[])db.StringGet(key));

            result = (RedisResult[])db.Execute("BITFIELD", key, "OVERFLOW", "FAIL", "INCRBY", encoding, offset, increment, "GET", "u8", 0);
            ClassicAssert.IsTrue(result[0].IsNull);
            ClassicAssert.AreEqual(initialValue[0], (long)result[1]);
            ClassicAssert.AreEqual(initialValue, (byte[])db.StringGet(key));
        }

        [Order(42)]
        [Test]
        [Category("BITFIELD")]
        public void BitmapBitFieldInvalidOptionsTest([Values(RespCommand.BITFIELD, RespCommand.BITFIELD_RO)] RespCommand testCmd)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var key = "BitmapBitFieldInvalidOptionsTest";

            var ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET"));
            ClassicAssert.AreEqual("ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "u64", "0"));
            ClassicAssert.AreEqual("ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "i-1", "0"));
            ClassicAssert.AreEqual("ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "u8", @""""));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "i16", "#"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "32", "1"));
            ClassicAssert.AreEqual("ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "u32", @"-1"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "u8", "9223372036854775807"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "GET", "i64", "#9223372036854775807"));
            ClassicAssert.AreEqual("ERR bit offset is not an integer or out of range",
                                   ex.Message);

            if (testCmd == RespCommand.BITFIELD)
            {
                ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "SET", "i32", "0"));
                ClassicAssert.AreEqual("ERR value is not an integer or out of range.",
                                       ex.Message);

                ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "OVERFLOW", "NONE"));
                ClassicAssert.AreEqual("ERR Invalid OVERFLOW type specified",
                                       ex.Message);
            }
            else
            {
                ex = Assert.Throws<RedisServerException>(() => db.Execute(testCmd.ToString(), key, "SET", "i64", "0"));
                ClassicAssert.AreEqual("ERR syntax error",
                                       ex.Message);
            }
        }
    }
}