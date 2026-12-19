// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers;
using System.IO;
using System.Text;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;

namespace Garnet.test
{
    [TestFixture]
    public class GarnetObjectDeserializationTests
    {
        [Test]
        public void DeserializeValidObjectsRoundTripsAcrossStreamTypes()
        {
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());

            // Serialize and deserialize via both MemoryStream and multi-segment ReadOnlySequenceStream.
            AssertRoundTrip(serializer, BuildSerializedObject(GarnetObjectType.Hash, w =>
            {
                w.Write(2);
                WriteBytes(w, "k1"u8);
                WriteBytes(w, "v1"u8);
                WriteBytes(w, ReadOnlySpan<byte>.Empty);
                WriteBytes(w, ReadOnlySpan<byte>.Empty);
            }), obj => ClassicAssert.IsInstanceOf<HashObject>(obj));

            AssertRoundTrip(serializer, BuildSerializedObject(GarnetObjectType.Set, w =>
            {
                w.Write(2);
                WriteBytes(w, "m1"u8);
                WriteBytes(w, ReadOnlySpan<byte>.Empty);
            }), obj => ClassicAssert.IsInstanceOf<SetObject>(obj));

            AssertRoundTrip(serializer, BuildSerializedObject(GarnetObjectType.List, w =>
            {
                w.Write(2);
                WriteBytes(w, "i1"u8);
                WriteBytes(w, ReadOnlySpan<byte>.Empty);
            }), obj => ClassicAssert.IsInstanceOf<ListObject>(obj));

            AssertRoundTrip(serializer, BuildSerializedObject(GarnetObjectType.SortedSet, w =>
            {
                w.Write(2);
                WriteBytes(w, "z1"u8);
                w.Write(1.5d);
                WriteBytes(w, ReadOnlySpan<byte>.Empty);
                w.Write(2.5d);
            }), obj => ClassicAssert.IsInstanceOf<SortedSetObject>(obj));

            // Empty collections (count = 0)
            foreach (var type in new[] { GarnetObjectType.Hash, GarnetObjectType.Set, GarnetObjectType.List, GarnetObjectType.SortedSet })
            {
                AssertRoundTrip(serializer, BuildSerializedObject(type, w => w.Write(0)), obj => ClassicAssert.IsNotNull(obj));
            }

            // Round-trip through GarnetObjectSerializer.Serialize(obj, out bytes) for a real SortedSetObject.
            var realSortedSet = new SortedSetObject();
            realSortedSet.Add("member-a"u8.ToArray(), 3.25d);
            GarnetObjectSerializer.Serialize(realSortedSet, out var serializedSortedSet);
            AssertRoundTrip(serializer, serializedSortedSet, obj =>
            {
                ClassicAssert.IsInstanceOf<SortedSetObject>(obj);
                ClassicAssert.AreEqual(1, ((SortedSetObject)obj).Count());
            });
        }

        [TestCase(GarnetObjectType.Hash, 8)]
        [TestCase(GarnetObjectType.Set, 4)]
        [TestCase(GarnetObjectType.List, 4)]
        [TestCase(GarnetObjectType.SortedSet, 12)]
        public void DeserializeAcceptsExactMinimumEntrySizeBoundary(GarnetObjectType type, int remainingBytes)
        {
            // All-zero bytes represent empty key/value/score fields with exact minimum byte size per entry.
            var payload = BuildSerializedObject(type, w =>
            {
                w.Write(1);
                w.Write(new byte[remainingBytes]);
            });
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());

            AssertRoundTrip(serializer, payload, obj => ClassicAssert.IsNotNull(obj));
        }

        [Test]
        public void DeserializeNonSeekableStreamHandlesLargeValidAndInflatedElementLengths()
        {
            // Inflated element length on non-seekable stream must fail with EndOfStreamException without OOM.
            var inflatedSet = BuildSerializedObject(GarnetObjectType.Set, w =>
            {
                w.Write(1);
                w.Write(int.MaxValue - 64);
                w.Write("short"u8);
            });
            using (var ns = new NonSeekableReadStream(inflatedSet[1..]))
            using (var reader = new BinaryReader(ns, Encoding.UTF8))
                Assert.Throws<EndOfStreamException>(() => _ = new SetObject(reader));

            var inflatedList = BuildSerializedObject(GarnetObjectType.List, w =>
            {
                w.Write(1);
                w.Write(int.MaxValue - 64);
                w.Write("short"u8);
            });
            using (var ns = new NonSeekableReadStream(inflatedList[1..]))
            using (var reader = new BinaryReader(ns, Encoding.UTF8))
                Assert.Throws<EndOfStreamException>(() => _ = new ListObject(reader));

            // Valid element larger than the 64 KiB chunk size must round-trip cleanly on a non-seekable stream.
            var largeItem = new byte[100 * 1024];
            for (var i = 0; i < largeItem.Length; i++)
                largeItem[i] = (byte)(i & 0xFF);
            var validLargeList = BuildSerializedObject(GarnetObjectType.List, w =>
            {
                w.Write(1);
                WriteBytes(w, largeItem);
            });
            using (var ns = new NonSeekableReadStream(validLargeList[1..]))
            using (var reader = new BinaryReader(ns, Encoding.UTF8))
            {
                var deserialized = new ListObject(reader);
                ClassicAssert.AreEqual(1, deserialized.LnkList.Count);
                ClassicAssert.AreEqual(largeItem, deserialized.LnkList.First.Value);
            }
        }

        [Test]
        public void DeserializeHandlesExpirationBitMaskAndTruncatedExpiration()
        {
            const int ExpirationBitMask = 1 << 31;
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());
            var futureExpiry = DateTimeOffset.UtcNow.AddHours(1).Ticks;

            // Valid expiring Hash entry round-trips
            var validExpiringHash = BuildSerializedObject(GarnetObjectType.Hash, w =>
            {
                w.Write(1);
                w.Write(2 | ExpirationBitMask);
                w.Write("k1"u8);
                WriteBytes(w, "v1"u8);
                w.Write(futureExpiry);
            });
            var hashObj = (HashObject)serializer.Deserialize(validExpiringHash);
            ClassicAssert.IsTrue(hashObj.HasExpirableItems);

            // Truncated 8-byte expiration trailer on Hash fails with EndOfStreamException
            var truncatedExpiryHash = BuildSerializedObject(GarnetObjectType.Hash, w =>
            {
                w.Write(1);
                w.Write(2 | ExpirationBitMask);
                w.Write("k1"u8);
                WriteBytes(w, "v1"u8);
                w.Write(new byte[4]);
            });
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(truncatedExpiryHash));

            // Truncated 8-byte expiration trailer on SortedSet fails with EndOfStreamException
            var truncatedExpiryZSet = BuildSerializedObject(GarnetObjectType.SortedSet, w =>
            {
                w.Write(1);
                w.Write(2 | ExpirationBitMask);
                w.Write("z1"u8);
                w.Write(1.0d);
                w.Write(new byte[4]);
            });
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(truncatedExpiryZSet));
        }

        [TestCase(GarnetObjectType.Hash, 1_000_000_000)]
        [TestCase(GarnetObjectType.Hash, int.MaxValue)]
        [TestCase(GarnetObjectType.Set, 1_000_000_000)]
        [TestCase(GarnetObjectType.Set, int.MaxValue)]
        [TestCase(GarnetObjectType.List, 1_000_000_000)]
        [TestCase(GarnetObjectType.SortedSet, 1_000_000_000)]
        public void DeserializeRejectsInflatedCountWithoutOom(GarnetObjectType type, int count)
        {
            var payload = BuildSerializedObject(type, w => w.Write(count));
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());

            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(payload));
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(ToMultiSegmentSequence(payload)));

            using var nonSeekable = new NonSeekableReadStream(payload[1..]);
            using var reader = new BinaryReader(nonSeekable, Encoding.UTF8);
            Assert.Throws<EndOfStreamException>(() => ConstructByType(type, reader));
        }

        [TestCase(GarnetObjectType.Hash, -1)]
        [TestCase(GarnetObjectType.Hash, int.MinValue)]
        [TestCase(GarnetObjectType.Set, -1)]
        [TestCase(GarnetObjectType.Set, int.MinValue)]
        [TestCase(GarnetObjectType.List, -1)]
        [TestCase(GarnetObjectType.List, int.MinValue)]
        [TestCase(GarnetObjectType.SortedSet, -1)]
        [TestCase(GarnetObjectType.SortedSet, int.MinValue)]
        public void DeserializeRejectsNegativeCount(GarnetObjectType type, int count)
        {
            var payload = BuildSerializedObject(type, w => w.Write(count));
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());

            Assert.Throws<GarnetException>(() => serializer.Deserialize(payload));
        }

        [TestCase(GarnetObjectType.Hash, 7)]
        [TestCase(GarnetObjectType.Set, 3)]
        [TestCase(GarnetObjectType.List, 3)]
        [TestCase(GarnetObjectType.SortedSet, 11)]
        public void DeserializeRejectsCountBelowMinimumEntrySizeBoundary(GarnetObjectType type, int remainingBytes)
        {
            var payload = BuildSerializedObject(type, w =>
            {
                w.Write(1);
                w.Write(new byte[remainingBytes]);
            });
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());

            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(payload));
        }

        [Test]
        public void DeserializeRejectsNegativeElementLengths()
        {
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());

            // HashObject negative value length
            var hashNegVal = BuildSerializedObject(GarnetObjectType.Hash, w =>
            {
                w.Write(1);
                WriteBytes(w, "k"u8);
                w.Write(-1);
            });
            Assert.Throws<GarnetException>(() => serializer.Deserialize(hashNegVal));

            // SetObject negative item length
            var setNegItem = BuildSerializedObject(GarnetObjectType.Set, w =>
            {
                w.Write(1);
                w.Write(-1);
            });
            Assert.Throws<GarnetException>(() => serializer.Deserialize(setNegItem));

            // ListObject negative item length
            var listNegItem = BuildSerializedObject(GarnetObjectType.List, w =>
            {
                w.Write(1);
                w.Write(-1);
            });
            Assert.Throws<GarnetException>(() => serializer.Deserialize(listNegItem));
        }

        [Test]
        public void DeserializeRejectsTruncatedElementPayloads()
        {
            var serializer = new GarnetObjectSerializer(new CustomCommandManager());

            // HashObject truncated value payload (ReadBytes would silently return 2 bytes instead of 8)
            var hashTruncVal = BuildSerializedObject(GarnetObjectType.Hash, w =>
            {
                w.Write(1);
                WriteBytes(w, "k"u8);
                w.Write(8);
                w.Write("ab"u8);
            });
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(hashTruncVal));

            // HashObject truncated key payload
            var hashTruncKey = BuildSerializedObject(GarnetObjectType.Hash, w =>
            {
                w.Write(1);
                w.Write(8);
                w.Write("ab"u8);
                w.Write(0);
                w.Write(0);
            });
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(hashTruncKey));

            // SetObject truncated item payload
            var setTrunc = BuildSerializedObject(GarnetObjectType.Set, w =>
            {
                w.Write(1);
                w.Write(8);
                w.Write("ab"u8);
            });
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(setTrunc));

            // ListObject truncated item payload
            var listTrunc = BuildSerializedObject(GarnetObjectType.List, w =>
            {
                w.Write(1);
                w.Write(8);
                w.Write("ab"u8);
            });
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(listTrunc));

            // SortedSetObject truncated item payload (even when total remaining >= 12)
            var zsetTrunc = BuildSerializedObject(GarnetObjectType.SortedSet, w =>
            {
                w.Write(1);
                w.Write(16);
                w.Write(new byte[12]);
            });
            Assert.Throws<EndOfStreamException>(() => serializer.Deserialize(zsetTrunc));

            // Non-seekable truncated SetObject payload
            using var nonSeekable = new NonSeekableReadStream(setTrunc[1..]);
            using var reader = new BinaryReader(nonSeekable, Encoding.UTF8);
            Assert.Throws<EndOfStreamException>(() => _ = new SetObject(reader));
        }

        private static byte[] BuildSerializedObject(GarnetObjectType type, Action<BinaryWriter> writeBody)
        {
            using var ms = new MemoryStream();
            using var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true);
            writer.Write((byte)type);
            writeBody(writer);
            writer.Flush();
            return ms.ToArray();
        }

        private static void WriteBytes(BinaryWriter writer, ReadOnlySpan<byte> data)
        {
            writer.Write(data.Length);
            writer.Write(data);
        }

        private static void AssertRoundTrip(GarnetObjectSerializer serializer, byte[] payload, Action<IGarnetObject> verify)
        {
            verify(serializer.Deserialize(payload));
            verify(serializer.Deserialize(ToMultiSegmentSequence(payload)));
        }

        private static IGarnetObject ConstructByType(GarnetObjectType type, BinaryReader reader) => type switch
        {
            GarnetObjectType.Hash => new HashObject(reader),
            GarnetObjectType.Set => new SetObject(reader),
            GarnetObjectType.List => new ListObject(reader),
            GarnetObjectType.SortedSet => new SortedSetObject(reader),
            _ => throw new ArgumentOutOfRangeException(nameof(type)),
        };

        private static ReadOnlySequence<byte> ToMultiSegmentSequence(byte[] data)
        {
            if (data.Length <= 1)
                return new ReadOnlySequence<byte>(data);

            var split = data.Length / 2;
            var first = new ByteSegment(data.AsMemory(0, split));
            var last = first.Append(data.AsMemory(split));
            return new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
        }

        private sealed class ByteSegment : ReadOnlySequenceSegment<byte>
        {
            public ByteSegment(ReadOnlyMemory<byte> memory) => Memory = memory;

            public ByteSegment Append(ReadOnlyMemory<byte> memory)
            {
                var next = new ByteSegment(memory) { RunningIndex = RunningIndex + Memory.Length };
                Next = next;
                return next;
            }
        }

        private sealed class NonSeekableReadStream : Stream
        {
            private readonly MemoryStream inner;

            public NonSeekableReadStream(byte[] data) => inner = new MemoryStream(data, writable: false);

            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override void Flush() => throw new NotSupportedException();
            public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
            public override int Read(Span<byte> buffer) => inner.Read(buffer);
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            protected override void Dispose(bool disposing)
            {
                if (disposing) inner.Dispose();
                base.Dispose(disposing);
            }
        }
    }
}
