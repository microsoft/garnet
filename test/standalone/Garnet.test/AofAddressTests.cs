// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using Garnet.server;
using NUnit.Framework;

namespace Garnet.test
{
    [TestFixture]
    public class AofAddressTests : TestBase
    {
        [TestCase(-1)]
        [TestCase(5)]
        [TestCase(255)]
        [TestCase(256)]
        [TestCase(int.MinValue)]
        [TestCase(int.MaxValue)]
        public void InvalidLengthsAreRejectedBeforeNarrowing(int length)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _ = new AofAddress(length));
            Assert.Throws<ArgumentOutOfRangeException>(() => AofAddress.Create(length, 1));
        }

        [TestCase(0)]
        [TestCase(1)]
        [TestCase(4)]
        public void IndexedAccessRejectsIndexesOutsideLogicalLength(int length)
        {
            var address = AofAddress.Create(length, 42);
            foreach (var index in new[] { -1, length, AofAddress.MaxSublogCount, int.MinValue, int.MaxValue })
            {
                Assert.Throws<IndexOutOfRangeException>(() => _ = address[index]);
                Assert.Throws<IndexOutOfRangeException>(() => address[index] = 100);
                Assert.Throws<IndexOutOfRangeException>(() => address.MonotonicUpdate(100, index));
            }

            for (var i = 0; i < length; i++)
                Assert.That(address[i], Is.EqualTo(42));
        }

        [TestCase(0)]
        [TestCase(1)]
        [TestCase(2)]
        [TestCase(3)]
        [TestCase(4)]
        public void ValidAddressesRoundTripWithoutChangingTheWireFormat(int length)
        {
            var address = new AofAddress(length);
            for (var i = 0; i < length; i++)
                address[i] = i % 2 == 0 ? long.MaxValue - i : long.MinValue + i;

            var serialized = address.ToByteArray();
            Assert.That(serialized.Length, Is.EqualTo(1 + length * sizeof(long)));
            Assert.That(serialized[0], Is.EqualTo(length));
            using (var stream = new MemoryStream(serialized))
            using (var reader = new BinaryReader(stream))
            {
                Assert.That(reader.ReadByte(), Is.EqualTo(length));
                for (var i = 0; i < length; i++)
                    Assert.That(reader.ReadInt64(), Is.EqualTo(address[i]));
            }

            var fromBytes = AofAddress.FromByteArray(serialized);
            var fromSpan = AofAddress.FromSpan(address.Span);
            Assert.That(fromBytes.Length, Is.EqualTo(length));
            Assert.That(fromSpan.Length, Is.EqualTo(length));
            for (var i = 0; i < length; i++)
            {
                Assert.That(fromBytes[i], Is.EqualTo(address[i]));
                Assert.That(fromSpan[i], Is.EqualTo(address[i]));
            }
        }

        [Test]
        public void DefaultAddressRemainsAValidEmptySerializedValue()
        {
            AofAddress address = default;
            Assert.That(address.Span.IsEmpty, Is.True);
            Assert.That(AofAddress.FromByteArray(address.ToByteArray()).Length, Is.Zero);
        }

        [TestCase(1)]
        [TestCase(7)]
        [TestCase(9)]
        [TestCase(31)]
        [TestCase(33)]
        public void FromSpanRejectsPartialAddresses(int byteLength)
        {
            Assert.Throws<ArgumentException>(() => AofAddress.FromSpan(new byte[byteLength]));
        }

        [TestCase(40)]
        [TestCase(2040)]
        [TestCase(2048)]
        public void FromSpanRejectsTooManyAddresses(int byteLength)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => AofAddress.FromSpan(new byte[byteLength]));
        }

        [TestCase(5, false)]
        [TestCase(255, false)]
        [TestCase(5, true)]
        [TestCase(255, true)]
        public void DeserializeRejectsOversizedCountBeforeReadingAddresses(int count, bool includeAddresses)
        {
            var serialized = new byte[1 + (includeAddresses ? count * sizeof(long) : 0)];
            serialized[0] = (byte)count;
            using var stream = new MemoryStream(serialized);
            using var reader = new BinaryReader(stream);

            Assert.Throws<InvalidDataException>(() => AofAddress.Deserialize(reader));
            Assert.That(stream.Position, Is.EqualTo(1));
        }

        [TestCase(0)]
        [TestCase(1)]
        [TestCase(32)]
        public void DeserializeRejectsTruncatedAddresses(int byteLength)
        {
            var serialized = new byte[byteLength];
            if (byteLength > 0)
                serialized[0] = 4;
            Assert.Throws<EndOfStreamException>(() => AofAddress.FromByteArray(serialized));
        }

        [Test]
        public void FromStringRejectsTooManyAddresses()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => AofAddress.FromString("1,2,3,4,5"));
            var address = AofAddress.FromString("1,2,3,4");
            Assert.That(address.Length, Is.EqualTo(4));
            Assert.That(address[3], Is.EqualTo(4));
        }
    }
}