// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.cluster;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test.cluster
{
    [TestFixture, NonParallelizable]
    public class ClusterNegativeTests : TestBase
    {
        ClusterTestContext context;

        readonly int timeout = (int)TimeSpan.FromSeconds(30).TotalSeconds;
        const int testTimeout = 60_000;

        readonly Dictionary<string, LogLevel> monitorTests = [];

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup(monitorTests);
        }

        [TearDown]
        public void TearDown()
        {
            context.TearDown();
        }

        [Test, Order(1)]
        [Category("CLUSTER")]
        [TestCase("bumpepoch", new int[] { 1, 2, 3 })]
        [TestCase("failover", new int[] { 4, 5 })]
        [TestCase("forget", new int[] { 0, 3, 4 })]
        [TestCase("info", new int[] { 1, 2, 3 })]
        [TestCase("help", new int[] { 1, 2, 3 })]
        [TestCase("meet", new int[] { 0, 1, 3, 4 })]
        [TestCase("myid", new int[] { 1, 2, 3 })]
        [TestCase("myparentid", new int[] { 1, 2, 3 })]
        [TestCase("endpoint", new int[] { 0, 2, 3 })]
        [TestCase("nodes", new int[] { 1, 2, 3 })]
        [TestCase("set-config-epoch", new int[] { 0, 2, 3 })]
        [TestCase("shards", new int[] { 1, 2, 3 })]
        [TestCase("reset", new int[] { 3, 4, 5 })]
        [TestCase("addslots", new int[] { 0, 17000 })]
        [TestCase("addslotsrange", new int[] { 0, 3, 5, 7 })]
        [TestCase("banlist", new int[] { 1, 2, 3, 4 })]
        [TestCase("countkeysinslot", new int[] { 0, 2, 3 })]
        [TestCase("delslots", new int[] { 0, 1700 })]
        [TestCase("delslotsrange", new int[] { 0, 3, 5, 7 })]
        [TestCase("delkeysinslot", new int[] { 0, 2, 3, 4 })]
        [TestCase("delkeysinslotrange", new int[] { 0, 3, 5, 7 })]
        [TestCase("getkeysinslot", new int[] { 0, 1, 3, 4 })]
        [TestCase("keyslot", new int[] { 0, 2, 3, 4 })]
        [TestCase("setslot", new int[] { 0, 1, 4, 5 })]
        [TestCase("setslotsrange", new int[] { 0, 1, 2 })]
        [TestCase("slots", new int[] { 1, 2, 3 })]
        [TestCase("slotstate", new int[] { 0, 2, 3 })]
        [TestCase("MIGRATE", new int[] { 0, 1, 2, 4, 5 })]
        [TestCase("mtasks", new int[] { 1, 2, 3, 4 })]
        [TestCase("replicas", new int[] { 0, 2, 3, 4 })]
        [TestCase("replicate", new int[] { 0, 3, 4 })]
        [TestCase("APPENDLOG", new int[] { 0, 1, 2, 3, 4, 6 })]
        [TestCase("INITIATE_REPLICA_SYNC", new int[] { 0, 1, 2, 3, 4, 6 })]
        [TestCase("SNAPSHOT_DATA", new int[] { 0, 1, 2, 3, 5, 6 })]
        [TestCase("BEGIN_REPLICA_RECOVER", new int[] { 0, 1, 2, 3, 4, 5, 6, 8, 9 })]
        [TestCase("FAILSTOPWRITES", new int[] { 0, 2, 3, 4 })]
        [TestCase("FAILREPLICATIONOFFSET", new int[] { 0, 2, 3, 4 })]
        public void ClusterCommandWrongParameters(string subcommand, params int[] invalidCount)
        {
            context.CreateInstances(1);

            using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
            socket.NoDelay = true;
            socket.Connect(IPAddress.Loopback, ClusterTestContext.Port);

            var clusterCMD = $"$7\r\ncluster\r\n${subcommand.Length}\r\n{subcommand}\r\n";
            var errorCmd = $"cluster|{subcommand.ToLowerInvariant()}";

            var expectedResp = $"-ERR wrong number of arguments for '{errorCmd}' command\r\n";
            foreach (var count in invalidCount)
            {
                var packet = $"*{2 + count}\r\n" + clusterCMD;
                for (var i = 0; i < count; i++)
                    packet += $"$3\r\nabc\r\n";

                var buffer = new byte[1024];
                var packetBytes = Encoding.ASCII.GetBytes(packet);
                var sent = socket.Send(packetBytes);
                ClassicAssert.AreEqual(packetBytes.Length, sent);
                int read;
                if ((read = socket.Receive(buffer)) > 0)
                {
                    var resp = Encoding.ASCII.GetString(buffer, 0, read);
                    ClassicAssert.AreEqual(expectedResp, resp);
                    break;
                }
            }
        }

        [TestCase("INITIATE_REPLICA_SYNC", 5)]
        [TestCase("BEGIN_REPLICA_RECOVER", 6)]
        [TestCase("ATTACH_SYNC", 1)]
        public async Task ClusterRecoveryRejectsMalformedMetadata(string subcommand, int argumentCount)
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var arguments = Enumerable.Repeat<object>("invalid", argumentCount).Prepend(subcommand).ToArray();
            var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                await client.GetServer(endpoint).ExecuteAsync("CLUSTER", arguments));
            Assert.That(error.Message, Does.Contain("Invalid replication metadata"));
            await client.GetServer(endpoint).PingAsync();
        }

        [TestCase(5)]
        [TestCase(255)]
        [CancelAfter(30_000)]
        public async Task ClusterFailReplicationOffsetRejectsOversizedAddressCount(int count)
        {
            var serialized = new byte[1 + count * sizeof(long)];
            serialized[0] = (byte)count;
            await AssertInvalidAddressAsync("FAILREPLICATIONOFFSET", [serialized]);
        }

        [TestCase(0, 0)]
        [TestCase(1, 0)]
        [TestCase(1, 2)]
        [TestCase(8, 2)]
        [TestCase(17, 2)]
        [CancelAfter(30_000)]
        public async Task ClusterFailReplicationOffsetRejectsTruncatedOrMismatchedAddresses(int byteLength, byte count)
        {
            var serialized = new byte[byteLength];
            if (byteLength > 0)
                serialized[0] = count;
            await AssertInvalidAddressAsync("FAILREPLICATIONOFFSET", [serialized]);
        }

        [TestCase("INITIATE_REPLICA_SYNC", 3)]
        [TestCase("INITIATE_REPLICA_SYNC", 4)]
        [TestCase("BEGIN_REPLICA_RECOVER", 4)]
        [TestCase("BEGIN_REPLICA_RECOVER", 5)]
        [CancelAfter(30_000)]
        public async Task ClusterRecoveryRejectsMalformedAddressSpans(string subcommand, int addressIndex)
        {
            object[] arguments = subcommand == "INITIATE_REPLICA_SYNC"
                ? ["replica", "primary", Array.Empty<byte>(), new byte[8], new byte[8]]
                : ["1", "0", "primary", Array.Empty<byte>(), new byte[8], new byte[8]];
            await AssertInvalidAddressAsync(subcommand, arguments, addressIndex);
        }

        [TestCase("INITIATE_REPLICA_SYNC")]
        [TestCase("BEGIN_REPLICA_RECOVER")]
        [CancelAfter(30_000)]
        public async Task ClusterRecoveryRejectsOversizedCheckpointAddressCount(string subcommand)
        {
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            writer.Write(0L);
            writer.Write(Guid.Empty.ToByteArray());
            writer.Write(Guid.Empty.ToByteArray());
            writer.Write((byte)255);
            writer.Write(new byte[255 * sizeof(long)]);
            var checkpoint = stream.ToArray();
            object[] arguments = subcommand == "INITIATE_REPLICA_SYNC"
                ? ["replica", "primary", checkpoint, new byte[8], new byte[8]]
                : ["1", "0", "primary", checkpoint, new byte[8], new byte[8]];
            await AssertInvalidAddressAsync(subcommand, arguments);
        }

        [TestCase(0)]
        [TestCase(1)]
        [TestCase(2)]
        [CancelAfter(30_000)]
        public async Task ClusterAttachSyncRejectsOversizedAddressCount(int addressIndex)
        {
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            writer.Write(false);
            writer.Write((byte)NodeRole.PRIMARY);
            writer.Write("primary");
            writer.Write("replid");
            writer.Write(0L);
            for (var i = 0; i < addressIndex; i++)
                default(AofAddress).Serialize(writer);
            writer.Write((byte)255);
            writer.Write(new byte[255 * sizeof(long)]);
            await AssertInvalidAddressAsync("ATTACH_SYNC", [stream.ToArray()]);
        }

        async Task AssertInvalidAddressAsync(string subcommand, object[] arguments, int addressIndex = -1)
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var server = client.GetServer(endpoint);
            if (addressIndex < 0)
            {
                await AssertRejectedAsync();
            }
            else
            {
                foreach (var byteLength in new[] { 0, 7, 9, 16, 40, 2040 })
                {
                    arguments[addressIndex] = new byte[byteLength];
                    await AssertRejectedAsync();
                }
            }

            using var freshClient = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            await freshClient.GetServer(endpoint).PingAsync();

            async Task AssertRejectedAsync()
            {
                var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                    await server.ExecuteAsync("CLUSTER", arguments.Prepend<object>(subcommand).ToArray()));
                Assert.That(error.Message, Does.Contain("Invalid replication metadata"));
                await server.PingAsync();
            }
        }

        [TestCase(0)]
        [TestCase(1)]
        [TestCase(3)]
        [CancelAfter(30_000)]
        public async Task ClusterSyncRejectsShortPayload(int byteLength)
        {
            await AssertClusterSyncRejectedAsync(new byte[byteLength]);
        }

        [TestCase(-1)]
        [TestCase(int.MinValue)]
        [CancelAfter(30_000)]
        public async Task ClusterSyncRejectsNegativeRecordCount(int recordCount)
        {
            var payload = new byte[sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(payload, recordCount);
            await AssertClusterSyncRejectedAsync(payload);
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSyncRejectsTruncatedRecordsAndTrailingBytes()
        {
            // recordCount = 1 with no record bytes
            var missingKind = new byte[sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(missingKind, 1);

            // recordCount = 1, LogRecord kind with truncated length header
            var truncatedLogRecordLen = new byte[sizeof(int) + 1 + 2];
            BinaryPrimitives.WriteInt32LittleEndian(truncatedLogRecordLen, 1);
            truncatedLogRecordLen[sizeof(int)] = (byte)MigrationRecordSpanType.LogRecord;

            // recordCount = 1, LogRecord kind with declared length exceeding payload
            var truncatedLogRecordBody = new byte[sizeof(int) + 1 + sizeof(int) + 2];
            BinaryPrimitives.WriteInt32LittleEndian(truncatedLogRecordBody, 1);
            truncatedLogRecordBody[sizeof(int)] = (byte)MigrationRecordSpanType.LogRecord;
            BinaryPrimitives.WriteInt32LittleEndian(truncatedLogRecordBody.AsSpan(sizeof(int) + 1), 64);

            // recordCount = 1, ChunkedLogRecord kind with truncated chunk length header
            var truncatedChunkLen = new byte[sizeof(int) + 1 + 2];
            BinaryPrimitives.WriteInt32LittleEndian(truncatedChunkLen, 1);
            truncatedChunkLen[sizeof(int)] = (byte)MigrationRecordSpanType.ChunkedLogRecord;

            // recordCount = 1, ChunkedLogRecord kind with declared chunk length exceeding payload
            var truncatedChunkBody = new byte[sizeof(int) + 1 + sizeof(int) + 2];
            BinaryPrimitives.WriteInt32LittleEndian(truncatedChunkBody, 1);
            truncatedChunkBody[sizeof(int)] = (byte)MigrationRecordSpanType.ChunkedLogRecord;
            BinaryPrimitives.WriteInt32LittleEndian(truncatedChunkBody.AsSpan(sizeof(int) + 1), 64);

            // recordCount = 0 with trailing unconsumed byte
            var trailingByte = new byte[sizeof(int) + 1];
            BinaryPrimitives.WriteInt32LittleEndian(trailingByte, 0);
            trailingByte[sizeof(int)] = 0xAA;

            await AssertClusterSyncRejectedAsync(
                missingKind,
                truncatedLogRecordLen,
                truncatedLogRecordBody,
                truncatedChunkLen,
                truncatedChunkBody,
                trailingByte);
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSyncRejectsMalformedRecordDeserializationAndUnknownKind()
        {
            // recordCount = 1, LogRecord kind with recordLength = 0 (passes framing, fails DiskLogRecord.Deserialize)
            var zeroLengthLogRecord = new byte[sizeof(int) + 1 + sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(zeroLengthLogRecord, 1);
            zeroLengthLogRecord[sizeof(int)] = (byte)MigrationRecordSpanType.LogRecord;
            BinaryPrimitives.WriteInt32LittleEndian(zeroLengthLogRecord.AsSpan(sizeof(int) + 1), 0);

            // recordCount = 1, LogRecord kind with all-zero fixed header (null RecordInfo)
            var fixedHeaderSize = DiskLogRecord.ChunkedRecordHeaderSize;
            var nullHeaderLogRecord = new byte[sizeof(int) + 1 + sizeof(int) + fixedHeaderSize];
            BinaryPrimitives.WriteInt32LittleEndian(nullHeaderLogRecord, 1);
            nullHeaderLogRecord[sizeof(int)] = (byte)MigrationRecordSpanType.LogRecord;
            BinaryPrimitives.WriteInt32LittleEndian(nullHeaderLogRecord.AsSpan(sizeof(int) + 1), fixedHeaderSize);

            // recordCount = 1, LogRecord kind with ValueIsObject and empty object tail (EndOfStreamException)
            var emptyObjectRecord = BuildEmptyObjectLogRecord("obj-k"u8);
            var emptyObjectPayload = new byte[sizeof(int) + 1 + sizeof(int) + emptyObjectRecord.Length];
            BinaryPrimitives.WriteInt32LittleEndian(emptyObjectPayload, 1);
            emptyObjectPayload[sizeof(int)] = (byte)MigrationRecordSpanType.LogRecord;
            BinaryPrimitives.WriteInt32LittleEndian(emptyObjectPayload.AsSpan(sizeof(int) + 1), emptyObjectRecord.Length);
            emptyObjectRecord.CopyTo(emptyObjectPayload.AsSpan(sizeof(int) + 1 + sizeof(int)));

            // recordCount = 1, unknown MigrationRecordSpanType
            var unknownKind = new byte[sizeof(int) + 1];
            BinaryPrimitives.WriteInt32LittleEndian(unknownKind, 1);
            unknownKind[sizeof(int)] = 0xFF;

            // recordCount = 1, ChunkedLogRecord ending mid-component (GarnetException from reassembler)
            var truncatedChunkedRecord = BuildSingleChunkSyncBatch([1, 2, 3, 4], moreChunksFollow: false);

            // recordCount = 1, ChunkedLogRecord with null RecordInfo fixed header (TsavoriteException from reassembler)
            var nullHeaderChunkedRecord = BuildSingleChunkSyncBatch(new byte[fixedHeaderSize], moreChunksFollow: false);

            // recordCount = 1, ChunkedLogRecord with ValueIsObject and empty object tail (EndOfStreamException from CompleteChunkedRecordReassembly)
            var emptyObjectChunkedRecord = BuildSingleChunkSyncBatch(emptyObjectRecord, moreChunksFollow: false);

            await AssertClusterSyncRejectedAsync(
                zeroLengthLogRecord,
                nullHeaderLogRecord,
                emptyObjectPayload,
                unknownKind,
                truncatedChunkedRecord,
                nullHeaderChunkedRecord,
                emptyObjectChunkedRecord);
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSyncResetsReassemblerAfterRejectedContinuationBatch()
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            var config = TestUtils.GetConfig([endpoint], allowAdmin: true);
            config.SyncTimeout = 3000;
            config.AsyncTimeout = 3000;
            using var client = ConnectionMultiplexer.Connect(config);
            var connectionFailed = 0;
            client.ConnectionFailed += (_, _) => Interlocked.Increment(ref connectionFailed);
            var server = client.GetServer(endpoint);
            Assert.That((string)await server.ExecuteAsync("CLUSTER", "ADDSLOTSRANGE", 0, 16383), Is.EqualTo("OK"));

            var fixedHeaderSize = DiskLogRecord.ChunkedRecordHeaderSize;
            var staleRecord = BuildInlineLogRecord("stale-k"u8, "stale-val"u8);
            var validRecord = BuildInlineLogRecord("fresh-key"u8, "fresh-value"u8);

            // Send a continuation chunk followed by a trailing byte so the batch is rejected after Append.
            var rejectedContinuation = BuildSingleChunkSyncBatch(
                staleRecord.AsSpan(0, fixedHeaderSize),
                moreChunksFollow: true,
                trailingByte: 0xAA);
            var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                await server.ExecuteAsync("CLUSTER", "SYNC", "source", rejectedContinuation));
            Assert.That(error.Message, Does.Contain("Failed to apply sync batch"));
            await server.PingAsync();

            // Send a fresh valid chunked record (split across two batches) on the same connection.
            // If the rejected continuation fragment were retained, reassembly would fail or corrupt the record.
            var part1 = BuildSingleChunkSyncBatch(validRecord.AsSpan(0, fixedHeaderSize), moreChunksFollow: true);
            var part2 = BuildSingleChunkSyncBatch(validRecord.AsSpan(fixedHeaderSize), moreChunksFollow: false);

            Assert.That((await server.ExecuteAsync("CLUSTER", "SYNC", "source", part1)).ToString(), Is.EqualTo("OK"));
            Assert.That((await server.ExecuteAsync("CLUSTER", "SYNC", "source", part2)).ToString(), Is.EqualTo("OK"));
            await server.PingAsync();
            Assert.That(Volatile.Read(ref connectionFailed), Is.EqualTo(0));

            var value = await client.GetDatabase().StringGetAsync("fresh-key");
            Assert.That(value.ToString(), Is.EqualTo("fresh-value"));
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSyncRejectsInvalidChunkedOverflowLengths()
        {
            var maxOverflowDataLength = Array.MaxLength - 2 * sizeof(int);
            int[] invalidLengths = [0, -1, -7, -8, int.MinValue, maxOverflowDataLength + 1, int.MaxValue];

            var payloads = new List<byte[]>(invalidLengths.Length * 2);
            foreach (var invalidLength in invalidLengths)
            {
                payloads.Add(BuildSingleChunkSyncBatch(BuildOverflowKeyChunk("v"u8, invalidLength), moreChunksFollow: true));
                payloads.Add(BuildSingleChunkSyncBatch(BuildOverflowValueChunk("k"u8, invalidLength), moreChunksFollow: true));
            }

            await AssertClusterSyncRejectedAsync([.. payloads]);
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSyncRejectsSplitNegativeOverflowLengthPrefix()
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            var config = TestUtils.GetConfig([endpoint], allowAdmin: true);
            config.SyncTimeout = 3000;
            config.AsyncTimeout = 3000;
            using var client = ConnectionMultiplexer.Connect(config);
            var connectionFailed = 0;
            client.ConnectionFailed += (_, _) => Interlocked.Increment(ref connectionFailed);
            var server = client.GetServer(endpoint);

            var fullChunk = BuildOverflowKeyChunk("v"u8, -1);
            // Split right in the middle of the 4-byte negative length prefix (2 bytes + 2 bytes).
            var splitIndex = fullChunk.Length - 2;
            var part1 = BuildSingleChunkSyncBatch(fullChunk.AsSpan(0, splitIndex), moreChunksFollow: true);
            var part2 = BuildSingleChunkSyncBatch(fullChunk.AsSpan(splitIndex), moreChunksFollow: false);

            Assert.That((await server.ExecuteAsync("CLUSTER", "SYNC", "source", part1)).ToString(), Is.EqualTo("OK"));
            var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                await server.ExecuteAsync("CLUSTER", "SYNC", "source", part2));
            Assert.That(error.Message, Does.Contain("Failed to apply sync batch"));
            await server.PingAsync();
            Assert.That(Volatile.Read(ref connectionFailed), Is.EqualTo(0));
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSyncAcceptsValidChunkedOverflowKeyRecord()
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            var config = TestUtils.GetConfig([endpoint], allowAdmin: true);
            config.SyncTimeout = 3000;
            config.AsyncTimeout = 3000;
            using var client = ConnectionMultiplexer.Connect(config);
            var server = client.GetServer(endpoint);
            Assert.That((string)await server.ExecuteAsync("CLUSTER", "ADDSLOTSRANGE", 0, 16383), Is.EqualTo("OK"));

            // 1024-byte key exceeds MaxInlineKeySize (1023), exercising the genuine overflow key path end-to-end.
            var overflowKey = new byte[1024];
            Array.Fill(overflowKey, (byte)'k');
            var chunk = BuildOverflowKeyChunk("ok-val"u8, overflowKey.Length, overflowKey);
            var batch = BuildSingleChunkSyncBatch(chunk, moreChunksFollow: false);

            Assert.That((await server.ExecuteAsync("CLUSTER", "SYNC", "source", batch)).ToString(), Is.EqualTo("OK"));
            var stored = await client.GetDatabase().StringGetAsync(overflowKey);
            Assert.That(stored.ToString(), Is.EqualTo("ok-val"));
        }

        static byte[] BuildOverflowKeyChunk(ReadOnlySpan<byte> inlineValue, int declaredKeyLength, ReadOnlySpan<byte> keyPayload = default)
        {
            const int RecordAlignment = 8;
            var fixedHeaderSize = DiskLogRecord.ChunkedRecordHeaderSize;
            var unalignedSize = fixedHeaderSize + ObjectIdMap.ObjectIdSize + inlineValue.Length + sizeof(long);
            var alignedSize = ((unalignedSize + RecordAlignment - 1) / RecordAlignment) * RecordAlignment;
            var chunk = new byte[alignedSize + sizeof(int) + keyPayload.Length];

            var recordInfo = new RecordInfo();
            MemoryMarshal.Write(chunk, in recordInfo);

            // KeyIsOverflow (KeyIsInline=0) | ValueIsInline (bit 1) | KeyLength=ObjectIdSize | ValueLength=inlineValue.Length
            var dataHeaderWord = (1UL << 1) | ((ulong)ObjectIdMap.ObjectIdSize << 14) | ((ulong)inlineValue.Length << 24);
            BinaryPrimitives.WriteUInt64LittleEndian(chunk.AsSpan(RecordInfo.Size), dataHeaderWord);
            inlineValue.CopyTo(chunk.AsSpan(fixedHeaderSize + ObjectIdMap.ObjectIdSize));
            BinaryPrimitives.WriteInt32LittleEndian(chunk.AsSpan(alignedSize), declaredKeyLength);
            keyPayload.CopyTo(chunk.AsSpan(alignedSize + sizeof(int)));
            return chunk;
        }

        static byte[] BuildOverflowValueChunk(ReadOnlySpan<byte> inlineKey, int declaredValueLength)
        {
            const int RecordAlignment = 8;
            var fixedHeaderSize = DiskLogRecord.ChunkedRecordHeaderSize;
            var unalignedSize = fixedHeaderSize + inlineKey.Length + ObjectIdMap.ObjectIdSize + sizeof(long);
            var alignedSize = ((unalignedSize + RecordAlignment - 1) / RecordAlignment) * RecordAlignment;
            var chunk = new byte[alignedSize + sizeof(int)];

            var recordInfo = new RecordInfo();
            MemoryMarshal.Write(chunk, in recordInfo);

            // KeyIsInline (bit 0) | ValueIsOverflow (ValueIsInline=0, ValueIsObject=0) | KeyLength=inlineKey.Length | ValueLength=ObjectIdSize
            var dataHeaderWord = (1UL << 0) | ((ulong)inlineKey.Length << 14) | ((ulong)ObjectIdMap.ObjectIdSize << 24);
            BinaryPrimitives.WriteUInt64LittleEndian(chunk.AsSpan(RecordInfo.Size), dataHeaderWord);
            inlineKey.CopyTo(chunk.AsSpan(fixedHeaderSize));
            BinaryPrimitives.WriteInt32LittleEndian(chunk.AsSpan(alignedSize), declaredValueLength);
            return chunk;
        }

        static byte[] BuildInlineLogRecord(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value)
        {
            const int RecordAlignment = 8;
            var fixedHeaderSize = DiskLogRecord.ChunkedRecordHeaderSize;
            var unalignedSize = fixedHeaderSize + key.Length + value.Length;
            var alignedSize = ((unalignedSize + RecordAlignment - 1) / RecordAlignment) * RecordAlignment;
            var record = new byte[alignedSize];

            var recordInfo = new RecordInfo();
            MemoryMarshal.Write(record, in recordInfo);

            // KeyIsInline (bit 0) | ValueIsInline (bit 1) | KeyLength (bits 14..23) | ValueLength (bits 24..47)
            var dataHeaderWord = (1UL << 0) | (1UL << 1) | ((ulong)key.Length << 14) | ((ulong)value.Length << 24);
            BinaryPrimitives.WriteUInt64LittleEndian(record.AsSpan(RecordInfo.Size), dataHeaderWord);

            key.CopyTo(record.AsSpan(fixedHeaderSize));
            value.CopyTo(record.AsSpan(fixedHeaderSize + key.Length));
            return record;
        }

        static byte[] BuildEmptyObjectLogRecord(ReadOnlySpan<byte> key)
        {
            const int RecordAlignment = 8;
            var fixedHeaderSize = DiskLogRecord.ChunkedRecordHeaderSize;
            // Non-inline object record has an ObjectId slot for value and an 8-byte ObjectLogPosition optional field.
            var unalignedSize = fixedHeaderSize + key.Length + ObjectIdMap.ObjectIdSize + sizeof(long);
            var alignedSize = ((unalignedSize + RecordAlignment - 1) / RecordAlignment) * RecordAlignment;
            var record = new byte[alignedSize];

            var recordInfo = new RecordInfo();
            MemoryMarshal.Write(record, in recordInfo);

            // KeyIsInline (bit 0) | ValueIsObject (bit 2) | KeyLength (bits 14..23) | ValueLength=ObjectIdSize (bits 24..47)
            var dataHeaderWord = (1UL << 0) | (1UL << 2) | ((ulong)key.Length << 14) | ((ulong)ObjectIdMap.ObjectIdSize << 24);
            BinaryPrimitives.WriteUInt64LittleEndian(record.AsSpan(RecordInfo.Size), dataHeaderWord);

            key.CopyTo(record.AsSpan(fixedHeaderSize));
            return record;
        }

        static byte[] BuildSingleChunkSyncBatch(ReadOnlySpan<byte> chunk, bool moreChunksFollow, byte? trailingByte = null)
        {
            var payload = new byte[sizeof(int) + 1 + sizeof(int) + chunk.Length + (trailingByte.HasValue ? 1 : 0)];
            BinaryPrimitives.WriteInt32LittleEndian(payload, 1);
            payload[sizeof(int)] = (byte)MigrationRecordSpanType.ChunkedLogRecord;
            var rawChunkLength = chunk.Length | (moreChunksFollow ? ChunkedRecordConstants.ContinuationFlag : 0);
            BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(sizeof(int) + 1), rawChunkLength);
            chunk.CopyTo(payload.AsSpan(sizeof(int) + 1 + sizeof(int)));
            if (trailingByte.HasValue)
                payload[^1] = trailingByte.Value;
            return payload;
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSyncAcceptsEmptyBatch()
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var server = client.GetServer(endpoint);

            var payload = new byte[sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(payload, 0);
            var result = await server.ExecuteAsync("CLUSTER", "SYNC", "source", payload);
            Assert.That(result.ToString(), Is.EqualTo("OK"));
            await server.PingAsync();
        }

        async Task AssertClusterSyncRejectedAsync(params byte[][] payloads)
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            var config = TestUtils.GetConfig([endpoint], allowAdmin: true);
            config.SyncTimeout = 3000;
            config.AsyncTimeout = 3000;
            using var client = ConnectionMultiplexer.Connect(config);
            var connectionFailed = 0;
            client.ConnectionFailed += (_, _) => Interlocked.Increment(ref connectionFailed);
            var server = client.GetServer(endpoint);

            foreach (var payload in payloads)
            {
                var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                    await server.ExecuteAsync("CLUSTER", "SYNC", "source", payload));
                Assert.That(error.Message, Does.Contain("Failed to apply sync batch"));
                await server.PingAsync();
            }

            Assert.That(Volatile.Read(ref connectionFailed), Is.EqualTo(0));

            using var freshClient = ConnectionMultiplexer.Connect(config);
            await freshClient.GetServer(endpoint).PingAsync();
        }

        [TestCase("SEND_CKPT_METADATA")]
        [TestCase("SEND_CKPT_FILE_SEGMENT")]
        public async Task ClusterLegacyCheckpointCommandsAreRejected(string subcommand)
        {
            context.CreateInstances(1);
            var endpoint = context.endpoints[0].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var server = client.GetServer(endpoint);
            var token = Guid.NewGuid().ToByteArray();
            const int fileType = (int)CheckpointFileType.STORE_INDEX;
            object[] arguments = subcommand == "SEND_CKPT_METADATA"
                ? [subcommand, token, fileType, Array.Empty<byte>()]
                : [subcommand, token, fileType, 0, Array.Empty<byte>(), 0];
            var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                await server.ExecuteAsync("CLUSTER", arguments));
            Assert.That(error.Message, Does.Contain("unknown subcommand"));
            await server.PingAsync();
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterCheckpointMessagesAreRejectedAfterCleanup()
        {
            context.CreateInstances(1);
            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            using (var handler = new ReceiveCheckpointHandler(provider))
            {
                provider.replicationManager.recvCheckpointHandler = handler;
            }
            provider.replicationManager.recvCheckpointHandler = null;

            var endpoint = context.endpoints[0].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var server = client.GetServer(endpoint);
            var token = Guid.NewGuid().ToByteArray();
            const int fileType = (int)CheckpointFileType.STORE_SNAPSHOT;
            byte[] data = [];
            object[] arguments = ["SNAPSHOT_DATA", token, fileType, 0, data];
            var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                await server.ExecuteAsync("CLUSTER", arguments));
            Assert.That(error.Message, Is.EqualTo("ERR No active checkpoint transfer"));
            await server.PingAsync();
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterSnapshotDataRejectsConnectionBoundToUnknownAttach()
        {
            context.CreateInstances(1);
            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            using var handler = new ReceiveCheckpointHandler(provider);
            provider.replicationManager.recvCheckpointHandler = handler;
            try
            {
                var staleName = ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.CheckpointTransfer, Guid.NewGuid());
                Assert.That(ReplicaAttachConnectionName.TryParse(staleName, out _), Is.True);
                Assert.That(ReplicaAttachConnectionName.TryParse("SendCheckpoint:nonsense", out _), Is.False);

                using var stale = new GarnetClientSession(context.endpoints[0].ToIPEndPoint(), new NetworkBufferSettings(4096, 4096), clientName: staleName);
                await stale.ConnectAsync();
                var error = Assert.ThrowsAsync<Exception>(async () =>
                    await stale.ExecuteClusterSnapshotData(Guid.NewGuid().ToByteArray(), (int)CheckpointFileType.STORE_SNAPSHOT, 0, []));
                Assert.That(error.Message, Does.Contain("No active checkpoint transfer"));

                // An unbound connection is unaffected by the attach check
                using var unbound = new GarnetClientSession(context.endpoints[0].ToIPEndPoint(), new NetworkBufferSettings(4096, 4096), clientName: "plain");
                await unbound.ConnectAsync();
                Assert.That(await unbound.ExecuteClusterSnapshotData(Guid.NewGuid().ToByteArray(), (int)CheckpointFileType.STORE_SNAPSHOT, 0, []), Is.EqualTo("OK"));
            }
            finally
            {
                provider.replicationManager.recvCheckpointHandler = null;
            }
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ClusterFlushAllRejectsConnectionBoundToUnknownAttach()
        {
            context.CreateInstances(1);
            var name = ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.CheckpointTransfer, Guid.NewGuid());
            using var stale = new GarnetClientSession(context.endpoints[0].ToIPEndPoint(), new NetworkBufferSettings(4096, 4096), clientName: name);
            await stale.ConnectAsync();
            var error = Assert.ThrowsAsync<Exception>(async () => await stale.ExecuteAsync(["CLUSTER", "FLUSHALL"]));
            Assert.That(error.Message, Does.Contain("Replica recovery rejected"));

            // An unbound connection is unaffected by the attach check
            using var unbound = new GarnetClientSession(context.endpoints[0].ToIPEndPoint(), new NetworkBufferSettings(4096, 4096), clientName: "plain");
            await unbound.ConnectAsync();
            Assert.That(await unbound.ExecuteAsync(["CLUSTER", "FLUSHALL"]), Is.EqualTo("OK"));
        }

        [Test, CancelAfter(30_000)]
        public async Task AttachIdentityTracksClientNameChanges([Values] bool hello, CancellationToken cancellationToken)
        {
            context.CreateInstances(1);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]], allowAdmin: true));
            var server = client.GetServer(context.endpoints[0]);
            var first = manager.OpenReplicaRecovery();
            var current = first;
            try
            {
                await SetNameAsync(Name(first));
                Assert.That((await server.ExecuteAsync("CLUSTER", "FLUSHALL")).ToString(), Is.EqualTo("OK"));

                await manager.DrainReplicaRecoveryAsync(first);
                manager.CompleteReplicaAttach(first);
                current = manager.OpenReplicaRecovery();
                AssertRejected();

                await SetNameAsync(Name(current));
                Assert.That((await server.ExecuteAsync("CLUSTER", "FLUSHALL")).ToString(), Is.EqualTo("OK"));

                var invalidName = Assert.ThrowsAsync<RedisServerException>(async () => await SetNameAsync("invalid name"));
                Assert.That(invalidName.Message, Does.Contain("name"));
                Assert.That((await server.ExecuteAsync("CLUSTER", "FLUSHALL")).ToString(), Is.EqualTo("OK"),
                    "A rejected name change must not change the cached identity.");

                await SetNameAsync(Name(first));
                AssertRejected();
                await SetNameAsync("");
                Assert.That((await server.ExecuteAsync("CLUSTER", "FLUSHALL")).ToString(), Is.EqualTo("OK"),
                    "Clearing the name must clear its attach identity.");
                cancellationToken.ThrowIfCancellationRequested();
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync(current);
                manager.CompleteReplicaAttach(current);
            }

            static string Name(Guid id) => ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.CheckpointTransfer, id);

            async Task SetNameAsync(string name)
            {
                if (hello)
                    _ = await server.ExecuteAsync("HELLO", "2", "SETNAME", name);
                else
                    _ = await server.ExecuteAsync("CLIENT", "SETNAME", name);
            }

            void AssertRejected()
            {
                var error = Assert.ThrowsAsync<RedisServerException>(async () => await server.ExecuteAsync("CLUSTER", "FLUSHALL"));
                Assert.That(error.Message, Does.Contain("Replica recovery rejected"));
            }
        }

        [Test, Order(2)]
        [Category("CLUSTER")]
        [TestCase(1024)]
        [TestCase(10240)]
        public void ClusterAddSlotsPartialPackage(int chunkSize)
        {
            context.CreateInstances(1);
            using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
            socket.NoDelay = true;
            socket.Connect(IPAddress.Loopback, ClusterTestContext.Port);

            var slots = Enumerable.Range(0, 8192).ToList();
            var packet = $"*{2 + slots.Count}\r\n$7\r\ncluster\r\n$8\r\naddslots\r\n";

            foreach (var slot in slots)
                packet += $"${slot.ToString().Length}\r\n{slot}\r\n";

            Span<byte> packetBytes = Encoding.ASCII.GetBytes(packet);
            for (var i = 0; i < packetBytes.Length; i += chunkSize)
            {
                var size = i + chunkSize < packetBytes.Length ? chunkSize : packetBytes.Length - i;
                var slicePacket = packetBytes.Slice(i, size);
                var sent = socket.Send(slicePacket);
                ClassicAssert.AreEqual(slicePacket.Length, sent);
                Thread.Sleep(100);
            }

            var buffer = new byte[1024];
            int read;
            if ((read = socket.Receive(buffer)) > 0)
            {
                var resp = Encoding.ASCII.GetString(buffer, 0, read);
                ClassicAssert.AreEqual("+OK\r\n", resp);
            }
        }

#if DEBUG
        [Test, Order(3)]
        public void ClusterExceptionInjectionAtPrimarySyncSession([Values] bool enableDisklessSync)
        {
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Fail_Before_Background_AOF_Stream_Task_Start);

            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, enableDisklessSync: enableDisklessSync, timeout: timeout);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            // Ensure node is known
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
            ClassicAssert.AreEqual($"Exception injection triggered {ExceptionInjectionType.Replication_Fail_Before_Background_AOF_Stream_Task_Start}", resp);

            var role = context.clusterTestUtils.RoleCommand(replicaIndex, logger: context.logger);
            ClassicAssert.AreEqual("master", role.Value);

            resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
            ClassicAssert.AreEqual($"Exception injection triggered {ExceptionInjectionType.Replication_Fail_Before_Background_AOF_Stream_Task_Start}", resp);

            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Fail_Before_Background_AOF_Stream_Task_Start);
        }
#endif

        [Test, Order(4), CancelAfter(testTimeout)]
        public void ClusterFailoverDuringRecovery(CancellationToken cancellationToken)
        {
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, enableDisklessSync: true, timeout: timeout, replicaDisklessSyncDelay: 10);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            // Ensure node is known
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Issue background replicate
            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, async: true, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            var infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex, [ReplicationInfoItem.RECOVER_STATUS], logger: context.logger);
            ClassicAssert.AreEqual("ClusterReplicate", infoItem[0].Item2);

            // Issue failover at the same time
            resp = context.clusterTestUtils.ClusterFailover(replicaIndex, "TAKEOVER", logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            // Wait until failover gets aborted
            while (true)
            {
                infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex, [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger);
                if (infoItem[0].Item2.Equals("failover-aborted"))
                    break;
                ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for last failover to abort");
            }
            ClassicAssert.AreEqual("failover-aborted", infoItem[0].Item2);

            // Wait until replicate completes
            while (true)
            {
                infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex, [ReplicationInfoItem.RECOVER_STATUS], logger: context.logger);
                if (infoItem[0].Item2.Equals("NoRecovery"))
                    break;
                ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for replicate to complete");
            }

            // Issue failover again
            resp = context.clusterTestUtils.ClusterFailover(replicaIndex, "TAKEOVER", logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            // Wait until failover completes
            while (true)
            {
                infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex, [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger);
                if (infoItem[0].Item2.Equals("failover-completed"))
                    break;
                ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for last failover to complete");
            }
            ClassicAssert.AreEqual("failover-completed", infoItem[0].Item2);
        }

#if DEBUG
        [Test, Order(5)]
        public void ClusterCheckpointAcquireTest([Values] bool fastAofTruncate, [Values] bool onDemandCheckpoint)
        {
            try
            {
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Acquire_Checkpoint_Entry_Fail_Condition);

                var primaryIndex = 0;
                var replicaIndex = 1;
                var nodes_count = 2;
                context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, timeout: timeout, FastAofTruncate: fastAofTruncate, OnDemandCheckpoint: onDemandCheckpoint, CommitFrequencyMs: fastAofTruncate ? -1 : 0);
                context.CreateConnection();

                _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
                context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
                context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
                context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

                var keyLength = 32;
                var kvpairCount = 32;
                context.kvPairs = [];
                context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex, null);

                // Take a checkpoint to create an in-memory entry
                var primaryLastSaveTime = context.clusterTestUtils.LastSave(primaryIndex, logger: context.logger);
                context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, primaryLastSaveTime);
                context.clusterTestUtils.Checkpoint(primaryIndex, logger: context.logger);
                context.clusterTestUtils.WaitCheckpoint(primaryIndex, primaryLastSaveTime, logger: context.logger);

                // Try to attach to trigger checkpoint acquire condition
                var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
                context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);
                context.ValidateKVCollectionAgainstReplica(ref context.kvPairs, replicaIndex);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Acquire_Checkpoint_Entry_Fail_Condition);
            }
        }

        [Test, Order(7), CancelAfter(testTimeout)]
        public void ClusterReplicaAttachIntenseWrite(CancellationToken cancellationToken)
        {
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(
                nodes_count,
                disableObjects: false,
                enableAOF: true,
                timeout: timeout,
                OnDemandCheckpoint: true,
                FastAofTruncate: true,
                CommitFrequencyMs: -1,
                useAofNullDevice: true);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaIndex, primaryIndex, logger: context.logger);

            var keyLength = 32;
            var kvpairCount = 32;
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex, null);
            var primaryOffset1 = context.clusterTestUtils.GetReplicationOffset(primaryIndex, logger: context.logger);

            // Take a checkpoint to create an in-memory entry
            var primaryLastSaveTime = context.clusterTestUtils.LastSave(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, primaryLastSaveTime);
            context.clusterTestUtils.Checkpoint(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitCheckpoint(primaryIndex, primaryLastSaveTime, logger: context.logger);

            try
            {
                // Set wait condition
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Wait_After_Checkpoint_Acquisition);

                // Issue replicate
                var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, async: true, logger: context.logger);
                ClassicAssert.AreEqual("OK", resp);

                // Wait for replica to acquire previous checkpoint
                while (ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.Replication_Wait_After_Checkpoint_Acquisition))
                {
                    ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for exception reset signal");
                }

                context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex, null);
                var primaryOffset2 = context.clusterTestUtils.GetReplicationOffset(primaryIndex, logger: context.logger);
                ClassicAssert.Less(primaryOffset1[0], primaryOffset2[0]);

                // Take another checkpoin to truncate
                primaryLastSaveTime = context.clusterTestUtils.LastSave(primaryIndex, logger: context.logger);
                context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, primaryLastSaveTime);
                context.clusterTestUtils.Checkpoint(primaryIndex, logger: context.logger);
                context.clusterTestUtils.WaitCheckpoint(primaryIndex, primaryLastSaveTime, logger: context.logger);

                // Re-enable to signal replica to continue
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Wait_After_Checkpoint_Acquisition);

                // Wait for replica to take a new checkpoint after detecting the simulated data loss
                while (ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.Replication_Wait_After_Checkpoint_Acquisition))
                {
                    ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for exception reset signal");
                }

                // Re-enable to signal replica to continue
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Wait_After_Checkpoint_Acquisition);

                context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);
                context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Wait_After_Checkpoint_Acquisition);
            }
        }

        [Test, Order(8), CancelAfter(testTimeout)]
        public void ClusterFailedToAddAofSyncTask()
        {
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, timeout: timeout);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            var keyLength = 32;
            var kvpairCount = 32;
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex, null);
            var primaryOffset1 = context.clusterTestUtils.GetReplicationOffset(primaryIndex, logger: context.logger);

            // Take a checkpoint to create an in-memory entry
            var primaryLastSaveTime = context.clusterTestUtils.LastSave(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, primaryLastSaveTime);
            context.clusterTestUtils.Checkpoint(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitCheckpoint(primaryIndex, primaryLastSaveTime, logger: context.logger);

            var replicaId = context.clusterTestUtils.ClusterMyId(replicaIndex, logger: context.logger);
            var endpoint = context.clusterTestUtils.GetEndPoint(replicaIndex);
            try
            {
                // Set wait condition
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Failed_To_AddAofSyncTask_UnknownNode);

                var respReplicate = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
                var expected = $"Failed to create AOF sync task for {replicaId} with address {endpoint.Address} and port {endpoint.Port}";
                ClassicAssert.AreEqual(expected, respReplicate);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Failed_To_AddAofSyncTask_UnknownNode);
            }

            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);

            context.ValidateKVCollectionAgainstReplica(ref context.kvPairs, replicaIndex);
        }

        [Test, Order(9), CancelAfter(testTimeout)]
        public void ClusterReplicaSyncTimeoutTest()
        {
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;
            // Stop-and-wait 128 KiB transfer keeps one chunk in flight, so the timed-out chunk in the message is deterministic.
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, timeout: timeout, replicaSyncTimeout: 1,
                replicaDiskBasedSyncChunkSize: "128k", replicaDiskBasedSyncPipelineDepth: 1);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            var keyLength = 32;
            var kvpairCount = 32;
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex, null);
            var primaryOffset1 = context.clusterTestUtils.GetReplicationOffset(primaryIndex, logger: context.logger);

            // Take a checkpoint to create an in-memory entry
            var primaryLastSaveTime = context.clusterTestUtils.LastSave(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, primaryLastSaveTime);
            context.clusterTestUtils.Checkpoint(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitCheckpoint(primaryIndex, primaryLastSaveTime, logger: context.logger);

            try
            {
                // Set wait condition
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Timeout_On_Receive_Checkpoint);

                var respReplicate = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
                var expected = "Checkpoint acknowledgement timed out for STORE_INDEX [address:0,length:131072]";
                ClassicAssert.AreEqual(expected, respReplicate);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Timeout_On_Receive_Checkpoint);
            }

            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);

            context.ValidateKVCollectionAgainstReplica(ref context.kvPairs, replicaIndex);
        }

        [Test, Order(6), CancelAfter(testTimeout)]
        public void ClusterReplicaCheckpointRecoveryFailureAbortsSyncTest()
        {
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, timeout: timeout);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            var keyLength = 32;
            var kvpairCount = 32;
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex, null);

            // Take a checkpoint so the replica performs a disk-based full sync and recovers from the shipped token
            var primaryLastSaveTime = context.clusterTestUtils.LastSave(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, primaryLastSaveTime);
            context.clusterTestUtils.Checkpoint(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitCheckpoint(primaryIndex, primaryLastSaveTime, logger: context.logger);

            try
            {
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Fail_Replica_Checkpoint_Recovery);

                var respReplicate = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);

                // Recovery failed before applying any of the checkpoint, so the replica holds none of the primary's
                // data. Reporting success here is what lets a replica advertise the primary's replication offset
                // over an empty store, so the sync must fail and carry the underlying error.
                ClassicAssert.AreEqual(0, context.clusterTestUtils.DBSize(replicaIndex, logger: context.logger),
                    "recovery must have left the replica store empty for this scenario to be under test");

                Assert.That(respReplicate, Does.Contain(nameof(ExceptionInjectionType.Replication_Fail_Replica_Checkpoint_Recovery)),
                    "a failed replica checkpoint recovery must abort the sync and surface the underlying error");
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Fail_Replica_Checkpoint_Recovery);
            }
        }

        [Test, Order(6), CancelAfter(testTimeout)]
        public void ClusterReplicaUnreadableCheckpointAbortsSyncTest()
        {
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;

            // FailOnRecoveryError governs standalone startup, so leave it off: a replica must abort the sync on an
            // unreadable checkpoint regardless, rather than advertising the primary's offset over incomplete state.
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, timeout: timeout);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            var keyLength = 32;
            var kvpairCount = 32;
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex, null);

            // Take a checkpoint so the replica performs a disk-based full sync and recovers from the shipped token
            var primaryLastSaveTime = context.clusterTestUtils.LastSave(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, primaryLastSaveTime);
            context.clusterTestUtils.Checkpoint(primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitCheckpoint(primaryIndex, primaryLastSaveTime, logger: context.logger);

            try
            {
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Fail_Replica_Unreadable_Checkpoint);

                var respReplicate = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);

                // A checkpoint whose tokens are all unreadable recovers nothing, so continuing would leave the
                // replica advertising the primary's replication offset over an empty store.
                ClassicAssert.AreEqual(0, context.clusterTestUtils.DBSize(replicaIndex, logger: context.logger),
                    "recovery must have left the replica store empty for this scenario to be under test");

                Assert.That(respReplicate, Does.Contain(nameof(ExceptionInjectionType.Replication_Fail_Replica_Unreadable_Checkpoint)),
                    "an unreadable replica checkpoint must abort the sync rather than be treated as a fresh start");
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Fail_Replica_Unreadable_Checkpoint);
            }
        }
#endif

        [Test, Order(10), CancelAfter(60_000)]
        public async Task ClusterParallelFailoverOnDistinctShards(CancellationToken cancellationToken)
        {
            var nodes_count = 4;
            context.CreateInstances(
                nodes_count,
                disableObjects: false,
                enableAOF: true,
                timeout: timeout,
                OnDemandCheckpoint: true,
                FastAofTruncate: true,
                CommitFrequencyMs: -1,
                useAofNullDevice: true);
            context.CreateConnection();

            context.clusterTestUtils.SetConfigEpoch(0, 1);
            context.clusterTestUtils.SetConfigEpoch(1, 2);
            context.clusterTestUtils.SetConfigEpoch(2, 3);
            context.clusterTestUtils.SetConfigEpoch(3, 4);

            context.clusterTestUtils.AddSlotsRange(0, [(0, 8191)], logger: context.logger);
            context.clusterTestUtils.AddSlotsRange(1, [(8192, 16383)], logger: context.logger);

            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.Meet(0, 2, logger: context.logger);
            context.clusterTestUtils.Meet(0, 3, logger: context.logger);

            context.clusterTestUtils.WaitClusterNodesSync(0, 4, context.logger);

            context.clusterTestUtils.ClusterReplicate(2, 0, logger: context.logger);
            context.clusterTestUtils.ClusterReplicate(3, 1, logger: context.logger);

            context.clusterTestUtils.WaitClusterNodesSync(0, 4, context.logger);
            context.clusterTestUtils.WaitClusterNodesSync(1, 4, context.logger);
            context.clusterTestUtils.WaitClusterNodesSync(2, 4, context.logger);
            context.clusterTestUtils.WaitClusterNodesSync(3, 4, context.logger);

            Assert.That("OK" == context.clusterTestUtils.ClusterFailover(2));
            Assert.That("OK" == context.clusterTestUtils.ClusterFailover(3));

            context.clusterTestUtils.WaitForNoFailover(2);
            context.clusterTestUtils.WaitForNoFailover(3);

            for (var i = 0; i < 10; i++)
            {
                await Task.Delay(500).ConfigureAwait(false);
                var cluster = context.clusterTestUtils.ClusterNodes(3);
                var replicaWithHashSlots = cluster.Nodes.FirstOrDefault(x => x.IsReplica && x.Slots.Count > 0);
                if (replicaWithHashSlots != null)
                {
                    Assert.Fail($"There should be no replica with assigned hashslots.{context.clusterTestUtils.ClusterStatus([0, 1, 2, 3])}");
                }
            }
        }

        [Test, Order(11), CancelAfter(60_000)]
        public void ClusterMeetFromReplica(CancellationToken cancellationToken)
        {
            var nodes_count = 3;
            context.CreateInstances(
                nodes_count,
                disableObjects: false,
                enableAOF: true,
                timeout: timeout,
                OnDemandCheckpoint: true,
                FastAofTruncate: true,
                CommitFrequencyMs: -1,
                useAofNullDevice: true);
            context.CreateConnection();

            context.clusterTestUtils.SetConfigEpoch(0, 1);
            context.clusterTestUtils.SetConfigEpoch(1, 2);
            context.clusterTestUtils.SetConfigEpoch(2, 3);
            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitForConfigPropagation(1, [0, 1], null);

            context.clusterTestUtils.ClusterReplicate(1, 0, logger: context.logger);
            context.clusterTestUtils.WaitForConfigPropagation(1, [0, 1], null);

            context.clusterTestUtils.AddSlotsRange(0, [(0, 16383)], logger: context.logger);
            context.clusterTestUtils.WaitForConfigPropagation(0, [0, 1], null);

            context.clusterTestUtils.Meet(2, 1, logger: context.logger);
            context.clusterTestUtils.WaitForConfigPropagation(2, [0, 1, 2], null);

            for (int i = 0; i < nodes_count; i++)
            {
                Assert.That(nodes_count, Is.EqualTo(context.clusterTestUtils.ClusterNodes(i).Nodes.Count));
            }
        }

        [Test, Order(12)]
        [Category("REPLICATION")]
        public void ClusterDontKnowReplicaFailTest([Values] bool useReplicaOf)
        {
            var replica_count = 1;// Per primary
            var primary_count = 1;
            var nodes_count = primary_count + (primary_count * replica_count);
            ClassicAssert.IsTrue(primary_count > 0);
            context.CreateInstances(nodes_count, disableObjects: true, FastAofTruncate: false, OnDemandCheckpoint: false, CommitFrequencyMs: -1, enableAOF: true, useTLS: false, asyncReplay: false);
            context.CreateConnection(useTLS: false);

            var primaryNodeIndex = 0;
            var replicaNodeIndex = 1;
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.AddDelSlotsRange(0, [(0, 16383)], true, context.logger));
            context.clusterTestUtils.SetConfigEpoch(primaryNodeIndex, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaNodeIndex, 2, logger: context.logger);

            var primaryId = context.clusterTestUtils.ClusterMyId(primaryNodeIndex, logger: context.logger);
            string resp;
            if (!useReplicaOf)
            {
                resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex, primaryId, failEx: false, logger: context.logger);
                ClassicAssert.AreEqual($"ERR I don't know about node {primaryId}.", resp);
            }
            else
            {
                resp = context.clusterTestUtils.ReplicaOf(replicaNodeIndex, primaryNodeIndex, failEx: false, logger: context.logger);
                ClassicAssert.AreEqual($"ERR I don't know about node {context.clusterTestUtils.GetEndPoint(primaryNodeIndex)}.", resp);
            }
        }

        /// <summary>
        /// Build a single-endpoint configuration matching the servers these tests create.
        /// </summary>
        /// <param name="endPoint">Endpoint to connect to.</param>
        /// <param name="user">ACL user to authenticate as.</param>
        /// <param name="password">Password for <paramref name="user"/>.</param>
        static ConfigurationOptions GetNegativeTestConfig(IPEndPoint endPoint, string user, string password)
            => TestUtils.GetConfig(
                new EndPointCollection { endPoint },
                allowAdmin: true,
                disablePubSub: true,
                authUsername: user,
                authPassword: password);

        [Test, Order(13)]
        [Category("REPLICATION")]
        public void ClusterReplicateFails()
        {
            const string UserName = "temp-user";
            const string Password = "temp-password";

            const string ClusterUserName = "cluster-user";
            const string ClusterPassword = "cluster-password";

            // Setup a cluster (mimicking the style in which this bug was first found)
            ServerCredential clusterCreds = new(ClusterUserName, ClusterPassword, IsAdmin: true, UsedForClusterAuth: true, IsClearText: true);
            ServerCredential userCreds = new(UserName, Password, IsAdmin: true, UsedForClusterAuth: false, IsClearText: true);

            context.GenerateCredentials([userCreds, clusterCreds]);
            context.CreateInstances(2, disableObjects: true, disablePubSub: true, enableAOF: true, clusterCreds: clusterCreds, useAcl: true, FastAofTruncate: true, CommitFrequencyMs: -1, asyncReplay: false);
            var primaryEndpoint = (IPEndPoint)context.endpoints.First();
            var replicaEndpoint = (IPEndPoint)context.endpoints.Last();

            ClassicAssert.AreNotEqual(primaryEndpoint, replicaEndpoint, "Should have different endpoints for nodes");

            // Connect through the shared harness configuration rather than a hand-built connection
            // string: it trims the command map to match the pub/sub-disabled servers created above,
            // applies the suite's connect retry policy, and enables exception detail and client names
            // so a connect failure identifies the test and endpoint.
            using var primaryConnection = ConnectionMultiplexer.Connect(GetNegativeTestConfig(primaryEndpoint, UserName, Password));
            var primaryServer = primaryConnection.GetServer(primaryEndpoint);

            ClassicAssert.AreEqual("OK", (string)primaryServer.Execute("CLUSTER", ["ADDSLOTSRANGE", "0", "16383"], flags: CommandFlags.NoRedirect));
            ClassicAssert.AreEqual("OK", (string)primaryServer.Execute("CLUSTER", ["MEET", replicaEndpoint.Address.ToString(), replicaEndpoint.Port.ToString()], flags: CommandFlags.NoRedirect));

            using var replicaConnection = ConnectionMultiplexer.Connect(GetNegativeTestConfig(replicaEndpoint, UserName, Password));
            var replicaServer = replicaConnection.GetServer(replicaEndpoint);

            // Try to replicate from a server that doesn't exist
            var exc = Assert.Throws<RedisServerException>(() => replicaServer.Execute("CLUSTER", ["REPLICATE", Guid.NewGuid().ToString()], flags: CommandFlags.NoRedirect));
            ClassicAssert.IsTrue(exc.Message.StartsWith("ERR I don't know about node "));
        }

        [Test, Order(14), CancelAfter(testTimeout)]
        [Category("REPLICATION")]
        public async Task ClusterFailoverSucceedsDuringEnsureReplicationAsync(CancellationToken cancellationToken)
        {
            // Verify that EnsureReplication does not block an in-flight failover.
            // EnsureReplication polls for dropped replication sessions and attempts auto-resync.
            // Without the failover status guard, it could acquire a ReadRole lock that blocks
            // TakeOverAsPrimary from obtaining its ClusterFailover write lock, aborting the failover.
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;

            // Enable EnsureReplication by setting clusterReplicationReestablishmentTimeout to 1 second
            context.CreateInstances(nodes_count, disableObjects: true, enableAOF: true,
                timeout: timeout, clusterReplicationReestablishmentTimeout: 1);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Set up replication
            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);
            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            await context.clusterTestUtils.WaitForConnectedReplicaCountAsync(primaryIndex, 1, context.logger).ConfigureAwait(false);

            // Populate primary and wait for sync
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);

            // Issue failover — with EnsureReplication enabled (polling every 1s),
            // the guard should prevent it from interfering with the failover
            resp = context.clusterTestUtils.ClusterFailover(replicaIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            // Wait for failover to complete — without the guard this could hang or abort
            context.clusterTestUtils.WaitForFailoverCompleted(replicaIndex, context.logger);

            // The old primary should become a replica
            context.clusterTestUtils.WaitForReplicaRecovery(primaryIndex, context.logger);

            // Verify the new primary (formerly replica) is functional
            var role = context.clusterTestUtils.RoleCommand(replicaIndex, context.logger);
            ClassicAssert.AreEqual("master", role.Value);

            var oldPrimaryRole = context.clusterTestUtils.RoleCommand(primaryIndex, context.logger);
            ClassicAssert.AreEqual("slave", oldPrimaryRole.Value);

            // Verify last failover state
            var infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex,
                [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger);
            ClassicAssert.AreEqual("failover-completed", infoItem[0].Item2);
        }

        [Test, Order(15), CancelAfter(testTimeout)]
        [Category("REPLICATION")]
        public async Task ClusterEnsureReplicationWorksAfterFailoverAsync(CancellationToken cancellationToken)
        {
            // Verify that EnsureReplication still functions after a failover completes.
            // The failover guard should only suppress auto-resync during active failover states,
            // not after failover has completed or aborted.
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;

            // Enable EnsureReplication with a 1-second poll frequency
            context.CreateInstances(nodes_count, disableObjects: true, enableAOF: true,
                timeout: timeout, clusterReplicationReestablishmentTimeout: 1);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Set up replication
            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);
            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            await context.clusterTestUtils.WaitForConnectedReplicaCountAsync(primaryIndex, 1, context.logger).ConfigureAwait(false);

            // Populate primary data and sync
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);

            // Run failover
            resp = context.clusterTestUtils.ClusterFailover(replicaIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);
            context.clusterTestUtils.WaitForFailoverCompleted(replicaIndex, context.logger);

            // Old primary should now be a replica of the new primary
            context.clusterTestUtils.WaitForReplicaRecovery(primaryIndex, context.logger);

            // Verify last_failover_state is "failover-completed" — this should NOT suppress EnsureReplication
            var infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex,
                [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger);
            ClassicAssert.AreEqual("failover-completed", infoItem[0].Item2);

            // Verify replication is working in the new topology
            // The old primary (index 0) is now a replica of the new primary (index 1)
            // Write to new primary and verify it replicates to old primary (now replica)
            var slotMap = new int[16384];
            for (var i = 0; i < 16384; i++)
                slotMap[i] = replicaIndex;

            var newKvPairs = new Dictionary<string, int>();
            context.PopulatePrimary(ref newKvPairs, keyLength: 32, kvpairCount: 8, replicaIndex, slotMap: slotMap);
            context.clusterTestUtils.WaitForReplicaAofSync(replicaIndex, primaryIndex, context.logger);
            context.ValidateKVCollectionAgainstReplica(ref newKvPairs, primaryIndex);
        }

#if DEBUG
        [Test, Order(16), CancelAfter(testTimeout)]
        [Category("REPLICATION")]
        public async Task ClusterFailoverResetsPrimaryOnTakeOverFailureAsync(CancellationToken cancellationToken)
        {
            // Verify that when TakeOverAsPrimary fails after PauseWritesAndWaitForSync
            // has already sent failstopwrites to the primary, the primary is reset back
            // to its original state (owns slots, is a primary).
            //
            // Without the reset in BeginAsyncReplicaFailover's finally block, the primary
            // would have given up its slots (via TryStopWrites) but the replica never
            // claimed them, leaving the cluster in an incoherent state.
            var primaryIndex = 0;
            var replicaIndex = 1;
            var nodes_count = 2;

            context.CreateInstances(nodes_count, disableObjects: true, enableAOF: true, timeout: timeout);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Set up replication
            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);
            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            await context.clusterTestUtils.WaitForConnectedReplicaCountAsync(primaryIndex, 1, context.logger).ConfigureAwait(false);

            // Populate data and sync
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);

            // Verify primary owns all slots before failover
            var slotsBefore = context.clusterTestUtils.GetOwnedSlotsFromNode(primaryIndex, context.logger);
            ClassicAssert.AreEqual(16384, slotsBefore.Count, "Primary should own all slots before failover");

            try
            {
                // Enable exception injection to make TakeOverAsPrimary fail.
                // This simulates the scenario where PauseWritesAndWaitForSync succeeds
                // (failstopwrites sent to primary, primary gives up slots) but the
                // subsequent TakeOverAsPrimary fails (e.g., due to lock contention from
                // EnsureReplication holding the ReadRole lock).
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Failover_Fail_TakeOverAsPrimary);

                // Issue DEFAULT failover — this will:
                // 1. Send failstopwrites to primary (primary gives up slots)
                // 2. Wait for sync
                // 3. TakeOverAsPrimary — FAILS due to injected exception
                // 4. finally block sends failstopwrites([]) to reset primary
                resp = context.clusterTestUtils.ClusterFailover(replicaIndex, logger: context.logger);
                ClassicAssert.AreEqual("OK", resp);

                // Wait for failover to be aborted
                while (true)
                {
                    var infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex,
                        [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger);
                    if (infoItem[0].Item2.Equals("failover-aborted"))
                        break;
                    ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for failover to abort");
                }
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Failover_Fail_TakeOverAsPrimary);
            }

            // Verify primary has been reset: it should own all slots again
            // Without the reset fix, the primary would have 0 slots here.
            while (true)
            {
                var slotsAfter = context.clusterTestUtils.GetOwnedSlotsFromNode(primaryIndex, context.logger);
                if (slotsAfter.Count == 16384)
                    break;
                ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: $"Waiting for primary to reclaim slots (current: {slotsAfter.Count})");
            }

            // Verify primary is still a primary
            var role = context.clusterTestUtils.RoleCommand(primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("master", role.Value, "Primary should be reset back to master role");

            // Verify replica is still a replica (failover was aborted)
            role = context.clusterTestUtils.RoleCommand(replicaIndex, logger: context.logger);
            ClassicAssert.AreEqual("slave", role.Value, "Replica should remain a slave after aborted failover");

            // Verify data is still accessible from the primary
            context.ValidateKVCollectionAgainstReplica(ref context.kvPairs, primaryIndex);
        }

        [Test, Order(16), CancelAfter(testTimeout)]
        [Category("REPLICATION")]
        public async Task ClusterFailoverAbortDuringSyncResetsPrimaryAsync([Values] bool dropPrimaryConnection, CancellationToken cancellationToken)
        {
            // An aborted replica failover must restore the primary it already demoted with FAILSTOPWRITES, even
            // when the connection used for FAILSTOPWRITES is lost before the abort.
            var primaryIndex = 0;
            var replicaIndex = 1;

            context.CreateInstances(2, disableObjects: true, enableAOF: true, timeout: timeout);
            context.CreateConnection();
            var primaryEndpoint = context.clusterTestUtils.GetEndPoint(primaryIndex);

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);
            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            await context.clusterTestUtils.WaitForConnectedReplicaCountAsync(primaryIndex, 1, context.logger).ConfigureAwait(false);

            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);
            ClassicAssert.AreEqual(16384, context.clusterTestUtils.GetOwnedSlotsFromNode(primaryIndex, context.logger).Count);

            // Sessions opened on the primary after this point belong to the failover
            var maxSessionIdBeforeFailover = GetClientSessions(primaryEndpoint).Max(s => s.id);

            const ExceptionInjectionType injection = ExceptionInjectionType.Failover_Pause_Waiting_For_Sync;
            var parkingSuspended = false;
            ExceptionInjectionHelper.EnableException(injection);
            try
            {
                resp = context.clusterTestUtils.ClusterFailover(replicaIndex, logger: context.logger);
                ClassicAssert.AreEqual("OK", resp);

                // The replica parks after the primary has acknowledged FAILSTOPWRITES
                await ExceptionInjectionHelper.WaitOnClearAsync(injection).WaitAsync(cancellationToken).ConfigureAwait(false);
                ClassicAssert.AreEqual("slave", context.clusterTestUtils.RoleCommand(primaryIndex, logger: context.logger).Value,
                    "FAILSTOPWRITES should have demoted the primary");

                if (dropPrimaryConnection)
                {
                    // Gossip identifies the new failover connection as a cluster peer, not a normal client.
                    var failoverSessions = GetClientSessions(primaryEndpoint)
                        .Where(s => s.id > maxSessionIdBeforeFailover)
                        .Select(s => s.id)
                        .ToArray();
                    ClassicAssert.IsNotEmpty(failoverSessions, "Expected the replica's failover connection on the primary");
                    foreach (var id in failoverSessions)
                        _ = context.clusterTestUtils.Execute(primaryEndpoint, "CLIENT", ["KILL", "ID", id], logger: context.logger);

                    while (GetClientSessions(primaryEndpoint).Any(s => failoverSessions.Contains(s.id)))
                        ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for failover connection to close");

                    // Let the replica-side client observe the close
                    await Task.Delay(500, cancellationToken).ConfigureAwait(false);
                }

                resp = context.clusterTestUtils.ClusterFailover(replicaIndex, "ABORT", logger: context.logger);
                ClassicAssert.AreEqual("OK", resp);

                // Release the parked failover so it observes the abort and rolls back
                ExceptionInjectionHelper.SuspendParking();
                parkingSuspended = true;
                ExceptionInjectionHelper.DisableException(injection);

                while (true)
                {
                    var infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex,
                        [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger);
                    if (infoItem[0].Item2.Equals("failover-aborted"))
                        break;
                    ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for failover to abort");
                }
            }
            finally
            {
                if (!parkingSuspended)
                    ExceptionInjectionHelper.SuspendParking();
                ExceptionInjectionHelper.DisableException(injection);
                ExceptionInjectionHelper.ResumeParking();
            }

            // Allow gossip to settle slot ownership after the reset
            string primaryRole = null, replicaRole = null;
            var primarySlots = 0;
            var settleDeadline = DateTime.UtcNow.AddSeconds(10);
            while (true)
            {
                primaryRole = context.clusterTestUtils.RoleCommand(primaryIndex, logger: context.logger).Value;
                replicaRole = context.clusterTestUtils.RoleCommand(replicaIndex, logger: context.logger).Value;
                primarySlots = context.clusterTestUtils.GetOwnedSlotsFromNode(primaryIndex, context.logger).Count;
                if ((primaryRole == "master" && primarySlots == 16384) || DateTime.UtcNow > settleDeadline)
                    break;
                ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for primary to be restored");
            }
            context.logger?.LogInformation("After aborted failover: primary role={primaryRole} slots={primarySlots}, replica role={replicaRole}",
                primaryRole, primarySlots, replicaRole);

            ClassicAssert.AreEqual("slave", replicaRole, "Replica should remain a replica after the aborted failover");
            ClassicAssert.AreEqual("master", primaryRole,
                $"Primary should be reset to master after the aborted failover (dropPrimaryConnection={dropPrimaryConnection})");
            ClassicAssert.AreEqual(16384, primarySlots, "Primary should reclaim its slots after the aborted failover");

            List<(long id, string flags)> GetClientSessions(IPEndPoint endPoint)
            {
                var list = (string)context.clusterTestUtils.Execute(endPoint, "CLIENT", ["LIST"], logger: context.logger);
                var sessions = new List<(long id, string flags)>();
                foreach (var line in list.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    var fields = line.Split(' ').Select(f => f.Split('=', 2)).Where(kv => kv.Length == 2).ToDictionary(kv => kv[0], kv => kv[1]);
                    sessions.Add((long.Parse(fields["id"]), fields.GetValueOrDefault("flags")));
                }
                return sessions;
            }
        }

        [Test, Order(16), CancelAfter(testTimeout)]
        [Category("REPLICATION")]
        public void ClusterFailoverDefaultWithTimeoutCompletes(CancellationToken cancellationToken)
        {
            var primaryIndex = 0;
            var replicaIndex = 1;

            context.CreateInstances(2, disableObjects: true, enableAOF: true, timeout: timeout);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);
            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);

            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);

            // Coordinated failover with an explicit TIMEOUT
            resp = (string)context.clusterTestUtils.Execute(context.clusterTestUtils.GetEndPoint(replicaIndex), "CLUSTER", ["FAILOVER", "TIMEOUT", 30], logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            while (true)
            {
                var infoItem = context.clusterTestUtils.GetReplicationInfo(replicaIndex,
                    [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger);
                if (infoItem[0].Item2.Equals("failover-completed"))
                    break;
                ClassicAssert.AreNotEqual("failover-aborted", infoItem[0].Item2, "Failover with TIMEOUT should not abort");
                ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for failover to complete");
            }

            ClassicAssert.AreEqual("master", context.clusterTestUtils.RoleCommand(replicaIndex, logger: context.logger).Value);
        }

        [Test, Order(16), CancelAfter(testTimeout)]
        [Category("REPLICATION")]
        public void ClusterFailoverAbortsWhenReplicationStreamIsLost(CancellationToken cancellationToken)
        {
#if !DEBUG
            Assert.Ignore($"Depends on {nameof(ExceptionInjectionHelper)}, which is disabled in non-Debug builds");
#endif
            var primaryIndex = 0;
            var replicaIndex = 1;

            context.CreateInstances(2, disableObjects: true, enableAOF: true, timeout: timeout);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);
            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);

            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);

            // Kill the primary's AOF sync task so the replica falls behind with no stream to catch up from
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Aof_Sync_Task_Consume);
            try
            {
                context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
                while (context.clusterTestUtils.GetReplicationInfo(primaryIndex, [ReplicationInfoItem.CONNECTED_REPLICAS], logger: context.logger)[0].Item2 != "0")
                    ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for the replication stream to drop");
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Aof_Sync_Task_Consume);
            }

            // The failover timeout is longer than the test, so only the liveness check can end the wait for sync
            var start = DateTime.UtcNow;
            resp = (string)context.clusterTestUtils.Execute(context.clusterTestUtils.GetEndPoint(replicaIndex), "CLUSTER", ["FAILOVER", "TIMEOUT", 600], logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            while (true)
            {
                var state = context.clusterTestUtils.GetReplicationInfo(replicaIndex,
                    [ReplicationInfoItem.LAST_FAILOVER_STATE], logger: context.logger)[0].Item2;
                if (state.Equals("failover-aborted"))
                    break;
                ClassicAssert.AreNotEqual("failover-completed", state, "Failover must not complete while the replica is behind");
                ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for failover to abort");
            }
            var elapsed = DateTime.UtcNow - start;
            ClassicAssert.Less(elapsed, TimeSpan.FromSeconds(timeout), "Failover should abort on the lost stream before the cluster timeout");

            ClassicAssert.AreEqual("slave", context.clusterTestUtils.RoleCommand(replicaIndex, logger: context.logger).Value);
            ClassicAssert.AreEqual("master", context.clusterTestUtils.RoleCommand(primaryIndex, logger: context.logger).Value,
                "The primary should be reset after the aborted failover");
        }

        [Test, Order(17), CancelAfter(testTimeout)]
        [Category("CLUSTER")]
        public void ClusterGossipSurvivesFailedRound()
        {
            const int nodeCount = 3;
            List<(int, int)>[] ranges = [[(0, 5460)], [(5461, 10921)], [(10922, 16383)]];

            context.CreateInstances(nodeCount, timeout: timeout);
            context.CreateConnection();

            // Introduce the nodes to each other. This runs on the meet task rather than the main gossip loop,
            // so it still completes while the loop below is failing.
            for (var i = 0; i < nodeCount; i++)
                context.clusterTestUtils.SetConfigEpoch(i, i + 1, logger: context.logger);
            for (var i = 1; i < nodeCount; i++)
            {
                context.clusterTestUtils.Meet(0, i, logger: context.logger);
                context.clusterTestUtils.WaitUntilNodeIsKnown(0, i, logger: context.logger);
            }
            for (var i = 0; i < nodeCount; i++)
                context.clusterTestUtils.WaitClusterNodesSync(i, nodeCount, context.logger);

            // Fail a round on every node's gossip loop. Nothing restarts that loop, so a round that is allowed
            // to terminate it leaves the node silent for the rest of the process.
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Cluster_Gossip_Round_Fail);
            try
            {
                // Longer than the gossip interval, so every node has run at least one failing round.
                Thread.Sleep(TimeSpan.FromSeconds(7));
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Cluster_Gossip_Round_Fail);
            }

            // Nothing is failing any more, so the assignment made now has to reach every node.
            for (var i = 0; i < nodeCount; i++)
                _ = context.clusterTestUtils.AddDelSlotsRange(i, ranges[i], addslot: true, logger: context.logger);

            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (true)
            {
                var pending = -1;
                for (var i = 0; i < nodeCount; i++)
                {
                    var slots = context.clusterTestUtils.ClusterSlots(i, context.logger);
                    if (slots == null || slots.Count != nodeCount)
                    {
                        pending = i;
                        break;
                    }
                }

                if (pending < 0)
                    break;

                ClassicAssert.Less(DateTime.UtcNow, deadline,
                    $"node {pending} never converged after a gossip round failed");
                Thread.Sleep(100);
            }
        }
#endif
    }
}