// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.IO;
using System.Text;
using Garnet.cluster;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;

namespace Garnet.test.cluster
{
    [TestFixture]
    public class RangeIndexFileDataSinkTests : TestBase
    {
        RangeIndexManager manager;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            manager = new RangeIndexManager(
                Path.Combine(TestUtils.MethodTestDir, "log", "rangeindex"),
                Path.Combine(TestUtils.MethodTestDir, "checkpoints"));
        }

        [TearDown]
        public void TearDown()
        {
            manager?.Dispose();
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            TestUtils.OnTearDown();
        }

        [Test]
        public void InvalidHashRejectedBeforeCreatingFiles(
            [Values("../", "..\\", "C:\\", "\\\\host\\share\\", "g", "aaaaaaaaaaaaaaaag", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaag", "\0", "\u00ff")] string prefix,
            [Values] bool flush)
        {
            var type = flush ? CheckpointFileType.STORE_RANGEINDEX_FLUSH : CheckpointFileType.STORE_RANGEINDEX_SNAPSHOT;
            var metadata = CreateMetadata(prefix.PadRight(RangeIndexFileDataSource.KeyHashLength, 'a'), flush);
            var entries = Directory.GetFileSystemEntries(TestUtils.MethodTestDir, "*", SearchOption.AllDirectories);

            var exception = Assert.Throws<GarnetException>(() =>
            {
                using var sink = RangeIndexFileDataSink.FromMetadata(type, Guid.NewGuid(), metadata, manager);
            });

            Assert.That(exception.Message, Does.Contain("key hash"));
            Assert.That(Directory.GetFileSystemEntries(TestUtils.MethodTestDir, "*", SearchOption.AllDirectories),
                Is.EquivalentTo(entries));
        }

        [Test]
        public void TraversalHashDoesNotTruncateExistingFile([Values("../", "..\\")] string prefix, [Values] bool flush)
        {
            var type = flush ? CheckpointFileType.STORE_RANGEINDEX_FLUSH : CheckpointFileType.STORE_RANGEINDEX_SNAPSHOT;
            var token = Guid.NewGuid();
            var hash = prefix.PadRight(RangeIndexFileDataSource.KeyHashLength, 'a');
            var path = Path.GetFullPath(flush ? manager.LogFlushPath(hash, 123) : manager.CheckpointSnapshotPath(hash, token));
            Directory.CreateDirectory(Path.GetDirectoryName(path));
            var contents = "existing snapshot"u8.ToArray();
            File.WriteAllBytes(path, contents);

            Assert.Throws<GarnetException>(() =>
            {
                using var sink = RangeIndexFileDataSink.FromMetadata(type, token, CreateMetadata(hash, flush), manager);
            });

            Assert.That(File.ReadAllBytes(path), Is.EqualTo(contents));
        }

        [Test]
        public void HexadecimalHashReceivesFile(
            [Values("0123456789abcdef0123456789abcdef", "0123456789ABCDEF0123456789ABCDEF", "0123456789abcdef0123456789ABCDEF")] string hash,
            [Values] bool flush)
        {
            var type = flush ? CheckpointFileType.STORE_RANGEINDEX_FLUSH : CheckpointFileType.STORE_RANGEINDEX_SNAPSHOT;
            var token = Guid.NewGuid();
            var path = flush ? manager.LogFlushPath(hash, 123) : manager.CheckpointSnapshotPath(hash, token);
            var contents = "snapshot data"u8.ToArray();

            using (var sink = RangeIndexFileDataSink.FromMetadata(type, token, CreateMetadata(hash, flush), manager))
            {
                sink.WriteChunk(0, contents.AsSpan(0, 4));
                sink.WriteChunk(4, contents.AsSpan(4));
                sink.Complete();
            }

            Assert.That(File.ReadAllBytes(path), Is.EqualTo(contents));
        }

        private static byte[] CreateMetadata(string hash, bool flush)
        {
            var metadata = new byte[flush ? RangeIndexFileDataSource.FlushMetadataLength : RangeIndexFileDataSource.KeyHashLength];
            Encoding.Latin1.GetBytes(hash, metadata);
            if (flush)
                BinaryPrimitives.WriteInt64LittleEndian(metadata.AsSpan(RangeIndexFileDataSource.KeyHashLength), 123);
            return metadata;
        }
    }
}