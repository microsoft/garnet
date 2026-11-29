// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Threading.Tasks;
using Garnet.server;
using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// Tests that a key deleted by DELIFGREATER, DELIFEQ or DELEX stays deleted after recovery when its record was flushed before the delete.
    /// </summary>
    /// <remarks>
    /// These commands delete a key through an RMW that asks to expire its record, with nothing to replace it. Tsavorite deletes such a record
    /// in place, tombstoning it in memory and removing it from its hash chain, only if no flush can have written it: only if it is at or above
    /// ReadOnlyAddress. A flushed record keeps an image on disk that reads as live, so it stays in its chain behind a new tombstone record.
    /// Were it deleted in place instead, recovery from a log-only checkpoint, which rebuilds the hash index from the log written since the
    /// last full checkpoint, would point the key at that image and bring the key back with its old value.
    /// <para>The test writes filler keys after the key, so the key's record is on an earlier page than any later flush starts on. A partial
    /// flush rewrites the whole sector holding FlushedUntilAddress from memory, which would overwrite a stale image in that sector and hide
    /// the problem.</para>
    /// </remarks>
    [TestFixture]
    public class ConditionalDeleteRecoveryTests : TestBase
    {
        /// <summary>The key that is deleted.</summary>
        const string Key = "key";

        /// <summary>The key's value before the delete.</summary>
        const string Value = "old";

        /// <summary>The log's memory size: many of its pages, so that nothing the test writes is evicted.</summary>
        const string MemorySize = "256k";

        /// <summary>The log's page size: small, so that a few filler keys fill the key's page.</summary>
        const string PageSize = "4k";

        /// <summary>The server under test; recovery replaces it.</summary>
        GarnetServer server;

        [SetUp]
        public void Setup() => TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            server = null;
            TestUtils.OnTearDown();
        }

        /// <summary>The name of the filler key numbered <paramref name="index"/>.</summary>
        static string FillerKey(int index) => $"filler:{index}";

        /// <summary>
        /// A conditional delete of a key whose record was flushed while still in memory must leave the key deleted through recovery from a
        /// log-only checkpoint.
        /// </summary>
        /// <param name="command">The conditional delete, whose condition holds.</param>
        [Test]
        public async Task FlushedKeyStaysDeletedAfterRecovery([Values("DELIFGREATER", "DELIFEQ", "DELEX")] string command)
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, memorySize: MemorySize, pageSize: PageSize);
            server.Start();
            var storeWrapper = server.Provider.StoreWrapper;
            var store = storeWrapper.store;

            // The first checkpoint is full. Recovery from a later log-only checkpoint loads its hash index and replays the log written since.
            Assert.That(await storeWrapper.TakeCheckpointAsync(background: false), Is.EqualTo(CheckpointStatus.Success));
            var fullCheckpointTail = storeWrapper.DefaultDatabase.LastSaveStoreTailAddress;

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // Write the key, with an ETag for DELIFGREATER, then fillers until the log's tail leaves the key's page.
                if (command == "DELIFGREATER")
                    Assert.That((long)db.Execute("SETWITHETAG", Key, Value), Is.EqualTo(1));
                else
                    Assert.That(db.StringSet(Key, Value), Is.True);
                var keyPage = store.hlogBase.GetPage(store.Log.TailAddress - 1);
                var fillerCount = 0;
                do
                {
                    Assert.That(db.StringSet(FillerKey(fillerCount), fillerCount), Is.True);
                    fillerCount++;
                }
                while (store.hlogBase.GetPage(store.Log.TailAddress) == keyPage);

                // Flush both pages, keeping them in memory, so the key's record is read-only and its image on disk reads as live.
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

                // The condition holds, so the command deletes the key.
                var deleted = command switch
                {
                    "DELIFGREATER" => db.Execute("DELIFGREATER", Key, 2),
                    "DELIFEQ" => db.Execute("DELIFEQ", Key, Value),
                    _ => db.Execute("DELEX", Key, "IFEQ", Value),
                };
                Assert.That((long)deleted, Is.EqualTo(1));
                Assert.That(db.KeyExists(Key), Is.False);
            }

            // Little log was written since the full checkpoint, so this one is log-only, as Garnet takes between full ones.
            Assert.That(await storeWrapper.TakeCheckpointAsync(background: false), Is.EqualTo(CheckpointStatus.Success));
            Assert.That(storeWrapper.DefaultDatabase.LastSaveStoreTailAddress, Is.EqualTo(fullCheckpointTail), "The second checkpoint must be log-only.");

            // Recover into a new server over the same files.
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, memorySize: MemorySize, pageSize: PageSize);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var value = db.StringGet(Key);
                Assert.That(value.IsNull, Is.True, $"The deleted key was recovered with value {value}.");
                Assert.That((long)db.StringGet(FillerKey(0)), Is.EqualTo(0));
            }
        }
    }
}