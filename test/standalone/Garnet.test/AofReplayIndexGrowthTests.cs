// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// Verifies that AOF replay grows the hash index as live traffic would, rather than replaying every key into the
    /// index size the server starts with.
    /// </summary>
    /// <remarks>
    /// A restart without a checkpoint starts the index at IndexMemorySize, however far the index grew before it, and the
    /// index auto-grow task starts only after recovery. The keys here are written into a large index so that the live
    /// phase needs no growth, and are then replayed into a small one: 16384 main buckets of 7 entries, plus the 8 MiB floor
    /// of its overflow ceiling (131072 buckets). Keys that share a bucket and tag share an entry, so filling it takes
    /// about 1.4 million of these keys.
    /// </remarks>
    [TestFixture]
    public class AofReplayIndexGrowthTests : TestBase
    {
        const int KeyCount = 2_000_000;
        const int BatchSize = 10_000;
        const string LiveIndexSize = "64m";
        const string ReplayIndexSize = "1m";
        const long ReplayIndexBuckets = (1 << 20) / 64;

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

        GarnetServer CreateServer(bool tryRecover, string indexSize, string indexMaxSize, int replayTaskCount, bool failOnRecoveryError = false)
            => TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, commitFrequencyMs: -1, tryRecover: tryRecover, indexSize: indexSize,
                indexMaxSize: indexMaxSize, replayTaskCount: replayTaskCount, failOnRecoveryError: failOnRecoveryError);

        static string Key(int i) => $"k:{i}";

        void WriteKeysAndRestart(int replayTaskCount)
        {
            server = CreateServer(tryRecover: false, LiveIndexSize, indexMaxSize: default, replayTaskCount);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                var batch = new KeyValuePair<RedisKey, RedisValue>[BatchSize];
                for (var start = 0; start < KeyCount; start += BatchSize)
                {
                    for (var i = 0; i < BatchSize; i++)
                        batch[i] = new(Key(start + i), "1");
                    ClassicAssert.IsTrue(db.StringSet(batch));
                }

                _ = db.Execute("COMMITAOF");
            }

            // Restart without a checkpoint, so every key is recovered by AOF replay.
            server.Dispose(false);
        }

        [Test]
        public void ReplayGrowsIndexUpToMaxSize([Values(1, 2)] int replayTaskCount)
        {
            WriteKeysAndRestart(replayTaskCount);

            server = CreateServer(tryRecover: true, ReplayIndexSize, indexMaxSize: LiveIndexSize, replayTaskCount);
            server.Start();

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            ClassicAssert.AreEqual(KeyCount, redis.GetServer(TestUtils.EndPoint).DatabaseSize(), "Every key must survive replay");
            ClassicAssert.Greater(server.Provider.StoreWrapper.store.IndexSize, ReplayIndexBuckets, "Replay must grow the index");

            var db = redis.GetDatabase(0);
            foreach (var i in new[] { 0, KeyCount / 2, KeyCount - 1 })
                ClassicAssert.AreEqual("1", (string)db.StringGet(Key(i)));
        }

        [Test]
        public void ReplayOverflowAtMaxSizeFailsRecovery([Values(1, 2)] int replayTaskCount)
        {
            WriteKeysAndRestart(replayTaskCount);

            // Without IndexMaxMemorySize the index cannot grow, so replay exhausts the overflow ceiling and the error must
            // reach FailOnRecoveryError on every replay path.
            server = CreateServer(tryRecover: true, ReplayIndexSize, indexMaxSize: default, replayTaskCount, failOnRecoveryError: true);
            var ex = Assert.Catch<Exception>(() => server.Start());
            StringAssert.Contains("is full", ex.ToString());
        }
    }
}