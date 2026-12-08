// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test
{
    [TestFixture]
    public class IndexGrowthTests : TestBase
    {
        GarnetServer server;
        private int indexResizeTaskDelaySeconds = 5;
        private int indexResizeWaitCycles = 2;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        [Test]
        public void IndexGrowthTest()
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, lowMemory: true, indexSize: "64", indexMaxSize: "128", indexResizeFrequencySecs: indexResizeTaskDelaySeconds);
            server.Start();

            var store = server.Provider.StoreWrapper.store;

            RedisKey[] keys = ["abcdkey", "bcdekey", "cdefkey", "defgkey", "efghkey", "fghikey", "ghijkey", "hijkkey"];
            RedisValue[] values = ["abcdval", "bcdeval", "cdefval", "defgval", "efghval", "fghival", "ghijval", "hijkval"];

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(0, store.OverflowBucketAllocations);
                ClassicAssert.AreEqual(1, store.IndexSize);

                for (int i = 0; i < keys.Length; i++)
                {
                    db.StringSet(keys[i], values[i]);
                }

                ClassicAssert.AreEqual(values[0], db.StringGet(keys[0]).ToString());
                ClassicAssert.AreEqual(1, store.OverflowBucketAllocations);

                // Wait for the resizing to happen
                for (int waitCycles = 0; waitCycles < indexResizeWaitCycles; waitCycles++)
                {
                    Thread.Sleep(TimeSpan.FromSeconds(indexResizeTaskDelaySeconds));
                    if (store.IndexSize > 1) break;
                }

                ClassicAssert.AreEqual(2, store.IndexSize);
                // Check if entry created before resizing is still accessible.
                ClassicAssert.AreEqual(values[0], db.StringGet(keys[0]).ToString());
            }
        }

        [Test]
        public void NonDefaultDatabaseIndexGrowthTest()
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, lowMemory: true, indexSize: "64", indexMaxSize: "128", indexResizeFrequencySecs: 1);
            server.Start();

            RedisKey[] keys = ["abcdkey", "bcdekey", "cdefkey", "defgkey", "efghkey", "fghikey", "ghijkey", "hijkkey"];
            RedisValue[] values = ["abcdval", "bcdeval", "cdefval", "defgval", "efghval", "fghival", "ghijval", "hijkval"];

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(1);
            for (var i = 0; i < keys.Length; i++)
                db.StringSet(keys[i], values[i]);

            ClassicAssert.IsTrue(server.Provider.StoreWrapper.TryGetDatabase(1, out var garnetDb1));
            var store = garnetDb1.Store;
            ClassicAssert.AreEqual(1, store.IndexSize);
            ClassicAssert.AreEqual(1, store.OverflowBucketAllocations);

            // The auto-grow task checks every second
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (store.IndexSize == 1 && DateTime.UtcNow < deadline)
                Thread.Sleep(100);

            ClassicAssert.AreEqual(2, store.IndexSize, "The index of DB 1 must grow");
            ClassicAssert.AreEqual(values[0], db.StringGet(keys[0]).ToString());
        }

        [Test]
        public void ObjectStoreIndexGrowthTest()
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, lowMemory: true, indexSize: "64", indexMaxSize: "128", indexResizeFrequencySecs: indexResizeTaskDelaySeconds);
            server.Start();

            var store = server.Provider.StoreWrapper.store;

            RedisKey[] keys = ["abcdkey", "bcdekey", "cdefkey", "defgkey", "efghkey", "fghikey", "ghijkey", "hijkkey"];
            RedisValue[] values = ["abcdval", "bcdeval", "cdefval", "defgval", "efghval", "fghival", "ghijval", "hijkval"];

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(0, store.OverflowBucketAllocations);
                ClassicAssert.AreEqual(1, store.IndexSize);

                for (int i = 0; i < keys.Length; i++)
                {
                    db.SetAdd(keys[i], values[i]);
                }

                VerifyObjectStoreSetMembers(db, keys, values);
                ClassicAssert.AreEqual(1, store.OverflowBucketAllocations);

                // Wait for the resizing to happen
                for (int waitCycles = 0; waitCycles < indexResizeWaitCycles; waitCycles++)
                {
                    Thread.Sleep(TimeSpan.FromSeconds(indexResizeTaskDelaySeconds));
                    if (store.IndexSize > 1) break;
                }

                ClassicAssert.AreEqual(2, store.IndexSize);
                VerifyObjectStoreSetMembers(db, keys, values);
            }
        }

        private static void VerifyObjectStoreSetMembers(IDatabase db, RedisKey[] keys, RedisValue[] values)
        {
            for (int i = 0; i < keys.Length; i++)
            {
                var members = db.SetMembers(keys[i]);
                ClassicAssert.AreEqual(1, members.Length, $"key {keys[i]}");
                ClassicAssert.AreEqual(values[i], members[0].ToString());
            }
        }

        [Test]
        public void IndexGrowthTestWithDiskReadAndCheckpoint()
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, lowMemory: true, indexSize: "512", indexMaxSize: "1k", indexResizeFrequencySecs: indexResizeTaskDelaySeconds);
            server.Start();

            var store = server.Provider.StoreWrapper.store;

            RedisKey[] keys = ["abcdkey", "bcdekey", "cdefkey", "defgkey", "efghkey", "fghikey", "ghijkey", "hijkkey"];
            RedisValue[] values = ["abcdval", "bcdeval", "cdefval", "defgval", "efghval", "fghival", "ghijval", "hijkval"];

            Random rnd = new Random(42);
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(8, store.IndexSize);

                for (int i = 0; i < keys.Length; i++)
                    db.StringSet(keys[i], values[i]);

                ClassicAssert.AreEqual(values[0], db.StringGet(keys[0]).ToString());

                // Add lot more entries to push earlier keys to disk as server is started with low memory
                for (int i = 0; i < 1000; i++)
                {
                    var randkey = "rand" + rnd.Next(1_000_000);
                    db.StringSet(randkey, "randval");
                }

                // Verify that the earlier keys are still accessible
                ClassicAssert.AreEqual(values[0], db.StringGet(keys[0]).ToString());

                //Wait for the resizing to happen
                for (int waitCycles = 0; waitCycles < indexResizeWaitCycles; waitCycles++)
                {
                    Thread.Sleep(TimeSpan.FromSeconds(indexResizeTaskDelaySeconds));
                    if (store.IndexSize > 8) break;
                }

                ClassicAssert.AreEqual(16, store.IndexSize);

                // Check if entry created before resizing is still accessible.
                ClassicAssert.AreEqual(values[0], db.StringGet(keys[0]).ToString());

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks) Thread.Sleep(10);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, lowMemory: true, indexSize: "512", indexMaxSize: "1k");
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                // Verify that entry created before checkpoint is still accessible
                ClassicAssert.AreEqual(values[0], db.StringGet(keys[0]).ToString());
            }
        }

        [Test]
        public void ObjectStoreIndexGrowthTestWithDiskReadAndCheckpoint()
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, lowMemory: true, indexSize: "512", indexMaxSize: "1k", indexResizeFrequencySecs: indexResizeTaskDelaySeconds);
            server.Start();

            var store = server.Provider.StoreWrapper.store;

            RedisKey[] keys = ["abcdkey", "bcdekey", "cdefkey", "defgkey", "efghkey", "fghikey", "ghijkey", "hijkkey"];
            RedisValue[] values = ["abcdval", "bcdeval", "cdefval", "defgval", "efghval", "fghival", "ghijval", "hijkval"];

            Random rnd = new Random(42);
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(8, store.IndexSize);

                for (int i = 0; i < keys.Length; i++)
                    db.SetAdd(keys[i], values[i]);

                VerifyObjectStoreSetMembers(db, keys, values);

                // Add lot more entries to push earlier keys to disk as server is started with low memory
                for (int i = 0; i < 1000; i++)
                {
                    var randkey = "rand" + rnd.Next(1_000_000);
                    db.SetAdd(randkey, "randval");
                }

                // Verify that the earlier keys are still accessible
                VerifyObjectStoreSetMembers(db, keys, values);

                //Wait for the resizing to happen
                for (int waitCycles = 0; waitCycles < indexResizeWaitCycles; waitCycles++)
                {
                    Thread.Sleep(TimeSpan.FromSeconds(indexResizeTaskDelaySeconds));
                    if (store.IndexSize > 8) break;
                }

                ClassicAssert.AreEqual(16, store.IndexSize);

                // Check if entry created before resizing is still accessible.
                VerifyObjectStoreSetMembers(db, keys, values);

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks)
                    Thread.Sleep(10);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, lowMemory: true, indexSize: "512", indexMaxSize: "1k");
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                // Verify that entry created before checkpoint is still accessible
                VerifyObjectStoreSetMembers(db, keys, values);
            }
        }
    }
}