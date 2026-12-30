// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// A checkpoint holding a key longer than <c>MaxInlineKeySize</c> (1,022 bytes by default) must recover. The store keeps such an overflow key in its
    /// object log, not in its record.
    /// </summary>
    [TestFixture]
    public class OverflowKeyRecoveryTests : TestBase
    {
        GarnetServer server;

        [SetUp]
        public void Setup() => TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        GarnetServer CreateServer(bool storageTier, bool tryRecover)
            => new(TestUtils.GetGarnetServerOptions(
                checkpointDir: TestUtils.MethodTestDir,
                logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint,
                enableCluster: false,
                tryRecover: tryRecover,
                disableStorageTier: !storageTier));

        // 1,022 bytes is the longest key held inline. The string cases cover a small and a large value, so the value is inline or in the object log.
        [Test]
        public void SaveAndRecoverWithOverflowKeys([Values(16, 1022, 1023, 1024, 65536)] int keyLength, [Values] bool storageTier, [Values] bool hash,
            [Values(8, 100_000)] int valueLength)
        {
            var key = new string('k', keyLength);
            var value = new string('v', valueLength);

            server = CreateServer(storageTier, tryRecover: false);
            server.Start();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsTrue(db.StringSet("seed", "value"));
                ClassicAssert.AreEqual("OK", db.Execute("SAVE").ToString());

                if (hash)
                    db.HashSet(key, "field", value);
                else
                    ClassicAssert.IsTrue(db.StringSet(key, value));
                ClassicAssert.AreEqual("OK", db.Execute("SAVE").ToString());
            }

            server.Dispose(false);
            server = CreateServer(storageTier, tryRecover: true);
            server.Start();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual("value", (string)db.StringGet("seed"));
                ClassicAssert.AreEqual(value, hash ? (string)db.HashGet(key, "field") : (string)db.StringGet(key));
            }
        }

        // The log also holds a deleted key's tombstone and the older versions of a key that was overwritten.
        [Test]
        public void SaveAndRecoverWithDeletedAndOverwrittenOverflowKeys([Values] bool storageTier)
        {
            var deletedKey = new string('d', 2000);
            var overwrittenKey = new string('o', 2000);
            var keptKey = new string('k', 2000);

            server = CreateServer(storageTier, tryRecover: false);
            server.Start();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsTrue(db.StringSet(deletedKey, "gone"));
                ClassicAssert.IsTrue(db.StringSet(keptKey, "kept"));
                for (var i = 0; i < 5; i++)
                    ClassicAssert.IsTrue(db.StringSet(overwrittenKey, $"version:{i}"));
                ClassicAssert.IsTrue(db.KeyDelete(deletedKey));
                ClassicAssert.AreEqual("OK", db.Execute("SAVE").ToString());
            }

            server.Dispose(false);
            server = CreateServer(storageTier, tryRecover: true);
            server.Start();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsFalse(db.KeyExists(deletedKey));
                ClassicAssert.AreEqual("kept", (string)db.StringGet(keptKey));
                ClassicAssert.AreEqual("version:4", (string)db.StringGet(overwrittenKey));
            }
        }
    }
}