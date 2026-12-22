// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// A failed write of a page of the main log keeps the log from flushing or evicting past it. Once the store's memory is full, a command
    /// that needs memory must fail with an error reply, rather than leave its client waiting forever.
    /// </summary>
    [TestFixture]
    public class MainLogWriteFailureTests : TestBase
    {
        /// <summary>Many times the writes that fill the low-memory store, so that a store that never refuses one fails the test.</summary>
        const int MaxWrites = 100_000;

        GarnetServer server;
        FailingLogWritesDeviceFactoryCreator deviceFactoryCreator;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            var options = TestUtils.GetGarnetServerOptions(checkpointDir: TestUtils.MethodTestDir, logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint, enableCluster: false, lowMemory: true);
            deviceFactoryCreator = new FailingLogWritesDeviceFactoryCreator(options.DeviceFactoryCreator);
            options.DeviceFactoryCreator = deviceFactoryCreator;
            server = new GarnetServer(options);
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        /// <summary>
        /// Once the main log's writes fail, writes succeed until the store's memory is full, and then the next one gets an error that names
        /// the failed write. Strings fill the log's pages; objects also fill the heap, which the store's size tracker counts.
        /// </summary>
        [Test]
        public void WritesAreRefusedOnceAFailedLogWriteFillsMemory([Values] bool objects)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            deviceFactoryCreator.FailWrites = true;

            RedisServerException refusal = null;
            var writes = 0;
            for (; writes < MaxWrites && refusal is null; writes++)
            {
                try
                {
                    if (objects)
                        _ = db.HashSet($"key{writes}", "field", $"value{writes}");
                    else
                        _ = db.StringSet($"key{writes}", $"value{writes}");
                }
                catch (RedisServerException ex)
                {
                    refusal = ex;
                }
            }

            Assert.That(refusal, Is.Not.Null, $"{MaxWrites} writes succeeded although no page of the log could be written");
            Assert.That(writes, Is.GreaterThan(1), "the store refused a write before its memory was full");
            Assert.That(refusal.Message, Does.Contain("Writing log range").And.Contain("Simulated log write failure").And.Contain("restart the store to recover"));
        }
    }
}