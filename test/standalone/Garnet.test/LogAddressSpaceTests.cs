// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Linq;
using Garnet.common;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test
{
    /// <summary>
    /// Tests of how Garnet reports the store's log address limits, and how it refuses a write once the log reaches the write limit.
    /// </summary>
    [TestFixture]
    public class LogAddressSpaceTests : TestBase
    {
        const int PageSize = TestUtils.MinKvLogPageSize;

        GarnetServer server;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, memorySize: "1m", pageSize: $"{PageSize}");
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server.Dispose();
            TestUtils.OnTearDown();
        }

        [Test]
        public void LimitsAreReportedInInfoStore()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                for (var key = 0; key < 100; key++)
                    ClassicAssert.IsTrue(db.StringSet($"key{key}", key));
            }

            var store = server.Provider.StoreWrapper.store;
            var metrics = server.Metrics.GetInfoMetrics(InfoMetricsType.STORE);
            string Value(string name) => metrics.Single(metric => metric.Name == name).Value;

            ClassicAssert.AreEqual(store.IndexFloor.ToString(), Value("Log.IndexFloor"));
            ClassicAssert.AreEqual(store.LiveSpan.ToString(), Value("Log.LiveSpan"));
            ClassicAssert.Greater(store.LiveSpan, 0);
            ClassicAssert.AreEqual(store.WriteLimitAddress.ToString(), Value("Log.WriteLimitAddress"));
            ClassicAssert.AreEqual(store.DeleteLimitAddress.ToString(), Value("Log.DeleteLimitAddress"));
            ClassicAssert.AreEqual(store.AllocationLimitAddress.ToString(), Value("Log.AllocationLimitAddress"));
            ClassicAssert.AreEqual(store.WriteHeadroom.ToString(), Value("Log.WriteHeadroom"));
            ClassicAssert.AreEqual("0", Value("Log.CompactionNeeded"));
        }

        [Test]
        public void VectorSetWriteAtTheWriteLimitIsRefusedWithAnError()
        {
            // A vector-set update writes through callbacks that the native vector library calls. A refused write there must reach the client as
            // the same error as any other write's; an exception that unwinds through the native frames ends the process on Linux.
            var store = server.Provider.StoreWrapper.store;
            store.addressLimitSpan = 64 * PageSize;
            store.UpdateAddressLimits();

            // Execute keeps its own copy of each reply: the refusal ends the connection, and the client then releases its receive buffer.
            string response = null;
            var numAdded = 0;
            using (var client = TestUtils.CreateRequest())
            {
                for (; numAdded < 10000; numAdded++)
                {
                    response = client.Execute($"VADD vs VALUES 4 {numAdded} {numAdded + 1} {numAdded + 2} {numAdded + 3} elem{numAdded}", 1);
                    if (!response.StartsWith(':'))
                        break;
                }
            }
            ClassicAssert.IsTrue(response.StartsWith("-ERR The log address space is full"), response);
            ClassicAssert.Greater(numAdded, 0);

            // The server still answers, and once the limits rise, vectors can be added again.
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            ClassicAssert.AreEqual(4, (int)db.Execute("VDIM", "vs"));

            store.addressLimitSpan = LogAddress.kAddressLap;
            store.UpdateAddressLimits();
            ClassicAssert.AreEqual(1, (int)db.Execute("VADD", "vs", "VALUES", 4, -1, -2, -3, -4, "elemAfterRefusal"));
            ClassicAssert.AreEqual(1, (int)db.Execute("VISMEMBER", "vs", "elemAfterRefusal"));
        }

        [Test]
        public void WriteAtTheWriteLimitIsRefusedWithAnError()
        {
            // Limit the log to 64 pages above the index floor; the write limit is then 56 pages above it.
            var store = server.Provider.StoreWrapper.store;
            store.addressLimitSpan = 64 * PageSize;
            store.UpdateAddressLimits();
            ClassicAssert.AreEqual(56 * PageSize, store.WriteLimitAddress - store.IndexFloor);

            // The refusal ends the connection, after its error. Execute keeps its own copy of each reply, because the client releases its receive
            // buffer once the connection ends.
            var value = new string('x', 1000);
            string response = null;
            var numKeys = 0;
            using (var client = TestUtils.CreateRequest())
            {
                for (; numKeys < 1000; numKeys++)
                {
                    response = client.Execute($"SET key{numKeys} {value}", 1);
                    if (!response.StartsWith("+OK"))
                        break;
                }
            }
            ClassicAssert.IsTrue(response.StartsWith("-ERR The log address space is full"), response);
            ClassicAssert.GreaterOrEqual(store.Log.TailAddress, store.WriteLimitAddress);
            ClassicAssert.AreEqual(0, store.WriteHeadroom);

            // Reads continue on a new connection, and writes resume once the limits rise.
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            for (var key = 0; key < numKeys; key++)
                ClassicAssert.AreEqual(value, (string)db.StringGet($"key{key}"));

            store.addressLimitSpan = LogAddress.kAddressLap;
            store.UpdateAddressLimits();
            ClassicAssert.IsTrue(db.StringSet($"key{numKeys}", value));
            ClassicAssert.AreEqual(value, (string)db.StringGet($"key{numKeys}"));
        }
    }
}