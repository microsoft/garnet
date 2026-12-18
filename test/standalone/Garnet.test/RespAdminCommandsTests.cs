// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using static Garnet.test.TestUtils;
using NotImplementedException = System.NotImplementedException;

namespace Garnet.test
{
    [TestFixture]
    public class RespAdminCommandsTests : TestBase
    {
        GarnetServer server;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir);
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server.Dispose();
            TestUtils.OnTearDown();
        }

        #region LightclientTests

        [Test]
        public void PingTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = "+PONG\r\n";
            var response = lightClientRequest.SendCommand("PING");
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test]
        public void PingMessageTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = "$5\r\nHELLO\r\n";
            var response = lightClientRequest.SendCommand("PING HELLO");
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test]
        public void PingErrorMessageTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = $"-{string.Format(CmdStrings.GenericErrWrongNumArgs, $"{nameof(RespCommand.PING)}")}\r\n";
            var response = lightClientRequest.SendCommand("PING HELLO WORLD", 1);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test]
        public void EchoWithNoMessageReturnErrorTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = $"-{string.Format(CmdStrings.GenericErrWrongNumArgs, $"{nameof(RespCommand.ECHO)}")}\r\n";
            var response = lightClientRequest.SendCommand("ECHO", 1);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test]
        public void EchoWithMessagesReturnErrorTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = $"-{string.Format(CmdStrings.GenericErrWrongNumArgs, $"{nameof(RespCommand.ECHO)}")}\r\n";
            var response = lightClientRequest.SendCommand("ECHO HELLO WORLD", 1);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);

            response = lightClientRequest.SendCommand("ECHO HELLO WORLD WORLD2", 1);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test]
        public void EchoWithMessageTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = "$5\r\nHELLO\r\n";
            var response = lightClientRequest.SendCommand("ECHO HELLO", 1);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test]
        public void EchoTwoCommandsTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var wrongNumMessage = string.Format(CmdStrings.GenericErrWrongNumArgs, $"{nameof(RespCommand.ECHO)}");
            var expectedResponse = $"-{wrongNumMessage}\r\n$5\r\nHELLO\r\n";
            var response = lightClientRequest.SendCommands("ECHO HELLO WORLD WORLD2", "ECHO HELLO", 1, 1);
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        [Test]
        public void TimeCommandTest()
        {
            // this is an example, we just compare the length of the response with the expected one.
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = "*2\r\n$10\r\n1626282789\r\n$6\r\n621362\r\n";
            var response = lightClientRequest.SendCommand("TIME", 3);
            var actualValue = Encoding.ASCII.GetString(response, 0, expectedResponse.Length);
            ClassicAssert.AreEqual(expectedResponse.Length, actualValue.Length);
        }

        [Test]
        public void TimeWithReturnErrorTest()
        {
            using var lightClientRequest = TestUtils.CreateRequest();
            var expectedResponse = $"-{string.Format(CmdStrings.GenericErrWrongNumArgs, nameof(RespCommand.TIME))}\r\n";
            var response = lightClientRequest.SendCommand("TIME HELLO");
            TestUtils.AssertEqualUpToExpectedLength(expectedResponse, response);
        }

        #endregion

        #region SeClientTests

        [Test]
        public void SeSaveTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            IServer server = redis.GetServer(TestUtils.EndPoint);

            var lastSave = server.LastSave();

            // Check no saves present
            ClassicAssert.AreEqual(DateTimeOffset.FromUnixTimeSeconds(0).Ticks, lastSave.Ticks);

            // Issue background save
            server.Save(SaveType.BackgroundSave);

            // Wait for save to complete
            while (server.LastSave() == lastSave) Thread.Sleep(10);
        }

        [Test]
        public void PostCheckpointCleanupFailureIsLoggedAndContained()
        {
            var logger = new CapturingLogger();
            var exception = new InvalidOperationException("Injected cleanup failure");

            // Post-checkpoint cleanup is best-effort and must not invalidate an otherwise completed checkpoint.
            Assert.DoesNotThrow(() => DatabaseManagerBase.RunPostCheckpointCleanup(() => throw exception, 17, logger));

            // Preserve the cleanup exception and database ID for diagnosis.
            var entry = logger.Entries.Single();
            Assert.That(entry.Level, Is.EqualTo(LogLevel.Warning));
            Assert.That(entry.Exception, Is.SameAs(exception));
            Assert.That(entry.Field("id"), Is.EqualTo("17"));
        }

        [Test]
        public async Task OverflowKeyCheckpointTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            const int overflowKeyLength = 2048;
            const int keyCount = 128;
            const int mutationsPerKey = 4;
            var keyPrefix = new string('k', overflowKeyLength);

            // Long keys use overflow storage; list values exercise heap-object checkpoint serialization.
            for (var i = 0; i < keyCount; i++)
                _ = db.ListLeftPush($"{keyPrefix}:{i}", "seed");

            // Mutate the lists while the first full checkpoint runs so it preserves old object versions.
            var logger = new CapturingLogger();
            var checkpointTask = server.Provider.StoreWrapper.TakeCheckpointAsync(background: false, logger: logger);
            var writerTask = Task.Run(() =>
            {
                for (var i = 0; i < keyCount * mutationsPerKey; i++)
                    _ = db.ListLeftPush($"{keyPrefix}:{i % keyCount}", i);
            });

            await writerTask.ConfigureAwait(false);
            Assert.That(await checkpointTask.ConfigureAwait(false), Is.EqualTo(CheckpointStatus.Success));

            // Cleanup previously failed while remapping an overflow key, which discarded this full-checkpoint tail.
            var firstCheckpointTail = server.Provider.StoreWrapper.DefaultDatabase.LastSaveStoreTailAddress;
            Assert.That(firstCheckpointTail, Is.GreaterThan(0),
                () => string.Join(Environment.NewLine, logger.Entries.Select(entry => $"{entry.Level}: {entry.Message}{Environment.NewLine}{entry.Exception}")));

            // With no further writes, log growth is below FullCheckpointLogInterval, so the next checkpoint is
            // incremental and leaves the last full-checkpoint tail unchanged.
            Assert.That(await server.Provider.StoreWrapper.TakeCheckpointAsync(background: false).ConfigureAwait(false), Is.EqualTo(CheckpointStatus.Success));
            Assert.That(server.Provider.StoreWrapper.DefaultDatabase.LastSaveStoreTailAddress, Is.EqualTo(firstCheckpointTail),
                "An incremental checkpoint must not replace the preceding full-checkpoint tail");
        }

        [Test]
        public void SeSaveRecoverTest([Values] bool disableObj, [Values] bool useAzure)
        {
            if (useAzure)
                TestUtils.IgnoreIfNotRunningAzureTests();
            server.Dispose();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, disableObjects: disableObj, useAzureStorage: useAzure);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeSaveRecoverTestKey", "SeSaveRecoverTestValue");

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks) Thread.Sleep(10);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, useAzureStorage: useAzure);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeSaveRecoverTestKey");
                ClassicAssert.AreEqual("SeSaveRecoverTestValue", recoveredValue.ToString());
            }
        }

        [Test]
        public void SeSaveRecoverObjectTest()
        {
            var key = "SeSaveRecoverTestObjectKey";
            var ldata = new RedisValue[] { "a", "b", "c", "d" };
            RedisValue[] returned_data_before_recovery = default;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.ListLeftPush(key, ldata);
                ldata = [.. ldata.Select(x => x).Reverse()];
                returned_data_before_recovery = db.ListRange(key);
                ClassicAssert.AreEqual(ldata, returned_data_before_recovery);

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks) Thread.Sleep(10);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                var returnedData = db.ListRange(key);
                ClassicAssert.AreEqual(returned_data_before_recovery, returnedData);
                ClassicAssert.AreEqual(ldata.Length, returnedData.Length);
                ClassicAssert.AreEqual(ldata, returnedData);
            }
        }

        [Test]
        [TestCase(SaveType.BackgroundSave)]
#pragma warning disable CS0618 // Type or member is obsolete
        [TestCase(SaveType.ForegroundSave)]
#pragma warning restore CS0618 // Type or member is obsolete
        public void SeSaveInProgressTest(SaveType saveType)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var server = redis.GetServer(TestUtils.EndPoint);
            var db = redis.GetDatabase(0);

            var lastSave = server.LastSave();

            // Check no saves present
            ClassicAssert.AreEqual(DateTimeOffset.FromUnixTimeSeconds(0).Ticks, lastSave.Ticks);

            // Add some data
            for (var i = 0; i < 1024; i++)
            {
                db.StringSet($"k{i}", new string('x', 256));
                db.ListLeftPush($"k{i}o", new string('x', 256));
            }

            // Issue background save
            server.Save(SaveType.BackgroundSave);

            // Issue another save while one is in progress
            Assert.Throws<RedisServerException>(() => server.Save(saveType),
                Encoding.ASCII.GetString(CmdStrings.RESP_ERR_CHECKPOINT_ALREADY_IN_PROGRESS));

            // Wait for save to complete
            while (server.LastSave() == lastSave) Thread.Sleep(10);
        }

        [Test]
        public void SeSaveRecoverCustomObjectTest()
        {
            string key = "key";
            string field = "field1";
            string value = "foovalue1";

            // Register sample custom command on object
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.Execute("MYDICTSET", key, field, value);
                var retValue = db.Execute("MYDICTGET", key, field);
                ClassicAssert.AreEqual(value, (string)retValue);

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks) Thread.Sleep(10);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true);
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                var retValue = db.Execute("MYDICTGET", key, field);
                ClassicAssert.AreEqual(value, (string)retValue);
            }
        }

        [Test]
        public void SeSaveRecoverCustomScriptTest()
        {
            static void ValidateServerData(IDatabase db, string strKey, string strValue, string listKey, string listValue)
            {
                var retValue = db.StringGet(strKey);
                ClassicAssert.AreEqual(strValue, (string)retValue);
                var retList = db.ListRange(listKey);
                ClassicAssert.AreEqual(1, retList.Length);
                ClassicAssert.AreEqual(listValue, (string)retList[0]);
            }

            var strKey = "StrKey";
            var strValue = "StrValue";
            var listKey = "ListKey";
            var listValue = "ListValue";

            // Register sample custom script that updates both main store and object store keys
            server.Register.NewProcedure("SETMAINANDOBJECT", () => new SetStringAndList());

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.Execute("SETMAINANDOBJECT", strKey, strValue, listKey, listValue);
                ValidateServerData(db, strKey, strValue, listKey, listValue);

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks) Thread.Sleep(10);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true);
            server.Register.NewProcedure("SETMAINANDOBJECT", () => new SetStringAndList());
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                ValidateServerData(redis.GetDatabase(0), strKey, strValue, listKey, listValue);
            }
        }

        [Test]
        [TestCase(MinKvLogPageSizeInKB * 16 - 1, MinKvLogPageSizeInKB * 4, MinKvLogPageSizeInKB)]
        [TestCase(MinKvLogPageSizeInKB * 4, MinKvLogPageSizeInKB * 4, MinKvLogPageSizeInKB)]
        [TestCase(MinKvLogPageSizeInKB * 4, 64, MinKvLogPageSizeInKB)]
        //[Repeat(3000)]
        public void SeSaveRecoverMultipleObjectsTest(int memorySize, int recoveryMemorySize, int pageSize)
        {
            static string sizeToString(int size) => size + "k";

            server.Dispose();
            var pageCount = recoveryMemorySize / pageSize;
            var totalMemorySize = recoveryMemorySize;
            server = CreateGarnetServer(MethodTestDir, lowMemory: true, memorySize: sizeToString(totalMemorySize), pageCount: pageCount, pageSize: sizeToString(pageSize));
            server.Start();

            var ldata = new RedisValue[] { "a", "b", "c", "d" };
            var ldataArr = ldata.Select(x => x).Reverse().ToArray();
            using (var redis = ConnectionMultiplexer.Connect(GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                for (var i = 0; i < 3000; i++)
                    _ = db.ListLeftPush($"SeSaveRecoverTestKey{i:0000}", ldata);

                for (var i = 0; i < 3000; i++)
                    ClassicAssert.AreEqual(ldataArr, db.ListRange($"SeSaveRecoverTestKey{i:0000}"), $"key {i:0000}");

                // Issue and wait for DB save
                var server = redis.GetServer(EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks)
                    Thread.Sleep(10);
            }

            server.Dispose(false);
            server = CreateGarnetServer(MethodTestDir, tryRecover: true, lowMemory: true, memorySize: sizeToString(totalMemorySize), pageCount: pageCount, pageSize: sizeToString(pageSize));
            server.Start();

            ClassicAssert.LessOrEqual(server.Provider.StoreWrapper.store.HighWaterAllocatedPageCount, pageCount);
            using (var redis = ConnectionMultiplexer.Connect(GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                for (var i = 3000; i < 3100; i++)
                    _ = db.ListLeftPush($"SeSaveRecoverTestKey{i:0000}", ldata);

                for (var i = 0; i < 3100; i++)
                    ClassicAssert.AreEqual(ldataArr, db.ListRange($"SeSaveRecoverTestKey{i:0000}"), $"key {i:0000}");
            }
        }

        [Test]
        [TestCase("63k", "16k")]
        [TestCase("63k", "23k")]
        [TestCase("63k", "42k")]
        [TestCase("18k", "16k")]
        [TestCase("16k", "16k")]
        [TestCase("25k", "18k")]
        [TestCase("25k", "64k")]
        // #1950: recovering into a power-of-two page-count memory budget (BufferSize == MaxAllocatedPageCount) whose
        // highTargetSize exceeds BufferSize pages, with a snapshot larger than that budget, surfaced a read-time
        // eviction that freed budget but not enough circular-buffer slots, silently dropping a snapshot page.
        [TestCase("512k", "64k")]
        [TestCase("512k", "128k")]
        public void SeSaveRecoverMultipleKeysTest(string memorySize, string recoveryMemorySize)
        {
            var disableObj = true;

            // The #1950 regression needs the snapshot to span more pages than the (power-of-two) recovery budget, which
            // takes more than the ~16 pages a 1000-key snapshot fills; scale up only for the large-memory permutations.
            var memKB = int.Parse(memorySize.AsSpan(0, memorySize.Length - 1));
            var numKeys = memKB >= 128 ? 3000 : 1000;

            server.Dispose();
            server = CreateGarnetServer(MethodTestDir, disableObjects: disableObj, lowMemory: true, memorySize: memorySize, pageSize: $"{MinKvLogPageSize}", enableAOF: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                for (int i = 0; i < numKeys; i++)
                    db.StringSet($"SeSaveRecoverTestKey{i:0000}", $"SeSaveRecoverTestValue");

                for (int i = 0; i < numKeys; i++)
                {
                    var recoveredValue = db.StringGet($"SeSaveRecoverTestKey{i:0000}");
                    ClassicAssert.AreEqual("SeSaveRecoverTestValue", recoveredValue.ToString());
                }

                var inforesult = db.Execute("INFO");

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks) Thread.Sleep(10);

                for (int i = numKeys; i < 2 * numKeys; i++)
                    db.StringSet($"SeSaveRecoverTestKey{i:0000}", $"SeSaveRecoverTestValue");

                for (int i = numKeys; i < 2 * numKeys; i++)
                {
                    var recoveredValue = db.StringGet($"SeSaveRecoverTestKey{i:0000}");
                    ClassicAssert.AreEqual("SeSaveRecoverTestValue", recoveredValue.ToString());
                }

                db.Execute("COMMITAOF");
            }

            server.Dispose(false);
            server = CreateGarnetServer(MethodTestDir, disableObjects: disableObj, tryRecover: true, lowMemory: true, memorySize: recoveryMemorySize, pageSize: $"{MinKvLogPageSize}", enableAOF: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                for (int i = 0; i < 2 * numKeys; i++)
                {
                    var recoveredValue = db.StringGet($"SeSaveRecoverTestKey{i:0000}");
                    ClassicAssert.AreEqual("SeSaveRecoverTestValue", recoveredValue.ToString(), $"Key SeSaveRecoverTestKey{i:0000}");
                }
            }
        }

        [Test]
        public void SeAofRecoverObjectsOverHeapBudgetTest()
        {
            // Hash values keep the object heap far over the size tracker budget while the page count stays under the limit.
            // Recovering that AOF must stay within the budget and must never block on an eviction that cannot happen:
            // ReplayAOF starts the size trackers so replay is budget-managed, and the allocator's page-turn path does not
            // wait on a size tracker whose resizer is not running (checkpoint recovery, which precedes replay, is in that
            // state). If either side regresses, the recovering server.Start() below never returns, so bound the wait to
            // report a named test failure instead of hanging the whole test run.
            const int numKeys = 2000;
            var value = new string('x', 2000);

            server.Dispose();
            server = CreateGarnetServer(MethodTestDir, lowMemory: true, enableAOF: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                for (int i = 0; i < numKeys; i++)
                    db.HashSet($"SeAofRecoverHashKey{i:0000}", "field", value);
                db.Execute("COMMITAOF");
            }

            server.Dispose(false);

            // Assign `server` only once Start returns: on a regression the recovering server is wedged in replay, and
            // letting TearDown dispose it would block the whole run on the same stuck allocation. Recovery takes about
            // 100ms here and does not depend on the thread pool dispatching the size tracker's resizer, so this bound is
            // three orders of magnitude of headroom rather than a timing assumption.
            var recovered = CreateGarnetServer(MethodTestDir, tryRecover: true, lowMemory: true, enableAOF: true);
            var start = Task.Run(recovered.Start);
            ClassicAssert.IsTrue(start.Wait(TimeSpan.FromSeconds(60)), "AOF recovery did not complete");
            start.GetAwaiter().GetResult();     // surface any exception
            server = recovered;

            using (var redis = ConnectionMultiplexer.Connect(GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                for (int i = 0; i < numKeys; i++)
                    ClassicAssert.AreEqual(value, db.HashGet($"SeAofRecoverHashKey{i:0000}", "field").ToString(), $"Key SeAofRecoverHashKey{i:0000}");
            }

            // Replay must also be budget-managed, not merely non-hanging. The allocator's page-cap fallback alone lets
            // replay finish while holding roughly five times the heap (measured ~600 KB vs ~120 KB here), so assert on
            // the heap replay actually held. Sampling after startup cannot show this: the resizer keeps trimming once
            // the server is up, so both converge to the same floor. The bound is well clear of both figures, since the
            // point is to catch replay running unmanaged rather than to pin an exact size.
            var replayHeapBytes = server.Provider.StoreWrapper.AofReplayEndHeapSizeBytes;
            ClassicAssert.Greater(replayHeapBytes, 0, "AOF replay should have been sampled");
            ClassicAssert.Less(replayHeapBytes, 300_000,
                $"AOF replay held {replayHeapBytes} bytes of object heap; replay is not being memory-budget-managed");
        }

        [Test]
        public void SeAofRecoverTest()
        {
            server.Dispose(false);
            server = CreateGarnetServer(MethodTestDir, enableAOF: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofRecoverTestKey", "SeAofRecoverTestValue");

                db.Execute("COMMITAOF");
            }

            server.Dispose(false);
            server = CreateGarnetServer(MethodTestDir, enableAOF: true, tryRecover: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofRecoverTestKey");
                ClassicAssert.AreEqual("SeAofRecoverTestValue", recoveredValue.ToString());
            }
        }

        [Test]
        public void SeFlushDbAndFlushAllTest([Values(RespCommand.FLUSHALL, RespCommand.FLUSHDB)] RespCommand cmd)
        {
            using var redis = ConnectionMultiplexer.Connect(GetConfig(allowAdmin: true));
            IServer server = redis.GetServer(EndPoint);

            var db = redis.GetDatabase(0);

            string origValue = "abcdefghij";
            db.StringSet("mykey", origValue);

            string retValue = db.StringGet("mykey");
            ClassicAssert.AreEqual(origValue, retValue);

            switch (cmd)
            {
                case RespCommand.FLUSHDB:
                    server.FlushDatabase();
                    break;
                case RespCommand.FLUSHALL:
                    server.FlushAllDatabases();
                    break;
                default:
                    throw new NotImplementedException();
            }

            retValue = db.StringGet("mykey");
            ClassicAssert.AreEqual(null, retValue);
        }

        [Test]
        public void SePingTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var expectedResponse = "PONG";
            var actualValue = db.Execute("PING").ToString();
            ClassicAssert.AreEqual(expectedResponse, actualValue);
        }


        [Test]
        public void SePingMessageTest()
        {
            using var redis = ConnectionMultiplexer.Connect(GetConfig());
            var db = redis.GetDatabase(0);
            var expectedResponse = "HELLO";
            var actualValue = db.Execute("PING", "HELLO").ToString();
            ClassicAssert.AreEqual(expectedResponse, actualValue);
        }


        [Test]
        public void SePingErrorMessageTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            Assert.Throws<RedisServerException>(() => db.Execute("PING", "HELLO", "WORLD"));
        }



        [Test]
        public void SeEchoWithNoMessageReturnErrorTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            Assert.Throws<RedisServerException>(() => db.Execute("ECHO"));
        }

        [Test]
        public void SeEchoWithMessageTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var expectedResponse = "HELLO";
            var actualValue = db.Execute("ECHO", "HELLO").ToString();
            ClassicAssert.AreEqual(expectedResponse, actualValue);
        }

        [Test]
        public void SeEchoWithMultiTokenMessageTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var expectedResponse = "\"HELLO WORLD!\"";
            var actualValue = db.Execute("ECHO", "\"HELLO WORLD!\"").ToString();
            ClassicAssert.AreEqual(expectedResponse, actualValue);
        }


        [Test]
        public void SeTimeCommandTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var actualValue = db.Execute("TIME");
            var seconds = ((RedisValue[])actualValue)[0];
            var microsecs = ((RedisValue[])actualValue)[1];
            ClassicAssert.AreEqual(seconds.ToString().Length, 10);
            ClassicAssert.AreEqual(microsecs.ToString().Length, 6);
        }


        [Test]
        public void SeTimeWithReturnErrorTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            Assert.Throws<RedisServerException>(() => db.Execute("TIME", "HELLO").ToString());
        }

        [Test]
        public void SeWaitNoReplicasTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            db.StringSet("key", "value");

            ClassicAssert.AreEqual(0, (long)db.Execute("WAIT", "0", "0"));
            ClassicAssert.AreEqual(0, (long)db.Execute("WAIT", "-1", "0"));

            var sw = System.Diagnostics.Stopwatch.StartNew();
            ClassicAssert.AreEqual(0, (long)db.Execute("WAIT", "1", "200"));
            ClassicAssert.GreaterOrEqual(sw.ElapsedMilliseconds, 150);
        }

        [Test]
        public void SeWaitErrorTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("WAIT", "1"));
            ClassicAssert.AreEqual(string.Format(CmdStrings.GenericErrWrongNumArgs, nameof(RespCommand.WAIT)), ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute("WAIT", "one", "0"));
            ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER), ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute("WAIT", "1", "1.5"));
            ClassicAssert.AreEqual("ERR timeout is not an integer or out of range", ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute("WAIT", "1", "-5"));
            ClassicAssert.AreEqual("ERR timeout is negative", ex.Message);

            ex = Assert.Throws<RedisServerException>(() => db.Execute("WAIT", "1", "2147483648"));
            ClassicAssert.AreEqual("ERR timeout is out of range", ex.Message);
        }

        [Test]
        public async Task SeWaitInTransactionTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var tran = db.CreateTransaction();
            _ = tran.StringSetAsync("key", "value");
            var wait = tran.ExecuteAsync("WAIT", "1", "0");
            var exec = tran.ExecuteAsync();

            ClassicAssert.IsTrue(await exec.WaitAsync(TimeSpan.FromSeconds(10)));
            ClassicAssert.AreEqual(0, (long)await wait);
        }

        [Test]
        public void SeWaitInScriptTest()
        {
            server.Dispose();
            server = CreateGarnetServer(MethodTestDir, enableLua: true);
            server.Start();

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual(0, (long)db.ScriptEvaluate("return redis.call('WAIT', 1, 0)"));
        }

        [Test]
        public async Task WaitClientUnblockTimeoutTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);

            using var blockingClient = TestUtils.CreateRequest();
            var clientIdResponse = Encoding.ASCII.GetString(blockingClient.SendCommand("CLIENT ID"));
            var clientId = clientIdResponse.Substring(1, clientIdResponse.IndexOf("\r\n") - 1);

            var blockingTask = Task.Run(() => Encoding.ASCII.GetString(blockingClient.SendCommand("WAIT 1 0")));
            await Task.Delay(1000).ConfigureAwait(false);

            ClassicAssert.AreEqual(1, (int)db.Execute("CLIENT", "UNBLOCK", clientId, "TIMEOUT"));
            ClassicAssert.IsTrue(blockingTask.Wait(TimeSpan.FromSeconds(10)));
            ClassicAssert.AreEqual(":0\r\n", blockingTask.Result[..":0\r\n".Length]);

            ClassicAssert.AreEqual(0, (int)db.Execute("CLIENT", "UNBLOCK", clientId, "TIMEOUT"));
        }

        [Test]
        public async Task WaitClientKillTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);

            using var blockingClient = TestUtils.CreateRequest();
            var clientIdResponse = Encoding.ASCII.GetString(blockingClient.SendCommand("CLIENT ID"));
            var clientId = clientIdResponse.Substring(1, clientIdResponse.IndexOf("\r\n") - 1);

            _ = Task.Run(() =>
            {
                try
                {
                    _ = blockingClient.SendCommand("WAIT 1 0");
                }
                catch
                {
                }
            });
            await Task.Delay(1000).ConfigureAwait(false);

            ClassicAssert.AreEqual(1, (int)db.Execute("CLIENT", "KILL", "ID", clientId));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (db.Execute("CLIENT", "LIST").ToString().Contains($"id={clientId} "))
            {
                ClassicAssert.Less(DateTime.UtcNow, deadline, "Killed client blocked in WAIT was not released");
                await Task.Delay(50).ConfigureAwait(false);
            }
        }

        [Test]
        public async Task SeFlushDbAndFlushAllTest2([Values(RespCommand.FLUSHALL, RespCommand.FLUSHDB)] RespCommand cmd,
            [Values] bool async, [Values] bool unsafetruncatelog)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            var key = $"{cmd}Test";
            var value = key;

            db.StringSet(key, value);
            var _value = db.StringGet(key);
            ClassicAssert.AreEqual(value, (string)_value);
            string[] p = default;

            if (async && unsafetruncatelog)
                p = ["ASYNC", "UNSAFETRUNCATELOG"];
            else if (unsafetruncatelog)
                p = ["UNSAFETRUNCATELOG"];

            if (async)
            {
                await db.ExecuteAsync(cmd.ToString(), p).ConfigureAwait(false);
                _value = db.StringGet(key);
                while (!_value.IsNull)
                {
                    _value = db.StringGet(key);
                    Thread.Yield();
                }
            }
            else
            {
                db.Execute(cmd.ToString(), p);
                _value = db.StringGet(key);
            }

            ClassicAssert.IsTrue(_value.IsNull);
        }

        [Test]
        [TestCase("timeout", "0")]
        [TestCase("save", "")]
        [TestCase("appendonly", "no")]
        [TestCase("slave-read-only", "yes")]
        [TestCase("databases", "16")]
        [TestCase("cluster-node-timeout", "60")]
        public void SimpleConfigGet(string parameter, string parameterValue)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);

            var result = (string[])db.Execute("CONFIG", "GET", parameter);

            ClassicAssert.AreEqual(parameter, result[0]);
            ClassicAssert.AreEqual(parameterValue, result[1]);
        }

        #endregion

        #region NegativeTests

        [Test]
        public void ConfigWrongNumberOfArguments()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("CONFIG"));
            var expectedMessage = string.Format(CmdStrings.GenericErrWrongNumArgs,
                $"{nameof(RespCommand.CONFIG)}");
            ClassicAssert.AreEqual(expectedMessage, ex.Message);
        }

        [Test]
        public void ConfigGetWrongNumberOfArguments()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("CONFIG", "GET"));
            var expectedMessage = Encoding.ASCII.GetBytes(string.Format(CmdStrings.GenericErrWrongNumArgs,
                $"{nameof(RespCommand.CONFIG)}|{nameof(CmdStrings.GET)}"));
            ClassicAssert.AreEqual(expectedMessage, ex.Message);
        }
        #endregion
    }
}