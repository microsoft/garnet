// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// Scanning Tsavorite log during a transaction isn't safe, generally, because of locking concerns.
    /// 
    /// Tests here validate that the commands that _do_ scan are implemented in a way that works around those issues.
    /// </summary>
    [TestFixture]
    public class ScanInTransactionTests : TestBase
    {
        GarnetServer server;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, disablePubSub: true, latencyMonitor: true, metricsSamplingFreq: 1, lowMemory: true);
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server.Dispose();
            TestUtils.OnTearDown();
        }

        [Test]
        public async Task DBSizeAsync()
        {
            var dbSize = await RunInTransactionAsync("a", static db => db.ExecuteAsync("DBSIZE"), static x => { ClassicAssert.AreEqual(1, x.Length); return int.Parse(x[0]); }).ConfigureAwait(false);
            ClassicAssert.AreEqual(1, dbSize);
        }

        [Test]
        public async Task KeysAsync()
        {
            var keysRes = await RunInTransactionAsync("a", static db => db.ExecuteAsync("KEYS", "*"), static x => x.ToArray()).ConfigureAwait(false);
            ClassicAssert.AreEqual(1, keysRes.Length);
            ClassicAssert.AreEqual("a", keysRes[0]);
        }

        [Test]
        public async Task ScanAsync()
        {
            var scanRes = await RunInTransactionAsync("a", static db => db.ExecuteAsync("SCAN", "0"), static x => x.ToArray()).ConfigureAwait(false);
            ClassicAssert.IsTrue(scanRes.Length >= 2);
            ClassicAssert.AreEqual(0, long.Parse(scanRes[0]));

            // SCAN is allowed to produce duplicates
            for (var i = 1; i < scanRes.Length; i++)
            {
                ClassicAssert.AreEqual("a", scanRes[i]);
            }
        }

        [Test]
        public async Task InfoKeyspaceAsync()
        {
            var infoRes = await RunInTransactionAsync("a", static db => db.ExecuteAsync("INFO", "KEYSPACE"), static x => { ClassicAssert.AreEqual(1, x.Length); return x[0]; }).ConfigureAwait(false);
            ClassicAssert.IsNotNull(infoRes);
        }

        [Test]
        public async Task ScanWithTypeAbortsAsync()
        {
            await CheckForbiddenInTransactionAsync(DoScanWithTypeAsync).ConfigureAwait(false);

            static Task<RedisResult> DoScanWithTypeAsync(IDatabase tran)
            {
                return tran.ExecuteAsync("SCAN", "*", "TYPE", "HASH");
            }
        }

        [Test]
        public async Task HCollectAbortsAsync()
        {
            await CheckForbiddenInTransactionAsync(DoHCollectAsync).ConfigureAwait(false);

            static Task<RedisResult> DoHCollectAsync(IDatabase tran)
            {
                return tran.ExecuteAsync("HCOLLECT", "*");
            }
        }

        [Test]
        public async Task ZCollectAbortsAsync()
        {
            await CheckForbiddenInTransactionAsync(DoZCollectAsync).ConfigureAwait(false);

            static Task<RedisResult> DoZCollectAsync(IDatabase tran)
            {
                return tran.ExecuteAsync("ZCOLLECT", "*");
            }
        }

        [Test]
        [CancelAfter(30_000)]
        public async Task ConcurrentInfoKeySpacesAsync(CancellationToken cancel)
        {
            const int TimeoutMS = 10_000;

            var config = TestUtils.GetConfig(allowAdmin: true);

            using var source = new CancellationTokenSource();

            var inTran =
                Task.Run(
                    async () =>
                    {
                        await using var redis = await ConnectionMultiplexer.ConnectAsync(config).ConfigureAwait(false);

                        var db = redis.GetDatabase();

                        var rand = new Random(2026_12_07_00);

                        while (!source.Token.IsCancellationRequested)
                        {
                            var key = $"{nameof(ConcurrentInfoKeySpacesAsync)}_{rand.Next()}";

                            var tran = db.CreateTransaction();
                            var setRes = tran.StringSetAsync(key, rand.Next());
                            var infoRes = tran.ExecuteAsync("INFO", "KEYSPACE");

                            var execTask = tran.ExecuteAsync();
                            var timeoutTask = Task.Delay(TimeoutMS);

                            _ = await Task.WhenAny(execTask, timeoutTask).ConfigureAwait(false);

                            ClassicAssert.IsTrue(execTask.IsCompletedSuccessfully, "EXEC timed out");
                            ClassicAssert.IsTrue(await execTask.ConfigureAwait(false));

                            _ = await setRes.ConfigureAwait(false);
                            _ = await infoRes.ConfigureAwait(false);
                        }
                    },
                    cancel
                );

            var nonTran =
                Task.Run(
                    async () =>
                    {
                        await using var redis = await ConnectionMultiplexer.ConnectAsync(config).ConfigureAwait(false);

                        var db = redis.GetDatabase();

                        var rand = new Random(2026_12_07_01);

                        while (!source.Token.IsCancellationRequested)
                        {
                            var key = $"{nameof(ConcurrentInfoKeySpacesAsync)}_{rand.Next()}";

                            _ = await db.StringSetAsync(key, rand.Next()).ConfigureAwait(false);

                            var timeoutTask = Task.Delay(TimeoutMS);
                            var infoTask = redis.GetServers().Single().InfoAsync("KEYSPACE");

                            _ = await Task.WhenAny(timeoutTask, infoTask).ConfigureAwait(false);

                            ClassicAssert.IsTrue(infoTask.IsCompletedSuccessfully);

                            _ = await infoTask.ConfigureAwait(false);
                        }
                    },
                    cancel
                );

            source.CancelAfter(TimeoutMS);
            await Task.WhenAll(inTran, nonTran);

            ClassicAssert.IsTrue(inTran.IsCompletedSuccessfully);
            ClassicAssert.IsTrue(nonTran.IsCompletedSuccessfully);
        }

        /// <summary>
        /// Helper which sets up a transaction, queues up a provided command, and then checks that the transaction aborts.
        /// </summary>
        /// <returns></returns>
        private static async Task CheckForbiddenInTransactionAsync(Func<IDatabase, Task<RedisResult>> queueCommand)
        {
            var config = TestUtils.GetConfig(allowAdmin: true);
            config.HeartbeatInterval = TimeSpan.MaxValue; // Keep the PINGs out of the transactions
            using var redis = await ConnectionMultiplexer.ConnectAsync(config).ConfigureAwait(false);

            var db = redis.GetDatabase();

            ClassicAssert.IsTrue(await db.StringSetAsync("foo", "bar").ConfigureAwait(false));

            var startTran = (string)await db.ExecuteAsync("MULTI").ConfigureAwait(false);
            ClassicAssert.AreEqual("OK", startTran);

            var exc = ClassicAssert.ThrowsAsync<RedisServerException>(() => queueCommand(db));
            ClassicAssert.IsTrue(exc.Message.EndsWith(" is currently unsupported inside a transaction."));
        }

        ///// <summary>
        ///// Helper which sets up transactions, forces a dangerous mutation, runs the provided command, and then reports deadlocks.
        ///// 
        ///// On no deadlock, returns the result of the queued command.
        ///// </summary>
        //private static async Task<RedisResult> RunInTransactionAsync(string mutateKey, Func<IDatabase, Task<RedisResult>> queueCommand)
        //{
        //    var config = TestUtils.GetConfig(allowAdmin: true);
        //    config.HeartbeatInterval = TimeSpan.MaxValue; // Keep the PINGs out of the transactions

        //    while (true)
        //    {
        //        using (var redis = await ConnectionMultiplexer.ConnectAsync(config).ConfigureAwait(false))
        //        {
        //            try
        //            {
        //                var db = redis.GetDatabase(0);

        //                var startTran = (string)await db.ExecuteAsync("MULTI").ConfigureAwait(false);
        //                ClassicAssert.AreEqual("OK", startTran);
        //                var setTran = (string)await db.ExecuteAsync("SET", [mutateKey, "x"]).ConfigureAwait(false);
        //                ClassicAssert.AreEqual("QUEUED", setTran);

        //                var commandTran = (string)await queueCommand(db).ConfigureAwait(false);
        //                ClassicAssert.AreEqual("QUEUED", commandTran);

        //                var execTask = db.ExecuteAsync("EXEC");
        //                var timeoutTask = Task.Delay(TimeSpan.FromSeconds(1));

        //                _ = await Task.WhenAny(execTask, timeoutTask).ConfigureAwait(false);
        //                ClassicAssert.IsTrue(execTask.IsCompletedSuccessfully, "Transaction deadlocked, EXEC did not complete in time");

        //                var execTran = (RedisResult[])await execTask.ConfigureAwait(false);
        //                ClassicAssert.AreEqual(2, execTran.Length);
        //                ClassicAssert.AreEqual("OK", (string)execTran[0]);

        //                return execTran[1];
        //            }
        //            catch (RedisConnectionException e) when (e.InnerException?.Message?.Contains("PING: SimpleString: QUEUED") ?? false)
        //            {
        //                // SE.Redis fights us a bit here by injecting PINGs - give us one clean retry
        //                continue;
        //            }
        //            finally
        //            {
        //                redis.Close(allowCommandsToComplete: false);
        //            }
        //        }
        //    }
        //}

        /// <summary>
        /// Helper which sets up transactions, forces a dangerous mutation, runs the provided command, and then reports deadlocks.
        /// 
        /// On no deadlock, returns the result of the queued command.
        /// </summary>
        private static async Task<TResult> RunInTransactionAsync<TResult>(string mutateKey, Func<GarnetClientSession, Task<string>> queueCommand, Func<ReadOnlySpan<string>, TResult> mapResult)
        {
            using var session = TestUtils.GetGarnetClientSession();

            await session.ConnectAsync().ConfigureAwait(false);

            var startTran = await session.ExecuteAsync("MULTI").ConfigureAwait(false);
            ClassicAssert.AreEqual("OK", startTran);
            var setTran = (string)await session.ExecuteAsync("SET", mutateKey, "x").ConfigureAwait(false);
            ClassicAssert.AreEqual("QUEUED", setTran);

            var commandTran = (string)await queueCommand(session).ConfigureAwait(false);
            ClassicAssert.AreEqual("QUEUED", commandTran);

            var execTask = session.ExecuteForArrayAsync("EXEC");
            var timeoutTask = Task.Delay(TimeSpan.FromSeconds(1));

            _ = await Task.WhenAny(execTask, timeoutTask).ConfigureAwait(false);
            ClassicAssert.IsTrue(execTask.IsCompletedSuccessfully, "Transaction deadlocked, EXEC did not complete in time");

            var execTran = await execTask.ConfigureAwait(false);
            ClassicAssert.AreEqual(2, execTran.Length);
            ClassicAssert.AreEqual("OK", execTran[0]);

            var res = execTran[1].Split(", ");

            return mapResult(res);
        }
    }
}