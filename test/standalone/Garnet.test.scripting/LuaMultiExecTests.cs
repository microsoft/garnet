// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Garnet.server;
using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// Scripts queued with MULTI run while EXEC holds the transaction's locks, so they must use those locks.
    /// </summary>
    [TestFixture(false)]
    [TestFixture(true)]
    public class LuaMultiExecTests(bool luaTransactionMode) : TestBase
    {
        private GarnetServer server;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            StartServer();
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            server = null;
            TestUtils.OnTearDown();
        }

        private void StartServer(bool enableAOF = false, bool tryRecover = false, bool enableCluster = false, int sublogCount = 1)
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableLua: true, luaTransactionMode: luaTransactionMode,
                enableAOF: enableAOF, tryRecover: tryRecover, enableCluster: enableCluster, aofPhysicalSublogCount: sublogCount);
            server.Start();
        }

        /// <summary>Runs the commands in a transaction and returns the formatted reply of EXEC.</summary>
        private static string Transaction(IDatabase db, params string[][] commands)
        {
            var transaction = db.CreateTransaction();
            var replies = commands.Select(command => transaction.ExecuteAsync(command[0], command[1..])).ToArray();
            Assert.That(transaction.Execute(), Is.True);
            return Format(replies.Select(reply => reply.IsFaulted ? reply.Exception.InnerException.Message : Format(reply.Result)));
        }

        private static string Send(IDatabase db, params string[] command) => Format(db.Execute(command[0], command[1..]));

        private static string Format(RedisResult result)
            => result.IsNull ? "(nil)" : result.Length >= 0 ? Format(((RedisResult[])result).Select(Format)) : result.ToString();

        private static string Format(IEnumerable<string> items) => $"[{string.Join(", ", items)}]";

        private static string[] Eval(string script, params string[] keys) => ["EVAL", script, keys.Length.ToString(), .. keys];

        [Test]
        [TestCase("return KEYS[1]", "k")]
        [TestCase("return redis.call('SET', KEYS[1], 'v')", "OK")]
        [TestCase("return redis.call('GET', KEYS[1])", "(nil)")]
        [TestCase("return redis.call('INCR', KEYS[1])", "1")]
        [TestCase("return redis.call('LPUSH', KEYS[1], 'a', 'b')", "2")]
        [TestCase("redis.call('HSET', KEYS[1], 'f', 'v'); return redis.call('HGET', KEYS[1], 'f')", "v")]
        [TestCase("redis.call('SADD', KEYS[1], 'a'); return redis.call('SMEMBERS', KEYS[1])", "[a]")]
        [TestCase("redis.call('SET', KEYS[1], 'v'); return redis.call('EXPIRE', KEYS[1], 100)", "1")]
        [TestCase("redis.call('SET', KEYS[1], 'v'); return redis.call('SCAN', '0')[2]", "[k]")]
        [TestCase("redis.call('SET', KEYS[1], 'v'); return redis.call('DBSIZE')", "1")]
        [TestCase("redis.call('GEOADD', KEYS[1], '13', '38', 'm'); return redis.call('GEORADIUS', KEYS[1], '13', '38', '1', 'km', 'ASC')", "[m]")]
        public void ScriptUsesItsKeyAndReleasesIt(string script, string expected)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            Assert.That(Transaction(client, Eval(script, "k")), Is.EqualTo($"[{expected}]"));

            using var otherRedis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var other = otherRedis.GetDatabase(0);
            Assert.That(Send(other, "SET", "k", "after"), Is.EqualTo("OK"));
            Assert.That(Send(client, "GET", "k"), Is.EqualTo("after"));
        }

        [Test]
        public void EvalShaInTransaction()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var sha = Send(client, "SCRIPT", "LOAD", "return redis.call('INCR', KEYS[1])");
            Assert.That(Transaction(client, ["EVALSHA", sha, "1", "k"], ["EVALSHA", sha, "1", "k"]), Is.EqualTo("[1, 2]"));
        }

        [Test]
        public void ScriptSeesEarlierCommandsAndLaterCommandsSeeTheScript()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var reply = Transaction(client, ["SET", "k", "5"],
                Eval("return redis.call('INCR', KEYS[1])", "k"),
                ["INCR", "k"],
                ["RPUSH", "list", "a"],
                Eval("redis.call('RPUSH', KEYS[2], redis.call('GET', KEYS[1])); return redis.call('LRANGE', KEYS[2], 0, -1)", "k", "list"),
                ["GET", "k"]);
            Assert.That(reply, Is.EqualTo("[OK, 6, 7, 1, [a, 7], 7]"));
        }

        [Test]
        public void ScriptUsesKeysItDidNotDeclare()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var reply = Transaction(client, ["SET", "k", "1"],
                Eval("redis.call('SET', 'undeclared', 'v'); return redis.call('INCR', 'k')"),
                ["GET", "undeclared"]);
            Assert.That(reply, Is.EqualTo("[OK, 2, v]"));
        }

        [Test]
        public void ScriptErrorReleasesTheKey()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var reply = Transaction(client, Eval("redis.call('SET', KEYS[1], 'v'); error('failed')", "k"),
                Eval("return redis.call('LPUSH', KEYS[1], 'v')", "k"),
                ["GET", "k"]);
            Assert.That(reply, Does.Contain("failed").And.Contain("WRONGTYPE").And.EndsWith(", v]"));

            using var otherRedis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var other = otherRedis.GetDatabase(0);
            Assert.That(Send(other, "SET", "k", "after"), Is.EqualTo("OK"));
        }

        [Test]
        public void SameScriptRunsInsideAndOutsideATransaction()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var incr = Eval("return redis.call('INCR', KEYS[1])", "k");
            Assert.That(Send(client, incr), Is.EqualTo("1"));
            Assert.That(Transaction(client, incr), Is.EqualTo("[2]"));
            Assert.That(Send(client, incr), Is.EqualTo("3"));
            Assert.That(Transaction(client, incr), Is.EqualTo("[4]"));
        }

        [Test]
        public void RepliesDoNotDependOnTheTransaction()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            foreach (var command in new[] { "'SET', 'k', 'v'", "'SET', 'k', 'v', 'EX', '100'", "'GET', 'k'", "'GET', 'missing'" })
            {
                var eval = Eval($"return cjson.encode(redis.call({command}))", "k");
                var expected = Send(client, eval);
                Assert.That(Transaction(client, eval), Is.EqualTo($"[{expected}]"), command);
                Assert.That(Transaction(client, Eval(eval[1])), Is.EqualTo($"[{expected}]"), $"{command}, undeclared");
            }
        }

        [Test]
        public void ScriptWritesWatchedKey()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            var transaction = db.CreateTransaction();
            _ = transaction.AddCondition(Condition.KeyNotExists("k"));
            var reply = transaction.ScriptEvaluateAsync("return redis.call('INCR', KEYS[1])", ["k"]);
            Assert.That(transaction.Execute(), Is.True);
            Assert.That((int)reply.Result, Is.EqualTo(1));
        }

        [Test]
        public void ConnectionKeepsItsProtocolVersion()
        {
            var config = TestUtils.GetConfig(allowAdmin: true);
            config.Protocol = RedisProtocol.Resp3;
            using var redis = ConnectionMultiplexer.Connect(config);
            var db = redis.GetDatabase(0);
            _ = db.SortedSetAdd("z", "m", 1.5);

            // Scripts run with RESP2, where scores are strings, while the connection still gets RESP3 replies
            var transaction = db.CreateTransaction();
            var script = transaction.ScriptEvaluateAsync("return type(redis.call('ZSCORE', KEYS[1], 'm'))", ["z"]);
            var score = transaction.ExecuteAsync("ZSCORE", "z", "m");
            Assert.That(transaction.Execute(), Is.True);
            Assert.That((string)script.Result, Is.EqualTo("string"));
            Assert.That(score.Result.Resp3Type, Is.EqualTo(ResultType.Double));
        }

        [Test]
        public void ScriptsUseTheirOwnDatabase()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var script = "redis.call('SET', KEYS[1], 'v'); redis.call('SELECT', '2'); redis.call('SET', KEYS[1], 'other'); "
                + "redis.call('SELECT', '1'); return redis.call('GET', KEYS[1])";
            Assert.That(Transaction(redis.GetDatabase(1), Eval(script, "k"), ["GET", "k"]), Is.EqualTo("[v, v]"));
            Assert.That(Send(redis.GetDatabase(0), "GET", "k"), Is.EqualTo("(nil)"));
            Assert.That(Send(redis.GetDatabase(2), "GET", "k"), Is.EqualTo("other"));
        }

        [Test]
        public void ScriptUsesVectorSets()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var add = "return redis.call('VADD', 'v', 'VALUES', '2', '1', '0', 'a')";
            Assert.That(Transaction(client, Eval(add, "v")), Does.Contain("Adding to a Vector Set"));
            Assert.That(Transaction(client, Eval(add)), Is.EqualTo("[1]"));
            Assert.That(Transaction(client, Eval("redis.call('RENAME', KEYS[1], KEYS[2]); return redis.call('VREM', KEYS[2], 'a')", "v", "v2")), Is.EqualTo("[1]"));
        }

        [Test]
        public void KeysCommandNeedsTheWholeKeyspaceLocked()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            _ = Send(client, "SET", "k", "v");
            var keys = "return redis.call('KEYS', '*')";

            Assert.That(Transaction(client, Eval(keys)), Is.EqualTo("[[k]]"));
            Assert.That(Transaction(client, Eval(keys, "k")), Does.Contain("KEYS from a script is unsupported"));
            Assert.That(Transaction(client, ["KEYS", "*"], Eval(keys, "k")), Is.EqualTo("[[k], [k]]"));
            Assert.That(Send(client, "SET", "k", "after"), Is.EqualTo("OK"));
        }

        [Test]
        public void OneCommandCannotMixDeclaredAndUndeclaredKeys()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var script = "return redis.call('MSET', 'k', 'v', 'undeclared', 'v')";
            Assert.That(Transaction(client, Eval(script, "k")), Does.Contain("declare all keys in KEYS"));
            Assert.That(Transaction(client, Eval(script, "k", "undeclared"), ["MGET", "k", "undeclared"]), Is.EqualTo("[OK, [v, v]]"));
        }

        [Test]
        public async Task TransactionsWithScriptsAreAtomicAsync()
        {
            const int Clients = 6, Rounds = 100;
            using var start = new Barrier(Clients);

            // Each transaction moves both counters, some of them in one script
            var tasks = new Task[Clients];
            for (var i = 0; i < Clients; i++)
            {
                var id = i;
                tasks[i] = Task.Run(() =>
                {
                    using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
                    var client = redis.GetDatabase(0);
                    _ = start.SignalAndWait(TimeSpan.FromSeconds(10));
                    for (var round = 0; round < Rounds; round++)
                    {
                        switch (id % 3)
                        {
                            case 0:
                                var reply = Transaction(client, ["INCR", "a"], Eval("return redis.call('INCR', KEYS[1])", "b"));
                                var values = reply.Trim('[', ']').Split(", ");
                                Assert.That(values[0], Is.EqualTo(values[1]), "another client ran in the middle of the transaction");
                                break;
                            case 1:
                                _ = Transaction(client, Eval("redis.call('INCR', KEYS[1]); redis.call('INCR', 'undeclared'); return redis.call('INCR', KEYS[2])", "a", "b"));
                                break;
                            default:
                                _ = Send(client, "SET", $"unrelated{round}", "v");
                                _ = Send(client, Eval("return redis.call('INCR', KEYS[1])", "c"));
                                break;
                        }
                    }
                });
            }
            await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromMinutes(1)).ConfigureAwait(false);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var reader = redis.GetDatabase(0);
            var total = (Clients / 3 * 2 * Rounds).ToString();
            Assert.That(Send(reader, "MGET", "a", "b", "c"), Is.EqualTo($"[{total}, {total}, {Clients / 3 * Rounds}]"));
        }

        [Test]
        public async Task RecoveryReplaysScriptWritesInOrderAsync()
        {
            server.Dispose();
            StartServer(enableAOF: true);

            using (var beforeRestart = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var client = beforeRestart.GetDatabase(0);
                // Replaying the script's INCR outside of the transaction would run it before SET, and lose it
                var reply = Transaction(client, ["SET", "k", "10"],
                    Eval("redis.call('SET', 'undeclared', 'v'); redis.call('RPUSH', KEYS[2], 'a'); return redis.call('INCR', KEYS[1])", "k", "list"),
                    ["INCR", "k"],
                    ["RPUSH", "list", "b"]);
                Assert.That(reply, Is.EqualTo("[OK, 11, 12, 2]"));
                _ = Transaction(client, ["GET", "keyless"], Eval("return redis.call('INCR', 'keyless')"));
            }

            _ = await server.Store.CommitAOFAsync(default).ConfigureAwait(false);
            server.Dispose(false);
            StartServer(enableAOF: true, tryRecover: true);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var recovered = redis.GetDatabase(0);
            Assert.That(Send(recovered, "MGET", "k", "undeclared", "keyless"), Is.EqualTo("[12, v, 1]"));
            Assert.That(Send(recovered, "LRANGE", "list", "0", "-1"), Is.EqualTo("[a, b]"));
        }

        [Test]
        public async Task ScriptWritesAreLoggedAsPartOfTheTransactionAsync([Values(1, 4)] int sublogCount)
        {
            server.Dispose();
            StartServer(enableAOF: true, sublogCount: sublogCount);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);
            var log = server.Provider.StoreWrapper.appendOnlyFile.Log;
            var begin = log.TailAddress;

            // The other commands only read, and the script declares nothing, but it writes to keys the transaction locks
            _ = Transaction(client, ["KEYS", "*"], Eval("redis.call('SET', 'a', '1'); redis.call('SET', 'b', '1')"));
            _ = Transaction(client, ["GET", "k"], Eval("redis.call('SET', 'k', '1')"));
            _ = await server.Store.CommitAOFAsync(default).ConfigureAwait(false);

            for (var i = 0; i < sublogCount; i++)
            {
                var types = ReadLog(log, i, begin[i]);
                Assert.That(types.Count(type => type == AofEntryType.TxnStart), Is.EqualTo(2), $"sublog {i}");
                Assert.That(types.Count(type => type == AofEntryType.TxnCommit), Is.EqualTo(2), $"sublog {i}");
            }
        }

        private static unsafe List<AofEntryType> ReadLog(GarnetLog log, int sublog, long begin)
        {
            var types = new List<AofEntryType>();
            using var scan = log.Scan(sublog, begin, log.GetTailAddress(sublog));
            while (scan.GetNext(out var record, out _, out _))
            {
                fixed (byte* ptr = record)
                    types.Add(((AofHeader*)ptr)->opType);
            }
            return types;
        }

        [Test]
        public void ClusterStillRefusesUndeclaredKeysOfOtherNodes()
        {
            server.Dispose();
            StartServer(enableCluster: true);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var client = redis.GetDatabase(0);

            // The node serves only the slot of "k"
            Assert.That(Send(client, "CLUSTER", "ADDSLOTS", "7629"), Is.EqualTo("OK"));
            Assert.That(Transaction(client, Eval("return redis.call('INCR', KEYS[1])", "k")), Is.EqualTo("[1]"));
            Assert.That(Transaction(client, ["GET", "k"], Eval("redis.call('SET', 'k', '5'); return redis.call('INCR', 'k')")), Is.EqualTo("[1, 6]"));

            foreach (var command in new[] { "'SET', 'x', 'v'", "'GET', 'x'", "'INCR', 'x'" })
                Assert.That(Transaction(client, Eval($"return redis.call({command})", "k")), Does.Contain("CLUSTERDOWN"), command);
        }
    }
}