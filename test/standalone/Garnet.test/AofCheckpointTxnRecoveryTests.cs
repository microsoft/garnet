// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test
{
    [TestFixture]
    public class AofCheckpointTxnRecoveryTests : TestBase
    {
        private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(15);

        private const int TransactionKeys = 8;

        private const int IdleSessions = 10;

        /// <summary>The session ID of the incomplete transaction in the AOF; a later run reaches it by opening enough sessions.</summary>
        private const int IncompleteSessionId = IdleSessions;

        /// <summary>Where a long-running server's multi-log sequence numbers can be, far above a restarted one's.</summary>
        private const long LongRunningSequenceNumber = 1L << 50;

        private sealed class CheckpointServer(GarnetServerOptions options, ILoggerFactory loggerFactory = null) : GarnetServer(options, loggerFactory)
        {
            internal GarnetLog Log => storeWrapper.appendOnlyFile.Log;
            internal GarnetLog LogOf(int dbId)
            {
                Assert.That(storeWrapper.TryGetDatabase(dbId, out var database), Is.True, $"database {dbId} must exist");
                return database.AppendOnlyFile.Log;
            }
            internal void StartSequenceNumbersAt(long start) => storeWrapper.appendOnlyFile.seqNumGen = new SequenceNumberGenerator(start);
            internal AofAddress TailAddress => storeWrapper.appendOnlyFile.Log.TailAddress;
            internal AofAddress CheckpointAddress => storeWrapper.StoreCheckpointManager.CurrentSafeAofAddress;
            internal Task<CheckpointStatus> TakeCheckpointAsync() => storeWrapper.TakeCheckpointAsync(background: false);
        }

        /// <summary>The writer pulses the epoch only to make room for records larger than a page, and these are small.</summary>
        private readonly struct NoEpoch : IEpochAccessor
        {
            public bool TrySuspend() => false;
            public void Resume() { }
        }

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        /// <summary>
        /// Returns the transactions in the committed AOF that have no TxnCommit or TxnAbort, with the number of operations
        /// each sublog holds for them, and checks that together they hold every SET of the incomplete transaction.
        /// </summary>
        private static List<(int SessionId, int Operations)> ReadOpenTransactions(CheckpointServer server, int sublogCount)
        {
            var result = new List<(int SessionId, int Operations)>();
            for (var sublog = 0; sublog < sublogCount; sublog++)
            {
                var open = new Dictionary<int, int>();
                using var scan = server.Log.ScanSingle(sublog, server.Log.GetSubLog(sublog).BeginAddress,
                    server.Log.CommittedUntilAddress[sublog], recover: false);
                while (scan.GetNext(out var entry, out _, out _, out _))
                {
                    var header = MemoryMarshal.Read<AofHeader>(entry);
                    if (header.opType == AofEntryType.TxnStart)
                        open[header.sessionID] = 0;
                    else if (header.opType is AofEntryType.TxnCommit or AofEntryType.TxnAbort)
                        _ = open.Remove(header.sessionID);
                    else if (open.ContainsKey(header.sessionID))
                        open[header.sessionID]++;
                }

                result.AddRange(open.Select(static txn => (txn.Key, txn.Value)));
            }

            Assert.That(result.Sum(static txn => txn.Operations), Is.EqualTo(TransactionKeys), "the AOF must hold the incomplete transaction");
            return result;
        }

        private static async Task<GarnetClientSession> ConnectSessionAsync()
        {
            var session = TestUtils.GetGarnetClientSession();
            await session.ConnectAsync().WaitAsync(Deadline);
            return session;
        }

        /// <summary>Starts a transaction that sets the given keys; the caller sends EXEC.</summary>
        private static async Task QueueTransactionAsync(GarnetClientSession session, IEnumerable<string> keys, string value)
        {
            Assert.That(await session.ExecuteAsync("MULTI").WaitAsync(Deadline), Is.EqualTo("OK"));
            foreach (var key in keys)
                Assert.That(await session.ExecuteAsync("SET", key, value).WaitAsync(Deadline), Is.EqualTo("QUEUED"));
        }

        private static CheckpointServer CreateAofServer(int sublogCount, bool recover, ILoggerFactory loggerFactory = null)
        {
            var options = TestUtils.GetGarnetServerOptions(
                checkpointDir: TestUtils.MethodTestDir,
                logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint,
                enableCluster: false,
                enableAOF: true,
                tryRecover: recover,
                compactionType: LogCompactionType.None,
                // No background commits, so the AOF holds only what a test writes and commits
                commitFrequencyMs: -1,
                sublogCount: sublogCount,
                // Multi-log replay waits this long on a sublog that failed, so a failing run ends in seconds, not a minute
                replicaSyncTimeout: 5);
            options.FailOnRecoveryError = true;
            return new CheckpointServer(options, loggerFactory);
        }

        /// <summary>
        /// Keys for a transaction, named with the prefix, that alternate between the sublogs so that the transaction has a
        /// group in each, as one that locked keys of every sublog does. Names that all hash to one sublog would leave the
        /// others untested.
        /// </summary>
        private static string[] SpanningKeys(string prefix, int sublogCount)
        {
            var keys = new List<string>();
            for (var candidate = 0; keys.Count < TransactionKeys; candidate++)
            {
                var key = $"{prefix}{candidate}";
                var sublog = (int)((ulong)GarnetLog.HASH(System.Text.Encoding.ASCII.GetBytes(key)) % (uint)sublogCount);
                if (sublog == keys.Count % sublogCount)
                    keys.Add(key);
            }

            return [.. keys];
        }

        /// <summary>The keys of the incomplete transaction in the AOF that <see cref="WriteIncompleteTransactionAof"/> writes.</summary>
        private static string[] IncompleteTransactionKeys(int sublogCount) => SpanningKeys("txn:x", sublogCount);

        /// <summary>
        /// Leaves the test directory holding the AOF of a server that died in the middle of a transaction, written with the
        /// server's own AOF writer: the TxnStart and SET records of <see cref="IncompleteTransactionKeys"/> on session <see cref="IncompleteSessionId"/>,
        /// and no TxnCommit or TxnAbort. The records go to the AOF of database <paramref name="dbId"/>.
        /// </summary>
        private static unsafe void WriteIncompleteTransactionAof(int sublogCount, long sequenceStart = 0, int dbId = 0)
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            var server = CreateAofServer(sublogCount, recover: false);
            try
            {
                server.Start();
                if (sublogCount > 1 && sequenceStart > 0)
                    server.StartSequenceNumbersAt(sequenceStart);

                // A database is created by the first SELECT of it
                if (dbId > 0)
                {
                    using var connection = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                    _ = connection.GetDatabase(dbId).KeyExists("create-database");
                }

                var log = server.LogOf(dbId);
                var keys = IncompleteTransactionKeys(sublogCount).Select(static key => System.Text.Encoding.ASCII.GetBytes(key)).ToArray();

                // The sublogs and replay tasks the transaction touches, as the transaction manager computes them for its locked keys
                var physical = 0UL;
                var participants = 0;
                BitVector[] virtualAccess = null;
                if (log.Size > 1 || log.ReplayTaskCount > 1)
                {
                    virtualAccess = [.. Enumerable.Range(0, log.Size).Select(static _ => new BitVector(AofShardedLogTransactionHeader.ReplayTaskAccessVectorBytes))];
                    foreach (var key in keys)
                    {
                        var hash = GarnetLog.HASH(key);
                        var sublog = log.GetPhysicalSublogIdx(hash);
                        physical |= 1UL << sublog;
                        participants += virtualAccess[sublog].SetBit(log.GetReplayTaskIdx(hash)) ? 1 : 0;
                    }
                }

                Assert.That(physical, Is.EqualTo((1UL << log.Size) - 1).Or.EqualTo(0UL), "the transaction must touch every sublog");
                log.EnqueueTxn(AofEntryType.TxnStart, 1, IncompleteSessionId, physical, virtualAccess, participants);
                var epoch = new NoEpoch();
                foreach (var key in keys)
                {
                    var value = System.Text.Encoding.ASCII.GetBytes("1");
                    var input = new StringInput(RespCommand.SET);
                    log.Enqueue(AofEntryType.StoreUpsert, 1, IncompleteSessionId, key, value, ref input, epoch, out _);
                }

                log.Commit(spinWait: true);
            }
            finally
            {
                server.Dispose(false);
            }
        }

        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartDiscardsIncompleteTransaction(int sublogCount)
        {
            WriteIncompleteTransactionAof(sublogCount);

            using var recovered = CreateAofServer(sublogCount, recover: true);
            recovered.Start();
            _ = ReadOpenTransactions(recovered, sublogCount);

            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var db = reader.GetDatabase();
            foreach (var key in IncompleteTransactionKeys(sublogCount))
                Assert.That(await db.KeyExistsAsync(key), Is.False, "the incomplete transaction must not be applied");
        }

        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartReplaysWritesAfterIncompleteTransactionReusesSession(int sublogCount)
        {
            const int sessions = 4 * IdleSessions;
            WriteIncompleteTransactionAof(sublogCount);

            // Commit a transaction on more sessions than its ID, so one reuses the incomplete transaction's session ID
            var second = CreateAofServer(sublogCount, recover: true);
            var clients = new List<GarnetClientSession>();
            List<(int SessionId, int Operations)> incomplete;
            try
            {
                second.Start();
                incomplete = ReadOpenTransactions(second, sublogCount);
                second.Provider.StoreWrapper.store.ClearReservedSessionIds();
                for (var c = 0; c < sessions; c++)
                {
                    var client = await ConnectSessionAsync();
                    clients.Add(client);
                    await QueueTransactionAsync(client, SpanningKeys($"txn:y{c}:", sublogCount), "1");
                    Assert.That((await client.ExecuteForArrayAsync("EXEC").WaitAsync(Deadline)).Length, Is.EqualTo(TransactionKeys));
                }

                using var writer = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig(allowAdmin: true));
                var db = writer.GetDatabase();
                Assert.That(await db.StringSetAsync("post-restart", "committed"), Is.True);
                _ = await db.ExecuteAsync("COMMITAOF");
            }
            finally
            {
                foreach (var client in clients)
                    client.Dispose();
                second.Dispose(false);
            }

            // Replay must apply the writes from the second run
            var log = new CapturingLogger();
            using var loggerFactory = LoggerFactory.Create(builder => builder.AddProvider(new CapturingLoggerProvider(log)));
            using var recovered = CreateAofServer(sublogCount, recover: true, loggerFactory);
            recovered.Start();

            // The second run must have reused the session ID, so that replay discarded the incomplete transaction
            var discarded = log.Entries
                .Where(static entry => entry.Level == LogLevel.Warning && entry.Message.Contains("incomplete transaction"))
                .Select(static entry => (int.Parse(entry.Field("sessionId")), int.Parse(entry.Field("count"))));
            Assert.That(discarded, Is.EquivalentTo(incomplete));

            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var recoveredDb = reader.GetDatabase();
            Assert.That((string)await recoveredDb.StringGetAsync("post-restart"), Is.EqualTo("committed"));
            var incompleteKeys = IncompleteTransactionKeys(sublogCount);
            for (var i = 0; i < TransactionKeys; i++)
            {
                Assert.That(await recoveredDb.KeyExistsAsync(incompleteKeys[i]), Is.False, "the incomplete transaction must not be applied");
                for (var c = 0; c < sessions; c++)
                    Assert.That((string)await recoveredDb.StringGetAsync(SpanningKeys($"txn:y{c}:", sublogCount)[i]), Is.EqualTo("1"), $"transaction {c}");
            }
        }

        [TestCase(1, false)]
        [TestCase(1, true)]
        [TestCase(2, false)]
        [TestCase(2, true)]
        public async Task RestartReplaysStandaloneWritesAfterIncompleteTransaction(int sublogCount, bool thenTransaction)
        {
            const int sessions = 4 * IdleSessions;
            WriteIncompleteTransactionAof(sublogCount, LongRunningSequenceNumber);

            var second = CreateAofServer(sublogCount, recover: true);
            var clients = new List<GarnetClientSession>();
            try
            {
                second.Start();
                for (var c = 0; c < sessions; c++)
                {
                    var client = await ConnectSessionAsync();
                    clients.Add(client);
                    Assert.That(await client.ExecuteAsync("SET", $"single:{c}", "1").WaitAsync(Deadline), Is.EqualTo("OK"));
                    if (thenTransaction)
                    {
                        await QueueTransactionAsync(client, SpanningKeys($"txn:y{c}:", sublogCount), "1");
                        Assert.That((await client.ExecuteForArrayAsync("EXEC").WaitAsync(Deadline)).Length, Is.EqualTo(TransactionKeys));
                    }
                }

                using var writer = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig(allowAdmin: true));
                _ = await writer.GetDatabase().ExecuteAsync("COMMITAOF");
            }
            finally
            {
                foreach (var client in clients)
                    client.Dispose();
                second.Dispose(false);
            }

            using var recovered = CreateAofServer(sublogCount, recover: true);
            recovered.Start();
            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var db = reader.GetDatabase();
            var lost = new List<int>();
            for (var c = 0; c < sessions; c++)
            {
                if (!await db.KeyExistsAsync($"single:{c}"))
                    lost.Add(c);
            }

            Assert.That(lost, Is.Empty, "committed standalone writes were not replayed");
        }
        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartWarnsOfIncompleteTransaction(int sublogCount)
        {
            WriteIncompleteTransactionAof(sublogCount);

            var log = new CapturingLogger();
            using var loggerFactory = LoggerFactory.Create(builder => builder.AddProvider(new CapturingLoggerProvider(log)));
            using var recovered = CreateAofServer(sublogCount, recover: true, loggerFactory);
            recovered.Start();
            var incomplete = ReadOpenTransactions(recovered, sublogCount);
            Assert.That(incomplete, Is.Not.Empty);

            var warned = log.Entries
                .Where(static entry => entry.Level == LogLevel.Warning && entry.Message.Contains("replay ended with an unfinished transaction"))
                .ToArray();

            // One warning per session, with the operations of all its sublogs
            var expected = incomplete.GroupBy(static txn => txn.SessionId).Select(static txn => (txn.Key, txn.Sum(static t => t.Operations)));
            Assert.That(warned.Select(static entry => (int.Parse(entry.Field("sessionId")), int.Parse(entry.Field("count")))), Is.EquivalentTo(expected));
        }
        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartKeepsWritesOfAnotherDatabase(int sublogCount)
        {
            const int sessions = 4 * IdleSessions;
            WriteIncompleteTransactionAof(sublogCount);

            var second = CreateAofServer(sublogCount, recover: true);
            var clients = new List<GarnetClientSession>();
            try
            {
                second.Start();
                for (var c = 0; c < sessions; c++)
                {
                    var client = await ConnectSessionAsync();
                    clients.Add(client);
                    Assert.That(await client.ExecuteAsync("SELECT", "1").WaitAsync(Deadline), Is.EqualTo("OK"));
                    Assert.That(await client.ExecuteAsync("SET", $"other:{c}", "1").WaitAsync(Deadline), Is.EqualTo("OK"));
                }

                using var writer = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig(allowAdmin: true));
                _ = await writer.GetDatabase(0).ExecuteAsync("COMMITAOF");
                _ = await writer.GetDatabase(1).ExecuteAsync("COMMITAOF");
            }
            finally
            {
                foreach (var client in clients)
                    client.Dispose();
                second.Dispose(false);
            }

            using var recovered = CreateAofServer(sublogCount, recover: true);
            recovered.Start();
            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var db = reader.GetDatabase(1);
            var lost = new List<int>();
            for (var c = 0; c < sessions; c++)
            {
                if (!await db.KeyExistsAsync($"other:{c}"))
                    lost.Add(c);
            }

            Assert.That(lost, Is.Empty, "writes to the other database were lost");
        }

        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartKeepsWritesAfterIncompleteTransactionOfAnotherDatabase(int sublogCount)
        {
            const int sessions = 4 * IdleSessions;
            WriteIncompleteTransactionAof(sublogCount, dbId: 1);

            var second = CreateAofServer(sublogCount, recover: true);
            var clients = new List<GarnetClientSession>();
            try
            {
                second.Start();
                for (var c = 0; c < sessions; c++)
                {
                    var client = await ConnectSessionAsync();
                    clients.Add(client);
                    Assert.That(await client.ExecuteAsync("SELECT", "1").WaitAsync(Deadline), Is.EqualTo("OK"));
                    Assert.That(await client.ExecuteAsync("SET", $"other:{c}", "1").WaitAsync(Deadline), Is.EqualTo("OK"));
                }

                using var writer = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig(allowAdmin: true));
                _ = await writer.GetDatabase(0).ExecuteAsync("COMMITAOF");
                _ = await writer.GetDatabase(1).ExecuteAsync("COMMITAOF");
            }
            finally
            {
                foreach (var client in clients)
                    client.Dispose();
                second.Dispose(false);
            }

            using var recovered = CreateAofServer(sublogCount, recover: true);
            recovered.Start();
            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var db = reader.GetDatabase(1);
            var lost = new List<int>();
            for (var c = 0; c < sessions; c++)
            {
                if (!await db.KeyExistsAsync($"other:{c}"))
                    lost.Add(c);
            }

            foreach (var key in IncompleteTransactionKeys(sublogCount))
                Assert.That(await db.KeyExistsAsync(key), Is.False, "the incomplete transaction must not be applied");

            Assert.That(lost, Is.Empty, "writes to the database of the incomplete transaction were lost");
        }
        [TestCase(2)]
        public async Task RestartNumbersNewRecordsAboveEveryRecordInTheLog(int sublogCount)
        {
            WriteIncompleteTransactionAof(sublogCount, LongRunningSequenceNumber);

            using var recovered = CreateAofServer(sublogCount, recover: true);
            recovered.Start();

            var highest = 0L;
            for (var sublog = 0; sublog < sublogCount; sublog++)
            {
                using var scan = recovered.Log.ScanSingle(sublog, recovered.Log.GetSubLog(sublog).BeginAddress,
                    recovered.Log.CommittedUntilAddress[sublog], recover: false);
                while (scan.GetNext(out var entry, out _, out _, out _))
                {
                    var header = MemoryMarshal.Read<AofHeader>(entry);
                    var sequenceNumber = header.HeaderType switch
                    {
                        AofHeaderType.ShardedHeader or AofHeaderType.ShardedChunkHeader => MemoryMarshal.Read<AofShardedHeader>(entry).sequenceNumber,
                        AofHeaderType.ShardedLogTransactionHeader => MemoryMarshal.Read<AofShardedLogTransactionHeader>(entry).shardedHeader.sequenceNumber,
                        _ => 0L,
                    };
                    highest = Math.Max(highest, sequenceNumber);
                }
            }

            Assert.That(highest, Is.GreaterThan(LongRunningSequenceNumber), "the AOF must hold records with high sequence numbers");
            Assert.That(recovered.Provider.StoreWrapper.appendOnlyFile.seqNumGen.GetSequenceNumber(), Is.GreaterThanOrEqualTo(highest));
        }

#if DEBUG
        [TestCase(true, false, 1)]
        [TestCase(true, true, 1)]
        [TestCase(false, true, 1)]
        [TestCase(true, true, 2)]
        public async Task RestartReplaysCommittedWritesAfterCheckpoint(bool checkpointDuringTransaction, bool failOnRecoveryError, int sublogCount)
        {
            const ExceptionInjectionType pause = ExceptionInjectionType.Aof_Pause_After_TxnStart;
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            CheckpointServer CreateServer(bool recover)
            {
                var options = TestUtils.GetGarnetServerOptions(
                    checkpointDir: TestUtils.MethodTestDir,
                    logDir: TestUtils.MethodTestDir,
                    endpoint: TestUtils.EndPoint,
                    enableCluster: false,
                    enableAOF: true,
                    tryRecover: recover,
                    compactionType: LogCompactionType.None,
                    sublogCount: sublogCount);
                options.FailOnRecoveryError = failOnRecoveryError;
                return new CheckpointServer(options);
            }

            var server = CreateServer(recover: false);
            try
            {
                server.Start();
                using var writer = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig(allowAdmin: true));
                var db = writer.GetDatabase();
                Assert.That(await db.StringIncrementAsync("counter"), Is.EqualTo(1));

                var transaction = db.CreateTransaction();
                var incrementX = transaction.StringIncrementAsync("txn:{pair}:x");
                var incrementY = transaction.StringIncrementAsync("txn:{pair}:y");
                if (checkpointDuringTransaction)
                    ExceptionInjectionHelper.EnableException(pause);
                var execute = transaction.ExecuteAsync();
                Task<CheckpointStatus> save = null;
                try
                {
                    if (checkpointDuringTransaction)
                    {
                        await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(Deadline);
                        var cutoff = server.TailAddress;
                        save = server.TakeCheckpointAsync();
                        // With compaction disabled, checkpoint initiation captures its cutoff before yielding.
                        Assert.That(server.CheckpointAddress.Equals(cutoff), Is.True,
                            "The checkpoint must capture the tail while the transaction is still parked.");
                    }
                }
                finally
                {
                    if (checkpointDuringTransaction)
                    {
                        ExceptionInjectionHelper.SuspendParking();
                        try
                        {
                            ExceptionInjectionHelper.DisableException(pause);
                            await execute.WaitAsync(Deadline);
                        }
                        finally
                        {
                            ExceptionInjectionHelper.ResumeParking();
                        }
                    }
                }

                Assert.That(await execute.WaitAsync(Deadline), Is.True);
                Assert.That(await incrementX, Is.EqualTo(1));
                Assert.That(await incrementY, Is.EqualTo(1));
                save ??= server.TakeCheckpointAsync();
                Assert.That(await save.WaitAsync(Deadline), Is.EqualTo(CheckpointStatus.Success));

                Assert.That(await db.StringIncrementAsync("counter"), Is.EqualTo(2));
                Assert.That(await db.StringSetAsync("post-checkpoint", "committed"), Is.True);
                _ = await db.ExecuteAsync("COMMITAOF");
            }
            finally
            {
                server.Dispose(false);
            }

            using var recovered = CreateServer(recover: true);
            recovered.Start();
            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var recoveredDb = reader.GetDatabase();
            Assert.That((long)await recoveredDb.StringGetAsync("txn:{pair}:x"), Is.EqualTo(1));
            Assert.That((long)await recoveredDb.StringGetAsync("txn:{pair}:y"), Is.EqualTo(1));
            Assert.That((long)await recoveredDb.StringGetAsync("counter"), Is.EqualTo(2));
            Assert.That((string)await recoveredDb.StringGetAsync("post-checkpoint"), Is.EqualTo("committed"));
        }
#endif
    }
}