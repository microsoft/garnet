// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#if DEBUG
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    [TestFixture]
    public class AofCheckpointTxnRecoveryTests : TestBase
    {
        private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(15);
        private const int TransactionKeys = 8;
        private const int IdleSessions = 10;
        /// <summary>Where a long-running server's multi-log sequence numbers can be, far above a restarted one's.</summary>
        private const long LongRunningSequenceNumber = 1L << 50;

        private sealed class CheckpointServer(GarnetServerOptions options, ILoggerFactory loggerFactory = null) : GarnetServer(options, loggerFactory)
        {
            internal GarnetLog Log => storeWrapper.appendOnlyFile.Log;
            internal void StartSequenceNumbersAt(long start) => storeWrapper.appendOnlyFile.seqNumGen = new SequenceNumberGenerator(start);
            internal AofAddress TailAddress => storeWrapper.appendOnlyFile.Log.TailAddress;
            internal AofAddress CheckpointAddress => storeWrapper.StoreCheckpointManager.CurrentSafeAofAddress;
            internal Task<CheckpointStatus> TakeCheckpointAsync() => storeWrapper.TakeCheckpointAsync(background: false);
        }

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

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

        // Standalone writes made after the crash, by more sessions than the crashed run opened, must not be taken as part of
        // the incomplete transaction, whether or not their sessions then run a transaction.
        [TestCase(1, false)]
        [TestCase(1, true)]
        [TestCase(2, false)]
        [TestCase(2, true)]
        public async Task RestartReplaysStandaloneWritesAfterIncompleteTransaction(int sublogCount, bool thenTransaction)
        {
            const int sessions = 4 * IdleSessions;
            await CreateCrashedAofAsync(sublogCount, LongRunningSequenceNumber);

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
                        await QueueTransactionAsync(client, $"txn:y{c}:", "1");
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

        /// <summary>
        /// Returns the transactions in the committed AOF that have no TxnCommit or TxnAbort, with the number of operations
        /// each sublog holds for them, and checks that together they hold every SET of the crashed transaction.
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

        /// <summary>Starts a transaction that sets <see cref="TransactionKeys"/> keys; the caller sends EXEC.</summary>
        private static async Task QueueTransactionAsync(GarnetClientSession session, string prefix, string value)
        {
            Assert.That(await session.ExecuteAsync("MULTI").WaitAsync(Deadline), Is.EqualTo("OK"));
            for (var i = 0; i < TransactionKeys; i++)
                Assert.That(await session.ExecuteAsync("SET", $"{prefix}{i}", value).WaitAsync(Deadline), Is.EqualTo("QUEUED"));
        }

        /// <summary>Copies a directory that a running server may still have open.</summary>
        private static void CopyDirectory(string source, string target)
        {
            _ = Directory.CreateDirectory(target);
            foreach (var file in Directory.GetFiles(source))
            {
                using var input = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
                using var output = new FileStream(Path.Combine(target, Path.GetFileName(file)), FileMode.Create, FileAccess.Write);
                input.CopyTo(output);
            }

            foreach (var directory in Directory.GetDirectories(source))
                CopyDirectory(directory, Path.Combine(target, Path.GetFileName(directory)));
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
                // No background commits, which could rewrite commit files while the crashed AOF is being copied
                commitFrequencyMs: -1,
                sublogCount: sublogCount,
                // Multi-log replay waits this long on a sublog that failed, so a failing run ends in seconds, not a minute
                replicaSyncTimeout: 5);
            options.FailOnRecoveryError = true;
            return new CheckpointServer(options, loggerFactory);
        }

        /// <summary>
        /// Leaves the test directory holding the AOF of a server that crashed in the middle of a transaction: it has the
        /// TxnStart and SET records of <c>txn:x*</c> and no TxnCommit or TxnAbort. The transaction ran on the session after
        /// <see cref="IdleSessions"/> others, so its session ID is one that a later run reaches.
        /// </summary>
        /// <remarks>
        /// The AOF is copied while the transaction is parked before TxnCommit and put back after the server stops, because
        /// the parked transaction could still commit before the server stops. DEBUG PANIC is not an option, as it
        /// exits the test host.
        /// </remarks>
        private static async Task CreateCrashedAofAsync(int sublogCount, long sequenceStart = 0)
        {
            const ExceptionInjectionType pause = ExceptionInjectionType.Aof_Pause_Before_TxnCommit;
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            var snapshot = Path.Combine(Path.GetTempPath(), Path.GetRandomFileName());
            var server = CreateAofServer(sublogCount, recover: false);
            var sessions = new List<GarnetClientSession>();
            Task<string[]> exec = null;
            try
            {
                server.Start();
                if (sublogCount > 1 && sequenceStart > 0)
                    server.StartSequenceNumbersAt(sequenceStart);

                // A session is created when its first command arrives, so each idle session sends one
                for (var i = 0; i < IdleSessions; i++)
                {
                    var idle = await ConnectSessionAsync();
                    sessions.Add(idle);
                    _ = await idle.ExecuteAsync("PING").WaitAsync(Deadline);
                }

                var incomplete = await ConnectSessionAsync();
                sessions.Add(incomplete);
                await QueueTransactionAsync(incomplete, "txn:x", "1");

                ExceptionInjectionHelper.EnableException(pause);
                exec = incomplete.ExecuteForArrayAsync("EXEC");
                await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(Deadline);

                // Commit everything the parked transaction has written, so that the copy holds it
                var tail = server.Log.TailAddress;
                await server.Log.CommitAsync().AsTask().WaitAsync(Deadline);
                for (var i = 0; i < sublogCount; i++)
                    Assert.That(server.Log.CommittedUntilAddress[i], Is.GreaterThanOrEqualTo(tail[i]));

                CopyDirectory(TestUtils.MethodTestDir, snapshot);
            }
            finally
            {
                foreach (var session in sessions)
                    session.Dispose();

                // The dropped connection faults the pending EXEC, which nothing waits for
                _ = exec?.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);

                // A parked request would block the shutdown, so release it
                ExceptionInjectionHelper.SuspendParking();
                try
                {
                    ExceptionInjectionHelper.DisableException(pause);
                    server.Dispose(false);
                }
                finally
                {
                    ExceptionInjectionHelper.ResumeParking();
                }
            }

            try
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
                CopyDirectory(snapshot, TestUtils.MethodTestDir);
            }
            finally
            {
                Directory.Delete(snapshot, recursive: true);
            }
        }

        // Recovery that ends inside a transaction says so, for each transaction, so that the log can be kept.
        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartWarnsOfIncompleteTransaction(int sublogCount)
        {
            await CreateCrashedAofAsync(sublogCount);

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

        // Session IDs are per database. An incomplete transaction in one database's AOF must not take the writes of
        // another database whose session has the same ID.
        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartKeepsWritesOfAnotherDatabase(int sublogCount)
        {
            const int sessions = 4 * IdleSessions;
            await CreateCrashedAofAsync(sublogCount);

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

        // Records written after recovery must be numbered above every record in the log, applied or not, or a later
        // recovery stops at the first one that is higher.
        [TestCase(2)]
        public async Task RestartNumbersNewRecordsAboveEveryRecordInTheLog(int sublogCount)
        {
            await CreateCrashedAofAsync(sublogCount, LongRunningSequenceNumber);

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

            Assert.That(highest, Is.GreaterThan(LongRunningSequenceNumber), "the crashed AOF must hold records with high sequence numbers");
            Assert.That(recovered.Provider.StoreWrapper.appendOnlyFile.seqNumGen.GetSequenceNumber(), Is.GreaterThanOrEqualTo(highest));
        }

        // Control: the crashed AOF on its own recovers, and the incomplete transaction is not applied.
        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartDiscardsIncompleteTransaction(int sublogCount)
        {
            await CreateCrashedAofAsync(sublogCount);

            using var recovered = CreateAofServer(sublogCount, recover: true);
            recovered.Start();
            _ = ReadOpenTransactions(recovered, sublogCount);

            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var db = reader.GetDatabase();
            for (var i = 0; i < TransactionKeys; i++)
                Assert.That(await db.KeyExistsAsync($"txn:x{i}"), Is.False, "the incomplete transaction must not be applied");
        }

        // A server without reserved session IDs let a new transaction reuse the incomplete one's ID, and such logs exist:
        // replay must still apply the later writes.
        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartReplaysWritesAfterIncompleteTransactionReusesSession(int sublogCount)
        {
            const int sessions = 4 * IdleSessions;
            await CreateCrashedAofAsync(sublogCount);

            // Commit a transaction on more sessions than the crashed run opened, so one reuses the incomplete one's session ID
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
                    await QueueTransactionAsync(client, $"txn:y{c}:", "1");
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
            for (var i = 0; i < TransactionKeys; i++)
            {
                Assert.That(await recoveredDb.KeyExistsAsync($"txn:x{i}"), Is.False, "the incomplete transaction must not be applied");
                for (var c = 0; c < sessions; c++)
                    Assert.That((string)await recoveredDb.StringGetAsync($"txn:y{c}:{i}"), Is.EqualTo("1"), $"transaction {c}");
            }
        }
    }
}
#endif