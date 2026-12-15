// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#if DEBUG
using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    [TestFixture]
    public class AofCheckpointTxnRecoveryTests : TestBase
    {
        private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(15);
        private const int TransactionKeys = 8;

        private sealed class CheckpointServer(GarnetServerOptions options) : GarnetServer(options)
        {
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

        private static byte[] Resp(params string[] args)
        {
            var text = $"*{args.Length}\r\n";
            foreach (var arg in args)
                text += $"${arg.Length}\r\n{arg}\r\n";
            return System.Text.Encoding.ASCII.GetBytes(text);
        }

        private static async Task<System.Net.Sockets.TcpClient> ConnectRawAsync()
        {
            var client = new System.Net.Sockets.TcpClient();
            await client.ConnectAsync((System.Net.IPEndPoint)TestUtils.EndPoint).WaitAsync(Deadline);
            return client;
        }

        /// <summary>Sends the commands on a raw connection (one server session) and reads the given number of reply lines.</summary>
        private static async Task SendAsync(System.Net.Sockets.TcpClient client, string[][] commands, int replyLines)
        {
            var stream = client.GetStream();
            foreach (var command in commands)
                await stream.WriteAsync(Resp(command)).AsTask().WaitAsync(Deadline);

            var buffer = new byte[4096];
            var lines = 0;
            while (lines < replyLines)
            {
                var count = await stream.ReadAsync(buffer).AsTask().WaitAsync(Deadline);
                Assert.That(count, Is.GreaterThan(0), "the connection closed before the whole reply arrived");
                for (var i = 0; i < count; i++)
                {
                    if (buffer[i] == (byte)'\n')
                        lines++;
                }
            }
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

        // The first run leaves an incomplete transaction in the AOF. The second run commits transactions on enough
        // sessions that one reuses the incomplete transaction's session ID, and the third run replays both.
        [TestCase(1)]
        [TestCase(2)]
        public async Task RestartReplaysWritesAfterIncompleteTransactionReusesSession(int sublogCount)
        {
            const ExceptionInjectionType pause = ExceptionInjectionType.Aof_Pause_After_TxnStart;
            const int idleSessions = 10;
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
                    commitFrequencyMs: 1,
                    sublogCount: sublogCount);
                options.FailOnRecoveryError = true;
                return new CheckpointServer(options);
            }

            string[][] Transaction(string prefix, string value)
            {
                var commands = new List<string[]> { new[] { "MULTI" } };
                for (var i = 0; i < TransactionKeys; i++)
                    commands.Add(["SET", $"{prefix}{i}", value]);
                commands.Add(["EXEC"]);
                return [.. commands];
            }

            // Run 1: copy the AOF while the transaction is parked after TxnStart, so the copy holds TxnStart and no TxnCommit.
            // The server is then stopped and the copy put back, because the released transaction could still commit before it stops.
            var snapshot = Path.Combine(Path.GetTempPath(), Path.GetRandomFileName());
            var server = CreateServer(recover: false);
            var clients = new List<System.Net.Sockets.TcpClient>();
            try
            {
                server.Start();

                // Open idle sessions first, so the incomplete transaction gets a session ID that the second run reaches later
                // (a session is created when its first command arrives)
                for (var i = 0; i < idleSessions; i++)
                {
                    var idle = await ConnectRawAsync();
                    clients.Add(idle);
                    await SendAsync(idle, [["PING"]], replyLines: 1);
                }
                var incomplete = await ConnectRawAsync();
                clients.Add(incomplete);

                ExceptionInjectionHelper.EnableException(pause);
                await SendAsync(incomplete, Transaction("txn:x", "1"), replyLines: 0);
                await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(Deadline);

                // The transaction is parked, so COMMITAOF cannot run; the 1 ms commit frequency flushes TxnStart
                await Task.Delay(500);
                CopyDirectory(TestUtils.MethodTestDir, snapshot);
            }
            finally
            {
                foreach (var client in clients)
                    client.Dispose();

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

            // Run 2: commit a transaction on more sessions than run 1 opened, so one reuses the incomplete transaction's session ID
            var second = CreateServer(recover: true);
            clients = [];
            try
            {
                second.Start();
                for (var c = 0; c < 4 * idleSessions; c++)
                {
                    var client = await ConnectRawAsync();
                    clients.Add(client);
                    await SendAsync(client, Transaction($"txn:y{c}:", "1"), replyLines: 2 * TransactionKeys + 2);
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

            // Run 3: replay must apply the writes from run 2
            using var recovered = CreateServer(recover: true);
            recovered.Start();
            using var reader = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig());
            var recoveredDb = reader.GetDatabase();
            Assert.That((string)await recoveredDb.StringGetAsync("post-restart"), Is.EqualTo("committed"));
            for (var i = 0; i < TransactionKeys; i++)
            {
                Assert.That(await recoveredDb.KeyExistsAsync($"txn:x{i}"), Is.False, "the incomplete transaction must not be applied");
                for (var c = 0; c < 4 * idleSessions; c++)
                    Assert.That((string)await recoveredDb.StringGetAsync($"txn:y{c}:{i}"), Is.EqualTo("1"), $"transaction {c}");
            }
        }
    }
}
#endif