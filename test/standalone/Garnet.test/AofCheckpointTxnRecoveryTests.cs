// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#if DEBUG
using System;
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
    }
}
#endif