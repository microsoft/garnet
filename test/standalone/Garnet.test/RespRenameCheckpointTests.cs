// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test
{
    /// <summary>
    /// RENAME of an object key around a Snapshot checkpoint. RENAME hands the old key's value to the new key: the new key gets a shallow
    /// clone of the old record's object, which shares its collections, and the old key is deleted. The checkpoint must recover each key's
    /// value as of its version, whatever the new key's later writes change in the shared collections.
    /// </summary>
    [TestFixture]
    public class RespRenameCheckpointTests : TestBase
    {
        GarnetServer server;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            // A 50% mutable region leaves half the in-memory log read-only, so a record can be flushed while it is still resident.
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, lowMemory: true, mutablePercent: 50);
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server.Dispose();
            TestUtils.OnTearDown();
        }

        /// <summary>
        /// A RENAME during a Snapshot checkpoint, then a write to the new key in place: the old key's delete captures the old value before
        /// the write can change the collections the new key's clone shares with it, so recovery returns the old key as it was at the
        /// checkpoint, and no new key, which only the next version has.
        /// </summary>
        [Test]
        public async Task RenameDuringCheckpointKeepsTheOldKeysValue()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            using (var writer = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.HashSet("old", [new HashEntry("f1", "v1"), new HashEntry("f2", "v2")]);

                await SaveWhilePaused(db, () =>
                {
                    var writerDb = writer.GetDatabase(0);
                    ClassicAssert.IsTrue(writerDb.KeyRename("old", "new"));
                    ClassicAssert.IsTrue(writerDb.HashSet("new", "f3", "v3"));
                    AssertHash(writerDb, "new", ["f1", "f2", "f3"]);
                }).ConfigureAwait(false);
            }

            Restart();
            using var recovered = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var recoveredDb = recovered.GetDatabase(0);
            AssertHash(recoveredDb, "old", ["f1", "f2"]);
            ClassicAssert.IsFalse(recoveredDb.KeyExists("new"), "The new key exists only in the version after the checkpoint");
        }

        /// <summary>
        /// The overflow-string counterpart of <see cref="RenameDuringCheckpointKeepsTheOldKeysValue"/>: RENAME hands the old record's overflow
        /// array to the new key as is, and SETRANGE then changes it in place, so the old key's delete must capture the old value and detach the
        /// old record from the array.
        /// </summary>
        [Test]
        public async Task RenameOfAnOverflowStringDuringCheckpointKeepsTheOldKeysValue()
        {
            // The low-memory server's inline limit is 2 KB, so this value is an overflow array.
            var original = new byte[3000];
            for (var i = 0; i < original.Length; i++)
                original[i] = (byte)((i * 31) + 7);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            using (var writer = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsTrue(db.StringSet("old", original));

                await SaveWhilePaused(db, () =>
                {
                    var writerDb = writer.GetDatabase(0);
                    ClassicAssert.IsTrue(writerDb.KeyRename("old", "new"));
                    ClassicAssert.AreEqual(original.Length, (long)writerDb.StringSetRange("new", 100, "zzz"));
                }).ConfigureAwait(false);
            }

            Restart();
            using var recovered = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var recoveredDb = recovered.GetDatabase(0);
            var value = (byte[])recoveredDb.StringGet("old");
            ClassicAssert.IsNotNull(value, "The old key was not recovered");
            ClassicAssert.IsTrue(original.AsSpan().SequenceEqual(value), "The old key's recovered value includes the new key's later change");
            ClassicAssert.IsFalse(recoveredDb.KeyExists("new"), "The new key exists only in the version after the checkpoint");
        }

        /// <summary>
        /// A RENAME of a key whose record a ReadOnly flush has written, then, during a Snapshot checkpoint, a write to the new key, which
        /// copies the new key's record. The new key's object must not carry the old record's publication: otherwise the checkpoint takes
        /// the new record for one the ReadOnly flush wrote, captures nothing, and recovers the new key without its value.
        /// </summary>
        [Test]
        public async Task RenameOfAFlushedKeyIsCapturedForTheNewKey()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            using (var writer = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                var iServer = redis.GetServer(TestUtils.EndPoint);

                var recordStart = TestUtils.GetStoreAddressInfo(iServer).TailAddress;
                db.HashSet("old", [new HashEntry("f1", "v1"), new HashEntry("f2", "v2")]);
                var recordEnd = TestUtils.GetStoreAddressInfo(iServer).TailAddress;

                // Write filler records until the ReadOnly flush has written the old key's record, which is still in memory.
                for (var filler = 0; ; filler++)
                {
                    var info = TestUtils.GetStoreAddressInfo(iServer);
                    if (info.FlushedUntilAddress >= recordEnd)
                    {
                        ClassicAssert.LessOrEqual(info.HeadAddress, recordStart, "The old key's record was evicted before the RENAME");
                        break;
                    }
                    ClassicAssert.Less(filler, 100_000, "The old key's record was never flushed");
                    _ = db.StringSet($"filler{filler:D6}", "x");
                }

                ClassicAssert.IsTrue(db.KeyRename("old", "new"));

                await SaveWhilePaused(db, () =>
                {
                    var writerDb = writer.GetDatabase(0);
                    ClassicAssert.IsTrue(writerDb.HashSet("new", "f3", "v3"));
                    AssertHash(writerDb, "new", ["f1", "f2", "f3"]);
                }).ConfigureAwait(false);
            }

            Restart();
            using var recovered = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var recoveredDb = recovered.GetDatabase(0);
            AssertHash(recoveredDb, "new", ["f1", "f2"]);
            ClassicAssert.IsFalse(recoveredDb.KeyExists("old"), "The old key was renamed before the checkpoint");
        }

        /// <summary>Take a Snapshot checkpoint with SAVE, and run <paramref name="duringCheckpoint"/> after its version shift and before its
        /// Snapshot flush starts. SAVE blocks its connection until the checkpoint completes, so the action must use another connection.</summary>
        private async Task SaveWhilePaused(IDatabase db, Action duringCheckpoint)
        {
            using var reached = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            server.Provider.StoreWrapper.DefaultDatabase.StateMachineDriver.UnsafeRegisterCallback(
                new PauseCheckpointOnce(Phase.WAIT_INDEX_CHECKPOINT, reached, release));

            var save = Task.Run(() => db.Execute("SAVE"));
            try
            {
                ClassicAssert.IsTrue(reached.Wait(TimeSpan.FromSeconds(30)), "The checkpoint never reached its version shift");
                duringCheckpoint();
            }
            finally
            {
                release.Set();
            }
            ClassicAssert.AreEqual("OK", (await save.WaitAsync(TimeSpan.FromSeconds(30)).ConfigureAwait(false)).ToString());
        }

        /// <summary>Restart the server, recovering from its last checkpoint.</summary>
        private void Restart()
        {
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, lowMemory: true, mutablePercent: 50);
            server.Start();
        }

        /// <summary>Assert that the hash at <paramref name="key"/> has exactly <paramref name="fields"/>, each with the value "v" and the
        /// field's number.</summary>
        private static void AssertHash(IDatabase db, string key, string[] fields)
        {
            var entries = db.HashGetAll(key);
            ClassicAssert.AreEqual(fields.Length, entries.Length, $"Fields of {key}: {string.Join(", ", entries.Select(e => e.Name))}");
            foreach (var field in fields)
                ClassicAssert.AreEqual("v" + field[1..], (string)db.HashGet(key, field), $"{key}.{field}");
        }

        /// <summary>Holds the first checkpoint on entry to <paramref name="phase"/> until the test releases it.</summary>
        sealed class PauseCheckpointOnce(Phase phase, ManualResetEventSlim reached, ManualResetEventSlim release) : IStateMachineCallback
        {
            /// <summary>Set once the checkpoint has been held, so later checkpoints run freely.</summary>
            int paused;

            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase != phase || Interlocked.Exchange(ref paused, 1) != 0)
                    return;
                reached.Set();
                if (!release.Wait(TimeSpan.FromSeconds(30)))
                    throw new TimeoutException("The test did not release the checkpoint");
            }
        }
    }
}