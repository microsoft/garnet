// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;

namespace Garnet.test
{
    /// <summary>
    /// A streaming checkpoint, which the cluster's diskless replica sync takes, reports its own failure even when it fails before the
    /// database starts to wait for it.
    /// </summary>
    [TestFixture]
    public class StreamingCheckpointCompletionTests : TestBase
    {
        const string InjectedMessage = "Injected failure of the streaming checkpoint's first phase";

        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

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
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        /// <summary>
        /// The test fails the checkpoint's first phase, and holds the database between starting the checkpoint and waiting for it until the
        /// checkpoint has ended. The database must report the failure, rather than success because no checkpoint is running when it waits,
        /// and can then take another streaming checkpoint.
        /// </summary>
        [Test]
        public async Task AStreamingCheckpointThatFailsBeforeTheWaitIsReportedAsFailed()
        {
            var database = server.Provider.StoreWrapper.DefaultDatabase;
            database.StateMachineDriver.UnsafeRegisterCallback(new FailFirstPrepare());
            database.Store.beforeCheckpointCompletionWait = completion =>
                Assert.That(SpinWait.SpinUntil(() => completion.IsCompleted, Timeout), Is.True, "the checkpoint did not end");

            var exception = Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await database.TakeStreamingCheckpointAsync(new NoOpStreamingSnapshotIterator(), CancellationToken.None).ConfigureAwait(false));
            Assert.That(exception.Message, Is.EqualTo(InjectedMessage));

            database.Store.beforeCheckpointCompletionWait = null;
            var (success, _) = await database.TakeStreamingCheckpointAsync(new NoOpStreamingSnapshotIterator(), CancellationToken.None)
                .AsTask().WaitAsync(Timeout).ConfigureAwait(false);
            Assert.That(success, Is.True, "the failed checkpoint must leave the database at rest");
        }

        /// <summary>Fails the first checkpoint's PREPARE phase, once; the driver keeps a callback for the store's lifetime.</summary>
        private sealed class FailFirstPrepare : IStateMachineCallback
        {
            int failed;

            /// <inheritdoc/>
            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase == Phase.PREPARE && Interlocked.Exchange(ref failed, 1) == 0)
                    throw new InvalidOperationException(InjectedMessage);
            }
        }

        /// <summary>A streaming snapshot iterator that accepts every record and keeps nothing.</summary>
        private sealed class NoOpStreamingSnapshotIterator : IStreamingSnapshotIteratorFunctions
        {
            /// <inheritdoc/>
            public bool OnStart(Guid checkpointToken, long currentVersion, long nextVersion) => true;

            /// <inheritdoc/>
            public bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, RecordMetadata recordMetadata, long numberOfRecords)
                where TSourceLogRecord : ISourceLogRecord => true;

            /// <inheritdoc/>
            public void OnStop(bool completed, long numberOfRecords) { }

            /// <inheritdoc/>
            public void OnException(Exception exception, long numberOfRecords) { }
        }
    }
}