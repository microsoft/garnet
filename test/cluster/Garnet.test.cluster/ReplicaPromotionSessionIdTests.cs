// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#if DEBUG
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;

namespace Garnet.test.cluster
{
    /// <summary>
    /// A replica that is promoted while the old primary left a transaction incomplete must not keep serving a connection
    /// whose session ID is that transaction's, because its writes would be taken for part of the transaction on replay.
    /// </summary>
    [TestFixture, NonParallelizable]
    public class ReplicaPromotionSessionIdTests : TestBase
    {
        private const int ReplicaConnections = 40;
        private const int PrimaryConnectionLimit = 200;
        private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(15);

        ClusterTestContext context;

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup(new Dictionary<string, LogLevel> { [nameof(PromotionClosesConnectionsHoldingAnIncompleteTransactionsSessionId)] = LogLevel.Warning });
        }

        [TearDown]
        public void TearDown() => context.TearDown();

        private static IEnumerable<RespServerSession> Connections(GarnetServer node)
            => node.Provider.StoreWrapper.Servers.OfType<GarnetServerBase>()
                .SelectMany(static server => server.ActiveConsumers()).OfType<RespServerSession>().ToArray();

        private GarnetClientSession Connect(int node)
        {
            var session = new GarnetClientSession((EndPoint)context.endpoints[node], new NetworkBufferSettings());
            session.ConnectAsync().WaitAsync(Deadline).GetAwaiter().GetResult();
            return session;
        }

        [Test, CancelAfter(240_000)]
        public async Task PromotionClosesConnectionsHoldingAnIncompleteTransactionsSessionId()
        {
            const int primary = 0, replica = 1;
            const ExceptionInjectionType pause = ExceptionInjectionType.Aof_Pause_After_TxnStart;
            var log = new CapturingLogger();
            context.loggerFactory.AddProvider(new CapturingLoggerProvider(log));
            context.CreateInstances(2, enableAOF: true);
            context.CreateConnection();
            context.SimplePrimaryReplicaSetup();
            var primaryId = context.clusterTestUtils.GetNodeIdFromNode(primary, context.logger);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.ClusterReplicate(replica, primaryId, async: false, logger: context.logger));
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger, context.cts.Token);

            var sessions = new List<GarnetClientSession>();
            Task<string[]> exec = null;
            try
            {
                // Connections to the replica, each with a session ID of its own
                for (var i = 0; i < ReplicaConnections; i++)
                {
                    var connection = Connect(replica);
                    sessions.Add(connection);
                    _ = await connection.ExecuteAsync("PING").WaitAsync(Deadline);
                }

                // Pick the promotion test's session ID from its own connections only
                var clientIds = new HashSet<long>();
                foreach (var session in sessions)
                    _ = clientIds.Add(long.Parse(await session.ExecuteAsync("CLIENT", "ID").WaitAsync(Deadline)));
                var held = Connections(context.nodes[replica]).Where(session => clientIds.Contains(session.Id)).Select(static session => session.StoreSessionID).ToHashSet();
                Assert.That(held, Has.Count.EqualTo(ReplicaConnections));

                // A connection to the primary whose session ID one of those connections has too
                GarnetClientSession incomplete = null;
                var stuckId = 0;
                for (var i = 0; i < PrimaryConnectionLimit && incomplete == null; i++)
                {
                    var candidate = Connect(primary);
                    sessions.Add(candidate);
                    _ = await candidate.ExecuteAsync("PING").WaitAsync(Deadline);
                    var newest = Connections(context.nodes[primary]).Select(static session => session.StoreSessionID).Max();
                    if (held.Contains(newest))
                    {
                        incomplete = candidate;
                        stuckId = newest;
                    }
                }
                ClassicAssert.NotNull(incomplete, "no connection to the primary shares a session ID with one to the replica");

                // Start a transaction on the primary that parks after TxnStart, which the replica replays
                ClassicAssert.AreEqual("OK", await incomplete.ExecuteAsync("MULTI").WaitAsync(Deadline));
                ClassicAssert.AreEqual("QUEUED", await incomplete.ExecuteAsync("SET", "{a}x", "1").WaitAsync(Deadline));
                ExceptionInjectionHelper.EnableException(pause);
                exec = incomplete.ExecuteForArrayAsync("EXEC");
                await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(Deadline);
                context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger, context.cts.Token);
                Assert.That(Connections(context.nodes[replica]).Count(session => session.StoreSessionID == stuckId), Is.EqualTo(1),
                    "the replica must hold a client connection with the incomplete transaction's session ID before promotion");

                // An internal session of the replica that writes, such as the expired key scan, has a reserved ID too; it is replaced when next used
                Assert.That(context.nodes[replica].Provider.StoreWrapper.TryGetDatabase(0, out var database), Is.True);
                database.StoreExpiredKeyDeletionDbStorageSession = new StorageSession(context.nodes[replica].Provider.StoreWrapper, new ScratchBufferBuilder(), new ScratchBufferAllocator(), null, null, 0, readSessionState: null, database.VectorManager, null);
                var internalId = database.StoreExpiredKeyDeletionDbStorageSession.SessionID;
                database.Store.ReserveSessionIds([internalId]);

                // Until the role changes the replica refuses writes, so a connection holding a reserved ID cannot write
                var refused = Assert.ThrowsAsync<Exception>(async () => await sessions[0].ExecuteAsync("SET", "{a}refused", "1").WaitAsync(Deadline));
                Assert.That(refused.Message, Does.StartWith("MOVED"));

                // The old primary is not involved: take over as primary
                ClassicAssert.AreEqual("OK", context.clusterTestUtils.ClusterFailover(replica, "TAKEOVER", logger: context.logger));
                context.clusterTestUtils.WaitForFailoverCompleted(replica, context.logger);
                context.clusterTestUtils.WaitForPrimaryRole(replica, context.logger);

                _ = context.nodes[replica].Provider.StoreWrapper.ExpiredKeyDeletionScan(0);
                Assert.That(database.StoreExpiredKeyDeletionDbStorageSession.SessionID, Is.Not.EqualTo(internalId), "an internal session with a reserved ID must be replaced");
                Assert.That(log.Entries.Any(entry => entry.Level == LogLevel.Warning && entry.Field("sessionId") == internalId.ToString() && entry.Message.Contains("Replaced internal session")), Is.True);
                var store = context.nodes[replica].Provider.StoreWrapper.store;
                Assert.That(store.IsSessionIdReserved(stuckId), Is.True, "replay must reserve the incomplete transaction's session ID");
                Assert.That(Connections(context.nodes[replica]).Where(session => session.HoldsReservedSessionId(out _)), Is.Empty,
                    "no connection may keep a reserved session ID");

                // Each closed connection is logged, with its session ID and the reason
                var closed = log.Entries.Where(static entry => entry.Level == LogLevel.Warning && entry.Message.Contains("Closed connection")).ToArray();
                Assert.That(closed, Is.Not.Empty);
                Assert.That(closed.Any(entry => entry.Field("sessionId") == stuckId.ToString() && entry.Message.Contains($"session ID {stuckId} is already in use in the AOF")), Is.True);
            }
            finally
            {
                foreach (var session in sessions)
                    session.Dispose();
                _ = exec?.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);
                ExceptionInjectionHelper.SuspendParking();
                try
                {
                    ExceptionInjectionHelper.DisableException(pause);
                }
                finally
                {
                    ExceptionInjectionHelper.ResumeParking();
                }
            }
        }
    }
}
#endif