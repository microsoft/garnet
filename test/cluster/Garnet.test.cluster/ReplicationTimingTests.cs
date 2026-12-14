// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.cluster;
using NUnit.Framework;

namespace Garnet.test.cluster
{
    [TestFixture, NonParallelizable]
    public class ReplicationTimingTests : TestBase
    {
        [SetUp]
        public void Setup() => TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            TestUtils.OnTearDown();
        }

        [TestCase(false)]
        [TestCase(true)]
        public void BenchmarkTimingManagerCapturesStartupAndIgnoresEnvironment(bool enabled)
        {
            var prior = Environment.GetEnvironmentVariable("GARNET_REPLICA_BENCH_PHASE_TIMING");
            try
            {
                Environment.SetEnvironmentVariable("GARNET_REPLICA_BENCH_PHASE_TIMING", "1");
                using var server = new GarnetServer(new Garnet.server.GarnetServerOptions
                {
                    EnableCluster = true,
                    EnableAOF = true,
                    EndPoints = [new IPEndPoint(IPAddress.Loopback, ClusterTestContext.Port)],
                    LogMemorySize = "16m",
                    PageSize = "1m",
                    IndexMemorySize = "1m",
                    CheckpointDir = TestUtils.MethodTestDir,
                    ReplicaEnableBenchmarkTiming = enabled
                });
                var provider = (ClusterProvider)server.Provider.StoreWrapper.clusterProvider;
                var recorder = provider.replicationManager.BenchmarkTiming;
                Assert.That(recorder != null, Is.EqualTo(enabled));
                provider.serverOptions.ReplicaEnableBenchmarkTiming = !enabled;
                Assert.That(provider.replicationManager.BenchmarkTiming, Is.SameAs(recorder));
                Assert.That(ReplicaBenchmarkTiming.Create(false), Is.Null);
                Assert.That(ReplicaBenchmarkTiming.Create(true), Is.Not.Null);
            }
            finally
            {
                Environment.SetEnvironmentVariable("GARNET_REPLICA_BENCH_PHASE_TIMING", prior);
            }
        }

        [Test]
        public void PhaseMetricsAreUnavailableUntilSuccessfulPublication()
        {
            var timing = new ReplicaBenchmarkTiming();
            Assert.That(timing.GetMetrics()[0].Value, Is.EqualTo("unavailable"));
            Assert.That(timing.GetMetrics()[2].Value, Is.EqualTo("unavailable"));
            var started = Stopwatch.GetTimestamp();
            timing.RecordShipment(started, 4096);
            timing.RecordRecovery(started);
            Assert.That(timing.GetMetrics()[1].Value, Is.EqualTo("4096"));
            Assert.That(timing.GetMetrics()[0].Value, Is.Not.EqualTo("unavailable"));
            Assert.That(timing.GetMetrics()[2].Value, Is.Not.EqualTo("unavailable"));
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task ShipmentMetricsPublishOnlyAfterAllReadersSucceed(bool fail)
        {
            var timing = new ReplicaBenchmarkTiming();
            if (fail)
                timing.RecordShipment(Stopwatch.GetTimestamp(), 4096);
            var previous = timing.GetMetrics()[1].Value;
            using var driver = new SnapshotTransmissionDriver(null, TimeSpan.FromSeconds(1), benchmarkTiming: timing);
            driver.AddReader(new ScriptedSnapshotSource(null));
            driver.AddReader(new ScriptedSnapshotSource(() =>
            {
                Assert.That(timing.GetMetrics()[1].Value, Is.EqualTo(previous));
                if (fail)
                    throw new IOException("Shipment failed.");
            }));
            if (fail)
                Assert.ThrowsAsync<IOException>(() => driver.SendCheckpointAsync());
            else
                await driver.SendCheckpointAsync();
            Assert.That(timing.GetMetrics()[1].Value, Is.EqualTo(fail ? previous : "1024"),
                "Successful shipment bytes include padding, not just logical source length.");
        }

        private sealed class ScriptedSnapshotSource(Action transmit) : ISnapshotReader, ISnapshotTransmitSource, ISnapshotDataSource
        {
            public ISnapshotDataSource DataSource => this;
            public CheckpointFileType Type => default;
            public Guid Token => Guid.Empty;
            public long StartOffset => 128;
            public long EndOffset => StartOffset + 1;
            public long CurrentOffset { get; private set; } = 128;
            public bool HasNextChunk => false;
            public IEnumerable<ISnapshotTransmitSource> GetTransmitSources() => [this];
            public Task<DataSourceReadResult> ReadNextChunkAsync(CancellationToken cancellationToken = default)
                => throw new NotSupportedException();
            public Task TransmitAsync(GarnetClientSession gcs, TimeSpan timeout, CancellationToken cancellationToken = default)
            {
                CurrentOffset = StartOffset + 512;
                transmit?.Invoke();
                return Task.CompletedTask;
            }
            public void Dispose() { }
        }
    }
}