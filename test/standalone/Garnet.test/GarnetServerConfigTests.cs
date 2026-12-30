// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Tasks;
using CommandLine;
using Garnet.common;
using Garnet.server;
using Garnet.server.Auth.Settings;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Garnet.test
{
    [TestFixture, NonParallelizable]
    public class GarnetServerConfigTests : TestBase
    {
        [Test]
        public void DefaultDiskBasedSyncChunkSize()
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.GetServerOptions().GetReplicaDiskBasedSyncChunkSizeBytes(), Is.EqualTo(16 << 20));
            Assert.That(new GarnetServerOptions().GetReplicaDiskBasedSyncChunkSizeBytes(), Is.EqualTo(16 << 20));
            Assert.That(options.GetServerOptions().GetReplicaDiskBasedSyncPipelineDepth(), Is.EqualTo(4));
            Assert.That(new GarnetServerOptions().GetReplicaDiskBasedSyncPipelineDepth(), Is.EqualTo(4));
            Assert.That(options.GetServerOptions().ReplicaDiskBasedSyncWriteBuffers, Is.EqualTo(1));
            Assert.That(new GarnetServerOptions().ReplicaDiskBasedSyncWriteBuffers, Is.EqualTo(1));
            Assert.That(options.GetServerOptions().ReplicaDiskBasedSyncWriteBuffersConcurrently, Is.False);
            Assert.That(new GarnetServerOptions().ReplicaDiskBasedSyncWriteBuffersConcurrently, Is.False);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void BenchmarkTimingConfiguration(bool enabled)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments([], out var defaults, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(defaults.GetServerOptions().ReplicaEnableBenchmarkTiming, Is.False);
            Assert.That(new GarnetServerOptions().ReplicaEnableBenchmarkTiming, Is.False);
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-enable-benchmark-timing", enabled.ToString()],
                out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.GetServerOptions().ReplicaEnableBenchmarkTiming, Is.EqualTo(enabled));
            var json = JsonSerializer.Serialize(new { ReplicaEnableBenchmarkTiming = enabled });
            Assert.That(TryParseGarnetConfOptions(json, out var configured, out _, out _), Is.True);
            Assert.That(configured.GetServerOptions().ReplicaEnableBenchmarkTiming, Is.EqualTo(enabled));
        }

        [Test]
        public void InvalidBenchmarkTimingFlagIsRejected()
            => Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-enable-benchmark-timing", "invalid"],
                out _, out _, out _, out _, silentMode: true), Is.False);

        [TestCase(false)]
        [TestCase(true)]
        public void DiskBasedSyncConcurrentWriteConfiguration(bool concurrently)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-write-buffers-concurrently", concurrently.ToString()],
                out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.GetServerOptions().ReplicaDiskBasedSyncWriteBuffersConcurrently, Is.EqualTo(concurrently));
            var json = JsonSerializer.Serialize(new { ReplicaDiskBasedSyncWriteBuffersConcurrently = concurrently });
            Assert.That(TryParseGarnetConfOptions(json, out var configured, out _, out _), Is.True);
            Assert.That(configured.GetServerOptions().ReplicaDiskBasedSyncWriteBuffersConcurrently, Is.EqualTo(concurrently));
        }

        [Test]
        public void InvalidConcurrentWriteFlagIsRejected()
            => Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-write-buffers-concurrently", "invalid"],
                out _, out _, out _, out _, silentMode: true), Is.False);

        [TestCase(0, true)]
        [TestCase(1, true)]
        [TestCase(8, true)]
        [TestCase(-1, false)]
        [TestCase(9, false)]
        public void DiskBasedSyncWriteBuffersConfiguration(int writeBuffers, bool valid)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-write-buffers", writeBuffers.ToString()], out var options, out _, out _, out _, silentMode: true), Is.EqualTo(valid));
            if (valid)
                Assert.That(options.GetServerOptions().ReplicaDiskBasedSyncWriteBuffers, Is.EqualTo(writeBuffers));
            var json = JsonSerializer.Serialize(new { ReplicaDiskBasedSyncWriteBuffers = writeBuffers });
            Assert.That(TryParseGarnetConfOptions(json, out _, out _, out _), Is.EqualTo(valid));
        }

        [TestCase("512", false)]
        [TestCase("4096", true)]
        public void CheckpointChunkSectorCompatibilityIsValidatedBeforeOpeningDevices(string chunkSize, bool valid)
        {
            var factory = new SectorProbeFactory();
            var options = new GarnetServerOptions
            {
                EnableCluster = true,
                ReplicaDiskBasedSyncChunkSize = chunkSize,
                DeviceFactoryCreator = factory,
            };
            if (valid)
            {
                var settings = options.GetSettings(null, null, null, out _);
                settings.LogDevice.Dispose();
            }
            else
            {
                var exception = Assert.Throws<ArgumentException>(() => options.GetSettings(null, null, null, out _));
                Assert.That(exception.Message, Does.Contain("4096"));
            }
            Assert.That(factory.ProbeCount, Is.GreaterThanOrEqualTo(3));
            Assert.That(factory.OpenCount, Is.Zero, "Validation must not open checkpoint files");
        }

        sealed class SectorProbeFactory : INamedDeviceFactoryCreator, INamedDeviceFactory
        {
            internal int ProbeCount;
            internal int OpenCount;
            public INamedDeviceFactory Create(string baseName) => this;
            public uint GetSectorSize(FileDescriptor fileInfo)
            {
                ProbeCount++;
                return 4096;
            }
            public IDevice Get(FileDescriptor fileInfo)
            {
                OpenCount++;
                throw new InvalidOperationException("Device opening is not expected during the sector probe.");
            }
            public void Delete(FileDescriptor fileInfo) => throw new NotSupportedException();
            public IEnumerable<FileDescriptor> ListContents(string path) => [];
        }

        [TestCase(1, "512m", true)]
        [TestCase(3, "16m", true)]
        [TestCase(64, "128k", true)]
        [TestCase(64, "8m", true)]
        [TestCase(64, "16m", false)]
        [TestCase(2, "512m", false)]
        [TestCase(0, "128k", false)]
        [TestCase(-1, "128k", false)]
        [TestCase(65, "128k", false)]
        [TestCase(int.MaxValue, "512m", false)]
        public void DiskBasedSyncPipelineConfiguration(int depth, string chunkSize, bool valid)
        {
            string[] args = ["--repl-disk-based-sync-pipeline-depth", depth.ToString(),
                "--repl-disk-based-sync-chunk-size", chunkSize];
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true), Is.EqualTo(valid));
            var json = JsonSerializer.Serialize(new { ReplicaDiskBasedSyncPipelineDepth = depth, ReplicaDiskBasedSyncChunkSize = chunkSize });
            Assert.That(TryParseGarnetConfOptions(json, out _, out _, out _), Is.EqualTo(valid));
            var serverOptions = new GarnetServerOptions { ReplicaDiskBasedSyncChunkSize = chunkSize, ReplicaDiskBasedSyncPipelineDepth = depth };
            if (valid)
            {
                Assert.That(options.GetServerOptions().GetReplicaDiskBasedSyncPipelineDepth(), Is.EqualTo(depth));
                Assert.That(serverOptions.GetReplicaDiskBasedSyncPipelineDepth(), Is.EqualTo(depth));
            }
            else
            {
                Assert.Throws<ArgumentException>(() => serverOptions.GetReplicaDiskBasedSyncPipelineDepth());
                Assert.Throws<ArgumentException>(() => new GarnetServer(serverOptions));
            }
        }

        [TestCase("512", 512)]
        [TestCase("128k", 128 << 10)]
        [TestCase("4MB", 4 << 20)]
        [TestCase("17m", 16 << 20)]
        [TestCase("64m", 64 << 20)]
        [TestCase("512m", 512 << 20)]
        public void DiskBasedSyncChunkSizeConfiguration(string size, int expected)
        {
            // Depth 1 keeps every size within the outstanding-payload budget, isolating chunk-size parsing.
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-chunk-size", size, "--repl-disk-based-sync-pipeline-depth", "1"], out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.ReplicaDiskBasedSyncChunkSize, Is.EqualTo(size));
            Assert.That(options.GetServerOptions().GetReplicaDiskBasedSyncChunkSizeBytes(), Is.EqualTo(expected));
            Assert.That(new GarnetServerOptions { ReplicaDiskBasedSyncChunkSize = size }.GetReplicaDiskBasedSyncChunkSizeBytes(), Is.EqualTo(expected));

            var json = JsonSerializer.Serialize(new { ReplicaDiskBasedSyncChunkSize = size, ReplicaDiskBasedSyncPipelineDepth = 1 });
            Assert.That(TryParseGarnetConfOptions(json, out options, out _, out _), Is.True);
            Assert.That(options.GetServerOptions().GetReplicaDiskBasedSyncChunkSizeBytes(), Is.EqualTo(expected));
        }

        [Test]
        public void LargeChunkSizeRequiresLowerThanDefaultDepth()
        {
            // 256 MiB at the default depth of 4 exceeds the 512 MiB outstanding-payload budget; depth 2 fits.
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-chunk-size", "256m"], out _, out _, out _, out _, silentMode: true), Is.False);
            var exception = Assert.Throws<ArgumentException>(() =>
                new GarnetServerOptions { ReplicaDiskBasedSyncChunkSize = "256m" }.GetReplicaDiskBasedSyncPipelineDepth());
            Assert.That(exception.Message, Does.Contain("depth 4, chunk size 268435456 bytes"));
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-chunk-size", "256m", "--repl-disk-based-sync-pipeline-depth", "2"], out _, out _, out _, out _, silentMode: true), Is.True);
        }

        [Test]
        public void DeepPipelineRequiresSmallerThanDefaultChunk()
        {
            // Depth 64 at the default 16 MiB chunk exceeds the 512 MiB outstanding-payload budget; an 8 MiB chunk fits.
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-pipeline-depth", "64"], out _, out _, out _, out _, silentMode: true), Is.False);
            var exception = Assert.Throws<ArgumentException>(() =>
                new GarnetServerOptions { ReplicaDiskBasedSyncPipelineDepth = 64 }.GetReplicaDiskBasedSyncPipelineDepth());
            Assert.That(exception.Message, Does.Contain("depth 64, chunk size 16777216 bytes"));
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                ["--repl-disk-based-sync-pipeline-depth", "64", "--repl-disk-based-sync-chunk-size", "8m"], out _, out _, out _, out _, silentMode: true), Is.True);
        }

        [TestCase(null)]
        [TestCase("")]
        [TestCase("0")]
        [TestCase("511")]
        [TestCase("-1")]
        [TestCase("1g")]
        [TestCase("513m")]
        [TestCase("4mbjunk")]
        [TestCase("1m1")]
        [TestCase("18446744073709682688")]
        [TestCase("999999999999999999999999m")]
        public void InvalidDiskBasedSyncChunkSize(string size)
        {
            var json = JsonSerializer.Serialize(new { ReplicaDiskBasedSyncChunkSize = size });
            Assert.That(TryParseGarnetConfOptions(json, out _, out var invalidOptions, out _), Is.False);
            Assert.That(invalidOptions, Does.Contain(nameof(Options.ReplicaDiskBasedSyncChunkSize)));
            var options = new GarnetServerOptions { ReplicaDiskBasedSyncChunkSize = size };
            Assert.Throws<ArgumentException>(() => options.GetReplicaDiskBasedSyncChunkSizeBytes());
            Assert.Throws<ArgumentException>(() => new GarnetServer(options));
            if (size != null)
                Assert.That(ServerSettingsManager.TryParseCommandLineArguments(
                    ["--repl-disk-based-sync-chunk-size", size], out _, out _, out _, out _, silentMode: true), Is.False);
        }

        [Test]
        public void DefaultConfigurationOptionsCoverage()
        {
            string json;
            var streamProvider = StreamProviderFactory.GetStreamProvider(FileLocationType.EmbeddedResource, null, Assembly.GetExecutingAssembly());
            using (var stream = streamProvider.Read(ServerSettingsManager.DefaultOptionsEmbeddedFileName))
            {
                using (var streamReader = new StreamReader(stream))
                {
                    json = streamReader.ReadToEnd();
                }
            }
            // Deserialize default.conf to get all defined default options
            Dictionary<string, object> jsonSettings = [];
            var jsonSerializerOptions = new JsonSerializerOptions
            {
                ReadCommentHandling = JsonCommentHandling.Skip,
                NumberHandling = JsonNumberHandling.AllowReadingFromString | JsonNumberHandling.WriteAsString,
                AllowTrailingCommas = true,
            };

            try
            {
                jsonSettings = JsonSerializer.Deserialize<Dictionary<string, object>>(json, jsonSerializerOptions);
            }
            catch (Exception e)
            {
                Assert.Fail($"Unable to deserialize JSON from {ServerSettingsManager.DefaultOptionsEmbeddedFileName}. Exception: {e.Message}{Environment.NewLine}{e.StackTrace}");
            }

            // Check that all properties in Options have a default value in defaults.conf
            ClassicAssert.IsNotNull(jsonSettings);
            foreach (var property in typeof(Options).GetProperties().Where(pi =>
                         pi.GetCustomAttribute<OptionAttribute>() != null &&
                         pi.GetCustomAttribute<JsonIgnoreAttribute>() == null))
            {
                ClassicAssert.Contains(property.Name, jsonSettings.Keys);
            }
        }

        [Test]
        public void OptionsDefaultAttributeUsage()
        {
            // Verify that there are no usages of the OptionsAttribute.Default property (all default values should be set in defaults.conf)
            // Note that this test will not fail if the user is setting the Default property to the type's default value (yet can still cause an issue if done).
            var propUsages = new List<string>();

            foreach (var prop in typeof(Options).GetProperties())
            {
                var ignoreAttr = prop.GetCustomAttributes(typeof(JsonIgnoreAttribute)).FirstOrDefault();
                if (ignoreAttr != null)
                    continue;

                var optionAttr = (OptionAttribute)prop.GetCustomAttributes(typeof(OptionAttribute)).FirstOrDefault();
                if (optionAttr == null)
                    continue;

                if (optionAttr.Default != default)
                {
                    propUsages.Add(prop.Name);
                }
            }

            ClassicAssert.IsEmpty(propUsages,
                $"Properties in {typeof(Options)} should not use {nameof(OptionAttribute)}.{nameof(OptionAttribute.Default)}. All default values should be specified in defaults.conf.");
        }

        [TestCase("32m", null, 33554432)]
        [TestCase("1m", null, 1048576)]
        [TestCase("32m", "16k", 16384)]
        [TestCase("4k", "64k", 65536)]
        [TestCase("32m", "48k", 32768)]
        public void MigrationSendBufferSizeOptions(string pageSize, string sendBufferSize, int expectedBytes)
        {
            var args = new List<string> { "--page", pageSize };
            if (sendBufferSize != null)
                args.AddRange(["--migrate-send-buffer-size", sendBufferSize]);
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(args.ToArray(), out var options, out _, out _, out _, silentMode: true), Is.True);
            var serverOptions = options.GetServerOptions();
            Assert.That(serverOptions.GetMigrationSendBufferSize(), Is.EqualTo(expectedBytes));
            Assert.That(serverOptions.PageSize, Is.EqualTo(pageSize));
            if (sendBufferSize != null)
            {
                serverOptions.PageSize = "8m";
                Assert.That(serverOptions.GetMigrationSendBufferSize(), Is.EqualTo(expectedBytes));
            }
        }

        [TestCase("0")]
        [TestCase("512")]
        [TestCase("2g")]
        public void MigrationSendBufferSizeRejectsInvalidSize(string sendBufferSize)
        {
            var serverOptions = new GarnetServerOptions { MigrationSendBufferSize = sendBufferSize };
            Assert.Throws<GarnetException>(() => serverOptions.GetMigrationSendBufferSize());
        }

        [TestCase(null)]
        [TestCase(1024)]
        [TestCase(4096)]
        [TestCase(262143)]
        public void MigrateKeySendBatchSizeOptions(int? batchSize)
        {
            string[] args = batchSize.HasValue ? ["--migrate-key-send-batch-size", batchSize.Value.ToString()] : [];
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.GetServerOptions().MigrateKeySendBatchSize, Is.EqualTo(batchSize.GetValueOrDefault(262143)));
        }

        [TestCase(1024)]
        [TestCase(4096)]
        public void MigrateKeySendBatchSizeConfiguration(int batchSize)
        {
            var json = JsonSerializer.Serialize(new { MigrateKeySendBatchSize = batchSize });
            Assert.That(TryParseGarnetConfOptions(json, out var options, out _, out _), Is.True);
            Assert.That(options.GetServerOptions().MigrateKeySendBatchSize, Is.EqualTo(batchSize));
        }

        [TestCase(0)]
        [TestCase(-1)]
        [TestCase(1)]
        [TestCase(1023)]
        [TestCase(262144)]
        public void MigrateKeySendBatchSizeRejectsInvalidSize(int batchSize)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(["--migrate-key-send-batch-size", batchSize.ToString()],
                out _, out _, out _, out _, silentMode: true), Is.False);
            var json = JsonSerializer.Serialize(new { MigrateKeySendBatchSize = batchSize });
            Assert.That(TryParseGarnetConfOptions(json, out _, out _, out _), Is.False);
            var options = new GarnetServerOptions { MigrateKeySendBatchSize = batchSize };
            Assert.Throws<ArgumentOutOfRangeException>(() => new GarnetServer(options));
        }

        [Test]
        public void MigrationPipelineOptions()
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments([], out var defaults, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(defaults.GetServerOptions().MigrationPipelineDepth, Is.EqualTo(1));
            foreach (var depth in new[] { "1", "4", "64" })
            {
                Assert.That(ServerSettingsManager.TryParseCommandLineArguments(["--migrate-pipeline-depth", depth], out var options, out _, out _, out _, silentMode: true), Is.True);
                Assert.That(options.GetServerOptions().MigrationPipelineDepth, Is.EqualTo(int.Parse(depth)));
            }
            foreach (var depth in new[] { "0", "-1", "65" })
                Assert.That(ServerSettingsManager.TryParseCommandLineArguments(["--migrate-pipeline-depth", depth], out _, out _, out _, out _, silentMode: true), Is.False);
        }

        [TestCase(null)]
        [TestCase(1)]
        [TestCase(256)]
        [TestCase(512)]
        [TestCase(int.MaxValue)]
        public void MigrationDeleteBatchSizeOptions(int? batchSize)
        {
            string[] args = batchSize.HasValue ? ["--migrate-delete-batch-size", batchSize.Value.ToString()] : [];
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.GetServerOptions().MigrationDeleteBatchSize, Is.EqualTo(batchSize.GetValueOrDefault(256)));
        }

        [TestCase(1)]
        [TestCase(512)]
        public void MigrationDeleteBatchSizeConfiguration(int batchSize)
        {
            var json = JsonSerializer.Serialize(new { MigrationDeleteBatchSize = batchSize });
            Assert.That(TryParseGarnetConfOptions(json, out var options, out _, out _), Is.True);
            Assert.That(options.GetServerOptions().MigrationDeleteBatchSize, Is.EqualTo(batchSize));
        }

        [TestCase(0)]
        [TestCase(-1)]
        public void MigrationDeleteBatchSizeRejectsInvalidSize(int batchSize)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(["--migrate-delete-batch-size", batchSize.ToString()], out _, out _, out _, out _, silentMode: true), Is.False);
            var json = JsonSerializer.Serialize(new { MigrationDeleteBatchSize = batchSize });
            Assert.That(TryParseGarnetConfOptions(json, out _, out _, out _), Is.False);
            var options = new GarnetServerOptions { MigrationDeleteBatchSize = batchSize };
            Assert.Throws<ArgumentOutOfRangeException>(() => new GarnetServer(options));
        }

        [TestCase(null)]
        [TestCase(true)]
        [TestCase(false)]
        public void ScanAheadMigrationOptions(bool? enabled)
        {
            string[] args = enabled.HasValue ? ["--use-scan-ahead-migration", enabled.Value.ToString()] : [];
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.GetServerOptions().UseScanAheadMigration, Is.EqualTo(enabled.GetValueOrDefault()));
        }

        [TestCase(true)]
        [TestCase(false)]
        public void ScanAheadMigrationConfiguration(bool enabled)
        {
            var json = JsonSerializer.Serialize(new { UseScanAheadMigration = enabled });
            Assert.That(TryParseGarnetConfOptions(json, out var options, out _, out _), Is.True);
            Assert.That(options.GetServerOptions().UseScanAheadMigration, Is.EqualTo(enabled));
        }

        [TestCase(1, true)]
        [TestCase(4, true)]
        [TestCase(64, true)]
        [TestCase(0, false)]
        [TestCase(65, false)]
        public void MigrationPipelineConfiguration(int depth, bool valid)
        {
            var json = JsonSerializer.Serialize(new { MigrationPipelineDepth = depth });
            Assert.That(TryParseGarnetConfOptions(json, out var options, out _, out _), Is.EqualTo(valid));
            if (valid)
            {
                var serverOptions = options.GetServerOptions();
                Assert.That(serverOptions.MigrationPipelineDepth, Is.EqualTo(depth));
                Assert.DoesNotThrow(serverOptions.ValidateMigrationOptions);
            }
        }

        [TestCase(0)]
        [TestCase(65)]
        public void MigrationPipelineRejectsInvalidServerDepth(int depth)
        {
            var options = new GarnetServerOptions { MigrationPipelineDepth = depth };
            Assert.Throws<ArgumentOutOfRangeException>(() => new GarnetServer(options));
        }

        [TestCase("0", true)]
        [TestCase("1", true)]
        [TestCase("16", true)]
        [TestCase("16384", true)]
        [TestCase("-1", false)]
        [TestCase("16385", false)]
        public void ParallelMigrateTaskOptions(string count, bool valid)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(["--parallel-migrate-task-count", count], out var options, out _, out _, out _, silentMode: true), Is.EqualTo(valid));
            if (valid)
                Assert.That(options.GetServerOptions().ParallelMigrateTaskCount, Is.EqualTo(int.Parse(count)));
        }

        [TestCase("--pmt", "16")]
        [TestCase("--fast-migrate", "true")]
        public void RemovedMigrationOptionsAreRejected(string option, string value)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments([option, value], out _, out _, out _, out _, silentMode: true), Is.False);
        }

        [Test]
        public void ClusterPeerEndpointOptions()
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments([], out var defaults, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(defaults.ClusterAddress, Is.Null);
            Assert.That(defaults.ClusterPort, Is.Null);
            Assert.That(defaults.GetServerOptions().ClusterAddress, Is.Null);
            Assert.That(defaults.GetServerOptions().ClusterPort, Is.Null);

            string[] args = ["--bind", "127.0.0.1", "--port", "6379",
                "--cluster-announce-ip", "203.0.113.1", "--cluster-announce-port", "17001",
                "--cluster-announce-hostname", "public.example.com", "--cluster-address", "127.0.0.2", "--cluster-port", "7001"];
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true), Is.True);
            var serverOptions = options.GetServerOptions();
            Assert.That(serverOptions.EndPoints, Is.EqualTo([new IPEndPoint(IPAddress.Loopback, 6379)]));
            Assert.That(serverOptions.ClusterAnnounceEndpoint, Is.EqualTo(new IPEndPoint(IPAddress.Parse("203.0.113.1"), 17001)));
            Assert.That(serverOptions.ClusterAnnounceHostname, Is.EqualTo("public.example.com"));
            Assert.That(serverOptions.ClusterAddress, Is.EqualTo("127.0.0.2"));
            Assert.That(serverOptions.ClusterPort, Is.EqualTo(7001));
        }

        [Test]
        public void ClusterAnnouncePortWithoutIp()
        {
            string[] args = ["--bind", "127.0.0.1", "--cluster-announce-port", "17001"];
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true), Is.True);
            Assert.That(options.GetServerOptions().ClusterAnnounceEndpoint, Is.EqualTo(new IPEndPoint(IPAddress.Loopback, 17001)));
        }

        [TestCase("--cluster-address", "not-an-ip")]
        [TestCase("--cluster-address", "localhost")]
        [TestCase("--cluster-address", "127.0.0.1,127.0.0.2")]
        [TestCase("--cluster-address", "0.0.0.0")]
        [TestCase("--cluster-address", "::")]
        [TestCase("--cluster-port", "-1")]
        [TestCase("--cluster-port", "0")]
        [TestCase("--cluster-port", "65536")]
        public void InvalidClusterPeerEndpointOptions(string name, string value)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments([name, value], out _, out _, out _, out _, silentMode: true), Is.False);
        }

        [TestCase("--cluster-port", "1", true)]
        [TestCase("--cluster-port", "65535", true)]
        [TestCase("--port", "0", true)]
        [TestCase("--port", "65535", true)]
        [TestCase("--port", "-1", false)]
        [TestCase("--port", "65536", false)]
        [TestCase("--cluster-announce-port", "0", true)]
        [TestCase("--cluster-announce-port", "65535", true)]
        [TestCase("--cluster-announce-port", "-1", false)]
        [TestCase("--cluster-announce-port", "65536", false)]
        public void PortOptionValidation(string name, string value, bool expected)
        {
            Assert.That(ServerSettingsManager.TryParseCommandLineArguments([name, value], out _, out _, out _, out _, silentMode: true), Is.EqualTo(expected));
        }

        [Test]
        public void RangeIndexPreviewRequiresMinimumAofPageSize()
        {
            // Range index preview needs an AOF page large enough for a migrated stream chunk (>= 512k).
            var args = new[] { "--enable-range-index-preview", "--aof-page-size", "256k" };
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful, "aof-page-size below 512k must be rejected when range index preview is enabled");

            // A page at the threshold is accepted.
            args = ["--enable-range-index-preview", "--aof-page-size", "512k"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful, "aof-page-size at 512k must be accepted when range index preview is enabled");

            // The constraint only applies when the preview is enabled.
            args = ["--aof-page-size", "256k"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful, "aof-page-size below 512k must be accepted when range index preview is disabled");
        }

        [Test]
        public void LatencyMonitorPrecisionOptionParsing()
        {
            // Default: two significant digits, which is what the histograms were always built with.
            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual(GarnetServerOptions.DefaultLatencyMonitorPrecision, options.LatencyMonitorPrecision);
            ClassicAssert.AreEqual(GarnetServerOptions.DefaultLatencyMonitorPrecision,
                options.GetServerOptions().LatencyMonitorPrecision);

            // Lowering it is what trades resolution for memory.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--latency-monitor-precision", "1"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual(1, options.GetServerOptions().LatencyMonitorPrecision);

            // HdrHistogram only accepts 0 through 5.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--latency-monitor-precision", "6"], out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(ok, "a precision above 5 must be rejected");

            ok = ServerSettingsManager.TryParseCommandLineArguments(["--latency-monitor-precision", "-1"], out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(ok, "a negative precision must be rejected");
        }

        [Test]
        public void FailoverResetPrimaryTimeoutOptionParsing()
        {
            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual(60, options.GetServerOptions().FailoverResetPrimaryTimeout);

            ok = ServerSettingsManager.TryParseCommandLineArguments(["--failover-reset-primary-timeout", "2"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual(2, options.GetServerOptions().FailoverResetPrimaryTimeout);

            ok = ServerSettingsManager.TryParseCommandLineArguments(["--failover-reset-primary-timeout", "0"], out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(ok, "the reset budget must be positive");

            ok = ServerSettingsManager.TryParseCommandLineArguments(["--failover-reset-primary-timeout", "2147484"], out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(ok, "the reset budget must fit a CancellationTokenSource timeout");
        }

        [Test]
        public void NativeAllocatorOptionParsing()
        {
            // Default: native allocator off (fully managed).
            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.IsFalse(options.UseNativeAllocator.GetValueOrDefault());
            ClassicAssert.IsFalse(options.GetServerOptions().UseNativeAllocator);

            // Enabled: routes all direct-VM surfaces.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--use-native-allocator", "true"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.IsTrue(options.UseNativeAllocator.GetValueOrDefault());
            ClassicAssert.IsTrue(options.GetServerOptions().UseNativeAllocator);
        }

        [Test]
        public void UpgradeOptionParsing()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                // Default: no up-conversion.
                var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(ok);
                ClassicAssert.IsFalse(options.Upgrade.GetValueOrDefault());
                ClassicAssert.IsFalse(options.GetServerOptions().Upgrade);

                ok = ServerSettingsManager.TryParseCommandLineArguments(["--upgrade", "true", "--recover", "true", "--storage-tier", "true", "--logdir", TestUtils.MethodTestDir], out options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(ok);
                ClassicAssert.IsTrue(options.Upgrade.GetValueOrDefault());

                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsTrue(serverOptions.Upgrade);

                // The upgrade device is created alongside the object log it will replace.
                using var kvSettings = serverOptions.GetSettings(null, null, null, out _);
                ClassicAssert.IsNotNull(kvSettings.ObjectLogDevice);
                ClassicAssert.IsNotNull(kvSettings.UpgradeObjectLogDevice);
                ClassicAssert.AreNotEqual(kvSettings.ObjectLogDevice.FileName, kvSettings.UpgradeObjectLogDevice.FileName);
            }
            finally
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
            }
        }

        [Test]
        public void UpgradeWithoutObjectLogCreatesNoUpgradeDevice()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                // With no object log there is nothing to up-convert, so no device is created.
                var ok = ServerSettingsManager.TryParseCommandLineArguments(["--upgrade", "true", "--recover", "true", "--storage-tier", "true", "--no-obj", "true", "--logdir", TestUtils.MethodTestDir], out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(ok);

                using var kvSettings = options.GetServerOptions().GetSettings(null, null, null, out _);
                ClassicAssert.IsNull(kvSettings.ObjectLogDevice);
                ClassicAssert.IsNull(kvSettings.UpgradeObjectLogDevice);
            }
            finally
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
            }
        }

        [Test]
        public void UpgradeRequiresRecoverAndStorageTier()
        {
            // Recovering is what surfaces the downlevel checkpoint; without it there is nothing to convert.
            var ok = ServerSettingsManager.TryParseCommandLineArguments(["--upgrade", "true", "--storage-tier", "true", "--logdir", TestUtils.MethodTestDir], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            var ex = Assert.Throws<Exception>(() => options.GetServerOptions().GetSettings(null, null, null, out _));
            ClassicAssert.IsTrue(ex.Message.Contains("Recover"), $"unexpected message: {ex.Message}");

            // Without tiered storage there is no object log on disk at all.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--upgrade", "true", "--recover", "true"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ex = Assert.Throws<Exception>(() => options.GetServerOptions().GetSettings(null, null, null, out _));
            ClassicAssert.IsTrue(ex.Message.Contains("tiered storage"), $"unexpected message: {ex.Message}");
        }

        [Test]
        public void UpgradeRejectsLeftoverUpgradeObjectLog()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                // The upgrade device is written from its start, so a previous attempt's segments would be interleaved with this one.
                var storeDir = ObjectLogUpgradeSwap.GetStoreDirectory(TestUtils.MethodTestDir);
                _ = Directory.CreateDirectory(storeDir);
                File.WriteAllBytes(Path.Combine(storeDir, GarnetServerOptions.UpgradeObjectLogFileName + ".0"), [1, 2, 3]);

                var ok = ServerSettingsManager.TryParseCommandLineArguments(
                    ["--upgrade", "true", "--recover", "true", "--storage-tier", "true", "--logdir", TestUtils.MethodTestDir],
                    out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(ok);
                var ex = Assert.Throws<GarnetException>(() => options.GetServerOptions().GetSettings(null, null, null, out _));
                ClassicAssert.IsTrue(ex.Message.Contains("previous upgrade attempt"), $"unexpected message: {ex.Message}");
            }
            finally
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
            }
        }

        [Test]
        public void InterruptedUpgradeSwapBlocksNormalStartAndResumesUnderUpgrade()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                // Simulate a crash after the marker was written but before any segment was moved.
                var storeDir = ObjectLogUpgradeSwap.GetStoreDirectory(TestUtils.MethodTestDir);
                _ = Directory.CreateDirectory(storeDir);
                var liveSegment = Path.Combine(storeDir, GarnetServerOptions.ObjectLogFileName + ".0");
                var upgradeSegment = Path.Combine(storeDir, GarnetServerOptions.UpgradeObjectLogFileName + ".0");
                File.WriteAllBytes(liveSegment, [7]);
                File.WriteAllBytes(upgradeSegment, [8]);
                File.WriteAllLines(ObjectLogUpgradeSwap.GetMarkerPath(TestUtils.MethodTestDir),
                    [GarnetServerOptions.ObjectLogFileName, GarnetServerOptions.UpgradeObjectLogFileName, "hlog_objs_retired"]);

                // A normal start must refuse: the object log under the live name is at best incomplete.
                var ok = ServerSettingsManager.TryParseCommandLineArguments(
                    ["--storage-tier", "true", "--logdir", TestUtils.MethodTestDir], out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(ok);
                var ex = Assert.Throws<GarnetException>(() => options.GetServerOptions().GetSettings(null, null, null, out _));
                ClassicAssert.IsTrue(ex.Message.Contains("--upgrade"), $"unexpected message: {ex.Message}");

                // An upgrade run finishes the rename before opening any device.
                ok = ServerSettingsManager.TryParseCommandLineArguments(
                    ["--upgrade", "true", "--recover", "true", "--storage-tier", "true", "--logdir", TestUtils.MethodTestDir],
                    out options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(ok);
                using var kvSettings = options.GetServerOptions().GetSettings(null, null, null, out _);

                ClassicAssert.IsFalse(ObjectLogUpgradeSwap.HasPendingSwap(TestUtils.MethodTestDir), "marker should be gone after the resume");
                ClassicAssert.AreEqual(new byte[] { 7 }, File.ReadAllBytes(Path.Combine(storeDir, "hlog_objs_retired.0")), "downlevel segment should be retired");
                ClassicAssert.AreEqual(new byte[] { 8 }, File.ReadAllBytes(liveSegment), "up-converted segment should be promoted");
            }
            finally
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
            }
        }

        [Test]
        public void UpgradeSwapRetiresAndPromotesEverySegment()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                var storeDir = ObjectLogUpgradeSwap.GetStoreDirectory(TestUtils.MethodTestDir);
                _ = Directory.CreateDirectory(storeDir);
                for (var segment = 0; segment < 3; segment++)
                {
                    File.WriteAllBytes(Path.Combine(storeDir, $"{GarnetServerOptions.ObjectLogFileName}.{segment}"), [(byte)segment]);
                    File.WriteAllBytes(Path.Combine(storeDir, $"{GarnetServerOptions.UpgradeObjectLogFileName}.{segment}"), [(byte)(10 + segment)]);
                }

                ObjectLogUpgradeSwap.Swap(TestUtils.MethodTestDir, GarnetServerOptions.ObjectLogFileName, GarnetServerOptions.UpgradeObjectLogFileName, logger: null);

                ClassicAssert.IsFalse(ObjectLogUpgradeSwap.HasPendingSwap(TestUtils.MethodTestDir), "marker should be deleted after a completed swap");
                for (var segment = 0; segment < 3; segment++)
                {
                    ClassicAssert.AreEqual(new byte[] { (byte)(10 + segment) },
                        File.ReadAllBytes(Path.Combine(storeDir, $"{GarnetServerOptions.ObjectLogFileName}.{segment}")), $"segment {segment} should be the up-converted one");
                }
                ClassicAssert.IsEmpty(Directory.GetFiles(storeDir, GarnetServerOptions.UpgradeObjectLogFileName + ".*"), "upgrade segments should have been moved, not copied");

                // The downlevel segments are retained under a single retired base name.
                var retired = Directory.GetFiles(storeDir, GarnetServerOptions.ObjectLogFileName + "_pre_upgrade_*").Order().ToArray();
                ClassicAssert.AreEqual(3, retired.Length, "every downlevel segment should be retained");
                for (var segment = 0; segment < 3; segment++)
                    ClassicAssert.AreEqual(new byte[] { (byte)segment }, File.ReadAllBytes(retired[segment]));
            }
            finally
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
            }
        }

        [Test]
        public void UseLegacyBufferPoolOptionParsing()
        {
            // Default: origin-return pool is used (legacy flag off).
            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.IsFalse(options.UseLegacyBufferPool.GetValueOrDefault());
            ClassicAssert.IsFalse(options.GetServerOptions().UseLegacyBufferPool);

            // Flag selects the legacy per-level ConcurrentQueue pool.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--use-legacy-buffer-pool", "true"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.IsTrue(options.UseLegacyBufferPool.GetValueOrDefault());
            ClassicAssert.IsTrue(options.GetServerOptions().UseLegacyBufferPool);
        }

        [Test]
        public void BufferPoolMemoryBudgetOptionParsing()
        {
            // Default from defaults.conf is 1g (1 GiB).
            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual("1g", options.BufferPoolMemoryBudget);
            ClassicAssert.AreEqual(1L << 30, options.GetServerOptions().GetBufferPoolMemoryBudgetBytes());

            // Override parses to bytes.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--buffer-pool-memory-budget", "8g"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual("8g", options.BufferPoolMemoryBudget);
            ClassicAssert.AreEqual(8L << 30, options.GetServerOptions().GetBufferPoolMemoryBudgetBytes());

            // Non-memory-size values are rejected by validation.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--buffer-pool-memory-budget", "notasize"], out _, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(ok);
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.BufferPoolMemoryBudget)));

            // "0" passes memory-size validation and is an explicit opt-out of buffer caching
            // (see BufferPoolMemoryBudgetZeroDisablesCaching).
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--buffer-pool-memory-budget", "0"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual(0L, options.GetServerOptions().GetBufferPoolMemoryBudgetBytes());
        }

        [Test]
        public void NetworkBufferSizingDefaultsToTheHistoricalConstants()
        {
            // These sizes are not operator-settable; they resolve from GarnetServerOptions, which embedded
            // hosts and tests configure directly. Their unset defaults must reproduce the sizing the server
            // hardcoded before this configuration surface existed.
            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);

            var serverOptions = options.GetServerOptions();
            var settings = serverOptions.GetNetworkBufferSettings();
            ClassicAssert.AreEqual(1 << 17, settings.sendBufferSize);
            ClassicAssert.AreEqual(1 << 17, settings.initialReceiveBufferSize);
            ClassicAssert.AreEqual(1 << 20, settings.maxReceiveBufferSize);

            // The idle free list stays bounded without anyone having to ask for it. A zero here would mean
            // "no byte cap", so this pins the default rather than merely exercising the getter.
            ClassicAssert.AreEqual(64L << 20, serverOptions.GetNetworkBufferPoolSize());

            // Programmatic overrides round-trip, including the power-of-2 round-down.
            serverOptions.NetworkBufferSize = "16k";
            serverOptions.NetworkReceiveBufferMaxSize = "512k";
            serverOptions.NetworkBufferPoolSize = "8m";
            settings = serverOptions.GetNetworkBufferSettings();
            ClassicAssert.AreEqual(1 << 14, settings.sendBufferSize);
            ClassicAssert.AreEqual(1 << 14, settings.initialReceiveBufferSize);
            ClassicAssert.AreEqual(1 << 19, settings.maxReceiveBufferSize);
            ClassicAssert.AreEqual(8L << 20, serverOptions.GetNetworkBufferPoolSize());

            serverOptions.NetworkBufferSize = "48k";
            ClassicAssert.AreEqual(1 << 15, serverOptions.GetNetworkBufferSettings().sendBufferSize);

            // An inverted pair is corrected: the max receive size can never be below the base size,
            // otherwise the base size would not be a valid pool size class.
            serverOptions.NetworkBufferSize = "256k";
            serverOptions.NetworkReceiveBufferMaxSize = "64k";
            settings = serverOptions.GetNetworkBufferSettings();
            ClassicAssert.AreEqual(1 << 18, settings.sendBufferSize);
            ClassicAssert.AreEqual(1 << 18, settings.maxReceiveBufferSize);

            // The resolved settings must always be usable by a pool built from them.
            using var pool = settings.CreateBufferPool(ownerType: PoolOwnerType.ServerNetwork);
            ClassicAssert.IsTrue(pool.Validate(settings));
        }

        [Test]
        public void MaxClientsDefaultsToTheRedisValueOnBothOptionSurfaces()
        {
            // There are two option surfaces and only one of them parses defaults.conf. TestUtils and
            // embedded hosts build GarnetServerOptions directly, so a default set only on the command
            // line would give CLI hosts 10000 and everyone else unlimited -- the exact divergence that
            // bit the network buffer pool size. Both paths are pinned here.
            ClassicAssert.AreEqual(10000, GarnetServerOptions.DefaultNetworkConnectionLimit);
            ClassicAssert.AreEqual(10000, new GarnetServerOptions().NetworkConnectionLimit,
                "an embedded or test host that configures nothing must get the Redis default");

            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual(10000, options.GetServerOptions().NetworkConnectionLimit,
                "defaults.conf must resolve to the same ceiling as GarnetServerOptions");

            ok = ServerSettingsManager.TryParseCommandLineArguments(["--network-connection-limit", "-1"],
                out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual(-1, options.GetServerOptions().NetworkConnectionLimit,
                "-1 must still be accepted, since it is the documented way to run unlimited");
        }

        [Test]
        public void NetworkBufferBudgetOptionParsing()
        {
            // Defaults: a 1 GB process-wide budget with a 16 KB receive floor and a higher 64 KB send floor.
            var ok = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            ClassicAssert.AreEqual("1g", options.NetworkBufferMemoryBudget);

            var budget = options.GetServerOptions().GetNetworkBufferBudget();
            ClassicAssert.IsTrue(budget.IsEnabled);
            ClassicAssert.AreEqual(1L << 30, budget.BudgetBytes);
            // Slack budget: the target must sit at the configured buffer size, so adaptation is inert.
            ClassicAssert.AreEqual(1 << 17, budget.TargetBufferSize);
            ClassicAssert.AreEqual(1 << 17, budget.TargetForCount(1));
            // 1 GB / 128 KB = 8,192 live buffers before the target steps down.
            ClassicAssert.AreEqual(1 << 17, budget.TargetForCount(8192));
            ClassicAssert.AreEqual(1 << 16, budget.TargetForCount(8193));
            ClassicAssert.AreEqual(1 << 14, budget.TargetForCount(1 << 20));

            // The budget round-trips from the command line; the floors, which are not operator-settable,
            // round-trip from GarnetServerOptions.
            ok = ServerSettingsManager.TryParseCommandLineArguments(
                ["--network-buffer-memory-budget", "256m"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            var serverOptions = options.GetServerOptions();
            serverOptions.NetworkReceiveBufferMinSize = "32k";
            serverOptions.NetworkSendBufferMinSize = "128k";
            budget = serverOptions.GetNetworkBufferBudget();
            ClassicAssert.AreEqual(256L << 20, budget.BudgetBytes);
            ClassicAssert.AreEqual(1 << 15, budget.TargetForCount(1 << 20));
            // The send floor is the higher of the two, and applies on top of the receive target.
            ClassicAssert.AreEqual(1 << 17, budget.TargetSendBufferSize);

            // Zero is the escape hatch: adaptation off, configured size restored unconditionally.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--network-buffer-memory-budget", "0"], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            budget = options.GetServerOptions().GetNetworkBufferBudget();
            ClassicAssert.IsFalse(budget.IsEnabled);
            ClassicAssert.AreEqual(1 << 17, budget.TargetForCount(1 << 20));

            // A floor above the configured buffer size must not raise the base size; adaptation only lowers.
            ok = ServerSettingsManager.TryParseCommandLineArguments([], out options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(ok);
            serverOptions = options.GetServerOptions();
            serverOptions.NetworkBufferSize = "16k";
            serverOptions.NetworkReceiveBufferMinSize = "64k";
            budget = serverOptions.GetNetworkBufferBudget();
            ClassicAssert.AreEqual(1 << 14, budget.TargetReceiveBufferSize);
            ClassicAssert.AreEqual(1 << 14, budget.TargetSendBufferSize);

            // Non-memory-size values are rejected by validation.
            ok = ServerSettingsManager.TryParseCommandLineArguments(["--network-buffer-memory-budget", "notasize"], out _, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(ok);
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.NetworkBufferMemoryBudget)));
        }

        [Test]
        public void BufferPoolMemoryBudgetZeroDisablesCaching()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            var savedBudget = SectorAlignedBufferPool.ManagedBudgetBytes;
            var savedDisabled = SectorAlignedBufferPool.Disabled;
            try
            {
                // A zero budget is an explicit opt-out: disable pool caching outright (so every Get allocates and
                // every Return drops) rather than paying for a shard lookup and a doomed permit reservation per Get.
                using (var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, bufferPoolMemoryBudget: "0", lowMemory: true))
                {
                    ClassicAssert.IsTrue(SectorAlignedBufferPool.Disabled, "a zero budget must disable buffer caching");
                    ClassicAssert.AreEqual(savedBudget, SectorAlignedBufferPool.ManagedBudgetBytes, "a zero budget must not be applied as a budget");

                    // With caching off every device IO buffer is allocated on demand and dropped on return, so
                    // exercise the paged read/write path end-to-end to prove the server is fully functional.
                    server.Start();
                    using var redis = StackExchange.Redis.ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                    var db = redis.GetDatabase(0);
                    const int keyCount = 2000;
                    var payload = new string('x', 2048);
                    for (var i = 0; i < keyCount; i++)
                        db.StringSet($"disabledpool:{i}", $"{i}:{payload}");
                    for (var i = 0; i < keyCount; i++)
                        ClassicAssert.AreEqual($"{i}:{payload}", (string)db.StringGet($"disabledpool:{i}"),
                            "values must round-trip through disk IO with buffer caching disabled");
                }

                // A positive budget is applied and leaves caching enabled.
                SectorAlignedBufferPool.Disabled = false;
                using (var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, bufferPoolMemoryBudget: "256m"))
                {
                    ClassicAssert.AreEqual(256L << 20, SectorAlignedBufferPool.ManagedBudgetBytes);
                    ClassicAssert.IsFalse(SectorAlignedBufferPool.Disabled);
                }
            }
            finally
            {
                SectorAlignedBufferPool.ManagedBudgetBytes = savedBudget;
                SectorAlignedBufferPool.Disabled = savedDisabled;
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
            }
        }

        [Test]
        public void LoadModuleCsInvalidSpecIsRejected()
        {
            // A malformed quoted module specification must be rejected by validation rather than silently ignored.
            var args = new[] { "--loadmodulecs", "\"\" arg0" };
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful, "A malformed module specification must be rejected");
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.LoadModuleCS)));

            // A valid, existing module path (with no arguments) is accepted. Quote the path so the spec
            // parses as a single path even if the assembly location happens to contain spaces.
            var validModule = Assembly.GetExecutingAssembly().Location;
            args = ["--loadmodulecs", $"\"{validModule}\""];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful, "An existing module path must be accepted");
            ClassicAssert.AreEqual(0, invalidOptions.Count);
        }

        [Test]
        public void DeviceIoContextsAndQueueDepthOptions()
        {
            // Defaults: with no explicit override the values come from defaults.conf (0 = device default)
            // and flow through to GarnetServerOptions unchanged.
            {
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, options.DeviceIoContexts);
                ClassicAssert.AreEqual(0, options.DeviceQueueDepth);

                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(0, serverOptions.DeviceIoContexts);
                ClassicAssert.AreEqual(0, serverOptions.DeviceQueueDepth);
            }

            // Explicit values are parsed and flow through to GarnetServerOptions.
            {
                var args = new[] { "--device-io-contexts", "96", "--device-queue-depth", "4096" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(96, options.DeviceIoContexts);
                ClassicAssert.AreEqual(4096, options.DeviceQueueDepth);

                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(96, serverOptions.DeviceIoContexts);
                ClassicAssert.AreEqual(4096, serverOptions.DeviceQueueDepth);
            }
        }

        [Test]
        public void DeviceAioMaxDevicesOption()
        {
            var savedAioMaxDevices = NativeStorageDevice.AioMaxDevices;
            try
            {
                // Default: with no explicit override the value comes from defaults.conf (32) and flows
                // through to GarnetServerOptions unchanged; Initialize applies it to the process-global static.
                {
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(32, options.DeviceAioMaxDevices);

                    var serverOptions = options.GetServerOptions();
                    ClassicAssert.AreEqual(32, serverOptions.DeviceAioMaxDevices);

                    NativeStorageDevice.AioMaxDevices = 7; // perturb to prove Initialize reapplies
                    serverOptions.Initialize();
                    ClassicAssert.AreEqual(32, NativeStorageDevice.AioMaxDevices);
                }

                // Explicit value is parsed, flows through to GarnetServerOptions, and Initialize applies it.
                {
                    var args = new[] { "--device-aio-max-devices", "64" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(64, options.DeviceAioMaxDevices);

                    var serverOptions = options.GetServerOptions();
                    ClassicAssert.AreEqual(64, serverOptions.DeviceAioMaxDevices);

                    serverOptions.Initialize();
                    ClassicAssert.AreEqual(64, NativeStorageDevice.AioMaxDevices);
                }
            }
            finally
            {
                NativeStorageDevice.AioMaxDevices = savedAioMaxDevices;
            }
        }

        [Test]
        public void DeviceUringSqPollOptions()
        {
            // Defaults: opt-in SQPOLL is off and the idle window is the native default (0) per
            // defaults.conf, flowing through to GarnetServerOptions unchanged.
            {
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(false, options.DeviceUringSqPoll);
                ClassicAssert.AreEqual(0, options.DeviceUringSqPollIdleMs);

                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsFalse(serverOptions.DeviceUringSqPoll);
                ClassicAssert.AreEqual(0, serverOptions.DeviceUringSqPollIdleMs);
            }

            // Explicit values are parsed and flow through to GarnetServerOptions.
            {
                var args = new[] { "--device-uring-sqpoll", "true", "--device-uring-sqpoll-idle-ms", "2000" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(true, options.DeviceUringSqPoll);
                ClassicAssert.AreEqual(2000, options.DeviceUringSqPollIdleMs);

                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsTrue(serverOptions.DeviceUringSqPoll);
                ClassicAssert.AreEqual(2000, serverOptions.DeviceUringSqPollIdleMs);
            }
        }

        [Test]
        public void ImportExportConfigLocal()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            string dir = TestUtils.MethodTestDir;
            string configPath = $"{dir}\\test1.conf";

            // Help
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(["--help"], out var options, out var invalidOptions, out _, out var exitGracefully, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful);
            ClassicAssert.IsTrue(exitGracefully);

            // Version
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(["--version"], out options, out invalidOptions, out _, out exitGracefully, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful);
            ClassicAssert.IsTrue(exitGracefully);

            // No import path, no command line args
            // Check values match those on defaults.conf
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(null, out options, out invalidOptions, out var optionsJson, out exitGracefully, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.AreEqual("16m", options.PageSize);
            ClassicAssert.AreEqual("16g", options.LogMemorySize);
            var nonDefaultOptions = JsonSerializer.Deserialize<Dictionary<string, object>>(optionsJson);
            ClassicAssert.IsEmpty(nonDefaultOptions);

            // No import path, include command line args, export to file
            // Check values from command line override values from defaults.conf
            static string GetFullExtensionBinPath(string relativePath) => Path.GetFullPath(relativePath, TestUtils.RootTestsProjectPath);
            var binPaths = new[] { GetFullExtensionBinPath(Path.Combine("standalone", "Garnet.test")), GetFullExtensionBinPath(Path.Combine("cluster", "Garnet.test.cluster")) };
            var modules = new[] { Assembly.GetExecutingAssembly().Location };

            var args = new[] { "--config-export-path", configPath, "-p", "8m", "-m", "128m", "-s", "2g", "--index", "128m", "--recover", "--port", "53", "--reviv-fraction", "0.5", "--reviv-bin-record-counts", "1,2,3", "--extension-bin-paths", string.Join(',', binPaths), "--loadmodulecs", string.Join(',', modules) };
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out optionsJson, out exitGracefully, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.AreEqual("8m", options.PageSize);
            ClassicAssert.AreEqual("128m", options.LogMemorySize);
            ClassicAssert.AreEqual("2g", options.SegmentSize);
            ClassicAssert.AreEqual(53, options.Port);
            ClassicAssert.AreEqual(0.5, options.RevivifiableFraction);
            CollectionAssert.AreEqual(new[] { 1, 2, 3 }, options.RevivBinRecordCounts);
            ClassicAssert.IsTrue(options.Recover);
            ClassicAssert.IsTrue(File.Exists(configPath));
            CollectionAssert.AreEqual(binPaths, options.ExtensionBinPaths);
            CollectionAssert.AreEqual(modules, options.LoadModuleCS);

            // Validate non-default configuration options
            nonDefaultOptions = JsonSerializer.Deserialize<Dictionary<string, object>>(optionsJson);
            ClassicAssert.AreEqual(9, nonDefaultOptions.Count);
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.PageSize)));
            ClassicAssert.AreEqual("8m", ((JsonElement)nonDefaultOptions[nameof(Options.PageSize)]).GetString());
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.Port)));
            ClassicAssert.AreEqual(53, ((JsonElement)nonDefaultOptions[nameof(Options.Port)]).GetInt32());
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.RevivifiableFraction)));
            ClassicAssert.AreEqual(0.5, ((JsonElement)nonDefaultOptions[nameof(Options.RevivifiableFraction)]).GetDouble());
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.RevivBinRecordCounts)));
            ClassicAssert.AreEqual(new[] { 1, 2, 3 },
                ((JsonElement)nonDefaultOptions[nameof(Options.RevivBinRecordCounts)]).EnumerateArray()
                .Select(i => i.GetInt32()));
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.Recover)));
            ClassicAssert.AreEqual(true, ((JsonElement)nonDefaultOptions[nameof(Options.Recover)]).GetBoolean());
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.LoadModuleCS)));
            ClassicAssert.AreEqual(modules,
                ((JsonElement)nonDefaultOptions[nameof(Options.LoadModuleCS)]).EnumerateArray()
                .Select(m => m.GetString()));

            // Import from previous export command, no command line args
            // Check values from import path override values from default.conf
            args = ["--config-import-path", configPath];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out optionsJson, out exitGracefully, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.IsTrue(options.PageSize == "8m");
            ClassicAssert.IsTrue(options.LogMemorySize == "128m");
            CollectionAssert.AreEqual(new[] { 1, 2, 3 }, options.RevivBinRecordCounts);
            CollectionAssert.AreEqual(binPaths, options.ExtensionBinPaths);
            CollectionAssert.AreEqual(modules, options.LoadModuleCS);

            // Validate non-default configuration options
            nonDefaultOptions = JsonSerializer.Deserialize<Dictionary<string, object>>(optionsJson);
            ClassicAssert.AreEqual(9, nonDefaultOptions.Count);
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.PageSize)));
            ClassicAssert.AreEqual("8m", ((JsonElement)nonDefaultOptions[nameof(Options.PageSize)]).GetString());

            // Import from previous export command, include command line args, export to file
            // Check values from import path override values from default.conf, and values from command line override values from default.conf and import path
            binPaths = [GetFullExtensionBinPath(Path.Combine("standalone", "Garnet.test"))];
            args = ["--config-import-path", configPath, "-p", "12m", "-s", "1g", "--recover", "false", "--index", "256m", "--port", "0", "--no-obj", "--aof", "--reviv-bin-record-counts", "4,5", "--extension-bin-paths", string.Join(',', binPaths)];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out optionsJson, out exitGracefully, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.AreEqual("12m", options.PageSize);
            ClassicAssert.AreEqual("128m", options.LogMemorySize);
            ClassicAssert.AreEqual("1g", options.SegmentSize);
            ClassicAssert.AreEqual(0, options.Port);
            ClassicAssert.IsFalse(options.Recover);
            ClassicAssert.IsTrue(options.DisableObjects);
            ClassicAssert.IsTrue(options.EnableAOF);
            CollectionAssert.AreEqual(new[] { 4, 5 }, options.RevivBinRecordCounts);
            CollectionAssert.AreEqual(binPaths, options.ExtensionBinPaths);

            // Validate non-default configuration options
            nonDefaultOptions = JsonSerializer.Deserialize<Dictionary<string, object>>(optionsJson);
            ClassicAssert.AreEqual(10, nonDefaultOptions.Count);
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.PageSize)));
            ClassicAssert.AreEqual("12m", ((JsonElement)nonDefaultOptions[nameof(Options.PageSize)]).GetString());
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.Port)));
            ClassicAssert.AreEqual(0, ((JsonElement)nonDefaultOptions[nameof(Options.Port)]).GetInt32());
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.IndexMemorySize)));
            ClassicAssert.AreEqual("256m", ((JsonElement)nonDefaultOptions[nameof(Options.IndexMemorySize)]).GetString());
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.RevivBinRecordCounts)));
            ClassicAssert.AreEqual(new[] { 4, 5 },
                ((JsonElement)nonDefaultOptions[nameof(Options.RevivBinRecordCounts)]).EnumerateArray()
                .Select(i => i.GetInt32()));
            ClassicAssert.IsFalse(nonDefaultOptions.ContainsKey(nameof(Options.Recover)));
            ClassicAssert.IsTrue(nonDefaultOptions.ContainsKey(nameof(Options.DisableObjects)));
            ClassicAssert.IsTrue(((JsonElement)nonDefaultOptions[nameof(Options.DisableObjects)]).GetBoolean());

            // No import path, include command line args
            // Check that all invalid options flagged
            args = ["--bind", "1.1.1.257 127.0.0.1 -::1", "-m", "12mg", "--port", "-1", "--mutable-percent", "101", "--acl-file", "nx_dir/nx_file.txt", "--tls", "--reviv-fraction", "1.1", "--cert-file-name", "testcert.crt"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out exitGracefully, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful);
            ClassicAssert.IsFalse(exitGracefully);
            ClassicAssert.IsNull(options);
            ClassicAssert.AreEqual(7, invalidOptions.Count);
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.Address)));
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.LogMemorySize)));
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.Port)));
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.MutablePercent)));
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.AclFile)));
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.RevivifiableFraction)));
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.CertFileName)));

            TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
        }

        [Test]
        public void ImportExportRedisConfigLocal()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            var dir = TestUtils.MethodTestDir;
            var garnetConfigPath = $"{dir}\\test1.conf";
            var redisConfigPath = $"redis.conf";

            // Import from redis.conf file, no command line args
            // Check values from import path override values from default.conf
            var args = new[] { "--config-import-path", redisConfigPath, "--config-import-format", "RedisConf" };
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.AreEqual("127.0.0.1 -::1", options.Address);
            ClassicAssert.AreEqual(CommandLineBooleanOption.No, options.ProtectedMode);
            ClassicAssert.AreEqual(ConnectionProtectionOption.Local, options.EnableDebugCommand);
            ClassicAssert.AreEqual(ConnectionProtectionOption.Yes, options.EnableModuleCommand);
            ClassicAssert.AreEqual(6379, options.Port);
            ClassicAssert.AreEqual("20gb", options.LogMemorySize);
            ClassicAssert.AreEqual("./garnet-log", options.FileLogger);
            ClassicAssert.AreEqual("./", options.CheckpointDir);
            ClassicAssert.IsTrue(options.EnableCluster);
            ClassicAssert.AreEqual("foobared", options.Password);
            ClassicAssert.AreEqual(4, options.ThreadPoolMinThreads);
            ClassicAssert.AreEqual(15, options.ClusterTimeout);
            ClassicAssert.AreEqual(LogLevel.Information, options.LogLevel);
            ClassicAssert.AreEqual(10, options.ReplicaSyncDelayMs);
            ClassicAssert.IsTrue(options.EnableTLS);
            ClassicAssert.IsTrue(options.ClientCertificateRequired);
            ClassicAssert.AreEqual("testcert.pfx", options.CertFileName);
            ClassicAssert.AreEqual("placeholder", options.CertPassword);
            ClassicAssert.AreEqual(10000, options.SlowLogThreshold);
            ClassicAssert.AreEqual(128, options.SlowLogMaxEntries);
            ClassicAssert.AreEqual(32, options.MaxDatabases);

            // Import from redis.conf file, include command line args
            // Check values from import path override values from default.conf, and values from command line override values from default.conf and import path
            args = ["--config-import-path", redisConfigPath, "--config-import-format", "RedisConf", "--config-export-path", garnetConfigPath, "-p", "12m", "--tls", "false", "--minthreads", "6", "--client-certificate-required", "true", "--max-databases", "64"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.AreEqual("12m", options.PageSize);
            ClassicAssert.AreEqual("20gb", options.LogMemorySize);
            ClassicAssert.AreEqual("1g", options.SegmentSize);
            ClassicAssert.AreEqual(6, options.ThreadPoolMinThreads);
            ClassicAssert.AreEqual(10, options.ReplicaSyncDelayMs);
            ClassicAssert.IsFalse(options.EnableTLS);
            ClassicAssert.IsTrue(options.ClientCertificateRequired);
            ClassicAssert.AreEqual("testcert.pfx", options.CertFileName);
            ClassicAssert.AreEqual("placeholder", options.CertPassword);
            ClassicAssert.AreEqual(10000, options.SlowLogThreshold);
            ClassicAssert.AreEqual(128, options.SlowLogMaxEntries);
            ClassicAssert.AreEqual(64, options.MaxDatabases);
            ClassicAssert.IsTrue(File.Exists(garnetConfigPath));

            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
        }

        [TestCase("15000", 15)]
        [TestCase("15001", 16)]
        [TestCase("1000", 1)]
        [TestCase("999", 1)]
        [TestCase("1", 1)]
        [TestCase("0", 0)]
        [TestCase("2147483647", 2147484)]
        public void ImportRedisConfigClusterNodeTimeout(string redisValue, int expectedSeconds)
        {
            var parseSuccessful = TryImportRedisClusterNodeTimeout(redisValue, out var options, out var invalidOptions);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            ClassicAssert.AreEqual(expectedSeconds, options.ClusterTimeout);
        }

        [TestCase("-1")]
        [TestCase("-15000")]
        public void ImportRedisConfigRejectsNegativeClusterNodeTimeout(string redisValue)
        {
            var parseSuccessful = TryImportRedisClusterNodeTimeout(redisValue, out _, out var invalidOptions);
            ClassicAssert.IsFalse(parseSuccessful);
            CollectionAssert.AreEqual(new[] { nameof(Options.ClusterTimeout) }, invalidOptions);
        }

        private static bool TryImportRedisClusterNodeTimeout(string redisValue, out Options options, out List<string> invalidOptions)
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                Directory.CreateDirectory(TestUtils.MethodTestDir);
                var redisConfigPath = Path.Combine(TestUtils.MethodTestDir, "redis.conf");
                File.WriteAllText(redisConfigPath, $"cluster-node-timeout {redisValue}\n");

                var args = new[] { "--config-import-path", redisConfigPath, "--config-import-format", "RedisConf" };
                return ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            }
            finally
            {
                TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            }
        }

        [Test]
        public void ImportExportConfigAzure()
        {
            if (!TestUtils.IsRunningAzureTests)
            {
                Assert.Ignore("Azure tests are disabled.");
            }

            var AzureTestDirectory = $"{TestContext.CurrentContext.Test.MethodName.ToLowerInvariant()}";
            var configPath = $"{AzureTestDirectory}/test1.config";
            var AzureEmulatedStorageString = "UseDevelopmentStorage=true;";

            // Delete blob if exists
            var deviceFactory = TestUtils.AzureStorageNamedDeviceFactoryCreator.Create(AzureTestDirectory);
            deviceFactory.Delete(new FileDescriptor { directoryName = "" });

            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(null, out var options, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.IsTrue(options.PageSize == "16m");
            ClassicAssert.IsTrue(options.LogMemorySize == "16g");
            ClassicAssert.IsNull(options.AzureStorageServiceUri);
            ClassicAssert.IsNull(options.AzureStorageManagedIdentity);
            ClassicAssert.AreNotEqual(DeviceType.AzureStorage, options.GetDeviceType());

            var args = new[] { "--storage-string", AzureEmulatedStorageString, "--use-azure-storage-for-config-export", "true", "--config-export-path", configPath, "-p", "8m", "-m", "128m", "--storage-service-uri", "https://demo.blob.core.windows.net", "--storage-managed-identity", "demo" };
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.IsTrue(options.PageSize == "8m");
            ClassicAssert.IsTrue(options.LogMemorySize == "128m");
            ClassicAssert.IsTrue(options.AzureStorageServiceUri == "https://demo.blob.core.windows.net");
            ClassicAssert.IsTrue(options.AzureStorageManagedIdentity == "demo");

            args = ["--storage-string", AzureEmulatedStorageString, "--use-azure-storage-for-config-import", "true", "--config-import-path", configPath];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            ClassicAssert.IsTrue(options.PageSize == "8m");
            ClassicAssert.IsTrue(options.LogMemorySize == "128m");
            ClassicAssert.IsTrue(options.AzureStorageServiceUri == "https://demo.blob.core.windows.net");
            ClassicAssert.IsTrue(options.AzureStorageManagedIdentity == "demo");

            // Delete blob
            deviceFactory.Delete(new FileDescriptor { directoryName = "" });
        }

        [Test]
        public void AzureStorageConfiguration()
        {
            // missing both storage-string and storage-service-uri
            var args = new string[] { "--use-azure-storage", "true" };
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            Assert.Throws<InvalidAzureConfiguration>(() => options.GetServerOptions());

            // valid storage-string
            args = ["--use-azure-storage", "--storage-string", "UseDevelopmentStorage=true;"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            Assert.DoesNotThrow(() => options.GetServerOptions());

            // secure service-uri with managed-identity
            args = ["--use-azure-storage", "--storage-service-uri", "https://demo.blob.core.windows.net", "--storage-managed-identity", "demo"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            Assert.DoesNotThrow(() => options.GetServerOptions());

            // secure service-uri with workload-identity and no managed-identity
            args = ["--use-azure-storage", "--storage-service-uri", "https://demo.blob.core.windows.net"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            Assert.DoesNotThrow(() => options.GetServerOptions());

            // insecure service-uri with managed-identity
            args = ["--use-azure-storage", "--storage-service-uri", "http://demo.blob.core.windows.net", "--storage-managed-identity", "demo"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 1);
            ClassicAssert.AreEqual(invalidOptions[0], nameof(Options.AzureStorageServiceUri));

            // using both storage-string and managed-identity
            args = ["--use-azure-storage", "--storage-string", "UseDevelopmentStorage", "--storage-managed-identity", "demo", "--storage-service-uri", "https://demo.blob.core.windows.net"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(invalidOptions.Count, 0);
            Assert.Throws<InvalidAzureConfiguration>(() => options.GetServerOptions());
        }

        [Test]
        public void LuaMemoryOptions()
        {
            // Command line
            {
                // Defaults to Native with no limit
                {
                    var args = new[] { "--lua" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Native, options.LuaMemoryManagementMode);
                    ClassicAssert.IsNull(options.LuaScriptMemoryLimit);
                }

                // Native with limit rejected
                {
                    var args = new[] { "--lua", "--lua-script-memory-limit", "10m" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Tracked with no limit works
                {
                    var args = new[] { "--lua", "--lua-memory-management-mode", "Tracked" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Tracked, options.LuaMemoryManagementMode);
                    ClassicAssert.IsNull(options.LuaScriptMemoryLimit);
                }

                // Tracked with limit works
                {
                    var args = new[] { "--lua", "--lua-memory-management-mode", "Tracked", "--lua-script-memory-limit", "10m" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Tracked, options.LuaMemoryManagementMode);
                    ClassicAssert.AreEqual("10m", options.LuaScriptMemoryLimit);
                }

                // Tracked with bad limit rejected
                {
                    var args = new[] { "--lua", "--lua-memory-management-mode", "Tracked", "--lua-script-memory-limit", "10Q" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Managed with no limit works
                {
                    var args = new[] { "--lua", "--lua-memory-management-mode", "Managed" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Managed, options.LuaMemoryManagementMode);
                    ClassicAssert.IsNull(options.LuaScriptMemoryLimit);
                }

                // Managed with limit works
                {
                    var args = new[] { "--lua", "--lua-memory-management-mode", "Managed", "--lua-script-memory-limit", "10m" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Managed, options.LuaMemoryManagementMode);
                    ClassicAssert.AreEqual("10m", options.LuaScriptMemoryLimit);
                }

                // Managed with bad limit rejected
                {
                    var args = new[] { "--lua", "--lua-memory-management-mode", "Managed", "--lua-script-memory-limit", "10Q" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }

            // Garnet.conf
            {
                // Defaults to Native with no limit
                {
                    const string JSON = @"{ ""EnableLua"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Native, options.LuaMemoryManagementMode);
                    ClassicAssert.IsNull(options.LuaScriptMemoryLimit);
                }

                // Native with limit rejected
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaScriptMemoryLimit"": ""10m"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Tracked with no limit works
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaMemoryManagementMode"": ""Tracked"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Tracked, options.LuaMemoryManagementMode);
                    ClassicAssert.IsNull(options.LuaScriptMemoryLimit);
                }

                // Tracked with limit works
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaMemoryManagementMode"": ""Tracked"", ""LuaScriptMemoryLimit"": ""10m"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Tracked, options.LuaMemoryManagementMode);
                    ClassicAssert.AreEqual("10m", options.LuaScriptMemoryLimit);
                }

                // Tracked with bad limit rejected
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaMemoryManagementMode"": ""Tracked"", ""LuaScriptMemoryLimit"": ""10Q"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Managed with no limit works
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaMemoryManagementMode"": ""Managed"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Managed, options.LuaMemoryManagementMode);
                    ClassicAssert.IsNull(options.LuaScriptMemoryLimit);
                }

                // Managed with limit works
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaMemoryManagementMode"": ""Managed"", ""LuaScriptMemoryLimit"": ""10m"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaMemoryManagementMode.Managed, options.LuaMemoryManagementMode);
                    ClassicAssert.AreEqual("10m", options.LuaScriptMemoryLimit);
                }

                // Managed with bad limit rejected
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaMemoryManagementMode"": ""Managed"", ""LuaScriptMemoryLimit"": ""10Q"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void LuaTimeoutOptions()
        {
            // Command line args
            {
                // No value is accepted
                {
                    var args = new[] { "--lua" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(0, options.LuaScriptTimeoutMs);
                }

                // Positive accepted
                {
                    var args = new[] { "--lua", "--lua-script-timeout", "10" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(10, options.LuaScriptTimeoutMs);
                }

                // > 0 and < 10 rejected
                for (var ms = 1; ms < 10; ms++)
                {
                    var args = new[] { "--lua", "--lua-script-timeout", ms.ToString() };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Negative rejected
                {
                    var args = new[] { "--lua", "--lua-script-timeout", "-10" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }

            // Garnet.conf
            {
                // No value is accepted
                {
                    const string JSON = @"{ ""EnableLua"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(0, options.LuaScriptTimeoutMs);
                }

                // Positive accepted
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaScriptTimeoutMs"": 10 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(10, options.LuaScriptTimeoutMs);
                }

                // > 0 and < 10 rejected
                for (var ms = 1; ms < 10; ms++)
                {
                    var json = $@"{{ ""EnableLua"": true, ""LuaScriptTimeoutMs"": {ms} }}";
                    var parseSuccessful = TryParseGarnetConfOptions(json, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Negative rejected
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaScriptTimeoutMs"": -10 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void LuaLoggingOptions()
        {
            // Command line args
            {
                // No value is accepted
                {
                    var args = new[] { "--lua" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Enable, options.LuaLoggingMode);
                }

                // Enable accepted
                {
                    var args = new[] { "--lua", "--lua-logging-mode", "Enable" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Enable, options.LuaLoggingMode);
                }

                // Silent accepted
                {
                    var args = new[] { "--lua", "--lua-logging-mode", "Silent" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Silent, options.LuaLoggingMode);
                }

                // Disable accepted
                {
                    var args = new[] { "--lua", "--lua-logging-mode", "Disable" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Disable, options.LuaLoggingMode);
                }

                // Invalid rejected
                {
                    var args = new[] { "--lua", "--lua-logging-mode", "Foo" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }

            // JSON args
            {
                // No value is accepted
                {
                    const string JSON = @"{ ""EnableLua"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Enable, options.LuaLoggingMode);
                }

                // Enable accepted
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaLoggingMode"": ""Enable"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Enable, options.LuaLoggingMode);
                }

                // Silent accepted
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaLoggingMode"": ""Silent"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Silent, options.LuaLoggingMode);
                }

                // Disable accepted
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaLoggingMode"": ""Disable"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(LuaLoggingMode.Disable, options.LuaLoggingMode);
                }

                // Invalid rejected
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaLoggingMode"": ""Foo"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void LuaAllowedFunctions()
        {
            // Command line args
            {
                // No value is accepted
                {
                    var args = new[] { "--lua" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(0, options.LuaAllowedFunctions.Count());
                }

                // One option works
                {
                    var args = new[] { "--lua", "--lua-allowed-functions", "os" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(1, options.LuaAllowedFunctions.Count());
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("os"));
                }

                // Multiple option works
                {
                    var args = new[] { "--lua", "--lua-allowed-functions", "os,assert,rawget" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(3, options.LuaAllowedFunctions.Count());
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("os"));
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("assert"));
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("rawget"));
                }

                // Invalid rejected
                {
                    var args = new[] { "--lua", "--lua-allowed-functions" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }

            // JSON args
            {
                // No value is accepted
                {
                    const string JSON = @"{ ""EnableLua"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(0, options.LuaAllowedFunctions.Count());
                }

                // One option works
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaAllowedFunctions"": [""os""] }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(1, options.LuaAllowedFunctions.Count());
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("os"));
                }

                // Multiple option works
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaAllowedFunctions"": [""os"", ""assert"", ""rawget""] }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableLua);
                    ClassicAssert.AreEqual(3, options.LuaAllowedFunctions.Count());
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("os"));
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("assert"));
                    ClassicAssert.IsTrue(options.LuaAllowedFunctions.Contains("rawget"));
                }

                // Invalid rejected
                {
                    const string JSON = @"{ ""EnableLua"": true, ""LuaAllowedFunctions"": { } }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void ClusterReplicationReestablishmentTimeout()
        {
            // Command line args
            {
                // No value is accepted
                {
                    var args = Array.Empty<string>();
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.ClusterReplicationReestablishmentTimeout);
                }

                // 0 accepted
                {
                    var args = new[] { "--cluster-replication-reestablishment-timeout", "0" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.ClusterReplicationReestablishmentTimeout);
                }

                // Positive accepted
                {
                    var args = new[] { "--cluster-replication-reestablishment-timeout", "30" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(30, options.ClusterReplicationReestablishmentTimeout);
                }

                // Negative rejected
                {
                    var args = new[] { "--cluster-replication-reestablishment-timeout", "-1" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Invalid rejected
                {
                    var args = new[] { "--cluster-replication-reestablishment-timeout", "foo" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }

            // JSON args
            {
                // No value is accepted
                {
                    const string JSON = @"{ }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.ClusterReplicationReestablishmentTimeout);
                }

                // 0 accepted
                {
                    const string JSON = @"{ ""ClusterReplicationReestablishmentTimeout"": 0 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.ClusterReplicationReestablishmentTimeout);
                }

                // Positive accepted
                {
                    const string JSON = @"{ ""ClusterReplicationReestablishmentTimeout"": 30 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(30, options.ClusterReplicationReestablishmentTimeout);
                }

                // Negative rejected
                {
                    const string JSON = @"{ ""ClusterReplicationReestablishmentTimeout"": -1 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Invalid rejected
                {
                    const string JSON = @"{ ""ClusterReplicationReestablishmentTimeout"": ""foo"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void ClusterReplicaResumeWithData()
        {
            // Command line args
            {
                // Default accepted
                {
                    var args = Array.Empty<string>();
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.ClusterReplicaResumeWithData);
                }

                // Switch is accepted
                {
                    var args = new[] { "--cluster-replica-resume-with-data" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.ClusterReplicaResumeWithData);
                }
            }

            // JSON args
            {
                // Default accepted
                {
                    const string JSON = @"{ }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.ClusterReplicaResumeWithData);
                }

                // False is accepted
                {
                    const string JSON = @"{ ""ClusterReplicaResumeWithData"": false }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.ClusterReplicaResumeWithData);
                }

                // True is accepted
                {
                    const string JSON = @"{ ""ClusterReplicaResumeWithData"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.ClusterReplicaResumeWithData);
                }

                // Invalid rejected
                {
                    const string JSON = @"{ ""ClusterReplicaResumeWithData"": ""foo"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void EnableVectorSetPreview()
        {
            // Command line args
            {
                // Default accepted
                {
                    var args = Array.Empty<string>();
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.EnableVectorSetPreview);
                }

                // Switch is accepted
                {
                    var args = new[] { "--enable-vector-set-preview" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableVectorSetPreview);
                }
            }

            // JSON args
            {
                // Default accepted
                {
                    const string JSON = @"{ }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.EnableVectorSetPreview);
                }

                // False is accepted
                {
                    const string JSON = @"{ ""EnableVectorSetPreview"": false }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.EnableVectorSetPreview);
                }

                // True is accepted
                {
                    const string JSON = @"{ ""EnableVectorSetPreview"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableVectorSetPreview);
                }

                // Invalid rejected
                {
                    const string JSON = @"{ ""EnableVectorSetPreview"": ""foo"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void MinimumPageSizeWithVectorSetPreview()
        {
            // Command line args
            {
                // Allow exactly minimum
                {
                    var args = new[] { "--enable-vector-set-preview", "--page", "16k" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableVectorSetPreview);
                    ClassicAssert.AreEqual("16k", options.PageSize);
                }

                // Allow lower than minimum if preview not enabled
                {
                    var args = new[] { "--page", "1k" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.EnableVectorSetPreview);
                    ClassicAssert.AreEqual("1k", options.PageSize);
                }

                // Reject too small
                {
                    var args = new[] { "--enable-vector-set-preview", "--page", "4k" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }

            // JSON args
            {
                // Allow exactly minimum
                {
                    const string JSON = @"{ ""EnableVectorSetPreview"": true, ""PageSize"": ""16k"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.EnableVectorSetPreview);
                    ClassicAssert.AreEqual("16k", options.PageSize);
                }

                // Allow lower than minimum if preview not enabled
                {
                    const string JSON = @"{ ""EnableVectorSetPreview"": false, ""PageSize"": ""1k"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.EnableVectorSetPreview);
                    ClassicAssert.AreEqual("1k", options.PageSize);
                }

                // Reject too small
                {
                    const string JSON = @"{ ""EnableVectorSetPreview"": true, ""PageSize"": ""4k"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void VectorSetQuantizationTaskCount()
        {
            // Command line args
            {
                // Default accepted
                {
                    var args = Array.Empty<string>();
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.VectorSetQuantizationTaskCount);
                }

                // Switch is accepted
                {
                    var args = new[] { "--vector-set-quantization-task-count", "1" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(1, options.VectorSetQuantizationTaskCount);
                }

                // Zero is accepted
                {
                    var args = new[] { "--vector-set-quantization-task-count", "0" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.VectorSetQuantizationTaskCount);
                }

                // Invalid rejected
                {
                    var args = new[] { "--vector-set-quantization-task-count", "foo" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Too low rejected
                {
                    var args = new[] { "--vector-set-quantization-task-count", "-1" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Too high rejected
                {
                    var args = new[] { "--vector-set-quantization-task-count", "2147483648" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }

            // JSON args
            {
                // Default accepted
                {
                    const string JSON = @"{ }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.VectorSetQuantizationTaskCount);
                }

                // Field is accepted
                {
                    const string JSON = @"{ ""VectorSetQuantizationTaskCount"": 1 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(1, options.VectorSetQuantizationTaskCount);
                }

                // Zero is accepted
                {
                    const string JSON = @"{ ""VectorSetQuantizationTaskCount"": 0 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.AreEqual(0, options.VectorSetQuantizationTaskCount);
                }

                // Invalid rejected
                {
                    const string JSON = @"{ ""VectorSetQuantizationTaskCount"": ""foo"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Too low rejected
                {
                    const string JSON = @"{ ""VectorSetQuantizationTaskCount"": -1 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }

                // Too high rejected
                {
                    const string JSON = @"{ ""VectorSetQuantizationTaskCount"": 2147483648 }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out var exitGracefully);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        /// <summary>
        /// Import a garnet.conf file with the given contents
        /// </summary>
        private static bool TryParseGarnetConfOptions(string json, out Options options, out List<string> invalidOptions, out bool exitGracefully)
        {
            var tempPath = Path.GetTempFileName();
            try
            {
                File.WriteAllText(tempPath, json);

                return ServerSettingsManager.TryParseCommandLineArguments(["--config-import-path", tempPath], out options, out invalidOptions, out _, out exitGracefully, silentMode: true);
            }
            finally
            {
                try
                {
                    File.Delete(tempPath);
                }
                catch
                {
                    // Best effort
                }
            }
        }

        [Test]
        public void UnixSocketPath_CanParseValidPath()
        {
            string[] args = ["--unixsocket", "./config-parse-test.sock"];
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
        }

        [Test]
        public void UnixSocketPath_InvalidPathFails()
        {
            // Socket path directory does not exists
            string[] args = ["--unixsocket", "./does-not-exists/config-parse-test.sock"];
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful);
        }

        [Test]
        public void UnixSocketPermission_CanParseValidPermission()
        {
            if (OperatingSystem.IsWindows())
                return;

            string[] args = ["--unixsocketperm", "777"];
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(777, options.UnixSocketPermission);
        }

        [Test]
        public void UnixSocketPermission_InvalidPermissionFails()
        {
            if (OperatingSystem.IsWindows())
                return;

            string[] args = ["--unixsocketperm", "888"];
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful);
        }

        [Test]
        [TestCase(TestUtils.pemCertFile)]
        [TestCase("testcert.crt")]
        [TestCase("testcert.cer")]
        public void CertFileName_AcceptsPemExtensions(string certFileName)
        {
            // Only the extension is under test here, so it's fine to point multiple extensions at the same PEM contents.
            var certFilePath = certFileName;
            if (certFileName != TestUtils.pemCertFile)
            {
                Directory.CreateDirectory(TestUtils.MethodTestDir);
                certFilePath = Path.Combine(TestUtils.MethodTestDir, certFileName);
                File.Copy(TestUtils.pemCertFile, certFilePath, overwrite: true);
            }

            string[] args = ["--tls", "--cert-file-name", certFilePath];
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            ClassicAssert.AreEqual(certFilePath, options.CertFileName);

            TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
        }

        [Test]
        public void CertFileName_RejectsUnsupportedExtension()
        {
            // File exists, but its extension is not one of the recognized certificate extensions.
            Directory.CreateDirectory(TestUtils.MethodTestDir);
            var unsupportedExtensionFile = Path.Combine(TestUtils.MethodTestDir, "testcert.txt");
            File.Copy(TestUtils.certFile, unsupportedExtensionFile, overwrite: true);

            string[] args = ["--tls", "--cert-file-name", unsupportedExtensionFile];
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful);
            ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.CertFileName)));

            TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
        }

        [Test]
        [TestCase(ConnectionProtectionOption.No)]
        [TestCase(ConnectionProtectionOption.Local)]
        [TestCase(ConnectionProtectionOption.Yes)]
        public async Task ConnectionProtectionTest(ConnectionProtectionOption connectionProtectionOption)
        {
            List<IPAddress> addresses = [IPAddress.IPv6Loopback, IPAddress.Loopback];

            var hostname = TestUtils.GetHostName();

            var address = Dns.GetHostAddresses(hostname).Where(x => !IPAddress.IsLoopback(x)).FirstOrDefault();
            if (address == default)
            {
                if (connectionProtectionOption == ConnectionProtectionOption.Local)
                    Assert.Ignore("No nonloopback address");
            }
            else
            {
                addresses.Add(address);
            }

            var endpoints = addresses.Select(address => new IPEndPoint(address, TestUtils.TestPort)).ToArray();
            var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, endpoints: endpoints,
                                                      enableDebugCommand: connectionProtectionOption);
            server.Start();

            foreach (var endpoint in endpoints)
            {
                var shouldfail = connectionProtectionOption == ConnectionProtectionOption.No ||
                        (!IPAddress.IsLoopback(endpoint.Address) && connectionProtectionOption == ConnectionProtectionOption.Local);
                var client = TestUtils.GetGarnetClientSession(endPoint: endpoint);
                client.Connect();

                try
                {
                    var result = await client.ExecuteAsync("DEBUG", "LOG", "Loopback test").ConfigureAwait(false);
                    if (shouldfail)
                        Assert.Fail("Connection protection should have not allowed the command to run");
                    else
                        ClassicAssert.AreEqual("OK", result);
                }
                catch (Exception ex)
                {
                    if (shouldfail)
                        ClassicAssert.AreEqual("ERR", ex.Message[0..3]);
                    else
                        Assert.Fail("Connection protection should have allowed command from this address");
                }
                finally
                {
                    client.Dispose();
                }
            }

            server.Dispose();
        }

        [Test]
        public async Task MultiTcpSocketTest()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            var hostname = TestUtils.GetHostName();
            var addresses = Dns.GetHostAddresses(hostname);
            addresses = [.. addresses, IPAddress.IPv6Loopback, IPAddress.Loopback];

            var endpoints = addresses.Distinct().Select(address => new IPEndPoint(address, TestUtils.TestPort)).ToArray();
            var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, endpoints: endpoints);
            server.Start();

            var clients = endpoints.Select(endpoint => TestUtils.GetGarnetClientSession(endPoint: endpoint)).ToArray();
            foreach (var client in clients)
            {
                client.Connect();
                var result = await client.ExecuteAsync("PING").ConfigureAwait(false);
                ClassicAssert.AreEqual("PONG", result);
                client.Dispose();
            }

            server.Dispose();
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir);
        }

        [Test]
        public void ClusterPreferredEndpointTypeTest()
        {
            {
                var args = Array.Empty<string>();
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(ClusterPreferredEndpointType.Ip, options.ClusterPreferredEndpointType);
            }

            {
                var args = new[] { "--cluster-preferred-endpoint-type", "ip" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(ClusterPreferredEndpointType.Ip, options.ClusterPreferredEndpointType);
            }

            {
                var args = new[] { "--cluster-preferred-endpoint-type", "hostname" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(ClusterPreferredEndpointType.Hostname, options.ClusterPreferredEndpointType);
            }

            {
                var args = new[] { "--cluster-preferred-endpoint-type", "unknown" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(ClusterPreferredEndpointType.Unknown, options.ClusterPreferredEndpointType);
            }
        }

        [Test]
        public void ClusterAnnounceHostnameTest()
        {
            {
                var args = Array.Empty<string>();
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(null, options.ClusterAnnounceHostname);
            }

            {
                var args = new[] { "--cluster-announce-hostname", "test" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual("test", options.ClusterAnnounceHostname);
            }
        }

        [Test]
        public void RevivificationFlagOrderingIndependence()
        {
            // Specifying --reviv alongside explicit bin sizes and counts should work
            // regardless of argument ordering, because the explicit bins override the
            // power-of-2 default from --reviv (as documented in --reviv help text).
            string[][] argOrderings =
            [
                ["--reviv", "--reviv-bin-record-sizes", "64,128,256", "--reviv-bin-record-counts", "100,200,300"],
                ["--reviv-bin-record-sizes", "64,128,256", "--reviv-bin-record-counts", "100,200,300", "--reviv"],
                ["--reviv-bin-record-sizes", "64,128,256", "--reviv", "--reviv-bin-record-counts", "100,200,300"],
                ["--reviv-bin-record-counts", "100,200,300", "--reviv", "--reviv-bin-record-sizes", "64,128,256"],
                ["--reviv-bin-record-counts", "100,200,300", "--reviv-bin-record-sizes", "64,128,256", "--reviv"],
            ];

            foreach (var args in argOrderings)
            {
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful, $"Parse failed for args: {string.Join(" ", args)}");

                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsFalse(serverOptions.UseRevivBinsPowerOf2, $"UseRevivBinsPowerOf2 should be false for args: {string.Join(" ", args)}");
                CollectionAssert.AreEqual(new[] { 64, 128, 256 }, serverOptions.RevivBinRecordSizes, $"RevivBinRecordSizes mismatch for args: {string.Join(" ", args)}");
                CollectionAssert.AreEqual(new[] { 100, 200, 300 }, serverOptions.RevivBinRecordCounts, $"RevivBinRecordCounts mismatch for args: {string.Join(" ", args)}");
            }

            // --reviv with only sizes (no counts) should also work in any order
            string[][] sizesOnlyOrderings =
            [
                ["--reviv", "--reviv-bin-record-sizes", "64,128"],
                ["--reviv-bin-record-sizes", "64,128", "--reviv"],
            ];

            foreach (var args in sizesOnlyOrderings)
            {
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful, $"Parse failed for args: {string.Join(" ", args)}");

                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsFalse(serverOptions.UseRevivBinsPowerOf2, $"UseRevivBinsPowerOf2 should be false for args: {string.Join(" ", args)}");
                CollectionAssert.AreEqual(new[] { 64, 128 }, serverOptions.RevivBinRecordSizes, $"RevivBinRecordSizes mismatch for args: {string.Join(" ", args)}");
            }

            // --reviv with only counts (no sizes) should still fail regardless of order
            string[][] countsOnlyOrderings =
            [
                ["--reviv", "--reviv-bin-record-counts", "100,200"],
                ["--reviv-bin-record-counts", "100,200", "--reviv"],
            ];

            foreach (var args in countsOnlyOrderings)
            {
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful, $"Parse failed for args: {string.Join(" ", args)}");

                Assert.Throws<Exception>(() => options.GetServerOptions(), $"Should throw for args: {string.Join(" ", args)}");
            }
        }

        [Test]
        public void AclStrictCustomCommands()
        {
            // Command line args
            {
                // Default (option unset) - must apply the strict default (true).
                {
                    var args = Array.Empty<string>();
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AclStrictCustomCommands);
                }

                // Explicit true is accepted.
                {
                    var args = new[] { "--acl-strict-custom-commands", "true" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AclStrictCustomCommands);
                }

                // Explicit false overrides the strict default (operator opt-out path).
                {
                    var args = new[] { "--acl-strict-custom-commands", "false" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.GetServerOptions().AclStrictCustomCommands);
                }
            }

            // JSON args
            {
                // Default (key omitted) - falls back to strict.
                {
                    const string JSON = @"{ }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AclStrictCustomCommands);
                }

                // True is accepted.
                {
                    const string JSON = @"{ ""AclStrictCustomCommands"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AclStrictCustomCommands);
                }

                // False is accepted.
                {
                    const string JSON = @"{ ""AclStrictCustomCommands"": false }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.GetServerOptions().AclStrictCustomCommands);
                }

                // Invalid value is rejected.
                {
                    const string JSON = @"{ ""AclStrictCustomCommands"": ""foo"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        /// <summary>
        /// --aof-replay-clear-above-tail and its configuration-file key, AofReplayClearAboveTail, default to true, accept true and
        /// false, and reject anything else
        /// </summary>
        [Test]
        public void AofReplayClearAboveTail()
        {
            // A host that builds GarnetServerOptions directly gets the same default as the command line
            ClassicAssert.IsTrue(new GarnetServerOptions().AofReplayClearAboveTail);

            // Command line args
            {
                // Option unset: clearing is on by default
                {
                    var args = Array.Empty<string>();
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AofReplayClearAboveTail);
                }

                {
                    var args = new[] { "--aof-replay-clear-above-tail", "true" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AofReplayClearAboveTail);
                }

                {
                    var args = new[] { "--aof-replay-clear-above-tail", "false" };
                    var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out _, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.GetServerOptions().AofReplayClearAboveTail);
                }
            }

            // JSON args
            {
                // Key omitted: clearing is on by default
                {
                    const string JSON = @"{ }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AofReplayClearAboveTail);
                }

                {
                    const string JSON = @"{ ""AofReplayClearAboveTail"": true }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsTrue(options.GetServerOptions().AofReplayClearAboveTail);
                }

                {
                    const string JSON = @"{ ""AofReplayClearAboveTail"": false }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out _, out _);
                    ClassicAssert.IsTrue(parseSuccessful);
                    ClassicAssert.IsFalse(options.GetServerOptions().AofReplayClearAboveTail);
                }

                {
                    const string JSON = @"{ ""AofReplayClearAboveTail"": ""foo"" }";
                    var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out _, out _);
                    ClassicAssert.IsFalse(parseSuccessful);
                }
            }
        }

        [Test]
        public void AofSizeLimitWithoutAofEnabled()
        {
            // Setting --aof-size-limit without --aof should throw
            var args = new[] { "--aof-size-limit", "64m" };
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            var ex = Assert.Throws<GarnetException>(() => options.GetServerOptions());
            ClassicAssert.IsTrue(ex.Message.Contains("AofSizeLimit"));

            // Setting --aof-size-limit with --aof enabled should succeed
            args = ["--aof", "--aof-size-limit", "64m"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            Assert.DoesNotThrow(() => options.GetServerOptions());
        }

        [Test]
        public void AofSegmentSizeFlowsToTsavoriteLogSettings()
        {
            // Default AofSegmentSize from defaults.conf should be 1g and applied to TsavoriteLogSettings.
            var args = new[] { "--aof" };
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            ClassicAssert.AreEqual("1g", options.AofSegmentSize);

            var serverOptions = options.GetServerOptions();
            serverOptions.GetAofSettings(0, out var logSettings);
            try
            {
                ClassicAssert.AreEqual(1, logSettings.Length);
                ClassicAssert.AreEqual(1L << 30, logSettings[0].SegmentSize);
            }
            finally
            {
                foreach (var s in logSettings)
                {
                    s.LogDevice?.Dispose();
                    s.LogCommitManager?.Dispose();
                }
            }

            // Configured AofSegmentSize should override default and propagate to TsavoriteLogSettings.SegmentSize.
            args = ["--aof", "--aof-segment-size", "64m"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            ClassicAssert.AreEqual("64m", options.AofSegmentSize);

            serverOptions = options.GetServerOptions();
            serverOptions.GetAofSettings(0, out logSettings);
            try
            {
                ClassicAssert.AreEqual(1, logSettings.Length);
                ClassicAssert.AreEqual(1L << 26, logSettings[0].SegmentSize);
            }
            finally
            {
                foreach (var s in logSettings)
                {
                    s.LogDevice?.Dispose();
                    s.LogCommitManager?.Dispose();
                }
            }

            // AofPageSize > AofSegmentSize should throw.
            args = ["--aof", "--aof-page-size", "8m", "--aof-segment-size", "4m", "--aof-memory", "16m"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            serverOptions = options.GetServerOptions();
            var ex = Assert.Throws<Exception>(() => serverOptions.GetAofSettings(0, out _));
            ClassicAssert.IsTrue(ex.Message.Contains("AofPageSize"));
            ClassicAssert.IsTrue(ex.Message.Contains("AofSegmentSize"));
            ClassicAssert.IsTrue(ex.Message.Contains("--aof-segment-size"));

            // AofMemorySize == AofPageSize should throw with a Garnet-specific message naming both
            // AofMemorySize and AofPageSize (regression test for misleading
            // "MemorySize must be at least twice the page size" error surfaced in issue #1811).
            args = ["--aof", "--aof-page-size", "64m", "--aof-memory", "64m"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            serverOptions = options.GetServerOptions();
            ex = Assert.Throws<Exception>(() => serverOptions.GetAofSettings(0, out _));
            ClassicAssert.IsTrue(ex.Message.Contains("AofMemorySize"), $"Expected message to mention AofMemorySize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("AofPageSize"), $"Expected message to mention AofPageSize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("--aof-memory"), $"Expected message to mention --aof-memory, got: {ex.Message}");

            // AofMemorySize == 2 * AofPageSize should be the minimum that succeeds.
            args = ["--aof", "--aof-page-size", "64m", "--aof-memory", "128m"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            serverOptions = options.GetServerOptions();
            serverOptions.GetAofSettings(0, out logSettings);
            try
            {
                ClassicAssert.AreEqual(1, logSettings.Length);
                ClassicAssert.AreEqual(1L << 26, logSettings[0].PageSize);
                ClassicAssert.AreEqual(1L << 27, logSettings[0].MemorySize);
            }
            finally
            {
                foreach (var s in logSettings)
                {
                    s.LogDevice?.Dispose();
                    s.LogCommitManager?.Dispose();
                }
            }

            // AofPageSize < 2 * (main-log) PageSize should throw, because an AOF entry can be as
            // large as the underlying main-log record. Regression test for the runtime
            // "Entry does not fit on page" surfaced in issue #1811.
            args = ["--aof", "--aof-page-size", "8m", "--aof-memory", "32m", "--page", "16m"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            serverOptions = options.GetServerOptions();
            ex = Assert.Throws<Exception>(() => serverOptions.GetAofSettings(0, out _));
            ClassicAssert.IsTrue(ex.Message.Contains("AofPageSize"), $"Expected message to mention AofPageSize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("PageSize"), $"Expected message to mention PageSize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("--aof-page-size"), $"Expected message to mention --aof-page-size, got: {ex.Message}");

            // AofPageSize == 2 * (main-log) PageSize should be the minimum that succeeds against the new rule.
            args = ["--aof", "--aof-page-size", "32m", "--aof-memory", "64m", "--page", "16m"];
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            serverOptions = options.GetServerOptions();
            serverOptions.GetAofSettings(0, out logSettings);
            try
            {
                ClassicAssert.AreEqual(1, logSettings.Length);
                ClassicAssert.AreEqual(1L << 25, logSettings[0].PageSize);
                ClassicAssert.AreEqual(1L << 26, logSettings[0].MemorySize);
            }
            finally
            {
                foreach (var s in logSettings)
                {
                    s.LogDevice?.Dispose();
                    s.LogCommitManager?.Dispose();
                }
            }
        }

        [Test]
        public void ObjectLogSizesFlowToKVSettings()
        {
            // Defaults from defaults.conf: 64m of memory in 8m pages, over 1g segments.
            var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments([], out var options, out var invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            ClassicAssert.AreEqual("64m", options.ObjectLogMemorySize);
            ClassicAssert.AreEqual("8m", options.ObjectLogPageSize);
            ClassicAssert.AreEqual("1g", options.ObjectLogSegmentSize);
            using (var kvSettings = options.GetServerOptions().GetSettings(null, null, null, out _))
            {
                ClassicAssert.AreEqual(1L << 26, kvSettings.ObjectLogMemorySize);
                ClassicAssert.AreEqual(1L << 23, kvSettings.ObjectLogPageSize);
                ClassicAssert.AreEqual(1L << 30, kvSettings.ObjectLogSegmentSize);
            }

            // Configured sizes override the defaults, rounding down to a power of two.
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(["--objectlog-memory", "100m", "--objectlog-page-size", "16m", "--objectlog-segment-size", "64m"],
                out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            using (var kvSettings = options.GetServerOptions().GetSettings(null, null, null, out _))
            {
                ClassicAssert.AreEqual(1L << 26, kvSettings.ObjectLogMemorySize);
                ClassicAssert.AreEqual(1L << 24, kvSettings.ObjectLogPageSize);
                ClassicAssert.AreEqual(1L << 26, kvSettings.ObjectLogSegmentSize);
            }

            // ObjectLogPageSize > ObjectLogSegmentSize should throw, naming both options.
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(["--objectlog-page-size", "8m", "--objectlog-segment-size", "4m"],
                out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            var ex = Assert.Throws<Exception>(() => options.GetServerOptions().GetSettings(null, null, null, out _));
            ClassicAssert.IsTrue(ex.Message.Contains("ObjectLogPageSize"), $"Expected message to mention ObjectLogPageSize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("ObjectLogSegmentSize"), $"Expected message to mention ObjectLogSegmentSize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("--objectlog-segment-size"), $"Expected message to mention --objectlog-segment-size, got: {ex.Message}");

            // ObjectLogMemorySize below four pages should throw, naming both options.
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(["--objectlog-memory", "16m", "--objectlog-page-size", "8m"],
                out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            ex = Assert.Throws<Exception>(() => options.GetServerOptions().GetSettings(null, null, null, out _));
            ClassicAssert.IsTrue(ex.Message.Contains("ObjectLogMemorySize"), $"Expected message to mention ObjectLogMemorySize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("ObjectLogPageSize"), $"Expected message to mention ObjectLogPageSize, got: {ex.Message}");
            ClassicAssert.IsTrue(ex.Message.Contains("--objectlog-memory"), $"Expected message to mention --objectlog-memory, got: {ex.Message}");

            // Four pages is the minimum that succeeds.
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(["--objectlog-memory", "32m", "--objectlog-page-size", "8m"],
                out options, out invalidOptions, out _, out _, silentMode: true);
            ClassicAssert.IsTrue(parseSuccessful);
            ClassicAssert.AreEqual(0, invalidOptions.Count);
            using (var kvSettings = options.GetServerOptions().GetSettings(null, null, null, out _))
            {
                ClassicAssert.AreEqual(1L << 25, kvSettings.ObjectLogMemorySize);
                ClassicAssert.AreEqual(1L << 23, kvSettings.ObjectLogPageSize);
            }

            // The segment option's former name is no longer accepted.
            parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(["--object-log-segment", "1g"], out _, out _, out _, out _, silentMode: true);
            ClassicAssert.IsFalse(parseSuccessful, "--object-log-segment was renamed to --objectlog-segment-size");
        }

        [Test]
        public void MaxInlineValueSizeParsing()
        {
            // Default value from defaults.conf is null (computed based on page size at runtime)
            {
                var args = Array.Empty<string>();
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.IsNull(options.MaxInlineValueSize);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsNull(serverOptions.MaxInlineValueSize);
                var pageSize = 1L << serverOptions.PageSizeBits();
                // With default 16m page size, the default should be 1m (min of 1m and pageSize/2)
                ClassicAssert.AreEqual(1048576, serverOptions.MaxInlineValueSizeBytes(pageSize));
            }

            // Various valid memory size strings (CLI). Use a 1g page size so the upper-bound case (15m) passes the page-fit check.
            foreach (var (input, expectedBytes) in new[] { ("64", 64), ("1k", 1024), ("4k", 4096), ("1m", 1048576), ("15m", 15 * 1048576) })
            {
                var args = new[] { "--page", "1g", "--max-inline-value-size", input };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful, $"CLI parsing failed for '{input}'");
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual(input, options.MaxInlineValueSize);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(expectedBytes, serverOptions.MaxInlineValueSizeBytes(pageSize), $"Expected {expectedBytes} bytes for '{input}'");
            }

            // JSON parsing of a valid memory size string
            {
                const string JSON = @"{ ""MaxInlineValueSize"": ""1m"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual("1m", options.MaxInlineValueSize);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(1048576, serverOptions.MaxInlineValueSizeBytes(pageSize));
            }
        }

        [Test]
        public void MaxInlineValueSizeValidation()
        {
            // Reject invalid format (CLI)
            {
                var args = new[] { "--max-inline-value-size", "abc" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsFalse(parseSuccessful);
                ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.MaxInlineValueSize)));
            }

            // Regression: the previous regex used a `[K|k|M|m|G|g]` character class which treated the pipe as a literal,
            // so inputs like '4|' were silently accepted. The tightened regex rejects them.
            {
                var args = new[] { "--max-inline-value-size", "4|" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsFalse(parseSuccessful);
                ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.MaxInlineValueSize)));
            }

            // Reject below minimum (below 0 bytes minimum) — enforced at server-options time.
            {
                var args = new[] { "--max-inline-value-size", "-1" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsFalse(parseSuccessful);
            }

            // Reject above maximum (17m > 16777214 bytes maximum) — enforced at server-options time.
            {
                var args = new[] { "--page", "1g", "--max-inline-value-size", "17m" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                var ex = Assert.Throws<Exception>(() => serverOptions.MaxInlineValueSizeBytes(pageSize));
                ClassicAssert.IsTrue(ex.Message.Contains(nameof(serverOptions.MaxInlineValueSize)));
            }

            // Accept exactly the minimum (0 bytes)
            {
                var args = new[] { "--max-inline-value-size", "0" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(0, serverOptions.MaxInlineValueSizeBytes(pageSize));
            }

            // Accept exactly the maximum (16777214 bytes). Use a 1g PageSize so the page-fit check passes.
            {
                var args = new[] { "--page", "1g", "--max-inline-value-size", "16777214" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(16777214, serverOptions.MaxInlineValueSizeBytes(pageSize));
            }

            // JSON: reject invalid format
            {
                const string JSON = @"{ ""MaxInlineValueSize"": ""xyz"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out var invalidOptions, out _);
                ClassicAssert.IsFalse(parseSuccessful);
                ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.MaxInlineValueSize)));
            }

            // JSON: reject below minimum (enforced at server-options time)
            {
                const string JSON = @"{ ""MaxInlineValueSize"": ""-1"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out var invalidOptions, out _);
                ClassicAssert.IsFalse(parseSuccessful);
            }

            // JSON: reject above maximum (enforced at server-options time)
            {
                const string JSON = @"{ ""PageSize"": ""1g"", ""MaxInlineValueSize"": ""17m"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                Assert.Throws<Exception>(() => serverOptions.MaxInlineValueSizeBytes(pageSize));
            }
        }

        [Test]
        public void MaxInlineValueSizeMustFitOnPage()
        {
            // MaxInlineValueSize equal to PageSize must throw an exception.
            {
                var args = new[] { "--page", "4k", "--max-inline-value-size", "4k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                var ex = Assert.Throws<Exception>(() => serverOptions.MaxInlineValueSizeBytes(pageSize));
                ClassicAssert.IsTrue(ex.Message.Contains("greater than half the page size"));
            }

            // MaxInlineValueSize greater than PageSize must throw an exception.
            {
                var args = new[] { "--page", "1k", "--max-inline-value-size", "4k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                var ex = Assert.Throws<Exception>(() => serverOptions.MaxInlineValueSizeBytes(pageSize));
                ClassicAssert.IsTrue(ex.Message.Contains("greater than half the page size"));
            }

            // MaxInlineValueSize equal to PageSize/2 is accepted.
            {
                var args = new[] { "--page", "8k", "--max-inline-value-size", "4k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(4096, serverOptions.MaxInlineValueSizeBytes(pageSize));
            }

            // MaxInlineValueSize strictly less than PageSize/2 is returned as-is (Tsavorite may round down internally).
            {
                var args = new[] { "--page", "16k", "--max-inline-value-size", "5k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                // Raw bytes 5120 are returned by the helper; Tsavorite may round to 4096 internally.
                ClassicAssert.AreEqual(5120, serverOptions.MaxInlineValueSizeBytes(pageSize));
            }
        }

        [Test]
        public void MaxInlineValueSizeDefaultBehavior()
        {
            // When MaxInlineValueSize is not specified and PageSize >= 2m, default should be 1m.
            {
                var args = new[] { "--page", "4m" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(1048576, serverOptions.MaxInlineValueSizeBytes(pageSize)); // 1m
            }

            // When MaxInlineValueSize is not specified and PageSize >= 2m (exactly), default should be 1m.
            {
                var args = new[] { "--page", "2m" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(1048576, serverOptions.MaxInlineValueSizeBytes(pageSize)); // 1m
            }

            // When MaxInlineValueSize is not specified and PageSize < 2m, default should be pageSize/2.
            {
                var args = new[] { "--page", "1m" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(524288, serverOptions.MaxInlineValueSizeBytes(pageSize)); // 512k = 1m/2
            }

            // When MaxInlineValueSize is not specified and PageSize is very small, default should be pageSize/2.
            {
                var args = new[] { "--page", "4k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(2048, serverOptions.MaxInlineValueSizeBytes(pageSize)); // 2k = 4k/2
            }

            // When MaxInlineValueSize IS specified, it must be <= pageSize/2.
            {
                var args = new[] { "--page", "4m", "--max-inline-value-size", "1m" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                ClassicAssert.AreEqual(1048576, serverOptions.MaxInlineValueSizeBytes(pageSize)); // 1m
            }

            // When MaxInlineValueSize IS specified but exceeds pageSize/2, throw exception.
            {
                var args = new[] { "--page", "1m", "--max-inline-value-size", "1m" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var pageSize = 1L << serverOptions.PageSizeBits();
                var ex = Assert.Throws<Exception>(() => serverOptions.MaxInlineValueSizeBytes(pageSize));
                ClassicAssert.IsTrue(ex.Message.Contains("greater than half the page size"));
            }
        }

        [Test]
        public void MaxInlineKeySizeParsing()
        {
            // Default value from defaults.conf is null (falls back to 1022 at server-options time)
            {
                var args = Array.Empty<string>();
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.IsNull(options.MaxInlineKeySize);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsNull(serverOptions.MaxInlineKeySize);
                ClassicAssert.AreEqual(1022, serverOptions.MaxInlineKeySizeBytes());
            }

            // Various valid memory size strings (CLI)
            foreach (var (input, expectedBytes) in new[] { ("0", 0), ("64", 64), ("128", 128), ("512", 512), ("1022", 1022) })
            {
                var args = new[] { "--max-inline-key-size", input };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful, $"CLI parsing failed for '{input}'");
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual(input, options.MaxInlineKeySize);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(expectedBytes, serverOptions.MaxInlineKeySizeBytes(), $"Expected {expectedBytes} bytes for '{input}'");
            }

            // JSON parsing of a valid memory size string
            {
                const string JSON = @"{ ""MaxInlineKeySize"": ""512"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual("512", options.MaxInlineKeySize);
                ClassicAssert.AreEqual(512, options.GetServerOptions().MaxInlineKeySizeBytes());
            }
        }

        [Test]
        public void MaxInlineKeySizeValidation()
        {
            // Reject invalid format (CLI)
            {
                var args = new[] { "--max-inline-key-size", "abc" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsFalse(parseSuccessful);
                ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.MaxInlineKeySize)));
            }

            // Reject below minimum (-1 bytes < 0 bytes minimum)
            {
                var args = new[] { "--max-inline-key-size", "-1" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out _, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsFalse(parseSuccessful);
            }

            // Reject above maximum (1023 bytes > 1022 bytes maximum) — enforced at server-options time.
            {
                var args = new[] { "--max-inline-key-size", "1023" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var ex = Assert.Throws<Exception>(() => serverOptions.MaxInlineKeySizeBytes());
                ClassicAssert.IsTrue(ex.Message.Contains(nameof(serverOptions.MaxInlineKeySize)));
            }

            // Reject above maximum using size suffix (1k = 1024 bytes > 1022 bytes maximum)
            {
                var args = new[] { "--max-inline-key-size", "1k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var ex = Assert.Throws<Exception>(() => serverOptions.MaxInlineKeySizeBytes());
                ClassicAssert.IsTrue(ex.Message.Contains(nameof(serverOptions.MaxInlineKeySize)));
            }

            // Accept exactly the minimum (0 bytes)
            {
                var args = new[] { "--max-inline-key-size", "0" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual(0, options.GetServerOptions().MaxInlineKeySizeBytes());
            }

            // Accept exactly the maximum (1022 bytes)
            {
                var args = new[] { "--max-inline-key-size", "1022" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual(1022, options.GetServerOptions().MaxInlineKeySizeBytes());
            }

            // JSON: reject invalid format
            {
                const string JSON = @"{ ""MaxInlineKeySize"": ""xyz"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out _, out var invalidOptions, out _);
                ClassicAssert.IsFalse(parseSuccessful);
                ClassicAssert.IsTrue(invalidOptions.Contains(nameof(Options.MaxInlineKeySize)));
            }

            // JSON: reject above maximum (enforced at server-options time)
            {
                const string JSON = @"{ ""MaxInlineKeySize"": ""1023"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                Assert.Throws<Exception>(() => serverOptions.MaxInlineKeySizeBytes());
            }
        }

        [Test]
        public void MinimumPageSize()
        {
            // PageSize below 512 bytes must be rejected at server-options consumption time.
            // 256B is a valid memory-size string at parse time but is rejected by PageSizeBits().
            {
                var args = new[] { "--page", "256" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var ex = Assert.Throws<Exception>(() => serverOptions.PageSizeBits());
                ClassicAssert.IsTrue(ex.Message.Contains(nameof(serverOptions.PageSize)));
                ClassicAssert.IsTrue(ex.Message.Contains("512"));
            }

            // 384B rounds down to 256B (previous power of 2) and is rejected.
            {
                var args = new[] { "--page", "384" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                Assert.Throws<Exception>(() => serverOptions.PageSizeBits());
            }

            // Exactly 512B is accepted.
            {
                var args = new[] { "--page", "512" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(9, serverOptions.PageSizeBits());
            }

            // 1k is accepted.
            {
                var args = new[] { "--page", "1k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(10, serverOptions.PageSizeBits());
            }
        }

        [Test]
        public void MinimumReadCachePageSize()
        {
            // ReadCachePageSize below 512 bytes must be rejected.
            // 256B is a valid memory-size string at parse time but is rejected by ReadCachePageSizeBits().
            {
                var args = new[] { "--readcache-page", "256" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                var ex = Assert.Throws<Exception>(() => serverOptions.ReadCachePageSizeBits());
                ClassicAssert.IsTrue(ex.Message.Contains(nameof(serverOptions.ReadCachePageSize)));
                ClassicAssert.IsTrue(ex.Message.Contains("512"));
            }

            // 384B rounds down to 256B (previous power of 2) and is rejected.
            {
                var args = new[] { "--readcache-page", "384" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                Assert.Throws<Exception>(() => serverOptions.ReadCachePageSizeBits());
            }

            // Exactly 512B is accepted.
            {
                var args = new[] { "--readcache-page", "512" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(9, serverOptions.ReadCachePageSizeBits());
            }

            // 1k is accepted.
            {
                var args = new[] { "--readcache-page", "1k" };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(10, serverOptions.ReadCachePageSizeBits());
            }
        }

        [Test]
        public void InitialIORecordSizeParsing()
        {
            // Default value from defaults.conf is null (unset)
            {
                var args = Array.Empty<string>();
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.IsNull(options.InitialIORecordSize);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.IsNull(serverOptions.InitialIORecordSize);
                ClassicAssert.AreEqual(KVSettings.UseDefaultInitialIORecordSize, serverOptions.GetInitialIORecordSizeBytes());
            }

            // Various valid memory size strings (CLI)
            foreach (var (input, expectedBytes) in new[] { ("24", 24), ("4k", 4096), ("8k", 8192) })
            {
                var args = new[] { "--initial-io-record-size", input };
                var parseSuccessful = ServerSettingsManager.TryParseCommandLineArguments(args, out var options, out var invalidOptions, out _, out _, silentMode: true);
                ClassicAssert.IsTrue(parseSuccessful, $"CLI parsing failed for '{input}'");
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual(input, options.InitialIORecordSize);
                var serverOptions = options.GetServerOptions();
                ClassicAssert.AreEqual(expectedBytes, serverOptions.GetInitialIORecordSizeBytes(), $"Expected {expectedBytes} bytes for '{input}'");
            }

            // JSON parsing of a valid memory size string
            {
                const string JSON = @"{ ""InitialIORecordSize"": ""4k"" }";
                var parseSuccessful = TryParseGarnetConfOptions(JSON, out var options, out var invalidOptions, out _);
                ClassicAssert.IsTrue(parseSuccessful);
                ClassicAssert.AreEqual(0, invalidOptions.Count);
                ClassicAssert.AreEqual("4k", options.InitialIORecordSize);
                ClassicAssert.AreEqual(4096, options.GetServerOptions().GetInitialIORecordSizeBytes());
            }
        }
    }
}