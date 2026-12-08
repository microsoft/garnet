// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#if DEBUG
using System;
using System.Linq;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// A checkpoint compacts the store log first, when compaction is configured without its own frequency. A compaction that fails leaves the
    /// log as it was, so it must not fail the checkpoint: otherwise every checkpoint fails while the cause persists, LASTSAVE stops advancing
    /// and the AOF is never truncated.
    /// </summary>
    [TestFixture]
    public class CheckpointCompactionFailureTests : TestBase
    {
        GarnetServer server;
        ILoggerFactory loggerFactory;
        CapturingLogger logger;

        [SetUp]
        public void Setup() => TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Compaction_Fail);
            server?.Dispose();
            loggerFactory?.Dispose();
            TestUtils.OnTearDown();
        }

        [Test]
        public void CheckpointCompletesWhenCompactionFails([Values] bool enableAof)
        {
            logger = new CapturingLogger();
            loggerFactory = LoggerFactory.Create(builder => builder.SetMinimumLevel(LogLevel.Information).AddProvider(new CapturingLoggerProvider(logger)));
            var options = TestUtils.GetGarnetServerOptions(checkpointDir: TestUtils.MethodTestDir, logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint, enableCluster: false, enableAOF: enableAof);
            options.CompactionType = LogCompactionType.Lookup;
            server = new GarnetServer(options, loggerFactory);
            server.Start();

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            Assert.That(db.StringSet("key", "value"), Is.True);
            Assert.That((long)db.Execute("LASTSAVE"), Is.Zero);

            var aofLog = server.Provider.StoreWrapper.appendOnlyFile?.Log;
            var aofBeginBeforeSave = aofLog?.BeginAddress;

            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Compaction_Fail);
            Assert.That(db.Execute("SAVE").ToString(), Is.EqualTo("OK"));

            Assert.That((long)db.Execute("LASTSAVE"), Is.GreaterThan(0));
            Assert.That(db.Execute("INFO", "PERSISTENCE").ToString(), Does.Contain("rdb_last_bgsave_status:ok"));
            if (enableAof)
                Assert.That(aofLog.BeginAddress.AnyGreater(aofBeginBeforeSave.Value), Is.True, "The checkpoint did not truncate the AOF");

            // The compaction failure is reported with its cause.
            var failures = logger.Entries.Where(e => e.Level == LogLevel.Error && e.Message.Contains("Exception raised during compaction", StringComparison.Ordinal));
            Assert.That(failures.Select(e => e.Exception?.Message),
                Has.Some.EqualTo($"Exception injection triggered {ExceptionInjectionType.Compaction_Fail}"));
        }
    }
}
#endif