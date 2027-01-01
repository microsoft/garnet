// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;

namespace Garnet.test
{
    [TestFixture]
    public class CommandMetadataTests : TestBase
    {
        [SetUp]
        public void Setup() => TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        sealed class InMemoryStream : IStreamProvider
        {
            public byte[] Data { get; private set; }

            public Stream Read(string path) => new MemoryStream(Data);
            public void Write(string path, byte[] data) => Data = data;
        }

        static IReadOnlyDictionary<string, T> RoundTrip<T>(IReadOnlyDictionary<string, T> commands)
            where T : class, IRespCommandData<T>
        {
            var provider = RespCommandsDataProviderFactory.GetRespCommandsDataProvider<T>();
            var stream = new InMemoryStream();
            Assert.That(provider.TryExportRespCommandsData("commands", stream, commands), Is.True);
            Assert.That(Encoding.ASCII.GetString(stream.Data), Does.Contain("\"Command\": \"SET\""));
            Assert.That(provider.TryImportRespCommandsData("commands", stream, out var copy), Is.True);
            Assert.That(copy.Keys, Is.EquivalentTo(commands.Keys));
            Assert.That(copy["cluster"].SubCommands.Single(c => c.Name == "CLUSTER|NODES").Parent,
                Is.SameAs(copy["CLUSTER"]));
            return copy;
        }

        sealed class CustomCommand : IRespCommandData<CustomCommand>
        {
            public RespCommand Command { get; init; }
            public string Name { get; init; }
            public CustomCommand[] SubCommands { get; init; }
            public CustomCommand Parent { get; set; }
        }

        [Test]
        public void CustomMetadataUsesJsonReflectionWhenAvailable()
        {
            if (!JsonSerializer.IsReflectionEnabledByDefault)
                Assert.Ignore("Custom command models require JSON reflection.");

            var provider = RespCommandsDataProviderFactory.GetRespCommandsDataProvider<CustomCommand>();
            var stream = new InMemoryStream();
            var commands = new Dictionary<string, CustomCommand>
            {
                ["custom"] = new() { Name = "custom", Command = RespCommand.GET }
            };

            Assert.That(provider.TryExportRespCommandsData("commands", stream, commands), Is.True);
            Assert.That(Encoding.ASCII.GetString(stream.Data), Does.Contain("\"Command\": \"GET\""));
            Assert.That(provider.TryImportRespCommandsData("commands", stream, out var copy), Is.True);
            Assert.That(copy["custom"].Command, Is.EqualTo(RespCommand.GET));
        }

        [Test]
        public void CommandInfoPreservesFlagsAndKeySpecifications()
        {
            Assert.That(RespCommandsInfo.TryGetRespCommandsInfo(out var info), Is.True);
            var copy = RoundTrip(info);
            Assert.That(copy["SET"].Flags, Is.EqualTo(RespCommandFlags.DenyOom | RespCommandFlags.Write));
            var spec = copy["SET"].KeySpecifications.Single();
            Assert.That(((BeginSearchIndex)spec.BeginSearch).Index, Is.EqualTo(1));
            Assert.That(((FindKeysRange)spec.FindKeys).KeyStep, Is.EqualTo(1));
            Assert.That(spec.RespFormatFlags, Does.Contain("access"));
        }

        [Test]
        public void CommandDocsPreserveNestedArguments()
        {
            Assert.That(RespCommandDocs.TryGetRespCommandsDocs(out var docs), Is.True);
            var copy = RoundTrip(docs);
            var args = copy["SET"].Arguments;
            Assert.That(args[0], Is.InstanceOf<RespCommandKeyArgument>());
            var conditions = (RespCommandContainerArgument)args.Single(arg => arg.Name == "CONDITION");
            Assert.That(conditions.Arguments.Any(arg => arg.Token == "NX"), Is.True);
        }
    }
}