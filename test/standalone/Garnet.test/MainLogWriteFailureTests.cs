// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Net.Sockets;
using System.Text;
using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    /// <summary>
    /// A failed write of a page of the main log keeps the log from flushing or evicting past it. Once the store's memory is full, a command
    /// that needs memory must fail with an error reply, rather than leave its client waiting forever.
    /// </summary>
    [TestFixture]
    public class MainLogWriteFailureTests : TestBase
    {
        /// <summary>Many times the writes that fill the low-memory store, so that a store that never refuses one fails the test.</summary>
        const int MaxWrites = 100_000;

        GarnetServer server;
        FailingLogWritesDeviceFactoryCreator deviceFactoryCreator;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            var options = TestUtils.GetGarnetServerOptions(checkpointDir: TestUtils.MethodTestDir, logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint, enableCluster: false, lowMemory: true);
            deviceFactoryCreator = new FailingLogWritesDeviceFactoryCreator(options.DeviceFactoryCreator);
            options.DeviceFactoryCreator = deviceFactoryCreator;
            server = new GarnetServer(options);
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        /// <summary>
        /// Once the main log's writes fail, writes succeed until the store's memory is full, and then the next one gets an error that names
        /// the failed write. Strings fill the log's pages; objects also fill the heap, which the store's size tracker counts.
        /// </summary>
        [Test]
        public void WritesAreRefusedOnceAFailedLogWriteFillsMemory([Values] bool objects)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            deviceFactoryCreator.FailWrites = true;

            RedisServerException refusal = null;
            var writes = 0;
            for (; writes < MaxWrites && refusal is null; writes++)
            {
                try
                {
                    if (objects)
                        _ = db.HashSet($"key{writes}", "field", $"value{writes}");
                    else
                        _ = db.StringSet($"key{writes}", $"value{writes}");
                }
                catch (RedisServerException ex)
                {
                    refusal = ex;
                }
            }

            Assert.That(refusal, Is.Not.Null, $"{MaxWrites} writes succeeded although no page of the log could be written");
            Assert.That(writes, Is.GreaterThan(1), "the store refused a write before its memory was full");
            Assert.That(refusal.Message, Does.Contain("Writing log range").And.Contain("Simulated log write failure").And.Contain("restart the store to recover"));
        }

        /// <summary>
        /// The refusal includes the device's error text, which can span lines. The error reply must still be a single RESP line; otherwise
        /// the client would read the rest of the message as further replies.
        /// </summary>
        [Test]
        public void ARefusalIsOneErrorLineWhenTheDeviceErrorSpansLines()
        {
            deviceFactoryCreator.FailureMessage = "Simulated log write failure\r\non a second line\nand a third";
            deviceFactoryCreator.FailWrites = true;

            using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveTimeout = 30_000 };
            socket.Connect(TestUtils.EndPoint);
            var buffer = new byte[4096];

            string refusal = null;
            for (var writes = 0; writes < MaxWrites && refusal is null; writes++)
            {
                var key = $"key{writes}";
                var value = $"value{writes}";
                _ = socket.Send(Encoding.ASCII.GetBytes($"*3\r\n$3\r\nSET\r\n${key.Length}\r\n{key}\r\n${value.Length}\r\n{value}\r\n"));
                var reply = ReadReply(socket, buffer);
                if (reply != "+OK\r\n")
                    refusal = reply;
            }

            Assert.That(refusal, Is.Not.Null, $"{MaxWrites} writes succeeded although no page of the log could be written");
            Assert.That(refusal, Does.StartWith("-ERR Writing log range").And.Contain("Simulated log write failure on a second line and a third"));
            Assert.That(refusal.IndexOfAny(['\r', '\n']), Is.EqualTo(refusal.Length - 2), $"the error reply must be one line: {refusal}");
        }

        /// <summary>
        /// Reads one reply to a SET: an OK line, or a refusal, which the server follows by closing the connection, so it is read to the end.
        /// </summary>
        /// <param name="socket">The connection.</param>
        /// <param name="buffer">A buffer to receive into.</param>
        static string ReadReply(Socket socket, byte[] buffer)
        {
            var reply = new StringBuilder();
            while (true)
            {
                var count = socket.Receive(buffer);
                if (count == 0)
                    return reply.ToString();
                _ = reply.Append(Encoding.ASCII.GetString(buffer, 0, count));
                if (reply[0] == '+' && reply.Length >= 2 && reply[reply.Length - 2] == '\r' && reply[reply.Length - 1] == '\n')
                    return reply.ToString();
            }
        }
    }
}