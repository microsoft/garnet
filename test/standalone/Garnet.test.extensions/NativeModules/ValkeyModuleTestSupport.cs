// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using NUnit.Framework;

namespace Garnet.test.NativeModules
{
    /// <summary>
    /// Where the real Valkey modules the compatibility tests run are found: the environment variable for a module
    /// points at its built shared object, and a test whose module is not there is ignored.
    /// NativeModules/build-valkey-modules.sh builds the modules at the commits the tests were written against.
    /// </summary>
    internal static class ValkeyModules
    {
        public static string Bloom => Path("GARNET_TEST_VALKEY_BLOOM");

        public static string Json => Path("GARNET_TEST_VALKEY_JSON");

        public static string Search => Path("GARNET_TEST_VALKEY_SEARCH");

        static string Path(string variable)
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                Assert.Ignore("Native modules are supported on Linux only");

            var path = Environment.GetEnvironmentVariable(variable);
            if (string.IsNullOrWhiteSpace(path))
                Assert.Ignore($"Set {variable} to the module's shared object to run this test (see NativeModules/build-valkey-modules.sh)");
            if (!File.Exists(path))
                Assert.Fail($"{variable} points at '{path}', which does not exist");
            return path;
        }
    }

    /// <summary>
    /// A GarnetServer (the build next to the test assembly) running as a process of its own, as it does in a
    /// deployment. A module's image has one set of globals for the life of a process, and real modules (like most)
    /// expect to be loaded into a fresh one: a restart is a new process, and so is every node of a cluster.
    /// </summary>
    internal sealed class GarnetServerProcess : IDisposable
    {
        readonly StringBuilder output = new();
        Process process;

        public int Port { get; }

        GarnetServerProcess(int port) => Port = port;

        /// <summary>
        /// Start a server on <paramref name="port"/> with its files under <paramref name="directory"/>, and wait
        /// until it listens. The test fails, with what the server said, if it does not.
        /// </summary>
        public static GarnetServerProcess Start(int port, string directory, IEnumerable<string> arguments)
        {
            var baseDirectory = Path.GetDirectoryName(typeof(GarnetServerProcess).Assembly.Location);
            var serverAssembly = Path.Combine(baseDirectory, "GarnetServer.dll");
            if (!File.Exists(serverAssembly))
                Assert.Fail($"{serverAssembly} not found");

            var psi = new ProcessStartInfo("dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                WorkingDirectory = baseDirectory,
            };
            foreach (var argument in new[]
            {
                serverAssembly, "--port", port.ToString(CultureInfo.InvariantCulture), "--bind", "127.0.0.1",
                "--storage-tier", "--logdir", Path.Combine(directory, "log"), "--checkpointdir", Path.Combine(directory, "checkpoint"),
                "--aof", "--enable-native-modules", "--logger-level", "Warning",
            })
                psi.ArgumentList.Add(argument);
            foreach (var argument in arguments)
                psi.ArgumentList.Add(argument);

            var server = new GarnetServerProcess(port);
            var process = new Process { StartInfo = psi };
            process.OutputDataReceived += (_, e) => server.Append(e.Data);
            process.ErrorDataReceived += (_, e) => server.Append(e.Data);
            if (!process.Start())
                Assert.Fail("GarnetServer could not be started");
            server.process = process;
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();

            // Ready when it answers
            var deadline = Environment.TickCount64 + 90_000;
            while (true)
            {
                if (process.HasExited)
                {
                    var exitCode = process.ExitCode;
                    server.Kill();
                    Assert.Fail($"GarnetServer on port {port} exited with code {exitCode}:\n{server.Output}");
                }

                try
                {
                    using var probe = new TcpClient();
                    probe.Connect(IPAddress.Loopback, port);
                    return server;
                }
                catch (SocketException)
                {
                    if (Environment.TickCount64 > deadline)
                    {
                        server.Kill();
                        Assert.Fail($"GarnetServer on port {port} did not start listening:\n{server.Output}");
                    }
                    Thread.Sleep(20);
                }
            }
        }

        void Append(string line)
        {
            if (line == null)
                return;
            lock (output)
                _ = output.AppendLine(line);
        }

        /// <summary>What the server wrote to its console: the only trace of a failure inside it.</summary>
        public string Output
        {
            get
            {
                lock (output)
                    return output.ToString();
            }
        }

        /// <summary>End the process at once, as a crash would.</summary>
        public void Kill()
        {
            var ended = Interlocked.Exchange(ref process, null);
            if (ended == null)
                return;
            try
            {
                if (!ended.HasExited)
                {
                    ended.Kill();
                    _ = ended.WaitForExit(30_000);
                }
            }
            catch (InvalidOperationException)
            {
                // already gone
            }
            finally
            {
                ended.Dispose();
            }
        }

        public void Dispose() => Kill();
    }

    /// <summary>An error reply.</summary>
    internal sealed class RespErrorException(string message) : Exception(message);

    /// <summary>
    /// One connection to one node, speaking RESP2, and nothing more: a cluster client would follow redirections,
    /// choose replicas and reconnect on its own, and these tests are about what each node answers.
    /// </summary>
    internal sealed class RespConnection : IDisposable
    {
        readonly TcpClient client;
        readonly NetworkStream network;
        readonly Stream stream;

        public int Port { get; }

        public RespConnection(int port)
        {
            Port = port;
            client = new TcpClient { NoDelay = true };
            client.Connect(IPAddress.Loopback, port);
            client.ReceiveTimeout = 120_000;
            client.SendTimeout = 120_000;
            network = client.GetStream();

            // Buffered for reading only: a request is written in one piece
            stream = new BufferedStream(network, 1 << 16);
        }

        /// <summary>
        /// Run a command. The reply is a string (simple or bulk), a long, null, or an object[] of those; an error
        /// reply is thrown as a <see cref="RespErrorException"/> (inside an array it is an element).
        /// </summary>
        public object Execute(params object[] arguments)
        {
            var reply = Send(arguments);
            if (reply is RespErrorException error)
                throw error;
            return reply;
        }

        /// <summary>Run a command whose reply may be an error: the reply, or the error's text in <paramref name="error"/>.</summary>
        public object TryExecute(out string error, params object[] arguments)
        {
            var reply = Send(arguments);
            error = (reply as RespErrorException)?.Message;
            return error == null ? reply : null;
        }

        object Send(object[] arguments)
        {
            var request = new MemoryStream();
            Write(request, $"*{arguments.Length}\r\n");
            foreach (var argument in arguments)
            {
                var bytes = argument as byte[] ?? Encoding.UTF8.GetBytes(Convert.ToString(argument, CultureInfo.InvariantCulture));
                Write(request, $"${bytes.Length}\r\n");
                request.Write(bytes);
                Write(request, "\r\n");
            }

            network.Write(request.GetBuffer(), 0, (int)request.Length);
            return Read();
        }

        static void Write(Stream target, string text) => target.Write(Encoding.ASCII.GetBytes(text));

        object Read()
        {
            var line = ReadLine();
            var rest = line[1..];
            switch (line[0])
            {
                case '+':
                    return rest;
                case '-':
                    return new RespErrorException(rest);
                case ':':
                    return long.Parse(rest, CultureInfo.InvariantCulture);
                case '$':
                    {
                        var length = int.Parse(rest, CultureInfo.InvariantCulture);
                        if (length < 0)
                            return null;
                        var bytes = new byte[length + 2];
                        stream.ReadExactly(bytes);
                        return Encoding.UTF8.GetString(bytes, 0, length);
                    }
                case '*':
                    {
                        var count = int.Parse(rest, CultureInfo.InvariantCulture);
                        if (count < 0)
                            return null;
                        var items = new object[count];
                        for (var i = 0; i < count; i++)
                            items[i] = Read();
                        return items;
                    }
                default:
                    throw new InvalidDataException($"Unexpected reply '{line}'");
            }
        }

        string ReadLine()
        {
            var line = new StringBuilder();
            while (true)
            {
                var b = stream.ReadByte();
                if (b < 0)
                    throw new EndOfStreamException($"The server on port {Port} closed the connection");
                if (b == '\r')
                {
                    _ = stream.ReadByte();
                    return line.ToString();
                }
                _ = line.Append((char)b);
            }
        }

        public void Dispose()
        {
            stream.Dispose();
            client.Dispose();
        }
    }
}