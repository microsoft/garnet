// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net;
using System.Runtime.InteropServices;
using System.Threading;
using Garnet.common;
using NUnit.Framework;

namespace Garnet.test
{
    /// <summary>
    /// In cluster mode, a failed write of the main log ends the Garnet process, so that a coordinator can act on the node's exit. Since the
    /// failure ends the process that runs the server, the server runs in a child process, and the test checks how the child ended. A
    /// standalone server keeps running instead (see <see cref="MainLogWriteFailureTests"/>).
    /// </summary>
    [TestFixture]
    public class MainLogWriteFailureClusterTests : TestBase
    {
        /// <summary>The argument with which <see cref="ChildProcessProgram"/> runs the child.</summary>
        internal const string ChildArgument = "main-log-write-failure-cluster";

        /// <summary>Exit code of a child whose process was not ended.</summary>
        const int ExitNotEnded = 4;

        /// <summary>The start of the message with which the server ends its process.</summary>
        const string EndMessage = "Ending the process, because it runs in cluster mode and a write of its main log failed";

        /// <summary>SEM_NOGPFAULTERRORBOX: a crash shows no Windows Error Reporting dialog.</summary>
        const uint NoGpFaultErrorBox = 0x0002;

        static readonly TimeSpan ChildTimeout = TimeSpan.FromSeconds(120);

        /// <summary>How long the child writes before it concludes that its process will not be ended.</summary>
        static readonly TimeSpan WriteTime = TimeSpan.FromSeconds(30);

        [DllImport("kernel32.dll")]
        static extern uint SetErrorMode(uint mode);

        [SetUp]
        public void Setup() => TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            TestUtils.OnTearDown();
        }

        /// <summary>
        /// A cluster node whose main-log device fails its writes ends its process at the first failed write, with a message that names the
        /// write and the device's error.
        /// </summary>
        [Test]
        public void AFailedLogWriteEndsAClusterNode()
        {
            var (exitCode, output, errors) = RunChildProcess(TestUtils.MethodTestDir, TestUtils.TestPort);
            var report = $"Exit code {exitCode}{Environment.NewLine}Output:{Environment.NewLine}{output}{Environment.NewLine}Errors:{Environment.NewLine}{errors}";

            Assert.That(exitCode, Is.Not.EqualTo(0).And.Not.EqualTo(ExitNotEnded), report);
            Assert.That(errors, Does.Contain(EndMessage).And.Contain("Writing log range").And.Contain("Simulated log write failure"), report);
        }

        /// <summary>Runs the child in <paramref name="directory"/> on <paramref name="port"/>, and returns how it ended and what it wrote.</summary>
        static (int ExitCode, string Output, string Errors) RunChildProcess(string directory, int port)
        {
            var startInfo = new ProcessStartInfo(DotNetHostPath())
            {
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            startInfo.ArgumentList.Add(typeof(MainLogWriteFailureClusterTests).Assembly.Location);
            startInfo.ArgumentList.Add(ChildArgument);
            startInfo.ArgumentList.Add(directory);
            startInfo.ArgumentList.Add(port.ToString(CultureInfo.InvariantCulture));

            // Collect-on-crash settings inherited from the test host would dump the intended termination.
            startInfo.Environment["DOTNET_DbgEnableMiniDump"] = "0";

            using var process = Process.Start(startInfo);
            var output = process.StandardOutput.ReadToEndAsync();
            var errors = process.StandardError.ReadToEndAsync();
            if (!process.WaitForExit(ChildTimeout))
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit();
                Assert.Fail($"The child process did not exit within {ChildTimeout}.{Environment.NewLine}Output:{Environment.NewLine}{output.Result}"
                    + $"{Environment.NewLine}Errors:{Environment.NewLine}{errors.Result}");
            }

            return (process.ExitCode, output.Result, errors.Result);
        }

        /// <summary>
        /// The dotnet host of the runtime that runs this process. On Windows the test host is an apphost rather than dotnet, so the host is
        /// found from the runtime's directory, which is &lt;dotnet root&gt;/shared/Microsoft.NETCore.App/&lt;version&gt;/.
        /// </summary>
        static string DotNetHostPath()
        {
            var root = Path.GetFullPath(Path.Combine(RuntimeEnvironment.GetRuntimeDirectory(), "..", "..", ".."));
            var host = Path.Combine(root, OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet");
            return File.Exists(host) ? host : "dotnet";
        }

        /// <summary>
        /// Runs a cluster node whose main-log device fails its writes, in this process, a child that the first failed write should end.
        /// Exits with <see cref="ExitNotEnded"/> only if it did not.
        /// </summary>
        /// <param name="directory">The directory for the node's log and checkpoints.</param>
        /// <param name="port">The port on which the node listens.</param>
        internal static int RunChild(string directory, int port)
        {
            // Suppresses the Windows Error Reporting dialog, without which the termination takes seconds rather than a fraction of one.
            if (OperatingSystem.IsWindows())
                _ = SetErrorMode(NoGpFaultErrorBox);

            var endpoint = new IPEndPoint(IPAddress.Loopback, port);
            var options = TestUtils.GetGarnetServerOptions(checkpointDir: directory, logDir: directory, endpoint: endpoint, enableCluster: true,
                lowMemory: true);
            var deviceFactoryCreator = new FailingLogWritesDeviceFactoryCreator(options.DeviceFactoryCreator);
            options.DeviceFactoryCreator = deviceFactoryCreator;

            // Not disposed: the process is meant to end, and Environment.Exit ends it otherwise.
            var server = new GarnetServer(options);
            server.Start();

            using (var client = new LightClientRequest(endpoint, 0))
                _ = client.SendCommand("CLUSTER ADDSLOTSRANGE 0 16383");
            deviceFactoryCreator.FailWrites = true;

            // A write that waits for a reply on a connection that the node has closed would wait forever, so the writes run on a background
            // thread, and this thread ends the process when the time is up.
            var writer = new Thread(() => WriteUntilEnded(endpoint)) { IsBackground = true, Name = "writer" };
            writer.Start();
            _ = writer.Join(WriteTime);

            Console.WriteLine("The process was not ended");
            Console.Out.Flush();
            Environment.Exit(ExitNotEnded);
            return ExitNotEnded;
        }

        /// <summary>
        /// Writes to the node at <paramref name="endpoint"/> until the process ends. The writes fill the low-memory log's pages, so a page
        /// flush, whose write fails, soon follows. A node that is not ended refuses writes once its memory is full, and closes the
        /// connection, so this reconnects.
        /// </summary>
        /// <param name="endpoint">The node's endpoint.</param>
        static void WriteUntilEnded(IPEndPoint endpoint)
        {
            for (var key = 0; ;)
            {
                try
                {
                    using var client = new LightClientRequest(endpoint, 0);
                    for (var i = 0; i < 1000; i++, key++)
                        _ = client.SendCommand($"SET key{key} value{key}");
                }
                catch (Exception)
                {
                    // A refused write closes the connection; the next iteration reconnects.
                    Thread.Sleep(10);
                }
            }
        }
    }
}