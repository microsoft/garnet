// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Globalization;

namespace Garnet.test
{
    /// <summary>
    /// Entry point of this assembly, which the test host loads without calling it. Tests start the assembly as a child process to run a
    /// scenario that ends the process (see <see cref="MainLogWriteFailureClusterTests"/>).
    /// </summary>
    internal static class ChildProcessProgram
    {
        private static int Main(string[] args)
            => args.Length == 3 && args[0] == MainLogWriteFailureClusterTests.ChildArgument
                ? MainLogWriteFailureClusterTests.RunChild(args[1], int.Parse(args[2], CultureInfo.InvariantCulture))
                : 0;
    }
}