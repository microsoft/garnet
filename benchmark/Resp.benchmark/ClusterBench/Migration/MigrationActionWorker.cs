// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using StackExchange.Redis;

namespace Resp.benchmark
{
    /// <summary>
    /// Background task that issues one MIGRATE SLOTS and waits until the server finishes it.
    /// Records the total completion time, from issuing MIGRATE until both endpoints report the new owner.
    /// </summary>
    internal sealed class MigrationActionWorker
    {
        /// <summary>Primary that owned the slots when the migration started.</summary>
        internal NodeInfo Source { get; }

        /// <summary>Primary receiving the slots.</summary>
        internal NodeInfo Target { get; }

        /// <summary>Slots moved together by this migration.</summary>
        internal int[] Slots { get; }

        /// <summary>Total completion time in <see cref="Stopwatch"/> ticks; valid once <see cref="Task"/> succeeds.</summary>
        internal long CompletionTicks { get; private set; }

        /// <summary>Total completion time; valid once <see cref="Task"/> succeeds.</summary>
        internal TimeSpan CompletionTime => Stopwatch.GetElapsedTime(0, CompletionTicks);

        /// <summary>Completes when the migration succeeds; faults on an error or timeout.</summary>
        internal Task Task { get; }

        string Description => $"{Source} -> {Target} ({Slots.Length} slots)";

        /// <summary>Starts the migration on a thread-pool thread.</summary>
        /// <param name="redis">Admin connection used to reach both primaries.</param>
        /// <param name="source">Primary that currently owns <paramref name="slots"/>.</param>
        /// <param name="target">Primary receiving <paramref name="slots"/>.</param>
        /// <param name="slots">Slots to move.</param>
        /// <param name="auth">Password forwarded to the target, or null.</param>
        /// <param name="timeoutMilliseconds">Deadline for the whole migration.</param>
        internal MigrationActionWorker(ConnectionMultiplexer redis, NodeInfo source, NodeInfo target, int[] slots, string auth, int timeoutMilliseconds)
        {
            Source = source;
            Target = target;
            Slots = slots;
            Task = Task.Run(() => RunAsync(redis, auth, timeoutMilliseconds));
        }

        private async Task RunAsync(ConnectionMultiplexer redis, string auth, int timeoutMilliseconds)
        {
            Console.WriteLine($"Starting MIGRATE SLOTS: {Description}");
            var sourceServer = redis.GetServer(Source.Address, Source.Port);
            var targetServer = redis.GetServer(Target.Address, Target.Port);
            List<object> args = [Target.Address, Target.Port, "", 0, timeoutMilliseconds];
            if (!string.IsNullOrEmpty(auth))
                args.AddRange(["AUTH", auth]);
            args.Add("SLOTS");
            foreach (var slot in Slots)
                args.Add(slot);

            var start = Stopwatch.GetTimestamp();
            using var deadline = new CancellationTokenSource(timeoutMilliseconds);
            try
            {
                var reply = await sourceServer.ExecuteAsync("MIGRATE", args).WaitAsync(deadline.Token).ConfigureAwait(false);
                if ((string)reply != "OK")
                    throw new InvalidOperationException($"MIGRATE SLOTS returned {reply}.");

                // OK only acknowledges admission; wait for the server task, then verify it succeeded.
                while ((int)await sourceServer.ExecuteAsync("CLUSTER", "MTASKS").WaitAsync(deadline.Token).ConfigureAwait(false) != 0)
                    await Task.Delay(100, deadline.Token).ConfigureAwait(false);

                foreach (var server in new[] { sourceServer, targetServer })
                {
                    var topology = await server.ClusterNodesAsync(CommandFlags.NoRedirect).WaitAsync(deadline.Token).ConfigureAwait(false);
                    if (Slots.Any(slot => topology.GetBySlot(slot)?.NodeId != Target.NodeId))
                        throw new InvalidOperationException($"{server.EndPoint} did not confirm slot ownership on {Target}.");
                }
            }
            catch (OperationCanceledException) when (deadline.IsCancellationRequested)
            {
                throw new TimeoutException($"MIGRATE SLOTS did not complete within {timeoutMilliseconds} ms: {Description}. The server may still be migrating.");
            }

            CompletionTicks = Stopwatch.GetTimestamp() - start;
            Console.WriteLine($"Completed MIGRATE SLOTS: {Description} in {CompletionTime.TotalMilliseconds:F1} ms");
        }
    }
}