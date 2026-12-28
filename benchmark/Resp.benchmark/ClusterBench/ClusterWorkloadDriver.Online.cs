// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using HdrHistogram;
using Microsoft.Extensions.Logging;

namespace Resp.benchmark
{
    public partial class ClusterBench
    {
        private void RunOnline()
        {
            var allProviders = opts.UseFixedWorkerPool ? workers.SelectMany(w => w.Providers).ToArray() : providers;
            if (opts.DynamicShards)
            {
                foreach (var provider in allProviders)
                    provider.InitializeConnections();
            }
            var runTime = TimeSpan.FromSeconds(opts.RunTime == -1 ? int.MaxValue : opts.RunTime);
            using var startSignal = new ManualResetEventSlim(false);
            using var migrationStop = new CancellationTokenSource();
            using var migrationConnection = migrationDriver == null ? null : new ClusterManager(opts).Connect();

            if (opts.UseFixedWorkerPool)
                Console.WriteLine($"Starting worker pool online benchmark ({opts.RunTime}s, {workers.Length} workers × {shards.Length} shards = {workers.Length * shards.Length} providers, itp={opts.IntraThreadParallelism})...");
            else
                Console.WriteLine($"Starting online benchmark ({opts.RunTime}s, {shards.Length} shards x {opts.NumThreads.First()} workers/shard = {providers.Length} workers, itp={opts.IntraThreadParallelism})...");
            PrintOnlineHeader();

            var threads = new Thread[opts.UseFixedWorkerPool ? workers.Length : providers.Length];
            for (var i = 0; i < threads.Length; i++)
            {
                var index = i;
                threads[i] = opts.UseFixedWorkerPool
                    ? new Thread(() => workers[index].RunOnline(startSignal, runTime))
                    : new Thread(() => providers[index].RunOnline(startSignal, runTime));
                threads[i].Start();
            }

            var sw = Stopwatch.StartNew();
            startSignal.Set();
            var migrations = migrationDriver?.RunAsync(migrationConnection, sw, runTime, migrationStop.Token);

            try
            {
                MonitorOnline(sw, runTime, allProviders, migrations);
            }
            finally
            {
                migrationStop.Cancel();
                foreach (var provider in allProviders)
                    provider.Stop();
                foreach (var thread in threads)
                    thread.Join();

                // Keep the migration drain out of measured throughput.
                sw.Stop();
                try
                {
                    migrations?.GetAwaiter().GetResult();
                }
                catch
                {
                    migrationDriver.PrintSummary();
                    throw;
                }
            }

            if (opts.UseFixedWorkerPool)
                PrintWorkerPoolFinalReport(sw.Elapsed);
            else
                PrintFinalReport(sw.Elapsed);
        }

        private void MonitorOnline(Stopwatch sw, TimeSpan runTime, IEnumerable<ClientRequestProvider> allProviders, Task migrations)
        {
            long lastTotalOps = 0;
            var reportInterval = TimeSpan.FromSeconds(1);
            var summary = new LongHistogram(HISTOGRAM_LOWER_BOUND, HISTOGRAM_UPPER_BOUND, 2);

            while (sw.Elapsed < runTime && migrations?.IsFaulted != true)
            {
                Thread.Sleep(reportInterval);

                summary.Reset();
                long currentTotalOps = 0;
                foreach (var provider in allProviders)
                {
                    summary.Add(provider.Histogram);
                    currentTotalOps += provider.OpsCompleted;
                }

                var iterOps = currentTotalOps - lastTotalOps;
                var tptKops = iterOps / reportInterval.TotalSeconds / 1000.0;

                ReportOnlineIteration(summary, currentTotalOps, iterOps, tptKops);
                lastTotalOps = currentTotalOps;
            }
        }

        private void PrintOnlineHeader()
        {
            string[] hdrs = ["min (us)", "5th (us)", "med (us)", "avg (us)", "95th (us)", "99th (us)", "99.9th (us)", "total_ops", "iter_ops", "Kops/sec"];
            var header = string.Join(" | ", hdrs.Select(h => $"{h,12}"));
            var separator = string.Join("-+-", Enumerable.Repeat(new string('-', 12), hdrs.Length));

            if (opts.DisableConsoleLogger && opts.FileLogger == null)
            {
                Console.WriteLine(header);
                Console.WriteLine(separator);
            }
            else
            {
                logger?.LogInformation("{msg}", header);
                logger?.LogInformation("{msg}", separator);
            }
        }

        private void ReportOnlineIteration(LongHistogram summary, long totalOps, long iterOps, double tptKops)
        {
            string msg;
            if (summary.TotalCount > 0)
            {
                msg =
                    $"{Math.Round(summary.GetValueAtPercentile(0) / OutputScalingFactor.TimeStampToMicroseconds, 2),12} | " +
                    $"{Math.Round(summary.GetValueAtPercentile(5) / OutputScalingFactor.TimeStampToMicroseconds, 2),12} | " +
                    $"{Math.Round(summary.GetValueAtPercentile(50) / OutputScalingFactor.TimeStampToMicroseconds, 2),12} | " +
                    $"{Math.Round(summary.GetMean() / OutputScalingFactor.TimeStampToMicroseconds, 2),12} | " +
                    $"{Math.Round(summary.GetValueAtPercentile(95) / OutputScalingFactor.TimeStampToMicroseconds, 2),12} | " +
                    $"{Math.Round(summary.GetValueAtPercentile(99) / OutputScalingFactor.TimeStampToMicroseconds, 2),12} | " +
                    $"{Math.Round(summary.GetValueAtPercentile(99.9) / OutputScalingFactor.TimeStampToMicroseconds, 2),12} | " +
                    $"{totalOps,12:N0} | " +
                    $"{iterOps,12:N0} | " +
                    $"{Math.Round(tptKops, 2),12}";
            }
            else
            {
                msg =
                    $"{0,12} | {0,12} | {0,12} | {0,12} | {0,12} | {0,12} | {0,12} | " +
                    $"{totalOps,12:N0} | {iterOps,12:N0} | {Math.Round(tptKops, 2),12}";
            }

            if (opts.DisableConsoleLogger && opts.FileLogger == null)
                Console.WriteLine(msg);
            else
                logger?.LogInformation("{msg}", msg);
        }
    }
}