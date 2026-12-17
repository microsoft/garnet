// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Resp.benchmark
{
    public partial class ClusterBench
    {
        private void RunOffline() => RunPreparedOffline();

        private void RunWorkerPoolOffline() => RunPreparedOffline();

        private void RunPreparedOffline()
        {
            var allProviders = opts.UseFixedWorkerPool ? workers.SelectMany(w => w.Providers).ToArray() : providers;
            var shardProviders = allProviders.GroupBy(p => p.Shard).Select(g => g.ToArray()).ToArray();
            Console.WriteLine($"Preparing offline buffers (building {shards.Length} shared shard workload(s) for {allProviders.Length} providers)...");
            _ = Parallel.ForEach(shardProviders, new ParallelOptions { MaxDegreeOfParallelism = LoadDataThreads }, group =>
            {
                var shared = group[0].BuildWorkload();
                foreach (var provider in group)
                    provider.SetWorkload(shared);
                Console.WriteLine($"  {group[0].Shard}: {shared.BatchCount} batches, {shared.DistinctKeys} distinct prepared keys / {opts.DbSize} loaded keys.");
            });
            var runTime = TimeSpan.FromSeconds(opts.RunTime == -1 ? int.MaxValue : opts.RunTime);
            using var stop = new CancellationTokenSource();
            using var failure = new CancellationTokenSource();
            using var start = new ManualResetEventSlim();
            var errors = new ConcurrentQueue<Exception>();
            var count = opts.UseFixedWorkerPool ? workers.Length : providers.Length;
            var threads = new Thread[count];
            var started = 0;
            try
            {
                _ = Parallel.ForEach(allProviders, new ParallelOptions { MaxDegreeOfParallelism = LoadDataThreads },
                    provider => provider.InitializeConnections(failure.Token));
                Console.WriteLine($"Starting offline benchmark ({opts.RunTime}s, {count} workers, batch={opts.BatchSize.First()})...");
                Console.WriteLine("Offline ops count keys; MGET/MSET have one command reply per batch. TX counts prepared RESP payload bytes.");
                Console.WriteLine(opts.Client == ClientType.LightClient
                    ? "RX counts consumed RESP bytes; transport headers are excluded."
                    : "RX is estimated; client-managed/background wire traffic is not measured.");
                PrintOfflineHeader();
                var sw = new Stopwatch();
                try
                {
                    for (var i = 0; i < threads.Length; i++)
                    {
                        var index = i;
                        threads[i] = new Thread(() =>
                        {
                            try
                            {
                                start.Wait(failure.Token);
                                if (opts.UseFixedWorkerPool)
                                    workers[index].RunOffline(stop.Token);
                                else
                                    providers[index].RunOffline(start, runTime);
                            }
                            catch (OperationCanceledException) when (failure.IsCancellationRequested)
                            {
                            }
                            catch (Exception exception)
                            {
                                errors.Enqueue(new InvalidOperationException($"Offline worker {index} failed.", exception));
                                failure.Cancel();
                                stop.Cancel();
                            }
                        })
                        {
                            Name = $"Offline-{index}"
                        };
                        threads[i].Start();
                        started++;
                    }
                    sw.Start();
                    start.Set();
                    MonitorOffline(sw, runTime, allProviders, failure.Token);
                }
                finally
                {
                    stop.Cancel();
                    foreach (var provider in allProviders)
                        provider.Stop();
                    start.Set();
                    for (var i = 0; i < started; i++)
                        threads[i].Join();
                    sw.Stop();
                }
                if (!errors.IsEmpty)
                    throw new AggregateException("Offline benchmark failed; no final success report is produced.", errors);
                if (opts.UseFixedWorkerPool)
                    PrintWorkerPoolFinalReport(sw.Elapsed);
                else
                    PrintFinalReport(sw.Elapsed);
            }
            catch
            {
                foreach (var provider in allProviders)
                    provider.Dispose();
                throw;
            }
        }

        private void MonitorOffline(Stopwatch sw, TimeSpan runTime, IEnumerable<ClientRequestProvider> allProviders, CancellationToken token)
        {
            long lastTotalOps = 0;
            long lastTotalBytes = 0;
            var reportInterval = TimeSpan.FromSeconds(1);
            var batchSize = opts.BatchSize.First();
            var keysPerOp = (opts.Op is OpType.MGET or OpType.MSET) ? batchSize : 1;
            var logicalBytesPerOp = Math.Max(opts.KeyLength, 8) + (opts.ValueLength == 0 ? 8 : opts.ValueLength);
            var lastReport = TimeSpan.Zero;

            while (sw.Elapsed < runTime && !token.IsCancellationRequested)
            {
                var wait = runTime - sw.Elapsed;
                if (wait > TimeSpan.Zero && token.WaitHandle.WaitOne(wait < reportInterval ? wait : reportInterval))
                    break;
                var elapsed = sw.Elapsed;
                var interval = (elapsed - lastReport).TotalSeconds;

                long currentTotalOps = 0;
                long currentTotalBytes = 0;
                foreach (var provider in allProviders)
                {
                    currentTotalOps += provider.OpsCompleted * keysPerOp;
                    currentTotalBytes += provider.BytesSent;
                }

                var iterOps = currentTotalOps - lastTotalOps;
                var iterBytes = currentTotalBytes - lastTotalBytes;
                var tptKops = iterOps / interval / 1000.0;
                var dataGBps = (iterOps * logicalBytesPerOp) / interval / (1024.0 * 1024 * 1024);
                var wireGbps = iterBytes * 8.0 / interval / 1_000_000_000.0;

                ReportOfflineIteration(currentTotalOps, iterOps, tptKops, dataGBps, wireGbps);
                lastTotalOps = currentTotalOps;
                lastTotalBytes = currentTotalBytes;
                lastReport = elapsed;
            }
        }

        private void PrintOfflineHeader()
        {
            var totalOpsHdr = "total_ops";
            var iterOpsHdr = "iter_ops";
            var tptHdr = "Kops/sec";
            var dataHdr = "data (GiB/s)";
            var wireHdr = "RESP TX Gbps";
            var header =
                $"{totalOpsHdr,15} | {iterOpsHdr,15} | {tptHdr,15} | {dataHdr,12} | {wireHdr,12}";
            var separator =
                $"{new string('-', 15)}-+-{new string('-', 15)}-+-{new string('-', 15)}-+-{new string('-', 12)}-+-{new string('-', 12)}";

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

        private void ReportOfflineIteration(long totalOps, long iterOps, double tptKops, double dataGBps, double wireGbps)
        {
            var msg =
                $"{totalOps,15:N0} | {iterOps,15:N0} | {tptKops,15:N2} | {dataGBps,12:N3} | {wireGbps,12:N3}";

            if (opts.DisableConsoleLogger && opts.FileLogger == null)
                Console.WriteLine(msg);
            else
                logger?.LogInformation("{msg}", msg);
        }
    }
}