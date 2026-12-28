// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Net;
using Garnet.client;
using Garnet.common;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Resp.benchmark
{
    /// <summary>
    /// Benchmarking client. Example command-line args:
    ///   "--op GET -t 1,32"
    ///   "--op GET -t 1,2,4,8,16,32,64"
    ///   "--op INCR -t 1,2,4,8,16,32 --valuelength 0"
    ///   "--op ZADDREM --dbsize 2048 -b 1024 -t 1,2"
    ///   "--op PFADD -t 32 --batchsize 1024 --dbsize 64"
    ///   "--op BITCOUNT -t 1 --dbsize 256 --valuelength 1048576"
    ///   "--op BITOP_AND -t 1 --dbsize 256 --valuelength 1048576"
    ///   "--op SETBIT -t 1 --dbsize 256 --valuelength 1048576"
    ///   "--op BITFIELD_SET -t 1 --dbsize 256 --valuelength 1048576"
    ///   "--op GEOADDREM --dbsize 2048 -b 256 -t 1,2"
    /// </summary>

    class Program
    {
        public static IConnectionMultiplexer redis;
        public static ILoggerFactory loggerFactory;
        public static PeriodicCheckpointer pc = null;

        static ILoggerFactory CreateLoggerFactory(Options opts)
        {
            return LoggerFactory.Create(builder =>
            {
                if (!opts.DisableConsoleLogger)
                {
                    builder.AddProvider(new BenchmarkLoggerProvider(Console.Out));
                }

                // Optional: Flush log output to file.
                if (opts.FileLogger != null)
                    builder.AddFile(opts.FileLogger);
                builder.SetMinimumLevel(opts.LogLevel);
            });
        }

        static void PrintBenchMarkSummary(Options opts)
        {
            Console.WriteLine("<<<<<<< Benchmark Configuration >>>>>>>>");
            Console.WriteLine($"benchmarkType: {(opts.Online ? "Online" : "Throughput")}");
            Console.WriteLine($"skipLoad: {(opts.SkipLoad ? "Enabled" : "Disabled")}");
            Console.WriteLine($"DBsize: {opts.DbSize}");
            Console.WriteLine($"TotalOps: {opts.TotalOps}");
            Console.WriteLine($"Op Benchmark: {opts.Op}");
            Console.WriteLine($"KeyLength: {opts.KeyLength}");
            Console.WriteLine($"ValueLength: {opts.ValueLength}");
            Console.WriteLine($"BatchSize: {string.Join(",", opts.BatchSize.ToList())}");
            Console.WriteLine($"RunTime: {opts.RunTime}");
            Console.WriteLine($"NumThreads: {string.Join(",", opts.NumThreads.ToList())}");
            Console.WriteLine($"Auth: {opts.Auth}");
            Console.WriteLine($"Load Using SET: {(opts.LSet ? "Enabled" : "Disabled")}");
            Console.WriteLine($"ClientType used for benchmarking: {opts.Client}");
            if (opts.Online)
            {
                Console.WriteLine($"UseFixedWorkerPool: {opts.UseFixedWorkerPool}");
                Console.WriteLine($"OpWorkload {String.Join(',', opts.OpWorkload)}");
                Console.WriteLine($"OpPercent {String.Join(',', opts.OpPercent)}");
                if (opts.Ttl > 0)
                {
                    Console.WriteLine($"Ttl: {opts.Ttl}");
                }

                if (opts.SortedSetCardinality > 0)
                {
                    Console.WriteLine($"Sorted set cardinality: {opts.SortedSetCardinality}");
                }
                Console.WriteLine($"Intra thread parallelism: {opts.IntraThreadParallelism}");
                Console.WriteLine($"SyncMode: {opts.SyncMode}");
            }
            if (opts.Op == OpType.SETEX && opts.Ttl > 0)
            {
                Console.WriteLine($"Ttl: {opts.Ttl}");
            }
            Console.WriteLine($"TLS: {(opts.EnableTLS ? "Enabled" : "Disabled")}");
            Console.WriteLine($"ClientHistogram: {opts.ClientHistogram}");
            ThreadPool.SetMinThreads(workerThreads: 1000, completionPortThreads: 1000);
            ThreadPool.GetMinThreads(out var minWorkerThreads, out var minCompletionPortThreads);
            Console.WriteLine($"minWorkerThreads: {minWorkerThreads}");
            Console.WriteLine($"minCompletionPortThreads: {minCompletionPortThreads}");
            Console.WriteLine("----------------------------------");

            if (opts.Client == ClientType.InProc || opts.AofBench)
            {
                Console.WriteLine("------EMBEDDED-SERVER-CONFIG------");
                Console.WriteLine($"aof:{opts.EnableAOF || opts.AofBench}");
                Console.WriteLine($"aof-null-device:{opts.UseAofNullDevice}");
                Console.WriteLine($"aof-commit-freq:{opts.CommitFrequencyMs}");
                Console.WriteLine($"aof-memory-size:{opts.AofMemorySize}");
                Console.WriteLine($"aof-page-size:{opts.AofPageSize}");
                Console.WriteLine($"cluster:{opts.EnableCluster}");
                Console.WriteLine($"index:{opts.IndexMemorySize}");
                Console.WriteLine($"aof-sublog-count:{opts.AofPhysicalSublogCount}");
                Console.WriteLine("----------------------------------");
            }
        }

        static bool DisabledFeatures(Options opts)
        {
            if (opts.MigrationFrequencySeconds is < 0 or > (int)((uint.MaxValue - 1) / 1000))
            {
                Console.Error.WriteLine("--migration-frequency-seconds must be a nonnegative timer interval (0 disables migrations).");
                return true;
            }
            if (opts.MigrationFrequencySeconds > 0)
            {
                if (!opts.ClusterBench || !opts.Online)
                {
                    Console.Error.WriteLine("--migration-frequency-seconds requires Online ClusterBench (--cluster-bench --online).");
                    return true;
                }
                if (opts.MigrateSlotCount < 1 || opts.MigrationTimeoutMs < 1)
                {
                    Console.Error.WriteLine("Scheduled migrations require a positive --migrate-slot-count and --migration-timeout-ms.");
                    return true;
                }
                opts.DynamicShards = true;
                if (opts.RunTime >= 0 && 2L * opts.MigrationFrequencySeconds >= opts.RunTime)
                    Console.Error.WriteLine("Warning: Set --migration-frequency-seconds to well below --runtime to allow repeated migrations during measurement.");
            }

            if (opts.DynamicShards && (!opts.ClusterBench || !opts.Online ||
                opts.Client is not (ClientType.GarnetClient or ClientType.SERedis) || opts.Zipf || opts.OnlineRequestTimeoutMs <= 0))
            {
                Console.Error.WriteLine("--dynamic-shards requires Online ClusterBench with GarnetClient or SERedis, uniform sampling (no --zipf), and a positive --online-request-timeout-ms.");
                return true;
            }

            if (opts.FastLoad || (opts.ClusterBench && !opts.Online && !opts.SkipLoad))
            {
                try
                {
                    RespPerfBench.ValidateFastLoad(opts);
                }
                catch (ArgumentException ex)
                {
                    Console.Error.WriteLine(ex.Message);
                    return true;
                }
            }

            HashSet<OpType> seRedisSupportOpSet = new();
            seRedisSupportOpSet.Add(OpType.GET);
            seRedisSupportOpSet.Add(OpType.SET);
            seRedisSupportOpSet.Add(OpType.SETEX);
            seRedisSupportOpSet.Add(OpType.PING);

            if (opts.Online)
            {
                // Online mode issues one command per operation; in-flight parallelism is controlled by --itp.
                // Force batch size to a single entry of 1 (batching/pipelining via --batchsize is an offline concept).
                var batches = opts.BatchSize.ToList();
                if (batches.Count != 1 || batches[0] != 1)
                {
                    Console.WriteLine("Batch size parameter should be one entry of size 1, for the online benchmark, setting to [ 1 ]. Use --itp to control batch size instead.");
                    opts.BatchSize = [1];
                }

                if (opts.Op != OpType.GET)
                {
                    Console.WriteLine($"OpType not supported for online benchmark (defaults to get/set)");
                    return true;
                }

                if (opts.ClusterBench)
                {
                    if (opts.Client is not (ClientType.GarnetClient or ClientType.SERedis))
                    {
                        Console.WriteLine("Online cluster-bench supports only GarnetClient or SERedis.");
                        return true;
                    }
                    // Cluster-bench online is driven by the --op-workload / --op-percent distribution (not --op).
                    var workload = opts.OpWorkload?.ToArray() ?? [];
                    var percent = opts.OpPercent?.ToArray() ?? [];
                    if (workload.Length == 0 || workload.Length != percent.Length)
                    {
                        Console.WriteLine("Online cluster-bench requires --op-workload and --op-percent to be non-empty and of equal length.");
                        return true;
                    }
                    if (percent.Sum() != 100)
                    {
                        Console.WriteLine($"--op-percent must sum to 100 (got {percent.Sum()}).");
                        return true;
                    }
                    foreach (var wop in workload)
                    {
                        if (wop is OpType.MGET or OpType.MSET)
                        {
                            Console.WriteLine($"{wop} is not supported in online cluster-bench (single-key ops only). Remove it from --op-workload.");
                            return true;
                        }
                        if ((opts.Client == ClientType.SERedis || opts.DynamicShards) && wop is not (OpType.GET or OpType.SET or OpType.INCR or OpType.DEL))
                        {
                            Console.WriteLine($"{wop} is not supported with the selected online cluster-bench client/key source. Use GET, SET, INCR, or DEL.");
                            return true;
                        }
                    }
                }

                if (opts.DbSize < opts.SortedSetCardinality)
                {
                    Console.WriteLine("DB size cannot be smaller than SortedSet cardinality");
                    return true;
                }

                if (!opts.ClusterBench && opts.Client == ClientType.LightClient && opts.UseFixedWorkerPool)
                {
                    Console.WriteLine("--use-fixed-worker-pool is not supported for LightClient in this mode");
                    return true;
                }

                if (opts.ClientHistogram && opts.UseFixedWorkerPool)
                {
                    Console.WriteLine("Client histogram and --use-fixed-worker-pool are not supported at the same time.");
                    return true;
                }
            }
            else
            {
                if (opts.Op == OpType.SETEX && opts.Ttl <= 0)
                {
                    Console.WriteLine("TTL must be positive for SETEX operations.");
                    return true;
                }
            }

            if (opts.EnableTLS && opts.CertFileName == null)
            {
                Console.WriteLine("Certificate file name is required for TLS");
                return true;
            }

            if (!opts.EnableTLS && (opts.CertFileName != null || opts.CertPasswordFile != null || opts.IssuerCertificatePath != null))
            {
                Console.WriteLine("TLS certificate options are not valid for non-TLS");
                return true;
            }

            if (opts.CertPassword != null && opts.CertPasswordFile != null)
            {
                Console.WriteLine("Specify either certificate password or certificate password file, not both");
                return true;
            }

            if (opts.ClusterBench)
            {
                if (opts.Client == ClientType.InProc)
                {
                    Console.WriteLine("--client InProc is not supported with --cluster-bench");
                    return true;
                }
            }

            return false;
        }

        static int Main(string[] args)
        {
            if (!Options.TryParse(args, out var opts, out var exitGracefully))
                return exitGracefully ? 0 : 1;

            if (DisabledFeatures(opts))
                return 1;

            if (opts.ValidateConfig)
            {
                Console.WriteLine("Benchmark configuration is valid.");
                return 0;
            }

            if (opts.CertPasswordFile != null)
            {
                try
                {
                    opts.CertPassword = File.ReadAllText(opts.CertPasswordFile).TrimEnd('\r', '\n');
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Unable to read certificate password file: {ex.Message}");
                    return 1;
                }
            }

            BenchUtils.ConfigureTlsValidation(opts.IssuerCertificatePath);
            loggerFactory = CreateLoggerFactory(opts);

            if (!(opts.Client == ClientType.InProc || opts.AofBench))
                WaitForServer(opts);

            if (opts.SaveFreqSecs > 0)
            {
                pc = new PeriodicCheckpointer(opts.SaveFreqSecs * 1000);
                new Thread(() => pc.Start(opts.Address, opts.Port)).Start();
            }

            if (opts.Client == ClientType.SERedis)
                redis = ConnectionMultiplexer.Connect(BenchUtils.GetConfig(opts.Address, opts.Port, useTLS: opts.EnableTLS, tlsHost: opts.TlsHost));

            if (!opts.ClusterBench)
                PrintBenchMarkSummary(opts);

            if (opts.Op == OpType.PFADD || opts.Op == OpType.PFCOUNT || opts.Op == OpType.PFMERGE)
                RunHLLBenchmark(opts);
            else
                RunBasicCommandsBenchmark(opts);

            pc?.Stop();
            return 0;
        }

        static void WaitForServer(Options opts)
        {
            using var client = new GarnetClientSession(new IPEndPoint(IPAddress.Parse(opts.Address), opts.Port), new(), tlsOptions: opts.EnableTLS ? BenchUtils.GetTlsOptions(opts.TlsHost, opts.CertFileName, opts.CertPassword) : null);
            while (true)
            {
                try
                {
                    client.Connect();
                    client.Execute("QUIT");
                }
                catch
                {
                    Console.WriteLine($"Waiting for server at {opts.Address}:{opts.Port}");
                    Thread.Sleep(1000);
                    continue;
                }
                break;
            }
        }

        static void RunBasicCommandsBenchmark(Options opts)
        {
            int[] threadBench = [.. opts.NumThreads];
            var keyLen = opts.KeyLength;
            var valueLen = opts.ValueLength;

            if (opts.Op is OpType.PUBLISH or OpType.SPUBLISH or OpType.ZADD or OpType.ZREM or OpType.ZADDREM or OpType.PING or OpType.GEOADD or OpType.GEOADDREM or OpType.SETEX or OpType.ZCARD or OpType.ZADDCARD)
                opts.SkipLoad = true;

            //if we have scripts ops we need to load them in memory
            if (opts.Op is OpType.SCRIPTGET or OpType.SCRIPTSET or OpType.SCRIPTRETKEY)
            {
                unsafe
                {
                    var onResponseDelegate = new LightClient.OnResponseDelegateUnsafe(ReqGen.OnResponse);
                    using var client = new LightClient(new IPEndPoint(IPAddress.Parse(opts.Address), opts.Port), (int)OpType.GET, onResponseDelegate, opts.DbSize, opts.EnableTLS ? BenchUtils.GetTlsOptions(opts.TlsHost, opts.CertFileName, opts.CertPassword) : null);
                    client.Connect();
                    client.Authenticate(opts.Auth);
                    BenchUtils.LoadSetGetScripts(client, out BenchUtils.sha1SetScript, out BenchUtils.sha1GetScript);
                }
            }

            if (opts.ClusterBench)
            {
                using var clusterBench = new ClusterBench(opts, loggerFactory);
                clusterBench.DiscoverTopology();
                if (!opts.SkipLoad)
                    clusterBench.LoadData();
                if (opts.RunTime != 0)
                    clusterBench.Run();
                return;
            }
            else if (opts.Online)
            {
                if (opts.SkipLoad)
                    throw new Exception("Skipload not supported with --online");
                var bench = new RespOnlineBench(opts, runDuration: opts.RunTime == -1 ? int.MaxValue : opts.RunTime, loggerFactory: loggerFactory);
                bench.Run();
                return;
            }
            else if (opts.Txn)
            {
                if (opts.SkipLoad)
                    throw new Exception("Skipload not supported with --txn");

                var bench = new TxnPerfBench(opts, runDuration: opts.RunTime == -1 ? int.MaxValue : opts.RunTime);
                bench.LoadData();
                bench.Run();
                return;
            }
            else if (opts.AofBench)
            {
                if (opts.IsReplayEnabled)
                {
                    var bench = new AofBench(opts);
                    bench.GenerateData();
                    bench.Run(opts.AofPhysicalSublogCount);
                }
                else
                {
                    var bench = new AofBench(opts);
                    bench.GenerateData();

                    foreach (var threadCount in opts.NumThreads)
                        bench.Run(threadCount);
                }
            }
            else
            {
                var bench = new RespPerfBench(opts, 0, redis);

                if (!opts.SkipLoad)
                {
                    if (opts.LoadThreads < 1)
                        throw new Exception($"--load-threads must be at least 1 (got {opts.LoadThreads})");
                    bench.LoadData(loadDbThreads: opts.LoadThreads, keyLen: keyLen, valueLen: valueLen, numericValue: opts.Op == OpType.INCR);
                }

                // --runtime 0 seeds the keyspace only; skip the run phase.
                if (opts.RunTime != 0)
                {
                    foreach (var BatchSize in opts.BatchSize)
                        bench.Run(
                            opts.Op,
                            opts.TotalOps,
                            threadBench, runTime: TimeSpan.FromSeconds(opts.RunTime),
                            keyLen: keyLen,
                            valueLen: valueLen,
                            BatchSize: BatchSize,
                            ttl: opts.Ttl);
                }
            }
        }

        static void RunHLLBenchmark(Options opts)
        {
            var bench = new RespPerfBench(opts, 0, redis);
            int[] threadBench = [.. opts.NumThreads];

            var loadThreads = 8;
            var loadBatchSize = opts.DbSize / loadThreads;
            loadBatchSize = opts.DbSize < 4096 ? loadBatchSize : 4096;

            if (opts.SkipLoad && opts.Op != OpType.PFADD)
                throw new Exception(opts.Op + " cannot be benchmarked using the skipload option");

            if (!opts.SkipLoad)
                bench.LoadHLLData(loadDbThreads: loadThreads, BatchSize: loadBatchSize);

            //PFCOUNT, PFMERGE
            foreach (var BatchSize in opts.BatchSize)
                bench.Run(opts.Op, opts.TotalOps, threadBench, keyLen: opts.KeyLength, valueLen: opts.ValueLength, BatchSize: BatchSize);
        }
    }
}