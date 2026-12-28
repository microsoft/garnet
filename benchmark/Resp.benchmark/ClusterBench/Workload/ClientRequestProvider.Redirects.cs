// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Net;
using System.Text;
using Garnet.client;
using Garnet.common;
using StackExchange.Redis;

namespace Resp.benchmark
{
    public unsafe partial class ClientRequestProvider
    {
        SlotOwnershipMap slotOwnership;
        Dictionary<ShardInfo, ClientRequestProvider> shardProviders;
        Dictionary<ShardInfo, GarnetClient> askingGarnetClients;
        Dictionary<ShardInfo, ConnectionMultiplexer> askingSERedisClients;
        string pendingKey;
        OpType pendingOperation;
        Task pendingOnlineTask;
        string[] pendingKeys;
        Task[] pendingOnlineTasks;
        OpType[] pendingOperations;
        long[] pendingStarts;
        bool[] pendingReplicas;

        internal void InitializeSlotOwnership(SlotOwnershipMap ownership, ClientRequestProvider[] peers)
        {
            ArgumentNullException.ThrowIfNull(ownership);
            ArgumentNullException.ThrowIfNull(peers);
            if (slotOwnership != null)
                throw new InvalidOperationException("Slot ownership routing is already initialized.");
            slotOwnership = ownership;
            shardProviders = peers.ToDictionary(provider => provider.shard);
        }

        bool TryCreateOnlineKey(out string key)
        {
            if (keySource is DynamicShardKeySource dynamicSource)
                return dynamicSource.TryCreateKey(rng, out key);
            key = CreateKey(opts.DbSize);
            return true;
        }

        Task SendOnlineCommand(OpType operation, string key, bool useReplica, string value)
            => opts.Client == ClientType.GarnetClient
                ? SendGarnetClientCommand(useReplica ? replicaGarnetClient : primaryGarnetClient, operation, key, value)
                : SendSERedisCommand(operation, key, useReplica, value);

        static Task SendGarnetClientCommand(GarnetClient client, OpType operation, string key, string value)
            => operation switch
            {
                OpType.GET => client.StringGetAsync(key),
                OpType.SET => client.StringSetAsync(key, value),
                OpType.INCR => client.StringIncrement(key),
                OpType.DEL => client.KeyDeleteAsync(key),
                _ => throw new NotSupportedException($"Online GarnetClient does not support {operation}.")
            };

        bool CompleteRedirectedOnlineTask(Task task, string key, OpType operation, long started, bool usedReplica)
        {
            try
            {
                WaitForOnlineTask(task, started);
                return usedReplica;
            }
            catch (Exception error) when (TryGetRedirect(error, out var slot, out var target, out var moved))
            {
                if ((uint)slot >= SlotPrefixCatalog.SlotCount ||
                    slot != HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(key)))
                    throw new InvalidDataException($"Invalid slot redirect: {error.Message}", error);
                IPEndPoint endpoint;
                if (target.StartsWith(':') && int.TryParse(target.AsSpan(1), out var port) && port is > 0 and <= 65535)
                    endpoint = new IPEndPoint(IPAddress.Parse(usedReplica ? replicaAddress : primaryAddress), port);
                else if (!IPEndPoint.TryParse(target, out endpoint) || endpoint.Port == 0)
                    throw new InvalidDataException($"Invalid redirect endpoint: {error.Message}", error);

                var destination = slotOwnership.GetShard(endpoint);
                Task replay;
                if (moved)
                {
                    destination = slotOwnership.ApplyMoved(slot, shard, destination, RemainingOnlineMilliseconds(started));
                    _ = RemainingOnlineMilliseconds(started);
                    replay = shardProviders[destination].SendOnlineCommand(operation, key, false, fixedValue);
                }
                else
                {
                    replay = SendAskingReplay(destination, operation, key, started);
                }
                // A replay failure is propagated, including another redirect or an ambiguous network error.
                WaitForOnlineTask(replay, started);
                return false;
            }
        }

        static bool TryGetRedirect(Exception error, out int slot, out string endpoint, out bool moved)
        {
            slot = -1;
            endpoint = null;
            moved = false;
            var message = error.Message;
            if (error.GetType() == typeof(Exception) || error is RedisServerException)
            {
                if (message.StartsWith("MOVED ", StringComparison.Ordinal) || message.StartsWith("ASK ", StringComparison.Ordinal))
                {
                    var parts = message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                    moved = parts[0] == "MOVED";
                    if (parts.Length != 3 || !int.TryParse(parts[1], out slot))
                        return false;
                    endpoint = parts[2];
                    return true;
                }
            }
            // SERedis 3.4 rewrites NoRedirect errors instead of preserving the wire MOVED/ASK text.
            if (error is RedisServerException { Kind: RedisErrorKind.Moved } &&
                message.StartsWith("Key has MOVED to Endpoint ", StringComparison.Ordinal))
            {
                var parts = message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (parts.Length > 10 && parts[6] == "and" && parts[7] == "hashslot" && int.TryParse(parts[8], out slot))
                {
                    endpoint = parts[5];
                    moved = true;
                    return true;
                }
            }
            if (error is RedisConnectionException { FailureType: ConnectionFailureType.UnableToConnect } &&
                message.StartsWith("Endpoint ", StringComparison.Ordinal))
            {
                var parts = message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (parts.Length > 10 && parts[2] == "serving" && parts[3] == "hashslot" &&
                    parts[5] == "is" && parts[6] == "not" && parts[7] == "reachable" && int.TryParse(parts[4], out slot))
                {
                    endpoint = parts[1];
                    return true;
                }
            }
            return false;
        }

        Task SendAskingReplay(ShardInfo destination, OpType operation, string key, long started)
        {
            if (opts.Client == ClientType.GarnetClient)
            {
                askingGarnetClients ??= new Dictionary<ShardInfo, GarnetClient>();
                if (!askingGarnetClients.TryGetValue(destination, out var client))
                {
                    var endpoint = new IPEndPoint(IPAddress.Parse(destination.Primary.Address), destination.Primary.Port);
                    client = ConnectOnlineGarnetClient(endpoint, started);
                    askingGarnetClients.Add(destination, client);
                }
                _ = RemainingOnlineMilliseconds(started);
                var asking = client.ExecuteForStringResultAsync("ASKING");
                WaitForOnlineTask(asking, started);
                if (asking.GetAwaiter().GetResult() != "OK")
                    throw new InvalidDataException("The redirect destination did not acknowledge ASKING.");
                _ = RemainingOnlineMilliseconds(started);
                return SendGarnetClientCommand(client, operation, key, fixedValue);
            }

            askingSERedisClients ??= new Dictionary<ShardInfo, ConnectionMultiplexer>();
            if (!askingSERedisClients.TryGetValue(destination, out var redis))
            {
                var config = OnlineSERedisConfiguration(destination.Primary.Address, destination.Primary.Port, started);
                // Single-endpoint routing keeps the ASKING batch on the importing node rather than its cluster owner.
                config.Proxy = Proxy.Twemproxy;
                config.CommandMap = CommandMap.Default;
                redis = ConnectOnlineSERedis(config, started);
                askingSERedisClients.Add(destination, redis);
            }
            _ = RemainingOnlineMilliseconds(started);
            var batch = redis.GetDatabase().CreateBatch();
            var flags = CommandFlags.NoRedirect | CommandFlags.CommandRetryNever;
            var askingReply = batch.ExecuteAsync("ASKING", null, flags);
            var replay = batch.ExecuteAsync(operation.ToString(),
                operation == OpType.SET ? [key, fixedValue] : [key], flags);
            batch.Execute();
            WaitForOnlineTask(askingReply, started);
            if (askingReply.GetAwaiter().GetResult().ToString() != "OK")
                throw new InvalidDataException("The redirect destination did not acknowledge ASKING.");
            return replay;
        }

        GarnetClient ConnectOnlineGarnetClient(IPEndPoint endpoint, long started, bool readOnly = false)
        {
            var client = new GarnetClient(endpoint,
                opts.EnableTLS ? BenchUtils.GetTlsOptions(opts.TlsHost, opts.CertFileName, opts.CertPassword) : null,
                authPassword: opts.Auth, recordLatency: opts.ClientHistogram);
            using var cancellation = new CancellationTokenSource(RemainingOnlineMilliseconds(started));
            try
            {
                var connecting = client.ConnectAsync(RemainingOnlineMilliseconds(started), cancellation.Token);
                WaitForOnlineTask(connecting, started);
                if (readOnly)
                    WaitForOnlineTask(client.ExecuteForStringResultAsync("READONLY"), started);
                return client;
            }
            catch
            {
                cancellation.Cancel();
                client.Dispose();
                throw;
            }
        }

        ConfigurationOptions OnlineSERedisConfiguration(string address, int port, long started)
        {
            var config = BenchUtils.GetConfig(address, port, useTLS: opts.EnableTLS, tlsHost: opts.TlsHost);
            config.Password = opts.Auth;
            config.ConnectRetry = 0;
            config.ConnectTimeout = RemainingOnlineMilliseconds(started);
            config.AsyncTimeout = opts.OnlineRequestTimeoutMs;
            config.BacklogPolicy = BacklogPolicy.FailFast;
            config.IncludeDetailInExceptions = true;
            return config;
        }

        ConnectionMultiplexer ConnectOnlineSERedis(ConfigurationOptions config, long started)
        {
            var connecting = ConnectionMultiplexer.ConnectAsync(config);
            try
            {
                WaitForOnlineTask(connecting, started);
                return connecting.GetAwaiter().GetResult();
            }
            catch
            {
                _ = connecting.ContinueWith(completed =>
                {
                    if (completed.IsCompletedSuccessfully)
                        completed.Result.Dispose();
                    else
                        _ = completed.Exception;
                }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                throw;
            }
        }

        int RemainingOnlineMilliseconds(long started)
        {
            var remaining = opts.OnlineRequestTimeoutMs - Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            if (remaining <= 0)
                throw new TimeoutException($"Online request exceeded its {opts.OnlineRequestTimeoutMs} ms deadline for {shard}.");
            return (int)Math.Ceiling(remaining);
        }

        void WaitForOnlineTask(Task task, long started)
        {
            var remaining = RemainingOnlineMilliseconds(started);
            if (!task.IsCompleted)
            {
                try
                {
                    if (!task.Wait(remaining))
                        throw new TimeoutException($"Online request exceeded its {opts.OnlineRequestTimeoutMs} ms deadline for {shard}.");
                }
                catch (AggregateException)
                {
                    task.GetAwaiter().GetResult();
                    throw;
                }
            }
            task.GetAwaiter().GetResult();
        }

        void RunOnlineDynamic(ManualResetEventSlim startSignal, TimeSpan runTime)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(opts.IntraThreadParallelism, 1);
            InitializeConnections();
            pendingKeys = new string[opts.IntraThreadParallelism];
            pendingOnlineTasks = new Task[pendingKeys.Length];
            pendingOperations = new OpType[pendingKeys.Length];
            pendingStarts = new long[pendingKeys.Length];
            pendingReplicas = new bool[pendingKeys.Length];
            startSignal.Wait();
            var sw = Stopwatch.StartNew();
            while (!done && sw.Elapsed < runTime)
            {
                var started = Stopwatch.GetTimestamp();
                var count = 0;
                for (var i = 0; i < pendingKeys.Length; i++)
                {
                    if (!TryCreateOnlineKey(out pendingKeys[i]))
                        break;
                    pendingOperations[i] = SelectOpType();
                    pendingReplicas[i] = ShouldUseReplica(pendingOperations[i]);
                    pendingStarts[i] = Stopwatch.GetTimestamp();
                    pendingOnlineTasks[i] = SendOnlineCommand(pendingOperations[i], pendingKeys[i], pendingReplicas[i], fixedValue);
                    count++;
                }
                if (count == 0)
                {
                    // An inactive shard sleeps outside the request path while waiting for ownership changes.
                    Thread.Sleep(1);
                    continue;
                }
                var replicas = 0;
                for (var i = 0; i < count; i++)
                {
                    try
                    {
                        if (CompleteRedirectedOnlineTask(pendingOnlineTasks[i], pendingKeys[i], pendingOperations[i],
                            pendingStarts[i], pendingReplicas[i]))
                            replicas++;
                    }
                    finally
                    {
                        pendingKeys[i] = null;
                        pendingOnlineTasks[i] = null;
                    }
                }
                var elapsed = Stopwatch.GetTimestamp() - started;
                if (elapsed > HISTOGRAM_LOWER_BOUND && elapsed < HISTOGRAM_UPPER_BOUND)
                    histogram.RecordValue(elapsed);
                Interlocked.Add(ref opsCompleted, count);
                Interlocked.Add(ref replicaOps, replicas);
                Interlocked.Add(ref primaryOps, count - replicas);
            }
        }
    }
}