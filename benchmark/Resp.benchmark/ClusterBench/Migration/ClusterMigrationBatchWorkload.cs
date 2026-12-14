// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Net;
using System.Text.Json;
using Garnet.client;
using Garnet.common;

namespace Resp.benchmark
{
    /// <summary>
    /// Fixed-worker pipelined migration traffic with checked replies and explicit redirect handling.
    /// </summary>
    public sealed class ClusterMigrationBatchWorkload
    {
        /// <summary>Initial dataset placement, retained unchanged when ownership moves.</summary>
        public sealed record Shard(string Address, int Port, int StartSlot, int EndSlot);

        sealed record Phase(int Sequence, string Name, bool Running);

        static readonly string[] Tags = CreateTags();
        readonly Options options;
        readonly Shard[] shards;
        readonly string[] owners = new string[16384];
        readonly CancellationTokenSource stop = new();
        readonly Worker[] workers;
        Phase phase = new(0, "paused", false);
        Exception failure;

        sealed class Worker
        {
            public readonly Dictionary<string, GarnetClientSession> Sessions = new();
            public readonly Dictionary<string, string> Acknowledged = new();
            public FileStream Trace;
            public int ObservedSequence = -1;
            public int Active;
            public long Reads;
            public long Writes;
            public long Redirects;
        }

        ClusterMigrationBatchWorkload(Options options)
        {
            this.options = options;
            if (!options.UseFixedWorkerPool || options.Client != ClientType.GarnetClientSession ||
                options.NumThreads.Count() != 1 || options.NumThreads.First() <= 0 ||
                options.BatchSize.Count() != 1 || options.BatchSize.First() <= 0 ||
                options.KeyLength != 8 || options.ValueLength < 32 || options.DbSize <= 0 ||
                options.MigrationClientCount <= 0 || options.MigrationClientIndex < 0 ||
                options.MigrationClientIndex >= options.MigrationClientCount || options.EnableTLS ||
                !string.IsNullOrEmpty(options.Auth) || options.ReplicaOpsPercent != 0 ||
                !options.OpWorkload.SequenceEqual([OpType.GET, OpType.SET]) ||
                options.OpPercent.Count() != 2 || options.OpPercent.Any(p => p < 0) || options.OpPercent.Sum() != 100 ||
                options.MigrationRequestTimeoutMs <= 0)
                throw new ArgumentException("Expected fixed-worker GarnetClientSession GET/SET traffic, one worker/batch count, 8-byte keys, values >=32 bytes, valid client partition, no TLS/auth/replica reads.");
            shards = JsonSerializer.Deserialize<Shard[]>(File.ReadAllText(options.MigrationDataset));
            if (shards == null || shards.Length == 0) throw new InvalidDataException("Empty dataset manifest.");
            foreach (var shard in shards)
            {
                if (shard.StartSlot < 0 || shard.EndSlot >= owners.Length || shard.StartSlot > shard.EndSlot)
                    throw new InvalidDataException("Invalid dataset slot range.");
                if ((options.DbSize - 1L) / (shard.EndSlot - shard.StartSlot + 1) >= 62 * 62 * 62)
                    throw new InvalidDataException("Dataset exceeds the unique 8-byte key capacity.");
                for (var slot = shard.StartSlot; slot <= shard.EndSlot; slot++)
                {
                    if (owners[slot] != null) throw new InvalidDataException("Overlapping initial slot ranges.");
                    owners[slot] = $"{shard.Address}:{shard.Port}";
                }
            }
            if (owners.Any(owner => owner == null)) throw new InvalidDataException("Dataset does not cover all slots.");
            workers = Enumerable.Range(0, options.NumThreads.First()).Select(_ => new Worker()).ToArray();
            if ((long)workers.Length * options.MigrationClientCount > options.DbSize)
                throw new ArgumentException("More worker partitions than keys per shard.");
        }

        /// <summary>Run preload or the file-controlled foreground workload.</summary>
        public static void Run(Options options)
        {
            var runner = new ClusterMigrationBatchWorkload(options);
            try
            {
                runner.Execute();
            }
            finally
            {
                foreach (var worker in runner.workers)
                {
                    foreach (var session in worker.Sessions.Values) session.Dispose();
                    worker.Trace?.Dispose();
                }
                runner.stop.Dispose();
            }
        }

        void Execute()
        {
            Directory.CreateDirectory(options.MigrationWorkloadDirectory);
            var ready = Path.Combine(options.MigrationWorkloadDirectory, "ready.json");
            if (File.Exists(ready)) throw new IOException("Workload directory has already been used.");
            var tasks = workers.Select((worker, id) => Task.Factory.StartNew(() =>
            {
                try
                {
                    if (options.SkipLoad) RunWorker(worker, id);
                    else Load(worker, id);
                }
                catch (Exception ex)
                {
                    Interlocked.CompareExchange(ref failure, ex, null);
                    stop.Cancel();
                    WriteJson(Path.Combine(options.MigrationWorkloadDirectory, $"worker-{id}-failure.json"), new { Error = ex.ToString(), Utc = DateTime.UtcNow });
                    throw;
                }
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();
            try
            {
                if (!options.SkipLoad)
                {
                    Task.WaitAll(tasks);
                    WriteJson(Path.Combine(options.MigrationWorkloadDirectory, "loaded.json"), new
                    {
                        Utc = DateTime.UtcNow,
                        Keys = (long)options.DbSize * shards.Length / options.MigrationClientCount,
                        options.MigrationClientIndex
                    });
                    return;
                }
                WaitForWorkers(0);
                WriteJson(ready, new
                {
                    Utc = DateTime.UtcNow,
                    ProcessId = Environment.ProcessId,
                    options.NumThreads,
                    options.BatchSize,
                    options.UseFixedWorkerPool,
                    Client = options.Client.ToString(),
                    options.DbSize,
                    options.ValueLength,
                    options.MigrationClientIndex,
                    options.MigrationClientCount
                });
                var sequence = 0;
                var lastTelemetry = Stopwatch.GetTimestamp();
                using var telemetry = new StreamWriter(Path.Combine(options.MigrationWorkloadDirectory, "telemetry.jsonl"), false);
                while (!stop.IsCancellationRequested)
                {
                    if (Stopwatch.GetElapsedTime(lastTelemetry).TotalSeconds >= 1)
                    {
                        using var process = Process.GetCurrentProcess();
                        telemetry.WriteLine(JsonSerializer.Serialize(new
                        {
                            Utc = DateTime.UtcNow,
                            CpuSeconds = process.TotalProcessorTime.TotalSeconds,
                            process.WorkingSet64,
                            AllocatedBytes = GC.GetTotalAllocatedBytes(),
                            Gen0 = GC.CollectionCount(0),
                            Gen1 = GC.CollectionCount(1),
                            Gen2 = GC.CollectionCount(2),
                            Reads = workers.Sum(w => Interlocked.Read(ref w.Reads)),
                            Writes = workers.Sum(w => Interlocked.Read(ref w.Writes))
                        }));
                        telemetry.Flush();
                        lastTelemetry = Stopwatch.GetTimestamp();
                    }
                    var requestPath = Path.Combine(options.MigrationWorkloadDirectory, "request.json");
                    if (ClusterMigrationWorkload.TryReadControl(requestPath, out var request))
                    {
                        if (request.Sequence > sequence)
                        {
                            if (request.Sequence > ushort.MaxValue) throw new InvalidDataException("Too many phases.");
                            WriteJson(Path.Combine(options.MigrationWorkloadDirectory, "state.json"),
                                new { Utc = DateTime.UtcNow, request.Sequence, Stage = "draining" });
                            Volatile.Write(ref phase, new(request.Sequence, request.Phase, false));
                            WaitForWorkers(request.Sequence);
                            WriteJson(Path.Combine(options.MigrationWorkloadDirectory, "state.json"),
                                new { Utc = DateTime.UtcNow, request.Sequence, Stage = "flushing" });
                            foreach (var worker in workers) worker.Trace.Flush();
                            WriteJson(Path.Combine(options.MigrationWorkloadDirectory, "state.json"),
                                new { Utc = DateTime.UtcNow, request.Sequence, Stage = "validating" });
                            if (request.Validate) Verify();
                            WriteJson(Path.Combine(options.MigrationWorkloadDirectory, "state.json"),
                                new { Utc = DateTime.UtcNow, request.Sequence, Stage = "analyzing" });
                            var window = request.WindowStartUtc.HasValue && request.WindowEndUtc.HasValue
                                ? ClusterMigrationWorkload.AnalyzeTraces(workers.Select(w => w.Trace.Name),
                                    request.WindowStartUtc.Value, request.WindowEndUtc.Value)
                                : null;
                            var started = DateTime.UtcNow;
                            Volatile.Write(ref phase, new(request.Sequence, request.Phase, request.Running));
                            WriteJson(Path.Combine(options.MigrationWorkloadDirectory, $"reply-{request.Sequence}.json"), new
                            {
                                Utc = started,
                                request.Sequence,
                                request.Phase,
                                Window = window,
                                Reads = workers.Sum(w => Interlocked.Read(ref w.Reads)),
                                Writes = workers.Sum(w => Interlocked.Read(ref w.Writes)),
                                Redirects = workers.Sum(w => Interlocked.Read(ref w.Redirects)),
                                VerifiedWrites = request.Validate ? workers.Sum(w => w.Acknowledged.Count) : 0
                            });
                            WriteJson(Path.Combine(options.MigrationWorkloadDirectory, "state.json"),
                                new { Utc = DateTime.UtcNow, request.Sequence, Stage = "acknowledged" });
                            sequence = request.Sequence;
                            if (request.Stop) break;
                        }
                    }
                    Thread.Sleep(10);
                }
                if (failure != null) throw new InvalidOperationException("Migration workload failed.", failure);
            }
            catch (Exception ex)
            {
                WriteJson(Path.Combine(options.MigrationWorkloadDirectory, "workload-failure.json"),
                    new { Error = ex.ToString(), Utc = DateTime.UtcNow });
                throw;
            }
            finally
            {
                stop.Cancel();
                Task.WaitAll(tasks);
            }
        }

        void WaitForWorkers(int sequence)
        {
            var deadline = Stopwatch.StartNew();
            while (workers.Any(w => Volatile.Read(ref w.Active) != 0 || Volatile.Read(ref w.ObservedSequence) != sequence))
            {
                if (failure != null) throw new InvalidOperationException("Worker failed.", failure);
                if (deadline.ElapsedMilliseconds > options.MigrationRequestTimeoutMs * 2L)
                    throw new TimeoutException($"Workers did not drain for phase {sequence}: " +
                        string.Join(", ", workers.Select((w, id) =>
                            $"{id}:active={Volatile.Read(ref w.Active)},phase={Volatile.Read(ref w.ObservedSequence)}")));
                Thread.Sleep(5);
            }
        }

        GarnetClientSession Session(Worker worker, string endpoint)
        {
            if (worker.Sessions.TryGetValue(endpoint, out var session)) return session;
            session = new GarnetClientSession(IPEndPoint.Parse(endpoint), new());
            try
            {
                session.ConnectAsync().WaitAsync(TimeSpan.FromMilliseconds(options.MigrationRequestTimeoutMs)).GetAwaiter().GetResult();
                worker.Sessions.Add(endpoint, session);
                return session;
            }
            catch
            {
                session.Dispose();
                throw;
            }
        }

        void RunWorker(Worker worker, int id)
        {
            using var trace = new FileStream(Path.Combine(options.MigrationWorkloadDirectory, $"worker-{id}.bin"),
                FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Read, 1 << 20);
            worker.Trace = trace;
            foreach (var shard in shards) _ = Session(worker, $"{shard.Address}:{shard.Port}");
            var seed = options.WorkloadSeed == -1 ? Environment.ProcessId : options.WorkloadSeed;
            var random = new Random(unchecked(seed * 397 + id));
            var partition = options.MigrationClientIndex * workers.Length + id;
            var partitions = options.MigrationClientCount * workers.Length;
            var count = (options.DbSize - 1 - partition) / partitions + 1;
            var template = CreateValue(options.ValueLength, seed + id);
            var batchSize = options.BatchSize.First();
            var commands = new string[batchSize][];
            var slots = new int[batchSize];
            var tasks = new Task<string>[batchSize];
            var issued = new long[batchSize];
            var stamps = new long[batchSize];
            var completed = new long[batchSize];
            long version = 0;
            var valueSuffix = template[24..];
            while (!stop.IsCancellationRequested)
            {
                var current = Volatile.Read(ref phase);
                Volatile.Write(ref worker.ObservedSequence, current.Sequence);
                if (!current.Running)
                {
                    Thread.Sleep(2);
                    continue;
                }
                Volatile.Write(ref worker.Active, 1);
                if (!ReferenceEquals(current, Volatile.Read(ref phase)))
                {
                    Volatile.Write(ref worker.Active, 0);
                    continue;
                }
                var shard = shards[random.Next(shards.Length)];
                var touched = new HashSet<GarnetClientSession>();
                for (var i = 0; i < batchSize; i++)
                {
                    var index = partition + random.Next(count) * partitions;
                    var key = Key(shard, index);
                    slots[i] = shard.StartSlot + index % (shard.EndSlot - shard.StartSlot + 1);
                    commands[i] = random.Next(100) < options.OpPercent.First()
                        ? ["GET", key]
                        : ["SET", key, key + (++version).ToString("X16") + valueSuffix];
                    var session = Session(worker, Volatile.Read(ref owners[slots[i]]));
                    issued[i] = DateTime.UtcNow.Ticks;
                    stamps[i] = Stopwatch.GetTimestamp();
                    tasks[i] = ObserveReply(session.ExecuteAsyncBatch(commands[i]), completed, i);
                    touched.Add(session);
                }
                foreach (var session in touched) session.CompletePending(false);
                WaitBatch(tasks);
                for (var i = 0; i < batchSize; i++)
                {
                    var write = commands[i][0] == "SET";
                    string result;
                    try
                    {
                        result = tasks[i].GetAwaiter().GetResult();
                    }
                    catch (Exception ex)
                    {
                        result = Redirect(worker, commands[i], slots[i], ex);
                        completed[i] = Stopwatch.GetTimestamp();
                    }
                    Check(result, commands[i]);
                    var micros = Math.Max(1L, (long)Stopwatch.GetElapsedTime(stamps[i], completed[i]).TotalMicroseconds);
                    ClusterMigrationWorkload.WriteTrace(trace, issued[i], checked((int)micros), write, false, (ushort)current.Sequence);
                    if (write)
                    {
                        Interlocked.Increment(ref worker.Writes);
                        if (worker.Acknowledged.Count >= 256) worker.Acknowledged.Clear();
                        worker.Acknowledged[commands[i][1]] = commands[i][2];
                    }
                    else Interlocked.Increment(ref worker.Reads);
                }
                Volatile.Write(ref worker.Active, 0);
            }
        }

        static async Task<string> ObserveReply(Task<string> reply, long[] completed, int index)
        {
            try
            {
                return await reply.ConfigureAwait(false);
            }
            finally
            {
                completed[index] = Stopwatch.GetTimestamp();
            }
        }

        void WaitBatch(Task<string>[] tasks)
        {
            try
            {
                if (!Task.WaitAll(tasks, options.MigrationRequestTimeoutMs))
                    throw new TimeoutException("Pipelined batch exceeded the request deadline.");
            }
            catch (AggregateException) when (tasks.All(task => task.IsCompleted))
            {
                // Individual replies are inspected below, including redirect errors.
            }
        }

        string Redirect(Worker worker, string[] command, int slot, Exception error)
        {
            var started = Stopwatch.StartNew();
            for (var attempt = 0; attempt < 16; attempt++)
            {
                var parts = error.Message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (parts.Length != 3 || parts[0] is not ("MOVED" or "ASK") ||
                    !int.TryParse(parts[1], out var redirectedSlot) || redirectedSlot != slot)
                    throw new InvalidDataException($"Command failed for {command[1]}: {error.Message}", error);
                Interlocked.Increment(ref worker.Redirects);
                if (parts[0] == "MOVED") Volatile.Write(ref owners[slot], parts[2]);
                var session = Session(worker, parts[2]);
                try
                {
                    var timeout = TimeSpan.FromMilliseconds(options.MigrationRequestTimeoutMs) - started.Elapsed;
                    if (timeout <= TimeSpan.Zero) throw new TimeoutException("Redirect deadline exceeded.");
                    if (parts[0] == "ASK")
                    {
                        var asking = session.ExecuteAsyncBatch("ASKING");
                        var result = session.ExecuteAsync(command);
                        if (asking.WaitAsync(timeout).GetAwaiter().GetResult() != "OK") throw new InvalidDataException("ASKING failed.");
                        return result.WaitAsync(timeout).GetAwaiter().GetResult();
                    }
                    return session.ExecuteAsync(command).WaitAsync(timeout).GetAwaiter().GetResult();
                }
                catch (Exception ex) when (ex.Message.StartsWith("MOVED ", StringComparison.Ordinal) || ex.Message.StartsWith("ASK ", StringComparison.Ordinal))
                {
                    error = ex;
                }
            }
            throw new InvalidOperationException("Too many slot redirects.", error);
        }

        void Verify()
        {
            foreach (var worker in workers)
                foreach (var entry in worker.Acknowledged)
                {
                    var bytes = System.Text.Encoding.ASCII.GetBytes(entry.Key);
                    int slot;
                    unsafe
                    {
                        fixed (byte* pointer = bytes) slot = HashSlotUtils.HashSlot(pointer, bytes.Length);
                    }
                    var command = new[] { "GET", entry.Key };
                    string result;
                    try
                    {
                        result = Session(worker, owners[slot]).ExecuteAsync(command)
                            .WaitAsync(TimeSpan.FromMilliseconds(options.MigrationRequestTimeoutMs)).GetAwaiter().GetResult();
                    }
                    catch (Exception ex)
                    {
                        result = Redirect(worker, command, slot, ex);
                    }
                    if (result != entry.Value) throw new InvalidDataException($"Acknowledged value was lost: {entry.Key}.");
                }
        }

        void Load(Worker worker, int id)
        {
            var shard = shards[options.MigrationClientIndex];
            if (options.MigrationClientCount != shards.Length)
                throw new ArgumentException("Preload requires one client process per initial shard.");
            var session = Session(worker, $"{shard.Address}:{shard.Port}");
            var template = CreateValue(options.ValueLength, options.MigrationClientIndex);
            var tasks = new List<Task<string>>(options.BatchSize.First());
            for (var index = id; index < options.DbSize; index += workers.Length)
            {
                if (stop.IsCancellationRequested) throw new OperationCanceledException();
                var key = Key(shard, index);
                tasks.Add(session.ExecuteAsyncBatch("SET", key, key + template[8..]));
                if (tasks.Count == options.BatchSize.First() || index + workers.Length >= options.DbSize)
                {
                    session.CompletePending(false);
                    if (!Task.WaitAll(tasks.ToArray(), options.MigrationRequestTimeoutMs)) throw new TimeoutException("Preload timed out.");
                    if (tasks.Any(task => task.GetAwaiter().GetResult() != "OK")) throw new InvalidDataException("Preload SET failed.");
                    tasks.Clear();
                }
            }
        }

        void Check(string result, string[] command)
        {
            if (command[0] == "SET" ? result != "OK" :
                result == null || result.Length != options.ValueLength || !result.AsSpan(0, 8).SequenceEqual(command[1]))
                throw new InvalidDataException($"Invalid {command[0]} reply for {command[1]}.");
        }

        static string CreateValue(int length, int seed)
        {
            var random = new Random(seed);
            var chars = new char[length];
            for (var i = 0; i < chars.Length; i++) chars[i] = (char)random.Next(33, 127);
            return new string(chars);
        }

        /// <summary>Encode a unique 8-byte key spread over the initial shard's slots.</summary>
        public static string Key(Shard shard, int index)
        {
            if (index < 0) throw new ArgumentOutOfRangeException(nameof(index));
            var slots = shard.EndSlot - shard.StartSlot + 1;
            var suffix = index / slots;
            if (suffix >= 62 * 62 * 62) throw new ArgumentOutOfRangeException(nameof(index));
            const string digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
            return string.Create(8, (Slot: shard.StartSlot + index % slots, Suffix: suffix), static (span, state) =>
            {
                span[0] = '{';
                Tags[state.Slot].AsSpan().CopyTo(span[1..]);
                span[4] = '}';
                var value = state.Suffix;
                for (var i = 7; i >= 5; i--)
                {
                    span[i] = digits[value % 62];
                    value /= 62;
                }
            });
        }

        static unsafe string[] CreateTags()
        {
            var tags = new string[16384];
            var remaining = tags.Length;
            byte* bytes = stackalloc byte[3];
            for (byte a = 33; a < 127; a++)
                for (byte b = 33; b < 127; b++)
                    for (byte c = 33; c < 127; c++)
                    {
                        if (a is 123 or 125 || b is 123 or 125 || c is 123 or 125) continue;
                        bytes[0] = a; bytes[1] = b; bytes[2] = c;
                        var slot = HashSlotUtils.HashSlot(bytes, 3);
                        if (tags[slot] != null) continue;
                        tags[slot] = new string([(char)a, (char)b, (char)c]);
                        if (--remaining == 0) return tags;
                    }
            throw new InvalidOperationException($"Could not generate tags for {remaining} slots.");
        }

        static void WriteJson(string path, object value)
        {
            var temporary = path + ".tmp";
            File.WriteAllText(temporary, JsonSerializer.Serialize(value));
            File.Move(temporary, path, true);
        }
    }
}