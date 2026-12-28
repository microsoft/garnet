// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using HdrHistogram;
using StackExchange.Redis;

namespace Resp.benchmark
{
    /// <summary>
    /// Long-lived parent task that runs for the whole Online ClusterBench measurement. On every
    /// --migration-frequency-seconds tick it checks the outstanding <see cref="MigrationActionWorker"/>:
    /// a running worker is left alone, while a finished worker has its stats accumulated and a new random
    /// migration is started. At most one migration is in flight at a time.
    /// </summary>
    internal sealed class MigrationDriver
    {
        sealed class Shard(ShardInfo shard, SlotKeySpace keySpace)
        {
            public NodeInfo Primary { get; } = shard.Primary;

            /// <summary>Currently owned slots that hold loaded keys.</summary>
            public List<int> PopulatedSlots { get; } = shard.InitialSlotRanges
                .SelectMany(range => Enumerable.Range(range.Start, range.End - range.Start + 1))
                .Where(slot => keySpace.GetSlotKeyDomain(slot).KeyCount > 0).ToList();

            public int OwnedSlotCount { get; set; } = shard.InitialSlotCount;
        }

        static readonly long MaxRecordedTicks = TimeStamp.Hours(24);

        readonly Options options;
        readonly Shard[] shards;
        readonly Random random;
        readonly LongHistogram completionTimes = new(1, MaxRecordedTicks, 2);
        int started, completed, failed, busyTicks;
        long slotsMoved;

        /// <summary>Captures the startup topology and loaded dataset used to choose migrations.</summary>
        /// <param name="options">Benchmark options, including frequency, slot count and timeout.</param>
        /// <param name="shards">Startup primary shards.</param>
        /// <param name="keySpace">Loaded dataset, used to prefer slots that contain keys.</param>
        internal MigrationDriver(Options options, ShardInfo[] shards, SlotKeySpace keySpace)
        {
            if (shards.Length < 2)
                throw new ArgumentException("Scheduled slot migrations require at least two primary shards.");
            this.options = options;
            this.shards = shards.Select(shard => new Shard(shard, keySpace)).ToArray();
            random = new Random(options.WorkloadSeed);
        }

        /// <summary>Wakes at the configured frequency until the benchmark stops, then drains the outstanding migration.</summary>
        /// <param name="redis">Admin connection shared by every migration worker.</param>
        /// <param name="benchmark">Measurement stopwatch.</param>
        /// <param name="runTime">Measurement duration.</param>
        /// <param name="stop">Signaled when the measurement ends.</param>
        internal async Task RunAsync(ConnectionMultiplexer redis, Stopwatch benchmark, TimeSpan runTime, CancellationToken stop)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(options.MigrationFrequencySeconds));
            MigrationActionWorker active = null;
            try
            {
                while (await timer.WaitForNextTickAsync(stop).ConfigureAwait(false) && benchmark.Elapsed < runTime)
                {
                    if (active is { Task.IsCompleted: false })
                    {
                        busyTicks++;
                        continue;
                    }
                    if (active != null)
                    {
                        var finished = active;
                        active = null;
                        await CollectAsync(finished).ConfigureAwait(false);
                    }
                    active = StartNext(redis);
                }
            }
            catch (OperationCanceledException ex) when (ex.CancellationToken == stop)
            {
            }
            finally
            {
                if (active != null)
                    await CollectAsync(active).ConfigureAwait(false);
            }
        }

        private MigrationActionWorker StartNext(ConnectionMultiplexer redis)
        {
            // Leave at least one owned slot so the source remains a primary in the benchmark topology.
            var sources = shards.Where(shard => shard.OwnedSlotCount > 1 && shard.PopulatedSlots.Count > 0).ToArray();
            if (sources.Length == 0)
                return null;

            var source = sources[random.Next(sources.Length)];
            var targetIndex = random.Next(shards.Length - 1);
            var target = shards[targetIndex] == source ? shards[^1] : shards[targetIndex];
            var candidates = source.PopulatedSlots;
            var count = Math.Min(options.MigrateSlotCount, Math.Min(candidates.Count, source.OwnedSlotCount - 1));
            var slots = new int[count];
            for (var i = 0; i < count; i++)
            {
                var next = random.Next(i, candidates.Count);
                (candidates[i], candidates[next]) = (candidates[next], candidates[i]);
                slots[i] = candidates[i];
            }

            started++;
            return new MigrationActionWorker(redis, source.Primary, target.Primary, slots, options.Auth, options.MigrationTimeoutMs);
        }

        private async Task CollectAsync(MigrationActionWorker worker)
        {
            try
            {
                await worker.Task.ConfigureAwait(false);
            }
            catch
            {
                failed++;
                throw;
            }

            completed++;
            slotsMoved += worker.Slots.Length;
            completionTimes.RecordValue(Math.Clamp(worker.CompletionTicks, 1, MaxRecordedTicks));

            var source = shards.Single(shard => shard.Primary == worker.Source);
            var target = shards.Single(shard => shard.Primary == worker.Target);
            _ = source.PopulatedSlots.RemoveAll(worker.Slots.Contains);
            target.PopulatedSlots.AddRange(worker.Slots);
            source.OwnedSlotCount -= worker.Slots.Length;
            target.OwnedSlotCount += worker.Slots.Length;
        }

        /// <summary>Prints accumulated migration counts and the completion-time distribution.</summary>
        internal void PrintSummary()
        {
            static string Ms(double ticks) => $"{ticks / OutputScalingFactor.TimeStampToMilliseconds:F1}";

            Console.WriteLine();
            Console.WriteLine("Migrations:");
            Console.WriteLine($"  Frequency: {options.MigrationFrequencySeconds}s, slots per migration: {options.MigrateSlotCount}, timeout: {options.MigrationTimeoutMs} ms");
            Console.WriteLine($"  Started: {started}, completed: {completed}, failed: {failed}, busy ticks skipped: {busyTicks}, slots moved: {slotsMoved}");
            if (completionTimes.TotalCount > 0)
            {
                Console.WriteLine($"  Completion time (ms): min={Ms(completionTimes.GetValueAtPercentile(0))} " +
                    $"p50={Ms(completionTimes.GetValueAtPercentile(50))} p95={Ms(completionTimes.GetValueAtPercentile(95))} " +
                    $"p99={Ms(completionTimes.GetValueAtPercentile(99))} max={Ms(completionTimes.GetMaxValue())} " +
                    $"avg={Ms(completionTimes.GetMean())}");
            }
        }
    }
}