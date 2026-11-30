// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Hashing;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Saves the state of stateful affinity groups with a checkpoint and loads it at recovery.
    /// </summary>
    /// <remarks>
    /// <para><b>Exact cut.</b> A checkpoint to version v saves each stateful group's state as left by exactly its frames
    /// of versions up to v: the initiator holds every stateful group's run lock across the version shift, so none of
    /// their frames runs then; earlier frames ended in versions up to v; and the groups are released only after the
    /// store has published v+1, so a later invocation (which takes the run lock before its version) runs in v+1.</para>
    /// <para><b>Where it is stored.</b> The saved bytes travel in the checkpoint's cookie, as a trailer after the
    /// existing payload, so they are atomic with the checkpoint metadata and ship with it in a replica's full sync.
    /// Existing cookie readers read their fields at fixed offsets and ignore the trailer.</para>
    /// </remarks>
    internal static class DynamicGroupStateCheckpoint
    {
        // Trailer layout, at the very end of the cookie:
        //   [state bytes] [int stateLength] [ulong checksum of state bytes] [ulong magic]
        const ulong TrailerMagic = 0x31_45_54_41_54_53_59_44;   // "DYSTATE1", little endian
        const int TrailerFixedSize = sizeof(int) + sizeof(ulong) + sizeof(ulong);

        /// <summary>
        /// Run the checkpoint state machine with every stateful group quiesced across the version shift, and their
        /// state saved for the cookie. Runs on a task of its own that holds nothing.
        /// </summary>
        /// <param name="registry">The registry whose stateful groups are quiesced and saved.</param>
        /// <param name="driver">The state machine driver of the database.</param>
        /// <param name="stateMachine">The checkpoint state machine to run.</param>
        /// <param name="logger">Logger.</param>
        /// <param name="onSaved">Called with the saved state (for a checkpoint that has no cookie to carry it: a streaming snapshot).</param>
        public static async Task<bool> RunCheckpointAsync(DynamicRegistry registry, StateMachineDriver driver, IStateMachine stateMachine, ILogger logger, Action<byte[]> onSaved = null)
        {
            var groups = registry.StatefulGroups;
            var holder = new object();
            var held = new List<DynamicGroup>(groups.Length);
            var pending = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            Task<bool> machine = null;

            try
            {
                // Run locks, ascending, holding nothing
                foreach (var group in groups)
                {
                    group.Owner.Acquire(holder);
                    held.Add(group);
                }

                registry.PendingGroupState = pending;
                var versionBefore = driver.SystemState.Version;

                // The state machine runs on a task of its own: on an idle store it can reach the cookie (which waits
                // for the saved state) without ever yielding.
                machine = Task.Run(() => driver.RunAsync(stateMachine));

                // Wait for the version shift (or for the machine to end without one: it did not start, or failed).
                while (driver.SystemState.Version == versionBefore && !machine.IsCompleted)
                    await Task.Delay(1).ConfigureAwait(false);

                if (driver.SystemState.Version == versionBefore)
                {
                    _ = pending.TrySetResult(null);
                    return await machine.ConfigureAwait(false);
                }

                // The store is in v+1 and no frame of a stateful group runs: save each group's state on its owner thread.
                try
                {
                    var saved = Save(held, holder);
                    onSaved?.Invoke(saved);
                    _ = pending.TrySetResult(saved);
                }
                catch (Exception ex)
                {
                    logger?.LogError(ex, "Saving dynamic group state failed; the checkpoint is abandoned");
                    _ = pending.TrySetException(ex);
                }

                // Release the groups: the store has published v+1, so their next frames run in the new version.
                ReleaseAll(held, holder);

                return await machine.ConfigureAwait(false);
            }
            finally
            {
                _ = pending.TrySetResult(null);
                ReleaseAll(held, holder);
                if (machine != null)
                {
                    try { _ = await machine.ConfigureAwait(false); } catch { }
                }
                registry.PendingGroupState = null;
            }
        }

        static void ReleaseAll(List<DynamicGroup> held, object holder)
        {
            for (var i = held.Count - 1; i >= 0; i--)
                held[i].Owner.Release(holder);
            held.Clear();
        }

        static byte[] Save(List<DynamicGroup> groups, object holder)
        {
            using var ms = new MemoryStream();
            using var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true);
            writer.Write(groups.Count);
            foreach (var group in groups)
            {
                var start = Stopwatch.GetTimestamp();
                byte[] bytes = null;
                group.Owner.Hop(holder, _ =>
                {
                    using var groupStream = new MemoryStream();
                    group.State.Save(groupStream);
                    bytes = groupStream.ToArray();
                }, null);
                _ = Interlocked.Add(ref group.SaveTicks, Stopwatch.GetElapsedTime(start).Ticks);

                writer.Write(group.Name);
                writer.Write(bytes.Length);
                writer.Write(bytes);
            }
            writer.Flush();
            return ms.ToArray();
        }

        /// <summary>
        /// Called by the checkpoint manager while it builds the cookie: waits for the state saved for the checkpoint
        /// in progress and appends it as a trailer. Without stateful groups (or outside a checkpoint that saved state)
        /// the cookie is returned unchanged.
        /// </summary>
        public static byte[] AppendTrailer(DynamicRegistry registry, byte[] cookie)
        {
            var pending = registry.PendingGroupState;
            if (pending == null)
                return cookie;

            // Throws if Save failed, which fails the checkpoint through its abort path.
            var state = AsyncUtils.BlockingWait(pending.Task);
            if (state == null)
                return cookie;

            // A cookie always starts with a length-prefixed payload; keep that shape when there is no payload.
            cookie ??= new byte[sizeof(int)];
            var result = new byte[cookie.Length + state.Length + TrailerFixedSize];
            cookie.CopyTo(result, 0);
            state.CopyTo(result, cookie.Length);
            var tail = result.AsSpan(cookie.Length + state.Length);
            BitConverter.TryWriteBytes(tail, state.Length);
            BitConverter.TryWriteBytes(tail[sizeof(int)..], XxHash64.HashToUInt64(state));
            BitConverter.TryWriteBytes(tail[(sizeof(int) + sizeof(ulong))..], TrailerMagic);
            return result;
        }

        /// <summary>
        /// Extract the saved group state from a checkpoint cookie. Returns false if the cookie carries none.
        /// </summary>
        /// <exception cref="GarnetException">The trailer is present but corrupt.</exception>
        public static bool TryReadTrailer(byte[] cookie, out ReadOnlySpan<byte> state)
        {
            state = default;
            if (cookie == null || cookie.Length < TrailerFixedSize)
                return false;

            var tail = cookie.AsSpan(cookie.Length - TrailerFixedSize);
            if (BitConverter.ToUInt64(tail[(sizeof(int) + sizeof(ulong))..]) != TrailerMagic)
                return false;

            var length = BitConverter.ToInt32(tail);
            if (length < 0 || length > cookie.Length - TrailerFixedSize)
                throw new GarnetException("Corrupt dynamic group state in checkpoint cookie (length)");

            state = cookie.AsSpan(cookie.Length - TrailerFixedSize - length, length);
            if (XxHash64.HashToUInt64(state) != BitConverter.ToUInt64(tail[sizeof(int)..]))
                throw new GarnetException("Corrupt dynamic group state in checkpoint cookie (checksum)");
            return true;
        }

        /// <summary>
        /// Load step, run after a checkpoint is recovered and before any AOF replay: load each registered stateful
        /// group's saved state on its owner thread. A section of a group that is not registered is discarded; a
        /// registered group without a section keeps its initial state.
        /// </summary>
        public static void LoadRecovered(DynamicRegistry registry, byte[] cookie, ILogger logger)
        {
            if (!TryReadTrailer(cookie, out var state))
                return;
            LoadState(registry, state.ToArray(), logger);
        }

        /// <summary>Load saved group state (as <see cref="RunCheckpointAsync"/> saved it) into the registered groups, on their owner threads.</summary>
        public static void LoadState(DynamicRegistry registry, byte[] state, ILogger logger)
        {
            using var ms = new MemoryStream(state);
            using var reader = new BinaryReader(ms, Encoding.UTF8);
            var count = reader.ReadInt32();
            for (var i = 0; i < count; i++)
            {
                var name = reader.ReadString();
                var length = reader.ReadInt32();
                var bytes = reader.ReadBytes(length);
                if (bytes.Length != length)
                    throw new GarnetException("Corrupt dynamic group state in checkpoint cookie (section)");

                if (!registry.TryGetGroup(name, out var group) || !group.Stateful)
                {
                    logger?.LogWarning("Discarding saved state of dynamic group {group}: the group has no registered state", name);
                    continue;
                }

                // The run lock is held for the runtime of the owner's own session, so that a state object that needs
                // the keyspace while it loads can run an invocation on that session (which then releases the lock).
                object holder = registry.StoreWrapper != null
                    ? group.Owner.GetOrCreateDetachedSession(registry.StoreWrapper).DynamicRuntime
                    : new object();
                group.Owner.Acquire(holder);
                try
                {
                    group.Owner.Hop(holder, _ =>
                    {
                        using var groupStream = new MemoryStream(bytes, writable: false);
                        group.State.Load(groupStream);
                    }, null);
                }
                finally
                {
                    group.Owner.Release(holder);
                }
                logger?.LogInformation("Loaded {length} bytes of state for dynamic group {group}", length, name);
            }
        }
    }
}