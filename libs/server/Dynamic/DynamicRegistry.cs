// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using Garnet.common;
using Microsoft.Extensions.Logging;

namespace Garnet.server
{
    /// <summary>
    /// A registered dynamic procedure.
    /// </summary>
    internal sealed class DynamicProcedureDescriptor
    {
        public readonly int Id;
        public readonly string Name;
        public readonly byte[] NameBytes;
        public readonly Func<CustomDynamicProcedure> Factory;
        public readonly DynamicMode Mode;
        public readonly DynamicGroup Group;
        public readonly bool ReRunnable;
        public readonly DynamicPropagation Propagation;
        public readonly RespCommandsInfo CommandInfo;
        public readonly SimpleRespKeySpec[] KeySpecs;
        public readonly int Arity;

        /// <summary>The command info carries the ReadOnly flag: the procedure may run on a replica.</summary>
        public readonly bool ReadOnly;

        /// <summary>Registered after the server started: refused when a verbatim invocation calls it.</summary>
        public readonly bool RegisteredAfterStart;

        /// <summary>Nothing is logged for an invocation unless its body asks for it (native module propagation).</summary>
        public readonly bool ExplicitPropagation;

        /// <summary>The procedure was unregistered: its name no longer resolves.</summary>
        public volatile bool Removed;

        /// <summary>The instance of an internal procedure (a descriptor that is not in the registry, id -1).</summary>
        public CustomDynamicProcedure InternalInstance;

        // Counters (INFO / diagnostics)
        public long Calls;
        public long ReRuns;
        public long TryAgains;
        public long BusyErrors;
        public long Failures;
        public long SlotFailures;
        public long ReplicaRefusals;
        public long PostsDropped;

        public DynamicProcedureDescriptor(int id, string name, Func<CustomDynamicProcedure> factory, DynamicMode mode, DynamicGroup group,
            bool reRunnable, DynamicPropagation propagation, RespCommandsInfo commandInfo, bool registeredAfterStart, bool explicitPropagation = false)
        {
            ExplicitPropagation = explicitPropagation;
            Id = id;
            Name = name;
            NameBytes = Encoding.ASCII.GetBytes(name);
            Factory = factory;
            Mode = mode;
            Group = group;
            ReRunnable = reRunnable;
            Propagation = propagation;
            CommandInfo = commandInfo;
            Arity = commandInfo?.Arity ?? 0;
            ReadOnly = commandInfo != null && (commandInfo.Flags & RespCommandFlags.ReadOnly) != 0;
            RegisteredAfterStart = registeredAfterStart;

            if (commandInfo != null)
            {
                var simple = SimpleRespCommandInfo.Default;
                commandInfo.PopulateSimpleCommandInfo(ref simple);
                KeySpecs = simple.KeySpecs;
            }
        }
    }

    /// <summary>
    /// An affinity group: the procedures naming it run one at a time on its owner thread, under its run lock.
    /// </summary>
    internal sealed class DynamicGroup
    {
        public readonly int Id;

        /// <summary>The group's name. It changes only when a provisional group is given its final name.</summary>
        public volatile string Name;

        public readonly DynamicOwner Owner;

        /// <summary>State saved with every checkpoint, or null for a stateless group.</summary>
        public IDynamicGroupState State;

        public bool Stateful => State != null;

        // Counters
        public long Hops;
        public long Posts;
        public long SaveTicks;

        public DynamicGroup(int id, string name, ILogger logger)
        {
            Id = id;
            Name = name;
            Owner = new DynamicOwner(this, logger);
        }
    }

    /// <summary>
    /// Registry of dynamic procedures and affinity groups. Lookups are lock-free against an immutable snapshot;
    /// registrations are serialized and publish a new snapshot.
    /// </summary>
    public sealed partial class DynamicRegistry
    {
        /// <summary>Largest number of dynamic procedures that can be registered.</summary>
        public const int MaxProcedures = 1 << 14;

        sealed class Table
        {
            public readonly DynamicProcedureDescriptor[] slots;
            public readonly DynamicProcedureDescriptor[] byId;
            public readonly int mask;

            public Table(DynamicProcedureDescriptor[] byId)
            {
                this.byId = byId;
                var size = 16;
                while (size < byId.Length * 2)
                    size <<= 1;
                slots = new DynamicProcedureDescriptor[size];
                mask = size - 1;
                foreach (var d in byId)
                {
                    // An unregistered procedure keeps its id (ids are never reused) but no longer resolves by name
                    if (d.Removed)
                        continue;
                    var i = (int)(Hash(d.NameBytes) & (uint)mask);
                    while (slots[i] != null)
                        i = (i + 1) & mask;
                    slots[i] = d;
                }
            }
        }

        static uint Hash(ReadOnlySpan<byte> name)
        {
            // FNV-1a; names are short ASCII command names
            var h = 2166136261u;
            foreach (var b in name)
            {
                h ^= b;
                h *= 16777619u;
            }
            return h;
        }

        volatile Table table = new([]);
        volatile DynamicGroup[] groups = [];
        int nextGroupId;
        readonly object registrationLock = new();
        StoreWrapper storeWrapper;
        ILogger logger;
        volatile bool started;
        volatile bool shutdown;
        DynamicPostWorker postWorker;

        /// <summary>True once any dynamic procedure is registered. Existing paths test this before reading dynamic state.</summary>
        internal bool Any => table.byId.Length > 0;

        /// <summary>The registered procedures that resolve by name.</summary>
        internal IEnumerable<DynamicProcedureDescriptor> ActiveProcedures => table.byId.Where(static d => !d.Removed);

        /// <summary>True once any affinity group has registered state.</summary>
        internal bool AnyStatefulGroup { get; private set; }

        /// <summary>
        /// The state being saved for the checkpoint in progress, which the checkpoint cookie waits for; null outside
        /// a checkpoint that saves group state.
        /// </summary>
        internal volatile System.Threading.Tasks.TaskCompletionSource<byte[]> PendingGroupState;

        internal bool IsShutdown => shutdown;

        internal bool Started => started;

        internal StoreWrapper StoreWrapper => storeWrapper;

        internal ILogger Logger => logger;

        internal void Attach(StoreWrapper storeWrapper, ILogger logger)
        {
            // A cloned store wrapper shares the custom command manager; the registry stays with the first one
            if (this.storeWrapper != null)
                return;
            this.storeWrapper = storeWrapper;
            this.logger = logger;
        }

        /// <summary>Called when the server starts (before recovery): later registrations are "after start".</summary>
        internal void MarkStarted() => started = true;

        /// <summary>Number of registered dynamic procedures.</summary>
        public int Count => table.byId.Length;

        internal DynamicProcedureDescriptor[] Procedures => table.byId;

        internal DynamicGroup[] Groups => groups;

        /// <summary>The stateful groups, in ascending id.</summary>
        internal DynamicGroup[] StatefulGroups => [.. groups.Where(static g => g.Stateful)];

        internal bool TryGet(ReadOnlySpan<byte> upperCaseName, out DynamicProcedureDescriptor descriptor)
        {
            var t = table;
            if (t.byId.Length == 0)
            {
                descriptor = null;
                return false;
            }

            var i = (int)(Hash(upperCaseName) & (uint)t.mask);
            while (true)
            {
                var d = t.slots[i];
                if (d == null)
                {
                    descriptor = null;
                    return false;
                }
                if (upperCaseName.SequenceEqual(d.NameBytes))
                {
                    descriptor = d;
                    return true;
                }
                i = (i + 1) & t.mask;
            }
        }

        internal bool TryGet(string name, out DynamicProcedureDescriptor descriptor)
        {
            Span<byte> buffer = stackalloc byte[128];
            var upper = name.ToUpperInvariant();
            if (upper.Length > buffer.Length)
                return TryGet(Encoding.ASCII.GetBytes(upper), out descriptor);
            var len = Encoding.ASCII.GetBytes(upper, buffer);
            return TryGet(buffer[..len], out descriptor);
        }

        internal bool TryGetById(int id, out DynamicProcedureDescriptor descriptor)
        {
            var t = table;
            if ((uint)id < (uint)t.byId.Length)
            {
                descriptor = t.byId[id];
                return true;
            }
            descriptor = null;
            return false;
        }

        internal bool TryGetGroup(string name, out DynamicGroup group)
        {
            foreach (var g in groups)
            {
                if (string.Equals(g.Name, name, StringComparison.Ordinal))
                {
                    group = g;
                    return true;
                }
            }
            group = null;
            return false;
        }

        /// <summary>
        /// Register a dynamic procedure. Throws <see cref="GarnetException"/>, leaving nothing behind, when the
        /// registration is invalid.
        /// </summary>
        internal int Register(string name, Func<CustomDynamicProcedure> factory, DynamicProcedureOptions options, RespCommandsInfo commandInfo)
        {
            if (string.IsNullOrWhiteSpace(name))
                throw new GarnetException("Dynamic procedure name is null or empty");
            if (factory == null)
                throw new GarnetException($"Dynamic procedure '{name}': factory is null");
            if (options == null)
                throw new GarnetException($"Dynamic procedure '{name}': options are null");
            if (options.Mode is not (DynamicMode.Keyed or DynamicMode.Affine))
                throw new GarnetException($"Dynamic procedure '{name}': Mode must be Keyed or Affine");
            if (options.Mode == DynamicMode.Keyed && options.AffinityGroup != null)
                throw new GarnetException($"Dynamic procedure '{name}': a keyed procedure cannot name an affinity group");
            if (options.Mode == DynamicMode.Affine && string.IsNullOrWhiteSpace(options.AffinityGroup))
                throw new GarnetException($"Dynamic procedure '{name}': an affine procedure must name an affinity group");

            var upperName = name.ToUpperInvariant();
            foreach (var c in upperName)
            {
                if (c is <= ' ' or > '~')
                    throw new GarnetException($"Dynamic procedure '{name}': name must be printable ASCII without spaces");
            }

            ValidateServerOptions(upperName);

            lock (registrationLock)
            {
                if (shutdown)
                    throw new GarnetException("Server is shutting down");

                var current = table;
                if (current.byId.Length >= MaxProcedures)
                    throw new GarnetException("Out of registration space");
                if (TryGet(Encoding.ASCII.GetBytes(upperName), out _))
                    throw new GarnetException($"Dynamic procedure '{upperName}' is already registered");
                if (storeWrapper?.customCommandManager.IsCustomCommandRegistered(upperName) == true)
                    throw new GarnetException($"A custom command named '{upperName}' is already registered");

                var afterStart = started && !options.AllowAfterStart;
                if (afterStart && options.Propagation == DynamicPropagation.Verbatim)
                    throw new GarnetException($"Dynamic procedure '{upperName}': a Verbatim procedure must be registered before the server starts (replay re-runs it)");

                DynamicGroup group = null;
                var reRunnable = options.ReRunnable ?? (options.Mode == DynamicMode.Keyed);
                if (options.Mode == DynamicMode.Affine)
                {
                    group = GetOrCreateGroupLocked(options.AffinityGroup);
                    if (group.Stateful && reRunnable)
                        throw new GarnetException($"Dynamic procedure '{upperName}': a procedure of a stateful group cannot be re-runnable");
                }

                var descriptor = new DynamicProcedureDescriptor(current.byId.Length, upperName, factory, options.Mode, group,
                    reRunnable, options.Propagation, commandInfo, afterStart, options.ExplicitPropagation);

                // Publish: the descriptor, its group's run lock and owner thread exist before the name resolves.
                table = new Table([.. current.byId, descriptor]);
                return descriptor.Id;
            }
        }

        /// <summary>
        /// Register the state object of an affinity group; it is saved with every checkpoint and loaded at recovery.
        /// </summary>
        internal void RegisterGroupState(string groupName, IDynamicGroupState state, bool allowAfterStart = false)
        {
            if (string.IsNullOrWhiteSpace(groupName))
                throw new GarnetException("Affinity group name is null or empty");
            if (state == null)
                throw new GarnetException($"Affinity group '{groupName}': state is null");

            if (storeWrapper != null)
            {
                var opts = storeWrapper.serverOptions;
                if (opts.ReplicaDisklessSync)
                    throw new GarnetException("Dynamic group state is not supported with diskless replica sync");
            }

            lock (registrationLock)
            {
                if (started && !allowAfterStart)
                    throw new GarnetException($"Affinity group '{groupName}': group state must be registered before the server starts");

                var group = GetOrCreateGroupLocked(groupName);
                if (group.State != null)
                    throw new GarnetException($"Affinity group '{groupName}' already has registered state");

                foreach (var d in table.byId)
                {
                    if (!d.Removed && d.Group == group && d.ReRunnable)
                        throw new GarnetException($"Affinity group '{groupName}': procedure '{d.Name}' is re-runnable, which a stateful group does not allow");
                }

                group.State = state;
                AnyStatefulGroup = true;
            }
        }

        DynamicGroup GetOrCreateGroupLocked(string name)
        {
            if (TryGetGroup(name, out var group))
                return group;

            group = new DynamicGroup(nextGroupId++, name, logger);
            groups = [.. groups, group];
            return group;
        }

        /// <summary>Create an affinity group that has no procedures yet (its owner thread starts at its first use).</summary>
        internal DynamicGroup CreateGroup(string name)
        {
            lock (registrationLock)
            {
                if (TryGetGroup(name, out _))
                    throw new GarnetException($"Affinity group '{name}' already exists");
                return GetOrCreateGroupLocked(name);
            }
        }

        /// <summary>Give a group its final name. Returns false if another group has that name.</summary>
        internal bool TryRenameGroup(DynamicGroup group, string name)
        {
            lock (registrationLock)
            {
                if (TryGetGroup(name, out var existing) && !ReferenceEquals(existing, group))
                    return false;
                group.Name = name;
                return true;
            }
        }

        /// <summary>
        /// Remove procedures from the registry: their names no longer resolve. An invocation that already resolved
        /// one still runs it; the caller makes sure such an invocation finds nothing to run.
        /// </summary>
        internal void Unregister(IEnumerable<DynamicProcedureDescriptor> descriptors)
        {
            lock (registrationLock)
            {
                foreach (var d in descriptors)
                    d.Removed = true;
                table = new Table(table.byId);
            }
        }

        /// <summary>
        /// Remove a group that has no (resolvable) procedures left and stop its owner thread, once what is queued on
        /// it has run. Must not be called from that thread while it holds the group's run lock for the caller.
        /// </summary>
        internal void RemoveGroup(DynamicGroup group)
        {
            lock (registrationLock)
            {
                groups = [.. groups.Where(g => !ReferenceEquals(g, group))];
                AnyStatefulGroup = groups.Any(static g => g.Stateful);
            }
            group.Owner.Stop();
        }

        void ValidateServerOptions(string name)
        {
            if (storeWrapper == null)
                return;

            var opts = storeWrapper.serverOptions;

            // A lazily started frame cannot fill in the participation vector that several sublogs or replay tasks need.
            if (opts.AofPhysicalSublogCount > 1 || opts.AofReplayTaskCount > 1)
                throw new GarnetException($"Dynamic procedure '{name}': dynamic procedures require a single AOF sublog and a single replay task");
        }

        /// <summary>The worker that runs posts to keyed procedures, created at first use.</summary>
        internal DynamicPostWorker PostWorker
        {
            get
            {
                var worker = postWorker;
                if (worker != null)
                    return worker;
                lock (registrationLock)
                    return postWorker ??= new DynamicPostWorker(this);
            }
        }

        /// <summary>Refuse new invocations and posts; in-flight invocations finish.</summary>
        internal void BeginShutdown()
        {
            shutdown = true;
        }

        /// <summary>Stop owner threads and the post worker. Called after checkpoint work has finished.</summary>
        internal void Shutdown()
        {
            shutdown = true;
            lock (registrationLock)
            {
                postWorker?.Dispose();
                foreach (var g in groups)
                    g.Owner.Stop();
            }
        }

        /// <summary>
        /// Counters of every dynamic procedure and affinity group, as (name, value) pairs for INFO MODULES.
        /// </summary>
        internal IEnumerable<(string Name, string Value)> GetInfo()
        {
            foreach (var d in table.byId)
            {
                if (d.Removed)
                    continue;
                yield return ($"dynproc_{d.Name}",
                    $"calls={Interlocked.Read(ref d.Calls)},reruns={Interlocked.Read(ref d.ReRuns)},tryagain={Interlocked.Read(ref d.TryAgains)}," +
                    $"busy={Interlocked.Read(ref d.BusyErrors)},failures={Interlocked.Read(ref d.Failures)},slot_failures={Interlocked.Read(ref d.SlotFailures)}," +
                    $"replica_refusals={Interlocked.Read(ref d.ReplicaRefusals)},posts_dropped={Interlocked.Read(ref d.PostsDropped)}," +
                    $"mode={(d.Mode == DynamicMode.Affine ? "affine" : "keyed")},group={d.Group?.Name ?? "-"}," +
                    $"propagation={(d.ExplicitPropagation ? "explicit" : d.Propagation == DynamicPropagation.Verbatim ? "verbatim" : "effects")}");
            }

            foreach (var g in groups)
            {
                yield return ($"dyngroup_{g.Name}",
                    $"hops={Interlocked.Read(ref g.Hops)},posts={Interlocked.Read(ref g.Posts)}," +
                    $"save_ms={TimeSpan.FromTicks(Interlocked.Read(ref g.SaveTicks)).TotalMilliseconds:F0},stateful={(g.Stateful ? 1 : 0)}");
            }
        }
    }
}