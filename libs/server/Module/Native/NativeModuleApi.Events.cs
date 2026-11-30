// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// Module API: keyspace notifications and server events.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        #region Keyspace notifications

        /// <summary>
        /// Subscribe to keyspace events of the given classes. The callback runs on the module's thread, after the
        /// command that changed the key and before any command a client sends once it has seen that command's reply.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SubscribeToKeyspaceEvents(nint ctx, int types, nint callback)
        {
            var context = Context(ctx);
            if (context == null || callback == 0)
                return ERR;

            var module = context.Module;
            lock (module.ServerEvents)
                module.KeyspaceSubscriptions = [.. module.KeyspaceSubscriptions, (types, callback)];
            module.Host.UpdateHooks();
            return OK;
        }

        /// <summary>Publish a keyspace event of the module's own (for example after it changed a value of its data type).</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int NotifyKeyspaceEvent(nint ctx, int type, byte* eventName, NativeString* key)
        {
            var context = Context(ctx);
            if (context == null || eventName == null || key == null)
                return ERR;

            var host = context.Module.Host;
            if (host.NotifiesKeyspace)
                host.NotifyKeyspace(type, NativeModuleHost.InternEvent(CString(eventName)), key->Span);
            return OK;
        }

        /// <summary>The server's notify-keyspace-events setting: Garnet publishes no keyspace events to pub/sub channels.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetNotifyKeyspaceEvents() => 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SignalModifiedKey(nint ctx, NativeString* keyname) => OK;

        /// <summary>
        /// Queue a job to run when the current notification callback has returned, in the same invocation: the place
        /// where a notification handler may write to the keyspace.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int AddPostNotificationJob(nint ctx, nint callback, nint privdata, nint freePrivdata)
        {
            var context = Context(ctx);
            if (context == null || callback == 0)
                return ERR;

            // A context that does not belong to a running frame (a detached context used from one) queues on that frame
            var target = context.JobTarget;
            target.AddPostNotificationJob(callback, privdata, freePrivdata);
            return OK;
        }

        #endregion

        #region Server events

        /// <summary>Subscribe to (or, with a NULL callback, unsubscribe from) a server event.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SubscribeToServerEvent(nint ctx, ulong eventId, ulong dataVersion, nint callback)
        {
            var context = Context(ctx);
            if (context == null)
                return ERR;
            if (eventId > Vm.EventKey + 2)
                return ERR;

            var module = context.Module;
            lock (module.ServerEvents)
            {
                if (callback == 0)
                    _ = module.ServerEvents.Remove(eventId);
                else
                    module.ServerEvents[eventId] = callback;
            }

            if (!NativeModuleHost.IsEventDelivered(eventId, ulong.MaxValue))
                module.Host.Logger?.LogInformation("Module {module} subscribed to server event {id}, which Garnet does not raise", module.Name, eventId);

            module.Host.OnServerEventSubscription(module, eventId, callback != 0);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int IsSubEventSupported(ulong eventId, ulong dataVersion, ulong subevent)
            => NativeModuleHost.IsEventDelivered(eventId, subevent) ? 1 : 0;

        #endregion
    }

    internal sealed unsafe partial class NativeModuleHost
    {
        #region Hooks

        /// <summary>Whether any module must hear about key changes (a keyspace subscription, or a client blocked on a key).</summary>
        internal volatile bool NotifiesKeyspace;

        /// <summary>Whether any module subscribed to client connect/disconnect events.</summary>
        internal volatile bool NotifiesClients;

        /// <summary>Whether any module registered a command filter.</summary>
        internal volatile bool HasFilters;

        /// <summary>Recompute what the sessions must report to the host.</summary>
        internal void UpdateHooks()
        {
            var keyspace = HasKeyWaiters;
            var clients = false;
            var filters = false;
            lock (sync)
            {
                foreach (var module in modules)
                {
                    keyspace |= module.KeyspaceSubscriptions.Length > 0;
                    filters |= module.Filters.Length > 0;
                    lock (module.ServerEvents)
                        clients |= module.ServerEvents.ContainsKey(Vm.EventClientChange);
                }
            }

            var loading = LoadingModule;
            if (loading != null)
            {
                keyspace |= loading.KeyspaceSubscriptions.Length > 0;
                filters |= loading.Filters.Length > 0;
            }

            NotifiesKeyspace = keyspace;
            NotifiesClients = clients;
            HasFilters = filters;
        }

        #endregion

        #region Keyspace notifications

        static readonly ConcurrentDictionary<string, nint> internedEvents = new(StringComparer.Ordinal);

        /// <summary>A NUL-terminated native copy of an event name, kept for the life of the process (the set of names is small).</summary>
        internal static nint InternEvent(string name)
        {
            return internedEvents.GetOrAdd(name ?? string.Empty, static n =>
            {
                var bytes = Encoding.UTF8.GetBytes(n);
                var native = (byte*)NativeMemory.Alloc((nuint)bytes.Length + 1);
                bytes.CopyTo(new Span<byte>(native, bytes.Length));
                native[bytes.Length] = 0;
                return (nint)native;
            });
        }

        /// <summary>
        /// Deliver a keyspace event to the modules subscribed to its class. Called from any thread: each callback is
        /// queued on its module's thread, in order.
        /// </summary>
        internal void NotifyKeyspace(int type, nint eventName, ReadOnlySpan<byte> key)
        {
            NativeModule[] snapshot;
            lock (sync)
                snapshot = [.. modules];

            byte[] keyCopy = null;
            foreach (var module in snapshot)
            {
                var subscriptions = module.KeyspaceSubscriptions;
                foreach (var (types, callback) in subscriptions)
                {
                    if ((types & type) == 0)
                        continue;

                    keyCopy ??= key.ToArray();
                    var capturedKey = keyCopy;
                    var capturedCallback = callback;
                    _ = PostCallback(module, "MODULE.KEYSPACE", context =>
                    {
                        var name = NativeString.Create(capturedKey);
                        try
                        {
                            _ = ((delegate* unmanaged[Cdecl]<nint, int, nint, NativeString*, int>)capturedCallback)(context.Pointer, type, eventName, name);
                        }
                        finally
                        {
                            NativeString.Release(name);
                        }
                    });
                }
            }
        }

        /// <summary>What a command's effect on a key is reported as: the event class and name.</summary>
        readonly struct KeyEvent
        {
            public readonly int Type;
            public readonly nint Name;
            public readonly nint SecondName;   // RENAME: the destination's event
            public readonly SimpleRespKeySpec[] KeySpecs;
            public readonly bool IsSubCommand;
            public readonly bool Deletes;

            public KeyEvent(int type, nint name, nint secondName, SimpleRespKeySpec[] keySpecs, bool isSubCommand, bool deletes)
            {
                Type = type;
                Name = name;
                SecondName = secondName;
                KeySpecs = keySpecs;
                IsSubCommand = isSubCommand;
                Deletes = deletes;
            }
        }

        static readonly ConcurrentDictionary<RespCommand, (bool Reports, KeyEvent Event)> keyEvents = new();

        // Commands whose event is not simply their lower-cased name in the class of their data type
        static readonly Dictionary<string, (int Type, string Name)> eventOverrides = new(StringComparer.Ordinal)
        {
            ["DEL"] = (Vm.NotifyGeneric, "del"),
            ["UNLINK"] = (Vm.NotifyGeneric, "del"),
            ["GETDEL"] = (Vm.NotifyGeneric, "del"),
            ["EXPIRE"] = (Vm.NotifyGeneric, "expire"),
            ["PEXPIRE"] = (Vm.NotifyGeneric, "expire"),
            ["EXPIREAT"] = (Vm.NotifyGeneric, "expire"),
            ["PEXPIREAT"] = (Vm.NotifyGeneric, "expire"),
            ["GETEX"] = (Vm.NotifyGeneric, "expire"),
            ["PERSIST"] = (Vm.NotifyGeneric, "persist"),
            ["RENAME"] = (Vm.NotifyGeneric, "rename_from"),
            ["RENAMENX"] = (Vm.NotifyGeneric, "rename_from"),
            ["COPY"] = (Vm.NotifyGeneric, "copy_to"),
            ["RESTORE"] = (Vm.NotifyGeneric, "restore"),
            ["MOVE"] = (Vm.NotifyGeneric, "move_from"),
            ["SET"] = (Vm.NotifyString, "set"),
            ["SETEX"] = (Vm.NotifyString, "set"),
            ["PSETEX"] = (Vm.NotifyString, "set"),
            ["SETNX"] = (Vm.NotifyString, "set"),
            ["GETSET"] = (Vm.NotifyString, "set"),
            ["MSET"] = (Vm.NotifyString, "set"),
            ["MSETNX"] = (Vm.NotifyString, "set"),
            ["SETEXNX"] = (Vm.NotifyString, "set"),
            ["SETEXXX"] = (Vm.NotifyString, "set"),
            ["SETKEEPTTL"] = (Vm.NotifyString, "set"),
            ["SETKEEPTTLXX"] = (Vm.NotifyString, "set"),
            ["BITOP"] = (Vm.NotifyString, "set"),
            ["INCR"] = (Vm.NotifyString, "incrby"),
            ["DECR"] = (Vm.NotifyString, "incrby"),
            ["INCRBY"] = (Vm.NotifyString, "incrby"),
            ["DECRBY"] = (Vm.NotifyString, "incrby"),
            ["HMSET"] = (Vm.NotifyHash, "hset"),
            ["HSETNX"] = (Vm.NotifyHash, "hset"),
            ["ZINCRBY"] = (Vm.NotifyZset, "zincr"),
            ["LPUSHX"] = (Vm.NotifyList, "lpush"),
            ["RPUSHX"] = (Vm.NotifyList, "rpush"),
        };

        static int ClassOf(RespAclCategories categories)
        {
            if ((categories & RespAclCategories.Hash) != 0) return Vm.NotifyHash;
            if ((categories & RespAclCategories.List) != 0) return Vm.NotifyList;
            if ((categories & RespAclCategories.SortedSet) != 0) return Vm.NotifyZset;
            if ((categories & RespAclCategories.Set) != 0) return Vm.NotifySet;
            if ((categories & (RespAclCategories.String | RespAclCategories.Bitmap | RespAclCategories.HyperLogLog)) != 0) return Vm.NotifyString;
            return Vm.NotifyGeneric;
        }

        static (bool Reports, KeyEvent Event) ClassifyCommand(RespCommand cmd)
        {
            var normalized = cmd.NormalizeForACLs();
            if (!RespCommandsInfo.TryGetRespCommandInfo(normalized, out var info) || !RespCommandsInfo.TryGetSimpleRespCommandInfo(normalized, out var simple))
                return default;
            if ((info.Flags & RespCommandFlags.Write) == 0 || simple.KeySpecs == null || simple.KeySpecs.Length == 0)
                return default;

            // The keys MIGRATE moves are reported one by one as they leave (see OnKeyMoved)
            if (normalized == RespCommand.MIGRATE)
                return default;

            var name = normalized.ToString();
            var type = ClassOf(info.AclCategories);
            var eventName = name.ToLowerInvariant();
            if (eventOverrides.TryGetValue(name, out var overridden))
            {
                type = overridden.Type;
                eventName = overridden.Name;
            }

            nint second = 0;
            if (name is "RENAME" or "RENAMENX")
                second = InternEvent("rename_to");

            var deletes = eventName == "del";
            return (true, new KeyEvent(type, InternEvent(eventName), second, simple.KeySpecs, simple.IsSubCommand || normalized == RespCommand.BITOP, deletes));
        }

        /// <summary>
        /// The expired key deletion scan removed a key whose time had come: the modules that subscribed to expirations
        /// hear of it. (A key that has expired but has not been removed yet reads as missing, and is not reported.)
        /// </summary>
        internal void OnKeyExpired(ReadOnlySpan<byte> key)
        {
            if (!NotifiesKeyspace || disposed)
                return;

            NotifyKeyspace(Vm.NotifyExpired, InternEvent("expired"), key);
            if (HasKeyWaiters)
                SignalKeyReady(key, deleted: true);
        }

        /// <summary>
        /// A key moved between nodes with its slot: it arrived on this node (reported as Valkey reports a key that
        /// RESTORE created, "restore"), or it was removed from this node after it was sent, or because its slot is
        /// no longer this node's ("del"). A module that indexes keys follows a slot migration through these.
        /// </summary>
        internal void OnKeyMoved(ReadOnlySpan<byte> key, bool removed)
        {
            if (!NotifiesKeyspace || disposed)
                return;

            NotifyKeyspace(Vm.NotifyGeneric, InternEvent(removed ? "del" : "restore"), key);
            if (HasKeyWaiters)
                SignalKeyReady(key, deleted: removed);
        }

        /// <summary>
        /// Set on a thread while a module's key API runs a command on its behalf: such a command is an implementation
        /// detail of the API call and raises no keyspace event.
        /// </summary>
        [ThreadStatic]
        internal static int QuietCommands;

        /// <summary>
        /// A session executed a command: if it writes keys, report each key to the subscribed modules and wake the
        /// clients blocked on it. Called only while <see cref="NotifiesKeyspace"/> is set.
        /// </summary>
        internal void OnCommandExecuted(RespCommand cmd, ref SessionParseState parseState)
        {
            if (QuietCommands > 0)
                return;

            if (!keyEvents.TryGetValue(cmd, out var entry))
            {
                entry = ClassifyCommand(cmd);
                keyEvents[cmd] = entry;
            }
            if (!entry.Reports)
                return;

            try
            {
                var keyEvent = entry.Event;
                var first = true;
                foreach (var spec in keyEvent.KeySpecs)
                {
                    if (!parseState.TryGetKeySearchArgsFromSimpleKeySpec(spec, keyEvent.IsSubCommand, out var search))
                        continue;
                    for (var i = search.firstIdx; i <= search.lastIdx && i < parseState.Count; i += Math.Max(1, search.step))
                    {
                        var key = parseState.GetArgSliceByRef(i).ReadOnlySpan;
                        var name = !first && keyEvent.SecondName != 0 ? keyEvent.SecondName : keyEvent.Name;
                        first = false;
                        NotifyKeyspace(keyEvent.Type, name, key);
                        if (HasKeyWaiters)
                            SignalKeyReady(key, keyEvent.Deletes);
                    }
                }
            }
            catch (Exception ex)
            {
                Logger?.LogWarning(ex, "Failed to report the keys of command {cmd} to modules", cmd);
            }
        }

        /// <summary>
        /// A record was applied from the append-only file (at recovery or on a replica): report its key, as the
        /// command that produced it would have been reported.
        /// </summary>
        /// <param name="opType">The kind of record.</param>
        /// <param name="key">Its key.</param>
        /// <param name="input">The record's serialized input (a read-modify-write record's operation), or null.</param>
        /// <param name="legacyFormat">The record was written before append-only file header version 4.</param>
        internal void OnReplayedRecord(AofEntryType opType, ReadOnlySpan<byte> key, byte* input, bool legacyFormat = false)
        {
            // A serialized input starts with its header, length-prefixed
            var header = input == null ? null : (RespInputHeader*)(input + sizeof(int));

            int type;
            nint name;
            switch (opType)
            {
                case AofEntryType.StoreUpsert:
                case AofEntryType.UnifiedStoreStringUpsert:
                    type = Vm.NotifyString;
                    name = InternEvent("set");
                    break;

                case AofEntryType.StoreDelete:
                case AofEntryType.ObjectStoreDelete:
                case AofEntryType.UnifiedStoreDelete:
                    type = Vm.NotifyGeneric;
                    name = InternEvent("del");
                    break;

                case AofEntryType.ObjectStoreUpsert:
                case AofEntryType.UnifiedStoreObjectUpsert:
                    type = Vm.NotifyGeneric;
                    name = InternEvent("restore");
                    break;

                case AofEntryType.StoreRMW:
                case AofEntryType.UnifiedStoreRMW:
                    {
                        if (header == null)
                            return;
                        var cmd = legacyFormat ? LegacyRespCommand.FromV3(header->cmd) : header->cmd;
                        if (!keyEvents.TryGetValue(cmd, out var entry))
                        {
                            entry = ClassifyCommand(cmd);
                            keyEvents[cmd] = entry;
                        }
                        if (entry.Reports)
                        {
                            type = entry.Event.Type;
                            name = entry.Event.Name;
                        }
                        else
                        {
                            type = opType == AofEntryType.StoreRMW ? Vm.NotifyString : Vm.NotifyGeneric;
                            name = InternEvent(cmd.ToString().ToLowerInvariant());
                        }
                        break;
                    }

                case AofEntryType.ObjectStoreRMW:
                    {
                        if (header == null)
                            return;

                        // The operation on the object: a byte of its own, or (legacy) the low 5 bits of the flags
                        var operation = legacyFormat ? (byte)((byte)header->flags & 0x1F) : header->subId;
                        string operationName;
                        switch (header->type)
                        {
                            case GarnetObjectType.Hash:
                                type = Vm.NotifyHash;
                                operationName = ((HashOperation)operation).ToString();
                                break;
                            case GarnetObjectType.List:
                                type = Vm.NotifyList;
                                operationName = ((ListOperation)operation).ToString();
                                break;
                            case GarnetObjectType.Set:
                                type = Vm.NotifySet;
                                operationName = ((SetOperation)operation).ToString();
                                break;
                            case GarnetObjectType.SortedSet:
                                type = Vm.NotifyZset;
                                operationName = ((SortedSetOperation)operation).ToString();
                                break;
                            default:
                                type = Vm.NotifyGeneric;
                                operationName = "update";
                                break;
                        }

                        // The operations are named after their commands: the event is the one the command raises
                        if (eventOverrides.TryGetValue(operationName, out var overridden))
                        {
                            type = overridden.Type;
                            name = InternEvent(overridden.Name);
                        }
                        else
                        {
                            name = InternEvent(operationName.ToLowerInvariant());
                        }
                        break;
                    }

                default:
                    return;
            }

            NotifyKeyspace(type, name, key);
            if (HasKeyWaiters)
                SignalKeyReady(key, deleted: false);
        }

        #endregion

        #region Server events

        /// <summary>Whether Garnet raises the event (and, unless <paramref name="subevent"/> is all ones, that subevent).</summary>
        internal static bool IsEventDelivered(ulong eventId, ulong subevent)
        {
            var any = subevent == ulong.MaxValue;
            return eventId switch
            {
                Vm.EventReplicationRoleChanged => any || subevent <= 1,
                Vm.EventReplicaChange => any || subevent <= 1,
                Vm.EventPrimaryLinkChange => any || subevent <= 1,
                Vm.EventPersistence => any || subevent is 0 or 2 or 3 or 4,
                Vm.EventFlushDb => any || subevent <= 1,
                Vm.EventLoading => any || subevent is 1 or 3 or 4,
                Vm.EventClientChange => any || subevent <= 1,
                Vm.EventShutdown => any || subevent == 0,
                Vm.EventCronLoop => any || subevent == 0,
                Vm.EventModuleChange => any || subevent <= 1,
                Vm.EventSwapDb => any || subevent == 0,
                Vm.EventConfig => any || subevent == 0,
                _ => false,
            };
        }

        /// <summary>
        /// Raise a server event: the callback of every subscribed module runs on its thread with a data structure
        /// built by <paramref name="fill"/> (of <paramref name="dataSize"/> bytes, zeroed, first field the version).
        /// With <paramref name="wait"/> the caller waits for the callbacks (events that bracket an operation).
        /// </summary>
        internal void FireServerEvent(ulong eventId, ulong subevent, int dataSize = 0, Action<nint> fill = null, bool wait = false)
        {
            if (disposed)
                return;

            List<(NativeModule Module, nint Callback)> targets = null;
            lock (sync)
            {
                foreach (var module in modules)
                {
                    lock (module.ServerEvents)
                    {
                        if (module.ServerEvents.TryGetValue(eventId, out var callback))
                            (targets ??= []).Add((module, callback));
                    }
                }
            }
            if (targets == null)
                return;

            foreach (var (module, callback) in targets)
            {
                void Body(NativeModuleContext context)
                {
                    var data = dataSize > 0 ? (nint)NativeMemory.AllocZeroed((nuint)dataSize) : 0;
                    try
                    {
                        if (data != 0)
                        {
                            *(ulong*)data = 1;
                            fill?.Invoke(data);
                        }
                        ((delegate* unmanaged[Cdecl]<nint, ulong, ulong, ulong, nint, void>)callback)(context.Pointer, eventId, 1, subevent, data);
                    }
                    finally
                    {
                        if (data != 0)
                            NativeMemory.Free((void*)data);
                    }
                }

                if (wait)
                {
                    var failure = RunCallback(module, "MODULE.EVENT", Body);
                    if (failure != null)
                        Logger?.LogWarning("Server event {id} callback of module {module} failed: {failure}", eventId, module.Name, failure);
                }
                else
                {
                    _ = PostCallback(module, "MODULE.EVENT", Body);
                }
            }
        }

        const int CronHz = 10;

        /// <summary>A module subscribed to or unsubscribed from an event: start or stop what feeds it.</summary>
        internal void OnServerEventSubscription(NativeModule module, ulong eventId, bool subscribed)
        {
            if (eventId == Vm.EventCronLoop)
            {
                lock (module.ServerEvents)
                {
                    if (subscribed && module.CronTimer == null)
                    {
                        module.CronTimer = new Timer(_ =>
                        {
                            nint callback;
                            lock (module.ServerEvents)
                            {
                                if (!module.ServerEvents.TryGetValue(Vm.EventCronLoop, out callback))
                                    return;
                            }

                            // One pending tick at a time: a slow module thread does not accumulate ticks
                            if (Interlocked.CompareExchange(ref module.CronPending, 1, 0) != 0)
                                return;
                            var posted = PostCallback(module, "MODULE.CRON", context =>
                            {
                                Volatile.Write(ref module.CronPending, 0);
                                var data = stackalloc byte[16];
                                *(ulong*)data = 1;
                                *(int*)(data + 8) = CronHz;
                                ((delegate* unmanaged[Cdecl]<nint, ulong, ulong, ulong, nint, void>)callback)(context.Pointer, Vm.EventCronLoop, 1, 0, (nint)data);
                            });
                            if (!posted)
                                Volatile.Write(ref module.CronPending, 0);
                        }, null, 1000 / CronHz, 1000 / CronHz);
                    }
                    else if (!subscribed && module.CronTimer != null)
                    {
                        module.CronTimer.Dispose();
                        module.CronTimer = null;
                    }
                }
            }
            else if (eventId == Vm.EventClientChange)
            {
                UpdateHooks();
            }
            else if (eventId is Vm.EventReplicationRoleChanged or Vm.EventReplicaChange or Vm.EventPrimaryLinkChange && subscribed)
            {
                EnsureRoleWatcher();
            }
        }

        Timer roleTimer;
        bool lastIsReplica;
        bool lastLinkUp;
        HashSet<string> lastReplicas = [];
        int roleWatcherBusy;

        /// <summary>
        /// The node's role, the replicas attached to it and its link to its primary change in many places of the
        /// cluster code; once a module wants to hear about one of them, the host watches all three itself.
        /// </summary>
        void EnsureRoleWatcher()
        {
            var provider = storeWrapper.clusterProvider;
            if (provider == null || !storeWrapper.serverOptions.EnableCluster)
                return;

            lock (sync)
            {
                if (roleTimer != null || disposed)
                    return;
                lastIsReplica = provider.IsReplica();
                lastLinkUp = IsPrimaryLinkUp(provider);
                lastReplicas = AttachedReplicas(provider);
                roleTimer = new Timer(_ =>
                {
                    // One look at a time: the events of a look are raised in order
                    if (Interlocked.CompareExchange(ref roleWatcherBusy, 1, 0) != 0)
                        return;
                    try
                    {
                        if (!disposed)
                            WatchReplication(provider);
                    }
                    catch (Exception ex)
                    {
                        Logger?.LogDebug(ex, "Role watcher failed");
                    }
                    finally
                    {
                        Volatile.Write(ref roleWatcherBusy, 0);
                    }
                }, null, 100, 100);
            }
        }

        static bool IsPrimaryLinkUp(IClusterProvider provider)
            => provider.TryGetReplicaInfo(out var info) && info.replication_state == "connected";

        /// <summary>The replicas this node streams its log to, as address:port.</summary>
        static HashSet<string> AttachedReplicas(IClusterProvider provider)
        {
            var attached = new HashSet<string>(StringComparer.Ordinal);
            if (provider.IsReplica())
                return attached;

            var replicas = provider.GetPrimaryInfo().replicaInfo;
            if (replicas != null)
            {
                foreach (var replica in replicas)
                    _ = attached.Add($"{replica.address}:{replica.port}");
            }
            return attached;
        }

        void WatchReplication(IClusterProvider provider)
        {
            var isReplica = provider.IsReplica();
            if (isReplica != lastIsReplica)
            {
                lastIsReplica = isReplica;

                string primaryAddress = null;
                var primaryPort = 0;
                if (isReplica)
                {
                    var nodes = provider.GetClusterNodes();
                    var myself = nodes.Find(n => n.IsMyself);
                    var primary = nodes.Find(n => n.NodeId == myself.PrimaryId);
                    primaryAddress = primary.Address;
                    primaryPort = primary.Port;
                }
                FireRoleChanged(!isReplica, primaryAddress, primaryPort);
            }

            // The link of a replica to its primary: up (0) once it follows the primary's log, down (1) when it stops
            var linkUp = IsPrimaryLinkUp(provider);
            if (linkUp != lastLinkUp)
            {
                lastLinkUp = linkUp;
                FireServerEvent(Vm.EventPrimaryLinkChange, linkUp ? 0UL : 1UL);
            }

            // The replicas of a primary: online (0) when one starts to follow the log, offline (1) when it stops
            var replicas = AttachedReplicas(provider);
            if (!replicas.SetEquals(lastReplicas))
            {
                foreach (var replica in replicas)
                {
                    if (!lastReplicas.Contains(replica))
                        FireServerEvent(Vm.EventReplicaChange, 0);
                }
                foreach (var replica in lastReplicas)
                {
                    if (!replicas.Contains(replica))
                        FireServerEvent(Vm.EventReplicaChange, 1);
                }
                lastReplicas = replicas;
            }
        }

        /// <summary>FLUSHDB / FLUSHALL is about to run (<paramref name="start"/>) or has run.</summary>
        internal void FireFlushDb(bool start, int dbId)
            => FireServerEvent(Vm.EventFlushDb, start ? 0UL : 1UL, 16, data =>
            {
                *(int*)(data + 8) = 1;      // synchronous
                *(int*)(data + 12) = dbId;  // -1: all databases
            }, wait: true);

        /// <summary>Recovery from the append-only file started, ended or failed.</summary>
        internal void FireLoading(ulong subevent) => FireServerEvent(Vm.EventLoading, subevent, wait: true);

        /// <summary>A checkpoint started (0: background, 2: synchronous), ended (3) or failed (4).</summary>
        internal void FirePersistence(ulong subevent) => FireServerEvent(Vm.EventPersistence, subevent, wait: false);

        internal void FireShutdown() => FireServerEvent(Vm.EventShutdown, 0, wait: true);

        internal void FireSwapDb(int first, int second)
            => FireServerEvent(Vm.EventSwapDb, 0, 16, data =>
            {
                *(int*)(data + 8) = first;
                *(int*)(data + 12) = second;
            }, wait: true);

        /// <summary>This node became a primary or a replica.</summary>
        internal void FireRoleChanged(bool nowPrimary, string primaryHost, int primaryPort)
        {
            var host = primaryHost == null ? null : Encoding.UTF8.GetBytes(primaryHost + "\0");
            FireServerEvent(Vm.EventReplicationRoleChanged, nowPrimary ? 0UL : 1UL, 64, data =>
            {
                // version(8) primary(4) [pad] primary_host(8) primary_port(4) [pad] replid1(8) replid2(8) repl1_offset(8) repl2_offset(8)
                *(int*)(data + 8) = nowPrimary ? 1 : 0;
                if (host != null)
                {
                    var native = (byte*)NativeMemory.Alloc((nuint)host.Length);
                    host.CopyTo(new Span<byte>(native, host.Length));
                    *(nint*)(data + 16) = (nint)native;
                    roleStrings.Enqueue((nint)native);
                    while (roleStrings.Count > 16 && roleStrings.TryDequeue(out var old))
                        NativeMemory.Free((void*)old);
                }
                *(int*)(data + 24) = primaryPort;
                *(nint*)(data + 32) = emptyString;
                *(nint*)(data + 40) = emptyString;
            }, wait: false);
        }

        static readonly ConcurrentQueue<nint> roleStrings = new();
        static readonly nint emptyString = InternEvent(string.Empty);

        internal void FireModuleChange(NativeModule changed, bool loaded)
        {
            var name = InternEvent(changed.Name);
            var version = changed.Version;
            FireServerEvent(Vm.EventModuleChange, loaded ? 0UL : 1UL, 24, data =>
            {
                *(nint*)(data + 8) = name;
                *(int*)(data + 16) = version;
            }, wait: false);
        }

        /// <summary>CONFIG SET changed these parameters.</summary>
        internal void FireConfigChange(string[] names)
        {
            if (names == null || names.Length == 0)
                return;
            var interned = names.Select(InternEvent).ToArray();
            FireServerEvent(Vm.EventConfig, 0, 24, data =>
            {
                // version(8) num_changes(4) [pad] config_names(8); the array lives until the callback returns
                var array = (nint*)NativeMemory.Alloc((nuint)(interned.Length * sizeof(nint)));
                for (var i = 0; i < interned.Length; i++)
                    array[i] = interned[i];
                *(uint*)(data + 8) = (uint)interned.Length;
                *(nint*)(data + 16) = (nint)array;
                configArrays.Enqueue((nint)array);
                while (configArrays.Count > 64 && configArrays.TryDequeue(out var old))
                    NativeMemory.Free((void*)old);
            }, wait: false);
        }

        static readonly ConcurrentQueue<nint> configArrays = new();

        /// <summary>A client connection was established.</summary>
        internal void OnSessionOpened(RespServerSession session)
        {
            if (!NotifiesClients)
                return;
            SplitEndpoint(session.RemoteEndpoint, out var address, out var port);
            FireClientChange(connected: true, session.Id, address, port, session.activeDbId);
        }

        /// <summary>A client connection is being closed.</summary>
        internal void OnSessionClosed(RespServerSession session)
        {
            if (disposed)
                return;
            OnClientUserChanged(session.Id);
            if (!NotifiesClients)
                return;
            SplitEndpoint(session.RemoteEndpoint, out var address, out var port);
            FireClientChange(connected: false, session.Id, address, port, session.activeDbId);
        }

        /// <summary>A client connected or disconnected. Called only while <see cref="NotifiesClients"/> is set.</summary>
        internal void FireClientChange(bool connected, long clientId, string address, int port, int dbId)
        {
            var addr = Encoding.ASCII.GetBytes(address ?? string.Empty);
            FireServerEvent(Vm.EventClientChange, connected ? 0UL : 1UL, 80, data => FillClientInfo(data, 0, clientId, addr, port, dbId), wait: false);
        }

        /// <summary>ValkeyModuleClientInfoV1: version(8) flags(8) id(8) addr[46] port(2) db(2).</summary>
        internal static void FillClientInfo(nint data, ulong flags, long clientId, ReadOnlySpan<byte> address, int port, int dbId)
        {
            *(ulong*)data = 1;
            *(ulong*)(data + 8) = flags;
            *(ulong*)(data + 16) = (ulong)clientId;
            var addr = new Span<byte>((byte*)data + 24, 46);
            addr.Clear();
            address[..Math.Min(address.Length, 45)].CopyTo(addr);
            *(ushort*)(data + 70) = (ushort)port;
            *(ushort*)(data + 72) = (ushort)dbId;
        }

        #endregion
    }
}