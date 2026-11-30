// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Garnet.common;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// Module API: cluster topology and node-to-node messages.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        static StoreWrapper ClusterStore(NativeModuleContext context)
        {
            var host = context?.Module.Host ?? NativeModuleHost.ResolveCurrentModule(0)?.Host ?? NativeModuleHost.LoadingHost;
            var store = host?.StoreWrapper;
            return store != null && store.serverOptions.EnableCluster && store.clusterProvider != null ? store : null;
        }

        /// <summary>Register the function that receives cluster messages of a type sent by this module on another node.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void RegisterClusterMessageReceiver(nint ctx, byte type, nint callback)
        {
            var context = Context(ctx);
            if (context == null)
                return;

            lock (context.Module.ClusterReceivers)
            {
                if (callback == 0)
                    _ = context.Module.ClusterReceivers.Remove(type);
                else
                    context.Module.ClusterReceivers[type] = callback;
            }
        }

        /// <summary>
        /// Send a message to this module's instance on another node (target NULL: on every other node). Returns
        /// VALKEYMODULE_ERR if cluster mode is off or the target is not a known node. Delivery is best effort.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SendClusterMessage(nint ctx, byte* targetId, byte type, byte* message, uint length)
        {
            var context = Context(ctx);
            var store = ClusterStore(context);
            if (context == null || store == null)
                return ERR;

            string target = null;
            if (targetId != null)
            {
                // A node id is exactly 40 characters and need not be NUL-terminated
                var id = new ReadOnlySpan<byte>(targetId, Vm.NodeIdLength);
                var terminator = id.IndexOf((byte)0);
                target = Encoding.ASCII.GetString(terminator < 0 ? id : id[..terminator]);
            }

            try
            {
                using (context.EnterStore())
                    return context.Module.Host.SendClusterMessage(context.Module, target, type, new ReadOnlySpan<byte>(message, checked((int)length))) ? OK : ERR;
            }
            catch (Exception ex)
            {
                context.Module.Host.Logger?.LogWarning(ex, "SendClusterMessage failed in module {module}", context.Module.Name);
                return ERR;
            }
        }

        /// <summary>
        /// The ids of the nodes of the cluster: an array of NUL-terminated 40-character strings, freed with
        /// FreeClusterNodesList. NULL when cluster mode is off.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte** GetClusterNodesList(nint ctx, nuint* count)
        {
            if (count != null)
                *count = 0;
            var store = ClusterStore(Context(ctx));
            if (store == null)
                return null;

            List<ClusterNodeDescription> nodes;
            try
            {
                nodes = store.clusterProvider.GetClusterNodes();
            }
            catch (Exception)
            {
                return null;
            }

            // One block: the pointer array (NULL-terminated) followed by the id strings
            const int idSize = Vm.NodeIdLength + 1;
            var block = (byte*)NativeMemory.AllocZeroed((nuint)((nodes.Count + 1) * sizeof(nint) + nodes.Count * idSize));
            var array = (byte**)block;
            var strings = block + (nodes.Count + 1) * sizeof(nint);
            for (var i = 0; i < nodes.Count; i++)
            {
                var id = strings + i * idSize;
                _ = Encoding.ASCII.GetBytes(nodes[i].NodeId.AsSpan(0, Math.Min(nodes[i].NodeId.Length, Vm.NodeIdLength)), new Span<byte>(id, Vm.NodeIdLength));
                array[i] = id;
            }

            if (count != null)
                *count = (nuint)nodes.Count;
            return array;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void FreeClusterNodesList(byte** ids)
        {
            if (ids != null)
                NativeMemory.Free(ids);
        }

        static int FillNodeInfo(StoreWrapper store, string nodeId, byte* ip, byte* primaryId, int* port, int* flags)
        {
            if (store == null)
                return ERR;

            foreach (var node in store.clusterProvider.GetClusterNodes())
            {
                if (!string.Equals(node.NodeId, nodeId, StringComparison.Ordinal))
                    continue;

                if (ip != null)
                {
                    // As Valkey's strlcpy into a buffer of at most NET_IP_STR_LEN (46) bytes: the address and its
                    // terminator, and not a byte more (callers pass buffers smaller than 46 bytes).
                    var address = node.Address ?? string.Empty;
                    var length = Math.Min(Encoding.ASCII.GetByteCount(address), 45);
                    _ = Encoding.ASCII.GetBytes(address.AsSpan(0, length), new Span<byte>(ip, length));
                    ip[length] = 0;
                }

                if (primaryId != null)
                {
                    // Exactly 40 bytes, not NUL-terminated; zeroed when the node is a primary
                    var buffer = new Span<byte>(primaryId, Vm.NodeIdLength);
                    buffer.Clear();
                    if (!node.IsPrimary && node.PrimaryId != null)
                        _ = Encoding.ASCII.GetBytes(node.PrimaryId.AsSpan(0, Math.Min(node.PrimaryId.Length, Vm.NodeIdLength)), buffer);
                }

                if (port != null)
                    *port = node.Port;

                if (flags != null)
                {
                    var value = node.IsPrimary ? Vm.NodePrimary : Vm.NodeReplica;
                    if (node.IsMyself)
                        value |= Vm.NodeMyself;
                    *flags = value;
                }
                return OK;
            }
            return ERR;
        }

        /// <summary>Address, primary, port and flags of a node. Any output pointer may be NULL.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetClusterNodeInfo(nint ctx, byte* id, byte* ip, byte* primaryId, int* port, int* flags)
        {
            if (id == null)
                return ERR;
            var span = new ReadOnlySpan<byte>(id, Vm.NodeIdLength);
            var terminator = span.IndexOf((byte)0);
            try
            {
                return FillNodeInfo(ClusterStore(Context(ctx)), Encoding.ASCII.GetString(terminator < 0 ? span : span[..terminator]), ip, primaryId, port, flags);
            }
            catch (Exception)
            {
                return ERR;
            }
        }

        /// <summary>As GetClusterNodeInfo; Garnet announces one address per node, whatever the client.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetClusterNodeInfoForClient(nint ctx, ulong clientId, byte* id, byte* ip, byte* primaryId, int* port, int* flags)
        {
            if (id == null)
                return ERR;
            var span = new ReadOnlySpan<byte>(id, Vm.NodeIdLength);
            var terminator = span.IndexOf((byte)0);
            try
            {
                return FillNodeInfo(ClusterStore(Context(ctx)), Encoding.ASCII.GetString(terminator < 0 ? span : span[..terminator]), ip, primaryId, port, flags);
            }
            catch (Exception)
            {
                return ERR;
            }
        }

        /// <summary>This node's id (40 characters, NUL-terminated), or NULL when cluster mode is off.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* GetMyClusterID()
        {
            var store = ClusterStore(null);
            if (store == null)
                return null;
            try
            {
                foreach (var node in store.clusterProvider.GetClusterNodes())
                {
                    if (node.IsMyself)
                        return (byte*)NativeModuleHost.InternEvent(node.NodeId);
                }
            }
            catch (Exception)
            {
                // the configuration is not available yet
            }
            return null;
        }

        /// <summary>The number of nodes in the cluster, or 0 when cluster mode is off.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nuint GetClusterSize()
        {
            var store = ClusterStore(null);
            if (store == null)
                return 0;
            try
            {
                return (nuint)store.clusterProvider.GetClusterNodes().Count;
            }
            catch (Exception)
            {
                return 0;
            }
        }

        /// <summary>
        /// Cluster flags let a module take over failover and redirection from the server. Garnet keeps both, so the
        /// flags are recorded and have no effect.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SetClusterFlags(nint ctx, ulong flags)
        {
            var context = Context(ctx);
            if (context != null && flags != 0)
                context.Module.Host.Logger?.LogWarning("Module {module} set cluster flags {flags}; Garnet keeps handling failover and redirection", context.Module.Name, flags);
        }

        static readonly Lazy<nint[]> canonicalSlotKeys = new(BuildCanonicalSlotKeys, LazyThreadSafetyMode.ExecutionAndPublication);

        static nint[] BuildCanonicalSlotKeys()
        {
            // The shortest alphanumeric string that hashes to each slot, found by enumeration in length order
            const string alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
            var keys = new nint[16384];
            var remaining = keys.Length;
            var buffer = stackalloc byte[8];
            for (var length = 1; length <= 4 && remaining > 0; length++)
            {
                var indices = new int[length];
                while (true)
                {
                    for (var i = 0; i < length; i++)
                        buffer[i] = (byte)alphabet[indices[i]];
                    var slot = HashSlotUtils.HashSlot(buffer, length);
                    if (keys[slot] == 0)
                    {
                        var native = (byte*)NativeMemory.Alloc((nuint)length + 1);
                        new ReadOnlySpan<byte>(buffer, length).CopyTo(new Span<byte>(native, length));
                        native[length] = 0;
                        keys[slot] = (nint)native;
                        if (--remaining == 0)
                            break;
                    }

                    var position = length - 1;
                    while (position >= 0 && ++indices[position] == alphabet.Length)
                        indices[position--] = 0;
                    if (position < 0)
                        break;
                }
            }
            return keys;
        }

        /// <summary>A short string that hashes to the given slot, usable as a key or as a hash tag.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* ClusterCanonicalKeyNameInSlot(uint slot)
            => slot >= 16384 ? null : (byte*)canonicalSlotKeys.Value[slot];
    }

    internal sealed unsafe partial class NativeModuleHost
    {
        /// <summary>
        /// Send a module's message to its instance on another node. The message carries the sender's node id, the
        /// module's name and the message type.
        /// </summary>
        internal bool SendClusterMessage(NativeModule module, string targetNodeId, byte type, ReadOnlySpan<byte> data)
        {
            var provider = storeWrapper.clusterProvider;
            if (provider == null || !storeWrapper.serverOptions.EnableCluster)
                return false;

            string myself = null;
            var known = targetNodeId == null;
            foreach (var node in provider.GetClusterNodes())
            {
                if (node.IsMyself)
                    myself = node.NodeId;
                else if (targetNodeId != null && string.Equals(node.NodeId, targetNodeId, StringComparison.Ordinal))
                    known = true;
            }
            if (myself == null || !known)
                return false;

            // [sender id: 40][name length: 1][name][type: 1][data]
            var name = Encoding.UTF8.GetBytes(module.Name);
            if (name.Length > 255)
                return false;
            var payload = new byte[Vm.NodeIdLength + 1 + name.Length + 1 + data.Length];
            _ = Encoding.ASCII.GetBytes(myself.AsSpan(0, Math.Min(myself.Length, Vm.NodeIdLength)), payload.AsSpan(0, Vm.NodeIdLength));
            payload[Vm.NodeIdLength] = (byte)name.Length;
            name.CopyTo(payload, Vm.NodeIdLength + 1);
            payload[Vm.NodeIdLength + 1 + name.Length] = type;
            data.CopyTo(payload.AsSpan(Vm.NodeIdLength + 2 + name.Length));

            return provider.TrySendModuleMessage(targetNodeId, payload);
        }

        /// <summary>A module message arrived from another node: hand it to the module's receiver for its type, on the module's thread.</summary>
        internal void OnClusterMessage(ReadOnlySpan<byte> payload)
        {
            if (disposed || payload.Length < Vm.NodeIdLength + 2)
                return;

            var nameLength = payload[Vm.NodeIdLength];
            if (payload.Length < Vm.NodeIdLength + 2 + nameLength)
                return;

            var name = Encoding.UTF8.GetString(payload.Slice(Vm.NodeIdLength + 1, nameLength));
            var type = payload[Vm.NodeIdLength + 1 + nameLength];

            NativeModule module;
            lock (sync)
                module = modules.Find(m => string.Equals(m.Name, name, StringComparison.Ordinal));
            if (module == null)
                return;

            nint callback;
            lock (module.ClusterReceivers)
            {
                if (!module.ClusterReceivers.TryGetValue(type, out callback))
                    return;
            }

            // NUL-terminated sender id, then the data
            var sender = new byte[Vm.NodeIdLength + 1];
            payload[..Vm.NodeIdLength].CopyTo(sender);
            var data = payload[(Vm.NodeIdLength + 2 + nameLength)..].ToArray();

            _ = PostCallback(module, "MODULE.CLUSTERMSG", context =>
            {
                fixed (byte* senderPtr = sender, dataPtr = data)
                    ((delegate* unmanaged[Cdecl]<nint, byte*, byte, byte*, uint, void>)callback)(context.Pointer, senderPtr, type, dataPtr, (uint)data.Length);
            });
        }
    }
}