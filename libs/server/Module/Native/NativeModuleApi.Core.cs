// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Garnet.common;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// The module API (<c>ValkeyModule_*</c>) as implemented by Garnet. Every public static method marked
    /// <see cref="UnmanagedCallersOnlyAttribute"/> whose name does not start with <c>Host_</c> implements the API of
    /// the same name; <c>Host_*</c> methods are the callbacks the native shim forwards its variadic entry points to.
    /// </summary>
    /// <remarks>
    /// These functions are called by native code: no exception may escape them. A failure that the API cannot express
    /// (a key that stays locked, a cluster redirect) is recorded on the context and replaces the command's reply.
    /// </remarks>
    internal static unsafe partial class NativeModuleApi
    {
        const int OK = Vm.OK;
        const int ERR = Vm.ERR;

        #region Tables

        /// <summary>The managed implementations, by API name.</summary>
        internal static IEnumerable<(string Name, nint Function)> GetImplementations()
        {
            foreach (var method in typeof(NativeModuleApi).GetMethods(BindingFlags.Public | BindingFlags.Static | BindingFlags.DeclaredOnly))
            {
                if (method.GetCustomAttribute<UnmanagedCallersOnlyAttribute>() == null || method.Name.StartsWith("Host_", StringComparison.Ordinal))
                    continue;
                yield return (method.Name, method.MethodHandle.GetFunctionPointer());
            }
        }

        /// <summary>The callbacks handed to the shim, in the field order of its GmsHost struct.</summary>
        internal static nint[] GetShimCallbacks()
        {
            string[] names =
            [
                nameof(Host_Call), nameof(Host_Replicate), nameof(Host_EmitAof), nameof(Host_Log), nameof(Host_LogIo),
                nameof(Host_ReplyError), nameof(Host_CreateString), nameof(Host_HashSet), nameof(Host_HashGet),
                nameof(Host_ReplyDouble), nameof(Host_CreateStringFromDouble), nameof(Host_StringToDouble),
                nameof(Host_SaveDouble), nameof(Host_LoadDouble),
            ];
            var result = new nint[names.Length];
            for (var i = 0; i < names.Length; i++)
                result[i] = typeof(NativeModuleApi).GetMethod(names[i], BindingFlags.Public | BindingFlags.Static).MethodHandle.GetFunctionPointer();
            return result;
        }

        #endregion

        #region Helpers

        static NativeModuleContext Context(nint ctx) => NativeModuleContext.FromPointer(ctx);

        static ReadOnlySpan<byte> CStr(byte* s) => s == null ? default : MemoryMarshal.CreateReadOnlySpanFromNullTerminated(s);

        static string CString(byte* s) => s == null ? null : Encoding.UTF8.GetString(CStr(s));

        static ILogger LoggerOf(NativeModuleContext context) => context?.Module.Host.Logger ?? NativeModuleHost.LoadingHost?.Logger;

        /// <summary>Record an exception met inside an API call; the command's reply is replaced when its function returns.</summary>
        static void Fail(NativeModuleContext context, Exception ex)
        {
            if (context == null)
                return;
            if (ex is not (DynamicBusyException or DynamicSlotException or DynamicCallRejectedException or DynamicAttemptAbortedException))
                context.Module.Host.Logger?.LogError(ex, "Module API call failed in module {module}", context.Module.Name);
            context.Fail(ex);
        }

        #endregion

        #region Module and command registration

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SetModuleAttribs(nint ctx, byte* name, int ver, int apiver)
        {
            var module = Context(ctx)?.Module;
            if (module == null)
                return;
            module.Name = CString(name);
            module.Version = ver;
            module.ApiVersion = apiver;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int IsModuleNameBusy(byte* name)
        {
            var host = NativeModuleHost.LoadingHost;
            return host != null && host.IsModuleNameBusy(CString(name)) ? 1 : 0;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CreateCommand(nint ctx, byte* name, nint cmdfunc, byte* strflags, int firstkey, int lastkey, int keystep)
        {
            var context = Context(ctx);
            if (context == null || !context.IsLoadContext)
                return ERR;

            var commandName = CString(name);
            if (!IsValidCommandName(commandName) || context.Module.FindCommand(commandName) != null)
                return ERR;

            context.Module.Commands.Add(new NativeModuleCommand(context.Module, commandName.ToUpperInvariant(), commandName, cmdfunc, CString(strflags), firstkey, lastkey, keystep));
            return OK;
        }

        /// <summary>As in Valkey: a command or subcommand name is not empty and has none of the characters "\r\n @=|".</summary>
        static bool IsValidCommandName(string name)
            => !string.IsNullOrEmpty(name) && name.IndexOfAny(['\r', '\n', ' ', '@', '=', '|']) < 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetCommand(nint ctx, byte* name)
            => Context(ctx)?.Module.FindCommand(CString(name))?.Pointer ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CreateSubcommand(nint parent, byte* name, nint cmdfunc, byte* strflags, int firstkey, int lastkey, int keystep)
        {
            var command = NativeModuleCommand.FromPointer(parent);
            var subName = CString(name);
            if (command == null || command.Parent != null || !IsValidCommandName(subName))
                return ERR;

            command.SubCommands ??= new Dictionary<string, NativeModuleCommand>(StringComparer.Ordinal);
            var upper = subName.ToUpperInvariant();
            if (command.SubCommands.ContainsKey(upper))
                return ERR;
            var declared = System.Runtime.InteropServices.Marshal.PtrToStringUTF8(command.DeclaredName) + "|" + subName;
            command.SubCommands[upper] = new NativeModuleCommand(command.Module, command.Name + "|" + upper, declared, cmdfunc, CString(strflags), firstkey, lastkey, keystep, command);
            return OK;
        }

        /// <summary>Command metadata (arity, key specs, docs) is accepted and ignored: keys come from first/last/step.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetCommandInfo(nint command, nint info) => OK;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetCommandACLCategories(nint command, byte* categories) => OK;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int AddACLCategory(nint ctx, byte* name) => OK;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SetModuleOptions(nint ctx, int options)
        {
            var module = Context(ctx)?.Module;
            if (module != null)
                module.Options = options;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int WrongArity(nint ctx)
        {
            var context = Context(ctx);
            if (context == null)
                return ERR;
            var name = context.Command?.Name ?? string.Empty;
            context.WriteError(Encoding.ASCII.GetBytes($"ERR wrong number of arguments for '{name.ToLowerInvariant()}' command"));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* GetCurrentCommandName(nint ctx)
        {
            var command = Context(ctx)?.Command;
            return command == null ? null : (byte*)command.DeclaredName;
        }

        /// <summary>The getkeys-api protocol is not used: undeclared keys are locked when the module opens them.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int IsKeysPositionRequest(nint ctx) => 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void KeyAtPos(nint ctx, int pos) { }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void KeyAtPosWithFlags(nint ctx, int pos, int flags) { }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ExportSharedAPI(nint ctx, byte* apiname, nint func)
        {
            var context = Context(ctx);
            return context != null && context.Module.Host.TryExportSharedApi(CString(apiname), func) ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetSharedAPI(nint ctx, byte* apiname)
            => Context(ctx)?.Module.Host.GetSharedApi(CString(apiname)) ?? 0;

        /// <summary>Defragmentation callbacks are accepted and never invoked.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterDefragFunc(nint ctx, nint func) => OK;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterInfoFunc(nint ctx, nint callback)
        {
            var module = Context(ctx)?.Module;
            if (module == null)
                return ERR;
            module.InfoCallback = callback;
            return OK;
        }

        /// <summary>
        /// Server events are not delivered yet. Subscribing succeeds so that modules which subscribe defensively load;
        /// the subscription is logged.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SubscribeToServerEvent(nint ctx, ulong eventId, ulong dataVersion, nint callback)
        {
            var context = Context(ctx);
            LoggerOf(context)?.LogWarning("Module {module} subscribed to server event {id}; server events are not delivered", context?.Module.Name, eventId);
            return OK;
        }

        /// <summary>Keyspace notifications are not delivered to modules: the subscription is refused.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SubscribeToKeyspaceEvents(nint ctx, int types, nint callback)
        {
            var context = Context(ctx);
            LoggerOf(context)?.LogWarning("Module {module} tried to subscribe to keyspace events, which are not supported", context?.Module.Name);
            return ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int NotifyKeyspaceEvent(nint ctx, int type, byte* eventName, nint key) => OK;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetNotifyKeyspaceEvents() => 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SignalModifiedKey(nint ctx, nint keyname) => OK;

        #endregion

        #region Configuration parameters

        static int RegisterConfig(nint ctx, NativeModuleConfig config)
        {
            var context = Context(ctx);
            if (context == null || !context.IsLoadContext || string.IsNullOrEmpty(config.Name))
                return ERR;
            context.Module.Configs.Add(config);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterBoolConfig(nint ctx, byte* name, int defaultValue, uint flags, nint getfn, nint setfn, nint applyfn, nint privdata)
            => RegisterConfig(ctx, new NativeModuleConfig { Name = CString(name), Kind = 'b', DefaultNumber = defaultValue, GetFn = getfn, SetFn = setfn, ApplyFn = applyfn, PrivData = privdata });

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterNumericConfig(nint ctx, byte* name, long defaultValue, uint flags, long min, long max, nint getfn, nint setfn, nint applyfn, nint privdata)
            => RegisterConfig(ctx, new NativeModuleConfig { Name = CString(name), Kind = 'n', DefaultNumber = defaultValue, GetFn = getfn, SetFn = setfn, ApplyFn = applyfn, PrivData = privdata });

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterStringConfig(nint ctx, byte* name, byte* defaultValue, uint flags, nint getfn, nint setfn, nint applyfn, nint privdata)
            => RegisterConfig(ctx, new NativeModuleConfig { Name = CString(name), Kind = 's', DefaultString = CString(defaultValue), GetFn = getfn, SetFn = setfn, ApplyFn = applyfn, PrivData = privdata });

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterEnumConfig(nint ctx, byte* name, int defaultValue, uint flags, byte** enumValues, int* intValues, int count, nint getfn, nint setfn, nint applyfn, nint privdata)
            => RegisterConfig(ctx, new NativeModuleConfig { Name = CString(name), Kind = 'e', DefaultNumber = defaultValue, GetFn = getfn, SetFn = setfn, ApplyFn = applyfn, PrivData = privdata });

        /// <summary>Apply the default of every registered parameter through its set callback, then the apply callbacks.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int LoadConfigs(nint ctx)
        {
            var context = Context(ctx);
            if (context == null || !context.IsLoadContext)
                return ERR;

            foreach (var config in context.Module.Configs)
            {
                if (config.SetFn == 0)
                    continue;

                nint err = 0;
                int result;
                fixed (byte* name = Encoding.UTF8.GetBytes(config.Name + "\0"))
                {
                    switch (config.Kind)
                    {
                        case 'n':
                            result = ((delegate* unmanaged[Cdecl]<byte*, long, nint, nint*, int>)config.SetFn)(name, config.DefaultNumber, config.PrivData, &err);
                            break;
                        case 's':
                            var value = config.DefaultString == null ? null : NativeString.Create(Encoding.UTF8.GetBytes(config.DefaultString));
                            result = ((delegate* unmanaged[Cdecl]<byte*, NativeString*, nint, nint*, int>)config.SetFn)(name, value, config.PrivData, &err);
                            NativeString.Release(value);
                            break;
                        default:
                            result = ((delegate* unmanaged[Cdecl]<byte*, int, nint, nint*, int>)config.SetFn)(name, (int)config.DefaultNumber, config.PrivData, &err);
                            break;
                    }
                }

                if (err != 0)
                    NativeString.Release((NativeString*)err);
                if (result != OK)
                    return ERR;
            }

            foreach (var config in context.Module.Configs)
            {
                if (config.ApplyFn == 0)
                    continue;
                nint err = 0;
                var result = ((delegate* unmanaged[Cdecl]<nint, nint, nint*, int>)config.ApplyFn)(ctx, config.PrivData, &err);
                if (err != 0)
                    NativeString.Release((NativeString*)err);
                if (result != OK)
                    return ERR;
            }

            return OK;
        }

        #endregion

        #region Context information

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetContextFlags(nint ctx)
        {
            var context = Context(ctx);
            var host = context?.Module.Host ?? NativeModuleHost.LoadingHost;
            var flags = Vm.CtxFlagsDenyBlocking;
            if (host == null)
                return flags;

            var storeWrapper = host.StoreWrapper;
            var isReplica = storeWrapper.serverOptions.EnableCluster && storeWrapper.clusterProvider != null && storeWrapper.clusterProvider.IsReplica();
            flags |= isReplica ? Vm.CtxFlagsReplica | Vm.CtxFlagsReadOnly : Vm.CtxFlagsPrimary;
            if (storeWrapper.serverOptions.EnableCluster)
                flags |= Vm.CtxFlagsCluster;
            if (storeWrapper.serverOptions.EnableAOF)
                flags |= Vm.CtxFlagsAof;
            if (context != null)
            {
                if (context.RespVersion >= 3)
                    flags |= Vm.CtxFlagsResp3;
                if (context.IsLoadContext && !storeWrapper.customCommandManager.Dynamic.Started)
                    flags |= Vm.CtxFlagsServerStartup;
                if (context.Invocation != null && context.Invocation.IsReplaying)
                    flags |= Vm.CtxFlagsLoading;
            }
            return flags;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetContextFlagsAll() => Vm.CtxFlagsAll;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetModuleOptionsAll() => Vm.OptionsAll;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetKeyspaceNotificationFlagsAll() => (1 << 17) - 1;

        /// <summary>Reports a Valkey 9.1-compatible server version (0x00MMmmpp).</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetServerVersion() => (9 << 16) | (1 << 8);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetTypeMethodVersion() => Vm.TypeMethodVersion;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetSelectedDb(nint ctx) => Context(ctx)?.Invocation?.Session.activeDbId ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SelectDb(nint ctx, int id)
            => (Context(ctx)?.Invocation?.Session.activeDbId ?? 0) == id ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong GetClientId(nint ctx) => (ulong)(Context(ctx)?.Invocation?.Session.Id ?? 0);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetCurrentUserName(nint ctx)
        {
            var context = Context(ctx);
            var name = context?.Invocation?.Session.CurrentUserHandle?.User?.Name ?? "default";
            return context != null ? context.CreateString(Encoding.UTF8.GetBytes(name)) : NativeString.Create(Encoding.UTF8.GetBytes(name));
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int MustObeyClient(nint ctx) => Context(ctx)?.Invocation?.IsReplaying == true ? 1 : 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int AvoidReplicaTraffic() => 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static float GetUsedMemoryRatio() => 0f;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void Yield(nint ctx, int flags, byte* busyReply) { }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void LatencyAddSample(byte* eventName, long latency) { }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nuint GetClusterSize() => 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* GetMyClusterID() => null;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void SetClusterFlags(nint ctx, ulong flags) { }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static uint ClusterKeySlot(NativeString* key)
            => key == null ? 0u : HashSlotUtils.HashSlot(key->Ptr, (int)key->Len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void _Assert(byte* expression, byte* file, int line)
        {
            var message = $"Native module assertion failed: {CString(expression)} at {CString(file)}:{line}";
            NativeModuleHost.LoadingHost?.Logger?.LogCritical("{message}", message);
            Environment.FailFast(message);
        }

        #endregion

        #region Time and randomness

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long Milliseconds() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long Microseconds() => (DateTimeOffset.UtcNow.Ticks - DateTimeOffset.UnixEpoch.Ticks) / 10;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long CachedMicroseconds() => (DateTimeOffset.UtcNow.Ticks - DateTimeOffset.UnixEpoch.Ticks) / 10;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong MonotonicMicroseconds() => (ulong)(Stopwatch.GetTimestamp() / (Stopwatch.Frequency / 1_000_000.0));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void GetRandomBytes(byte* dst, nuint len) => RandomNumberGenerator.Fill(new Span<byte>(dst, checked((int)len)));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void GetRandomHexChars(byte* dst, nuint len)
        {
            var span = new Span<byte>(dst, checked((int)len));
            RandomNumberGenerator.Fill(span);
            var hex = "0123456789abcdef"u8;
            for (var i = 0; i < span.Length; i++)
                span[i] = hex[span[i] & 0xF];
        }

        #endregion

        #region Memory

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void AutoMemory(nint ctx)
        {
            var context = Context(ctx);
            if (context != null)
                context.AutoMemory = true;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint PoolAlloc(nint ctx, nuint bytes)
        {
            var context = Context(ctx);
            return context != null ? context.PoolAlloc(bytes) : (nint)NativeMemory.Alloc(bytes == 0 ? 1 : bytes);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nuint MallocSizeString(NativeString* str)
            => str == null ? 0 : (nuint)sizeof(NativeString) + str->Len + 1;

        #endregion

        #region Strings

        static NativeString* NewString(nint ctx, ReadOnlySpan<byte> data)
        {
            var context = Context(ctx);
            return context != null ? context.CreateString(data) : NativeString.Create(data);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* CreateString(nint ctx, byte* ptr, nuint len)
            => NewString(ctx, new ReadOnlySpan<byte>(ptr, checked((int)len)));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* CreateStringFromLongLong(nint ctx, long value)
        {
            Span<byte> buffer = stackalloc byte[24];
            _ = Utf8Formatter.TryFormat(value, buffer, out var written);
            return NewString(ctx, buffer[..written]);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* CreateStringFromULongLong(nint ctx, ulong value)
        {
            Span<byte> buffer = stackalloc byte[24];
            _ = Utf8Formatter.TryFormat(value, buffer, out var written);
            return NewString(ctx, buffer[..written]);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* CreateStringFromDouble(nint ctx, double value)
        {
            Span<byte> buffer = stackalloc byte[40];
            return NewString(ctx, buffer[..NativeModuleContext.FormatDouble(value, buffer)]);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint Host_CreateStringFromDouble(nint ctx, double value)
        {
            Span<byte> buffer = stackalloc byte[40];
            return (nint)NewString(ctx, buffer[..NativeModuleContext.FormatDouble(value, buffer)]);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* CreateStringFromString(nint ctx, NativeString* str)
            => str == null ? null : NewString(ctx, str->Span);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint Host_CreateString(nint ctx, byte* ptr, nuint len)
            => (nint)NewString(ctx, new ReadOnlySpan<byte>(ptr, checked((int)len)));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void FreeString(nint ctx, NativeString* str)
        {
            if (str == null)
                return;
            Context(ctx)?.ForgetString(str);
            NativeString.Release(str);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void RetainString(nint ctx, NativeString* str)
        {
            if (str == null)
                return;

            // A string the context would have released at its end now belongs to the module; any other string
            // (an argument, a string from another context) gains a reference.
            var context = Context(ctx);
            if (context != null && context.AutoMemory && context.OwnsString(str))
                context.ForgetString(str);
            else
                NativeString.Retain(str);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* HoldString(nint ctx, NativeString* str)
        {
            if (str == null)
                return null;
            var context = Context(ctx);
            if (context != null && context.AutoMemory && context.OwnsString(str))
                context.ForgetString(str);
            else
                NativeString.Retain(str);
            return str;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void TrimStringAllocation(NativeString* str) { }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StringAppendBuffer(nint ctx, NativeString* str, byte* buf, nuint len)
        {
            if (str == null)
                return ERR;
            NativeString.Append(str, new ReadOnlySpan<byte>(buf, checked((int)len)));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StringCompare(NativeString* a, NativeString* b)
        {
            if (a == null || b == null)
                return a == b ? 0 : (a == null ? -1 : 1);
            return Math.Sign(a->Span.SequenceCompareTo(b->Span));
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StringToLongLong(NativeString* str, long* value)
        {
            if (str == null || !Utf8Parser.TryParse(str->Span, out long parsed, out var consumed) || consumed != (int)str->Len || str->Len == 0)
                return ERR;

            // As strict as Valkey's string2ll: no leading '+', no leading zeros, no surrounding spaces
            var span = str->Span;
            if (span[0] == (byte)'+' || (span.Length > 1 && span[0] == (byte)'0') || (span.Length > 2 && span[0] == (byte)'-' && span[1] == (byte)'0'))
                return ERR;
            *value = parsed;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StringToULongLong(NativeString* str, ulong* value)
        {
            if (str == null || str->Len == 0 || !Utf8Parser.TryParse(str->Span, out ulong parsed, out var consumed) || consumed != (int)str->Len)
                return ERR;
            *value = parsed;
            return OK;
        }

        static bool TryParseDouble(ReadOnlySpan<byte> span, out double value)
        {
            value = 0;
            if (span.Length == 0 || span[0] == (byte)' ' || span[^1] == (byte)' ')
                return false;
            if (span.SequenceEqual("inf"u8) || span.SequenceEqual("+inf"u8))
            {
                value = double.PositiveInfinity;
                return true;
            }
            if (span.SequenceEqual("-inf"u8))
            {
                value = double.NegativeInfinity;
                return true;
            }
            return double.TryParse(span, NumberStyles.Float, CultureInfo.InvariantCulture, out value) && !double.IsNaN(value);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int StringToDouble(NativeString* str, double* value)
        {
            if (str == null || !TryParseDouble(str->Span, out var parsed))
                return ERR;
            *value = parsed;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int Host_StringToDouble(nint str, double* value)
        {
            var s = (NativeString*)str;
            if (s == null || !TryParseDouble(s->Span, out var parsed))
                return ERR;
            *value = parsed;
            return OK;
        }

        #endregion

        #region Replies

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithLongLong(nint ctx, long value)
        {
            Context(ctx)?.WriteLongLong(value);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithError(nint ctx, byte* err)
        {
            Context(ctx)?.WriteError(CStr(err));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int Host_ReplyError(nint ctx, byte* message, nuint len)
        {
            Context(ctx)?.WriteError(new ReadOnlySpan<byte>(message, checked((int)len)));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithSimpleString(nint ctx, byte* message)
        {
            Context(ctx)?.WriteSimpleString(CStr(message));
            return OK;
        }

        static int ReplyAggregate(nint ctx, byte kind, nint length)
        {
            var context = Context(ctx);
            if (context == null)
                return OK;
            return context.WriteAggregate(kind, length) ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithArray(nint ctx, nint len) => ReplyAggregate(ctx, (byte)'*', len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithMap(nint ctx, nint len) => ReplyAggregate(ctx, (byte)'%', len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithSet(nint ctx, nint len) => ReplyAggregate(ctx, (byte)'~', len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithAttribute(nint ctx, nint len) => ReplyAggregate(ctx, (byte)'|', len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ReplySetArrayLength(nint ctx, nint len) => Context(ctx)?.SetPostponedLength(len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ReplySetMapLength(nint ctx, nint len) => Context(ctx)?.SetPostponedLength(len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ReplySetSetLength(nint ctx, nint len) => Context(ctx)?.SetPostponedLength(len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ReplySetAttributeLength(nint ctx, nint len) => Context(ctx)?.SetPostponedLength(len);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithNullArray(nint ctx)
        {
            Context(ctx)?.WriteNullArray();
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithEmptyArray(nint ctx)
        {
            Context(ctx)?.WriteRaw("*0\r\n"u8);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithStringBuffer(nint ctx, byte* buf, nuint len)
        {
            Context(ctx)?.WriteBulk(new ReadOnlySpan<byte>(buf, checked((int)len)));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithCString(nint ctx, byte* buf)
        {
            Context(ctx)?.WriteBulk(CStr(buf));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithString(nint ctx, NativeString* str)
        {
            Context(ctx)?.WriteBulk(str == null ? default : str->Span);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithEmptyString(nint ctx)
        {
            Context(ctx)?.WriteBulk(default);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithVerbatimString(nint ctx, byte* buf, nuint len)
        {
            Context(ctx)?.WriteVerbatim(new ReadOnlySpan<byte>(buf, checked((int)len)), "txt"u8);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithVerbatimStringType(nint ctx, byte* buf, nuint len, byte* ext)
        {
            Context(ctx)?.WriteVerbatim(new ReadOnlySpan<byte>(buf, checked((int)len)), CStr(ext));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithNull(nint ctx)
        {
            Context(ctx)?.WriteNull();
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithBool(nint ctx, int value)
        {
            Context(ctx)?.WriteBool(value != 0);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithDouble(nint ctx, double value)
        {
            Context(ctx)?.WriteDouble(value);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int Host_ReplyDouble(nint ctx, double value)
        {
            Context(ctx)?.WriteDouble(value);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithBigNumber(nint ctx, byte* digits, nuint len)
        {
            Context(ctx)?.WriteBigNumber(new ReadOnlySpan<byte>(digits, checked((int)len)));
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ReplyWithCallReply(nint ctx, NativeReply* reply)
        {
            if (reply == null)
                return ERR;
            Context(ctx)?.WriteRaw(new ReadOnlySpan<byte>(reply->Proto, checked((int)reply->ProtoLen)));
            return OK;
        }

        #endregion

        #region Logging

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void Host_Log(nint ctx, byte* level, byte* message, nuint len)
        {
            var context = Context(ctx);
            LogMessage(LoggerOf(context), context?.Module.Name ?? NativeModuleHost.LoadingModule?.Name, CStr(level), new ReadOnlySpan<byte>(message, checked((int)len)));
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void Host_LogIo(nint io, byte* level, byte* message, nuint len)
        {
            var moduleIo = NativeModuleIO.FromPointer(io);
            LogMessage(moduleIo?.Type.Module.Host.Logger, moduleIo?.Type.Module.Name, CStr(level), new ReadOnlySpan<byte>(message, checked((int)len)));
        }

        static void LogMessage(ILogger logger, string module, ReadOnlySpan<byte> level, ReadOnlySpan<byte> message)
        {
            if (logger == null)
                return;

            var logLevel = LogLevel.Information;
            if (level.SequenceEqual("debug"u8))
                logLevel = LogLevel.Debug;
            else if (level.SequenceEqual("verbose"u8))
                logLevel = LogLevel.Trace;
            else if (level.SequenceEqual("warning"u8))
                logLevel = LogLevel.Warning;

            if (logger.IsEnabled(logLevel))
                logger.Log(logLevel, "<{module}> {message}", module ?? "module", Encoding.UTF8.GetString(message));
        }

        #endregion
    }
}
