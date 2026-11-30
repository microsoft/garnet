// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Garnet.common;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// Hosts native modules written against the Valkey module API (<c>valkeymodule.h</c>).
    /// </summary>
    /// <remarks>
    /// <para>A module command is a dynamic procedure with a native body: an affine procedure of the module's own
    /// affinity group, so everything the module runs executes on one owner thread, one command at a time, as on
    /// Valkey's main thread. Keys are locked through the invocation's ledger: the keys a command declares
    /// (first/last/step) before its body runs, and any other key when the module opens it.</para>
    /// <para>The API itself is implemented in managed code (<see cref="NativeModuleApi"/>); a small native shim
    /// supplies the variadic entry points, the allocator and stubs for API names that Garnet does not implement.</para>
    /// </remarks>
    internal sealed unsafe partial class NativeModuleHost : IDisposable
    {
        /// <summary>How long a thread serializing a module value waits for a command frame that holds it for writing.</summary>
        internal const int SerializeWaitTimeoutMs = 5000;

        const string ShimFileName = "libgarnet_module_shim.so";
        const int ShimAbiVersion = 3;

        /// <summary>The Valkey version the host reports to modules (they gate features on it).</summary>
        internal const string ReportedValkeyVersion = "9.1.0";
        internal const int ReportedValkeyVersionNumber = (9 << 16) | (1 << 8);

        // Process-wide state: the shim and the API table are stateless and shared by every host in the process.
        static readonly object processLock = new();
        static nint shimHandle;
        static delegate* unmanaged[Cdecl]<byte*, nint> shimApi;
        static delegate* unmanaged[Cdecl]<int, nint> shimStub;
        static delegate* unmanaged[Cdecl]<int, void> shimSetErrno;
        static delegate* unmanaged[Cdecl]<nint, byte*> shimImageOf;

        // Every module loaded in the process, across hosts (a module image is loaded at most once per process)
        static readonly List<NativeModule> processModules = [];
        static Dictionary<string, nint> apiTable;
        static readonly HashSet<string> loadedImages = new(StringComparer.Ordinal);

        /// <summary>The GetApi function every module context starts with.</summary>
        internal static nint GetApiPointer;

        /// <summary>The host whose module is running OnLoad on this thread (for API calls that carry no context).</summary>
        [ThreadStatic]
        internal static NativeModuleHost LoadingHost;

        [ThreadStatic]
        internal static NativeModule LoadingModule;

        readonly StoreWrapper storeWrapper;
        readonly List<NativeModule> modules = [];
        readonly Dictionary<string, NativeModuleType> types = new(StringComparer.Ordinal);
        readonly Dictionary<string, nint> sharedApis = new(StringComparer.Ordinal);
        readonly object sync = new();
        readonly object hostSessionLock = new();
        RespServerSession hostSession;
        static int loadCounter;
        bool disposed;

        internal ILogger Logger { get; }

        internal StoreWrapper StoreWrapper => storeWrapper;

        internal bool IsDisposed => disposed;

        /// <summary>
        /// The module an API call that carries no context belongs to: the module whose image contains
        /// <paramref name="callback"/>, else the module whose code the calling thread is running, else the only
        /// module loaded.
        /// </summary>
        internal static NativeModule ResolveCurrentModule(nint callback)
        {
            if (callback != 0 && shimImageOf != null)
            {
                var image = shimImageOf(callback);
                if (image != null)
                {
                    var path = Marshal.PtrToStringUTF8((nint)image);
                    lock (processLock)
                    {
                        foreach (var module in processModules)
                        {
                            if (string.Equals(module.Path, path, StringComparison.Ordinal) || string.Equals(System.IO.Path.GetFileName(module.Path), System.IO.Path.GetFileName(path), StringComparison.Ordinal))
                                return module;
                        }
                    }
                }
            }

            var loading = LoadingModule;
            if (loading != null)
                return loading;

            lock (processLock)
            {
                foreach (var module in processModules)
                {
                    if (module.IsActiveThread)
                        return module;
                }
                return processModules.Count == 1 ? processModules[0] : null;
            }
        }

        NativeModuleHost(StoreWrapper storeWrapper, ILogger logger)
        {
            this.storeWrapper = storeWrapper;
            Logger = logger;
        }

        /// <summary>
        /// Create the host: load the shim, build the API table and register the object type that holds module values.
        /// </summary>
        public static NativeModuleHost Create(StoreWrapper storeWrapper, ILogger logger)
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                throw new GarnetException("Native modules are supported on Linux only");
            if (storeWrapper.serverOptions.AofPhysicalSublogCount > 1 || storeWrapper.serverOptions.AofReplayTaskCount > 1)
                throw new GarnetException("Native modules require a single AOF sublog and a single replay task");

            EnsureShim(storeWrapper.serverOptions.NativeModuleShimPath, logger);

            var host = new NativeModuleHost(storeWrapper, logger);
            storeWrapper.customCommandManager.RegisterNativeModuleObjectType(new NativeModuleValueFactory(host), new NativeModuleTouchFunctions());
            return host;
        }

        static void EnsureShim(string configuredPath, ILogger logger)
        {
            lock (processLock)
            {
                if (shimHandle != 0)
                    return;

                var candidates = new List<string>();
                if (!string.IsNullOrEmpty(configuredPath))
                    candidates.Add(configuredPath);
                candidates.Add(Path.Combine(AppContext.BaseDirectory, ShimFileName));
                var assemblyDirectory = Path.GetDirectoryName(typeof(NativeModuleHost).Assembly.Location);
                if (!string.IsNullOrEmpty(assemblyDirectory))
                    candidates.Add(Path.Combine(assemblyDirectory, ShimFileName));

                var path = candidates.FirstOrDefault(File.Exists)
                    ?? throw new GarnetException($"Native module shim '{ShimFileName}' not found (looked in: {string.Join(", ", candidates)}). Build libs/native/garnet-module-shim or set --native-module-shim-path.");

                var handle = NativeLibrary.Load(path);
                var abi = (delegate* unmanaged[Cdecl]<int>)NativeLibrary.GetExport(handle, "gms_abi_version");
                if (abi() != ShimAbiVersion)
                {
                    NativeLibrary.Free(handle);
                    throw new GarnetException($"Native module shim '{path}' has ABI version {abi()}, expected {ShimAbiVersion}");
                }

                shimApi = (delegate* unmanaged[Cdecl]<byte*, nint>)NativeLibrary.GetExport(handle, "gms_api");
                shimStub = (delegate* unmanaged[Cdecl]<int, nint>)NativeLibrary.GetExport(handle, "gms_stub");
                shimSetErrno = (delegate* unmanaged[Cdecl]<int, void>)NativeLibrary.GetExport(handle, "gms_set_errno");
                shimImageOf = (delegate* unmanaged[Cdecl]<nint, byte*>)NativeLibrary.GetExport(handle, "gms_image_of");

                var hostCallbacks = NativeModuleApi.GetShimCallbacks();
                fixed (nint* callbacks = hostCallbacks)
                    ((delegate* unmanaged[Cdecl]<nint*, void>)NativeLibrary.GetExport(handle, "gms_init"))(callbacks);

                // API table: a stub for every name of the registry, overridden by the managed implementations and
                // then by the shim's own (allocator, variadic and long double entry points).
                var table = new Dictionary<string, nint>(StringComparer.Ordinal);
                foreach (var (name, stubKind) in NativeModuleApiRegistry.Names)
                    table[name] = shimStub(stubKind);

                var implemented = 0;
                foreach (var (name, function) in NativeModuleApi.GetImplementations())
                {
                    table[name] = function;
                    implemented++;
                }

                Span<byte> nameBuffer = stackalloc byte[128];
                foreach (var name in table.Keys.ToArray())
                {
                    var length = Encoding.ASCII.GetBytes(name, nameBuffer);
                    nameBuffer[length] = 0;
                    fixed (byte* namePtr = nameBuffer)
                    {
                        var function = shimApi(namePtr);
                        if (function != 0)
                        {
                            table[name] = function;
                            implemented++;
                        }
                    }
                }

                // ReplyWithCustomErrorFormat is declared by the header but not part of every registry version
                fixed (byte* namePtr = "ReplyWithCustomErrorFormat\0"u8)
                {
                    var function = shimApi(namePtr);
                    if (function != 0)
                        table["ReplyWithCustomErrorFormat"] = function;
                }

                apiTable = table;
                GetApiPointer = (nint)(delegate* unmanaged[Cdecl]<byte*, nint*, int>)&GetApi;
                shimHandle = handle;
                logger?.LogInformation("Native module shim loaded from {path}; {implemented} of {total} module API names implemented", path, implemented, table.Count);
            }
        }

        /// <summary>Number of API names that resolve, and how many of them have an implementation (for diagnostics and tests).</summary>
        internal static (int Total, int Stubs) ApiCoverage()
        {
            var stubs = new HashSet<nint>();
            for (var kind = 0; kind <= 4; kind++)
                stubs.Add(shimStub(kind));
            return (apiTable.Count, apiTable.Values.Count(stubs.Contains));
        }

        internal static void SetErrno(int value)
        {
            if (shimSetErrno != null)
                shimSetErrno(value);
        }

        /// <summary>
        /// <c>int GetApi(const char *name, void *target)</c>: resolves both the <c>ValkeyModule_</c> and the legacy
        /// <c>RedisModule_</c> prefix to the same functions. Names outside the registry fail, as in Valkey.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        static int GetApi(byte* name, nint* target)
        {
            var span = MemoryMarshal.CreateReadOnlySpanFromNullTerminated(name);
            if (span.StartsWith("ValkeyModule_"u8))
                span = span["ValkeyModule_".Length..];
            else if (span.StartsWith("RedisModule_"u8))
                span = span["RedisModule_".Length..];
            else
                return Vm.ERR;

            Span<char> chars = stackalloc char[128];
            if (span.Length > chars.Length)
                return Vm.ERR;
            var length = Encoding.ASCII.GetChars(span, chars);

            if (!apiTable.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(chars[..length], out var function))
                return Vm.ERR;

            *target = function;
            return Vm.OK;
        }

        internal IReadOnlyList<NativeModule> Modules
        {
            get
            {
                lock (sync)
                    return [.. modules];
            }
        }

        internal NativeModuleType FindType(string name)
        {
            lock (sync)
                return types.TryGetValue(name, out var type) ? type : null;
        }

        internal bool IsModuleNameBusy(string name)
        {
            lock (sync)
                return modules.Any(m => string.Equals(m.Name, name, StringComparison.OrdinalIgnoreCase));
        }

        internal bool TryExportSharedApi(string name, nint function)
        {
            lock (sync)
                return sharedApis.TryAdd(name, function);
        }

        internal nint GetSharedApi(string name)
        {
            lock (sync)
                return sharedApis.TryGetValue(name, out var function) ? function : 0;
        }

        internal bool TryRegisterType(NativeModuleType type)
        {
            lock (sync)
                return types.TryAdd(type.Name, type);
        }

        /// <summary>
        /// Load a module: map the image, run its OnLoad (which registers commands and types) and, if that succeeds,
        /// publish its commands as dynamic procedures of the module's affinity group.
        /// </summary>
        public bool TryLoad(string path, string[] args, out string error)
        {
            error = null;
            args ??= [];

            string fullPath;
            try
            {
                fullPath = Path.GetFullPath(path);
            }
            catch (Exception ex)
            {
                error = $"ERR Error loading the extension: {ex.Message}";
                return false;
            }

            if (!File.Exists(fullPath))
            {
                error = "ERR Error loading the extension. Please check the server logs.";
                Logger?.LogError("Native module file {path} does not exist", fullPath);
                return false;
            }

            // A mapped image has one set of globals: it is loaded at most once per process.
            lock (processLock)
            {
                if (!loadedImages.Add(fullPath))
                {
                    error = "ERR Error loading the extension: the module image is already loaded in this process";
                    return false;
                }
            }

            var module = new NativeModule(this, fullPath, args);
            NativeModuleContext context = null;
            DynamicGroup group = null;
            var published = false;
            try
            {
                module.LibraryHandle = NativeLibrary.Load(fullPath);

                if (!NativeLibrary.TryGetExport(module.LibraryHandle, "ValkeyModule_OnLoad", out var onLoad) &&
                    !NativeLibrary.TryGetExport(module.LibraryHandle, "RedisModule_OnLoad", out onLoad))
                {
                    error = "ERR Error loading the extension: the module exports neither ValkeyModule_OnLoad nor RedisModule_OnLoad";
                    return false;
                }

                if (!NativeLibrary.TryGetExport(module.LibraryHandle, "ValkeyModule_OnUnload", out module.OnUnload))
                    _ = NativeLibrary.TryGetExport(module.LibraryHandle, "RedisModule_OnUnload", out module.OnUnload);

                lock (processLock)
                    processModules.Add(module);

                context = module.RentContext();
                context.IsLoadContext = true;
                context.SetArguments(args);

                // The module's affinity group, and with it the owner thread that is the module's "main thread", exists
                // before OnLoad: OnLoad runs on that thread, like everything else the host calls in the module, so a
                // module may assume that one thread calls it. The group gets its final name once the module has
                // given its own.
                var registry = storeWrapper.customCommandManager.Dynamic;
                group = registry.CreateGroup($"module:{System.IO.Path.GetFileNameWithoutExtension(fullPath)}#{Interlocked.Increment(ref loadCounter)}");
                module.Group = group;

                // OnLoad runs inside an invocation of its own, on the host's session, so that what it does besides
                // registering (a Call, reading a key) works as it does in a command.
                var result = Vm.ERR;
                var loadContext = context;
                lock (hostSessionLock)
                {
                    hostSession ??= DynamicRegistry.CreateDetachedSession(storeWrapper);
                    var session = hostSession;
                    string failure = null;
                    var item = new DynamicWorkItem();
                    item.Reset(_ =>
                    {
                        failure = RunInInvocation(session, "MODULE.ONLOAD", group, invocation =>
                        {
                            loadContext.Invocation = invocation;
                            LoadingHost = this;
                            LoadingModule = module;
                            Monitor.Enter(module.ExecutionLock);
                            var previousActive = module.EnterActive(invocation, loadContext);
                            try
                            {
                                result = ((delegate* unmanaged[Cdecl]<nint, NativeString**, int, int>)onLoad)(loadContext.Pointer, loadContext.Argv, loadContext.Argc);
                            }
                            finally
                            {
                                module.ExitActive(previousActive);
                                Monitor.Exit(module.ExecutionLock);
                                LoadingHost = null;
                                LoadingModule = null;
                                loadContext.Invocation = null;
                            }
                        });
                    }, null, session.DynamicRuntime);

                    if (!group.Owner.Enqueue(item))
                    {
                        error = "ERR Error loading the extension: the server is shutting down";
                        return false;
                    }
                    item.Wait();
                    failure ??= item.Error?.SourceException.Message;
                    if (failure != null)
                        Logger?.LogError("Native module {path}: OnLoad failed: {failure}", fullPath, failure);
                }

                if (result != Vm.OK || string.IsNullOrEmpty(module.Name))
                {
                    error = "ERR Error loading the extension. Please check the server logs.";
                    Logger?.LogError("Native module {path} failed to initialize (OnLoad returned {result})", fullPath, result);
                    return false;
                }

                lock (sync)
                {
                    if (modules.Any(m => string.Equals(m.Name, module.Name, StringComparison.OrdinalIgnoreCase)))
                    {
                        error = $"ERR Error loading the extension: a module named '{module.Name}' is already loaded";
                        return false;
                    }
                }

                if (!registry.TryRenameGroup(group, module.GroupName))
                {
                    error = $"ERR Error loading the extension: the affinity group '{module.GroupName}' is in use";
                    return false;
                }

                if (!TryPublish(module, out error))
                    return false;

                published = true;
                UpdateHooks();
                FlushPendingPosts(module);
                FireModuleChange(module, loaded: true);
                Logger?.LogWarning("Native module '{name}' version {version} loaded from {path} ({commands} commands, {types} data types)",
                    module.Name, module.Version, fullPath, module.Commands.Count, module.Types.Count);
                return true;
            }
            catch (Exception ex)
            {
                Logger?.LogError(ex, "Error loading native module {path}", fullPath);
                error = $"ERR Error loading the extension: {ex.Message}";
                return false;
            }
            finally
            {
                if (context != null)
                    module.ReturnContext(context);

                if (!published)
                {
                    lock (sync)
                    {
                        foreach (var type in module.Types)
                            _ = types.Remove(type.Name);
                    }

                    module.Unloaded = true;
                    ReleaseModuleResources(module);

                    // The group goes away with the module; what OnLoad queued on its thread finds the module unloaded
                    if (group != null)
                    {
                        try
                        {
                            storeWrapper.customCommandManager.Dynamic.RemoveGroup(group);
                        }
                        catch (Exception ex)
                        {
                            Logger?.LogWarning(ex, "Error removing the affinity group of a module that failed to load");
                        }
                    }

                    if (module.LibraryHandle != 0)
                        NativeLibrary.Free(module.LibraryHandle);
                    lock (processLock)
                    {
                        _ = loadedImages.Remove(fullPath);
                        _ = processModules.Remove(module);
                    }
                    UpdateHooks();
                }
            }
        }

        /// <summary>Stop what a module that is going away has running in the host: timers, the cron loop, blocked clients.</summary>
        void ReleaseModuleResources(NativeModule module)
        {
            lock (module.Timers)
            {
                foreach (var timer in module.Timers.Values)
                {
                    timer.Stopped = true;
                    timer.Timer?.Dispose();
                }
                module.Timers.Clear();
            }

            lock (module.ServerEvents)
            {
                module.CronTimer?.Dispose();
                module.CronTimer = null;
                module.ServerEvents.Clear();
            }

            module.KeyspaceSubscriptions = [];
            module.Filters = [];
            RemoveAuthCallbacks(module);

            NativeBlockedClient[] blockedClients;
            lock (module.BlockedClients)
                blockedClients = [.. module.BlockedClients];
            foreach (var blocked in blockedClients)
                blocked.Shutdown();
        }

        bool TryPublish(NativeModule module, out string error)
        {
            error = null;
            var manager = storeWrapper.customCommandManager;
            var registry = manager.Dynamic;

            // Names are validated before anything is registered.
            _ = RespCommandsInfo.TryGetRespCommandNames(out var builtInNames);
            foreach (var command in module.Commands)
            {
                if (registry.TryGet(command.Name, out _) || manager.IsCustomCommandRegistered(command.Name) ||
                    (builtInNames != null && builtInNames.Contains(command.Name.ToUpperInvariant())))
                {
                    error = $"ERR Error loading the extension: command '{command.Name}' is already registered";
                    return false;
                }
            }

            // The module's group is stateful: the aux data of its types is saved with every checkpoint, and the group is
            // quiesced across a checkpoint's version shift, so no command of the module straddles one.
            var groupName = module.GroupName;
            registry.RegisterGroupState(groupName, new NativeModuleGroupState(module), allowAfterStart: true);
            if (!registry.TryGetGroup(groupName, out var registered) || !ReferenceEquals(registered, module.Group))
                throw new GarnetException("Module group was not created");

            foreach (var command in module.Commands)
            {
                var options = new DynamicProcedureOptions
                {
                    Mode = DynamicMode.Affine,
                    AffinityGroup = groupName,
                    ReRunnable = false,
                    Propagation = DynamicPropagation.Verbatim,
                    ExplicitPropagation = true,
                    AllowAfterStart = true,
                };
                var captured = command;
                _ = manager.Register(command.Name, () => new NativeCommandProcedure(captured), options, command.ToCommandInfo(), command.ToCommandDocs());
            }

            module.Loaded = true;
            lock (sync)
                modules.Add(module);
            return true;
        }

        /// <summary>
        /// Run a module command's native function as the body of a dynamic procedure frame, on the module's owner thread.
        /// </summary>
        public bool ExecuteCommand(NativeModuleCommand command, DynamicInvocation invocation, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var module = command.Module;
            if (module.Unloaded)
                throw new GarnetException($"module '{module.Name}' is unloaded");

            var context = module.RentContext();
            try
            {
                context.Invocation = invocation;
                context.Command = command;
                context.RespVersion = invocation.Session.respProtocolVersion;
                context.SetArguments(command.NameBytes, ref input.parseState);
                _ = Interlocked.Increment(ref command.Calls);

                var function = command.Function;
                if (command.SubCommands != null)
                {
                    NativeModuleCommand sub = null;
                    if (context.Argc >= 2)
                        _ = command.SubCommands.TryGetValue(Encoding.ASCII.GetString(context.Argv[1]->Span).ToUpperInvariant(), out sub);
                    if (sub == null)
                    {
                        if (function == 0)
                        {
                            var name = context.Argc >= 2 ? Encoding.ASCII.GetString(context.Argv[1]->Span) : string.Empty;
                            context.WriteError(Encoding.ASCII.GetBytes($"ERR unknown subcommand '{name}'. Try {command.Name} HELP."));
                            CopyReply(context, ref output);
                            return true;
                        }
                    }
                    else
                    {
                        function = sub.Function;
                        context.Command = sub;
                    }
                }

                Monitor.Enter(module.ExecutionLock);
                var previousActive = module.EnterActive(invocation, context);
                try
                {
                    _ = ((delegate* unmanaged[Cdecl]<nint, NativeString**, int, int>)function)(context.Pointer, context.Argv, context.Argc);
                    context.RunPostNotificationJobs();

                    // The frame is over: the values it held for writing are consistent again. Release them, then make
                    // sure each one's record is (still) the mutable one, so that an image flushed mid-frame is superseded.
                    NativeModuleApi.FinishWrites(context, context.ReleaseWriteHeld());
                }
                finally
                {
                    module.ExitActive(previousActive);
                    _ = context.ReleaseWriteHeld();
                    Monitor.Exit(module.ExecutionLock);
                }

                // A failure the module could not be told about faithfully replaces its reply
                if (context.Failure != null)
                {
                    context.Blocked?.Abort();
                    throw context.Failure;
                }

                // The command left its client blocked: the session that runs this invocation waits for the outcome
                // once the invocation (and its locks) has ended.
                var blocked = context.Blocked;
                if (blocked != null && blocked.Session != null && !blocked.IsAborted)
                    invocation.PendingBlock = blocked;

                CopyReply(context, ref output);
                return true;
            }
            finally
            {
                module.ReturnContext(context);
            }
        }

        /// <summary>
        /// Run module code that is not a command inside an invocation of its own on <paramref name="session"/>:
        /// keyed on the calling thread when <paramref name="group"/> is null, otherwise as a frame of the group on its
        /// owner thread (which must be the calling thread, holding the group's run lock for the session's runtime).
        /// Returns the failure, if any.
        /// </summary>
        internal string RunInInvocation(RespServerSession session, string name, DynamicGroup group, Action<DynamicInvocation> body, bool inline = false)
        {
            var descriptor = new DynamicProcedureDescriptor(-1, name, null, group == null ? DynamicMode.Keyed : DynamicMode.Affine, group,
                reRunnable: false, DynamicPropagation.Verbatim, commandInfo: null, registeredAfterStart: false, explicitPropagation: true)
            {
                InternalInstance = new NativeCallbackProcedure(body),
            };

            // inline: the session is a client's own, inside its command processing
            return inline ? session.RunInternalDynamicInline(descriptor) : session.RunInternalDynamic(descriptor);
        }

        #region Timers

        internal long CreateTimer(NativeModule module, long periodMs, nint callback, nint data)
        {
            var timer = new NativeModuleTimer
            {
                Id = Interlocked.Increment(ref module.NextTimerId),
                Callback = callback,
                Data = data,
                DueTicks = Environment.TickCount64 + Math.Max(0, periodMs),
            };

            lock (module.Timers)
                module.Timers[timer.Id] = timer;
            timer.Timer = new Timer(static state =>
            {
                var (host, timerModule, moduleTimer) = ((NativeModuleHost, NativeModule, NativeModuleTimer))state;
                host.FireTimer(timerModule, moduleTimer);
            }, (this, module, timer), Math.Max(0, periodMs), Timeout.Infinite);
            return timer.Id;
        }

        /// <summary>A timer is due: queue its callback on the module's owner thread, where it runs as an invocation.</summary>
        void FireTimer(NativeModule module, NativeModuleTimer timer)
        {
            try
            {
                if (disposed || module.Unloaded || timer.Stopped)
                    return;

                var group = module.Group;
                if (group == null)
                {
                    // Created during OnLoad, which has not finished yet: try again shortly
                    _ = timer.Timer?.Change(10, Timeout.Infinite);
                    return;
                }

                var session = group.Owner.GetOrCreateDetachedSession(storeWrapper);
                var item = new DynamicWorkItem();
                item.Reset(_ => RunTimer(module, timer, session), null, session.DynamicRuntime);
                item.Detached = true;
                _ = group.Owner.Enqueue(item);
            }
            catch (Exception ex)
            {
                Logger?.LogError(ex, "Failed to schedule a timer of module {module}", module.Name);
            }
        }

        void RunTimer(NativeModule module, NativeModuleTimer timer, RespServerSession session)
        {
            lock (module.Timers)
            {
                if (timer.Stopped || !module.Timers.Remove(timer.Id))
                    return;
                timer.Stopped = true;
            }
            timer.Timer?.Dispose();
            if (module.Unloaded)
                return;

            var failure = RunInInvocation(session, "MODULE.TIMER", module.Group, invocation =>
            {
                var context = module.RentContext();
                try
                {
                    RunBody(module, invocation, context, c => ((delegate* unmanaged[Cdecl]<nint, nint, void>)timer.Callback)(c.Pointer, timer.Data));
                }
                finally
                {
                    module.ReturnContext(context);
                }
            });
            if (failure != null)
                Logger?.LogWarning("Timer callback of module {module} failed: {failure}", module.Name, failure);
        }

        internal bool TryStopTimer(NativeModule module, long id, out nint data)
        {
            data = 0;
            NativeModuleTimer timer;
            lock (module.Timers)
            {
                if (!module.Timers.Remove(id, out timer) || timer.Stopped)
                    return false;
                timer.Stopped = true;
            }
            timer.Timer?.Dispose();
            data = timer.Data;
            return true;
        }

        internal static bool TryGetTimer(NativeModule module, long id, out long remainingMs, out nint data)
        {
            lock (module.Timers)
            {
                if (module.Timers.TryGetValue(id, out var timer) && !timer.Stopped)
                {
                    remainingMs = Math.Max(0, timer.DueTicks - Environment.TickCount64);
                    data = timer.Data;
                    return true;
                }
            }
            remainingMs = 0;
            data = 0;
            return false;
        }

        #endregion

        static void CopyReply(NativeModuleContext context, ref MemoryResult<byte> output)
        {
            if (!context.HasReply)
                return;
            var reply = context.Reply;
            output.MemoryOwner = System.Buffers.MemoryPool<byte>.Shared.Rent(reply.Length);
            reply.CopyTo(output.MemoryOwner.Memory.Span);
            output.Length = reply.Length;
        }

        /// <summary>
        /// Load the modules listed by <c>--loadmodule</c>. A failure is fatal: a checkpoint or the AOF may hold the
        /// module's data.
        /// </summary>
        public void LoadStartupModules(IEnumerable<string> specs)
        {
            if (specs == null)
                return;

            foreach (var spec in specs)
            {
                if (string.IsNullOrWhiteSpace(spec))
                    continue;
                if (!ModuleUtils.TryParseModuleSpec(spec, out var path, out var args))
                    throw new GarnetException($"Invalid native module specification: {spec}");
                if (!TryLoad(path, args, out var error))
                    throw new GarnetException($"Failed to load native module '{path}': {error}");
            }
        }

        public void Dispose()
        {
            NativeModule[] toUnload;
            lock (sync)
            {
                if (disposed)
                    return;
                disposed = true;
                toUnload = [.. modules];
                modules.Clear();
                types.Clear();
                sharedApis.Clear();
            }

            try { hostSession?.Dispose(); } catch { }
            hostSession = null;

            // Owner threads have stopped by now (the registry shuts down before the host is disposed), so no module
            // code runs; pending frees are dropped with the images.
            foreach (var module in toUnload)
            {
                module.Unloaded = true;
                ReleaseModuleResources(module);
                lock (processLock)
                    _ = processModules.Remove(module);
                try
                {
                    if (module.LibraryHandle != 0)
                        NativeLibrary.Free(module.LibraryHandle);
                }
                catch (Exception ex)
                {
                    Logger?.LogWarning(ex, "Error unloading native module {name}", module.Name);
                }

                lock (processLock)
                    _ = loadedImages.Remove(module.Path);
            }
        }
    }
}