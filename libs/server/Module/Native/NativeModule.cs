// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Garnet.common;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// A command (or subcommand) registered by a native module with <c>ValkeyModule_CreateCommand</c>.
    /// </summary>
    internal sealed class NativeModuleCommand
    {
        public readonly NativeModule Module;
        public readonly string Name;
        public readonly byte[] NameBytes;

        /// <summary>The full name as the module declared it ("parent|sub" for a subcommand), NUL-terminated, in native memory.</summary>
        public readonly nint DeclaredName;
        public readonly nint Function;
        public readonly string Flags;
        public readonly int FirstKey;
        public readonly int LastKey;
        public readonly int KeyStep;
        public readonly bool ReadOnly;
        public readonly bool IsWrite;
        public readonly NativeModuleCommand Parent;
        public Dictionary<string, NativeModuleCommand> SubCommands;
        public long Calls;

        // Metadata given with SetCommandInfo and SetCommandACLCategories
        public bool InfoSet;
        public int InfoArity;
        public RespCommandKeySpecification[] InfoKeySpecs;
        public string Summary;
        public string Complexity;
        public string Since;
        public string Tips;
        public RespAclCategories AclCategories;
        public string AclCategoryNames;

        /// <summary>Other flags of the command, as the module declared them.</summary>
        public readonly bool DenyOom;
        public readonly bool Admin;
        public readonly bool NoScript;
        public readonly bool PubSub;
        public readonly bool Fast;
        public readonly bool NoMulti;
        public readonly bool AllowBusy;
        public readonly bool GetKeysApi;

        readonly GCHandle handle;

        public unsafe NativeModuleCommand(NativeModule module, string name, string declaredName, nint function, string flags, int firstKey, int lastKey, int keyStep, NativeModuleCommand parent = null)
        {
            Module = module;
            Name = name;
            NameBytes = Encoding.ASCII.GetBytes(name);
            var declared = Encoding.UTF8.GetBytes(declaredName);
            var native = (byte*)NativeMemory.Alloc((nuint)declared.Length + 1);
            declared.CopyTo(new Span<byte>(native, declared.Length));
            native[declared.Length] = 0;
            DeclaredName = (nint)native;
            Function = function;
            Flags = flags ?? string.Empty;
            FirstKey = firstKey;
            LastKey = lastKey;
            KeyStep = keyStep;
            Parent = parent;
            foreach (var flag in Flags.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                if (flag.Equals("readonly", StringComparison.OrdinalIgnoreCase))
                    ReadOnly = true;
                else if (flag.Equals("write", StringComparison.OrdinalIgnoreCase))
                    IsWrite = true;
                else if (flag.Equals("deny-oom", StringComparison.OrdinalIgnoreCase))
                    DenyOom = true;
                else if (flag.Equals("admin", StringComparison.OrdinalIgnoreCase))
                    Admin = true;
                else if (flag.Equals("noscript", StringComparison.OrdinalIgnoreCase) || flag.Equals("deny-script", StringComparison.OrdinalIgnoreCase))
                    NoScript = true;
                else if (flag.Equals("pubsub", StringComparison.OrdinalIgnoreCase))
                    PubSub = true;
                else if (flag.Equals("fast", StringComparison.OrdinalIgnoreCase))
                    Fast = true;
                else if (flag.Equals("no-multi", StringComparison.OrdinalIgnoreCase))
                    NoMulti = true;
                else if (flag.Equals("allow-busy", StringComparison.OrdinalIgnoreCase))
                    AllowBusy = true;
                else if (flag.Equals("getkeys-api", StringComparison.OrdinalIgnoreCase))
                    GetKeysApi = true;
            }
            handle = GCHandle.Alloc(this);
        }

        /// <summary>The <c>ValkeyModuleCommand*</c> handed to the module.</summary>
        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeModuleCommand FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleCommand;

        /// <summary>
        /// Command info for the dynamic procedure registry: the arity and key specifications given with SetCommandInfo,
        /// otherwise an unknown arity (the module checks it) and the keys of first/last/step.
        /// </summary>
        public RespCommandsInfo ToCommandInfo()
        {
            RespCommandKeySpecification[] keySpecs = InfoKeySpecs;
            if (keySpecs == null && FirstKey > 0)
            {
                // (first, last, step) as in Valkey: last is absolute, or negative to count from the end.
                var lastRelative = LastKey < 0 ? LastKey : Math.Max(0, LastKey - FirstKey);
                keySpecs =
                [
                    new RespCommandKeySpecification
                    {
                        BeginSearch = new BeginSearchIndex(FirstKey),
                        FindKeys = new FindKeysRange(lastRelative, Math.Max(1, KeyStep), 0),
                        Flags = ReadOnly ? KeySpecificationFlags.RO | KeySpecificationFlags.Access : KeySpecificationFlags.RW | KeySpecificationFlags.Update,
                    }
                ];
            }

            var flags = RespCommandFlags.Module;
            if (ReadOnly)
                flags |= RespCommandFlags.ReadOnly;
            if (IsWrite)
                flags |= RespCommandFlags.Write;
            if (DenyOom)
                flags |= RespCommandFlags.DenyOom;
            if (Admin)
                flags |= RespCommandFlags.Admin;
            if (NoScript)
                flags |= RespCommandFlags.NoScript;
            if (PubSub)
                flags |= RespCommandFlags.PubSub;
            if (Fast)
                flags |= RespCommandFlags.Fast;
            if (NoMulti)
                flags |= RespCommandFlags.NoMulti;

            // A command with subcommands is a container: the subcommands carry the arity and the keys.
            return new RespCommandsInfo
            {
                Name = Name,
                Arity = SubCommands != null ? 0 : InfoArity,
                Flags = flags,
                AclCategories = RespAclCategories.Custom | AclCategories | (ReadOnly ? RespAclCategories.Read : RespAclCategories.Write),
                KeySpecifications = keySpecs,
                Tips = string.IsNullOrEmpty(Tips) ? null : Tips.Split(' ', StringSplitOptions.RemoveEmptyEntries),
            };
        }

        /// <summary>Documentation for COMMAND DOCS, when the module supplied any.</summary>
        public RespCommandDocs ToCommandDocs()
        {
            if (Summary == null && Complexity == null)
                return null;
            return new RespCommandDocs
            {
                Command = RespCommand.CustomDynamicProc,
                Name = Name,
                Summary = Summary,
                Complexity = Complexity,
                Group = RespCommandGroup.Module,
            };
        }
    }

    /// <summary>
    /// A data type registered by a native module with <c>ValkeyModule_CreateDataType</c>.
    /// </summary>
    internal sealed unsafe class NativeModuleType
    {
        public readonly NativeModule Module;
        public readonly string Name;
        public readonly int Encver;
        public readonly NativeTypeMethods Methods;

        readonly GCHandle handle;

        public NativeModuleType(NativeModule module, string name, int encver, NativeTypeMethods methods)
        {
            Module = module;
            Name = name;
            Encver = encver;
            Methods = methods;
            handle = GCHandle.Alloc(this);
        }

        /// <summary>The <c>ValkeyModuleType*</c> handed to the module.</summary>
        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeModuleType FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleType;

        /// <summary>Serialize a value with the type's rdb_save callback. The caller holds the module's execution lock.</summary>
        public byte[] Save(nint value)
        {
            if (Methods.RdbSave == 0)
                return [];
            var io = new NativeModuleIO(this, null);
            try
            {
                ((delegate* unmanaged[Cdecl]<nint, nint, void>)Methods.RdbSave)(io.Pointer, value);
                return io.ToArray();
            }
            finally
            {
                io.Dispose();
            }
        }

        /// <summary>Deserialize a value with the type's rdb_load callback; returns 0 on failure.</summary>
        public nint Load(byte[] bytes, int encver)
        {
            if (Methods.RdbLoad == 0)
                return 0;
            var io = new NativeModuleIO(this, bytes);
            try
            {
                var value = ((delegate* unmanaged[Cdecl]<nint, int, nint>)Methods.RdbLoad)(io.Pointer, encver);
                return io.Error ? 0 : value;
            }
            finally
            {
                io.Dispose();
            }
        }

        public void Free(nint value)
        {
            if (value != 0 && Methods.Free != 0)
                ((delegate* unmanaged[Cdecl]<nint, void>)Methods.Free)(value);
        }

        public long MemUsage(nint value)
        {
            if (value == 0)
                return 0;
            if (Methods.MemUsage != 0)
                return (long)((delegate* unmanaged[Cdecl]<nint, nuint>)Methods.MemUsage)(value);
            if (Methods.MemUsage2 == 0)
                return 0;

            // The newer form is also told the key the value is stored under and how many elements to sample (0: all).
            // Garnet measures a value where its key is not known, so the name it hands out is empty.
            using var optContext = new NativeModuleKeyOptContext();
            return (long)((delegate* unmanaged[Cdecl]<nint, nint, nuint, nuint>)Methods.MemUsage2)(optContext.Pointer, value, 0);
        }
    }

    /// <summary>
    /// The <c>ValkeyModuleIO</c> a type's rdb_save / rdb_load / aux callbacks write to and read from. Each field is
    /// tagged so that a load that does not mirror the save is reported as an IO error rather than misread.
    /// </summary>
    internal sealed unsafe class NativeModuleIO : IDisposable
    {
        const byte TagUnsigned = (byte)'U';
        const byte TagSigned = (byte)'S';
        const byte TagDouble = (byte)'D';
        const byte TagFloat = (byte)'F';
        const byte TagBuffer = (byte)'B';

        public readonly NativeModuleType Type;
        public NativeModuleContext Context;
        public NativeString* KeyName;
        public bool Error;
        public long BytesWritten => writer?.Length ?? 0;

        readonly MemoryStream writer;
        readonly byte[] input;
        int position;
        GCHandle handle;

        public NativeModuleIO(NativeModuleType type, byte[] input)
        {
            Type = type;
            this.input = input;
            if (input == null)
                writer = new MemoryStream();
            handle = GCHandle.Alloc(this);

            // The context GetContextFromIO hands out: it serves logging and resolving the module, not the keyspace
            Context = type.Module.RentContext();
            previousCallbackModule = NativeModuleHost.CallbackModule;
            NativeModuleHost.CallbackModule = type.Module;
        }

        readonly NativeModule previousCallbackModule;

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeModuleIO FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleIO;

        public byte[] ToArray() => writer.ToArray();

        public void SaveUnsigned(ulong value)
        {
            if (writer == null) { Error = true; return; }
            writer.WriteByte(TagUnsigned);
            Span<byte> buffer = stackalloc byte[8];
            BitConverter.TryWriteBytes(buffer, value);
            writer.Write(buffer);
        }

        public void SaveSigned(long value)
        {
            if (writer == null) { Error = true; return; }
            writer.WriteByte(TagSigned);
            Span<byte> buffer = stackalloc byte[8];
            BitConverter.TryWriteBytes(buffer, value);
            writer.Write(buffer);
        }

        public void SaveDouble(double value)
        {
            if (writer == null) { Error = true; return; }
            writer.WriteByte(TagDouble);
            Span<byte> buffer = stackalloc byte[8];
            BitConverter.TryWriteBytes(buffer, value);
            writer.Write(buffer);
        }

        public void SaveFloat(float value)
        {
            if (writer == null) { Error = true; return; }
            writer.WriteByte(TagFloat);
            Span<byte> buffer = stackalloc byte[4];
            BitConverter.TryWriteBytes(buffer, value);
            writer.Write(buffer);
        }

        public void SaveBuffer(ReadOnlySpan<byte> data)
        {
            if (writer == null) { Error = true; return; }
            writer.WriteByte(TagBuffer);
            Span<byte> buffer = stackalloc byte[4];
            BitConverter.TryWriteBytes(buffer, data.Length);
            writer.Write(buffer);
            writer.Write(data);
        }

        bool Expect(byte tag, int size)
        {
            if (Error || input == null || position + 1 + size > input.Length || input[position] != tag)
            {
                Error = true;
                return false;
            }
            position++;
            return true;
        }

        public ulong LoadUnsigned()
        {
            if (!Expect(TagUnsigned, 8)) return 0;
            var value = BitConverter.ToUInt64(input, position);
            position += 8;
            return value;
        }

        public long LoadSigned()
        {
            if (!Expect(TagSigned, 8)) return 0;
            var value = BitConverter.ToInt64(input, position);
            position += 8;
            return value;
        }

        public double LoadDouble()
        {
            if (!Expect(TagDouble, 8)) return 0;
            var value = BitConverter.ToDouble(input, position);
            position += 8;
            return value;
        }

        public float LoadFloat()
        {
            if (!Expect(TagFloat, 4)) return 0;
            var value = BitConverter.ToSingle(input, position);
            position += 4;
            return value;
        }

        public bool TryLoadBuffer(out ReadOnlySpan<byte> data)
        {
            data = default;
            if (!Expect(TagBuffer, 4)) return false;
            var length = BitConverter.ToInt32(input, position);
            position += 4;
            if (length < 0 || position + length > input.Length)
            {
                Error = true;
                return false;
            }
            data = input.AsSpan(position, length);
            position += length;
            return true;
        }

        public void Dispose()
        {
            NativeModuleHost.CallbackModule = previousCallbackModule;
            if (Context != null)
            {
                Type.Module.ReturnContext(Context);
                Context = null;
            }
            if (handle.IsAllocated)
                handle.Free();
            writer?.Dispose();
        }
    }

    /// <summary>
    /// A loaded native module: its commands, data types and the affinity group whose owner thread plays the role of
    /// the server main thread for it.
    /// </summary>
    internal sealed unsafe class NativeModule
    {
        public readonly NativeModuleHost Host;
        public readonly string Path;
        /// <summary>The arguments the module was loaded with, or those it last reported (UpdateRuntimeArgs).</summary>
        public volatile string[] Args;
        public nint LibraryHandle;
        public string Name;
        public int Version;
        public int ApiVersion;
        public int Options;
        public bool Loaded;
        public volatile bool Unloaded;
        public bool ConfigsLoaded;
        public DynamicGroup Group;
        public nint OnUnload;

        public readonly List<NativeModuleCommand> Commands = [];
        public readonly List<NativeModuleType> Types = [];
        public readonly List<NativeModuleConfig> Configs = [];
        public readonly Dictionary<long, NativeModuleTimer> Timers = [];
        public nint InfoCallback;
        public long NextTimerId;

        /// <summary>The invocation the module's code currently runs in (under the execution lock), or null.</summary>
        public DynamicInvocation ActiveInvocation;

        /// <summary>Callbacks queued before the module's group exists (during OnLoad); they run once it is published.</summary>
        public List<(string Name, Action<NativeModuleContext> Body)> PendingPosts;

        /// <summary>Keyspace event subscriptions: the event classes and the callback.</summary>
        public volatile (int Types, nint Callback)[] KeyspaceSubscriptions = [];

        /// <summary>Server event subscriptions by event id.</summary>
        public readonly Dictionary<ulong, nint> ServerEvents = [];

        /// <summary>Cluster message receivers by message type.</summary>
        public readonly Dictionary<byte, nint> ClusterReceivers = [];

        /// <summary>Command filters registered by the module.</summary>
        public volatile NativeModuleFilter[] Filters = [];

        /// <summary>Clients this module currently blocks.</summary>
        public readonly HashSet<NativeBlockedClient> BlockedClients = [];

        /// <summary>Thread-safe contexts the module holds.</summary>
        public int ThreadSafeContexts;

        /// <summary>Shared APIs of other modules this module resolved (they cannot be unloaded while it is loaded).</summary>
        public readonly HashSet<NativeModule> Using = [];

        /// <summary>ACL categories the module added.</summary>
        public readonly List<string> AclCategories = [];

        /// <summary>The cron-loop timer, when the module subscribed to the cron event.</summary>
        public Timer CronTimer;
        public int CronPending;

        /// <summary>The context of the frame the module's code currently runs in (under the execution lock), or null.</summary>
        public NativeModuleContext ActiveContext;

        /// <summary>
        /// Managed id of the thread that is running the module's code (a command, a callback, a locked thread-safe
        /// section), or 0. It stays set while that code is inside a host call, during which the execution lock is released.
        /// </summary>
        public volatile int ActiveThread;

        /// <summary>Whether the calling thread is the one currently running this module's code.</summary>
        public bool IsActiveThread => ActiveThread == Environment.CurrentManagedThreadId;

        /// <summary>What <see cref="EnterActive"/> replaced, to be given back to <see cref="ExitActive"/>.</summary>
        public readonly struct ActiveState
        {
            public readonly DynamicInvocation Invocation;
            public readonly NativeModuleContext Context;
            public readonly int Thread;

            public ActiveState(DynamicInvocation invocation, NativeModuleContext context, int thread)
            {
                Invocation = invocation;
                Context = context;
                Thread = thread;
            }
        }

        /// <summary>The calling thread, which holds the execution lock, starts running the module's code in a frame.</summary>
        public ActiveState EnterActive(DynamicInvocation invocation, NativeModuleContext context)
        {
            var previous = new ActiveState(ActiveInvocation, ActiveContext, ActiveThread);
            ActiveInvocation = invocation ?? ActiveInvocation;
            ActiveContext = context;
            ActiveThread = Environment.CurrentManagedThreadId;
            return previous;
        }

        public void ExitActive(ActiveState previous)
        {
            ActiveInvocation = previous.Invocation;
            ActiveContext = previous.Context;
            ActiveThread = previous.Thread;
        }

        /// <summary>The internal procedure a thread-safe context's locked section runs as.</summary>
        public DynamicProcedureDescriptor ManualDescriptor;

        /// <summary>The dynamic procedures the module's commands were published as.</summary>
        public readonly List<DynamicProcedureDescriptor> Descriptors = [];

        /// <summary>Names of the shared APIs the module exported.</summary>
        public readonly List<string> SharedApis = [];

        /// <summary>Modules that resolved a shared API of this one.</summary>
        public readonly HashSet<NativeModule> UsedBy = [];

        /// <summary>
        /// Held while the module's native code runs (a command, a timer, a type callback), and released around host
        /// calls that enter the store. A thread that needs to call a type callback off the owner thread (a flush
        /// serializing a value) takes it, so it never runs concurrently with the module's own code.
        /// </summary>
        public readonly object ExecutionLock = new();

        // Contexts are reused; nesting (a command of this module called from within another) takes a fresh one.
        readonly Stack<NativeModuleContext> contextPool = new();

        public NativeModule(NativeModuleHost host, string path, string[] args)
        {
            Host = host;
            Path = path;
            Args = args;
        }

        public string GroupName => "module:" + Name;

        public NativeModuleContext RentContext()
        {
            lock (contextPool)
            {
                if (contextPool.Count > 0)
                    return contextPool.Pop();
            }
            return new NativeModuleContext(this);
        }

        public void ReturnContext(NativeModuleContext context)
        {
            context.Reset();
            lock (contextPool)
                contextPool.Push(context);
        }

        /// <summary>Find a command by name, or a subcommand by "parent|sub".</summary>
        public NativeModuleCommand FindCommand(string name)
        {
            if (name == null)
                return null;

            var separator = name.IndexOf('|');
            var parentName = separator < 0 ? name : name[..separator];
            foreach (var command in Commands)
            {
                if (!string.Equals(command.Name, parentName, StringComparison.OrdinalIgnoreCase))
                    continue;
                if (separator < 0)
                    return command;
                NativeModuleCommand sub = null;
                _ = command.SubCommands?.TryGetValue(name[(separator + 1)..].ToUpperInvariant(), out sub);
                return sub;
            }
            return null;
        }

        public NativeModuleType FindType(string name)
        {
            foreach (var type in Types)
            {
                if (type.Name == name)
                    return type;
            }
            return null;
        }

        /// <summary>
        /// Run a free callback on the module's owner thread (frees come from the garbage collector's finalizer thread).
        /// </summary>
        public void EnqueueFree(NativeModuleType type, nint value, long pressure)
        {
            if (Unloaded || Group == null)
                return;

            var item = new DynamicWorkItem();
            item.Reset(_ =>
            {
                if (Unloaded)
                    return;
                lock (ExecutionLock)
                    type.Free(value);
                if (pressure > 0)
                    GC.RemoveMemoryPressure(pressure);
            }, null, item);
            item.Detached = true;
            _ = Group.Owner.Enqueue(item);
        }
    }

    /// <summary>A configuration parameter registered by a module (RegisterBoolConfig and friends).</summary>
    internal sealed class NativeModuleConfig
    {
        public NativeModule Module;
        public string Name;
        public char Kind;            // 'b', 'n', 's', 'e'
        public uint Flags;
        public long DefaultNumber;
        public string DefaultString;
        public long Min = long.MinValue;
        public long Max = long.MaxValue;

        /// <summary>The name under which CONFIG addresses the parameter: "module.name".</summary>
        public string FullName => Module.Name + "." + Name;
        public nint GetFn;
        public nint SetFn;
        public nint ApplyFn;
        public nint PrivData;
        public string[] EnumNames;
        public int[] EnumValues;
    }

    /// <summary>A timer created with <c>ValkeyModule_CreateTimer</c>.</summary>
    internal sealed class NativeModuleTimer
    {
        public long Id;
        public nint Callback;
        public nint Data;
        public long DueTicks;
        public Timer Timer;
        public bool Stopped;
    }

    /// <summary>
    /// The state of a native module that is saved with every checkpoint: the output of its data types' aux_save
    /// callbacks. Registered as the state of the module's affinity group, so it is saved on the module's owner thread
    /// while no command of the module runs, at exactly the checkpoint's version.
    /// </summary>
    internal sealed unsafe class NativeModuleGroupState : IDynamicGroupState
    {
        readonly NativeModule module;

        public NativeModuleGroupState(NativeModule module)
        {
            this.module = module;
        }

        public void Save(Stream stream)
        {
            using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
            var records = new List<(string Name, int Encver, int When, byte[] Bytes)>();

            lock (module.ExecutionLock)
            {
                // The aux callbacks run on the module's thread, as its code
                var previousActive = module.EnterActive(null, null);
                try
                {
                    SaveAux(records);
                }
                finally
                {
                    module.ExitActive(previousActive);
                }
            }

            writer.Write(records.Count);
            foreach (var (name, encver, when, bytes) in records)
            {
                writer.Write(name);
                writer.Write(encver);
                writer.Write(when);
                writer.Write(bytes.Length);
                writer.Write(bytes);
            }
        }

        void SaveAux(List<(string Name, int Encver, int When, byte[] Bytes)> records)
        {
            {
                foreach (var type in module.Types)
                {
                    var save = type.Methods.AuxSave2 != 0 ? type.Methods.AuxSave2 : type.Methods.AuxSave;
                    if (save == 0)
                        continue;

                    foreach (var when in (ReadOnlySpan<int>)[Vm.AuxBeforeRdb, Vm.AuxAfterRdb])
                    {
                        if ((type.Methods.AuxSaveTriggers & when) == 0)
                            continue;

                        var io = new NativeModuleIO(type, null);
                        try
                        {
                            ((delegate* unmanaged[Cdecl]<nint, int, void>)save)(io.Pointer, when);

                            // aux_save2 saves nothing when the callback wrote nothing
                            if (type.Methods.AuxSave2 != 0 && io.BytesWritten == 0)
                                continue;
                            records.Add((type.Name, type.Encver, when, io.ToArray()));
                        }
                        finally
                        {
                            io.Dispose();
                        }
                    }
                }
            }
        }

        public void Load(Stream stream)
        {
            using var reader = new BinaryReader(stream, Encoding.UTF8, leaveOpen: true);
            var count = reader.ReadInt32();
            var records = new List<(string Name, int Encver, int When, byte[] Bytes)>(count);
            for (var i = 0; i < count; i++)
            {
                var name = reader.ReadString();
                var encver = reader.ReadInt32();
                var when = reader.ReadInt32();
                var bytes = reader.ReadBytes(reader.ReadInt32());
                records.Add((name, encver, when, bytes));
            }

            if (records.Count == 0)
                return;

            // aux_load runs on the module's thread inside an invocation: a module may read the keys that were just
            // loaded (an index that re-reads the keys it covered). The caller holds the group's run lock for the
            // runtime of the owner's session, which is the session the invocation runs on.
            Exception failure = null;
            var host = module.Host;
            var session = module.Group.Owner.GetOrCreateDetachedSession(host.StoreWrapper);
            var invocationFailure = host.RunInInvocation(session, "MODULE.AUXLOAD", module.Group, invocation =>
            {
                Monitor.Enter(module.ExecutionLock);
                try
                {
                    foreach (var (name, encver, when, bytes) in records)
                    {
                        var type = module.FindType(name);
                        if (type == null || type.Methods.AuxLoad == 0)
                        {
                            host.Logger?.LogWarning("Discarding aux data of module type {type}: not registered by module {module}", name, module.Name);
                            continue;
                        }

                        var io = new NativeModuleIO(type, bytes);
                        io.Context.Invocation = invocation;
                        var previousActive = module.EnterActive(invocation, io.Context);
                        try
                        {
                            var result = ((delegate* unmanaged[Cdecl]<nint, int, int, int>)type.Methods.AuxLoad)(io.Pointer, encver, when);
                            io.Context.RunPostNotificationJobs();
                            NativeModuleApi.FinishWrites(io.Context, io.Context.ReleaseWriteHeld());
                            if (result != Vm.OK || io.Error)
                            {
                                failure = new GarnetException($"Module {module.Name} failed to load aux data of type {name}");
                                return;
                            }
                        }
                        finally
                        {
                            module.ExitActive(previousActive);
                            _ = io.Context.ReleaseWriteHeld();
                            io.Dispose();
                        }
                    }
                }
                finally
                {
                    Monitor.Exit(module.ExecutionLock);
                }
            });

            if (failure != null)
                throw failure;
            if (invocationFailure != null)
                throw new GarnetException($"Module {module.Name} failed to load its aux data: {invocationFailure}");
        }
    }

    /// <summary>
    /// An internal procedure whose body is a managed callback: used to run module code that is not a command (OnLoad,
    /// a timer callback) inside an invocation, so that it has the keyspace access of a command.
    /// </summary>
    internal sealed class NativeCallbackProcedure : CustomDynamicProcedure
    {
        readonly Action<DynamicInvocation> body;

        public NativeCallbackProcedure(Action<DynamicInvocation> body)
        {
            this.body = body;
        }

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            body(ctx.Invocation);
            return true;
        }
    }

    /// <summary>
    /// The dynamic procedure behind every native module command: an affine procedure of the module's group whose body
    /// is the module's native command function.
    /// </summary>
    internal sealed class NativeCommandProcedure : CustomDynamicProcedure
    {
        readonly NativeModuleCommand command;

        public NativeCommandProcedure(NativeModuleCommand command)
        {
            this.command = command;
        }

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
            => command.Module.Host.ExecuteCommand(command, ctx.Invocation, ref input, ref output);
    }
}