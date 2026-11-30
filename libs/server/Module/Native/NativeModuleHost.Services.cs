// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// Services the host offers around module code: running a module callback on the module's owner thread, the
    /// module's configuration parameters as seen through CONFIG, and its INFO sections.
    /// </summary>
    internal sealed unsafe partial class NativeModuleHost
    {
        #region Running module code

        /// <summary>
        /// Run module code under the module's execution lock with <paramref name="invocation"/> as its invocation
        /// (null: no keyspace access), then finish what a command frame finishes: post-notification jobs and the
        /// values the code held for writing.
        /// </summary>
        internal void RunBody(NativeModule module, DynamicInvocation invocation, NativeModuleContext context, Action<NativeModuleContext> body)
        {
            context.Invocation = invocation;
            Monitor.Enter(module.ExecutionLock);
            var previous = module.EnterActive(invocation, context);
            try
            {
                body(context);
                context.RunPostNotificationJobs();
                NativeModuleApi.FinishWrites(context, context.ReleaseWriteHeld());
            }
            finally
            {
                module.ExitActive(previous);
                _ = context.ReleaseWriteHeld();
                Monitor.Exit(module.ExecutionLock);
            }
        }

        string RunCallbackOnOwner(NativeModule module, string name, RespServerSession session, Action<NativeModuleContext> body)
        {
            if (module.Unloaded)
                return "module is unloaded";

            return RunInInvocation(session, name, module.Group, invocation =>
            {
                var context = module.RentContext();
                try
                {
                    RunBody(module, invocation, context, body);
                }
                finally
                {
                    module.ReturnContext(context);
                }
            });
        }

        /// <summary>
        /// Queue module code to run on the module's owner thread, inside an invocation of its own (so it has the
        /// keyspace access of a command). Callbacks run in the order they were posted, interleaved in that order with
        /// the module's commands. Returns false if the module or the server is going away.
        /// </summary>
        internal bool PostCallback(NativeModule module, string name, Action<NativeModuleContext> body)
        {
            if (disposed || module.Unloaded)
                return false;

            var group = module.Group;
            if (group == null)
            {
                // During OnLoad the module has no owner thread yet: the callback runs once it is published.
                lock (module.Timers)
                {
                    if (module.Group == null)
                    {
                        (module.PendingPosts ??= []).Add((name, body));
                        return true;
                    }
                }
                group = module.Group;
            }

            try
            {
                var session = group.Owner.GetOrCreateDetachedSession(storeWrapper);
                var item = new DynamicWorkItem();
                item.Reset(_ =>
                {
                    var failure = RunCallbackOnOwner(module, name, session, body);
                    if (failure != null)
                        Logger?.LogWarning("{name} callback of module {module} failed: {failure}", name, module.Name, failure);
                }, null, session.DynamicRuntime);
                item.Detached = true;
                return group.Owner.Enqueue(item);
            }
            catch (Exception ex)
            {
                Logger?.LogError(ex, "Failed to schedule a {name} callback of module {module}", name, module.Name);
                return false;
            }
        }

        /// <summary>The callbacks posted during OnLoad run now that the module has its owner thread.</summary>
        void FlushPendingPosts(NativeModule module)
        {
            List<(string Name, Action<NativeModuleContext> Body)> pending;
            lock (module.Timers)
            {
                pending = module.PendingPosts;
                module.PendingPosts = null;
            }
            if (pending == null)
                return;
            foreach (var (name, body) in pending)
                _ = PostCallback(module, name, body);
        }

        /// <summary>
        /// Run module code on the module's owner thread and wait for it. Called from a session thread (CONFIG, INFO,
        /// a command filter). On the owner thread itself, and while the module is still loading, the code runs inline.
        /// Returns the failure, or null.
        /// </summary>
        internal string RunCallback(NativeModule module, string name, Action<NativeModuleContext> body)
        {
            if (disposed || module.Unloaded)
                return "module is unloaded";

            var group = module.Group;
            if (group == null || ReferenceEquals(DynamicOwner.Current, group.Owner) || module.IsActiveThread)
            {
                var context = module.RentContext();
                try
                {
                    RunBody(module, null, context, body);
                    return null;
                }
                catch (Exception ex)
                {
                    return ex.Message;
                }
                finally
                {
                    module.ReturnContext(context);
                }
            }

            // The calling thread holds the module's run lock for an EXEC: the module's thread runs only that holder's
            // hops until the transaction ends, so the callback is sent as one (it runs without an invocation of its own).
            var holder = DynamicInvocation.ThreadRunLockHolder;
            if (holder != null && group.Owner.IsHeldBy(holder))
            {
                try
                {
                    group.Owner.Hop(holder, _ =>
                    {
                        var context = module.RentContext();
                        try
                        {
                            RunBody(module, null, context, body);
                        }
                        finally
                        {
                            module.ReturnContext(context);
                        }
                    }, null);
                    return null;
                }
                catch (Exception ex)
                {
                    return ex.Message;
                }
            }

            var session = group.Owner.GetOrCreateDetachedSession(storeWrapper);
            string failure = null;
            var item = new DynamicWorkItem();
            item.Reset(_ => failure = RunCallbackOnOwner(module, name, session, body), null, session.DynamicRuntime);
            if (!group.Owner.Enqueue(item))
                return "server is shutting down";

            // A caller that is itself an owner thread keeps serving its own group while it waits.
            item.Wait();
            return failure ?? item.Error?.SourceException.Message;
        }

        #endregion

        #region Configuration parameters

        /// <summary>Values given for module parameters before their module loads (--module-config, MODULE LOADEX CONFIG).</summary>
        readonly Dictionary<string, string> pendingConfigs = new(StringComparer.OrdinalIgnoreCase);

        internal void AddPendingConfig(string fullName, string value)
        {
            lock (sync)
                pendingConfigs[fullName] = value;
        }

        internal bool TryTakePendingConfig(string fullName, out string value)
        {
            lock (sync)
                return pendingConfigs.Remove(fullName, out value);
        }

        NativeModuleConfig FindConfig(ReadOnlySpan<byte> fullName)
        {
            var separator = fullName.IndexOf((byte)'.');
            if (separator <= 0)
                return null;

            var name = Encoding.ASCII.GetString(fullName);
            lock (sync)
            {
                foreach (var module in modules)
                {
                    if (module.Configs.Count == 0 || name.Length <= module.Name.Length || name[module.Name.Length] != '.' ||
                        !name.StartsWith(module.Name, StringComparison.OrdinalIgnoreCase))
                        continue;
                    var shortName = name[(module.Name.Length + 1)..];
                    foreach (var config in module.Configs)
                    {
                        if (string.Equals(config.Name, shortName, StringComparison.OrdinalIgnoreCase))
                            return config;
                    }
                }
            }
            return null;
        }

        /// <summary>Whether <paramref name="fullName"/> ("module.parameter") names a parameter of a loaded module.</summary>
        internal bool IsModuleConfig(ReadOnlySpan<byte> fullName) => FindConfig(fullName) != null;

        /// <summary>The module parameters whose full name matches <paramref name="pattern"/> (a glob), with their current values.</summary>
        internal void GetConfigs(ReadOnlySpan<byte> pattern, List<(string Name, string Value)> results)
        {
            List<NativeModuleConfig> matches = null;
            lock (sync)
            {
                foreach (var module in modules)
                {
                    foreach (var config in module.Configs)
                    {
                        if ((config.Flags & Vm.ConfigHidden) != 0 && pattern.IndexOfAny((byte)'*', (byte)'?', (byte)'[') >= 0)
                            continue;
                        if (GlobMatches(pattern, Encoding.ASCII.GetBytes(config.FullName)))
                            (matches ??= []).Add(config);
                    }
                }
            }

            if (matches == null)
                return;

            foreach (var config in matches)
            {
                if (results.Exists(r => string.Equals(r.Name, config.FullName, StringComparison.OrdinalIgnoreCase)))
                    continue;
                string value = null;
                var captured = config;
                var failure = RunCallback(config.Module, "MODULE.CONFIG", _ => value = ReadConfig(captured));
                if (failure != null)
                    Logger?.LogWarning("Reading configuration {name} failed: {failure}", config.FullName, failure);
                results.Add((config.FullName, value ?? string.Empty));
            }
        }

        static bool GlobMatches(ReadOnlySpan<byte> pattern, ReadOnlySpan<byte> value)
        {
            fixed (byte* p = pattern, v = value)
                return GlobUtils.Match(p, pattern.Length, v, value.Length, ignoreCase: true);
        }

        /// <summary>The current value of a parameter, formatted as CONFIG GET shows it. Runs module code.</summary>
        internal static string ReadConfig(NativeModuleConfig config)
        {
            if (config.GetFn == 0)
                return string.Empty;

            fixed (byte* name = Encoding.UTF8.GetBytes(config.Name + "\0"))
            {
                switch (config.Kind)
                {
                    case 'b':
                        return ((delegate* unmanaged[Cdecl]<byte*, nint, int>)config.GetFn)(name, config.PrivData) != 0 ? "yes" : "no";
                    case 'n':
                        return ((delegate* unmanaged[Cdecl]<byte*, nint, long>)config.GetFn)(name, config.PrivData).ToString(CultureInfo.InvariantCulture);
                    case 's':
                        var s = ((delegate* unmanaged[Cdecl]<byte*, nint, NativeString*>)config.GetFn)(name, config.PrivData);
                        return s == null ? string.Empty : Encoding.UTF8.GetString(s->Span);
                    default:
                        var value = ((delegate* unmanaged[Cdecl]<byte*, nint, int>)config.GetFn)(name, config.PrivData);
                        return FormatEnum(config, value);
                }
            }
        }

        static string FormatEnum(NativeModuleConfig config, int value)
        {
            if (config.EnumNames == null)
                return value.ToString(CultureInfo.InvariantCulture);

            if ((config.Flags & Vm.ConfigBitFlags) != 0)
            {
                var names = new List<string>();
                var remaining = value;
                for (var i = 0; i < config.EnumNames.Length; i++)
                {
                    var bits = config.EnumValues[i];
                    if (bits == 0 ? value == 0 : (value & bits) == bits)
                    {
                        names.Add(config.EnumNames[i]);
                        remaining &= ~bits;
                    }
                }
                if (remaining == 0 && names.Count > 0)
                    return string.Join(' ', names);
                return value.ToString(CultureInfo.InvariantCulture);
            }

            for (var i = 0; i < config.EnumNames.Length; i++)
            {
                if (config.EnumValues[i] == value)
                    return config.EnumNames[i];
            }
            return value.ToString(CultureInfo.InvariantCulture);
        }

        /// <summary>
        /// Convert <paramref name="text"/> to the parameter's type and hand it to the module's set callback.
        /// Runs module code. Returns the error, or null.
        /// </summary>
        internal static string WriteConfig(NativeModuleConfig config, string text)
        {
            if (config.SetFn == 0)
                return null;

            nint err = 0;
            int result;
            fixed (byte* name = Encoding.UTF8.GetBytes(config.Name + "\0"))
            {
                switch (config.Kind)
                {
                    case 'b':
                        int flag;
                        if (text.Equals("yes", StringComparison.OrdinalIgnoreCase))
                            flag = 1;
                        else if (text.Equals("no", StringComparison.OrdinalIgnoreCase))
                            flag = 0;
                        else
                            return "argument must be 'yes' or 'no'";
                        result = ((delegate* unmanaged[Cdecl]<byte*, int, nint, nint*, int>)config.SetFn)(name, flag, config.PrivData, &err);
                        break;

                    case 'n':
                        long number;
                        if ((config.Flags & Vm.ConfigMemory) != 0)
                        {
                            if (!TryParseMemory(text, out number))
                                return "argument must be a memory value";
                        }
                        else if (!long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out number))
                            return "argument couldn't be parsed into an integer";
                        if (number < config.Min || number > config.Max)
                            return $"argument must be between {config.Min} and {config.Max} inclusive";
                        result = ((delegate* unmanaged[Cdecl]<byte*, long, nint, nint*, int>)config.SetFn)(name, number, config.PrivData, &err);
                        break;

                    case 's':
                        var value = NativeString.Create(Encoding.UTF8.GetBytes(text));
                        result = ((delegate* unmanaged[Cdecl]<byte*, NativeString*, nint, nint*, int>)config.SetFn)(name, value, config.PrivData, &err);
                        NativeString.Release(value);
                        break;

                    default:
                        if (!TryParseEnum(config, text, out var enumValue))
                            return config.EnumNames == null ? "argument is not valid" : $"argument(s) must be one of the following: {string.Join(", ", config.EnumNames)}";
                        result = ((delegate* unmanaged[Cdecl]<byte*, int, nint, nint*, int>)config.SetFn)(name, enumValue, config.PrivData, &err);
                        break;
                }
            }

            string message = null;
            if (err != 0)
            {
                message = Encoding.UTF8.GetString(((NativeString*)err)->Span);
                NativeString.Release((NativeString*)err);
            }
            return result == Vm.OK ? null : (message ?? "the module refused the value");
        }

        static bool TryParseEnum(NativeModuleConfig config, string text, out int value)
        {
            value = 0;
            if (config.EnumNames == null)
                return int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out value);

            if ((config.Flags & Vm.ConfigBitFlags) != 0)
            {
                foreach (var part in text.Split(' ', StringSplitOptions.RemoveEmptyEntries))
                {
                    var index = Array.FindIndex(config.EnumNames, n => n.Equals(part, StringComparison.OrdinalIgnoreCase));
                    if (index < 0)
                        return false;
                    value |= config.EnumValues[index];
                }
                return true;
            }

            var found = Array.FindIndex(config.EnumNames, n => n.Equals(text, StringComparison.OrdinalIgnoreCase));
            if (found < 0)
                return false;
            value = config.EnumValues[found];
            return true;
        }

        static bool TryParseMemory(string text, out long bytes)
        {
            bytes = 0;
            var t = text.Trim().ToLowerInvariant();
            long multiplier = 1;
            (string Suffix, long Multiplier)[] units =
            [
                ("kb", 1024L), ("mb", 1024L * 1024), ("gb", 1024L * 1024 * 1024),
                ("k", 1000L), ("m", 1000L * 1000), ("g", 1000L * 1000 * 1000), ("b", 1L),
            ];
            foreach (var (suffix, unit) in units)
            {
                if (t.EndsWith(suffix, StringComparison.Ordinal))
                {
                    multiplier = unit;
                    t = t[..^suffix.Length];
                    break;
                }
            }
            if (!long.TryParse(t, NumberStyles.Integer, CultureInfo.InvariantCulture, out var number) || number < 0)
                return false;
            bytes = number * multiplier;
            return true;
        }

        /// <summary>Run the distinct apply callbacks of <paramref name="configs"/>. Runs module code. Returns the error, or null.</summary>
        internal static string ApplyConfigs(NativeModuleContext context, IEnumerable<NativeModuleConfig> configs)
        {
            var applied = new HashSet<(nint, nint)>();
            foreach (var config in configs)
            {
                if (config.ApplyFn == 0 || !applied.Add((config.ApplyFn, config.PrivData)))
                    continue;

                nint err = 0;
                var result = ((delegate* unmanaged[Cdecl]<nint, nint, nint*, int>)config.ApplyFn)(context.Pointer, config.PrivData, &err);
                string message = null;
                if (err != 0)
                {
                    message = Encoding.UTF8.GetString(((NativeString*)err)->Span);
                    NativeString.Release((NativeString*)err);
                }
                if (result != Vm.OK)
                    return message ?? $"the module could not apply '{config.FullName}'";
            }
            return null;
        }

        /// <summary>
        /// CONFIG SET of module parameters: every value is set, then the apply callbacks run; if anything fails the
        /// values already set are restored. Returns the error (without the ERR prefix), or null.
        /// </summary>
        internal string SetConfigs(List<(byte[] Name, string Value)> sets)
        {
            var resolved = new List<(NativeModuleConfig Config, string Value)>();
            foreach (var (name, value) in sets)
            {
                var config = FindConfig(name);
                if (config == null)
                    return $"Unknown option or number of arguments for CONFIG SET - '{Encoding.ASCII.GetString(name)}'";
                if ((config.Flags & Vm.ConfigImmutable) != 0)
                    return $"CONFIG SET failed (possibly related to argument '{config.FullName}') - can't set immutable config";
                if (resolved.Exists(r => ReferenceEquals(r.Config, config)))
                    return $"CONFIG SET failed (possibly related to argument '{config.FullName}') - duplicate parameter";
                resolved.Add((config, value));
            }

            // Parameters of one module are set and applied together on that module's thread
            foreach (var group in resolved.GroupBy(r => r.Config.Module))
            {
                var module = group.Key;
                var items = group.ToList();
                string error = null;

                var failure = RunCallback(module, "MODULE.CONFIG", context =>
                {
                    var previous = new List<(NativeModuleConfig Config, string Value)>();
                    foreach (var (config, value) in items)
                    {
                        var old = ReadConfig(config);
                        var problem = WriteConfig(config, value);
                        if (problem != null)
                        {
                            error = $"CONFIG SET failed (possibly related to argument '{config.FullName}') - {problem}";
                            break;
                        }
                        previous.Add((config, old));
                    }

                    if (error == null)
                    {
                        var problem = ApplyConfigs(context, items.Select(i => i.Config));
                        if (problem != null)
                            error = $"CONFIG SET failed - {problem}";
                    }

                    if (error != null)
                    {
                        // Restore what was set, newest first
                        for (var i = previous.Count - 1; i >= 0; i--)
                            _ = WriteConfig(previous[i].Config, previous[i].Value);
                    }
                });

                if (failure != null)
                    return $"CONFIG SET failed - {failure}";
                if (error != null)
                    return error;
            }

            FireConfigChange(resolved.Select(r => r.Config.FullName).ToArray());
            return null;
        }

        #endregion

        #region INFO

        /// <summary>Whether <paramref name="section"/> names a section a loaded module could produce ("module" or "module_section").</summary>
        internal bool IsInfoSection(string section)
        {
            lock (sync)
            {
                foreach (var module in modules)
                {
                    if (module.InfoCallback == 0)
                        continue;
                    if (section.Equals(module.Name, StringComparison.OrdinalIgnoreCase) ||
                        (section.Length > module.Name.Length && section[module.Name.Length] == '_' && section.StartsWith(module.Name, StringComparison.OrdinalIgnoreCase)))
                        return true;
                }
            }
            return false;
        }

        /// <summary>
        /// The INFO text the loaded modules produce: every section (<paramref name="sections"/> null), or the requested
        /// ones. Each module's callback runs on its owner thread.
        /// </summary>
        internal string CollectInfo(HashSet<string> sections, bool forCrashReport = false)
        {
            NativeModule[] snapshot;
            lock (sync)
                snapshot = [.. modules.Where(m => m.InfoCallback != 0)];
            if (snapshot.Length == 0)
                return string.Empty;

            var result = new StringBuilder();
            foreach (var module in snapshot)
            {
                var info = new NativeModuleInfo(module, sections);
                try
                {
                    var failure = RunCallback(module, "MODULE.INFO", _ =>
                        ((delegate* unmanaged[Cdecl]<nint, int, void>)module.InfoCallback)(info.Pointer, forCrashReport ? 1 : 0));
                    if (failure != null)
                        Logger?.LogWarning("INFO callback of module {module} failed: {failure}", module.Name, failure);
                    info.Finish();
                    _ = result.Append(info.Text);
                }
                finally
                {
                    info.Dispose();
                }
            }
            return result.ToString();
        }

        #endregion
    }

    /// <summary>The <c>ValkeyModuleInfoCtx</c> a module's INFO callback writes its sections and fields to.</summary>
    internal sealed class NativeModuleInfo : IDisposable
    {
        readonly NativeModule module;
        readonly HashSet<string> requested;
        readonly StringBuilder text = new();
        GCHandle handle;
        bool inSection;
        bool inDict;
        bool dictHasFields;

        public NativeModuleInfo(NativeModule module, HashSet<string> requested)
        {
            this.module = module;
            this.requested = requested;
            handle = GCHandle.Alloc(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeModuleInfo FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleInfo;

        public StringBuilder Text => text;

        public bool AddSection(string name)
        {
            EndDict();
            var full = string.IsNullOrEmpty(name) ? module.Name : module.Name + "_" + name;
            // A section is wanted when it was asked for by its full name or through the module's name
            if (requested != null && !requested.Contains(full) && !requested.Contains(module.Name))
            {
                inSection = false;
                return false;
            }

            if (text.Length > 0)
                _ = text.Append("\r\n");
            _ = text.Append("# ").Append(full).Append("\r\n");
            inSection = true;
            return true;
        }

        public bool AddField(string field, string value)
        {
            if (!inSection)
                return false;

            if (inDict)
            {
                if (dictHasFields)
                    _ = text.Append(',');
                _ = text.Append(Sanitize(field)).Append('=').Append(Sanitize(value));
                dictHasFields = true;
                return true;
            }

            _ = text.Append(module.Name).Append('_').Append(Sanitize(field)).Append(':').Append(Sanitize(value)).Append("\r\n");
            return true;
        }

        public bool BeginDict(string name)
        {
            if (!inSection)
                return false;
            EndDict();
            _ = text.Append(module.Name).Append('_').Append(Sanitize(name)).Append(':');
            inDict = true;
            dictHasFields = false;
            return true;
        }

        public bool EndDict()
        {
            if (!inDict)
                return false;
            _ = text.Append("\r\n");
            inDict = false;
            return true;
        }

        public void Finish() => _ = EndDict();

        // A field cannot break the line structure of the INFO text
        static string Sanitize(string s)
            => s == null ? string.Empty : s.Replace('\r', ' ').Replace('\n', ' ');

        public void Dispose()
        {
            if (handle.IsAllocated)
                handle.Free();
        }
    }
}