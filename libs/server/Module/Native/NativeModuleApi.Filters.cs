// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging;

namespace Garnet.server.Module.Native
{
    /// <summary>A command filter registered by a module (<c>ValkeyModule_RegisterCommandFilter</c>).</summary>
    internal sealed class NativeModuleFilter
    {
        /// <summary>The filter is not called for commands the module itself issues through Call.</summary>
        public const int NoSelf = 1 << 0;

        public NativeModule Module;
        public nint Callback;
        public int Flags;
        GCHandle handle;

        public nint Pointer
        {
            get
            {
                if (!handle.IsAllocated)
                    handle = GCHandle.Alloc(this);
                return GCHandle.ToIntPtr(handle);
            }
        }

        public static NativeModuleFilter FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleFilter;

        public void Free()
        {
            if (handle.IsAllocated)
                handle.Free();
        }
    }

    /// <summary>
    /// The <c>ValkeyModuleCommandFilterCtx</c> handed to a filter: the command about to run, as a vector of arguments
    /// (the command name first) that the filter may read and rewrite.
    /// </summary>
    internal sealed unsafe class NativeFilterContext : IDisposable
    {
        public readonly List<nint> Arguments = [];
        public readonly long ClientId;
        public bool Modified;
        GCHandle handle;

        public NativeFilterContext(List<byte[]> arguments, long clientId)
        {
            foreach (var argument in arguments)
                Arguments.Add((nint)NativeString.Create(argument));
            ClientId = clientId;
            handle = GCHandle.Alloc(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public static NativeFilterContext FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeFilterContext;

        public List<byte[]> ToList()
        {
            var result = new List<byte[]>(Arguments.Count);
            foreach (var argument in Arguments)
                result.Add(((NativeString*)argument)->Span.ToArray());
            return result;
        }

        public void Dispose()
        {
            foreach (var argument in Arguments)
                NativeString.Release((NativeString*)argument);
            Arguments.Clear();
            if (handle.IsAllocated)
                handle.Free();
        }
    }

    /// <summary>
    /// Module API: command filters.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        /// <summary>
        /// Register a filter that sees, and may rewrite, every command before it runs: commands from clients, from
        /// scripts and from the module's own Call (unless the NOSELF flag is given).
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint RegisterCommandFilter(nint ctx, nint callback, int flags)
        {
            var context = Context(ctx);
            if (context == null || callback == 0)
                return 0;

            var module = context.Module;
            var filter = new NativeModuleFilter { Module = module, Callback = callback, Flags = flags };
            lock (module.ServerEvents)
                module.Filters = [.. module.Filters, filter];
            module.Host.UpdateHooks();
            return filter.Pointer;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int UnregisterCommandFilter(nint ctx, nint filterPointer)
        {
            var context = Context(ctx);
            var filter = NativeModuleFilter.FromPointer(filterPointer);
            if (context == null || filter == null || !ReferenceEquals(filter.Module, context.Module))
                return ERR;

            var module = context.Module;
            lock (module.ServerEvents)
            {
                if (!module.Filters.Contains(filter))
                    return ERR;
                module.Filters = [.. module.Filters.Where(f => !ReferenceEquals(f, filter))];
            }
            filter.Free();
            module.Host.UpdateHooks();
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CommandFilterArgsCount(nint filterCtx) => NativeFilterContext.FromPointer(filterCtx)?.Arguments.Count ?? 0;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* CommandFilterArgGet(nint filterCtx, int position)
        {
            var filter = NativeFilterContext.FromPointer(filterCtx);
            if (filter == null || position < 0 || position >= filter.Arguments.Count)
                return null;
            return (NativeString*)filter.Arguments[position];
        }

        /// <summary>Insert an argument at a position. The filter context takes the caller's reference to the string.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CommandFilterArgInsert(nint filterCtx, int position, NativeString* argument)
        {
            var filter = NativeFilterContext.FromPointer(filterCtx);
            if (filter == null || argument == null || position < 0 || position > filter.Arguments.Count)
                return ERR;
            filter.Arguments.Insert(position, (nint)argument);
            filter.Modified = true;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CommandFilterArgReplace(nint filterCtx, int position, NativeString* argument)
        {
            var filter = NativeFilterContext.FromPointer(filterCtx);
            if (filter == null || argument == null || position < 0 || position >= filter.Arguments.Count)
                return ERR;
            NativeString.Release((NativeString*)filter.Arguments[position]);
            filter.Arguments[position] = (nint)argument;
            filter.Modified = true;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int CommandFilterArgDelete(nint filterCtx, int position)
        {
            var filter = NativeFilterContext.FromPointer(filterCtx);
            if (filter == null || position < 0 || position >= filter.Arguments.Count)
                return ERR;
            NativeString.Release((NativeString*)filter.Arguments[position]);
            filter.Arguments.RemoveAt(position);
            filter.Modified = true;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong CommandFilterGetClientId(nint filterCtx) => (ulong)(NativeFilterContext.FromPointer(filterCtx)?.ClientId ?? 0);
    }

    internal sealed unsafe partial class NativeModuleHost
    {
        /// <summary>
        /// Run the registered command filters over a command (its arguments, name first). Returns the rewritten
        /// arguments, or null if no filter changed them. Each filter runs on its module's thread; the caller waits.
        /// A command issued by another module's code is not filtered (that module's thread would have to wait for
        /// this one's, and the two could wait for each other).
        /// </summary>
        internal List<byte[]> RunFilters(long clientId, List<byte[]> arguments)
        {
            NativeModule[] snapshot;
            lock (sync)
                snapshot = [.. modules.Where(m => m.Filters.Length > 0)];

            var changed = false;
            foreach (var module in snapshot)
            {
                var onOwnThread = module.IsActiveThread || (module.Group != null && ReferenceEquals(DynamicOwner.Current, module.Group.Owner));
                if (!onOwnThread && DynamicOwner.Current != null)
                    continue;

                foreach (var filter in module.Filters)
                {
                    if ((filter.Flags & NativeModuleFilter.NoSelf) != 0 && onOwnThread)
                        continue;

                    var filterContext = new NativeFilterContext(arguments, clientId);
                    try
                    {
                        var callback = filter.Callback;
                        var failure = RunCallback(module, "MODULE.FILTER", _ => ((delegate* unmanaged[Cdecl]<nint, void>)callback)(filterContext.Pointer));
                        if (failure != null)
                        {
                            Logger?.LogWarning("Command filter of module {module} failed: {failure}", module.Name, failure);
                            continue;
                        }

                        if (filterContext.Modified && filterContext.Arguments.Count > 0)
                        {
                            arguments = filterContext.ToList();
                            changed = true;
                        }
                    }
                    finally
                    {
                        filterContext.Dispose();
                    }
                }
            }

            return changed ? arguments : null;
        }
    }
}