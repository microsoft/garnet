// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// The file descriptor event loop offered to modules (<c>ValkeyModule_EventLoopAdd</c> / <c>EventLoopDel</c>).
    /// Valkey runs such callbacks from its own event loop, on the main thread. Here one thread of the process waits
    /// in poll() for the registered descriptors (descriptor numbers are process-wide, and the two calls carry no
    /// module context), and a descriptor that is ready has its callback queued on the thread of the module that
    /// registered it. A descriptor is not waited for again until that callback has run, so a descriptor that stays
    /// ready keeps calling back, as in Valkey, without flooding the module's queue.
    /// </summary>
    internal static unsafe class NativeModuleEventLoop
    {
        public const int Readable = 1;
        public const int Writable = 2;

        const short PollIn = 0x1, PollOut = 0x4, PollErr = 0x8, PollHup = 0x10, PollNval = 0x20;

        [StructLayout(LayoutKind.Sequential)]
        struct PollFd
        {
            public int Fd;
            public short Events;
            public short Revents;
        }

        sealed class Registration
        {
            public int Fd;
            public NativeModule Module;
            public nint ReadCallback, ReadData, WriteCallback, WriteData;

            /// <summary>The events whose callback is queued on the module's thread and has not run yet.</summary>
            public int Pending;
        }

        static readonly object sync = new();
        static readonly Dictionary<int, Registration> registrations = [];
        static delegate* unmanaged[Cdecl]<PollFd*, nuint, int, int> poll;
        static delegate* unmanaged[Cdecl]<int, void> wakeSignal;
        static delegate* unmanaged[Cdecl]<int, void> wakeDrain;
        static int wakeFd = -1;
        static Thread thread;

        /// <summary>
        /// Watch a descriptor for the events of <paramref name="mask"/> on behalf of <paramref name="module"/>,
        /// replacing the callback already registered for an event.
        /// </summary>
        public static bool Add(NativeModule module, nint shim, int fd, int mask, nint callback, nint userData)
        {
            lock (sync)
            {
                if (!EnsureStartedLocked(shim))
                    return false;

                if (!registrations.TryGetValue(fd, out var registration) || !ReferenceEquals(registration.Module, module))
                {
                    registration = new Registration { Fd = fd, Module = module };
                    registrations[fd] = registration;
                }

                if ((mask & Readable) != 0)
                {
                    registration.ReadCallback = callback;
                    registration.ReadData = userData;
                }
                if ((mask & Writable) != 0)
                {
                    registration.WriteCallback = callback;
                    registration.WriteData = userData;
                }
            }

            Wake();
            return true;
        }

        /// <summary>Stop watching a descriptor for the events of <paramref name="mask"/>.</summary>
        public static void Remove(int fd, int mask)
        {
            lock (sync)
            {
                if (!registrations.TryGetValue(fd, out var registration))
                    return;

                if ((mask & Readable) != 0)
                {
                    registration.ReadCallback = 0;
                    registration.ReadData = 0;
                }
                if ((mask & Writable) != 0)
                {
                    registration.WriteCallback = 0;
                    registration.WriteData = 0;
                }
                if (registration.ReadCallback == 0 && registration.WriteCallback == 0)
                    _ = registrations.Remove(fd);
            }

            Wake();
        }

        /// <summary>Forget every descriptor a module registered (it is being unloaded).</summary>
        public static void RemoveModule(NativeModule module)
        {
            lock (sync)
            {
                if (registrations.Count == 0)
                    return;

                List<int> owned = null;
                foreach (var registration in registrations.Values)
                {
                    if (ReferenceEquals(registration.Module, module))
                        (owned ??= []).Add(registration.Fd);
                }
                if (owned == null)
                    return;
                foreach (var fd in owned)
                    _ = registrations.Remove(fd);
            }

            Wake();
        }

        static bool EnsureStartedLocked(nint shim)
        {
            if (thread != null)
                return true;
            if (shim == 0)
                return false;

            poll = (delegate* unmanaged[Cdecl]<PollFd*, nuint, int, int>)NativeLibrary.GetExport(shim, "gms_poll");
            wakeSignal = (delegate* unmanaged[Cdecl]<int, void>)NativeLibrary.GetExport(shim, "gms_wake_signal");
            wakeDrain = (delegate* unmanaged[Cdecl]<int, void>)NativeLibrary.GetExport(shim, "gms_wake_drain");
            var fd = ((delegate* unmanaged[Cdecl]<int>)NativeLibrary.GetExport(shim, "gms_wake_create"))();
            if (fd < 0)
                return false;

            wakeFd = fd;
            thread = new Thread(Run) { IsBackground = true, Name = "garnet-module-eventloop" };
            thread.Start();
            return true;
        }

        static void Wake()
        {
            var fd = wakeFd;
            if (fd >= 0)
                wakeSignal(fd);
        }

        static void Run()
        {
            var fds = new PollFd[16];
            var polled = new Registration[16];

            while (true)
            {
                int count;
                lock (sync)
                {
                    if (fds.Length < registrations.Count + 1)
                    {
                        fds = new PollFd[(registrations.Count + 1) * 2];
                        polled = new Registration[fds.Length];
                    }

                    fds[0] = new PollFd { Fd = wakeFd, Events = PollIn };
                    count = 1;
                    foreach (var registration in registrations.Values)
                    {
                        short events = 0;
                        if (registration.ReadCallback != 0 && (registration.Pending & Readable) == 0)
                            events |= PollIn;
                        if (registration.WriteCallback != 0 && (registration.Pending & Writable) == 0)
                            events |= PollOut;
                        if (events == 0)
                            continue;

                        polled[count] = registration;
                        fds[count++] = new PollFd { Fd = registration.Fd, Events = events };
                    }
                }

                int ready;
                fixed (PollFd* p = fds)
                    ready = poll(p, (nuint)count, -1);
                if (ready <= 0)
                {
                    // Interrupted (or failed): look again, without spinning on a failure that persists
                    if (ready < 0)
                        _ = Thread.Yield();
                    continue;
                }

                if (fds[0].Revents != 0)
                    wakeDrain(wakeFd);

                for (var i = 1; i < count; i++)
                {
                    var revents = fds[i].Revents;
                    var registration = polled[i];
                    polled[i] = null;
                    if (revents == 0)
                        continue;

                    var fire = 0;
                    lock (sync)
                    {
                        if (!registrations.TryGetValue(registration.Fd, out var current) || !ReferenceEquals(current, registration))
                            continue;

                        if ((revents & PollNval) != 0)
                        {
                            // Closed without being removed: nothing can become ready on it any more
                            _ = registrations.Remove(registration.Fd);
                            continue;
                        }

                        // An error or a hang-up is reported to both callbacks, which find out by reading or writing
                        var broken = (revents & (PollErr | PollHup)) != 0;
                        if (registration.ReadCallback != 0 && (registration.Pending & Readable) == 0 && ((revents & PollIn) != 0 || broken))
                            fire |= Readable;
                        if (registration.WriteCallback != 0 && (registration.Pending & Writable) == 0 && ((revents & PollOut) != 0 || broken))
                            fire |= Writable;
                        registration.Pending |= fire;
                    }

                    if (fire != 0)
                        Dispatch(registration, fire);
                }
            }
        }

        static void Dispatch(Registration registration, int fire)
        {
            var module = registration.Module;
            var posted = module.Host.PostCallback(module, "MODULE.EVENTLOOP", _ =>
            {
                try
                {
                    if ((fire & Readable) != 0)
                        Invoke(registration, Readable);
                    if ((fire & Writable) != 0)
                        Invoke(registration, Writable);
                }
                finally
                {
                    lock (sync)
                        registration.Pending &= ~fire;
                    Wake();
                }
            });

            if (posted)
                return;

            // The module is gone (unloaded, or the server is stopping): so are its descriptors
            lock (sync)
            {
                if (registrations.TryGetValue(registration.Fd, out var current) && ReferenceEquals(current, registration))
                    _ = registrations.Remove(registration.Fd);
            }
        }

        /// <summary>On the module's thread: call back, unless the event was removed while the call was queued.</summary>
        static void Invoke(Registration registration, int mask)
        {
            nint callback, data;
            lock (sync)
            {
                if (!registrations.TryGetValue(registration.Fd, out var current) || !ReferenceEquals(current, registration))
                    return;
                (callback, data) = mask == Readable
                    ? (registration.ReadCallback, registration.ReadData)
                    : (registration.WriteCallback, registration.WriteData);
            }

            if (callback != 0)
                ((delegate* unmanaged[Cdecl]<int, nint, int, void>)callback)(registration.Fd, data, mask);
        }
    }

    /// <summary>
    /// Module API: the file descriptor event loop.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        /// <summary>
        /// Call <paramref name="function"/> on the module's main thread whenever <paramref name="fd"/> is readable or
        /// writable (<paramref name="mask"/>), until the event is removed. Callable from any thread.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int EventLoopAdd(int fd, int mask, nint function, nint userData)
        {
            if (fd < 0)
            {
                NativeModuleHost.SetErrno(Vm.ERANGE);
                return ERR;
            }

            if (function == 0 || mask == 0 || (mask & ~(NativeModuleEventLoop.Readable | NativeModuleEventLoop.Writable)) != 0)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            var module = NativeModuleHost.ResolveCurrentModule(function);
            if (module == null || module.Unloaded)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            return NativeModuleEventLoop.Add(module, NativeModuleHost.ShimHandle, fd, mask, function, userData) ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int EventLoopDel(int fd, int mask)
        {
            if (fd < 0)
            {
                NativeModuleHost.SetErrno(Vm.ERANGE);
                return ERR;
            }

            if (mask == 0 || (mask & ~(NativeModuleEventLoop.Readable | NativeModuleEventLoop.Writable)) != 0)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            NativeModuleEventLoop.Remove(fd, mask);
            return OK;
        }
    }
}