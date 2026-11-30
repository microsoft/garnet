// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// Decides whether a native module file may be mapped into the process. Every check is made before any code of
    /// the module runs (the constructors of a shared object run inside dlopen).
    /// </summary>
    /// <remarks>
    /// <list type="bullet">
    /// <item><b>Location.</b> A module loaded by a client (MODULE LOAD / LOADEX) must lie inside one of the configured
    /// module directories; with none configured such loads are refused. A module loaded at startup is named by the
    /// operator's own configuration: it must lie inside a module directory only when directories are configured.</item>
    /// <item><b>Canonical path.</b> Checks are made on, and the image is mapped from, the real path of the file
    /// (symbolic links resolved), which must be a regular file.</item>
    /// <item><b>Immutability.</b> A module that is subject to the location check, its directory and that directory's
    /// ancestors must not be writable by group or others, and must be owned by root or by a user other than the one the
    /// server runs as (when the server runs as root: by root), so the server's own user cannot change what was checked.</item>
    /// <item><b>Loader environment.</b> LD_PRELOAD, LD_AUDIT and LD_LIBRARY_PATH must not be set.</item>
    /// <item><b>Dependencies.</b> Every shared library the module needs is either a platform library (libc, libm,
    /// libpthread, libdl, librt, libstdc++, libgcc_s, the dynamic loader) or a file next to the module, checked in turn;
    /// run paths may only name the module's own directory.</item>
    /// <item><b>Integrity.</b> A module with a configured SHA-256 pin loads only if its file matches; with pins required,
    /// a module without a pin does not load.</item>
    /// </list>
    /// The immutability, loader-environment and dependency checks can be relaxed for development.
    /// </remarks>
    internal sealed unsafe class NativeModuleLoadPolicy
    {
        static readonly string[] PlatformLibraries =
        [
            "libc.so", "libm.so", "libpthread.so", "libdl.so", "librt.so", "libstdc++.so", "libgcc_s.so",
            "ld-linux", "ld-musl", "linux-vdso.so", "linux-gate.so",
        ];

        readonly string[] directories;
        readonly Dictionary<string, string> pins = new(StringComparer.Ordinal);
        readonly bool requirePin;
        readonly bool relaxed;

        readonly delegate* unmanaged[Cdecl]<byte*, byte*, nuint, int> realpath;
        readonly delegate* unmanaged[Cdecl]<byte*, uint*, uint*, int*, ulong*, ulong*, int> stat;
        readonly delegate* unmanaged[Cdecl]<uint> geteuid;

        public NativeModuleLoadPolicy(GarnetServerOptions options, nint shim)
        {
            realpath = (delegate* unmanaged[Cdecl]<byte*, byte*, nuint, int>)NativeLibrary.GetExport(shim, "gms_realpath");
            stat = (delegate* unmanaged[Cdecl]<byte*, uint*, uint*, int*, ulong*, ulong*, int>)NativeLibrary.GetExport(shim, "gms_stat");
            geteuid = (delegate* unmanaged[Cdecl]<uint>)NativeLibrary.GetExport(shim, "gms_geteuid");

            requirePin = options.NativeModuleRequirePin;
            relaxed = options.NativeModuleRelaxedChecks;

            var dirs = new List<string>();
            foreach (var dir in options.NativeModuleDirs ?? [])
            {
                if (string.IsNullOrWhiteSpace(dir))
                    continue;
                if (!TryRealPath(dir.Trim(), out var real) || !Directory.Exists(real))
                    throw new Garnet.common.GarnetException($"Native module directory '{dir}' does not exist");
                dirs.Add(real.TrimEnd('/') + "/");
            }
            directories = [.. dirs];

            foreach (var pin in options.NativeModuleSha256 ?? [])
            {
                if (string.IsNullOrWhiteSpace(pin))
                    continue;
                var separator = pin.LastIndexOf('=');
                if (separator <= 0 || separator == pin.Length - 1)
                    throw new Garnet.common.GarnetException($"Invalid native module SHA-256 pin '{pin}': expected 'path=hex'");
                var path = pin[..separator].Trim();
                var hex = pin[(separator + 1)..].Trim().ToLowerInvariant();
                if (hex.Length != 64 || !hex.All(Uri.IsHexDigit))
                    throw new Garnet.common.GarnetException($"Invalid native module SHA-256 pin for '{path}': expected 64 hexadecimal digits");

                // A pin is keyed by the real path when the file exists; otherwise by the path as given
                pins[TryRealPath(path, out var real) ? real : Path.GetFullPath(path)] = hex;
            }
        }

        bool TryRealPath(string path, out string real)
        {
            real = null;
            var input = Encoding.UTF8.GetBytes(path + "\0");
            var output = stackalloc byte[4096];
            fixed (byte* p = input)
            {
                if (realpath(p, output, 4096) != 0)
                    return false;
            }
            real = Marshal.PtrToStringUTF8((nint)output);
            return real != null;
        }

        bool TryStat(string path, out uint uid, out uint mode, out int kind)
        {
            uid = 0;
            mode = 0;
            kind = 0;
            ulong device, inode;
            var input = Encoding.UTF8.GetBytes(path + "\0");
            fixed (byte* p = input)
            fixed (uint* u = &uid, m = &mode)
            fixed (int* k = &kind)
                return stat(p, u, m, k, &device, &inode) == 0;
        }

        /// <summary>
        /// Check that <paramref name="path"/> may be loaded. On success <paramref name="canonicalPath"/> is the path to
        /// map and <paramref name="audit"/> describes what was verified, for the load's audit log line.
        /// </summary>
        public bool TryVerify(string path, bool fromClient, out string canonicalPath, out string audit, out string error)
        {
            canonicalPath = null;
            audit = null;
            error = null;

            if (!TryRealPath(path, out var real))
            {
                error = "the module file does not exist";
                return false;
            }
            if (!TryStat(real, out var owner, out var mode, out var kind) || kind != 1)
            {
                error = "the module is not a regular file";
                return false;
            }

            // Location
            var inDirectory = directories.Any(d => real.StartsWith(d, StringComparison.Ordinal));
            var subjectToChecks = fromClient || directories.Length > 0;
            if (subjectToChecks && !inDirectory)
            {
                error = directories.Length == 0
                    ? "no module directory is configured (native-module-dir); a module can be loaded at startup with loadmodule"
                    : "the module is not inside a configured module directory (native-module-dir)";
                return false;
            }

            var dependencies = new List<string>();
            if (subjectToChecks && !relaxed)
            {
                foreach (var variable in (ReadOnlySpan<string>)["LD_PRELOAD", "LD_AUDIT", "LD_LIBRARY_PATH"])
                {
                    if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable(variable)))
                    {
                        error = $"the loader environment variable {variable} is set";
                        return false;
                    }
                }

                if (!CheckImmutable(real, isFile: true, out error))
                    return false;
                for (var directory = Path.GetDirectoryName(real); !string.IsNullOrEmpty(directory); directory = Path.GetDirectoryName(directory))
                {
                    if (!CheckImmutable(directory, isFile: false, out error))
                        return false;
                }

                if (!CheckDependencies(real, dependencies, new HashSet<string>(StringComparer.Ordinal), out error))
                    return false;
            }

            // Integrity
            string digest;
            long size;
            try
            {
                using var stream = File.OpenRead(real);
                size = stream.Length;
                digest = Convert.ToHexString(SHA256.HashData(stream)).ToLowerInvariant();
            }
            catch (Exception ex)
            {
                error = $"the module file cannot be read: {ex.Message}";
                return false;
            }

            if (pins.TryGetValue(real, out var expected))
            {
                if (!string.Equals(expected, digest, StringComparison.Ordinal))
                {
                    error = "the module file does not match its configured SHA-256";
                    return false;
                }
            }
            else if (requirePin)
            {
                error = "the module has no configured SHA-256 (native-module-sha256) and pins are required";
                return false;
            }

            canonicalPath = real;
            audit = $"path={real} sha256={digest} size={size} owner={owner} mode={Convert.ToString(mode, 8)} pinned={(expected != null ? "yes" : "no")}" +
                    (dependencies.Count > 0 ? $" dependencies=[{string.Join(",", dependencies)}]" : string.Empty);
            return true;
        }

        bool CheckImmutable(string path, bool isFile, out string error)
        {
            error = null;
            if (!TryStat(path, out var owner, out var mode, out _))
            {
                error = $"cannot examine '{path}'";
                return false;
            }

            // Not writable by group or others (a sticky directory such as /tmp is writable by everyone for creation,
            // but only an ancestor: what matters there is that the entries below it cannot be replaced)
            var sticky = (mode & 0x200) != 0;
            if ((mode & 0x12) != 0 && !(sticky && !isFile))
            {
                error = $"'{path}' is writable by group or others";
                return false;
            }

            // Owned by root, or by a user other than the one the server runs as
            var self = geteuid();
            if (owner != 0 && owner == self)
            {
                error = $"'{path}' is owned by the user the server runs as, which could change it";
                return false;
            }
            if (self == 0 && owner != 0)
            {
                error = $"'{path}' is not owned by root";
                return false;
            }
            return true;
        }

        static bool IsPlatformLibrary(string name)
            => PlatformLibraries.Any(p => name.StartsWith(p, StringComparison.Ordinal));

        /// <summary>
        /// The libraries an image needs must be platform libraries or files next to the module (checked the same
        /// way); run paths must stay inside the module's directory.
        /// </summary>
        bool CheckDependencies(string image, List<string> dependencies, HashSet<string> visited, out string error)
        {
            error = null;
            if (!visited.Add(image))
                return true;

            if (!TryReadDynamicSection(image, out var needed, out var runPaths, out error))
                return false;

            var directory = Path.GetDirectoryName(image);
            foreach (var runPath in runPaths)
            {
                foreach (var entry in runPath.Split(':', StringSplitOptions.RemoveEmptyEntries))
                {
                    var expanded = entry.Replace("$ORIGIN", directory, StringComparison.Ordinal).Replace("${ORIGIN}", directory, StringComparison.Ordinal);
                    string full;
                    try
                    {
                        full = Path.GetFullPath(expanded);
                    }
                    catch (Exception)
                    {
                        error = $"'{Path.GetFileName(image)}' has an invalid run path '{entry}'";
                        return false;
                    }
                    if (!(full.TrimEnd('/') + "/").StartsWith(directory.TrimEnd('/') + "/", StringComparison.Ordinal))
                    {
                        error = $"'{Path.GetFileName(image)}' has a run path outside its directory: '{entry}'";
                        return false;
                    }
                }
            }

            foreach (var name in needed)
            {
                if (IsPlatformLibrary(name))
                    continue;

                var bundled = Path.Combine(directory, Path.GetFileName(name));
                if (name.Contains('/') || !File.Exists(bundled) || !TryRealPath(bundled, out var real) ||
                    !real.StartsWith(directory.TrimEnd('/') + "/", StringComparison.Ordinal))
                {
                    error = $"'{Path.GetFileName(image)}' needs '{name}', which is neither a platform library nor a file in the module's directory";
                    return false;
                }

                dependencies.Add(Path.GetFileName(name));
                if (!CheckImmutable(real, isFile: true, out error) || !CheckDependencies(real, dependencies, visited, out error))
                    return false;
            }

            return true;
        }

        /// <summary>The DT_NEEDED names and the DT_RPATH / DT_RUNPATH strings of a 64-bit little-endian ELF image.</summary>
        static bool TryReadDynamicSection(string image, out List<string> needed, out List<string> runPaths, out string error)
        {
            needed = [];
            runPaths = [];
            error = null;

            try
            {
                using var stream = File.OpenRead(image);
                Span<byte> header = stackalloc byte[64];
                if (stream.Read(header) != 64 || header[0] != 0x7F || header[1] != (byte)'E' || header[2] != (byte)'L' || header[3] != (byte)'F')
                {
                    error = $"'{Path.GetFileName(image)}' is not an ELF image";
                    return false;
                }
                if (header[4] != 2 || header[5] != 1)
                {
                    error = $"'{Path.GetFileName(image)}' is not a 64-bit little-endian ELF image";
                    return false;
                }

                var programHeaderOffset = BinaryPrimitives.ReadInt64LittleEndian(header[32..]);
                var programHeaderSize = BinaryPrimitives.ReadUInt16LittleEndian(header[54..]);
                var programHeaderCount = BinaryPrimitives.ReadUInt16LittleEndian(header[56..]);
                if (programHeaderSize < 56 || programHeaderCount == 0)
                    return true;

                var loads = new List<(ulong Address, ulong Offset, ulong Size)>();
                long dynamicOffset = -1, dynamicSize = 0;
                var entry = new byte[programHeaderSize];
                for (var i = 0; i < programHeaderCount; i++)
                {
                    stream.Position = programHeaderOffset + (long)i * programHeaderSize;
                    if (stream.Read(entry) != entry.Length)
                        break;
                    var type = BinaryPrimitives.ReadUInt32LittleEndian(entry);
                    var offset = BinaryPrimitives.ReadUInt64LittleEndian(entry.AsSpan(8));
                    var address = BinaryPrimitives.ReadUInt64LittleEndian(entry.AsSpan(16));
                    var fileSize = BinaryPrimitives.ReadUInt64LittleEndian(entry.AsSpan(32));
                    if (type == 1)
                        loads.Add((address, offset, fileSize));
                    else if (type == 2)
                    {
                        dynamicOffset = (long)offset;
                        dynamicSize = (long)fileSize;
                    }
                }

                // A statically linked image has no dynamic section, and so needs nothing
                if (dynamicOffset < 0)
                    return true;

                var dynamic = new byte[Math.Min(dynamicSize, 1 << 20)];
                stream.Position = dynamicOffset;
                var read = stream.Read(dynamic);

                ulong stringTable = 0, stringTableSize = 0;
                var neededOffsets = new List<ulong>();
                var runPathOffsets = new List<ulong>();
                for (var i = 0; i + 16 <= read; i += 16)
                {
                    var tag = BinaryPrimitives.ReadInt64LittleEndian(dynamic.AsSpan(i));
                    var value = BinaryPrimitives.ReadUInt64LittleEndian(dynamic.AsSpan(i + 8));
                    if (tag == 0)
                        break;
                    switch (tag)
                    {
                        case 1: neededOffsets.Add(value); break;        // DT_NEEDED
                        case 5: stringTable = value; break;             // DT_STRTAB
                        case 10: stringTableSize = value; break;        // DT_STRSZ
                        case 15: runPathOffsets.Add(value); break;      // DT_RPATH
                        case 29: runPathOffsets.Add(value); break;      // DT_RUNPATH
                    }
                }

                if (neededOffsets.Count == 0 && runPathOffsets.Count == 0)
                    return true;

                // The string table is addressed by virtual address: translate through the loadable segments
                long stringTableOffset = -1;
                foreach (var (address, offset, size) in loads)
                {
                    if (stringTable >= address && stringTable < address + size)
                    {
                        stringTableOffset = (long)(stringTable - address + offset);
                        break;
                    }
                }
                if (stringTableOffset < 0 || stringTableSize == 0 || stringTableSize > (1 << 26))
                {
                    error = $"'{Path.GetFileName(image)}' has an unreadable dynamic string table";
                    return false;
                }

                var strings = new byte[stringTableSize];
                stream.Position = stringTableOffset;
                if (stream.Read(strings) != strings.Length)
                {
                    error = $"'{Path.GetFileName(image)}' has a truncated dynamic string table";
                    return false;
                }

                string StringAt(ulong offset)
                {
                    if (offset >= (ulong)strings.Length)
                        return string.Empty;
                    var end = Array.IndexOf(strings, (byte)0, (int)offset);
                    if (end < 0)
                        end = strings.Length;
                    return Encoding.UTF8.GetString(strings, (int)offset, end - (int)offset);
                }

                foreach (var offset in neededOffsets)
                    needed.Add(StringAt(offset));
                foreach (var offset in runPathOffsets)
                    runPaths.Add(StringAt(offset));
                return true;
            }
            catch (Exception ex)
            {
                error = $"'{Path.GetFileName(image)}' cannot be examined: {ex.Message}";
                return false;
            }
        }
    }
}