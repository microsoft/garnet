// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server;
using Garnet.server.Lua;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test
{
    [TestFixture]
    internal class LuaScriptRunnerTests : TestBase
    {
        [Test]
        public void CannotRunUnsafeScript()
        {
            // Try to load an assembly
            using (var runner = new LuaRunner(new(), "luanet.load_assembly('mscorlib')"))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.AreEqual("ERR Lua encountered an error: [string \"luanet.load_assembly('mscorlib')\"]:1: attempt to index a nil value (global 'luanet')", ex.Message);
            }

            // Try to call a OS function
            using (var runner = new LuaRunner(new(), "os = require('os'); return os.time();"))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.AreEqual("ERR Lua encountered an error: [string \"os = require('os'); return os.time();\"]:1: attempt to call a nil value (global 'require')", ex.Message);
            }

            // Try to execute the input stream
            using (var runner = new LuaRunner(new(), "dofile();"))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.AreEqual("ERR Lua encountered an error: [string \"dofile();\"]:1: attempt to call a nil value (global 'dofile')", ex.Message);
            }

            // Try to call a windows executable
            using (var runner = new LuaRunner(new(), "require \"notepad\""))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.AreEqual("ERR Lua encountered an error: [string \"require \"notepad\"\"]:1: attempt to call a nil value (global 'require')", ex.Message);
            }

            // Try to call an OS function
            using (var runner = new LuaRunner(new(), "os.exit();"))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.AreEqual("ERR Lua encountered an error: [string \"os.exit();\"]:1: attempt to call a nil value (field 'exit')", ex.Message);
            }

            // Try to include a new .net library
            using (var runner = new LuaRunner(new(), "import ('System.Diagnostics');"))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.AreEqual("ERR Lua encountered an error: [string \"import ('System.Diagnostics');\"]:1: attempt to call a nil value (global 'import')", ex.Message);
            }
        }

        [Test]
        public void LoadAndLoadStringNotExposed()
        {
            // load and loadstring are not exposed in the sandbox
            using (var runner = new LuaRunner(new(), "return type(load)"))
            {
                runner.CompileForRunner();
                var result = (string)runner.RunForRunner();
                ClassicAssert.AreEqual("nil", result, "load should not be available in sandbox");
            }

            using (var runner = new LuaRunner(new(), "return type(loadstring)"))
            {
                runner.CompileForRunner();
                var result = (string)runner.RunForRunner();
                ClassicAssert.AreEqual("nil", result, "loadstring should not be available in sandbox");
            }

            // Calling load should error since it's nil
            using (var runner = new LuaRunner(new(), "local f = load('return io') return f()"))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.IsTrue(ex.Message.Contains("attempt to call a nil value (global 'load')"), $"Unexpected error: {ex.Message}");
            }

            // Calling loadstring should error since it's nil
            using (var runner = new LuaRunner(new(), "local f = loadstring('return io') return f()"))
            {
                runner.CompileForRunner();
                var ex = Assert.Throws<GarnetException>(() => runner.RunForRunner());
                ClassicAssert.IsTrue(ex.Message.Contains("attempt to call a nil value (global 'loadstring')"), $"Unexpected error: {ex.Message}");
            }

            // io, debug, and other dangerous modules remain inaccessible
            using (var runner = new LuaRunner(new(), "return type(io)"))
            {
                runner.CompileForRunner();
                var result = (string)runner.RunForRunner();
                ClassicAssert.AreEqual("nil", result, "io should not be available in sandbox");
            }

            using (var runner = new LuaRunner(new(), "return type(debug)"))
            {
                runner.CompileForRunner();
                var result = (string)runner.RunForRunner();
                ClassicAssert.AreEqual("nil", result, "debug should not be available in sandbox");
            }

            // Internal garnet_* functions should not be reachable from sandbox
            using (var runner = new LuaRunner(new(), "return type(garnet_loadstring)"))
            {
                runner.CompileForRunner();
                var result = (string)runner.RunForRunner();
                ClassicAssert.AreEqual("nil", result, "garnet_loadstring should not be accessible from sandbox");
            }

            using (var runner = new LuaRunner(new(), "return type(garnet_call)"))
            {
                runner.CompileForRunner();
                var result = (string)runner.RunForRunner();
                ClassicAssert.AreEqual("nil", result, "garnet_call should not be accessible from sandbox");
            }
        }

        [Test]
        public void CanLoadScript()
        {
            // Code with error
            using (var runner = new LuaRunner(new(), "local;"))
            {
                var ex = Assert.Throws<GarnetException>(runner.CompileForRunner);
                ClassicAssert.AreEqual("Compilation error: [string \"local;\"]:1: <name> expected near ';'", ex.Message);
            }

            // Code without error
            using (var runner = new LuaRunner(new(), "local list; list = 1; return list;"))
            {
                runner.CompileForRunner();
            }
        }

        [Test]
        public void TryCompileSourceRejectsBinaryAndInvalidInput()
        {
            // Valid source is compiled into bytecode explicitly tagged as generated by Garnet.
            ClassicAssert.IsTrue(LuaRunner.TryCompileSource("return 1"u8, out var compiledSource, out var compileError));
            ClassicAssert.IsNull(compileError);
            ClassicAssert.AreEqual(LuaScriptChunkKind.GarnetGeneratedBinary, compiledSource.Kind);
            ClassicAssert.GreaterOrEqual(compiledSource.Data.Length, 4);
            CollectionAssert.AreEqual(new byte[] { 0x1B, (byte)'L', (byte)'u', (byte)'a' }, compiledSource.Data.Span[..4].ToArray());

            // Externally provided bytecode must not be accepted as source or returned as trusted output.
            ClassicAssert.IsFalse(LuaRunner.TryCompileSource(compiledSource.Data.Span, out var rejectedBinary, out var binaryError));
            ClassicAssert.AreEqual(default(LuaScriptChunk), rejectedBinary);
            StringAssert.Contains("binary chunk", binaryError);

            // Invalid source must report an error without preserving the original bytes as executable data.
            var invalidSource = "return )"u8;
            ClassicAssert.IsFalse(LuaRunner.TryCompileSource(invalidSource, out var rejectedSource, out var sourceError));
            ClassicAssert.AreEqual(default(LuaScriptChunk), rejectedSource);
            StringAssert.Contains("unexpected symbol", sourceError);
        }

        [Test]
        public void CanRunScript()
        {
            string[] keys = null;
            string[] args = ["arg1", "arg2", "arg3"];

            // Run code without errors
            using (var runner = new LuaRunner(new(), "local list; list = ARGV[1] ; return list;"))
            {
                runner.CompileForRunner();
                var res = runner.RunForRunner(keys, args);
                ClassicAssert.AreEqual("arg1", res);
            }

            // Run code with errors
            using (var runner = new LuaRunner(new(), "local list; list = ; return list;"))
            {
                var ex = Assert.Throws<GarnetException>(runner.CompileForRunner);
                ClassicAssert.AreEqual("Compilation error: [string \"local list; list = ; return list;\"]:1: unexpected symbol near ';'", ex.Message);
            }
        }

        [Test]
        public void KeysAndArgsCleared()
        {
            using (var runner = new LuaRunner(new(), "return { KEYS[1], ARGV[1], KEYS[2], ARGV[2] }"))
            {
                runner.CompileForRunner();
                var res1 = runner.RunForRunner(["hello", "world"], ["fizz", "buzz"]);
                var obj1 = (object[])res1;
                ClassicAssert.AreEqual(4, obj1.Length);
                ClassicAssert.AreEqual("hello", (string)obj1[0]);
                ClassicAssert.AreEqual("fizz", (string)obj1[1]);
                ClassicAssert.AreEqual("world", (string)obj1[2]);
                ClassicAssert.AreEqual("buzz", (string)obj1[3]);

                var res2 = runner.RunForRunner(["abc"], ["def"]);
                var obj2 = (object[])res2;
                ClassicAssert.AreEqual(2, obj2.Length);
                ClassicAssert.AreEqual("abc", (string)obj2[0]);
                ClassicAssert.AreEqual("def", (string)obj2[1]);

                var res3 = runner.RunForRunner(["012", "345"], ["678"]);
                var obj3 = (object[])res3;
                ClassicAssert.AreEqual(3, obj3.Length);
                ClassicAssert.AreEqual("012", (string)obj3[0]);
                ClassicAssert.AreEqual("678", (string)obj3[1]);
                ClassicAssert.AreEqual("345", (string)obj3[2]);
            }
        }

        [Test]
        public unsafe void LuaLimittedManaged()
        {
            const int Iters = 20;
            const int TotalAllocSizeBytes = 1_024 * 1_024;

            var rand = new Random(2024_12_16);  // Repeatable, but random

            // Special cases
            {
                var luaAlloc = new LuaLimitedManagedAllocator(TotalAllocSizeBytes);
                luaAlloc.CheckCorrectness();

                // 0 sized should work
                ref var zero0 = ref luaAlloc.AllocateNew(0, out var failed0);
                ClassicAssert.IsFalse(failed0);
                ClassicAssert.IsFalse(Unsafe.IsNullRef(ref zero0));
                ref var zero1 = ref luaAlloc.AllocateNew(0, out var failed1);
                ClassicAssert.IsFalse(failed1);
                ClassicAssert.IsFalse(Unsafe.IsNullRef(ref zero1));
                luaAlloc.CheckCorrectness();

                luaAlloc.Free(ref zero0, 0);
                luaAlloc.Free(ref zero1, 0);
                luaAlloc.CheckCorrectness();

                // Impossibly large fails
                ref var failedRef = ref luaAlloc.AllocateNew(TotalAllocSizeBytes * 2, out var failedLarge);
                ClassicAssert.IsTrue(failedLarge);
                ClassicAssert.IsTrue(Unsafe.IsNullRef(ref failedRef));

                luaAlloc.CheckCorrectness();
            }

            // Fill whole allocation
            {
                var luaAlloc = new LuaLimitedManagedAllocator(TotalAllocSizeBytes);
                var freeSpace = luaAlloc.FirstBlockSizeBytes;

                for (var i = 0; i < Iters; i++)
                {
                    for (var size = 1; size <= 64; size *= 2)
                    {
                        var lastSize = 0L;
                        var toFree = new List<nint>();
                        while (true)
                        {
                            ref var newData = ref luaAlloc.AllocateNew(size, out var failed);
                            if (failed)
                            {
                                break;
                            }
                            DebugClassicAssertIsTrue(luaAlloc.AllocatedBytes > lastSize);
                            lastSize = luaAlloc.AllocatedBytes;

                            var into = new Span<byte>(Unsafe.AsPointer(ref newData), size);
                            into.Fill((byte)toFree.Count);

                            toFree.Add((nint)Unsafe.AsPointer(ref newData));
                        }
                        luaAlloc.CheckCorrectness();

                        for (var j = 0; j < toFree.Count; j++)
                        {
                            var ptr = toFree[j];

                            var into = new Span<byte>((void*)ptr, size);
                            ClassicAssert.IsFalse(into.ContainsAnyExcept((byte)j));

                            luaAlloc.Free(ref Unsafe.AsRef<byte>((void*)ptr), size);
                        }
                        luaAlloc.CheckCorrectness();

                        DebugClassicAssertAreEqual(0, luaAlloc.AllocatedBytes);

                        _ = luaAlloc.TryCoalesceAllFreeBlocks();
                        luaAlloc.CheckCorrectness();

                        ClassicAssert.AreEqual(freeSpace, luaAlloc.FirstBlockSizeBytes);
                    }
                }
            }

            // Repeated realloc preserves data and doesn't move.
            {
                var luaAlloc = new LuaLimitedManagedAllocator(TotalAllocSizeBytes);
                var freeSpace = luaAlloc.FirstBlockSizeBytes;

                for (var i = 0; i < Iters; i++)
                {
                    for (var initialSize = 1; initialSize <= 64; initialSize *= 2)
                    {
                        ref var initialData = ref luaAlloc.AllocateNew(initialSize, out var failed);
                        ClassicAssert.IsFalse(failed);

                        var size = initialSize;
                        var val = 1;

                        ref var curData = ref initialData;

                        MemoryMarshal.CreateSpan(ref curData, initialSize).Fill((byte)val);

                        while (true)
                        {
                            var newSize = size + rand.Next(4 * 1024) + 1;
                            ref var newData = ref luaAlloc.ResizeAllocation(ref curData, size, newSize, out failed);
                            if (failed)
                            {
                                ClassicAssert.IsTrue(Unsafe.IsNullRef(ref newData));
                                break;
                            }

                            // Byte totals are believable
                            DebugClassicAssertIsTrue(luaAlloc.AllocatedBytes >= newSize);

                            // Shouldn't have moved
                            ClassicAssert.IsTrue(Unsafe.AreSame(ref initialData, ref newData));

                            // Data preserved
                            var oldData = MemoryMarshal.CreateReadOnlySpan(ref newData, size);
                            ClassicAssert.IsFalse(oldData.ContainsAnyExcept((byte)val));

                            // Mutate to check for faults
                            val++;
                            MemoryMarshal.CreateSpan(ref newData, newSize).Fill((byte)val);

                            // Continue
                            size = newSize;
                            curData = ref newData;
                        }
                        luaAlloc.CheckCorrectness();

                        // Check final correctness
                        var finalData = MemoryMarshal.CreateReadOnlySpan(ref curData, size);
                        ClassicAssert.IsFalse(finalData.ContainsAnyExcept((byte)val));

                        // Hand the one block back, which should fully free everything
                        luaAlloc.Free(ref curData, size);

                        DebugClassicAssertAreEqual(0, luaAlloc.AllocatedBytes);
                        ClassicAssert.AreEqual(freeSpace, luaAlloc.FirstBlockSizeBytes);

                        luaAlloc.CheckCorrectness();
                    }
                }
            }

            // Basic fixed sized allocs
            {
                const int AllocSize = 16;

                var luaAlloc = new LuaLimitedManagedAllocator(TotalAllocSizeBytes);
                var freeSpace = luaAlloc.FirstBlockSizeBytes;

                for (var i = 0; i < Iters; i++)
                {
                    DebugClassicAssertAreEqual(0, luaAlloc.AllocatedBytes);
                    ClassicAssert.AreEqual(1, luaAlloc.FreeBlockCount);

                    var numOps = rand.Next(50) + 1;

                    var toFree = new List<nint>();

                    // Do a bunch of allocs, all should succeed
                    for (var j = 0; j < numOps; j++)
                    {
                        ref var newData = ref luaAlloc.AllocateNew(AllocSize, out var failed);
                        ClassicAssert.False(failed);
                        ClassicAssert.False(Unsafe.IsNullRef(ref newData));

                        var into = new Span<byte>(Unsafe.AsPointer(ref newData), AllocSize);
                        into.Fill((byte)j);

                        toFree.Add((nint)Unsafe.AsPointer(ref newData));
                    }
                    luaAlloc.CheckCorrectness();

                    // Each block should be served out of a split, so free list should stay at 1
                    ClassicAssert.AreEqual(1, luaAlloc.FreeBlockCount);

                    // Check that data wasn't corrupted
                    for (var j = 0; j < toFree.Count; j++)
                    {
                        var ptr = toFree[j];
                        var data = new Span<byte>((void*)ptr, AllocSize);
                        var expected = (byte)j;

                        ClassicAssert.IsFalse(data.ContainsAnyExcept(expected));
                    }

                    // Free in a random order
                    toFree = toFree.Select(p => (Pointer: p, Order: rand.Next())).OrderBy(t => t.Order).Select(t => t.Pointer).ToList();
                    for (var j = 0; j < toFree.Count; j++)
                    {
                        var ptr = toFree[j];
                        ref var asData = ref Unsafe.AsRef<byte>((void*)ptr);

                        luaAlloc.Free(ref asData, AllocSize);
                    }
                    luaAlloc.CheckCorrectness();

                    // Check that all free's didn't corrupt anything
                    DebugClassicAssertAreEqual(0, luaAlloc.AllocatedBytes);

                    // Check that all memory is reclaimable
                    _ = luaAlloc.TryCoalesceAllFreeBlocks();
                    ClassicAssert.AreEqual(freeSpace, luaAlloc.FirstBlockSizeBytes);
                    luaAlloc.CheckCorrectness();
                }
            }

            // Random operations with variable sized allocs
            {
                var luaAlloc = new LuaLimitedManagedAllocator(TotalAllocSizeBytes);
                var freeSpace = luaAlloc.FirstBlockSizeBytes;

                for (var i = 0; i < Iters; i++)
                {
                    DebugClassicAssertAreEqual(0, luaAlloc.AllocatedBytes);
                    ClassicAssert.AreEqual(1, luaAlloc.FreeBlockCount);

                    var toFree = new List<(nint Pointer, byte Expected, int AllocSize)>();
                    for (var j = 0; j < 1_000; j++)
                    {
                        var op = rand.Next(4);
                        switch (op)
                        {
                            // Allocate
                            case 0:
                                {
                                    var allocSize = rand.Next(4 * 1024) + 1;

                                    ref var newData = ref luaAlloc.AllocateNew(allocSize, out var failed);
                                    ClassicAssert.IsFalse(failed);
                                    ClassicAssert.IsFalse(Unsafe.IsNullRef(ref newData));

                                    var into = new Span<byte>(Unsafe.AsPointer(ref newData), allocSize);
                                    into.Fill((byte)j);

                                    toFree.Add(((nint)Unsafe.AsPointer(ref newData), (byte)j, allocSize));
                                }

                                break;

                            // Reallocate
                            case 1:
                                {
                                    if (toFree.Count == 0)
                                    {
                                        goto case 0;
                                    }

                                    var reallocIx = rand.Next(toFree.Count);
                                    var (ptr, expected, size) = toFree[reallocIx];

                                    ref var reallocRef = ref Unsafe.AsRef<byte>((void*)ptr);

                                    int newSizeBytes;
                                    if (rand.Next(2) == 0)
                                    {
                                        newSizeBytes = size + rand.Next(32) + 1;
                                    }
                                    else
                                    {
                                        newSizeBytes = size - rand.Next(size);
                                        if (newSizeBytes == 0)
                                        {
                                            goto case 0;
                                        }
                                    }

                                    ref var updatedRef = ref luaAlloc.ResizeAllocation(ref reallocRef, size, newSizeBytes, out var failed);
                                    ClassicAssert.IsFalse(failed);

                                    if (newSizeBytes <= size)
                                    {
                                        // Shrink should always leave in place
                                        ClassicAssert.IsTrue(Unsafe.AreSame(ref updatedRef, ref reallocRef));
                                    }

                                    var toCheck = MemoryMarshal.CreateReadOnlySpan(ref updatedRef, Math.Min(size, newSizeBytes));
                                    ClassicAssert.IsFalse(toCheck.ContainsAnyExcept(expected));

                                    toFree.RemoveAt(reallocIx);

                                    var toFill = MemoryMarshal.CreateSpan(ref updatedRef, newSizeBytes);
                                    toFill.Fill((byte)j);

                                    toFree.Add(((nint)Unsafe.AsPointer(ref updatedRef), (byte)j, newSizeBytes));
                                }

                                break;

                            // Free
                            case 2:
                                {
                                    if (toFree.Count == 0)
                                    {
                                        goto case 0;
                                    }

                                    var freeIx = rand.Next(toFree.Count);
                                    var (ptr, expected, size) = toFree[freeIx];

                                    toFree.RemoveAt(freeIx);
                                    luaAlloc.Free(ref Unsafe.AsRef<byte>((void*)ptr), size);
                                }

                                break;

                            // Validate
                            case 3:
                                {
                                    if (toFree.Count == 0)
                                    {
                                        goto case 0;
                                    }

                                    foreach (var (ptr, expected, size) in toFree)
                                    {
                                        var data = new Span<byte>((void*)ptr, size);
                                        ClassicAssert.IsFalse(data.ContainsAnyExcept(expected));
                                    }
                                }

                                break;

                            default:
                                ClassicAssert.Fail("Unexpected operation");
                                break;
                        }
                        luaAlloc.CheckCorrectness();
                    }
                    luaAlloc.CheckCorrectness();

                    // Validate and free everything that's left
                    foreach (var (ptr, expected, size) in toFree)
                    {
                        ref var asData = ref Unsafe.AsRef<byte>((void*)ptr);

                        var data = new Span<byte>((void*)ptr, size);
                        ClassicAssert.IsFalse(data.ContainsAnyExcept(expected));

                        luaAlloc.Free(ref asData, size);
                    }
                    luaAlloc.CheckCorrectness();

                    // Check that all free's didn't corrupt anything
                    DebugClassicAssertAreEqual(0, luaAlloc.AllocatedBytes);

                    // Full coalesce gets contiguous blocks back
                    _ = luaAlloc.TryCoalesceAllFreeBlocks();
                    ClassicAssert.AreEqual(freeSpace, luaAlloc.FirstBlockSizeBytes);

                    luaAlloc.CheckCorrectness();
                }
            }

            // In DEBUG builds, assert condition is true
            [Conditional("DEBUG")]
            static void DebugClassicAssertIsTrue(bool condition)
            => ClassicAssert.IsTrue(condition);

            // In DEBUG builds, assert objects are equal
            [Conditional("DEBUG")]
            static void DebugClassicAssertAreEqual(object expected, object actual)
            => ClassicAssert.AreEqual(expected, actual);
        }

        [Test]
        public void RedisLogDisabled()
        {
            // Just because it's hard to test in LuaScriptTests, doing this here
            using var runner = new LuaRunner(new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Disable, []), "redis.log(redis.LOG_WARNING, 'foo')");

            runner.CompileForRunner();

            var exc = ClassicAssert.Throws<GarnetException>(() => runner.RunForRunner());
            ClassicAssert.AreEqual("ERR redis.log(...) disabled in Garnet config", exc.Message);
        }

        [Test]
        public void RedisLogSilent()
        {
            // Just because it's hard to test in LuaScriptTests, doing this here
            using var logger = new FakeLogger();
            using var runner = new LuaRunner(new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, []), "redis.log(redis.LOG_WARNING, 'foo')", logger: logger);

            runner.CompileForRunner();
            _ = runner.RunForRunner();

            ClassicAssert.IsFalse(logger.Logs.Any(static x => x.Contains("redis.log")));
        }

        [Test]
        public void AllowedFunctions()
        {
            List<string> globalFuncs = ["xpcall", "tostring", "setmetatable", "next", "assert", "tonumber", "rawequal", "collectgarbage", "getmetatable", "rawset", "pcall", "coroutine", "type", "_G", "select", "unpack", "gcinfo", "pairs", "rawget", "ipairs", "_VERSION", "error"];
            var exportedFuncs =
                new Dictionary<string, List<string>>
                {
                    ["bit"] = ["tobit", "tohex", "bnot", "bor", "band", "bxor", "lshift", "rshift", "arshift", "rol", "ror", "bswap"],
                    ["cjson"] = ["encode", "decode", "encode_number_precision", "encode_keep_buffer", "null", "_NAME", "_VERSION"],
                    ["cmsgpack"] = ["pack", "unpack"],
                    ["math"] = ["abs", "acos", "asin", "atan", "atan2", "ceil", "cos", "cosh", "deg", "exp", "floor", "fmod", "frexp", "huge", "ldexp", "log", "log10", "max", "min", "modf", "pi", "pow", "rad", "random", "randomseed", "sin", "sinh", "sqrt", "tan", "tanh"],
                    ["os"] = ["clock"],
                    ["redis"] = ["call", "pcall", "error_reply", "status_reply", "sha1hex", "log", "LOG_DEBUG", "LOG_VERBOSE", "LOG_NOTICE", "LOG_WARNING", "setresp", "set_repl", "REPL_ALL", "REPL_AOF", "REPL_REPLICA", "REPL_SLAVE", "REPL_NONE", "replicate_commands", "breakpoint", "debug", "acl_check_cmd", "REDIS_VERSION", "REDIS_VERSION_NUM"],
                    ["string"] = ["byte", "char", "dump", "find", "format", "gmatch", "gsub", "len", "lower", "match", "rep", "reverse", "sub", "upper"],
                    ["struct"] = ["pack", "unpack", "size"],
                    ["table"] = ["concat", "insert", "maxn", "remove", "sort"],
                };

            // Check the supported globals
            {
                using var allRunner =
                    new LuaRunner(
                        new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, []),
                        @$"local ret = {{ }}
                            for k, v in pairs(_G) do
                            table.insert(ret, k)
                            end
                            return ret"
                    );

                allRunner.CompileForRunner();
                // __readonly is special and fine to leak, so ignore it
                var allDefined = ((object[])allRunner.RunForRunner()).Select(static x => (string)x).Except(["__readonly"]).ToList();

                var expected = globalFuncs.Concat(exportedFuncs.Keys);

                var missing = expected.Except(allDefined).ToList();

                // ARGV, KEYS, and redis are always available
                var extra = allDefined.Except(expected).Except(["ARGV", "KEYS", "redis"]).ToList();

                ClassicAssert.AreEqual(0, missing.Count, $"Missing globals: {string.Join(", ", missing)}");
                ClassicAssert.AreEqual(0, extra.Count, $"Extra globals: {string.Join(", ", extra)}");

                foreach (var globalFunc in globalFuncs)
                {
                    // These are special, just ignore them
                    if (globalFunc is "type" or "_G" or "_VERSION")
                    {
                        continue;
                    }

                    var everythingExceptGlobalFunc = expected.Except([globalFunc]);

                    using var withoutRunner =
                        new LuaRunner(
                            new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, everythingExceptGlobalFunc),
                            $"return type({globalFunc})"
                        );

                    withoutRunner.CompileForRunner();
                    var withoutDefined = (string)withoutRunner.RunForRunner();

                    ClassicAssert.AreEqual("nil", withoutDefined, $"Global {globalFunc} available when it shouldn't have been");

                    using var withRunner =
                        new LuaRunner(
                            new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, ["type", globalFunc]),
                            $"return type({globalFunc})"
                        );

                    withRunner.CompileForRunner();
                    var withDefined = (string)withRunner.RunForRunner();

                    ClassicAssert.AreNotEqual("nil", withDefined, $"Global {globalFunc} not available when it should have been");
                }
            }

            // Check for the supported Lua functions which are under names in globals

            foreach (var (funcGroup, funcs) in exportedFuncs)
            {
                // Get all the keys under the funcGroup
                {
                    using var runner =
                        new LuaRunner(
                            new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, [funcGroup, "pairs", "table.insert"]),
                            @$"local ret = {{ }}
                               for k, v in pairs({funcGroup}) do
                                table.insert(ret, k)
                               end
                               return ret"
                        );

                    runner.CompileForRunner();
                    // __readonly is special and fine to leak, so ignore it
                    var defined = ((object[])runner.RunForRunner()).Select(static x => (string)x).Except(["__readonly"]).ToList();

                    var missing = funcs.Except(defined).ToList();
                    var extra = defined.Except(funcs).ToList();

                    ClassicAssert.AreEqual(0, missing.Count, $"Missing funcs in {funcGroup}: {string.Join(", ", missing)}");
                    ClassicAssert.AreEqual(0, extra.Count, $"Extra funcs in {funcGroup}: {string.Join(", ", extra)}");
                }

                // Check all expected funcs are defined
                {
                    var allTypes = string.Join(", ", funcs.Select(x => $"type({funcGroup}.{x})"));

                    using var runner =
                        new LuaRunner(
                            new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, [funcGroup, "type"]),
                            $"return {{ {allTypes} }}"
                        );

                    runner.CompileForRunner();
                    var defined = (object[])runner.RunForRunner();

                    for (var i = 0; i < funcs.Count; i++)
                    {
                        var forFunc = funcs[i];
                        var funcType = (string)defined[i];

                        ClassicAssert.AreNotEqual("nil", funcType, $"{funcGroup}.{forFunc} is not defined when it should be");
                    }
                }

                // Check NOT including top level group causes all functions to be unavailable
                {
                    var otherGroups = exportedFuncs.Keys.Except(["_G", funcGroup]);

                    using var runner =
                        new LuaRunner(
                            new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, [.. otherGroups, "type"]),
                            $"return type({funcGroup})"
                        );

                    runner.CompileForRunner();
                    var defined = (string)runner.RunForRunner();

                    ClassicAssert.AreEqual("nil", defined, $"{funcGroup} is defined when it should not be");
                }

                // Check allowing just the one func
                foreach (var func in funcs)
                {
                    using var runner =
                        new LuaRunner(
                            new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, [$"{funcGroup}.{func}", "type"]),
                            $"return type({funcGroup}.{func})"
                        );

                    runner.CompileForRunner();
                    var defined = (string)runner.RunForRunner();

                    ClassicAssert.AreNotEqual("nil", defined, $"{funcGroup}.{func} is not defined when it should be");
                }

                // Check that disallowing just the one func in the group works
                foreach (var func in funcs)
                {
                    var others = funcs.Except([func]).Select(x => $"{funcGroup}.{x}");

                    string typeStatement;
                    if (others.Any())
                    {
                        typeStatement = $"type({funcGroup}.{func})";
                    }
                    else
                    {
                        // If a group of function is completely removed, the table is nulled out
                        typeStatement = $"type({funcGroup})";
                    }

                    using var runner =
                        new LuaRunner(
                            new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, [.. others, "type"]),
                            $"return {typeStatement}"
                        );

                    runner.CompileForRunner();
                    var defined = (string)runner.RunForRunner();

                    ClassicAssert.AreEqual("nil", defined, $"{funcGroup}.{func} is defined when it should not be");
                }
            }
        }

        [Test]
        public void InternalFunctionsIgnoredInAllowedFunctions()
        {
            // Check if an internal implementation detail (garnet_call in this case) can be allowed
            using var allRunner =
                   new LuaRunner(
                       new(LuaMemoryManagementMode.Native, "", Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, ["tostring", "garnet_call"]),
                       @$"return tostring(garnet_call)"
                   );

            allRunner.CompileForRunner();

            var res = (string)allRunner.RunForRunner();
            ClassicAssert.AreEqual("nil", res);
        }

        [Test]
        public void Issue1165()
        {
            // See: https://github.com/microsoft/garnet/issues/1165

            using var runner = new LuaRunner(new(LuaMemoryManagementMode.Native, "10m", Timeout.InfiniteTimeSpan, LuaLoggingMode.Enable, []), "return 1");

            runner.CompileForRunner();
            _ = runner.RunForRunner([.. Enumerable.Repeat("key", 9)], [.. Enumerable.Repeat("argv", 9)]);
        }

        [Test]
        public void NeedsDisposeCheck()
        {
            foreach (var mode in Enum.GetValues<LuaMemoryManagementMode>())
            {
                foreach (var limit in new[] { null, "1m" })
                {
                    if (limit != null && mode == LuaMemoryManagementMode.Native)
                    {
                        continue;
                    }

                    var opts = new LuaOptions(mode, limit, Timeout.InfiniteTimeSpan, LuaLoggingMode.Silent, []);

                    using var runner = new LuaRunner(opts, "return 1");

                    runner.CompileForRunner();
                    _ = runner.RunForRunner([], []);

                    ClassicAssert.IsFalse(runner.NeedsDispose);
                }
            }
        }

        [Test]
        public void TimeoutRegistrationBitLayout()
        {
            using var timeoutManager = new LuaTimeoutManager(TimeSpan.FromMilliseconds(100));
            var reg = timeoutManager.RegisterForTimeout(null);
            try
            {
                reg.SetCookie(42);
                ClassicAssert.AreEqual(42u, reg.Cookie);
                ClassicAssert.AreEqual(0u, reg.Count);

                ClassicAssert.IsFalse(reg.AdvanceTimeout(out _));
                ClassicAssert.AreEqual(42u, reg.Cookie);
                ClassicAssert.AreEqual(1u, reg.Count);
            }
            finally
            {
                reg.Dispose();
            }
        }

        [Test]
        public void SessionScriptCacheRequestTimeoutWithStaleCookieDoesNotThrow()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                using var timeoutManager = new LuaTimeoutManager(TimeSpan.FromMilliseconds(100));
                using var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableLua: true, luaTimeout: TimeSpan.FromMilliseconds(100));
                server.Start();

                var cache = new SessionScriptCache(server.Provider.StoreWrapper, authenticator: null, timeoutManager);
                try
                {
                    // Register timeoutRegistration via real script compilation path, then call RequestTimeout with stale/zero cookie after StopRunningScript
                    ReadOnlySpan<byte> source = "return 1"u8;
                    Span<byte> digest = stackalloc byte[SessionScriptCache.SHA1Len];
                    cache.GetScriptDigest(source, digest);
                    var key = new ScriptHashKey(digest);
                    ClassicAssert.IsTrue(cache.TryGetOrCreateRunnerFromSource(null, source, key, out var handle, out var runner, out _));
                    using (handle)
                    {
                        ClassicAssert.IsTrue(cache.StartRunningScript(runner));
                        cache.StopRunningScript();
                        Assert.DoesNotThrow(() => cache.RequestTimeout(0));
                        Assert.DoesNotThrow(() => cache.RequestTimeout(1));
                    }
                }
                finally
                {
                    cache.Dispose();
                }

                // Calling RequestTimeout after cache disposal must also return cleanly without throwing
                Assert.DoesNotThrow(() => cache.RequestTimeout(1));
            }
            finally
            {
                TestUtils.OnTearDown(waitForDelete: true);
            }
        }

        [Test]
        public async Task SessionScriptCacheDisposeWhileInfiniteScriptRunningCompletesOnTimeoutAsync()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                using var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableLua: true, luaTimeout: TimeSpan.FromMilliseconds(250));
                server.Start();

                var cache = new SessionScriptCache(server.Provider.StoreWrapper, authenticator: null, server.Provider.StoreWrapper.luaTimeoutManager);
                ReadOnlySpan<byte> source = "while true do end"u8;
                Span<byte> digest = stackalloc byte[SessionScriptCache.SHA1Len];
                cache.GetScriptDigest(source, digest);
                var key = new ScriptHashKey(digest);
                ClassicAssert.IsTrue(cache.TryGetOrCreateRunnerFromSource(null, source, key, out var handle, out var runner, out _));

                using (handle)
                {
                    using var scriptStarted = new ManualResetEventSlim(false);
                    Exception scriptException = null;

                    var runTask = Task.Run(() =>
                    {
                        ClassicAssert.IsTrue(cache.StartRunningScript(runner));
                        scriptStarted.Set();
                        try
                        {
                            _ = runner.RunForRunner([], []);
                        }
                        catch (Exception ex)
                        {
                            scriptException = ex;
                        }
                        finally
                        {
                            cache.StopRunningScript();
                        }
                    });

                    ClassicAssert.IsTrue(scriptStarted.Wait(TimeSpan.FromSeconds(5)), "Script failed to start");

                    // Start disposing the cache before the 250ms timeout fires; Clear() closes scriptRunMonitor
                    // and blocks until the running script exits, so timeout delivery must still succeed while draining.
                    var disposeTask = Task.Run(cache.Dispose);
                    var completed = await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(10))).ConfigureAwait(false);
                    if (!ReferenceEquals(disposeTask, completed))
                    {
                        runner.RequestTimeout();
                        await Task.WhenAll(runTask, disposeTask).ConfigureAwait(false);
                        ClassicAssert.Fail("SessionScriptCache.Dispose deadlocked because timeout delivery was blocked while draining");
                    }

                    await disposeTask.ConfigureAwait(false);
                    await runTask.ConfigureAwait(false);

                    ClassicAssert.IsNotNull(scriptException);
                    StringAssert.Contains("timeout", scriptException.Message);
                }
            }
            finally
            {
                TestUtils.OnTearDown(waitForDelete: true);
            }
        }

        [Test]
        public async Task TimeoutManagerDoesNotStarveOtherSessionsAsync()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            try
            {
                using var server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableLua: true, luaTimeout: TimeSpan.FromMilliseconds(150));
                server.Start();

                // Occupy slot 0 with an active timed-out registration (simulating a session whose script has not yet exited)
                using var pinnedCache = new SessionScriptCache(server.Provider.StoreWrapper, authenticator: null, server.Provider.StoreWrapper.luaTimeoutManager);
                ReadOnlySpan<byte> source = "return 1"u8;
                Span<byte> digest = stackalloc byte[SessionScriptCache.SHA1Len];
                pinnedCache.GetScriptDigest(source, digest);
                var key = new ScriptHashKey(digest);
                ClassicAssert.IsTrue(pinnedCache.TryGetOrCreateRunnerFromSource(null, source, key, out var handle, out var runner, out _));

                using (handle)
                {
                    ClassicAssert.IsTrue(pinnedCache.StartRunningScript(runner));
                    try
                    {
                        // Let slot 0 cross the 150ms timeout threshold so TickTimeouts hits it on every tick
                        await Task.Delay(300).ConfigureAwait(false);

                        // A second client in a later registration slot must still time out promptly
                        await using var conn = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig()).ConfigureAwait(false);
                        var db = conn.GetDatabase(0);

                        var evalTask = db.ScriptEvaluateAsync("while true do end");
                        var completed = await Task.WhenAny(evalTask, Task.Delay(TimeSpan.FromSeconds(10))).ConfigureAwait(false);

                        ClassicAssert.AreSame(evalTask, completed, "Later session timeout was starved by earlier registration");
                        var ex = Assert.ThrowsAsync<RedisServerException>(async () => await evalTask.ConfigureAwait(false));
                        ClassicAssert.AreEqual("ERR Lua script exceeded configured timeout", ex.Message);
                    }
                    finally
                    {
                        pinnedCache.StopRunningScript();
                    }
                }
            }
            finally
            {
                TestUtils.OnTearDown(waitForDelete: true);
            }
        }

        private sealed class FakeLogger : ILogger, IDisposable
        {
            private readonly List<string> logs = new();

            public IEnumerable<string> Logs
            {
                get
                {
                    lock (logs)
                    {
                        return logs.ToArray();
                    }
                }
            }

            public IDisposable BeginScope<TState>(TState state) where TState : notnull
            => this;

            public bool IsEnabled(LogLevel logLevel)
            => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception exception, Func<TState, Exception, string> formatter)
            {
                lock (logs)
                {
                    logs.Add($"{logLevel}: {formatter(state, exception)}");
                }
            }

            public void Dispose() { }
        }
    }
}