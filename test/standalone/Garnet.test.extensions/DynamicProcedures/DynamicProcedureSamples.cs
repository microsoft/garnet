// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using Garnet.common;
using Garnet.server;
using Tsavorite.core;

namespace Garnet.test.DynamicProcedures
{
    /// <summary>
    /// RINCR router: increments the key whose name the string key "router" holds. The router key is declared (read
    /// only); the target is found at run time and locked on first use.
    /// </summary>
    public sealed class RoutedIncr : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new()
        {
            Name = "RINCR",
            Arity = 2,
            KeySpecifications =
            [
                new RespCommandKeySpecification
                {
                    BeginSearch = new BeginSearchIndex(1),
                    FindKeys = new FindKeysRange(0, 1, 0),
                    Flags = KeySpecificationFlags.RO | KeySpecificationFlags.Access,
                }
            ],
        };

        public override DynamicProcedureOptions Options => new() { Mode = DynamicMode.Keyed };

        /// <summary>Number of times any instance's body ran (re-runs included).</summary>
        public static int Executions;

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            _ = Interlocked.Increment(ref Executions);
            var idx = 0;
            var router = GetNextArg(ref input, ref idx);
            if (api.GET(router, out var target) != GarnetStatus.OK)
                return false;
            _ = api.Increment(target, out var value, out _);
            WriteSimpleString(ref output, value.ToString());
            return true;
        }
    }

    /// <summary>
    /// XFER src dst amount: moves an amount between two integer keys, failing (before any write) on insufficient funds.
    /// No key is declared: both are locked as they are used.
    /// </summary>
    public sealed class Transfer : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "XFER", Arity = 4 };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var src = GetNextArg(ref input, ref idx);
            var dst = GetNextArg(ref input, ref idx);
            var amount = long.Parse(GetNextArg(ref input, ref idx).ReadOnlySpan);

            // Lock both before the first write, so a conflict on the second cannot leave a partial transfer
            ctx.Lock(src, LockType.Exclusive);
            ctx.Lock(dst, LockType.Exclusive);

            long balance = 0;
            if (api.GET(src, out var value) == GarnetStatus.OK)
                balance = long.Parse(value.ReadOnlySpan);
            if (balance < amount)
            {
                WriteError(ref output, "ERR insufficient funds");
                return true;
            }

            _ = api.Decrement(src, out _, out _, amount);
            _ = api.Increment(dst, out var newBalance, out _, amount);
            WriteSimpleString(ref output, newBalance.ToString());
            return true;
        }
    }

    /// <summary>State of group "lb": best score per board. Saved with every checkpoint.</summary>
    public sealed class LbState : IDynamicGroupState
    {
        public Dictionary<string, double> Best = [];
        public int SaveCount;
        public int LoadCount;

        public void Save(Stream stream)
        {
            SaveCount++;
            JsonSerializer.Serialize(stream, Best);
        }

        public void Load(Stream stream)
        {
            LoadCount++;
            Best = JsonSerializer.Deserialize<Dictionary<string, double>>(stream);
        }
    }

    /// <summary>LB.ADD board member delta: adds to a member's score and tracks the board's best score in group state.</summary>
    public sealed class LbAdd(LbState state) : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new()
        {
            Name = "LB.ADD",
            Arity = 4,
            KeySpecifications =
            [
                new RespCommandKeySpecification
                {
                    BeginSearch = new BeginSearchIndex(1),
                    FindKeys = new FindKeysRange(0, 1, 0),
                    Flags = KeySpecificationFlags.RW | KeySpecificationFlags.Update,
                }
            ],
        };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var board = GetNextArg(ref input, ref idx);
            var member = GetNextArg(ref input, ref idx);
            var delta = double.Parse(GetNextArg(ref input, ref idx).ReadOnlySpan);
            _ = api.SortedSetIncrement(board, delta, member, out var score, out _);
            var name = Encoding.UTF8.GetString(board.ReadOnlySpan);
            if (!state.Best.TryGetValue(name, out var top) || score > top)
                state.Best[name] = score;
            WriteSimpleString(ref output, "OK");
            return true;
        }
    }

    /// <summary>LB.BEST board: reads only the group state.</summary>
    public sealed class LbBest(LbState state) : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "LB.BEST", Arity = 2, Flags = RespCommandFlags.ReadOnly };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var name = Encoding.UTF8.GetString(GetNextArg(ref input, ref idx).ReadOnlySpan);
            if (!state.Best.TryGetValue(name, out var top))
                return false;
            WriteSimpleString(ref output, top.ToString(System.Globalization.CultureInfo.InvariantCulture));
            return true;
        }
    }

    /// <summary>
    /// DYN.CALL name [arg ...]: calls a dynamic procedure or built-in command through ctx.Call and returns its reply.
    /// </summary>
    public sealed class CallThrough : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "DYN.CALL", Arity = -2 };

        public DynamicCallFlags Flags { get; init; }

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var name = GetNextArg(ref input, ref idx);
            var args = new PinnedSpanByte[input.parseState.Count - 1];
            for (var i = 0; i < args.Length; i++)
                args[i] = GetNextArg(ref input, ref idx);

            DynamicReply reply;
            try
            {
                reply = ctx.Call(Flags, name.ReadOnlySpan, args);
            }
            catch (DynamicCallRejectedException ex)
            {
                WriteError(ref output, "REJECTED " + ex.Message);
                return true;
            }
            catch (DynamicBusyException ex)
            {
                WriteError(ref output, "BUSYCAUGHT " + ex.Reason);
                return true;
            }

            var resp = reply.Resp;
            output.MemoryOwner = MemoryPool.Rent(resp.Length);
            resp.CopyTo(output.MemoryOwner.Memory.Span);
            output.Length = resp.Length;
            return true;
        }
    }

    /// <summary>
    /// DYN.HOLD key millis: locks key exclusively (optionally after a write) and holds it for a while. Used to create
    /// contention deterministically.
    /// </summary>
    public sealed class HoldKey : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "DYN.HOLD", Arity = 3 };

        public static readonly ManualResetEventSlim Holding = new(false);
        public static readonly ManualResetEventSlim Release = new(false);

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var key = GetNextArg(ref input, ref idx);
            var millis = int.Parse(GetNextArg(ref input, ref idx).ReadOnlySpan);
            ctx.Lock(key, LockType.Exclusive);
            Holding.Set();
            _ = Release.Wait(millis);
            return true;
        }
    }

    /// <summary>
    /// DYN.WRITETHEN first second value: writes first, then second. With second contended, the write to second raises
    /// busy after the first write (a dirty invocation is not re-run); the procedure reports what happened.
    /// </summary>
    public sealed class WriteThen : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "DYN.WRITETHEN", Arity = 4 };

        public static int Executions;

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            _ = Interlocked.Increment(ref Executions);
            var idx = 0;
            var first = GetNextArg(ref input, ref idx);
            var second = GetNextArg(ref input, ref idx);
            var value = GetNextArg(ref input, ref idx);
            _ = api.SET(first, value);
            try
            {
                _ = api.SET(second, value);
            }
            catch (DynamicBusyException)
            {
                WriteSimpleString(ref output, $"BUSY dirty={ctx.IsDirty} attempt={ctx.Attempt}");
                return true;
            }
            WriteSimpleString(ref output, $"DONE attempt={ctx.Attempt}");
            return true;
        }
    }

    /// <summary>DYN.READTHEN key: reads key (late lock, no declared keys) and reports the attempt number.</summary>
    public sealed class ReadThen : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "DYN.READTHEN", Arity = 2 };

        public static int Executions;

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            _ = Interlocked.Increment(ref Executions);
            var idx = 0;
            var key = GetNextArg(ref input, ref idx);
            var status = api.GET(key, out var value);
            WriteSimpleString(ref output, $"{(status == GarnetStatus.OK ? Encoding.UTF8.GetString(value.ReadOnlySpan) : "nil")} attempt={ctx.Attempt}");
            return true;
        }
    }

    /// <summary>DYN.THROW key: writes key and then throws.</summary>
    public sealed class WriteAndThrow : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "DYN.THROW", Arity = 2 };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var key = GetNextArg(ref input, ref idx);
            _ = api.SET(key, key);
            throw new InvalidOperationException("boom");
        }
    }

    /// <summary>DYN.POST target key value [delayMs]: posts "target key value" to run after this invocation.</summary>
    public sealed class Poster : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "DYN.POST", Arity = -4 };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var target = GetNextArg(ref input, ref idx);
            var key = GetNextArg(ref input, ref idx);
            var value = GetNextArg(ref input, ref idx);
            var delay = input.parseState.Count > 3 ? int.Parse(GetNextArg(ref input, ref idx).ReadOnlySpan) : 0;
            var posted = delay > 0
                ? ctx.PostAfter(TimeSpan.FromMilliseconds(delay), target.ReadOnlySpan, key, value)
                : ctx.Post(target.ReadOnlySpan, key, value);
            WriteSimpleString(ref output, posted ? "POSTED" : "FULL");
            return true;
        }
    }

    /// <summary>DYN.SET key value: sets a key; records the thread it ran on.</summary>
    public sealed class SetKey : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new()
        {
            Name = "DYN.SET",
            Arity = 3,
            KeySpecifications =
            [
                new RespCommandKeySpecification
                {
                    BeginSearch = new BeginSearchIndex(1),
                    FindKeys = new FindKeysRange(0, 1, 0),
                    Flags = KeySpecificationFlags.RW | KeySpecificationFlags.Update,
                }
            ],
        };

        public static volatile string LastThreadName;

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            LastThreadName = Thread.CurrentThread.Name;
            var idx = 0;
            var key = GetNextArg(ref input, ref idx);
            var value = GetNextArg(ref input, ref idx);
            _ = api.SET(key, value);
            return true;
        }
    }

    /// <summary>
    /// DYN.SCAN op pattern [key]: the keyspace as the facade's scans see it. op is KEYS, SCAN (cursor batches of three,
    /// run to the end) or DBSIZE. With key, that key is written first: the scan then runs past a lock of the
    /// invocation's own, in an invocation that can no longer be re-run.
    /// </summary>
    public sealed class ScanKeys : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new() { Name = "DYN.SCAN", Arity = -3 };

        public static int Executions;

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            _ = Interlocked.Increment(ref Executions);
            var idx = 0;
            var op = Encoding.ASCII.GetString(GetNextArg(ref input, ref idx).ReadOnlySpan).ToUpperInvariant();
            var pattern = GetNextArg(ref input, ref idx);
            if (input.parseState.Count > 2)
                _ = api.SET(GetNextArg(ref input, ref idx), pattern);

            List<byte[]> keys;
            try
            {
                switch (op)
                {
                    case "DBSIZE":
                        WriteSimpleString(ref output, api.DbSize().ToString());
                        return true;
                    case "KEYS":
                        keys = api.Keys(pattern);
                        break;
                    default:
                        keys = [];
                        long cursor = 0;
                        do
                        {
                            api.Scan(pattern, cursor, keys, out cursor, count: 3);
                        } while (cursor != 0);
                        break;
                }
            }
            catch (DynamicCallRejectedException ex)
            {
                WriteError(ref output, "REJECTED " + ex.Message);
                return true;
            }
            catch (DynamicBusyException)
            {
                WriteSimpleString(ref output, $"BUSY dirty={ctx.IsDirty} attempt={ctx.Attempt}");
                return true;
            }

            // A scan may return a key twice
            var names = new SortedSet<string>(StringComparer.Ordinal);
            foreach (var key in keys)
                _ = names.Add(Encoding.UTF8.GetString(key));
            WriteSimpleString(ref output, names.Count == 0 ? "(none)" : string.Join(",", names));
            return true;
        }
    }
}