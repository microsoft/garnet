// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server;
using GarnetJSON;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test
{
    /// <summary>
    /// Validates that data matches the deterministic pattern (i % 251) used by scratch buffer tests.
    /// </summary>
    internal static class ScratchBufferTestHelper
    {
        internal static bool ValidateContent(ReadOnlySpan<byte> data)
        {
            if (data.Length == 0) return false;
            for (int i = 0; i < data.Length; i++)
            {
                if (data[i] != (byte)(i % 251))
                    return false;
            }
            return true;
        }
    }

    public class LargeGet : CustomProcedure
    {
        public override bool Execute<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            var offset = 0;
            var key = GetNextArg(ref procInput, ref offset);

            // Test SBA offset management: GET output goes to ScratchBufferAllocator
            for (var i = 0; i < 120_000; i++)
            {
                garnetApi.GET(key, out PinnedSpanByte outval);
                if (i % 100 == 0)
                    garnetApi.ResetScratchBuffer();
            }

            garnetApi.GET(key, out PinnedSpanByte outval1);
            garnetApi.GET(key, out PinnedSpanByte outval2);
            garnetApi.ResetScratchBuffer();

            var hashKey = GetNextArg(ref procInput, ref offset);
            var field = GetNextArg(ref procInput, ref offset);
            garnetApi.HashGet(hashKey, field, out var value);
            if (!ScratchBufferTestHelper.ValidateContent(value.ReadOnlySpan))
            {
                WriteError(ref output, "ERR HashGet returned corrupted data");
                return false;
            }
            garnetApi.ResetScratchBuffer();

            return true;
        }
    }

    public class LargeGetTxn : CustomTransactionProcedure
    {
        public override bool Prepare<TGarnetReadApi>(TGarnetReadApi api, ref CustomProcedureInput procInput)
        {
            int offset = 0;
            AddKey(GetNextArg(ref procInput, ref offset), LockType.Shared, StoreType.Main);
            return true;
        }

        public override void Main<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            int offset = 0;
            var key = GetNextArg(ref procInput, ref offset);

            // Test SBA offset management: GET output goes to ScratchBufferAllocator
            for (int i = 0; i < 120_000; i++)
            {
                garnetApi.GET(key, out PinnedSpanByte outval);
                if (i % 100 == 0)
                    garnetApi.ResetScratchBuffer();
            }
        }
    }

    public class OutOfOrderFreeBuffer : CustomProcedure
    {
        public override bool Execute<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            var offset = 0;
            var key = GetNextArg(ref procInput, ref offset);

            // Test scratch buffer reset with GET (output goes to ScratchBufferAllocator)
            garnetApi.GET(key, out PinnedSpanByte outval1);
            garnetApi.GET(key, out PinnedSpanByte outval2);

            // Verify GET results contain valid data (i % 251 pattern)
            if (!ScratchBufferTestHelper.ValidateContent(outval1.ReadOnlySpan))
            {
                WriteError(ref output, "ERR GET returned corrupted data for outval1");
                return false;
            }

            // Verify both results are identical (validates data integrity)
            if (!outval1.ReadOnlySpan.SequenceEqual(outval2.ReadOnlySpan))
            {
                WriteError(ref output, "ERR GET results should be identical");
                return false;
            }

            // Reset scratch buffer (full reset, discards all GET results)
            garnetApi.ResetScratchBuffer();

            return true;
        }
    }

    public class InvalidCommandProc : CustomProcedure
    {
        public override bool Execute<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            var offset = 0;
            var key = GetNextArg(ref procInput, ref offset);

            if (ParseCustomRawStringCommand("INVALIDCMD", out var _output))
            {
                WriteError(ref output, "ERR ExecuteCustomCommand should have failed");
            }
            else
            {
                WriteSimpleString(ref output, "OK");
            }

            return true;
        }
    }

    /// <summary>
    /// Runs a custom raw string command with two arguments; replies OK, or with the command's error if it fails.
    /// </summary>
    /// <remarks>
    /// Format: INVOKERAWSTRING command key arg1 arg2
    /// </remarks>
    public class InvokeRawStringCommandProc : CustomProcedure
    {
        public override bool Execute<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            var offset = 0;
            var command = Encoding.ASCII.GetString(GetNextArg(ref procInput, ref offset).ReadOnlySpan);
            var key = GetNextArg(ref procInput, ref offset);
            PinnedSpanByte[] args = [GetNextArg(ref procInput, ref offset), GetNextArg(ref procInput, ref offset)];

            if (!ParseCustomRawStringCommand(command, out var rawStringCommand))
                return false;

            if (!ExecuteCustomRawStringCommand(garnetApi, rawStringCommand, key, args, out var commandOutput))
            {
                // The output is the error, prefixed by '-'
                WriteError(ref output, Encoding.ASCII.GetString(commandOutput.ReadOnlySpan[1..]));
                return false;
            }

            WriteSimpleString(ref output, "OK");
            return true;
        }
    }

    /// <summary>
    /// Runs a custom object command; replies with the command's RESP output as a bulk string, or with the command's error if it fails.
    /// </summary>
    /// <remarks>
    /// Format: INVOKEOBJECT command key [arg ...]
    /// </remarks>
    public class InvokeObjectCommandProc : CustomProcedure
    {
        public override bool Execute<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            var offset = 0;
            var command = Encoding.ASCII.GetString(GetNextArg(ref procInput, ref offset).ReadOnlySpan);
            var key = GetNextArg(ref procInput, ref offset);
            var args = new List<PinnedSpanByte>();
            PinnedSpanByte arg;
            while ((arg = GetNextArg(ref procInput, ref offset)).Length > 0)
                args.Add(arg);

            if (!ParseCustomObjectCommand(command, out var objectCommand))
                return false;

            if (!ExecuteCustomObjectCommand(garnetApi, objectCommand, key, [.. args], out var commandOutput))
            {
                // The output is the error, prefixed by '-'
                WriteError(ref output, Encoding.ASCII.GetString(commandOutput.ReadOnlySpan[1..]));
                return false;
            }

            WriteBulkString(ref output, commandOutput.Span);
            return true;
        }
    }

    public class CustomIncrProc : CustomProcedure
    {
        public override bool Execute<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            var offset = 0;
            var keyToIncrement = GetNextArg(ref procInput, ref offset);

            // should update etag invisibly
            garnetApi.Increment(keyToIncrement, out long _, out _, 1);

            var keyToReturn = GetNextArg(ref procInput, ref offset);
            garnetApi.GET(keyToReturn, out PinnedSpanByte outval);
            WriteBulkString(ref output, outval.Span);
            return true;
        }
    }

    public class RandomSubstituteOrExpandValForKeyTxn : CustomTransactionProcedure
    {
        public override bool Prepare<TGarnetReadApi>(TGarnetReadApi api, ref CustomProcedureInput procInput)
        {
            int offset = 0;
            AddKey(GetNextArg(ref procInput, ref offset), LockType.Exclusive, StoreType.Main);
            AddKey(GetNextArg(ref procInput, ref offset), LockType.Exclusive, StoreType.Main);
            return true;
        }

        public override unsafe void Main<TGarnetApi>(TGarnetApi garnetApi, ref CustomProcedureInput procInput, ref MemoryResult<byte> output)
        {
            Random rnd = new Random();

            int offset = 0;
            var key = GetNextArg(ref procInput, ref offset);

            // key will have an etag associated with it already but the transaction should not be able to see it.
            // if the transaction needs to see it, then it can send GET with cmd as GETWITHETAG
            garnetApi.GET(key, out PinnedSpanByte outval);

            List<byte> valueToMessWith = outval.ToArray().ToList();

            // random decision of either substitute, expand, or reduce value
            char randChar = (char)('a' + rnd.Next(0, 26));
            int decision = rnd.Next(0, 100);
            if (decision < 33)
            {
                // substitute
                int idx = rnd.Next(0, valueToMessWith.Count);
                valueToMessWith[idx] = (byte)randChar;
            }
            else if (decision < 66)
            {
                valueToMessWith.Add((byte)randChar);
            }
            else
            {
                valueToMessWith.RemoveAt(valueToMessWith.Count - 1);
            }

            StringInput input = new StringInput(RespCommand.SETWITHETAG);

            fixed (byte* valuePtr = valueToMessWith.ToArray())
            {
                PinnedSpanByte valForKey1 = PinnedSpanByte.FromPinnedPointer(valuePtr, valueToMessWith.Count);
                input.parseState.InitializeWithArgument(valForKey1);
                var etagOutput = new StringOutput();
                garnetApi.SET_ETagConditional(key, ref input, ref etagOutput);
            }

            var keyToIncrment = GetNextArg(ref procInput, ref offset);

            // non-ETag commands are ETag-blind
            garnetApi.Increment(keyToIncrment, out long _, out _, 1);
        }
    }

    public sealed class CustomNotFoundFactory : CustomObjectFactory
    {
        public override CustomObjectBase Create(byte type) => null;
        public override CustomObjectBase Deserialize(byte type, BinaryReader reader) => null;
    }

    public sealed class CustomNotFoundFunctions : CustomObjectFunctions
    {
        public override void NotFound(ReadOnlySpan<byte> key, ref ObjectInput input, ref RespMemoryWriter writer)
        {
            writer.WriteBulkString(Encoding.UTF8.GetBytes($"Did not find: {Encoding.UTF8.GetString(key)}"));
        }
    }

    public sealed class CustomNotFoundStringFunctions : CustomRawStringFunctions
    {
        public override bool CopyUpdater(ReadOnlySpan<byte> key, ref StringInput input, ReadOnlySpan<byte> oldValue, Span<byte> newValue, ref RespMemoryWriter writer, ref RMWInfo rmwInfo) => throw new NotImplementedException();
        public override int GetInitialLength(ref StringInput input) => throw new NotImplementedException();
        public override int GetLength(ReadOnlySpan<byte> value, ref StringInput input) => throw new NotImplementedException();
        public override bool InitialUpdater(ReadOnlySpan<byte> key, ref StringInput input, Span<byte> value, ref RespMemoryWriter writer, ref RMWInfo rmwInfo) => throw new NotImplementedException();
        public override bool InPlaceUpdater(ReadOnlySpan<byte> key, ref StringInput input, Span<byte> value, ref int valueLength, ref RespMemoryWriter writer, ref RMWInfo rmwInfo) => throw new NotImplementedException();

        public override bool Reader(ReadOnlySpan<byte> key, ref StringInput input, ReadOnlySpan<byte> value, ref RespMemoryWriter writer, ref ReadInfo readInfo) => throw new NotImplementedException();

        public override void NotFound(ReadOnlySpan<byte> key, ref StringInput input, ref RespMemoryWriter writer)
        {
            writer.WriteBulkString(Encoding.UTF8.GetBytes($"Did not find: {Encoding.UTF8.GetString(key)}"));
        }
    }

    /// <summary>
    /// Custom object command whose NotFound writes nothing
    /// </summary>
    public sealed class EmptyNotFoundFunctions : CustomObjectFunctions
    {
        public override void NotFound(ReadOnlySpan<byte> key, ref ObjectInput input, ref RespMemoryWriter writer)
        {
        }
    }

    /// <summary>
    /// Custom raw string command whose NotFound writes nothing
    /// </summary>
    public sealed class EmptyNotFoundStringFunctions : CustomRawStringFunctions
    {
        public override bool CopyUpdater(ReadOnlySpan<byte> key, ref StringInput input, ReadOnlySpan<byte> oldValue, Span<byte> newValue, ref RespMemoryWriter writer, ref RMWInfo rmwInfo) => throw new NotImplementedException();
        public override int GetInitialLength(ref StringInput input) => throw new NotImplementedException();
        public override int GetLength(ReadOnlySpan<byte> value, ref StringInput input) => throw new NotImplementedException();
        public override bool InitialUpdater(ReadOnlySpan<byte> key, ref StringInput input, Span<byte> value, ref RespMemoryWriter writer, ref RMWInfo rmwInfo) => throw new NotImplementedException();
        public override bool InPlaceUpdater(ReadOnlySpan<byte> key, ref StringInput input, Span<byte> value, ref int valueLength, ref RespMemoryWriter writer, ref RMWInfo rmwInfo) => throw new NotImplementedException();

        public override bool Reader(ReadOnlySpan<byte> key, ref StringInput input, ReadOnlySpan<byte> value, ref RespMemoryWriter writer, ref ReadInfo readInfo) => throw new NotImplementedException();

        public override void NotFound(ReadOnlySpan<byte> key, ref StringInput input, ref RespMemoryWriter writer)
        {
        }
    }

    [TestFixture]
    public class RespCustomCommandTests : TestBase
    {
        GarnetServer server;
        private string _extTestDir1;
        private string _extTestDir2;

        [SetUp]
        public void Setup()
        {
            _extTestDir1 = Path.Combine(TestUtils.MethodTestDir, "test1");
            _extTestDir2 = Path.Combine(TestUtils.MethodTestDir, "test2");

            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir,
                disablePubSub: true,
                enableModuleCommand: Garnet.server.Auth.Settings.ConnectionProtectionOption.Yes,
                extensionBinPaths: [_extTestDir1, _extTestDir2],
                extensionAllowUnsignedAssemblies: true);
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server.Dispose();
            TestUtils.OnTearDown(waitForDelete: true);
            TestUtils.DeleteDirectory(Directory.GetParent(_extTestDir1)?.FullName);
        }

        [Test]
        public void CustomCommandTest1()
        {
            // Register sample custom command (SETIFPM = "set if prefix match")
            int x = server.Register.NewCommand("SETIFPM", CommandType.ReadModifyWrite, new SetIfPMCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "mykey";
            string origValue = "foovalue0";
            db.StringSet(key, origValue);

            string newValue1 = "foovalue1";
            db.Execute("SETIFPM", key, newValue1, "foo");

            // This conditional set should pass (prefix matches)
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue);

            // This conditional set should fail (prefix does not match)
            string newValue2 = "foovalue2";
            db.Execute("SETIFPM", key, newValue2, "bar");

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue);

            // This conditional set should pass (prefix matches)
            // New value is smaller than existing
            string newValue3 = "fooval3";
            db.Execute("SETIFPM", key, newValue3, "foo");

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue3, retValue);


            // This conditional set should pass (prefix matches)
            // New value is smaller than existing
            string newValue4 = "foolargervalue4";
            db.Execute("SETIFPM", key, newValue4, "foo");

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue4, retValue);
        }

        [Test]
        public void CustomCommandTest2()
        {
            // Register custom command on raw strings (SETWPIFPGT = "set with prefix, if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            var origValue = "foovalue0";

            // This conditional set should fail (wrong prefix size)
            bool exception = false;
            try
            {
                db.Execute("SETWPIFPGT", key, origValue, "foo");
            }
            catch (Exception ex)
            {
                exception = true;
                ClassicAssert.AreEqual(SetWPIFPGTCustomCommand.PrefixError, ex.Message);
            }
            ClassicAssert.IsTrue(exception);
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(null, retValue);

            // This conditional set should pass (nothing there to begin with)
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes((long)0));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(retValue.Substring(8), origValue);

            // This conditional set should fail (wrong prefix size)
            var newValue1 = "foovalue1";
            exception = false;
            try
            {
                db.Execute("SETWPIFPGT", key, newValue1, "foobar123");
            }
            catch (Exception ex)
            {
                exception = true;
                ClassicAssert.AreEqual(SetWPIFPGTCustomCommand.PrefixError, ex.Message);
            }
            ClassicAssert.IsTrue(exception);
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(retValue.Substring(8), origValue);

            // This conditional set should pass (prefix is greater)
            db.Execute("SETWPIFPGT", key, newValue1, BitConverter.GetBytes((long)1));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.Substring(8));

            // This conditional set should fail (prefix is not greater)
            var newValue2 = "foovalue2";
            db.Execute("SETWPIFPGT", key, newValue2, BitConverter.GetBytes((long)1));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.Substring(8));

            // This conditional set should pass (prefix is greater)
            // New value is smaller than existing
            var newValue3 = "fooval3";
            db.Execute("SETWPIFPGT", key, newValue3, BitConverter.GetBytes((long)3));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue3, retValue.Substring(8));

            // This conditional set should pass (prefix is greater)
            // New value is larger than existing
            var newValue4 = "foolargervalue4";
            db.Execute("SETWPIFPGT", key, newValue4, BitConverter.GetBytes((long)4));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue4, retValue.Substring(8));

            // This conditional set should pass (prefix is greater)
            var newValue5 = "foolargervalue4";
            db.Execute("SETWPIFPGT", key, newValue4, BitConverter.GetBytes(long.MaxValue));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue5, retValue.Substring(8));
        }

        [Test]
        public void CustomCommandTest3()
        {
            // Register custom command on raw strings (SETWPIFPGT = "set with prefix, if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            var origValue = "foovalue0";

            // This conditional set should pass (nothing there to begin with)
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes((long)0));
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(retValue.Substring(8), origValue);

            db.KeyExpire(key, TimeSpan.FromSeconds(1));
            Thread.Sleep(1100);

            // Key expired, return fails
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(null, retValue);

            // This conditional set should pass (nothing there to begin with)
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes((long)1));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(origValue, retValue.Substring(8));
        }

        [Test]
        public void CustomCommandTest4()
        {
            // Register custom command on raw strings (SETWPIFPGT = "set with prefix, if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            var origValue = "foovalue0";

            // This conditional set should pass (nothing there to begin with)
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes((long)0));
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(retValue.Substring(8), origValue);

            db.KeyExpire(key, TimeSpan.FromSeconds(100));

            // Key not expired
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(retValue.Substring(8), origValue);

            // This conditional set should pass
            var newValue2 = "foovalue2";
            db.Execute("SETWPIFPGT", key, newValue2, BitConverter.GetBytes((long)1));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue2, retValue.Substring(8));
        }

        [Test]
        public void CustomCommandTest5()
        {
            // Register custom command on raw strings (SETWPIFPGT = "set with prefix, if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var key = "mykey";
            var origValue = "foovalue0";

            // This conditional set should pass (nothing there to begin with)
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes((long)0));
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(retValue.Substring(8), origValue);

            db.KeyExpire(key, TimeSpan.FromSeconds(100));

            // This conditional set should pass
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes((long)1));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(origValue, retValue.Substring(8));

            // Expiration should survive operation
            var ttl = db.KeyTimeToLive(key);
            ClassicAssert.IsTrue(ttl > TimeSpan.FromSeconds(10));

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(retValue.Substring(8), origValue);

            // This conditional set should pass
            var newValue2 = "foovalue2";
            db.Execute("SETWPIFPGT", key, newValue2, BitConverter.GetBytes((long)2));

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue2, retValue.Substring(8));
        }

        [Test]
        public void CustomCommandTest6()
        {
            // Register sample custom command (SETIFPM = "set if prefix match")
            server.Register.NewCommand("DELIFM", CommandType.ReadModifyWrite, new DeleteIfMatchCustomCommand(), new RespCommandsInfo { Arity = 3 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "mykey";
            string origValue = "foovalue0";
            db.StringSet(key, origValue);

            // DELIFM with different value
            string newValue1 = "foovalue1";
            db.Execute("DELIFM", key, newValue1);

            // Delete should not have happened, as value does not match
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(origValue, retValue);

            // DELIFM with same value
            db.Execute("DELIFM", key, origValue);

            // Delete should have happened, as value matches
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(null, retValue);
        }

        [Test]
        public async Task CustomCommandCaseInsensitiveTest()
        {
            server.Register.NewCommand("A.SETIFPM", CommandType.ReadModifyWrite, new SetIfPMCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var c = TestUtils.GetGarnetClientSession();
            c.Connect();

            var key = "mykey";
            var origValue = "foovalue0";
            c.Execute("SET", key, origValue);

            var newValue1 = "foovalue1";
            var response = await c.ExecuteAsync("a.setifpm", key, newValue1, "foo").ConfigureAwait(false);
            // Test the command was recognized.
            ClassicAssert.AreEqual("OK", response);

            // Test the command did something.
            var retValue = await c.ExecuteAsync("GET", key).ConfigureAwait(false);
            ClassicAssert.AreEqual(newValue1, retValue);
        }

        [Test]
        public void CustomObjectCommandTest1()
        {
            // Register sample custom command on object
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string mainkey = "key";

            string key1 = "mykey1";
            string value1 = "foovalue1";
            db.Execute("MYDICTSET", mainkey, key1, value1);

            var retValue = db.Execute("MYDICTGET", mainkey, key1);
            ClassicAssert.AreEqual(value1, (string)retValue);

            var result = db.Execute("MEMORY", "USAGE", mainkey);
            var actualValue = ResultType.Integer == result.Resp2Type ? Int32.Parse(result.ToString()) : -1;
            var expectedResponse = 304;
            ClassicAssert.AreEqual(expectedResponse, actualValue);

            string key2 = "mykey2";
            string value2 = "foovalue2";
            db.Execute("MYDICTSET", mainkey, key2, value2);

            retValue = db.Execute("MYDICTGET", mainkey, key2);
            ClassicAssert.AreEqual(value2, (string)retValue);

            result = db.Execute("MEMORY", "USAGE", mainkey);
            actualValue = ResultType.Integer == result.Resp2Type ? Int32.Parse(result.ToString()) : -1;
            expectedResponse = 440;
            ClassicAssert.AreEqual(expectedResponse, actualValue);
        }

        [Test]
        public void CustomCommandSetWhileKeyHasTtlTest()
        {
            // Register sample custom command (SETWPIFPGT = "set if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int expire = 5;
            string key = "mykey";
            string origValue = "foovalue0";
            long prefix = 0;
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes(prefix));
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(origValue, retValue.Substring(8));

            db.KeyExpire(key, TimeSpan.FromSeconds(expire));
            var time = db.KeyTimeToLive(key);
            ClassicAssert.IsTrue(time.Value.TotalSeconds > 0);

            // This conditional set should pass (new prefix is greater)
            string newValue1 = "foovalue1";
            prefix = 1;
            db.Execute("SETWPIFPGT", key, newValue1, BitConverter.GetBytes(prefix));
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.Substring(8));

            Thread.Sleep((expire + 1) * 1000);
            string value = db.StringGet(key);
            ClassicAssert.AreEqual(null, value);
        }

        [Test]
        public void CustomCommandSetAfterKeyDeletedWithTtlTest()
        {
            // Register sample custom command (SETWPIFPGT = "set if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int expire = 1;
            string key = "mykey";
            string origValue = "foovalue0";
            long prefix = 0;
            db.Execute("SETWPIFPGT", key, origValue, BitConverter.GetBytes(prefix));

            db.KeyExpire(key, TimeSpan.FromSeconds(expire));

            // Key should expire
            Thread.Sleep((expire + 1) * 1000);
            string value = db.StringGet(key);
            ClassicAssert.AreEqual(null, value);

            // Setting on they key that was deleted with a custom command should succeed
            string newValue1 = "foovalue10";
            prefix = 1;
            db.Execute("SETWPIFPGT", key, newValue1, BitConverter.GetBytes(prefix));
            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.Substring(8));
        }

        [Test]
        public void CustomObjectCommandTest2()
        {
            // Register sample custom command on object
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string mainkey = "key";

            string key1 = "mykey1";
            string value1 = "foovalue1";
            db.Execute("MYDICTSET", mainkey, key1, value1);

            var retValue = db.Execute("MYDICTGET", mainkey, key1);
            ClassicAssert.AreEqual(value1, (string)retValue);

            db.KeyExpire(mainkey, TimeSpan.FromSeconds(1));
            Thread.Sleep(1100);

            retValue = db.Execute("MYDICTGET", mainkey, key1);
            ClassicAssert.AreEqual(null, (string)retValue);

            string key2 = "mykey2";
            string value2 = "foovalue2";
            db.Execute("MYDICTSET", mainkey, key2, value2);

            retValue = db.Execute("MYDICTGET", mainkey, key1);
            ClassicAssert.AreEqual(null, (string)retValue);

            retValue = db.Execute("MYDICTGET", mainkey, key2);
            ClassicAssert.AreEqual(value2, (string)retValue);
        }

        [Test]
        public void RecoveryWithUnregisteredCustomObjectKeepsOtherKeys()
        {
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.Execute("MYDICTSET", "dict", "field", "value");
                db.StringSet("string", "value");
                db.Execute("SAVE");
            }
            server.Dispose(false);

            // Without the type the dictionary loads as null, and recovery goes on: the other keys are recovered, and so is the next checkpoint
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, failOnRecoveryError: true);
            server.Start();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual("value", (string)db.StringGet("string"));
                db.StringSet("other", "1");
                db.Execute("SAVE");
            }
            server.Dispose(false);

            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, failOnRecoveryError: true);
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });
            server.Start();

            using var recovered = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var recoveredDb = recovered.GetDatabase(0);
            ClassicAssert.AreEqual("value", (string)recoveredDb.StringGet("string"));
            ClassicAssert.AreEqual("1", (string)recoveredDb.StringGet("other"));
        }

        [Test]
        public void CustomObjectCommandTest3()
        {
            // Register sample custom command on object
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var mainkey = "key";

            var key1 = "mykey1";
            var value1 = "foovalue1";
            db.ListLeftPush(mainkey, value1);

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("MYDICTGET", mainkey, key1));
            var expectedError = Encoding.ASCII.GetString(CmdStrings.RESP_ERR_WRONG_TYPE);
            ClassicAssert.IsNotNull(ex);
            ClassicAssert.AreEqual(expectedError, ex.Message);

            var deleted = db.KeyDelete(mainkey);
            ClassicAssert.IsTrue(deleted);
            db.Execute("MYDICTSET", mainkey, key1, value1);

            ex = Assert.Throws<RedisServerException>(() => db.ListLeftPush(mainkey, value1));
            ClassicAssert.IsNotNull(ex);
            ClassicAssert.AreEqual(expectedError, ex.Message);
        }

        [Test]
        public void CustomObjectCommandTest4()
        {
            // Register sample custom command on object 1
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });

            // Register sample custom command on object 2
            var jsonFactory = new GarnetJsonObjectFactory();
            server.Register.NewCommand("JSON.SET", CommandType.ReadModifyWrite, jsonFactory, new JsonSET());
            server.Register.NewCommand("JSON.GET", CommandType.Read, jsonFactory, new JsonGET());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            // Test custom commands of object 1 
            var mainkey = "key";

            var key1 = "mykey1";
            var value1 = "foovalue1";
            db.Execute("MYDICTSET", mainkey, key1, value1);

            var retValue = db.Execute("MYDICTGET", mainkey, key1);
            ClassicAssert.AreEqual(value1, (string)retValue);

            var key2 = "mykey2";
            var value2 = "foovalue2";
            db.Execute("MYDICTSET", mainkey, key2, value2);

            retValue = db.Execute("MYDICTGET", mainkey, key2);
            ClassicAssert.AreEqual(value2, (string)retValue);

            // Test custom commands of object 2
            db.Execute("JSON.SET", "k1", "$", "{\"f1\": {\"a\":1}, \"f2\":{\"a\":2}}");
            var result = db.Execute("JSON.GET", "k1");
            ClassicAssert.AreEqual("{\"f1\":{\"a\":1},\"f2\":{\"a\":2}}", result.ToString());
        }

        [Test]
        public async Task CustomCommandSetFollowedByTtlTestAsync()
        {
            // Register sample custom command (SETWPIFPGT = "set if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            int expire = 180;
            string key = "mykeyKeyExpire";
            string origValue = "foovalue0";
            long prefix = 0;

            await db.ExecuteAsync("SETWPIFPGT", key, origValue, BitConverter.GetBytes(prefix)).ConfigureAwait(false);
            await db.KeyExpireAsync(key, TimeSpan.FromMinutes(expire)).ConfigureAwait(false);

            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(origValue, retValue.Substring(8));

            string newValue1 = "foovalue10";
            prefix = 1;
            await db.ExecuteAsync("SETWPIFPGT", key, newValue1, BitConverter.GetBytes(prefix)).ConfigureAwait(false);
            await db.KeyExpireAsync(key, TimeSpan.FromMinutes(expire)).ConfigureAwait(false);

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.Substring(8));
        }

        [Test]
        public async Task CustomCommandSetWithCustomExpirationTestAsync()
        {
            // Register sample custom command (SETWPIFPGT = "set if prefix greater than")
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 },
                expirationTicks: TimeSpan.FromSeconds(4).Ticks); // provide default expiration at registration time

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            string key = "mykeyCommandExpire";
            string origValue = "foovalue0";
            long prefix = 0;

            await db.ExecuteAsync("SETWPIFPGT", key, origValue, BitConverter.GetBytes(prefix)).ConfigureAwait(false);

            string retValue = db.StringGet(key);
            ClassicAssert.AreEqual(origValue, retValue.Substring(8));

            string newValue1 = "foovalue10";
            prefix = 1;
            await db.ExecuteAsync("SETWPIFPGT", key, newValue1, BitConverter.GetBytes(prefix)).ConfigureAwait(false);

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.Substring(8));

            Thread.Sleep(5000);

            // should be expired now
            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(null, retValue);
        }

        /// <summary>
        /// A custom command whose expiration is past the representable time replies with an error and writes nothing,
        /// whether run directly or from a procedure.
        /// </summary>
        [Test]
        public void CustomCommandWithUnrepresentableExpirationIsRejected()
        {
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 },
                expirationTicks: long.MaxValue);
            server.Register.NewProcedure("INVOKERAWSTRING", () => new InvokeRawStringCommandProc());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var prefix = BitConverter.GetBytes(0L);

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("SETWPIFPGT", "key", "value", prefix));
            ClassicAssert.AreEqual("ERR invalid expire time in 'setwpifpgt' command", ex.Message);
            ex = Assert.Throws<RedisServerException>(() => db.Execute("INVOKERAWSTRING", "SETWPIFPGT", "key", "value", prefix));
            ClassicAssert.AreEqual("ERR invalid expire time in 'setwpifpgt' command", ex.Message);

            ClassicAssert.IsFalse(db.KeyExists("key"));
        }

        /// <summary>
        /// A custom command keeps a key's expiration by default, including when the record is copied from the read-only region.
        /// </summary>
        [Test]
        public void CustomCommandKeepsExpiration([Values] bool readOnlyRegion)
        {
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var store = server.Provider.StoreWrapper.store;

            _ = db.Execute("SETWPIFPGT", "key", "v1", BitConverter.GetBytes(1L));
            ClassicAssert.IsTrue(db.KeyExpire("key", TimeSpan.FromMinutes(10)));
            if (readOnlyRegion)
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

            _ = db.Execute("SETWPIFPGT", "key", "v2", BitConverter.GetBytes(2L));

            var value = (byte[])db.StringGet("key");
            ClassicAssert.AreEqual("v2", Encoding.ASCII.GetString(value, 8, value.Length - 8));
            var ttl = db.KeyTimeToLive("key");
            ClassicAssert.IsNotNull(ttl);
            ClassicAssert.Greater(ttl.Value, TimeSpan.FromMinutes(9));
        }

        /// <summary>
        /// A custom command registered to remove the expiration creates keys without one, and removes it from existing keys
        /// in place or when the record is copied from the read-only region.
        /// </summary>
        [Test]
        public void CustomCommandRemovesExpiration([Values] bool readOnlyRegion)
        {
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 },
                expirationTicks: -1);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var store = server.Provider.StoreWrapper.store;

            _ = db.Execute("SETWPIFPGT", "key", "v1", BitConverter.GetBytes(1L));
            ClassicAssert.IsTrue(db.KeyExists("key"));
            ClassicAssert.IsNull(db.KeyTimeToLive("key"));

            ClassicAssert.IsTrue(db.KeyExpire("key", TimeSpan.FromMinutes(10)));
            if (readOnlyRegion)
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

            _ = db.Execute("SETWPIFPGT", "key", "v2", BitConverter.GetBytes(2L));
            ClassicAssert.IsTrue(db.KeyExists("key"));
            ClassicAssert.IsNull(db.KeyTimeToLive("key"));
        }

        /// <summary>
        /// A custom read-modify-write command on a key of another type replies WRONGTYPE without running, whether run directly or from a procedure.
        /// </summary>
        [Test]
        public void CustomCommandOnKeyOfAnotherTypeIsWrongType()
        {
            server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite, new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewProcedure("INVOKERAWSTRING", () => new InvokeRawStringCommandProc());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            _ = db.ListLeftPush("list", "a");
            var prefix = BitConverter.GetBytes(1L);

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("SETWPIFPGT", "list", "value", prefix));
            ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_WRONG_TYPE), ex.Message);
            ex = Assert.Throws<RedisServerException>(() => db.Execute("INVOKERAWSTRING", "SETWPIFPGT", "list", "value", prefix));
            ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_WRONG_TYPE), ex.Message);

            ClassicAssert.AreEqual(1, db.ListLength("list"));
        }

        /// <summary>
        /// A custom object command on a key of another type replies WRONGTYPE without running, whether run directly or from a procedure.
        /// </summary>
        [Test]
        [TestCase(RedisType.String)]
        [TestCase(RedisType.Hash)]
        public void CustomObjectCommandOnKeyOfAnotherTypeIsWrongType(RedisType type)
        {
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });
            server.Register.NewProcedure("INVOKEOBJECT", () => new InvokeObjectCommandProc());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            if (type == RedisType.String)
                _ = db.StringSet("key", "value");
            else
                _ = db.HashSet("key", "field", "value");

            var wrongType = Encoding.ASCII.GetString(CmdStrings.RESP_ERR_WRONG_TYPE);
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("MYDICTGET", "key", "field"));
            ClassicAssert.AreEqual(wrongType, ex.Message);
            ex = Assert.Throws<RedisServerException>(() => db.Execute("MYDICTSET", "key", "field", "value"));
            ClassicAssert.AreEqual(wrongType, ex.Message);
            ex = Assert.Throws<RedisServerException>(() => db.Execute("INVOKEOBJECT", "MYDICTGET", "key", "field"));
            ClassicAssert.AreEqual(wrongType, ex.Message);
            ex = Assert.Throws<RedisServerException>(() => db.Execute("INVOKEOBJECT", "MYDICTSET", "key", "field", "value"));
            ClassicAssert.AreEqual(wrongType, ex.Message);

            ClassicAssert.AreEqual(type, db.KeyType("key"));
        }

        /// <summary>
        /// A custom object command run from a procedure on a missing key returns the command's NotFound reply.
        /// </summary>
        [Test]
        [TestCase(RedisProtocol.Resp2)]
        [TestCase(RedisProtocol.Resp3)]
        public void CustomObjectCommandFromProcedureReturnsNotFoundReply(RedisProtocol protocol)
        {
            server.Register.NewCommand("MYDICTGET", CommandType.Read, new MyDictFactory(), new MyDictGet(), new RespCommandsInfo { Arity = 3 });
            server.Register.NewProcedure("INVOKEOBJECT", () => new InvokeObjectCommandProc());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(protocol: protocol));
            var db = redis.GetDatabase(0);

            var nullReply = protocol == RedisProtocol.Resp3 ? "_\r\n" : "$-1\r\n";
            ClassicAssert.AreEqual(nullReply, (string)db.Execute("INVOKEOBJECT", "MYDICTGET", "missing", "field"));
        }

        /// <summary>
        /// Custom commands run from a procedure on a missing key succeed when their NotFound writes nothing.
        /// </summary>
        [Test]
        public void CustomCommandFromProcedureAllowsEmptyNotFoundReply()
        {
            server.Register.NewCommand("EMPTYSNF", CommandType.Read, new EmptyNotFoundStringFunctions(), new RespCommandsInfo { Arity = 2 });
            server.Register.NewCommand("EMPTYNF", CommandType.Read, new CustomNotFoundFactory(), new EmptyNotFoundFunctions(), new RespCommandsInfo { Arity = 2 });
            server.Register.NewProcedure("INVOKERAWSTRING", () => new InvokeRawStringCommandProc());
            server.Register.NewProcedure("INVOKEOBJECT", () => new InvokeObjectCommandProc());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual("OK", (string)db.Execute("INVOKERAWSTRING", "EMPTYSNF", "missing"));
            ClassicAssert.AreEqual("", (string)db.Execute("INVOKEOBJECT", "EMPTYNF", "missing"));
        }

        /// <summary>
        /// Registration rejects a custom command expiration below -1, through the API and through REGISTERCS.
        /// </summary>
        [Test]
        public void CustomCommandRegistrationRejectsExpirationTicksBelowMinusOne()
        {
            _ = Assert.Throws<ArgumentOutOfRangeException>(() => server.Register.NewCommand("SETWPIFPGT", CommandType.ReadModifyWrite,
                new SetWPIFPGTCustomCommand(), new RespCommandsInfo { Arity = 4 }, expirationTicks: -2));

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            object[] args = ["RMW", "SETIFPM", 2, "SetIfPMCustomCommand", -2, "SRC", .. CreateTestLibraries()];
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("REGISTERCS", args));
            ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_INVALID_EXPIRATION_TICKS), ex.Message);

            _ = Assert.Throws<RedisServerException>(() => db.Execute("SETWPIFPGT", "key", "value", BitConverter.GetBytes(1L)));
            _ = Assert.Throws<RedisServerException>(() => db.Execute("SETIFPM", "key", "value", "prefix"));
        }

        [Test]
        public void CustomCommandRegistrationTest()
        {
            server.Register.NewProcedure("SUM", () => new Sum());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            db.StringSet("key1", "10");
            db.StringSet("key2", "str10");
            db.StringSet("key3", "20");

            // Include non-existent and string keys as well
            var retValue = db.Execute("SUM", "key1", "key2", "key3", "key4");
            ClassicAssert.AreEqual("30", retValue.ToString());
        }

        [Test]
        public void CustomProcedureFreeBufferTest()
        {
            server.Register.NewProcedure("LARGEGET", () => new LargeGet());
            var key = "key";
            var hashKey = "hashKey";
            var hashField = "field";
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            byte[] value = new byte[10_000];
            for (int i = 0; i < value.Length; i++)
                value[i] = (byte)(i % 251); // deterministic pattern for content validation
            db.StringSet(key, value);
            db.HashSet(hashKey, [new HashEntry(hashField, value)]);

            try
            {
                var result = db.Execute("LARGEGET", key, hashKey, hashField);
                ClassicAssert.AreEqual("OK", result.ToString());
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.Fail(rse.Message);
            }
        }

        [Test]
        public void CustomTxnFreeBufferTest()
        {
            server.Register.NewTransactionProc("LARGEGETTXN", () => new LargeGetTxn());
            var key = "key";
            var hashKey = "hashKey";
            var hashField = "field";
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            byte[] value = new byte[10_000];
            for (int i = 0; i < value.Length; i++)
                value[i] = (byte)(i % 251); // deterministic pattern for content validation
            db.StringSet(key, value);
            db.HashSet(hashKey, [new HashEntry(hashField, value)]);

            try
            {
                var result = db.Execute("LARGEGETTXN", key);
                ClassicAssert.AreEqual("OK", result.ToString());
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.Fail(rse.Message);
            }
        }

        [Test]
        public void CustomProcedureOutOfOrderFreeBufferTest()
        {
            server.Register.NewProcedure("OUTOFORDERFREE", () => new OutOfOrderFreeBuffer());
            var key = "key";
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            byte[] value = new byte[10_000];
            for (int i = 0; i < value.Length; i++)
                value[i] = (byte)(i % 251); // deterministic pattern for content validation
            db.StringSet(key, value);

            var result = db.Execute("OUTOFORDERFREE", key);
            ClassicAssert.AreEqual("OK", result.ToString());
        }

        private string[] CreateTestLibraries()
        {
            var runtimePath = RuntimeEnvironment.GetRuntimeDirectory();
            var binPath = Path.GetDirectoryName(Assembly.GetExecutingAssembly().Location);
            ClassicAssert.IsNotNull(binPath);

            var namespaces = new[]
            {
                "Tsavorite.core",
                "Garnet.common",
                "Garnet.server",
                "System",
                "System.Buffers",
                "System.Collections.Generic",
                "System.Diagnostics",
                "System.IO",
                "System.Text",
            };

            var referenceFiles = new[]
            {
                Path.Combine(runtimePath, "System.dll"),
                Path.Combine(runtimePath, "System.Collections.dll"),
                Path.Combine(runtimePath, "System.Core.dll"),
                Path.Combine(runtimePath, "System.Private.CoreLib.dll"),
                Path.Combine(runtimePath, "System.Runtime.dll"),
                Path.Combine(binPath, "Tsavorite.core.dll"),
                Path.Combine(binPath, "Garnet.common.dll"),
                Path.Combine(binPath, "Garnet.server.dll"),
            };

            var dir1 = Path.Combine(this._extTestDir1, Path.GetFileName(TestUtils.MethodTestDir));
            var dir2 = Path.Combine(this._extTestDir2, Path.GetFileName(TestUtils.MethodTestDir));

            Directory.CreateDirectory(this._extTestDir1);
            Directory.CreateDirectory(dir1);
            Directory.CreateDirectory(this._extTestDir2);
            Directory.CreateDirectory(dir2);

            var testFilePath = Path.Combine(TestUtils.MethodTestDir, "test.cs");
            using (var testFile = File.CreateText(testFilePath))
            {
                testFile.WriteLine("namespace Garnet { public class TestClass { } }");
            }

            var libPathToFiles = new Dictionary<string, string[]>
            {
                { Path.Combine(dir1, "testLib1.dll"),
                    new []
                    {
                        Path.GetFullPath(@"../main/GarnetServer/Extensions/MyDictObject.cs", TestUtils.RootTestsProjectPath),
                        Path.GetFullPath(@"../main/GarnetServer/Extensions/MyDictSet.cs", TestUtils.RootTestsProjectPath),
                        Path.GetFullPath(@"../main/GarnetServer/Extensions/MyDictGet.cs", TestUtils.RootTestsProjectPath)
                    }
                },
                { Path.Combine(dir2, "testLib2.dll"), new [] { Path.GetFullPath(@"../main/GarnetServer/Extensions/SetIfPM.cs", TestUtils.RootTestsProjectPath) }},
                { Path.Combine(dir2, "testLib3.dll"), new []
                {
                    Path.GetFullPath(@"../main/GarnetServer/Extensions/ReadWriteTxn.cs", TestUtils.RootTestsProjectPath),
                    testFilePath,
                }}
            };

            foreach (var ltf in libPathToFiles)
            {
                TestUtils.CreateTestLibrary(namespaces, referenceFiles, ltf.Value, ltf.Key);
            }

            var notAllowedPath = Path.Combine(TestUtils.MethodTestDir, "testLib4.dll");
            if (!File.Exists(notAllowedPath))
            {
                File.Copy(Path.Combine(dir1, "testLib1.dll"), notAllowedPath);
            }

            return [Path.Combine(dir1, "testLib1.dll"), dir2];
        }

        [Test]
        public void RegisterCustomCommandTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var libraryPaths = this.CreateTestLibraries();

            var args = new List<object>
            {
                "TXN", "READWRITETX", 3, "ReadWriteTxn",
                "RMW", "SETIFPM", 2, "SetIfPMCustomCommand", TimeSpan.FromSeconds(10).Ticks,
                "RMW", "MYDICTSET", 2, "MyDictFactory", "MyDictSet",
                "READ", "MYDICTGET", 1, "MyDictFactory", "MyDictGet",
                "SRC",
            };
            args.AddRange(libraryPaths);

            // Register select custom commands and transactions
            var resp = (string)db.Execute($"REGISTERCS",
                [.. args]);

            // Test READWRITETX
            string key1 = "readkey1";
            string key2 = "readkey2";
            string value = "foovalue0";
            db.StringSet(key1, value);

            string writekey1 = "writekey1";
            string writekey2 = "writekey2";

            var result = db.Execute("READWRITETX", key1, writekey1, writekey2);
            ClassicAssert.AreEqual("SUCCESS", (string)result);

            // Read keys to verify transaction succeeded
            string retValue = db.StringGet(writekey1);
            ClassicAssert.IsNotNull(retValue);
            ClassicAssert.AreEqual(value, retValue);

            retValue = db.StringGet(writekey2);
            ClassicAssert.AreEqual(value, retValue);

            // Test SETIFPM
            string newValue1 = "foovalue1";
            string newValue2 = "foovalue2";

            // This conditional set should pass (prefix matches)
            result = db.Execute("SETIFPM", key1, newValue1, "foo");
            ClassicAssert.AreEqual("OK", (string)result);

            retValue = db.StringGet(key1);
            ClassicAssert.AreEqual(newValue1, retValue);

            // This conditional set should fail (prefix does not match)
            result = db.Execute("SETIFPM", key1, newValue2, "bar");
            ClassicAssert.AreEqual("OK", (string)result);

            retValue = db.StringGet(key1);
            ClassicAssert.AreEqual(newValue1, retValue);

            // Test MYDICTSET
            string newKey1 = "newkey1";
            string newKey2 = "newkey2";

            db.Execute("MYDICTSET", key2, newKey1, newValue1);

            var dictVal = db.Execute("MYDICTGET", key2, newKey1);
            ClassicAssert.AreEqual(newValue1, (string)dictVal);

            db.Execute("MYDICTSET", key2, newKey2, newValue2);

            // Test MYDICTGET
            dictVal = db.Execute("MYDICTGET", key2, newKey2);
            ClassicAssert.AreEqual(newValue2, (string)dictVal);
        }

        [Test]
        public void RegisterCustomCommandErrorConditionsTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var libraryPaths = this.CreateTestLibraries();

            // Malformed request #1 - no arguments
            string resp = null;
            try
            {
                resp = (string)db.Execute($"REGISTERCS");
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.AreEqual(Encoding.ASCII.GetBytes(string.Format(CmdStrings.GenericErrWrongNumArgs, "REGISTERCS")), rse.Message);
            }
            ClassicAssert.IsNull(resp);

            // Malformed request #2 - binary paths before sub-command
            var args = new List<object>() { "SRC" };
            args.AddRange(libraryPaths);
            args.AddRange(["TXN", "READWRITETX", 3, "ReadWriteTxn"]);

            try
            {
                resp = (string)db.Execute($"REGISTERCS", [.. args]);
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_MALFORMED_REGISTERCS_COMMAND), rse.Message);
            }
            ClassicAssert.IsNull(resp);

            // Binary file not contained in allowed paths
            args =
            [
                "RMW",
                "MYDICTSET",
                2,
                "MyDictFactory",
                "SRC",
                Path.Combine(TestUtils.MethodTestDir, "testLib4.dll")
            ];

            try
            {
                resp = (string)db.Execute($"REGISTERCS", [.. args]);
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_BINARY_FILES_NOT_IN_ALLOWED_PATHS), rse.Message);
            }
            ClassicAssert.IsNull(resp);

            // Class not in supplied dlls
            args =
            [
                "RMW",
                "MYDICTSET",
                2,
                "MyDictFactory",
                "SRC",
                .. libraryPaths.Skip(1),
            ];

            try
            {
                resp = (string)db.Execute($"REGISTERCS", [.. args]);
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_INSTANTIATING_CLASS), rse.Message);
            }
            ClassicAssert.IsNull(resp);

            // Class not in supported
            args =
            [
                "RMW",
                "MYDICTSET",
                2,
                "TestClass",
                "SRC",
                .. libraryPaths,
            ];

            try
            {
                resp = (string)db.Execute($"REGISTERCS", [.. args]);
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_REGISTERCS_UNSUPPORTED_CLASS), rse.Message);
            }
            ClassicAssert.IsNull(resp);
        }

        [Test]
        public void RateLimiterTest()
        {
            server.Register.NewTransactionProc("RATELIMIT", () => new RateLimiterTxn(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            // Basic allowed entries within limit
            var result = db.Execute("RATELIMIT", "key1", 1000, 5);
            ClassicAssert.AreEqual("ALLOWED", result.ToString());

            result = db.Execute("RATELIMIT", "key1", 1000, 5);
            ClassicAssert.AreEqual("ALLOWED", result.ToString());

            // Throttled test
            for (var i = 0; i < 5; i++)
            {
                result = db.Execute("RATELIMIT", "key2", 10000, 5);
                ClassicAssert.AreEqual("ALLOWED", result.ToString());
            }

            result = db.Execute("RATELIMIT", "key2", 1000, 5);
            ClassicAssert.AreEqual("THROTTLED", result.ToString());

            // Test sliding window expiration
            for (var i = 0; i < 5; i++)
            {
                result = db.Execute("RATELIMIT", "key3", 1000, 5);
                ClassicAssert.AreEqual("ALLOWED", result.ToString());
            }
            Thread.Sleep(TimeSpan.FromSeconds(1));
            result = db.Execute("RATELIMIT", "key3", 1000, 5);
            ClassicAssert.AreEqual("ALLOWED", result.ToString());
        }

        [Test]
        public void SortedSetCountTxn()
        {
            server.Register.NewTransactionProc("SORTEDSETCOUNT", () => new SortedSetCountTxn(), new RespCommandsInfo { Arity = 4 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            // Add entries to sorted set
            for (var i = 1; i < 10; i++)
            {
                db.SortedSetAdd("key1", $"field{i}", i);
            }

            // Run transaction to get count of elements in given range of sorted set
            var result = db.Execute("SORTEDSETCOUNT", "key1", 5, 10);
            ClassicAssert.AreEqual(5, (int)result);
        }

        [Test]
        public void CustomProcInvokingCustomCmdTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            server.Register.NewCommand("SETIFPM", CommandType.ReadModifyWrite, new SetIfPMCustomCommand(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewProcedure("PROCCMD", () => new ProcCustomCmd());

            var key = "mainKey";
            var value = "foovalue0";
            db.StringSet(key, value);

            var newValue1 = "foovalue1";
            var newValue2 = "foovalue2";

            // This conditional set should pass (prefix matches)
            var result = db.Execute("PROCCMD", key, newValue1, "foo");
            ClassicAssert.AreEqual("OK", (string)result);

            var retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.ToString());

            // This conditional set should fail (prefix does not match)
            result = db.Execute("PROCCMD", key, newValue2, "bar");
            ClassicAssert.AreEqual("OK", (string)result);

            retValue = db.StringGet(key);
            ClassicAssert.AreEqual(newValue1, retValue.ToString());
        }

        [Test]
        public void CustomTransactionInvokingCustomCmdTest()
        {
            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });
            server.Register.NewTransactionProc("TXNCMD", () => new TxnCustomCmd());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var mainKey = "mainKey";
            var mainValue = "foovalue0";
            var dictKey = "dictKey";
            var dictField = "dictField";
            var dictValue = "dictValue";

            var result = db.Execute("TXNCMD", mainKey, mainValue, dictKey, dictField, dictValue);
            ClassicAssert.AreEqual("OK", (string)result);

            result = db.Execute("MYDICTGET", dictKey, dictField);
            ClassicAssert.AreEqual(dictValue, (string)result);

            var retValue = db.StringGet(mainKey);
            ClassicAssert.AreEqual(mainValue, (string)retValue);
        }

        [Test]
        public void CustomProcedureInvokingInvalidCommandTest()
        {
            server.Register.NewProcedure("PROCINVALIDCMD", () => new InvalidCommandProc());

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var result = db.Execute("PROCINVALIDCMD", "key");
            ClassicAssert.AreEqual("OK", (string)result);
        }

        [Test]
        [TestCase(true)]
        [TestCase(false)]
        public void MultiRegisterCommandTest(bool sync)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var regCount = 24;
            var regCmdTasks = new Task[regCount];
            for (var i = 0; i < regCount; i++)
            {
                var idx = i;
                regCmdTasks[i] = new Task(() => server.Register.NewCommand($"SETIFPM{idx + 1}", CommandType.ReadModifyWrite, new SetIfPMCustomCommand(),
                    new RespCommandsInfo { Arity = 4 }));
            }

            for (var i = 0; i < regCount; i++)
            {
                if (sync)
                {
                    regCmdTasks[i].RunSynchronously();
                }
                else
                {
                    regCmdTasks[i].Start();
                }
            }

            if (!sync) Task.WaitAll(regCmdTasks);

            for (var i = 0; i < regCount; i++)
            {
                var key = $"mykey{i + 1}";
                var origValue = "foovalue0";
                db.StringSet(key, origValue);

                var newValue1 = "foovalue1";
                db.Execute($"SETIFPM{i + 1}", key, newValue1, "foo");

                // This conditional set should pass (prefix matches)
                string retValue = db.StringGet(key);
                ClassicAssert.AreEqual(newValue1, retValue);
            }
        }

        [Test]
        [TestCase(true)]
        [TestCase(false)]
        public void MultiRegisterSubCommandTest(bool sync)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var factory = new MyDictFactory();
            server.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), new RespCommandsInfo { Arity = 3 });

            // Only able to register 256 sub-commands (subId occupies a full header byte); MYDICTGET above takes one slot, so try to register 256 more
            var regCount = byte.MaxValue + 1;
            var failedTaskIdAndMessage = new ConcurrentBag<(int, string)>();
            var regCmdTasks = new Task[regCount];
            for (var i = 0; i < regCount; i++)
            {
                var idx = i;
                regCmdTasks[i] = new Task(() =>
                {
                    try
                    {
                        server.Register.NewCommand($"MYDICTSET{idx + 1}",
                            CommandType.ReadModifyWrite, factory, new MyDictSet(), new RespCommandsInfo { Arity = 4 });
                    }
                    catch (Exception e)
                    {
                        failedTaskIdAndMessage.Add((idx, e.Message));
                    }
                });
            }

            for (var i = 0; i < regCount; i++)
            {
                if (sync)
                {
                    regCmdTasks[i].RunSynchronously();
                }
                else
                {
                    regCmdTasks[i].Start();
                }
            }

            if (!sync) Task.WaitAll(regCmdTasks);

            // Exactly one registration should fail
            ClassicAssert.AreEqual(1, failedTaskIdAndMessage.Count);
            failedTaskIdAndMessage.TryTake(out var failedTaskResult);

            var failedTaskId = failedTaskResult.Item1;
            var failedTaskMessage = failedTaskResult.Item2;
            ClassicAssert.AreEqual("Out of registration space", failedTaskMessage);

            var mainkey = "key";

            // Check that all registrations worked except the failed one
            for (var i = 0; i < regCount; i++)
            {
                if (i == failedTaskId) continue;
                var key1 = $"mykey{i + 1}";
                var value1 = $"foovalue{i + 1}";
                db.Execute($"MYDICTSET{i + 1}", mainkey, key1, value1);

                var retValue = db.Execute("MYDICTGET", mainkey, key1);
                ClassicAssert.AreEqual(value1, (string)retValue);
            }
        }

        [Test]
        public void MultiRegisterTxnTest()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var regCount = byte.MaxValue + 1;
            for (var i = 0; i < regCount; i++)
            {
                server.Register.NewTransactionProc($"GETTWOKEYSNOTXN{i + 1}", () => new GetTwoKeysNoTxn(), new RespCommandsInfo { Arity = 3 });
            }

            // This register should fail as there could only be byte.MaxValue + 1 transactions registered
            var e = Assert.Throws<Exception>(() => server.Register.NewTransactionProc($"GETTWOKEYSNOTXN{byte.MaxValue + 3}", () => new GetTwoKeysNoTxn(), new RespCommandsInfo { Arity = 3 }));

            ClassicAssert.AreEqual("Out of registration space", e.Message);

            for (var i = 0; i < regCount; i++)
            {
                var readkey1 = $"readkey{i + 1}.1";
                var value1 = $"foovalue{i + 1}.1";
                db.StringSet(readkey1, value1);

                var readkey2 = $"readkey{i + 1}.2";
                var value2 = $"foovalue{i + 1}.2";
                db.StringSet(readkey2, value2);

                var result = db.Execute($"GETTWOKEYSNOTXN{i + 1}", readkey1, readkey2);

                ClassicAssert.AreEqual(value1, ((string[])result)?[0]);
                ClassicAssert.AreEqual(value2, ((string[])result)?[1]);
            }
        }

        [TestCase(false)]
        [TestCase(true)]
        public void MultiRegisterProcTest(bool reverseOrder)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var regCount = byte.MaxValue + 1;
            for (var i = 0; i < regCount; i++)
            {
                server.Register.NewProcedure($"SUM{i + 1}", () => new Sum());
            }

            // This register should fail as there could only be byte.MaxValue + 1 procedures registered
            var e = Assert.Throws<Exception>(() => server.Register.NewProcedure($"SUM{byte.MaxValue + 3}", () => new Sum()));
            ClassicAssert.AreEqual("Out of registration space", e.Message);

            db.StringSet("key1", "10");
            db.StringSet("key2", "35");
            db.StringSet("key3", "20");

            for (var i = 0; i < regCount; i++)
            {
                // Include non-existent and string keys as well
                var procedureNumber = reverseOrder ? regCount - i : i + 1;
                var retValue = db.Execute($"SUM{procedureNumber}", "key1", "key2", "key3", "key4");
                ClassicAssert.AreEqual("65", retValue.ToString());
            }
        }

        [Test]
        public void CustomTxnEtagInteractionTest()
        {
            server.Register.NewTransactionProc("RANDOPS", () => new RandomSubstituteOrExpandValForKeyTxn());

            var key1 = "key1";
            var value1 = "thisisstarting";

            var key2 = "key2";
            var value2 = "17";

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            try
            {
                db.Execute("SETWITHETAG", key1, value1);
                db.Execute("SETWITHETAG", key2, value2);

                RedisResult result = db.Execute("RANDOPS", key1, key2);

                ClassicAssert.AreEqual("OK", result.ToString());
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.Fail(rse.Message);
            }
        }

        [Test]
        public void CustomProcEtagInteractionTest()
        {
            server.Register.NewProcedure("INCRGET", () => new CustomIncrProc());

            var key1 = "key1";
            var value1 = "thisisstarting";

            var key2 = "key2";
            var value2 = "256";

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            try
            {
                db.Execute("SETWITHETAG", key1, value1);
                db.Execute("SETWITHETAG", key2, value2);

                // incr key2, and just get key1
                RedisResult result = db.Execute("INCRGET", key2, key1);

                ClassicAssert.AreEqual(value1, result.ToString());
            }
            catch (RedisServerException rse)
            {
                ClassicAssert.Fail(rse.Message);
            }
        }

        [Test]
        public void CustomNotFoundResponseTest()
        {
            _ = server.Register.NewCommand("CUSTNF", CommandType.Read, new CustomNotFoundFactory(), new CustomNotFoundFunctions(), new RespCommandsInfo { Arity = 2 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();

            var resp0 = (string)db.Execute("CUSTNF", "short string");
            ClassicAssert.AreEqual("Did not find: short string", resp0);

            var veryLongStringBytes = new byte[128 * 1024];
            for (var i = 0; i < veryLongStringBytes.Length; i++)
            {
                veryLongStringBytes[i] = (byte)('a' + (i % 26));
            }

            var resp1 = (string)db.Execute("CUSTNF", veryLongStringBytes);
            ClassicAssert.AreEqual($"Did not find: {Encoding.UTF8.GetString(veryLongStringBytes)}", resp1);
        }

        [Test]
        public void CustomNotFoundStringResponseTest()
        {
            _ = server.Register.NewCommand("CUSTSNF", CommandType.Read, new CustomNotFoundStringFunctions(), new RespCommandsInfo { Arity = 2 });

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();

            var resp0 = (string)db.Execute("CUSTSNF", "short string");
            ClassicAssert.AreEqual("Did not find: short string", resp0);

            var veryLongStringBytes = new byte[128 * 1024];
            for (var i = 0; i < veryLongStringBytes.Length; i++)
            {
                veryLongStringBytes[i] = (byte)('a' + (i % 26));
            }

            var resp1 = (string)db.Execute("CUSTSNF", veryLongStringBytes);
            ClassicAssert.AreEqual($"Did not find: {Encoding.UTF8.GetString(veryLongStringBytes)}", resp1);
        }
    }
}