// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test
{
    public class LuaTransactionTests : TestBase
    {
        private GarnetServer server;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

            server =
                TestUtils.CreateGarnetServer(
                    TestUtils.MethodTestDir,
                    enableLua: true,
                    luaTransactionMode: true,
                    useAcl: true
                );

            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        [Test]
        public async Task SCANAsync()
        {

            await using var redis = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig()).ConfigureAwait(false);
            var db = redis.GetDatabase();

            // Scan is legal
            {
                _ = await db.ScriptEvaluateAsync("return redis.call('SCAN', '0')").ConfigureAwait(false);
            }

            // Scan with TYPE is illegal
            {
                var exc = ClassicAssert.ThrowsAsync<RedisServerException>(() => db.ScriptEvaluateAsync("return redis.call('SCAN', '0', 'TYPE', 'hash')"));
                ClassicAssert.AreEqual("ERR Lua encountered an error: Command not allow in transaction", exc.Message);
            }
        }

        [Test]
        public async Task HCOLLECTAsync()
        {
            await using var redis = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig()).ConfigureAwait(false);
            var db = redis.GetDatabase();

            var exc = ClassicAssert.ThrowsAsync<RedisServerException>(() => db.ScriptEvaluateAsync("return redis.call('HCOLLECT')"));
            ClassicAssert.AreEqual("ERR Lua encountered an error: Command not allow in transaction", exc.Message);
        }

        [Test]
        public async Task ZCOLLECTAsync()
        {
            await using var redis = await ConnectionMultiplexer.ConnectAsync(TestUtils.GetConfig()).ConfigureAwait(false);
            var db = redis.GetDatabase();

            var exc = ClassicAssert.ThrowsAsync<RedisServerException>(() => db.ScriptEvaluateAsync("return redis.call('ZCOLLECT')"));
            ClassicAssert.AreEqual("ERR Lua encountered an error: Command not allow in transaction", exc.Message);
        }
    }
}
