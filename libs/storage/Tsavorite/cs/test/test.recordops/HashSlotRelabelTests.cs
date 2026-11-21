// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
#if DEBUG
using System.Threading;
using System.Threading.Tasks;
#endif
using System.IO;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using SlotAllocator = SpanByteAllocator<StoreFunctions<HashSlotRelabelTests.BucketKeyComparer, DefaultRecordTriggers>>;
    using SlotSession = ClientSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, StoreFunctions<HashSlotRelabelTests.BucketKeyComparer, DefaultRecordTriggers>,
        SpanByteAllocator<StoreFunctions<HashSlotRelabelTests.BucketKeyComparer, DefaultRecordTriggers>>>;
    using SlotStoreFunctions = StoreFunctions<HashSlotRelabelTests.BucketKeyComparer, DefaultRecordTriggers>;

    /// <summary>
    /// Tests that an operation whose hash-index slot changes between its tag lookup and its bucket latch does not insert into that slot.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>A <b>slot</b>: one entry of a hash bucket. It holds a tag, which is bits of the key's hash, and the address of the newest record of
    /// the bucket's keys with that tag: the head of that tag's chain.</item>
    /// <item><b>Eliding</b>: a delete in place of a key's only record removes the record from its chain, which empties the slot.</item>
    /// </list>
    /// Upsert, RMW, and Delete find or create their key's slot before they latch its bucket. A DEBUG-only hook pauses the operation in that
    /// window while another session deletes the key, eliding its chain and emptying the slot, and then writes a key whose tag takes a free
    /// slot. Before the fix, the paused operation re-read its slot after latching and inserted into it whatever the slot then held: another
    /// tag's chain, which it relabeled with its own key's tag, or an empty slot, which duplicated its tag. The keys all hash to one bucket,
    /// each with its own tag, so the slot each one takes is known. Only the span-byte allocator is used: the code under test is the hash index,
    /// which both allocators share.
    /// </remarks>
    [TestFixture]
    internal class HashSlotRelabelTests : TestBase
    {
        /// <summary>The operation that is paused between its lookup and its latch.</summary>
        public enum Operation
        {
            /// <summary>Upsert, which finds or creates its tag.</summary>
            Upsert,

            /// <summary>RMW, which finds or creates its tag.</summary>
            RMW,

            /// <summary>Delete, which only finds its tag; it returns NOTFOUND if the tag is absent.</summary>
            Delete,
        }

        /// <summary>The key whose operation is paused.</summary>
        const long Key = 1;

        /// <summary>A key with another tag, which takes a slot that <see cref="Key"/>'s elision freed.</summary>
        const long OtherKey = 2;

        /// <summary>A key with a third tag, which takes the bucket's first slot so that <see cref="Key"/> takes the second.</summary>
        const long EarlierKey = 3;

        /// <summary>The value the paused Upsert writes.</summary>
        const long UpsertValue = 30;

        /// <summary>The input the paused RMW adds to the key's value, or writes if the key is absent.</summary>
        const long RmwInput = 5;

        /// <summary>Hashes every key to bucket 1, with the key itself as its tag, so <see cref="Key"/>, <see cref="OtherKey"/>, and
        /// <see cref="EarlierKey"/> share a bucket and have distinct tags.</summary>
        internal readonly struct BucketKeyComparer : IKeyComparer
        {
            public bool Equals<TFirstKey, TSecondKey>(TFirstKey first, TSecondKey second)
                where TFirstKey : IKey, allows ref struct
                where TSecondKey : IKey, allows ref struct
                => first.KeyBytes.SequenceEqual(second.KeyBytes);

            public long GetHashCode64<TKey>(TKey key) where TKey : IKey, allows ref struct => HashOf(BitConverter.ToInt64(key.KeyBytes));
        }

        /// <summary>The hash of <paramref name="key"/>: bucket 1, tag <paramref name="key"/>.</summary>
        static long HashOf(long key) => 1 | (key << HashBucketEntry.kHashTagShift);

        /// <summary>The store under test.</summary>
        TsavoriteKV<SlotStoreFunctions, SlotAllocator> store;

        /// <summary>The store's log device.</summary>
        IDevice log;

        /// <summary>The session whose operation is paused.</summary>
        SlotSession pausedSession;

        /// <summary>The session that changes the slot while the other session's operation is paused.</summary>
        SlotSession otherSession;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "HashSlotRelabel.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 20
            }, StoreFunctions.Create(new BucketKeyComparer()), (settings, functions) => new(settings, functions));

            // RMW adds its input to the value; with no value, it writes its input.
            pausedSession = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new((input, value) => input + value));
            otherSession = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new((input, value) => input + value));
        }

        [TearDown]
        public void TearDown()
        {
            otherSession?.Dispose();
            otherSession = null;
            pausedSession?.Dispose();
            pausedSession = null;
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        static TestSpanByteKey KeyOf(long key) => TestSpanByteKey.FromArray(BitConverter.GetBytes(key));

        static void Upsert(SlotSession session, long key, long value)
            => Assert.That(session.BasicContext.Upsert(KeyOf(key), BitConverter.GetBytes(value)).IsCompletedSuccessfully, Is.True);

        static void Delete(SlotSession session, long key)
            => Assert.That(session.BasicContext.Delete(KeyOf(key)).IsCompletedSuccessfully, Is.True);

        /// <summary>Reads <paramref name="key"/>; every record is in memory, so no read goes pending.</summary>
        (bool found, long value) Read(long key)
        {
            long input = 0, output = 0;
            var status = pausedSession.BasicContext.Read(KeyOf(key), ref input, ref output);
            Assert.That(status.IsPending, Is.False);
            return (status.Found, output);
        }

        /// <summary>The value <paramref name="operation"/> leaves for <see cref="Key"/>, given the value it applies to.</summary>
        static (bool found, long value) Expected(Operation operation, (bool found, long value) before) => operation switch
        {
            Operation.Upsert => (true, UpsertValue),
            Operation.RMW => (true, before.found ? before.value + RmwInput : RmwInput),
            _ => (false, 0),
        };

#if DEBUG
        /// <summary>
        /// Runs <paramref name="operation"/> on <see cref="Key"/> in <see cref="pausedSession"/>, and runs <paramref name="interleave"/> in
        /// <see cref="otherSession"/>, on another thread, once the operation has looked up its tag and before it latches the bucket.
        /// </summary>
        void RunPaused(Operation operation, Action interleave)
        {
            var interleaved = 0;
            var keyHash = HashOf(Key);

            // The hook fires on every lookup, including the other session's and the operation's retry; act only on the operation's first.
            store.testAfterTagLookup = hash =>
            {
                if (hash == keyHash && Interlocked.Exchange(ref interleaved, 1) == 0)
                    Task.Run(interleave).Wait();
            };
            try
            {
                var basic = pausedSession.BasicContext;
                switch (operation)
                {
                    case Operation.Upsert:
                        _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(UpsertValue));
                        break;
                    case Operation.RMW:
                        var input = RmwInput;
                        _ = basic.RMW(KeyOf(Key), ref input);
                        break;
                    case Operation.Delete:
                        _ = basic.Delete(KeyOf(Key));
                        break;
                }
            }
            finally
            {
                store.testAfterTagLookup = null;
            }
            Assert.That(interleaved, Is.EqualTo(1), "The operation never paused after its lookup");
        }
#endif

        /// <summary>
        /// The paused operation's slot is emptied and taken by another tag. The operation must neither insert into that slot nor make the other
        /// tag's key unreachable.
        /// </summary>
        [Test, Category(TsavoriteKVTestCategory), Category(SmokeTestCategory)]
        public void RacingOperationDoesNotRelabelAnotherTagsSlot([Values] Operation operation)
        {
#if !DEBUG
            Assert.Ignore("Requires a test hook that exists only in DEBUG builds");
#else
            // Key is alone in its chain, in the bucket's first slot.
            Upsert(pausedSession, Key, 10);

            // While the operation on Key is paused with that slot, the other session deletes Key, which elides its chain and empties the slot,
            // and then writes OtherKey, whose new tag takes the first free slot: the one the operation found.
            RunPaused(operation, () =>
            {
                Delete(otherSession, Key);
                Upsert(otherSession, OtherKey, 20);
            });

            // Before the fix, the operation inserted into the slot OtherKey's tag had taken, so the slot held Key's tag and OtherKey's chain
            // under it, and OtherKey was not found. The operation applies to an absent Key.
            Assert.That(Read(OtherKey), Is.EqualTo((true, 20L)), "OtherKey's slot was relabeled");
            Assert.That(Read(Key), Is.EqualTo(Expected(operation, (false, 0))));
#endif
        }

        /// <summary>
        /// The paused operation's slot is emptied, and its key's tag is created again in an earlier free slot. The operation must apply to
        /// that slot's record, not insert a second slot for its tag.
        /// </summary>
        [Test, Category(TsavoriteKVTestCategory), Category(SmokeTestCategory)]
        public void RacingOperationDoesNotDuplicateTag([Values] Operation operation)
        {
#if !DEBUG
            Assert.Ignore("Requires a test hook that exists only in DEBUG builds");
#else
            // EarlierKey takes the bucket's first slot and Key the second. Deleting EarlierKey elides its chain, which frees the first slot.
            Upsert(pausedSession, EarlierKey, 1);
            Upsert(pausedSession, Key, 10);
            Delete(pausedSession, EarlierKey);

            // While the operation on Key is paused with the second slot, the other session deletes Key, which empties that slot, and writes Key
            // again, which creates Key's tag in the first free slot: the first.
            RunPaused(operation, () =>
            {
                Delete(otherSession, Key);
                Upsert(otherSession, Key, 20);
            });

            // Before the fix, the operation inserted into the empty second slot, so both slots held Key's tag. Lookups find the first, so the
            // operation's record was never found: Key still read 20.
            Assert.That(Read(Key), Is.EqualTo(Expected(operation, (true, 20))));
#endif
        }
    }
}