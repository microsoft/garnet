// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// The keyspace API of a dynamic procedure: a curated, typed surface over strings, hashes, lists, sets and sorted
    /// sets, plus DEL, EXISTS, EXPIRE and RENAME. Every method locks its key(s) on first use, before it runs
    /// (shared for reads, exclusive for writes), waiting at most <c>dynamic-lock-wait-timeout</c>; the locks are held to the
    /// end of the invocation. A write method makes the invocation dirty.
    /// </summary>
    /// <remarks>
    /// Anything not listed here is reachable through <see cref="DynamicProcedureContext.Call(ReadOnlySpan{byte}, PinnedSpanByte[])"/>,
    /// which runs any allowed built-in command under the same locking rules. Deliberately excluded: members that take
    /// a raw input header (whose header selects the operation, so a nominal read could mutate under a shared lock),
    /// slot APIs, custom commands, vector-set and range-index commands, and methods that return or store live
    /// objects.
    /// <para>A method throws <see cref="DynamicBusyException"/>, before it has any effect, when a lock could not be taken
    /// within the wait timeout and the attempt cannot be re-run invisibly; and <see cref="DynamicSlotException"/> when, in
    /// cluster mode, a key first used after the invocation's first write is not served by this node.</para>
    /// </remarks>
    public interface IDynamicGarnetApi
    {
        /// <summary>Get the value of a string key. The value is copied into the session's scratch buffer, valid until the attempt ends.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus GET(PinnedSpanByte key, out PinnedSpanByte value);

        /// <summary>Set a string key.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SET(PinnedSpanByte key, PinnedSpanByte value);

        /// <summary>Set a string key with a relative expiration. A verbatim procedure should prefer an absolute expiration (EXPIREAT), since replay evaluates relative ones at replay time.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SETEX(PinnedSpanByte key, PinnedSpanByte value, TimeSpan expiry, out bool error);

        /// <summary>Append to a string key; output receives the new length.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus APPEND(PinnedSpanByte key, PinnedSpanByte value, ref PinnedSpanByte output, out bool error);

        /// <summary>Increment the integer value of a key.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus Increment(PinnedSpanByte key, out long output, out bool error, long incrementCount = 1);

        /// <summary>Decrement the integer value of a key.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus Decrement(PinnedSpanByte key, out long output, out bool error, long decrementCount = 1);

        /// <summary>Increment the floating-point value of a key.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus IncrementByFloat(PinnedSpanByte key, out double output, out bool error, double val);

        /// <summary>Delete a key of any type.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus DELETE(PinnedSpanByte key);

        /// <summary>Check whether a key of any type exists (OK) or not (NOTFOUND).</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus EXISTS(PinnedSpanByte key);

        /// <summary>Set a relative expiration on a key.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus EXPIRE(PinnedSpanByte key, TimeSpan expiry, out bool timeoutSet, out bool error, ExpireOption expireOption = ExpireOption.None);

        /// <summary>Set an absolute expiration (Unix seconds) on a key.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus EXPIREAT(PinnedSpanByte key, long expiryTimestamp, out bool timeoutSet, out bool error, ExpireOption expireOption = ExpireOption.None);

        /// <summary>Set an absolute expiration (Unix milliseconds) on a key.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus PEXPIREAT(PinnedSpanByte key, long expiryTimestamp, out bool timeoutSet, out bool error, ExpireOption expireOption = ExpireOption.None);

        /// <summary>Rename a key, overwriting the destination.</summary>
        /// <remarks>Write (exclusive lock on both keys).</remarks>
        GarnetStatus RENAME(PinnedSpanByte oldKey, PinnedSpanByte newKey);

        /// <summary>Rename a key if the destination does not exist.</summary>
        /// <remarks>Write (exclusive lock on both keys).</remarks>
        GarnetStatus RENAMENX(PinnedSpanByte oldKey, PinnedSpanByte newKey, out int result);

        /// <summary>Set a hash field.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus HashSet(PinnedSpanByte key, PinnedSpanByte field, PinnedSpanByte value, out int count);

        /// <summary>Set several hash fields.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus HashSet(PinnedSpanByte key, (PinnedSpanByte field, PinnedSpanByte value)[] elements, out int count);

        /// <summary>Set a hash field if it does not exist.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus HashSetWhenNotExists(PinnedSpanByte key, PinnedSpanByte field, PinnedSpanByte value, out int count);

        /// <summary>Delete a hash field.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus HashDelete(PinnedSpanByte key, PinnedSpanByte field, out int count);

        /// <summary>Delete several hash fields.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus HashDelete(PinnedSpanByte key, PinnedSpanByte[] fields, out int count);

        /// <summary>Get a hash field.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus HashGet(PinnedSpanByte key, PinnedSpanByte field, out PinnedSpanByte value);

        /// <summary>Get several hash fields.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus HashGetMultiple(PinnedSpanByte key, PinnedSpanByte[] fields, out PinnedSpanByte[] values);

        /// <summary>Get all fields and values of a hash.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus HashGetAll(PinnedSpanByte key, out PinnedSpanByte[] values);

        /// <summary>Number of fields in a hash.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus HashLength(PinnedSpanByte key, out int count);

        /// <summary>Whether a hash field exists.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus HashExists(PinnedSpanByte key, PinnedSpanByte field, out bool exists);

        /// <summary>A random field of a hash. Refused in verbatim frames.</summary>
        /// <remarks>Read (shared lock), not deterministic.</remarks>
        GarnetStatus HashRandomField(PinnedSpanByte key, out PinnedSpanByte field);

        /// <summary>Push an element at the head of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListLeftPush(PinnedSpanByte key, PinnedSpanByte element, out int count, bool whenExists = false);

        /// <summary>Push elements at the head of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListLeftPush(PinnedSpanByte key, PinnedSpanByte[] elements, out int count, bool whenExists = false);

        /// <summary>Push an element at the tail of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListRightPush(PinnedSpanByte key, PinnedSpanByte element, out int count, bool whenExists = false);

        /// <summary>Push elements at the tail of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListRightPush(PinnedSpanByte key, PinnedSpanByte[] elements, out int count, bool whenExists = false);

        /// <summary>Pop the head of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListLeftPop(PinnedSpanByte key, out PinnedSpanByte element);

        /// <summary>Pop elements from the head of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListLeftPop(PinnedSpanByte key, int count, out PinnedSpanByte[] elements);

        /// <summary>Pop the tail of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListRightPop(PinnedSpanByte key, out PinnedSpanByte element);

        /// <summary>Pop elements from the tail of a list.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus ListRightPop(PinnedSpanByte key, int count, out PinnedSpanByte[] elements);

        /// <summary>Length of a list.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus ListLength(PinnedSpanByte key, out int count);

        /// <summary>Add a member to a set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SetAdd(PinnedSpanByte key, PinnedSpanByte member, out int saddCount);

        /// <summary>Add members to a set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SetAdd(PinnedSpanByte key, PinnedSpanByte[] members, out int saddCount);

        /// <summary>Remove a member from a set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SetRemove(PinnedSpanByte key, PinnedSpanByte member, out int sremCount);

        /// <summary>Remove members from a set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SetRemove(PinnedSpanByte key, PinnedSpanByte[] members, out int sremCount);

        /// <summary>Cardinality of a set.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus SetLength(PinnedSpanByte key, out int count);

        /// <summary>All members of a set.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus SetMembers(PinnedSpanByte key, out PinnedSpanByte[] members);

        /// <summary>Move a member from one set to another.</summary>
        /// <remarks>Write (exclusive lock on both keys).</remarks>
        GarnetStatus SetMove(PinnedSpanByte sourceKey, PinnedSpanByte destinationKey, PinnedSpanByte member, out int smoveResult);

        /// <summary>Remove and return a random member of a set. Refused in verbatim frames.</summary>
        /// <remarks>Write (exclusive lock), not deterministic.</remarks>
        GarnetStatus SetPop(PinnedSpanByte key, out PinnedSpanByte member);

        /// <summary>Add a member to a sorted set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetAdd(PinnedSpanByte key, PinnedSpanByte score, PinnedSpanByte member, out int zaddCount);

        /// <summary>Add members to a sorted set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetAdd(PinnedSpanByte key, (PinnedSpanByte score, PinnedSpanByte member)[] inputs, out int zaddCount);

        /// <summary>Remove a member from a sorted set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetRemove(PinnedSpanByte key, PinnedSpanByte member, out int zremCount);

        /// <summary>Remove members from a sorted set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetRemove(PinnedSpanByte key, PinnedSpanByte[] members, out int zremCount);

        /// <summary>Increment the score of a sorted set member.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetIncrement(PinnedSpanByte key, double increment, PinnedSpanByte member, out double newScore, out bool error);

        /// <summary>Remove the members of a sorted set within a score range.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetRemoveRangeByScore(PinnedSpanByte key, string min, string max, out int countRemoved);

        /// <summary>Remove the members of a sorted set within a rank range.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetRemoveRangeByRank(PinnedSpanByte key, int start, int stop, out int countRemoved);

        /// <summary>Pop the members with the lowest (or highest) scores of a sorted set.</summary>
        /// <remarks>Write (exclusive lock).</remarks>
        GarnetStatus SortedSetPop(PinnedSpanByte key, out (PinnedSpanByte member, PinnedSpanByte score)[] pairs, int count = 1, bool lowScoresFirst = true);

        /// <summary>Cardinality of a sorted set.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus SortedSetLength(PinnedSpanByte key, out int zcardCount);

        /// <summary>Number of members of a sorted set within a score range.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus SortedSetCount(PinnedSpanByte key, PinnedSpanByte minScore, PinnedSpanByte maxScore, out int numElements);

        /// <summary>Rank of a sorted set member.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus SortedSetRank(PinnedSpanByte key, PinnedSpanByte member, bool reverse, out long? rank);

        /// <summary>A range of a sorted set, by rank, score or lexicographical order.</summary>
        /// <remarks>Read (shared lock).</remarks>
        GarnetStatus SortedSetRange(PinnedSpanByte key, PinnedSpanByte min, PinnedSpanByte max, SortedSetOrderOperation sortedSetOrderOperation, out PinnedSpanByte[] elements, out string error, bool withScores = false, bool reverse = false, (string, int) limit = default);

        /// <summary>
        /// One batch of the keyspace scan, as <c>SCAN</c>: up to <paramref name="count"/> keys matching
        /// <paramref name="pattern"/> (and of <paramref name="type"/>, if given) are added to <paramref name="keys"/>,
        /// and <paramref name="nextCursor"/> is the cursor of the next batch (0 at the end).
        /// </summary>
        /// <remarks>
        /// Weakly consistent: there is no snapshot, the keys are not locked, and a key written while the scan runs can
        /// be missed or returned twice. A key the body then uses is locked on that use, like any other. Refused in a
        /// verbatim procedure, whose replay could not repeat it.
        /// </remarks>
        void Scan(PinnedSpanByte pattern, long cursor, List<byte[]> keys, out long nextCursor, long count = 10, ReadOnlySpan<byte> type = default);

        /// <summary>Every key matching <paramref name="pattern"/>, as <c>KEYS</c>: the scan run to its end.</summary>
        /// <remarks>Weakly consistent; refused in a verbatim procedure.</remarks>
        List<byte[]> Keys(PinnedSpanByte pattern);

        /// <summary>The number of keys in the database, as <c>DBSIZE</c>.</summary>
        /// <remarks>Weakly consistent; refused in a verbatim procedure.</remarks>
        long DbSize();
    }
}