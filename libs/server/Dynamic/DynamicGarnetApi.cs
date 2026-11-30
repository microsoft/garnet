// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Implementation of <see cref="IDynamicGarnetApi"/>: each method locks its keys through the invocation's ledger and
    /// then forwards to the session's transactional API with the transaction running, as EXEC and Lua do. Storage
    /// operations that would lock their own keys skip that while a transaction runs, which is why every key is locked here.
    /// </summary>
    public readonly struct DynamicGarnetApi : IDynamicGarnetApi
    {
        readonly DynamicInvocation invocation;

        internal DynamicGarnetApi(DynamicInvocation invocation)
        {
            this.invocation = invocation;
        }

        /// <inheritdoc />
        public GarnetStatus GET(PinnedSpanByte key, out PinnedSpanByte value)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.GET(key, out value);
        }

        /// <inheritdoc />
        public GarnetStatus SET(PinnedSpanByte key, PinnedSpanByte value)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SET(key, value);
        }

        /// <inheritdoc />
        public GarnetStatus SETEX(PinnedSpanByte key, PinnedSpanByte value, TimeSpan expiry, out bool error)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SETEX(key, value, expiry, out error);
        }

        /// <inheritdoc />
        public GarnetStatus APPEND(PinnedSpanByte key, PinnedSpanByte value, ref PinnedSpanByte output, out bool error)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.APPEND(key, value, ref output, out error);
        }

        /// <inheritdoc />
        public GarnetStatus Increment(PinnedSpanByte key, out long output, out bool error, long incrementCount = 1)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.Increment(key, out output, out error, incrementCount);
        }

        /// <inheritdoc />
        public GarnetStatus Decrement(PinnedSpanByte key, out long output, out bool error, long decrementCount = 1)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.Decrement(key, out output, out error, decrementCount);
        }

        /// <inheritdoc />
        public GarnetStatus IncrementByFloat(PinnedSpanByte key, out double output, out bool error, double val)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.IncrementByFloat(key, out output, out error, val);
        }

        /// <inheritdoc />
        public GarnetStatus DELETE(PinnedSpanByte key)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.DELETE(key);
        }

        /// <inheritdoc />
        public GarnetStatus EXISTS(PinnedSpanByte key)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.EXISTS(key);
        }

        /// <inheritdoc />
        public GarnetStatus EXPIRE(PinnedSpanByte key, TimeSpan expiry, out bool timeoutSet, out bool error, ExpireOption expireOption = ExpireOption.None)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.EXPIRE(key, expiry, out timeoutSet, out error, expireOption);
        }

        /// <inheritdoc />
        public GarnetStatus EXPIREAT(PinnedSpanByte key, long expiryTimestamp, out bool timeoutSet, out bool error, ExpireOption expireOption = ExpireOption.None)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.EXPIREAT(key, expiryTimestamp, out timeoutSet, out error, expireOption);
        }

        /// <inheritdoc />
        public GarnetStatus PEXPIREAT(PinnedSpanByte key, long expiryTimestamp, out bool timeoutSet, out bool error, ExpireOption expireOption = ExpireOption.None)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.PEXPIREAT(key, expiryTimestamp, out timeoutSet, out error, expireOption);
        }

        /// <inheritdoc />
        public GarnetStatus RENAME(PinnedSpanByte oldKey, PinnedSpanByte newKey)
        {
            invocation.Write(oldKey, newKey);
            return invocation.Session.transactionalGarnetApi.RENAME(oldKey, newKey);
        }

        /// <inheritdoc />
        public GarnetStatus RENAMENX(PinnedSpanByte oldKey, PinnedSpanByte newKey, out int result)
        {
            invocation.Write(oldKey, newKey);
            return invocation.Session.transactionalGarnetApi.RENAMENX(oldKey, newKey, out result);
        }

        /// <inheritdoc />
        public GarnetStatus HashSet(PinnedSpanByte key, PinnedSpanByte field, PinnedSpanByte value, out int count)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.HashSet(key, field, value, out count);
        }

        /// <inheritdoc />
        public GarnetStatus HashSet(PinnedSpanByte key, (PinnedSpanByte field, PinnedSpanByte value)[] elements, out int count)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.HashSet(key, elements, out count);
        }

        /// <inheritdoc />
        public GarnetStatus HashSetWhenNotExists(PinnedSpanByte key, PinnedSpanByte field, PinnedSpanByte value, out int count)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.HashSetWhenNotExists(key, field, value, out count);
        }

        /// <inheritdoc />
        public GarnetStatus HashDelete(PinnedSpanByte key, PinnedSpanByte field, out int count)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.HashDelete(key, field, out count);
        }

        /// <inheritdoc />
        public GarnetStatus HashDelete(PinnedSpanByte key, PinnedSpanByte[] fields, out int count)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.HashDelete(key, fields, out count);
        }

        /// <inheritdoc />
        public GarnetStatus HashGet(PinnedSpanByte key, PinnedSpanByte field, out PinnedSpanByte value)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.HashGet(key, field, out value);
        }

        /// <inheritdoc />
        public GarnetStatus HashGetMultiple(PinnedSpanByte key, PinnedSpanByte[] fields, out PinnedSpanByte[] values)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.HashGetMultiple(key, fields, out values);
        }

        /// <inheritdoc />
        public GarnetStatus HashGetAll(PinnedSpanByte key, out PinnedSpanByte[] values)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.HashGetAll(key, out values);
        }

        /// <inheritdoc />
        public GarnetStatus HashLength(PinnedSpanByte key, out int count)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.HashLength(key, out count);
        }

        /// <inheritdoc />
        public GarnetStatus HashExists(PinnedSpanByte key, PinnedSpanByte field, out bool exists)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.HashExists(key, field, out exists);
        }

        /// <inheritdoc />
        public GarnetStatus HashRandomField(PinnedSpanByte key, out PinnedSpanByte field)
        {
            invocation.RefuseIfVerbatim("HashRandomField");
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.HashRandomField(key, out field);
        }

        /// <inheritdoc />
        public GarnetStatus ListLeftPush(PinnedSpanByte key, PinnedSpanByte element, out int count, bool whenExists = false)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListLeftPush(key, element, out count, whenExists);
        }

        /// <inheritdoc />
        public GarnetStatus ListLeftPush(PinnedSpanByte key, PinnedSpanByte[] elements, out int count, bool whenExists = false)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListLeftPush(key, elements, out count, whenExists);
        }

        /// <inheritdoc />
        public GarnetStatus ListRightPush(PinnedSpanByte key, PinnedSpanByte element, out int count, bool whenExists = false)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListRightPush(key, element, out count, whenExists);
        }

        /// <inheritdoc />
        public GarnetStatus ListRightPush(PinnedSpanByte key, PinnedSpanByte[] elements, out int count, bool whenExists = false)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListRightPush(key, elements, out count, whenExists);
        }

        /// <inheritdoc />
        public GarnetStatus ListLeftPop(PinnedSpanByte key, out PinnedSpanByte element)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListLeftPop(key, out element);
        }

        /// <inheritdoc />
        public GarnetStatus ListLeftPop(PinnedSpanByte key, int count, out PinnedSpanByte[] elements)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListLeftPop(key, count, out elements);
        }

        /// <inheritdoc />
        public GarnetStatus ListRightPop(PinnedSpanByte key, out PinnedSpanByte element)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListRightPop(key, out element);
        }

        /// <inheritdoc />
        public GarnetStatus ListRightPop(PinnedSpanByte key, int count, out PinnedSpanByte[] elements)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.ListRightPop(key, count, out elements);
        }

        /// <inheritdoc />
        public GarnetStatus ListLength(PinnedSpanByte key, out int count)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.ListLength(key, out count);
        }

        /// <inheritdoc />
        public GarnetStatus SetAdd(PinnedSpanByte key, PinnedSpanByte member, out int saddCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SetAdd(key, member, out saddCount);
        }

        /// <inheritdoc />
        public GarnetStatus SetAdd(PinnedSpanByte key, PinnedSpanByte[] members, out int saddCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SetAdd(key, members, out saddCount);
        }

        /// <inheritdoc />
        public GarnetStatus SetRemove(PinnedSpanByte key, PinnedSpanByte member, out int sremCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SetRemove(key, member, out sremCount);
        }

        /// <inheritdoc />
        public GarnetStatus SetRemove(PinnedSpanByte key, PinnedSpanByte[] members, out int sremCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SetRemove(key, members, out sremCount);
        }

        /// <inheritdoc />
        public GarnetStatus SetLength(PinnedSpanByte key, out int count)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.SetLength(key, out count);
        }

        /// <inheritdoc />
        public GarnetStatus SetMembers(PinnedSpanByte key, out PinnedSpanByte[] members)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.SetMembers(key, out members);
        }

        /// <inheritdoc />
        public GarnetStatus SetMove(PinnedSpanByte sourceKey, PinnedSpanByte destinationKey, PinnedSpanByte member, out int smoveResult)
        {
            invocation.Write(sourceKey, destinationKey);
            return invocation.Session.transactionalGarnetApi.SetMove(sourceKey, destinationKey, member, out smoveResult);
        }

        /// <inheritdoc />
        public GarnetStatus SetPop(PinnedSpanByte key, out PinnedSpanByte member)
        {
            invocation.RefuseIfVerbatim("SetPop");
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SetPop(key, out member);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetAdd(PinnedSpanByte key, PinnedSpanByte score, PinnedSpanByte member, out int zaddCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetAdd(key, score, member, out zaddCount);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetAdd(PinnedSpanByte key, (PinnedSpanByte score, PinnedSpanByte member)[] inputs, out int zaddCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetAdd(key, inputs, out zaddCount);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetRemove(PinnedSpanByte key, PinnedSpanByte member, out int zremCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetRemove(key, member, out zremCount);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetRemove(PinnedSpanByte key, PinnedSpanByte[] members, out int zremCount)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetRemove(key, members, out zremCount);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetIncrement(PinnedSpanByte key, double increment, PinnedSpanByte member, out double newScore, out bool error)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetIncrement(key, increment, member, out newScore, out error);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetRemoveRangeByScore(PinnedSpanByte key, string min, string max, out int countRemoved)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetRemoveRangeByScore(key, min, max, out countRemoved);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetRemoveRangeByRank(PinnedSpanByte key, int start, int stop, out int countRemoved)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetRemoveRangeByRank(key, start, stop, out countRemoved);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetPop(PinnedSpanByte key, out (PinnedSpanByte member, PinnedSpanByte score)[] pairs, int count = 1, bool lowScoresFirst = true)
        {
            invocation.Write(key);
            return invocation.Session.transactionalGarnetApi.SortedSetPop(key, out pairs, count, lowScoresFirst);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetLength(PinnedSpanByte key, out int zcardCount)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.SortedSetLength(key, out zcardCount);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetCount(PinnedSpanByte key, PinnedSpanByte minScore, PinnedSpanByte maxScore, out int numElements)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.SortedSetCount(key, minScore, maxScore, out numElements);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetRank(PinnedSpanByte key, PinnedSpanByte member, bool reverse, out long? rank)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.SortedSetRank(key, member, reverse, out rank);
        }

        /// <inheritdoc />
        public GarnetStatus SortedSetRange(PinnedSpanByte key, PinnedSpanByte min, PinnedSpanByte max, SortedSetOrderOperation sortedSetOrderOperation, out PinnedSpanByte[] elements, out string error, bool withScores = false, bool reverse = false, (string, int) limit = default)
        {
            invocation.Read(key);
            return invocation.Session.transactionalGarnetApi.SortedSetRange(key, min, max, sortedSetOrderOperation, out elements, out error, withScores, reverse, limit);
        }

        /// <inheritdoc />
        public void Scan(PinnedSpanByte pattern, long cursor, List<byte[]> keys, out long nextCursor, long count = 10, ReadOnlySpan<byte> type = default)
            => invocation.Scan(pattern, cursor, count, type, keys, out nextCursor);

        /// <inheritdoc />
        public List<byte[]> Keys(PinnedSpanByte pattern) => invocation.ScanKeys(pattern);

        /// <inheritdoc />
        public long DbSize() => invocation.ScanDbSize();
    }
}