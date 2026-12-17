// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
    using static LogAddress;
    using static Utility;

    /// <summary>Hash table entry information for a key</summary>
    public unsafe struct HashEntryInfo
    {
        /// <summary>The first bucket in this chain for this hash bucket</summary>
        internal HashBucket* firstBucket;

        /// <summary>The hash bucket for this key (may be an overflow bucket)</summary>
        internal HashBucket* bucket;

        /// <summary>The hash bucket entry slot for this key</summary>
        internal int slot;

        /// <summary>The hash bucket entry for this key, as stored</summary>
        internal HashBucketEntry entry;

        /// <summary>The logical address decoded from <see cref="entry"/> when it was read; see <see cref="Address"/></summary>
        internal long address;

        /// <summary>The index that decodes entries re-read from <see cref="bucket"/>; set by the <see cref="TsavoriteBase"/> FindTag methods</summary>
        internal TsavoriteBase index;

        /// <summary>The hash code for this key</summary>
        internal readonly long hash;

        /// <summary>The hash tag for this key</summary>
        internal ushort tag;

        internal long bucketIndex;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal HashEntryInfo(long hash)
        {
            firstBucket = default;
            bucket = default;
            slot = default;
            entry = default;
            address = default;
            index = default;
            this.hash = hash;
            tag = HashBucketEntry.GetTag(hash);
        }

        /// <summary>
        /// The original logical address of this hash entry (at the time of FindTag, etc.), decoded from the stored entry when it was read.
        /// A read-cache address carries the in-memory read-cache flag.
        /// </summary>
        internal readonly long Address => address;

        /// <summary>
        /// The current address of this hash entry (which may have been updated (via CAS) in the bucket after FindTag, etc.)
        /// </summary>
        internal readonly long CurrentAddress
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => index.DecodeIndexEntry(ref bucket->bucket_entries[slot]);
        }

        /// <summary>
        /// Whether the original address for this hash entry (at the time of FindTag, etc.) is a readcache address.
        /// </summary>
        internal readonly bool IsReadCache
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => entry.IsReadCache;
        }

        /// <summary>
        /// Set members to the current entry (which may have been updated (via CAS) in the bucket after FindTag, etc.)
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SetToCurrent() => address = index.DecodeIndexEntry(ref bucket->bucket_entries[slot], out entry.word);

        /// <summary>Set the entry to a word just read or written, with the logical address it holds.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SetEntry(long word, long logicalAddress)
        {
            entry.word = word;
            address = logicalAddress;
        }

        /// <summary>Clear the entry and its address.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void ClearEntry()
        {
            entry = default;
            address = kInvalidAddress;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryCAS(long newLogicalAddress)
        {
            // Insert as the first record in the hash chain.
            HashBucketEntry updatedEntry = default;
            updatedEntry.Set(newLogicalAddress, tag);

            if (entry.word == Interlocked.CompareExchange(ref bucket->bucket_entries[slot], updatedEntry.word, entry.word))
            {
                SetEntry(updatedEntry.word, newLogicalAddress);
                return true;
            }
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryElide()
        {
            if (entry.word != Interlocked.CompareExchange(ref bucket->bucket_entries[slot], kInvalidAddress, entry.word))
                return false;

            // We have successfully updated the actual bucket; set the local copy of the entry to match.
            ClearEntry();
            return true;
        }

        /// <inheritdoc/>
        public override readonly string ToString()
        {
            var hashStr = GetHashString(hash);

            if (bucket == null)
                return $"hash {hashStr} <no bucket>";

            var currentAddress = index is null ? kInvalidAddress : CurrentAddress;
            var isNotCurr = Address == currentAddress ? string.Empty : "*";

            return $"addr {AddressString(Address)}, currAddr {AddressString(currentAddress)}{isNotCurr}, hash {hashStr}, tag {tag}, slot {slot},"
                 + $" Bkt1 [index {bucketIndex}, {HashBucket.ToString(firstBucket)}]";
        }
    }
}