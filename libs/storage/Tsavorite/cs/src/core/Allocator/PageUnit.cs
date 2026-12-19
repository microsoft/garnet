// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Runtime.InteropServices;

namespace Tsavorite.core
{
    struct PageUnit<TValuePage>
    {
        /// <summary>The byte array of this circular buffer page (null when the page is direct-VM backed)</summary>
        public byte[] array;

        /// <summary>The pinned pointer to this circular buffer page</summary>
        public long pointer;

        /// <summary>The specific allocator's associated value for this circular buffer page</summary>
        public TValuePage value;

        /// <inheritdoc/>
        public override readonly string ToString() => $"Value {value}, Pointer {pointer}, Array.Length {(array?.Length ?? 0)}";
    }

    [StructLayout(LayoutKind.Explicit)]
    internal struct FullPageStatus
    {
        [FieldOffset(0)]
        public long LastFlushedUntilAddress;
        /// <inheritdoc/>
        public override readonly string ToString() => $"LastFUA {LastFlushedUntilAddress}";
    }

    [StructLayout(LayoutKind.Explicit)]
    internal struct PageOffset
    {
        /// <summary>This offset may be a byte offset into a page of possibly variable-length records, or the index of a block in a page of uniformly-sized blocks.</summary>
        [FieldOffset(0)]
        public int Offset;
        [FieldOffset(4)]
        public int Page;
        [FieldOffset(0)]
        public long PageAndOffset;

        /// <inheritdoc/>
        public override readonly string ToString() => $"Page {Page}, Offset {Offset}";
    }

    /// <summary>
    /// A <see cref="PageOffset"/> on a cache line of its own, whatever the alignment of the object that holds it: at least 63 bytes of padding
    /// lie on each side of it.
    /// </summary>
    /// <remarks>Explicit layout is not permitted on a type nested in a generic type, so this is a top-level type.</remarks>
    [StructLayout(LayoutKind.Explicit, Size = 3 * Constants.kCacheLineBytes)]
    internal struct CacheLinePaddedPageOffset
    {
        /// <summary>The value.</summary>
        [FieldOffset(Constants.kCacheLineBytes)]
        internal PageOffset Value;
    }
}