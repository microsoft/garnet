// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Runtime.InteropServices;

namespace Tsavorite.core
{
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