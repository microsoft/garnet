// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;

namespace Tsavorite.core
{
    /// <summary>
    /// How a scan run by a thread that is inside a transaction treats the transient shared latch a scan takes on
    /// each record's hash bucket. Installed for the scanning thread with <see cref="Current"/> for the duration of
    /// the scan; with no policy installed (the default) a scan waits for the latch without a bound.
    /// </summary>
    /// <remarks>
    /// The policy is consulted only when a latch is not immediately available, so it costs nothing on the
    /// uncontended path.
    /// </remarks>
    public abstract class ScanLockPolicy
    {
        [ThreadStatic]
        static ScanLockPolicy current;

        /// <summary>The policy of scans run by the calling thread, or null.</summary>
        public static ScanLockPolicy Current
        {
            get => current;
            set => current = value;
        }

        /// <summary>
        /// Whether the scanning thread's own transaction holds the lock of <paramref name="bucketIndex"/> exclusively.
        /// Such a bucket is read without a latch: nothing else can change it while the transaction holds it.
        /// </summary>
        public abstract bool IsHeld(long bucketIndex);

        /// <summary>
        /// Called each time a latch held by another party is still unavailable. Returning true stops the scan
        /// before the record (the scan then ends as if it had reached the end); the implementation records that it
        /// gave up so that its caller can tell the two apart.
        /// </summary>
        public abstract bool GiveUp();

        /// <summary>
        /// Whether a session the scan creates is admitted as part of the scanning thread's transaction (it does not
        /// wait for that transaction's version to drain, e.g. while the hash index prepares to grow).
        /// </summary>
        public virtual bool InheritsAdmission => true;
    }
}