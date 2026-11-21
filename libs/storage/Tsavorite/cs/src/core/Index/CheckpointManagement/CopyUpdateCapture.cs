// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Tsavorite.core
{
    /// <summary>
    /// A Snapshot checkpoint's capture of a CopyUpdate source's value, from its claim before PostCopyUpdater to its end after it.
    /// </summary>
    /// <remarks>
    /// <para>The CopyUpdate begins the capture after its compare-and-swap. The capture claims the source's value, an object or an overflow
    /// array, and writes it to the checkpoint's object log if no flush of the checkpoint has published the source. It holds the claim through
    /// PostCopyUpdater, which changes what the new record shares with the source, so that no flush serializes the value meanwhile. It changes
    /// nothing in the source record until PostCopyUpdater returns:</para>
    /// <list type="bullet">
    /// <item>If PostCopyUpdater returns, whatever its outcome, the new record supersedes the source. The allocator's
    /// <c>CompleteCopyUpdateCapture</c> then stamps the source with the write, sets its marker, and releases the claim.</item>
    /// <item>If PostCopyUpdater throws, the operation invalidates the new record, which makes the source the key's latest record again unless
    /// the new record bypassed it. The allocator's <c>AbortCopyUpdateCapture</c> then fails the checkpoint and restores the phase the claim
    /// found, leaving the source as it was and the write unreferenced.</item>
    /// </list>
    /// <para>The struct lives on the CopyUpdate's stack; one thread begins, completes or aborts it.</para>
    /// </remarks>
    internal struct CopyUpdateCapture
    {
        /// <summary>The checkpoint's capture state, set when the checkpoint admitted the capture.</summary>
        internal SnapshotObjectLogState Captures;

        /// <summary>The source's object, whose claim this capture took; null for an overflow value.</summary>
        internal HeapObjectBase SourceObject;

        /// <summary>The source's overflow array, whose publication claim this capture took; empty for an object value.</summary>
        internal OverflowByteArray SourceOverflow;

        /// <summary>The phase word the claim found, which an abort restores.</summary>
        internal int PriorWord;

        /// <summary>For an overflow array, the owner address the claim found, which an abort restores.</summary>
        internal long PriorOwner;

        /// <summary>Whether this capture holds a claim, which <c>CompleteCopyUpdateCapture</c> or <c>AbortCopyUpdateCapture</c> must
        /// release.</summary>
        internal bool Claimed;

        /// <summary>Whether the checkpoint holds the source's <c>(v)</c> value: the completion sets the source's marker, and the CopyUpdate
        /// releases the source with the checkpoint's placeholder. False when a ReadOnly flush published the source, whose main-log image
        /// holds the value, or the capture failed.</summary>
        internal bool Captured;

        /// <summary>Whether the capture wrote the value to the checkpoint's object log, so that the completion stamps the source with
        /// <see cref="Write"/>. False when this checkpoint's Snapshot flush published the source, whose stamp already holds the value.</summary>
        internal bool Written;

        /// <summary>The position and hints of the write, valid when <see cref="Written"/> is set.</summary>
        internal ObjectLogWriteResult Write;
    }
}