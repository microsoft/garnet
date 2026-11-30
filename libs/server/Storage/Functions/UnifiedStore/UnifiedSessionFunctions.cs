// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Tsavorite.core;

namespace Garnet.server
{
    public readonly partial struct UnifiedSessionFunctions : ISessionFunctions<UnifiedInput, UnifiedOutput, long>
    {
        const byte NeedAofLog = 0x1;

        /// <summary>
        /// The operation removed a key whose time had come (DELIFEXPIM) and the removal is to be logged as a delete.
        /// </summary>
        const byte NeedAofDelete = 0x2;

        readonly FunctionsState functionsState;
        readonly ReadSessionState readSessionState;

        /// <summary>
        /// Constructor
        /// </summary>
        /// <param name="functionsState"></param>
        /// <param name="readSessionState"></param>
        internal UnifiedSessionFunctions(FunctionsState functionsState, ReadSessionState readSessionState = null)
        {
            this.functionsState = functionsState;
            this.readSessionState = readSessionState;
        }

        public void ConvertOutputToHeap(ref UnifiedInput input, ref UnifiedOutput output)
        {
            // TODO: Inspect input to determine whether we're in a context requiring ConvertToHeap.
            //output.ConvertToHeap();
        }

        /// <inheritdoc />
        public void PreSingleKeyConsistentRead(long hash)
            => readSessionState?.PreSingleKeyConsistentRead(hash);

        /// <inheritdoc />
        public void PostSingleKeyConsistentReadCallback()
            => readSessionState?.PostSingleKeyConsistentReadCallback();

        /// <inheritdoc />
        public void PreBatchKeyConsistentReadCallback(ReadOnlySpan<PinnedSpanByte> parameters)
            => readSessionState?.PreBatchKeyConsistentReadCallback(parameters);

        /// <inheritdoc />
        public bool PostBatchKeyConsistentReadCallback(int keyCount)
            => readSessionState != null && readSessionState.PostBatchKeyConsistentReadCallback(keyCount);
    }
}