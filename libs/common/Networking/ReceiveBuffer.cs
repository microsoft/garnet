// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using Garnet.common;

namespace Garnet.networking
{
    /// <summary>
    /// A receive buffer of a <see cref="NetworkHandler{TServerHook, TNetworkSender}"/>, and the bytes in it. A handler has one for the bytes it
    /// receives from the network and one for the bytes the application reads; without TLS, the second refers to the memory of the first.
    /// </summary>
    public unsafe struct ReceiveBuffer
    {
        /// <summary>
        /// Pool entry backing <see cref="array"/>; null while the buffer is native, or refers to the memory of another buffer
        /// </summary>
        internal PoolEntry entry;

        /// <summary>
        /// Native memory backing the buffer while it is larger than the pool's largest size class; created the first time it is, and reused
        /// </summary>
        internal NativeReceiveBuffer native;

        /// <summary>
        /// The buffer; null while it is native (see <see cref="native"/>)
        /// </summary>
        public byte[] array;

        /// <summary>
        /// Pointer to the buffer
        /// </summary>
        public byte* ptr;

        /// <summary>
        /// Length of the buffer
        /// </summary>
        public int length;

        /// <summary>
        /// Bytes in the buffer
        /// </summary>
        public int bytesRead;

        /// <summary>
        /// Offset of the first byte in the buffer not yet consumed
        /// </summary>
        public int readHead;

        /// <summary>
        /// Receives that must still fit in a smaller buffer before the buffer is replaced with one
        /// </summary>
        internal int shrinkCountdown;

        /// <summary>
        /// The buffer, for reads that take <see cref="Memory{T}"/>
        /// </summary>
        internal readonly Memory<byte> Memory => array != null ? array.AsMemory(0, length) : native.Memory;

        /// <summary>
        /// Make <paramref name="pooled"/> the buffer.
        /// </summary>
        internal void Set(PoolEntry pooled)
        {
            entry = pooled;
            array = pooled.entry;
            ptr = pooled.entryPtr;
            length = array.Length;
        }

        /// <summary>
        /// Refer to the memory of <paramref name="owner"/>, without owning it.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Alias(in ReceiveBuffer owner)
        {
            array = owner.array;
            ptr = owner.ptr;
            length = owner.length;
        }

        /// <summary>
        /// Move the bytes not yet consumed to the head of the buffer.
        /// </summary>
        internal void Shift()
        {
            var bytesLeft = bytesRead - readHead;
            if (bytesLeft != bytesRead)
            {
                if (bytesLeft > 0)
                    Buffer.MemoryCopy(ptr + readHead, ptr, bytesLeft, bytesLeft);
                bytesRead = bytesLeft;
                readHead = 0;
            }
        }

        /// <summary>
        /// Release the memory the buffer owns on disposal. A pooled entry is taken by exchange, so that it is returned exactly once when a
        /// replacement of the buffer races this; releasing a native buffer is idempotent. A native region stays mapped until the handler is
        /// unreachable, as a reader or a socket receive on another thread may still be using it.
        /// </summary>
        internal void Release()
        {
            Interlocked.Exchange(ref entry, null)?.Dispose();
            native?.ReleaseDeferred();
        }
    }
}