// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;

namespace Garnet.cluster
{
    internal readonly struct ReplicaAttachMetadata(Guid? attachId)
    {
        const byte Version = 2;
        const int GuidSize = 16;

        internal readonly Guid? AttachId = attachId;

        internal void Write(BinaryWriter writer)
        {
            if (!AttachId.HasValue)
                return;

            writer.Write(Version);
            Span<byte> bytes = stackalloc byte[GuidSize];
            AttachId.Value.TryWriteBytes(bytes);
            writer.Write(bytes);
        }

        internal static ReplicaAttachMetadata Read(BinaryReader reader)
        {
            var remaining = reader.BaseStream.Length - reader.BaseStream.Position;
            if (remaining == 0)
                return default;
            if (remaining != sizeof(byte) + GuidSize)
                throw new InvalidDataException("Invalid replica attach metadata length.");

            var version = reader.ReadByte();
            if (version != Version)
                throw new InvalidDataException($"Unsupported replica attach metadata version: {version}.");

            Span<byte> bytes = stackalloc byte[GuidSize];
            reader.BaseStream.ReadExactly(bytes);
            return new ReplicaAttachMetadata(new Guid(bytes));
        }
    }
}