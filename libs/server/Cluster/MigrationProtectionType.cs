// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Garnet.server;

/// <summary>
/// How slot migration protects keys of the batch being transmitted or deleted from concurrent client requests.
/// </summary>
public enum MigrationProtectionType : byte
{
    /// <summary>
    /// Each batch publishes the collection of its keys. A request on a key of a migrating slot waits while a batch
    /// holding the key is transmitting (writes) or deleting (reads and writes), then is served only if the key still exists.
    /// </summary>
    CollectionBased,
}