// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Garnet.server.Module.Native
{
    /// <summary>A command filter registered by a module (<c>ValkeyModule_RegisterCommandFilter</c>).</summary>
    internal sealed class NativeModuleFilter
    {
        public NativeModule Module;
        public nint Callback;
        public int Flags;
    }
}