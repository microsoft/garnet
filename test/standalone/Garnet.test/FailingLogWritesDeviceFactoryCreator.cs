// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Tsavorite.core;

namespace Garnet.test
{
    /// <summary>
    /// Device factory creator whose main-log device fails every write while <see cref="FailWrites"/> is set, completing each failed write
    /// asynchronously with an error and an exception, as a local storage device does. Every other device is created normally.
    /// </summary>
    /// <remarks>Injected by assigning it to <c>GarnetServerOptions.DeviceFactoryCreator</c>, from which the server creates the store's log
    /// device.</remarks>
    internal sealed class FailingLogWritesDeviceFactoryCreator : INamedDeviceFactoryCreator
    {
        readonly INamedDeviceFactoryCreator inner;

        /// <summary>Whether the main-log device fails its writes. Read on every write, so the failure can be armed against a running server.</summary>
        internal volatile bool FailWrites;

        /// <summary>The message of the exception with which each failed write completes.</summary>
        internal volatile string FailureMessage = "Simulated log write failure";

        /// <summary>Creates a creator that wraps the main-log device of <paramref name="inner"/>.</summary>
        /// <param name="inner">The creator of the devices.</param>
        internal FailingLogWritesDeviceFactoryCreator(INamedDeviceFactoryCreator inner) => this.inner = inner;

        /// <inheritdoc/>
        public INamedDeviceFactory Create(string baseName) => new FailingLogWritesNamedDeviceFactory(inner.Create(baseName), this);

        /// <summary>Delegating device factory that wraps the main-log device.</summary>
        private sealed class FailingLogWritesNamedDeviceFactory(INamedDeviceFactory underlying, FailingLogWritesDeviceFactoryCreator owner) : INamedDeviceFactory
        {
            /// <inheritdoc/>
            public IDevice Get(FileDescriptor fileInfo)
            {
                var device = underlying.Get(fileInfo);

                // The file descriptor from which GarnetServerOptions.GetSettings creates the store's log device
                return fileInfo.directoryName == "Store" && fileInfo.fileName == "hlog" ? new FailingWritesDevice(device, owner) : device;
            }

            /// <inheritdoc/>
            public void Delete(FileDescriptor fileInfo) => underlying.Delete(fileInfo);

            /// <inheritdoc/>
            public IEnumerable<FileDescriptor> ListContents(string path) => underlying.ListContents(path);

            /// <inheritdoc/>
            public uint GetSectorSize(FileDescriptor fileInfo) => underlying.GetSectorSize(fileInfo);
        }

        /// <summary>Delegating device that fails its writes while its owner's <see cref="FailWrites"/> is set.</summary>
        private sealed class FailingWritesDevice : StorageDeviceBase
        {
            readonly IDevice underlying;
            readonly FailingLogWritesDeviceFactoryCreator owner;

            internal FailingWritesDevice(IDevice underlying, FailingLogWritesDeviceFactoryCreator owner)
                : base(underlying.FileName, underlying.SectorSize, underlying.Capacity)
            {
                this.underlying = underlying;
                this.owner = owner;
            }

            /// <inheritdoc/>
            public override void Initialize(long segmentSize, LightEpoch epoch = null, bool omitSegmentIdFromFilename = false)
            {
                base.Initialize(segmentSize, epoch, omitSegmentIdFromFilename);
                underlying.Initialize(segmentSize, epoch, omitSegmentIdFromFilename);
            }

            /// <inheritdoc/>
            public override void RemoveSegmentAsync(int segment, AsyncCallback callback, IAsyncResult result)
                => underlying.RemoveSegmentAsync(segment, callback, result);

            /// <inheritdoc/>
            public override void WriteAsync(IntPtr sourceAddress, int segmentId, ulong destinationAddress, uint numBytesToWrite,
                DeviceIOCompletionCallback callback, object context)
            {
                if (owner.FailWrites)
                {
                    var exception = new IOException(owner.FailureMessage);
                    _ = ThreadPool.UnsafeQueueUserWorkItem(_ => callback(uint.MaxValue, 0, context, exception), null);
                    return;
                }
                underlying.WriteAsync(sourceAddress, segmentId, destinationAddress, numBytesToWrite, callback, context);
            }

            /// <inheritdoc/>
            public override void ReadAsync(int segmentId, ulong sourceAddress, IntPtr destinationAddress, uint readLength,
                DeviceIOCompletionCallback callback, object context)
                => underlying.ReadAsync(segmentId, sourceAddress, destinationAddress, readLength, callback, context);

            /// <inheritdoc/>
            public override bool TryComplete() => underlying.TryComplete();

            /// <inheritdoc/>
            public override long GetFileSize(int segment) => underlying.GetFileSize(segment);

            /// <inheritdoc/>
            public override void Dispose() => underlying.Dispose();
        }
    }
}