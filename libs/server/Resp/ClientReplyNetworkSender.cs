// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Garnet.networking;

namespace Garnet.server
{
    internal sealed unsafe class ClientReplyNetworkSender(INetworkSender sender) : INetworkSender
    {
        // A command may temporarily release the sender lock. Its suppression must not apply to
        // an async completion or subscription notification written by another thread.
        private int suppressingThread;

        internal bool IsSuppressing => suppressingThread != 0 && suppressingThread == Environment.CurrentManagedThreadId;

        internal void StartSuppressing() => suppressingThread = Environment.CurrentManagedThreadId;
        internal void StopSuppressing() => suppressingThread = 0;

        public MaxSizeSettings GetMaxSizeSettings => sender.GetMaxSizeSettings;
        public string RemoteEndpointName => sender.RemoteEndpointName;
        public string LocalEndpointName => sender.LocalEndpointName;
        public bool IsLocalConnection() => sender.IsLocalConnection();
        public void Enter() => sender.Enter();
        public void EnterAndGetResponseObject(out byte* head, out byte* tail) => sender.EnterAndGetResponseObject(out head, out tail);
        public void Exit() => sender.Exit();
        public void ExitAndReturnResponseObject() => sender.ExitAndReturnResponseObject();
        public void GetResponseObject() => sender.GetResponseObject();
        public void ReturnResponseObject() => sender.ReturnResponseObject();
        public byte* GetResponseObjectHead() => sender.GetResponseObjectHead();
        public byte* GetResponseObjectTail() => sender.GetResponseObjectTail();

        public bool SendResponse(int offset, int size) => IsSuppressing || sender.SendResponse(offset, size);

        public void SendResponse(byte[] buffer, int offset, int count, object context)
        {
            if (IsSuppressing)
                sender.SendCallback(context);
            else
                sender.SendResponse(buffer, offset, count, context);
        }

        public void SendCallback(object context) => sender.SendCallback(context);
        public void DisposeNetworkSender(bool waitForSendCompletion) => sender.DisposeNetworkSender(waitForSendCompletion);
        public void Throttle() => sender.Throttle();
        public bool TryClose() => sender.TryClose();
        public void Dispose() => sender.Dispose();
    }
}
