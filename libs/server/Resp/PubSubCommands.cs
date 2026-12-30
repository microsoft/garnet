// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Server session for RESP protocol - pub/sub commands are in this file
    /// </summary>
    internal sealed unsafe partial class RespServerSession : ServerSessionBase
    {
        readonly SubscribeBroker subscribeBroker;
        bool isSubscriptionSession = false;
        int numActiveChannels = 0;

        /// <inheritdoc />
        public override unsafe void Publish(PinnedSpanByte key, PinnedSpanByte value)
        {
            // A session that publishes to a channel it is subscribed to re-enters this callback on the
            // thread already holding the network sender lock (from the outer command's response path). In
            // that reentrant case, write into the current output buffer and let the outer call own the lock
            // and flush; the sender lock is not reentrant.
            var reentrant = publishingThreadId == Environment.CurrentManagedThreadId;
            if (reentrant && reentrantPublishFailure != null)
                return;

            var resumeSuppression = reentrant && replySender.IsSuppressing;
            if (resumeSuppression)
                FinishSuppressedReply();

            try
            {
                if (!reentrant)
                    networkSender.EnterAndGetResponseObject(out dcurr, out dend);

                WritePushLength(3);

                while (!RespWriteUtils.TryWriteBulkString("message"u8, ref dcurr, dend))
                    SendAndReset();

                // Write key and value to the network
                WriteDirectLargeRespString(key.ReadOnlySpan);
                WriteDirectLargeRespString(value.ReadOnlySpan);

                // Flush the publish message for this subscriber
                if (resumeSuppression)
                    SendAndReset();
                else if (!reentrant && dcurr > networkSender.GetResponseObjectHead())
                    Send(networkSender.GetResponseObjectHead());
            }
            catch (Exception ex) when (reentrant)
            {
                // A failed send may have released the outer command's response buffer, so nothing more can be
                // written to it. The outer command rethrows once the broadcast to other subscribers completes.
                reentrantPublishFailure = ExceptionDispatchInfo.Capture(ex);
            }
            catch
            {
                // Ignore exceptions
            }
            finally
            {
                if (resumeSuppression)
                    replySender.StartSuppressing();
                else if (!reentrant)
                    networkSender.ExitAndReturnResponseObject();
            }
        }

        /// <inheritdoc />
        public override unsafe void PatternPublish(PinnedSpanByte pattern, PinnedSpanByte key, PinnedSpanByte value)
        {
            // See Publish(): in the reentrant self-publish case, write into the existing buffer rather than
            // re-acquiring the non-reentrant network sender lock.
            var reentrant = publishingThreadId == Environment.CurrentManagedThreadId;
            if (reentrant && reentrantPublishFailure != null)
                return;

            var resumeSuppression = reentrant && replySender.IsSuppressing;
            if (resumeSuppression)
                FinishSuppressedReply();

            try
            {
                if (!reentrant)
                    networkSender.EnterAndGetResponseObject(out dcurr, out dend);

                WritePushLength(4);

                while (!RespWriteUtils.TryWriteBulkString("pmessage"u8, ref dcurr, dend))
                    SendAndReset();

                // Write pattern, key, and value to the network
                WriteDirectLargeRespString(pattern.ReadOnlySpan);
                WriteDirectLargeRespString(key.ReadOnlySpan);
                WriteDirectLargeRespString(value.ReadOnlySpan);

                if (resumeSuppression)
                    SendAndReset();
                else if (!reentrant && dcurr > networkSender.GetResponseObjectHead())
                    Send(networkSender.GetResponseObjectHead());
            }
            catch (Exception ex) when (reentrant)
            {
                // A failed send may have released the outer command's response buffer, so nothing more can be
                // written to it. The outer command rethrows once the broadcast to other subscribers completes.
                reentrantPublishFailure = ExceptionDispatchInfo.Capture(ex);
            }
            catch
            {
                // Ignore exceptions
            }
            finally
            {
                if (resumeSuppression)
                    replySender.StartSuppressing();
                else if (!reentrant)
                    networkSender.ExitAndReturnResponseObject();
            }
        }

        /// <summary>
        /// PUBLISH
        /// </summary>
        private bool NetworkPUBLISH(RespCommand cmd)
        {
            if (parseState.Count != 2)
            {
                var cmdName = cmd switch
                {
                    RespCommand.PUBLISH => nameof(RespCommand.PUBLISH),
                    RespCommand.SPUBLISH => nameof(RespCommand.SPUBLISH),
                    _ => throw new NotImplementedException()
                };
                return AbortWithWrongNumberOfArguments(cmdName);
            }

            if (cmd == RespCommand.SPUBLISH && clusterSession == null)
            {
                // Print error message
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_CLUSTER_DISABLED);
            }

            // A subscription-mode session may issue PUBLISH (RESP3, or RESP2 until rejected by
            // IsAllowedInSubscriptionMode); the broker can then deliver the message back to this same
            // session reentrantly, handled by the guard in Publish()/PatternPublish().
            // PUBLISH channel message => [*3\r\n$7\r\nPUBLISH\r\n$]7\r\nchannel\r\n$7\r\message\r\n

            var key = parseState.GetArgSliceByRef(0);
            var value = parseState.GetArgSliceByRef(1);

            if (subscribeBroker == null)
            {
                return AbortWithErrorMessage("ERR PUBLISH is disabled, enable it with --pubsub option."u8);
            }

            // Set the publishing thread id only for the duration of the synchronous broadcast, so a
            // reentrant self-delivery (publishing to a self-subscribed channel) can be detected in
            // Publish()/PatternPublish() without paying this cost on the general command path.
            int numClients;
            publishingThreadId = Environment.CurrentManagedThreadId;
            try
            {
                numClients = subscribeBroker.PublishNow(key, value);
            }
            finally
            {
                publishingThreadId = 0;
            }

            var selfDeliveryFailure = reentrantPublishFailure;
            reentrantPublishFailure = null;

            if (storeWrapper.serverOptions.EnableCluster)
            {
                var _key = parseState.GetArgSliceByRef(0).Span;
                var _val = parseState.GetArgSliceByRef(1).Span;

                // No choice but to block here as we're on the network thread
                AsyncUtils.BlockingWait(storeWrapper.clusterProvider.ClusterPublishAsync(cmd, _key, _val));
            }

            // A failed delivery to this session ends it, after the message is forwarded to the other nodes and
            // before the reply is written into the response buffer the failed send released
            selfDeliveryFailure?.Throw();

            while (!RespWriteUtils.TryWriteInt32(numClients, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        private bool NetworkSUBSCRIBE(RespCommand cmd)
        {
            if (parseState.Count < 1)
            {
                var cmdName = cmd switch
                {
                    RespCommand.SUBSCRIBE => nameof(RespCommand.SUBSCRIBE),
                    RespCommand.SSUBSCRIBE => nameof(RespCommand.SSUBSCRIBE),
                    _ => throw new NotImplementedException()
                };
                return AbortWithWrongNumberOfArguments(cmdName);
            }

            if (cmd == RespCommand.SSUBSCRIBE && clusterSession == null)
            {
                // Print error message
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_CLUSTER_DISABLED);
            }

            var disabledBroker = subscribeBroker == null;
            var header = cmd switch
            {
                RespCommand.SUBSCRIBE => CmdStrings.subscribe,
                RespCommand.SSUBSCRIBE => CmdStrings.ssubscribe,
                _ => throw new NotImplementedException()
            };

            // SUBSCRIBE|SUBSCRIBE channel1 channel2.. ==> [$9\r\nSUBSCRIBE\r\n$]8\r\nchannel1\r\n$8\r\nchannel2\r\n => Subscribe to channel1 and channel2
            for (var c = 0; c < parseState.Count; c++)
            {
                var key = parseState.GetArgSliceByRef(c);

                if (disabledBroker)
                    continue;

                while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                    SendAndReset();

                while (!RespWriteUtils.TryWriteBulkString(header, ref dcurr, dend))
                    SendAndReset();

                WriteBulkString(key.ReadOnlySpan);

                if (subscribeBroker.Subscribe(key, this))
                    numActiveChannels++;

                while (!RespWriteUtils.TryWriteInt32(numActiveChannels, ref dcurr, dend))
                    SendAndReset();
            }

            if (disabledBroker)
            {
                while (!RespWriteUtils.TryWriteError("ERR SUBSCRIBE is disabled, enable it with --pubsub option."u8, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            isSubscriptionSession = true;
            return true;
        }

        private bool NetworkPSUBSCRIBE()
        {
            if (parseState.Count < 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.PSUBSCRIBE));
            }

            // PSUBSCRIBE channel1 channel2.. ==> [$10\r\nPSUBSCRIBE\r\n$]8\r\nchannel1\r\n$8\r\nchannel2\r\n => PSubscribe to channel1 and channel2
            var disabledBroker = subscribeBroker == null;
            for (var c = 0; c < parseState.Count; c++)
            {
                var key = parseState.GetArgSliceByRef(c);

                if (disabledBroker)
                    continue;

                while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                    SendAndReset();

                while (!RespWriteUtils.TryWriteBulkString("psubscribe"u8, ref dcurr, dend))
                    SendAndReset();
                WriteBulkString(key.ReadOnlySpan);

                if (subscribeBroker.PatternSubscribe(key, this))
                    numActiveChannels++;

                while (!RespWriteUtils.TryWriteInt32(numActiveChannels, ref dcurr, dend))
                    SendAndReset();
            }

            if (disabledBroker)
            {
                while (!RespWriteUtils.TryWriteError("ERR SUBSCRIBE is disabled, enable it with --pubsub option."u8, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            isSubscriptionSession = true;
            return true;
        }

        private bool NetworkUNSUBSCRIBE()
        {
            // UNSUBSCRIBE channel1 channel2.. ==> [$11\r\nUNSUBSCRIBE\r\n]$8\r\nchannel1\r\n$8\r\nchannel2\r\n => Subscribe to channel1 and channel2

            if (parseState.Count == 0)
            {
                if (subscribeBroker == null)
                {
                    return AbortWithErrorMessage("ERR UNSUBSCRIBE is disabled, enable it with --pubsub option."u8);
                }

                var channels = subscribeBroker.ListAllSubscriptions(this);
                foreach (var channel in channels)
                {
                    while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                        SendAndReset();
                    while (!RespWriteUtils.TryWriteBulkString("unsubscribe"u8, ref dcurr, dend))
                        SendAndReset();

                    WriteBulkString(channel.ReadOnlySpan);

                    if (subscribeBroker.Unsubscribe(channel, this))
                        numActiveChannels--;
                    while (!RespWriteUtils.TryWriteInt32(numActiveChannels, ref dcurr, dend))
                        SendAndReset();
                }

                if (channels.Count == 0)
                {
                    while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                        SendAndReset();
                    while (!RespWriteUtils.TryWriteBulkString("unsubscribe"u8, ref dcurr, dend))
                        SendAndReset();

                    WriteNull();

                    while (!RespWriteUtils.TryWriteInt32(numActiveChannels, ref dcurr, dend))
                        SendAndReset();
                }

                if (numActiveChannels == 0)
                    isSubscriptionSession = false;

                return true;
            }

            for (var c = 0; c < parseState.Count; c++)
            {
                var key = parseState.GetArgSliceByRef(c);

                if (subscribeBroker != null)
                {
                    while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                        SendAndReset();
                    while (!RespWriteUtils.TryWriteBulkString("unsubscribe"u8, ref dcurr, dend))
                        SendAndReset();
                    WriteBulkString(key.ReadOnlySpan);

                    if (subscribeBroker.Unsubscribe(new ByteArrayWrapper(key), this))
                        numActiveChannels--;

                    while (!RespWriteUtils.TryWriteInt32(numActiveChannels, ref dcurr, dend))
                        SendAndReset();
                }
            }

            if (subscribeBroker == null)
            {
                while (!RespWriteUtils.TryWriteError("ERR UNSUBSCRIBE is disabled, enable it with --pubsub option."u8, ref dcurr, dend))
                    SendAndReset();
            }

            if (numActiveChannels == 0)
                isSubscriptionSession = false;

            return true;
        }

        private bool NetworkPUNSUBSCRIBE()
        {
            // PUNSUBSCRIBE channel1 channel2.. ==> [$11\r\nPUNSUBSCRIBE\r\n]$8\r\nchannel1\r\n$8\r\nchannel2\r\n => Subscribe to channel1 and channel2

            if (parseState.Count == 0)
            {
                if (subscribeBroker == null)
                {
                    return AbortWithErrorMessage("ERR PUNSUBSCRIBE is disabled, enable it with --pubsub option."u8);
                }

                List<ByteArrayWrapper> channels = subscribeBroker.ListAllPatternSubscriptions(this);
                foreach (var channel in channels)
                {
                    while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                        SendAndReset();
                    while (!RespWriteUtils.TryWriteBulkString("punsubscribe"u8, ref dcurr, dend))
                        SendAndReset();

                    WriteBulkString(channel.ReadOnlySpan);

                    if (subscribeBroker.PatternUnsubscribe(channel, this))
                        numActiveChannels--;

                    while (!RespWriteUtils.TryWriteInt32(numActiveChannels, ref dcurr, dend))
                        SendAndReset();
                }

                if (channels.Count == 0)
                {
                    while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                        SendAndReset();

                    while (!RespWriteUtils.TryWriteBulkString("punsubscribe"u8, ref dcurr, dend))
                        SendAndReset();

                    WriteNull();

                    while (!RespWriteUtils.TryWriteInt32(0, ref dcurr, dend))
                        SendAndReset();
                }

                if (numActiveChannels == 0)
                    isSubscriptionSession = false;

                return true;
            }

            for (var c = 0; c < parseState.Count; c++)
            {
                var key = parseState.GetArgSliceByRef(c);

                if (subscribeBroker != null)
                {
                    while (!RespWriteUtils.TryWriteArrayLength(3, ref dcurr, dend))
                        SendAndReset();
                    while (!RespWriteUtils.TryWriteBulkString("punsubscribe"u8, ref dcurr, dend))
                        SendAndReset();
                    WriteBulkString(key.ReadOnlySpan);

                    if (subscribeBroker.PatternUnsubscribe(new ByteArrayWrapper(key), this))
                        numActiveChannels--;

                    while (!RespWriteUtils.TryWriteInt32(numActiveChannels, ref dcurr, dend))
                        SendAndReset();
                }
            }

            if (subscribeBroker == null)
            {
                while (!RespWriteUtils.TryWriteError("ERR PUNSUBSCRIBE is disabled, enable it with --pubsub option."u8, ref dcurr, dend))
                    SendAndReset();
            }

            if (numActiveChannels == 0)
                isSubscriptionSession = false;

            return true;
        }

        private bool NetworkPUBSUB_CHANNELS()
        {
            if (parseState.Count > 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.PUBSUB_CHANNELS));
            }

            if (subscribeBroker is null)
            {
                return AbortWithErrorMessage(string.Format(CmdStrings.GenericPubSubCommandDisabled, "PUBSUB CHANNELS"));
            }

            List<ByteArrayWrapper> channels;
            if (parseState.Count == 0)
                channels = subscribeBroker.GetChannels();
            else
                channels = subscribeBroker.GetChannels(parseState.GetArgSliceByRef(0));

            while (!RespWriteUtils.TryWriteArrayLength(channels.Count, ref dcurr, dend))
                SendAndReset();

            foreach (var channel in channels)
            {
                WriteBulkString(channel.ReadOnlySpan);
            }
            return true;
        }

        private bool NetworkPUBSUB_NUMPAT()
        {
            if (parseState.Count > 0)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.PUBSUB_NUMPAT));
            }

            if (subscribeBroker is null)
            {
                return AbortWithErrorMessage(string.Format(CmdStrings.GenericPubSubCommandDisabled, "PUBSUB NUMPAT"));
            }

            var numPatSubs = subscribeBroker.NumPatternSubscriptions();

            while (!RespWriteUtils.TryWriteInt32(numPatSubs, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        private bool NetworkPUBSUB_NUMSUB()
        {
            if (subscribeBroker is null)
            {
                return AbortWithErrorMessage(string.Format(CmdStrings.GenericPubSubCommandDisabled, "PUBSUB NUMSUB"));
            }

            var numChannels = parseState.Count;
            while (!RespWriteUtils.TryWriteArrayLength(numChannels * 2, ref dcurr, dend))
                SendAndReset();

            for (int c = 0; c < numChannels; c++)
            {
                var channel = parseState.GetArgSliceByRef(c);

                WriteBulkString(channel.ReadOnlySpan);
                while (!RespWriteUtils.TryWriteInt32(subscribeBroker.NumSubscriptions(channel), ref dcurr, dend))
                    SendAndReset();
            }
            return true;
        }
    }
}
