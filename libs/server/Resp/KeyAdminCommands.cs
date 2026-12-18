// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers;
using System.Diagnostics;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    internal sealed unsafe partial class RespServerSession : ServerSessionBase
    {
        /// <summary>
        /// RDB format version
        /// </summary>
        private readonly byte RDB_VERSION = 11;

        /// <summary>
        /// RESTORE
        /// </summary>
        /// <param name="storageApi"></param>
        /// <typeparam name="TGarnetApi"></typeparam>
        /// <returns></returns>
        bool NetworkRESTORE<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 3)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.RESTORE));
            }

            var key = parseState.GetArgSliceByRef(0);

            if (!parseState.TryGetLong(parseState.Count - 2, out var ttlMs))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            if (ttlMs < 0)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_INVALID_EXPIRE_TIME);
            }

            var expirationTicks = 0L;
            if (ttlMs > 0 && !ConvertUtils.TryRelativeMillisecondsToTicks(ttlMs, out expirationTicks))
            {
                return AbortWithErrorMessage(CmdStrings.GenericErrInvalidExpireTime, "restore");
            }

            var value = parseState.GetArgSliceByRef(2);

            var valueSpan = value.ReadOnlySpan;

            // check if length of value is at least 10
            if (valueSpan.Length < 10)
            {
                while (!RespWriteUtils.TryWriteError("ERR DUMP payload version or checksum are wrong", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // Restore is only implemented for string type
            if (valueSpan[0] != 0x00)
            {
                while (!RespWriteUtils.TryWriteError("ERR RESTORE currently only supports string types", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // get footer (2 bytes of rdb version + 8 bytes of crc)
            var footer = valueSpan[^10..];

            var rdbVersion = (footer[1] << 8) | footer[0];

            if (rdbVersion > RDB_VERSION)
            {
                while (!RespWriteUtils.TryWriteError("ERR DUMP payload version or checksum are wrong", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // crc is calculated over the encoded payload length, payload and the rdb version bytes
            // skip's the value type byte and crc64 bytes
            var calculatedCrc = new ReadOnlySpan<byte>(Crc64.Hash(valueSpan.Slice(0, valueSpan.Length - 8)));

            // skip's rdb version bytes
            var payloadCrc = footer[2..];

            if (calculatedCrc.SequenceCompareTo(payloadCrc) != 0)
            {
                while (!RespWriteUtils.TryWriteError("ERR DUMP payload version or checksum are wrong", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // decode the length of payload
            if (!RespLengthEncodingUtils.TryReadLength(valueSpan.Slice(1), out var length, out var payloadStart))
            {
                while (!RespWriteUtils.TryWriteError("ERR DUMP payload length format is invalid", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // Validate decoded length matches payload body before the 10-byte footer (2-byte RDB version + 8-byte CRC64)
            var availablePayloadLength = valueSpan.Length - 10 - (payloadStart + 1);
            if (length < 0 || availablePayloadLength < 0 || length != availablePayloadLength)
            {
                while (!RespWriteUtils.TryWriteError("ERR DUMP payload version or checksum are wrong", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // Start from payload start and skip the value type byte
            var val = value.ReadOnlySpan.Slice(payloadStart + 1, length);

            // The first byte of the payload identifies the value type: 0x00 is a string, other values
            // are Garnet object types (see GarnetObjectType) produced by DUMP of a collection.
            var valueType = valueSpan[0];

            if (valueType == 0x00)
                return RestoreString(key, expiry, val, ref storageApi);

            return RestoreObject(key, expiry, valueType, val, ref storageApi);
        }

        /// <summary>
        /// Restores a string value produced by DUMP.
        /// </summary>
        private bool RestoreString<TGarnetApi>(PinnedSpanByte key, int expiry, ReadOnlySpan<byte> val, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            var valArgSlice = scratchBufferBuilder.CreateArgSlice(val);

            parseState.InitializeWithArgument(valArgSlice);

            StringInput input;
            if (ttlMs > 0)
            {
                input = new StringInput(RespCommand.SETEXNX, ref parseState, arg1: expirationTicks);
            }
            else
            {
                input = new StringInput(RespCommand.SETEXNX, ref parseState);
            }

            var status = storageApi.SET_Conditional(key, ref input);

            scratchBufferBuilder.RewindScratchBuffer(valArgSlice);

            if (status is GarnetStatus.NOTFOUND)
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_BUSSYKEY, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// Restores a Garnet object (Set/SortedSet/Hash/List) produced by DUMP.
        /// </summary>
        private bool RestoreObject<TGarnetApi>(PinnedSpanByte key, int expiry, byte valueType, ReadOnlySpan<byte> val, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            // RESTORE fails if the key already exists (Garnet does not yet support the REPLACE option).
            if (storageApi.EXISTS(key) == GarnetStatus.OK)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_BUSSYKEY, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // DUMP stores the object type byte as the payload's value-type byte, separate from the
            // object body, so prepend it back to rebuild the object serializer's input.
            var serialized = new byte[val.Length + 1];
            serialized[0] = valueType;
            val.CopyTo(serialized.AsSpan(1));

            IGarnetObject garnetObject;
            try
            {
                garnetObject = storeWrapper.GarnetObjectSerializer.Deserialize(serialized);
            }
            catch (GarnetException)
            {
                garnetObject = null;
            }

            if (garnetObject is null)
            {
                while (!RespWriteUtils.TryWriteError("ERR Bad data format", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            storageApi.SET(key, garnetObject);

            if (expiry > 0)
                storageApi.EXPIRE(key, TimeSpan.FromSeconds(expiry), out _, ExpireOption.None);

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// DUMP 
        /// </summary>
        bool NetworkDUMP<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.DUMP));
            }

            var key = parseState.GetArgSliceByRef(0);

            var status = storageApi.GET(key, out PinnedSpanByte value);

            if (status is GarnetStatus.OK)
            {
                // String value: value type byte 0x00 followed by the raw value.
                WriteDumpResult(0x00, value.ReadOnlySpan);
                return true;
            }

            if (status is GarnetStatus.WRONGTYPE)
            {
                // The key holds an object (Set/SortedSet/Hash/List): serialize it with Garnet's object serializer.
                var objectStatus = storageApi.GET(key, out ObjectOutput objectOutput);
                if (objectStatus is GarnetStatus.OK && objectOutput.GarnetObject is not null)
                {
                    GarnetObjectSerializer.Serialize(objectOutput.GarnetObject, out var serialized);

                    // The serializer output starts with the GarnetObjectType byte; use it as the payload's
                    // value-type byte and store the remaining bytes as the body (mirrors the string layout).
                    WriteDumpResult(serialized[0], serialized.AsSpan(1));
                    return true;
                }
            }

            // Key does not exist (or the object was concurrently removed): return null, matching the original behavior.
            WriteNull();
            return true;
        }

        /// <summary>
        /// Writes a DUMP reply as a RESP bulk string with the layout:
        /// [value type][RESP length-encoded payload length][payload][RDB version][CRC64].
        /// </summary>
        private void WriteDumpResult(byte valueType, ReadOnlySpan<byte> payload)
        {
            Span<byte> encodedLength = stackalloc byte[5];

            if (!RespLengthEncodingUtils.TryWriteLength(payload.Length, encodedLength, out var bytesWritten))
            {
                while (!RespWriteUtils.TryWriteError("ERR DUMP payload length is invalid", ref dcurr, dend))
                    SendAndReset();
                return;
            }

            encodedLength = encodedLength.Slice(0, bytesWritten);

            // Len of the dump (payload type + redis encoded payload len + payload len + rdb version + crc64)
            var len = 1 + encodedLength.Length + payload.Length + 2 + 8;
            Span<byte> lengthInASCIIBytes = stackalloc byte[NumUtils.CountDigits(len)];
            var lengthInASCIIBytesLen = NumUtils.WriteInt64(len, lengthInASCIIBytes);

            // Total len (% + length of ascii bytes + CR LF + payload type + redis encoded payload len + payload len + rdb version + crc64 + CR LF)
            var totalLength = 1 + lengthInASCIIBytesLen + 2 + 1 + encodedLength.Length + payload.Length + 2 + 8 + 2;

            byte[] rentedBuffer = null;
            var buffer = totalLength <= (dend - dcurr)
                ? new Span<byte>(dcurr, (int)(dend - dcurr))
                : (rentedBuffer = ArrayPool<byte>.Shared.Rent(totalLength));

            var offset = 0;

            // Write RESP bulk string prefix and length
            buffer[offset++] = 0x24; // '$'
            lengthInASCIIBytes.CopyTo(buffer[offset..]);
            offset += lengthInASCIIBytes.Length;
            buffer[offset++] = 0x0D; // CR
            buffer[offset++] = 0x0A; // LF

            // value type byte
            buffer[offset++] = valueType;

            // length of the payload
            encodedLength.CopyTo(buffer[offset..]);
            offset += encodedLength.Length;

            // copy payload to buffer
            payload.CopyTo(buffer[offset..]);
            offset += payload.Length;

            // Write RDB version
            buffer[offset++] = (byte)(RDB_VERSION & 0xff);
            buffer[offset++] = (byte)((RDB_VERSION >> 8) & 0xff);

            // Compute and write CRC64 checksum over the value type byte, encoded length, payload and RDB version
            var payloadToHash = buffer.Slice(1 + lengthInASCIIBytes.Length + 2,
                1 + encodedLength.Length + payload.Length + 2);

            var crcBytes = Crc64.Hash(payloadToHash);
            crcBytes.CopyTo(buffer[offset..]);
            offset += crcBytes.Length;

            // Write final CRLF
            buffer[offset++] = 0x0D; // CR
            buffer[offset] = 0x0A; // LF

            if (rentedBuffer is not null)
            {
                WriteDirectLarge(buffer.Slice(0, totalLength));
                ArrayPool<byte>.Shared.Return(rentedBuffer);
            }
            else
            {
                dcurr += totalLength;
            }
        }

        /// <summary>
        /// TryRENAME
        /// </summary>
        private bool NetworkRENAME<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 2)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.RENAME));

            var oldKeySlice = parseState.GetArgSliceByRef(0);
            var newKeySlice = parseState.GetArgSliceByRef(1);

            var status = storageApi.RENAME(oldKeySlice, newKeySlice);

            switch (status)
            {
                case GarnetStatus.OK:
                    while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                        SendAndReset();
                    break;
                case GarnetStatus.NOTFOUND:
                    while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_NOSUCHKEY, ref dcurr, dend))
                        SendAndReset();
                    break;
            }
            return true;
        }

        /// <summary>
        /// TryRENAMENX
        /// </summary>
        private bool NetworkRENAMENX<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 2)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.RENAMENX));

            var oldKeySlice = parseState.GetArgSliceByRef(0);
            var newKeySlice = parseState.GetArgSliceByRef(1);

            var status = storageApi.RENAMENX(oldKeySlice, newKeySlice, out var result);

            if (status == GarnetStatus.OK)
            {
                // Integer reply: 1 if key was renamed to newkey.
                // Integer reply: 0 if newkey already exists.
                while (!RespWriteUtils.TryWriteInt32(result, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_NOSUCHKEY, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// GETDEL command processor
        /// </summary>
        /// <typeparam name="TGarnetApi"> Garnet API type </typeparam>
        /// <param name="garnetApi"> Garnet API reference </param>
        /// <returns> True if successful, false otherwise </returns>
        private bool NetworkGETDEL<TGarnetApi>(ref TGarnetApi garnetApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.GETDEL));
            }

            var sbKey = parseState.GetArgSliceByRef(0);
            var output = GetStringOutput();
            var status = garnetApi.GETDEL(sbKey, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else if (status == GarnetStatus.WRONGTYPE)
            {
                WriteError(CmdStrings.RESP_ERR_WRONG_TYPE);
            }
            else
            {
                Debug.Assert(output.SpanByteAndMemory.IsSpanByte);
                WriteNull();
            }

            return true;
        }

        /// <summary>
        /// EXISTS or TOUCH multiple keys.
        /// </summary>
        /// <typeparam name="TGarnetApi"></typeparam>
        /// <param name="command"></param>
        /// <param name="storageApi"></param>
        /// <returns></returns>
        private bool NetworkEXISTS<TGarnetApi>(RespCommand command, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            var count = parseState.Count;
            if (count < 1)
            {
                return AbortWithWrongNumberOfArguments(command.ToString());
            }

            var exists = 0;

            // Prepare input
            var input = new UnifiedInput(command);

            var output = new UnifiedOutput();

            for (var i = 0; i < parseState.Count; i++)
            {
                var key = parseState.GetArgSliceByRef(i);
                var status = command == RespCommand.TOUCH
                    ? storageApi.TOUCH(key, ref input, ref output)
                    : storageApi.EXISTS(key, ref input, ref output);
                if (status == GarnetStatus.OK)
                    exists++;
            }

            while (!RespWriteUtils.TryWriteInt32(exists, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// Set a timeout on a key.
        /// EXPIRE key seconds [NX | XX | GT | LT]
        /// PEXPIRE key milliseconds [NX | XX | GT | LT]
        /// EXPIREAT key unix-time-seconds [NX | XX | GT | LT]
        /// PEXPIREAT key unix-time-milliseconds [NX | XX | GT | LT]
        /// </summary>
        /// <typeparam name="TGarnetApi"></typeparam>
        /// <param name="command">Indicates which command to use.</param>
        /// <param name="storageApi"></param>
        /// <returns></returns>
        private bool NetworkEXPIRE<TGarnetApi>(RespCommand command, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            var count = parseState.Count;
            if (count < 2 || count > 4)
            {
                return AbortWithWrongNumberOfArguments(command.ToString());
            }

            var key = parseState.GetArgSliceByRef(0);

            if (!parseState.TryGetLong(1, out var expiration))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            if (expiration < 0)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_INVALID_EXPIRE_TIME);
            }

            var expireOption = ExpireOption.None;
            if (parseState.Count > 2)
            {
                if (!parseState.TryGetExpireOption(2, out expireOption))
                {
                    return AbortWithErrorMessage(CmdStrings.GenericErrUnsupportedOption, parseState.GetString(2));
                }

                if (parseState.Count > 3)
                {
                    if (!parseState.TryGetExpireOption(3, out var additionExpireOption))
                    {
                        return AbortWithErrorMessage(CmdStrings.GenericErrUnsupportedOption, parseState.GetString(3));
                    }

                    if (expireOption == ExpireOption.XX && (additionExpireOption == ExpireOption.GT ||
                                                            additionExpireOption == ExpireOption.LT))
                    {
                        expireOption = ExpireOption.XX | additionExpireOption;
                    }
                    else if (expireOption == ExpireOption.GT && additionExpireOption == ExpireOption.XX)
                    {
                        expireOption = ExpireOption.XXGT;
                    }
                    else if (expireOption == ExpireOption.LT && additionExpireOption == ExpireOption.XX)
                    {
                        expireOption = ExpireOption.XXLT;
                    }
                    else
                    {
                        return AbortWithErrorMessage("ERR NX and XX, GT or LT options at the same time are not compatible"u8);
                    }
                }
            }

            // Convert to expiration time in ticks, rejecting values that would overflow the representable date range
            long expirationTimeInTicks;
            var isValidExpiration = command switch
            {
                RespCommand.EXPIRE => ConvertUtils.TryRelativeSecondsToTicks(expiration, out expirationTimeInTicks),
                RespCommand.PEXPIRE => ConvertUtils.TryRelativeMillisecondsToTicks(expiration, out expirationTimeInTicks),
                RespCommand.EXPIREAT => ConvertUtils.TryUnixTimestampInSecondsToTicks(expiration, out expirationTimeInTicks),
                _ => ConvertUtils.TryUnixTimestampInMillisecondsToTicks(expiration, out expirationTimeInTicks)
            };

            if (!isValidExpiration)
            {
                return AbortWithErrorMessage(CmdStrings.GenericErrInvalidExpireTime, command.ToString().ToLowerInvariant());
            }

            // Encode expiration time and expiration option and pass them into the input object
            var expirationWithOption = new ExpirationWithOption(expirationTimeInTicks, expireOption);

            var input = new UnifiedInput(RespCommand.EXPIRE, arg1: expirationWithOption.Word);

            // Prepare UnifiedOutput output
            var output = GetUnifiedOutput();

            var status = storageApi.EXPIRE(key, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_RETURN_VAL_0, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// PERSIST command
        /// </summary>
        /// <typeparam name="TGarnetApi"></typeparam>
        /// <param name="storageApi">The Garnet API instance</param>
        /// <returns></returns>
        private bool NetworkPERSIST<TGarnetApi>(ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.PERSIST));
            }

            var key = parseState.GetArgSliceByRef(0);

            // Prepare input
            var input = new UnifiedInput(RespCommand.PERSIST);

            // Prepare UnifiedOutput output
            var output = GetUnifiedOutput();

            var status = storageApi.PERSIST(key, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_RETURN_VAL_0, ref dcurr, dend))
                    SendAndReset();
            }
            return true;
        }

        /// <summary>
        /// Returns the remaining time to live of a key that has a timeout.
        /// </summary>
        /// <typeparam name="TGarnetApi"></typeparam>
        /// <param name="command">either if the call is for tll or pttl command</param>
        /// <param name="storageApi"></param>
        /// <returns></returns>
        private bool NetworkTTL<TGarnetApi>(RespCommand command, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(command.ToString());
            }

            var key = parseState.GetArgSliceByRef(0);

            // Prepare input
            var input = new UnifiedInput(command);

            // Prepare UnifiedOutput output
            var output = GetUnifiedOutput();

            var status = storageApi.TTL(key, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_RETURN_VAL_N2, ref dcurr, dend))
                    SendAndReset();
            }
            return true;
        }

        /// <summary>
        /// Get the absolute Unix timestamp at which the given key will expire.
        /// </summary>
        /// <typeparam name="TGarnetApi"></typeparam>
        /// <param name="command">either if the call is for EXPIRETIME or PEXPIRETIME command</param>
        /// <param name="storageApi"></param>
        /// <returns>Returns the absolute Unix timestamp (since January 1, 1970) in seconds or milliseconds at which the given key will expire.</returns>
        private bool NetworkEXPIRETIME<TGarnetApi>(RespCommand command, ref TGarnetApi storageApi)
            where TGarnetApi : IGarnetApi
        {
            if (parseState.Count != 1)
            {
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.EXPIRETIME));
            }

            var key = parseState.GetArgSliceByRef(0);

            // Prepare input
            var input = new UnifiedInput(command);

            // Prepare UnifiedOutput output
            var output = GetUnifiedOutput();

            var status = storageApi.EXPIRETIME(key, ref input, ref output);

            if (status == GarnetStatus.OK)
            {
                ProcessOutput(output.SpanByteAndMemory);
            }
            else
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_RETURN_VAL_N2, ref dcurr, dend))
                    SendAndReset();
            }
            return true;
        }
    }
}