// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// A prepared offline request batch with client-specific inputs.
    /// </summary>
    public struct Request
    {
        /// <summary>
        /// Serialized RESP protocol bytes, retained only for LightClient.
        /// </summary>
        public byte[] RespData;

        /// <summary>
        /// Size of the prepared RESP payload in bytes.
        /// </summary>
        public int ByteCount;

        /// <summary>
        /// Number of RESP commands in this batch (i.e., expected response count).
        /// For GET/SET: equals the batch size (one response per command).
        /// For MGET/MSET: equals 1 (single multi-key command, single response).
        /// </summary>
        public int CommandCount;

        internal OpType Operation;
        internal string OperationName;
        internal string[] Keys;
        internal string[][] Commands;
        internal string[][] Arguments;
        internal long EstimatedResponseBytes;
    }
}