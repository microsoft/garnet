// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
#pragma warning disable CS1591 // Missing XML comment for publicly visible type or member

    /// <summary>
    /// Operations on List.
    /// Persisted in the AOF via RespInputHeader.SubId, so values are EXPLICIT and APPEND-ONLY:
    /// never change/reorder an existing value; add new operations at the end with the next value.
    /// </summary>
    public enum ListOperation : byte
    {
        LPOP = 0,
        LPUSH = 1,
        LPUSHX = 2,
        RPOP = 3,
        RPUSH = 4,
        RPUSHX = 5,
        LLEN = 6,
        LTRIM = 7,
        LRANGE = 8,
        LINDEX = 9,
        LINSERT = 10,
        LREM = 11,
        RPOPLPUSH = 12,
        LMOVE = 13,
        LSET = 14,
        BRPOP = 15,
        BLPOP = 16,
        LPOS = 17,
    }

    /// <summary>
    /// Direction for the List operations
    /// </summary>
    public enum OperationDirection : byte
    {
        /// <summary>
        /// Left or head
        /// </summary>
        Left,

        /// <summary>
        /// Right or tail
        /// </summary>
        Right,
        Unknown,
    }

    /// <summary>
    /// List
    /// </summary>
    public partial class ListObject : GarnetObjectBase
    {
        readonly LinkedList<byte[]> list;

        /// <summary>
        /// Constructor
        /// </summary>
        public ListObject()
            : base(MemoryUtils.ListOverhead)
        {
            list = new LinkedList<byte[]>();
        }

        /// <summary>
        /// Construct from binary serialized form
        /// </summary>
        public ListObject(BinaryReader reader)
            : base(reader, MemoryUtils.ListOverhead)
        {
            list = new LinkedList<byte[]>();

            var count = ReadValidatedElementCount(reader, minEntryBytes: sizeof(int), out _);
            for (var i = 0; i < count; i++)
            {
                var item = ReadExactBytes(reader, reader.ReadInt32());
                _ = list.AddLast(item);
                UpdateSize(item);
            }
        }

        /// <summary>
        /// Copy constructor
        /// </summary>
        public ListObject(LinkedList<byte[]> list, long heapMemorySize)
            : base(heapMemorySize)
        {
            this.list = list;
        }

        /// <inheritdoc />
        public override byte Type => (byte)GarnetObjectType.List;

        /// <summary>
        /// Public getter for the list
        /// </summary>
        public LinkedList<byte[]> LnkList => list;

        /// <inheritdoc />
        public override void DoSerialize(BinaryWriter writer)
        {
            base.DoSerialize(writer);

            var count = list.Count;
            writer.Write(count);
            foreach (var item in list)
            {
                writer.Write(item.Length);
                writer.Write(item);
                count--;
            }
            Debug.Assert(count == 0);
        }

        /// <inheritdoc />
        public override void Dispose() { }

        /// <inheritdoc />
        public override GarnetObjectBase Clone() => new ListObject(list, HeapMemorySize);

        /// <inheritdoc />
        public override bool Operate(ref ObjectInput input, ref ObjectOutput output,
                                     byte respProtocolVersion)
        {
            if (input.header.type != GarnetObjectType.List)
            {
                // Indicates an incorrect type of key
                output.OutputFlags |= ObjectOutputFlags.WrongType;
                output.SpanByteAndMemory.Length = 0;
                return true;
            }

            switch (input.header.ListOp)
            {
                case ListOperation.LPUSH:
                case ListOperation.LPUSHX:
                    ListPush(ref input, ref output, true);
                    break;
                case ListOperation.LPOP:
                    ListPop(ref input, ref output, respProtocolVersion, true);
                    break;
                case ListOperation.RPUSH:
                case ListOperation.RPUSHX:
                    ListPush(ref input, ref output, false);
                    break;
                case ListOperation.RPOP:
                    ListPop(ref input, ref output, respProtocolVersion, false);
                    break;
                case ListOperation.LLEN:
                    ListLength(ref output);
                    break;
                case ListOperation.LTRIM:
                    ListTrim(ref input, ref output);
                    break;
                case ListOperation.LRANGE:
                    ListRange(ref input, ref output, respProtocolVersion);
                    break;
                case ListOperation.LINDEX:
                    ListIndex(ref input, ref output, respProtocolVersion);
                    break;
                case ListOperation.LINSERT:
                    ListInsert(ref input, ref output);
                    break;
                case ListOperation.LREM:
                    ListRemove(ref input, ref output);
                    break;
                case ListOperation.LSET:
                    ListSet(ref input, ref output, respProtocolVersion);
                    break;
                case ListOperation.LPOS:
                    ListPosition(ref input, ref output, respProtocolVersion);
                    break;

                default:
                    throw new GarnetException($"Unsupported operation {input.header.ListOp} in ListObject.Operate");
            }

            if (list.Count == 0)
                output.OutputFlags |= ObjectOutputFlags.RemoveKey;

            return true;
        }

        internal void UpdateSize(byte[] item, bool add = true)
        {
            var memorySize = Utility.RoundUp(item.Length, IntPtr.Size) + MemoryUtils.ByteArrayOverhead + MemoryUtils.ListEntryOverhead;

            if (add)
                HeapMemorySize += memorySize;
            else
            {
                HeapMemorySize -= memorySize;
                Debug.Assert(HeapMemorySize >= MemoryUtils.ListOverhead);
            }
        }

        /// <inheritdoc />
        public override unsafe void Scan(long start, out List<byte[]> items, out long cursor, int count = 10, byte* pattern = default, int patternLength = 0, bool isNoValue = false)
        {
            throw new NotImplementedException("For scan items in a list use LRANGE command");
        }
    }


    /// <summary>
    /// Extensions methods for LinkedList
    /// </summary>
    public static class LinkedListHelper
    {

        /// <summary>
        /// Extension method that gets an enumerable to compare the value of each node
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="list"></param>
        /// <returns></returns>
        public static IEnumerable<LinkedListNode<T>> Nodes<T>(this LinkedList<T> list)
        {
            for (var node = list.First; node != null; node = node.Next)
            {
                yield return node;
            }
        }
    }
}