// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Garnet.server
{
    /// <summary>
    /// The members of a sorted set in score order; members with equal scores are ordered by their bytes.
    /// Finding, adding or removing a member, and converting between members and positions, take O(log n).
    /// </summary>
    /// <remarks>
    /// This is a weight-balanced binary search tree. Three invariants hold between operations:
    /// <list type="number">
    /// <item>Order: a node comes after everything in its left subtree and before everything in its right subtree.</item>
    /// <item>Size: <see cref="Node.Size"/> is the number of nodes in the subtree rooted at the node.</item>
    /// <item>Balance: with weight = size + 1, neither child weighs more than <see cref="MaxWeightRatio"/> times its sibling.
    /// A child therefore has at most 3/4 of its parent's weight, which bounds the height by log(n + 1) / log(4/3).</item>
    /// </list>
    /// Sizes give positions and drive the balancing, so nodes hold no other bookkeeping. The sizes of a node and one child
    /// imply the size of the other child, so siblings of the nodes on a path are only loaded when a rotation needs them.
    /// Reads don't change the tree and can run concurrently; a write needs exclusive access.
    /// </remarks>
    internal sealed class SortedSetTree : IEnumerable<(double Score, byte[] Element)>
    {
        private sealed class Node(double score, byte[] element)
        {
            public readonly double Score = score;
            public readonly byte[] Element = element;
            public Node Left;
            public Node Right;
            public int Size = 1;
        }

        // The balance limits. After one insertion or removal, a single or double rotation per level restores balance for
        // these values. Other integer pairs don't guarantee that (Hirai and Yamamoto, "Balancing weight-balanced trees").
        private const int MaxWeightRatio = 3;
        private const int DoubleRotationRatio = 2;

        private Node root;

        // Changes with every write, so that an enumeration can detect that the tree was modified under it
        private int version;

        /// <summary>
        /// The number of members.
        /// </summary>
        public int Count => SizeOf(root);

        /// <summary>
        /// The first member, or default if there are none.
        /// </summary>
        public (double Score, byte[] Element) Min
        {
            get
            {
                if (root is null)
                    return default;

                var node = root;
                while (node.Left is not null)
                    node = node.Left;
                return (node.Score, node.Element);
            }
        }

        /// <summary>
        /// The last member, or default if there are none.
        /// </summary>
        public (double Score, byte[] Element) Max
        {
            get
            {
                if (root is null)
                    return default;

                var node = root;
                while (node.Right is not null)
                    node = node.Right;
                return (node.Score, node.Element);
            }
        }

        /// <summary>
        /// Adds a member.
        /// </summary>
        /// <returns>False if the member is already present with this score.</returns>
        public bool Add((double Score, byte[] Element) item)
        {
            if (!Add(ref root, item.Score, item.Element))
                return false;
            version++;
            return true;
        }

        /// <summary>
        /// Removes a member.
        /// </summary>
        /// <returns>False if the member is not present with this score.</returns>
        public bool Remove((double Score, byte[] Element) item)
        {
            if (!Remove(ref root, item.Score, item.Element))
                return false;
            version++;
            return true;
        }

        /// <summary>
        /// Counts the members ordered before the given one, which is its position if it is present.
        /// </summary>
        /// <param name="score">Score of the member</param>
        /// <param name="element">Bytes of the member, which doesn't have to be present</param>
        /// <param name="inclusive">Whether to count the member itself as well</param>
        public int CountBefore(double score, ReadOnlySpan<byte> element, bool inclusive = false)
        {
            var count = 0;
            var node = root;
            while (node is not null)
            {
                var order = Compare(score, element, node);
                if (order > 0 || (order == 0 && inclusive))
                {
                    count += node.Size - SizeOf(node.Right);
                    node = node.Right;
                }
                else
                {
                    node = node.Left;
                }
            }
            return count;
        }

        /// <summary>
        /// Counts the members with a score below the given one.
        /// </summary>
        /// <param name="score">Score to compare with</param>
        /// <param name="inclusive">Whether to count members with exactly this score as well</param>
        public int CountBelow(double score, bool inclusive)
        {
            var count = 0;
            var node = root;
            while (node is not null)
            {
                // CompareTo orders NaN before all other scores, as the tree does
                var order = score.CompareTo(node.Score);
                if (order > 0 || (order == 0 && inclusive))
                {
                    count += node.Size - SizeOf(node.Right);
                    node = node.Right;
                }
                else
                {
                    node = node.Left;
                }
            }
            return count;
        }

        /// <summary>
        /// Enumerates the members at positions [start, start + count).
        /// </summary>
        /// <param name="start">Position of the first member</param>
        /// <param name="count">Number of members</param>
        /// <param name="reverse">Whether to go from the last of these members to the first</param>
        public IEnumerable<(double Score, byte[] Element)> GetRange(int start, int count, bool reverse = false)
        {
            Debug.Assert(start >= 0 && count >= 0 && start <= Count - count);

            if (count == 0)
                yield break;

            // Walk down to the member to start from. The stack keeps the nodes on the way that come after it, at most one per
            // level. Its initial capacity is the height of a perfectly balanced tree.
            var pending = new Stack<Node>(BitOperations.Log2((uint)Count) + 1);
            var skip = reverse ? Count - start - count : start;
            for (var node = root; ;)
            {
                var (near, far) = reverse ? (node.Right, node.Left) : (node.Left, node.Right);
                var nearSize = SizeOf(near);
                if (skip > nearSize)
                {
                    skip -= nearSize + 1;
                    node = far;
                    continue;
                }

                pending.Push(node);
                if (skip == nearSize)
                    break;
                node = near;
            }

            var startVersion = version;
            while (true)
            {
                var next = pending.Pop();
                yield return (next.Score, next.Element);

                if (version != startVersion)
                    throw new InvalidOperationException("The sorted set was modified during enumeration.");
                if (--count == 0)
                    yield break;

                for (var node = reverse ? next.Left : next.Right; node is not null; node = reverse ? node.Right : node.Left)
                    pending.Push(node);
            }
        }

        /// <inheritdoc/>
        public IEnumerator<(double Score, byte[] Element)> GetEnumerator() => GetRange(0, Count).GetEnumerator();

        /// <inheritdoc/>
        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int SizeOf(Node node) => node is null ? 0 : node.Size;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int Compare(double score, ReadOnlySpan<byte> element, Node node)
        {
            var order = score.CompareTo(node.Score);
            return order != 0 ? order : element.SequenceCompareTo(node.Element);
        }

        private static bool Add(ref Node node, double score, byte[] element)
        {
            if (node is null)
            {
                node = new Node(score, element);
                return true;
            }

            var order = Compare(score, element, node);
            if (order == 0)
                return false;

            if (order < 0)
            {
                if (!Add(ref node.Left, score, element))
                    return false;
                node.Size++;
                if (IsTooHeavy(node.Left.Size, node))
                    LiftLeft(ref node);
            }
            else
            {
                if (!Add(ref node.Right, score, element))
                    return false;
                node.Size++;
                if (IsTooHeavy(node.Right.Size, node))
                    LiftRight(ref node);
            }
            return true;
        }

        private static bool Remove(ref Node node, double score, byte[] element)
        {
            if (node is null)
                return false;

            var order = Compare(score, element, node);
            if (order < 0)
            {
                if (!Remove(ref node.Left, score, element))
                    return false;
                OnRemovedFromLeft(ref node);
            }
            else if (order > 0)
            {
                if (!Remove(ref node.Right, score, element))
                    return false;
                OnRemovedFromRight(ref node);
            }
            else if (node.Left is null)
            {
                node = node.Right;
            }
            else if (node.Right is null)
            {
                node = node.Left;
            }
            else
            {
                // The next member takes the place of the removed one
                var next = RemoveFirst(ref node.Right);
                next.Left = node.Left;
                next.Right = node.Right;
                next.Size = node.Size;
                node = next;
                OnRemovedFromRight(ref node);
            }
            return true;
        }

        private static Node RemoveFirst(ref Node node)
        {
            var first = node;
            if (first.Left is null)
            {
                node = first.Right;
                return first;
            }

            first = RemoveFirst(ref node.Left);
            OnRemovedFromLeft(ref node);
            return first;
        }

        private static void OnRemovedFromLeft(ref Node node)
        {
            node.Size--;
            if (IsTooHeavy(node.Size - 1 - SizeOf(node.Left), node))
                LiftRight(ref node);
        }

        private static void OnRemovedFromRight(ref Node node)
        {
            node.Size--;
            if (IsTooHeavy(node.Size - 1 - SizeOf(node.Right), node))
                LiftLeft(ref node);
        }

        /// <summary>
        /// Whether a child of this size weighs more than <see cref="MaxWeightRatio"/> times its sibling.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool IsTooHeavy(int childSize, Node parent)
        {
            // The weights of the two children add up to the weight of their parent
            var weight = childSize + 1L;
            return weight > MaxWeightRatio * (parent.Size + 1L - weight);
        }

        // Moves weight from the left to the right. If most of it is in the middle, between the left child and the node,
        // one rotation would only move it across, so that subtree is split first.
        private static void LiftLeft(ref Node node)
        {
            var left = node.Left;
            if (SizeOf(left.Right) + 1L >= DoubleRotationRatio * (SizeOf(left.Left) + 1L))
                RotateLeft(ref node.Left);
            RotateRight(ref node);
        }

        // Moves weight from the right to the left, the mirror image of LiftLeft
        private static void LiftRight(ref Node node)
        {
            var right = node.Right;
            if (SizeOf(right.Left) + 1L >= DoubleRotationRatio * (SizeOf(right.Right) + 1L))
                RotateRight(ref node.Right);
            RotateLeft(ref node);
        }

        private static void RotateLeft(ref Node node)
        {
            var top = node.Right;
            node.Right = top.Left;
            top.Left = node;
            top.Size = node.Size;
            node.Size = SizeOf(node.Left) + SizeOf(node.Right) + 1;
            node = top;
        }

        private static void RotateRight(ref Node node)
        {
            var top = node.Left;
            node.Left = top.Right;
            top.Right = node;
            top.Size = node.Size;
            node.Size = SizeOf(node.Left) + SizeOf(node.Right) + 1;
            node = top;
        }

        /// <summary>
        /// Checks the invariants of the whole tree, for tests.
        /// </summary>
        internal bool IsValid()
        {
            return IsValid(root);

            static bool IsValid(Node node)
            {
                if (node is null)
                    return true;

                int left = SizeOf(node.Left), right = SizeOf(node.Right);
                return IsValid(node.Left) && IsValid(node.Right)
                    && node.Size == left + right + 1
                    && Math.Max(left, right) + 1L <= MaxWeightRatio * (Math.Min(left, right) + 1L)
                    && (node.Left is null || Compare(node.Left.Score, node.Left.Element, node) < 0)
                    && (node.Right is null || Compare(node.Right.Score, node.Right.Element, node) > 0);
            }
        }
    }
}