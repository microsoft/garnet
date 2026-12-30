// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using Garnet.server;
using NUnit.Framework;

namespace Garnet.test
{
    [TestFixture]
    public class SortedSetTreeTests : TestBase
    {
        private static readonly double[] SpecialScores =
            [double.NaN, double.NegativeInfinity, double.MinValue, -1, -0.0, 0.0, double.Epsilon, 1, double.MaxValue, double.PositiveInfinity];

        [Test]
        public void EmptyTree()
        {
            var tree = new SortedSetTree();
            AssertMatches(tree, []);

            Assert.That(tree.Min, Is.EqualTo(default((double, byte[]))));
            Assert.That(tree.Max, Is.EqualTo(default((double, byte[]))));
            Assert.That(tree.Remove((0, [])), Is.False);
            Assert.That(tree.CountBefore(1, "a"u8, inclusive: true), Is.Zero);
            Assert.That(tree.CountBelow(double.PositiveInfinity, inclusive: true), Is.Zero);
        }

        [Test]
        public void SingleMember()
        {
            var tree = new SortedSetTree();
            var item = (1.0, "b"u8.ToArray());
            Assert.That(tree.Add(item), Is.True);
            Assert.That(tree.Add((1, "b"u8.ToArray())), Is.False);
            AssertMatches(tree, [item]);

            // The same member with another score, or another member with the same score, is not in the tree
            Assert.That(tree.Remove((2, "b"u8.ToArray())), Is.False);
            Assert.That(tree.Remove((1, "a"u8.ToArray())), Is.False);

            Assert.That(tree.Remove((1, "b"u8.ToArray())), Is.True);
            AssertMatches(tree, []);
        }

        /// <summary>
        /// Random additions and removals, compared after every step with a plain sorted list.
        /// </summary>
        /// <param name="seed">Seed for the operations</param>
        /// <param name="distinctScores">Number of different scores; few of them make many ties</param>
        [Test]
        public void RandomOperationsMatchSortedList([Values(1, 2, 3)] int seed, [Values(1, 5, 1000)] int distinctScores)
        {
            var random = new Random(seed);
            var tree = new SortedSetTree();
            var expected = new List<(double Score, byte[] Element)>();

            for (var step = 0; step < 3000; step++)
            {
                // Grow and shrink in turns, down to an empty tree
                var item = (Score: (double)random.Next(distinctScores), Element: Encoding.ASCII.GetBytes($"m{random.Next(300)}"));
                var adding = random.Next(10) < (step % 1000 < 500 ? 8 : 2);
                if (!adding && expected.Count > 0 && random.Next(4) > 0)
                    item = expected[random.Next(expected.Count)];

                var index = expected.BinarySearch(item, Garnet.server.SortedSetComparer.Instance);
                if (adding)
                {
                    Assert.That(tree.Add(item), Is.EqualTo(index < 0));
                    if (index < 0)
                        expected.Insert(~index, item);
                }
                else
                {
                    Assert.That(tree.Remove(item), Is.EqualTo(index >= 0));
                    if (index >= 0)
                        expected.RemoveAt(index);
                }

                Assert.That(tree.IsValid(), Is.True, $"Invariants after step {step}");
                Assert.That(tree.Count, Is.EqualTo(expected.Count));
                Assert.That(tree.CountBefore(item.Score, item.Element), Is.EqualTo(index < 0 ? ~index : index));

                if (step % 50 == 0)
                    AssertMatches(tree, expected);
            }
        }

        [Test]
        public void SpecialScoresKeepTheirOrder()
        {
            // The empty member and members that are a prefix of others are the limits of the byte order
            byte[][] elements = [[], [0], "a"u8.ToArray(), "ab"u8.ToArray(), [0xff]];
            var items = SpecialScores.Where(score => !(score == 0 && double.IsNegative(score)))
                .SelectMany(score => elements.Select(element => (score, element))).ToList();
            var shuffled = items.ToArray();
            new Random(1).Shuffle(shuffled);

            var tree = new SortedSetTree();
            foreach (var item in shuffled)
                Assert.That(tree.Add(item), Is.True);
            AssertMatches(tree, items);

            // Positive and negative zero are the same score
            Assert.That(tree.Add((-0.0, [])), Is.False);

            foreach (var item in shuffled)
            {
                Assert.That(tree.Remove(item), Is.True);
                Assert.That(tree.IsValid(), Is.True);
            }
            Assert.That(tree.Count, Is.Zero);
        }

        /// <summary>
        /// Adding in order and removing from one end are the least favorable patterns for a tree, and the usual ones for
        /// a queue ordered by time.
        /// </summary>
        [Test]
        public void StaysBalancedWhenUsedInOrder([Values] bool ascending, [Values] bool removeFirst)
        {
            const int Count = 5000;
            var items = Enumerable.Range(0, Count).Select(i => ((double)i, BitConverter.GetBytes(i))).ToList();

            var tree = new SortedSetTree();
            for (var i = 0; i < Count; i++)
            {
                _ = tree.Add(items[ascending ? i : Count - 1 - i]);
                if (i % 100 == 0)
                    Assert.That(tree.IsValid(), Is.True);
            }
            AssertMatches(tree, items);

            while (tree.Count > 0)
            {
                var item = removeFirst ? tree.Min : tree.Max;
                Assert.That(item, Is.EqualTo(removeFirst ? items[Count - tree.Count] : items[tree.Count - 1]));
                Assert.That(tree.Remove(item), Is.True);
                if (tree.Count % 100 == 0)
                    Assert.That(tree.IsValid(), Is.True);
            }
        }

        [Test]
        public void ModificationDuringEnumerationThrows([Values] bool add, [Values(1, 10)] int count)
        {
            var tree = new SortedSetTree();
            for (var i = 0; i < count; i++)
                _ = tree.Add((i, [(byte)i]));

            _ = Assert.Throws<InvalidOperationException>(() =>
            {
                foreach (var item in tree)
                    _ = add ? tree.Add((item.Score + 0.5, item.Element)) : tree.Remove(item);
            });

            // Removing works on a copy of the range
            foreach (var item in tree.GetRange(0, tree.Count / 2).ToList())
                Assert.That(tree.Remove(item), Is.True);
            Assert.That(tree.IsValid(), Is.True);
        }

        // Compares members by reference, so expected has to hold the arrays that were added
        private static void AssertMatches(SortedSetTree tree, List<(double Score, byte[] Element)> expected)
        {
            Assert.That(tree.IsValid(), Is.True);
            Assert.That(tree.Count, Is.EqualTo(expected.Count));

            Assert.That(tree.SequenceEqual(expected), Is.True);

            if (expected.Count > 0)
            {
                Assert.That(tree.Min, Is.EqualTo(expected[0]));
                Assert.That(tree.Max, Is.EqualTo(expected[^1]));
            }

            for (var i = 0; i < expected.Count; i++)
            {
                Assert.That(tree.CountBefore(expected[i].Score, expected[i].Element), Is.EqualTo(i));
                Assert.That(tree.CountBefore(expected[i].Score, expected[i].Element, inclusive: true), Is.EqualTo(i + 1));
            }

            foreach (var score in SpecialScores.Concat([0.5, 2, 3]))
            {
                Assert.That(tree.CountBelow(score, inclusive: false), Is.EqualTo(expected.Count(x => x.Score.CompareTo(score) < 0)));
                Assert.That(tree.CountBelow(score, inclusive: true), Is.EqualTo(expected.Count(x => x.Score.CompareTo(score) <= 0)));
            }

            var step = Math.Max(1, expected.Count / 7);
            for (var start = 0; start <= expected.Count; start += step)
            {
                for (var count = 0; count <= expected.Count - start; count += step)
                {
                    var range = expected.GetRange(start, count);
                    Assert.That(tree.GetRange(start, count).SequenceEqual(range), Is.True);
                    range.Reverse();
                    Assert.That(tree.GetRange(start, count, reverse: true).SequenceEqual(range), Is.True);
                }
            }
        }
    }
}