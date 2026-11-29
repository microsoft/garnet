// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using Tsavorite.devices;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    public static class TestUtils
    {
        // Various categories used to group tests
        internal const string SmokeTestCategory = "Smoke";
        internal const string StressTestCategory = "Stress";
        internal const string TsavoriteKVTestCategory = "TsavoriteKV";
        internal const string ReadTestCategory = "Read";
        internal const string TransactionalUnsafeContextTestCategory = "TransactionalUnsafeContext";
        internal const string ReadCacheTestCategory = "ReadCache";
        internal const string LockTestCategory = "Locking";
        internal const string LockTableTestCategory = "LockTable";
        internal const string CheckpointRestoreCategory = "CheckpointRestore";
        internal const string MallocFixedPageSizeCategory = "MallocFixedPageSize";
        internal const string RMWTestCategory = "RMW";
        internal const string IteratorCategory = "Iterator";
        internal const string ModifiedBitTestCategory = "ModifiedBitTest";
        internal const string RevivificationCategory = "Revivification";
        internal const string MultiLevelPageArrayCategory = "MultiLevelPageArray";
        internal const string ObjectIdMapCategory = "ObjectIdMap";
        internal const string OverflowFieldCategory = "OverflowField";
        internal const string LogRecordCategory = "LogRecord";
        internal const string ObjectLogCategory = "ObjectLog";

        // Use 4KB page size for tests, independent of device sector size
        public const int MinKvLogPageSizeBits = LogSettings.kMinPageSizeBits;
        public const int MinKvLogPageSize = 1 << MinKvLogPageSizeBits;
        public const int MinKvLogMemorySizeBits = MinKvLogPageSizeBits + 1;
        public const int MinKvLogMemorySize = 1 << MinKvLogMemorySizeBits;

        public static ILoggerFactory TestLoggerFactory = CreateLoggerFactoryInstance(TestContext.Progress, LogLevel.Trace);

        /// <summary>
        /// Delete a directory recursively
        /// </summary>
        /// <param name="path">The folder to delete</param>
        /// <param name="wait">If true, loop on exceptions that are retryable, and verify the directory no longer exists. Generally true on SetUp, false on TearDown</param>
        internal static void DeleteDirectory(string path, bool wait = false)
        {
            while (true)
            {
                try
                {
                    if (!Directory.Exists(path))
                        return;
                    foreach (string directory in Directory.GetDirectories(path))
                        DeleteDirectory(directory, wait);
                    break;
                }
                catch
                {
                }
            }

            while (true)
            {
                // Exceptions may happen due to a handle briefly remaining held after Dispose().
                try
                {
                    Directory.Delete(path, true);
                }
                catch (Exception ex) when (ex is IOException ||
                                           ex is UnauthorizedAccessException)
                {
                }
                if (!wait || !Directory.Exists(path))
                    break;
                _ = Thread.Yield();
            }
        }

        /// <summary>
        /// Create a clean new directory, removing a previous one if needed.
        /// </summary>
        /// <param name="path"></param>
        internal static void RecreateDirectory(string path)
        {
            if (Directory.Exists(path))
                DeleteDirectory(path);

            // Don't catch; if this fails, so should the test
            Directory.CreateDirectory(path);
        }

        /// <summary>
        /// Create logger factory for given TextWriter and loglevel
        /// E.g. Use with TestContext.Progress to print logs while test is running.
        /// </summary>
        /// <param name="textWriter"></param>
        /// <param name="logLevel"></param>
        /// <param name="scope"></param>
        /// <returns></returns>
        public static ILoggerFactory CreateLoggerFactoryInstance(TextWriter textWriter, LogLevel logLevel, string scope = "")
        {
            return LoggerFactory.Create(builder =>
            {
                builder.AddProvider(new NUnitLoggerProvider(textWriter, scope));
                builder.SetMinimumLevel(logLevel);
            });
        }

        internal static bool IsRunningAzureTests => "yes".Equals(Environment.GetEnvironmentVariable("RunAzureTests")) || "yes".Equals(Environment.GetEnvironmentVariable("RUNAZURETESTS"));

        internal static void IgnoreIfNotRunningAzureTests()
        {
            // Need this environment variable set AND Azure Storage Emulator running
            if (!IsRunningAzureTests)
                Assert.Ignore("Environment variable RunAzureTests is not defined");
        }

        // Used to test the various devices by using the same test with VALUES parameter
        // Cannot use LocalStorageDevice from non-Windows OS platform
        public enum TestDeviceType
        {
            LSD,
            EmulatedAzure,
            MLSD,
            LocalMemory
        }

        internal const int DefaultLocalMemoryDeviceLatencyUs = 20_000;   // latencyUs only applies to DeviceType = LocalMemory

        internal static IDevice CreateTestDevice(TestDeviceType testDeviceType, string filename, int latencyUs = DefaultLocalMemoryDeviceLatencyUs, bool deleteOnClose = false, bool omitSegmentIdFromFilename = false)
        {
            IDevice device = null;
            bool preallocateFile = false;
            long capacity = Devices.CAPACITY_UNSPECIFIED;
            bool recoverDevice = false;

            switch (testDeviceType)
            {
                case TestDeviceType.LSD when !OperatingSystem.IsWindows():
                    Assert.Ignore($"Skipping {nameof(TestDeviceType.LSD)} on non-Windows platforms");
                    break;
                case TestDeviceType.LSD when OperatingSystem.IsWindows():
                    bool useIoCompletionPort = false;
                    bool disableFileBuffering = true;
                    device = new LocalStorageDevice(filename, preallocateFile, deleteOnClose, disableFileBuffering, capacity, recoverDevice, useIoCompletionPort);
                    break;
                case TestDeviceType.EmulatedAzure:
                    IgnoreIfNotRunningAzureTests();
                    device = new AzureStorageDevice(AzureEmulatedStorageString, AzureTestContainer, AzureTestDirectory, Path.GetFileName(filename), deleteOnClose: deleteOnClose, logger: TestLoggerFactory.CreateLogger("asd"));
                    break;
                case TestDeviceType.MLSD:
                    device = new ManagedLocalStorageDevice(filename, preallocateFile, deleteOnClose, true, capacity, recoverDevice);
                    break;
                // Emulated higher latency storage device - takes a disk latency arg (latencyUs) and emulates an IDevice using main memory, serving data at specified latency
                case TestDeviceType.LocalMemory:
                    device = new LocalMemoryDevice(capacity: 1L << 28, segmentSize: 1L << 25, parallelism: 2, sectorSize: 512, latencyUs: latencyUs);  // 64 MB (1L << 26) is enough for our test cases
                    break;
            }

            if (omitSegmentIdFromFilename)
                device.Initialize(segmentSize: -1L, omitSegmentIdFromFilename: omitSegmentIdFromFilename);
            return device;
        }

        private static string ConvertedClassName(bool forAzure = false)
        {
            // Make this all under one root folder named {prefix}, which is the base namespace name. All UT namespaces using this must start with this prefix.
            const string prefix = "Tsavorite.test";
            const string prefix2 = "NUnit.Framework.Internal.TestExecutionContext";

            if (TestContext.CurrentContext.Test.ClassName.StartsWith($"{prefix}."))
            {
                var suffix = TestContext.CurrentContext.Test.ClassName.Substring(prefix.Length + 1);
                return forAzure ? suffix : $"{prefix}/{suffix}";
            }
            else if (TestContext.CurrentContext.Test.ClassName.StartsWith($"{prefix2}+"))
            {
                var suffix = TestContext.CurrentContext.Test.ClassName.Substring(prefix2.Length + 1);
                return forAzure ? suffix : $"{prefix2}/{suffix}";
            }
            else
            {
                Assert.Fail($"Expected {prefix} prefix was not found");
                return "";
            }
        }

        // Tsavorite paths are too long; as a workaround (possibly temporary) remove the class name (many long test method names repeat much of the class name).
        //internal static string MethodTestDir => Path.Combine(TestContext.CurrentContext.TestDirectory, $"{ConvertedClassName()}_{TestContext.CurrentContext.Test.MethodName}");
        internal static string MethodTestDir => EnsureExtendedLengthPathIfNeeded(Path.Combine(TestContext.CurrentContext.TestDirectory, $"Tsavorite.test/{TestContext.CurrentContext.Test.MethodName}"));

        /// <summary>
        /// On Windows, rewrites <paramref name="path"/> as a Win32 extended-length path (prefixed with
        /// <c>\\?\</c>, or <c>\\?\UNC\</c> for a network share) when its fully-qualified length is close
        /// enough to the 260-char <see cref="Native32.WIN32_MAX_PATH"/> limit that the files tests create
        /// beneath it could exceed it. Extended-length paths are exempt from that limit and are honored by
        /// the device layer (which passes them straight to CreateFileW) as well as the BCL file APIs.
        /// </summary>
        /// <remarks>
        /// Only a path that actually needs rewriting is canonicalized: when it is close enough to the limit,
        /// it is fully qualified via <see cref="Path.GetFullPath(string)"/> so that relative segments and
        /// forward slashes are normalized to backslashes (as required by extended-length paths, which Windows
        /// does not normalize) before the <c>\\?\</c> prefix is applied. The input is returned unchanged — and
        /// is therefore not canonicalized — on non-Windows platforms, when it is already extended-length, or
        /// when it is short enough that no child path can overflow; this keeps the common short-path case
        /// (normal checkouts and CI) on ordinary paths.
        /// </remarks>
        internal static string EnsureExtendedLengthPathIfNeeded(string path)
        {
            if (string.IsNullOrEmpty(path) || !OperatingSystem.IsWindows() || Native32.IsExtendedLengthPath(path))
                return path;

            var fullPath = Path.GetFullPath(path);

            // The device layer rejects non-extended paths longer than WIN32_MAX_PATH - 11 (the 11 reserves
            // room for a ".<segmentId>" suffix). Tests create files well below this directory; the deepest
            // are checkpoint files such as "\<iter>\checkpoints_<slot>\cpr-checkpoints\<guid>\snapshot.obj.dat"
            // (~92 chars), which with that 11-char reserve needs 103. Once this directory's fully-qualified
            // length is within the reserve below of MAX_PATH, switch to an extended-length path so those
            // children stay valid.
            const int reservedForChildPaths = 128;
            if (fullPath.Length <= Native32.WIN32_MAX_PATH - reservedForChildPaths)
                return path;

            // UNC paths (\\server\share\...) use the \\?\UNC\server\share\... form.
            if (fullPath.StartsWith(@"\\", StringComparison.Ordinal))
                return Native32.ExtendedLengthPathPrefix + "UNC" + fullPath[1..];

            return Native32.ExtendedLengthPathPrefix + fullPath;
        }

        internal static string AzureTestContainer
        {
            get
            {
                var container = ConvertedClassName(forAzure: true).Replace('.', '-').ToLower();
                NameValidator.ValidateContainerName(container);
                return container;
            }
        }

        internal static string AzureTestDirectory => TestContext.CurrentContext.Test.MethodName;

        internal const string AzureEmulatedStorageString = "UseDevelopmentStorage=true;";
        internal static AzureStorageNamedDeviceFactoryCreator AzureStorageNamedDeviceFactoryCreator = IsRunningAzureTests ? new(AzureEmulatedStorageString) : null;

        public enum AllocatorType
        {
            SpanByte,
            Object
        }

        public enum ReadCopyDestination { Tail, ReadCache }

        public enum FlushMode { NoFlush, ReadOnly, OnDisk }

        public enum KeyEquality { Equal, NotEqual }

        public enum ReadCacheMode { UseRC, NoRC }

        public enum KeyContentionMode { Cont, NoCont }

        public enum BatchMode { Batch, NoBatch }

        public enum UpdateOp { Upsert, RMW, Delete }

        public enum HashModulo { NoMod = 0, Hundred = 100, Thousand = 1000 }

        public enum ScanIteratorType { Pull, Push }

        public enum ScanMode { Scan, Iterate }

        public enum WaitMode { Wait, NoWait }

        public enum RandomMode { Rng, NoRng }

        /// <summary>
        /// Extract the status and output from the completed results, and Dispose() the completed results.
        /// </summary>
        internal static (Status status, TOutput output) GetSinglePendingResult<TInput, TOutput, TContext>(CompletedOutputIterator<TInput, TOutput, TContext> completedOutputs)
            => GetSinglePendingResult(completedOutputs, out _);

        /// <summary>
        /// Extract the status and output from the completed results, and Dispose() the completed results.
        /// </summary>
        internal static (Status status, TOutput output) GetSinglePendingResult<TInput, TOutput, TContext>(CompletedOutputIterator<TInput, TOutput, TContext> completedOutputs, out RecordMetadata recordMetadata)
        {
            ClassicAssert.IsTrue(completedOutputs.Next());
            var result = (completedOutputs.Current.Status, completedOutputs.Current.Output);
            recordMetadata = completedOutputs.Current.RecordMetadata;
            ClassicAssert.IsFalse(completedOutputs.Next());
            completedOutputs.Dispose();
            return result;
        }

        internal static async ValueTask DoTwoThreadRandomKeyTest(int count, bool doRandom, Action<int> first, Action<int> second, Action<int> verification)
        {
            Task[] tasks = new Task[2];

            var rng = new Random(101);
            for (var iter = 0; iter < count; ++iter)
            {
                var arg = doRandom ? rng.Next(count) : iter;
                tasks[0] = Task.Factory.StartNew(() => first(arg));
                tasks[1] = Task.Factory.StartNew(() => second(arg));

                await Task.WhenAll(tasks).ConfigureAwait(false);

                verification(arg);
            }
        }

        internal static unsafe bool FindHashBucketEntryForKey<TKey, TStoreFunctions, TAllocator>(this TsavoriteKV<TStoreFunctions, TAllocator> store, TKey key, out HashBucketEntry entry)
            where TKey : IKey, allows ref struct
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            HashEntryInfo hei = new(store.storeFunctions.GetKeyHashCode64(key));
            var success = store.FindTag(ref hei);
            entry = hei.entry;
            return success;
        }

        internal static void OnTearDown(bool waitForDelete = false, ILogger logger = null)
        {
            DeleteDirectory(MethodTestDir, wait: waitForDelete);
            var failure = "";
            var count = LightEpoch.ActiveInstanceCount();
            if (count != 0)
            {
                // Reset all instances to avoid impacting other tests
                LightEpoch.ResetAllInstances();
                logger?.LogError("LightEpoch instances still active: {count}", count);
                failure = $"LightEpoch instances still active: {count}";
            }

            // Debug builds count violations of the flush-completion contract, because a completion path may catch the assertion. Taking them
            // clears them, so they do not fail a later test.
            var violations = FlushCompletionScope.TakeViolations(out var firstViolation);
            if (violations != 0)
            {
                logger?.LogError("Flush completion contract violations: {violations}; the first: {firstViolation}", violations, firstViolation);
                failure += (failure.Length > 0 ? "; " : "") + $"Flush completion contract violations: {violations}; the first: {firstViolation}";
            }

            if (failure.Length > 0)
                Assert.Fail(failure);
        }
    }

    /// <summary>Deterministic equality comparer for ints</summary>
    public sealed class IntKeyComparer : IKeyComparer
    {
        /// <summary>
        /// The default instance.
        /// </summary>
        /// <remarks>Used to avoid allocating new comparers.</remarks>
        public static readonly IntKeyComparer Instance = new();

        /// <inheritdoc />
        public bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            => k1.KeyBytes.AsRef<int>() == k2.KeyBytes.AsRef<int>();

        /// <inheritdoc />
        public long GetHashCode64<TKey>(TKey k)
            where TKey : IKey, allows ref struct
            => Utility.GetHashCode(k.KeyBytes.AsRef<int>());
    }

    /// <summary>Deterministic equality comparer for longs</summary>
    public sealed class LongKeyComparer : IKeyComparer
    {
        /// <summary>
        /// The default instance.
        /// </summary>
        /// <remarks>Used to avoid allocating new comparers.</remarks>
        public static readonly LongKeyComparer Instance = new();

        /// <inheritdoc />
        public bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            => k1.KeyBytes.AsRef<long>() == k2.KeyBytes.AsRef<long>();

        /// <inheritdoc />
        public long GetHashCode64<TKey>(TKey k)
            where TKey : IKey, allows ref struct
            => Utility.GetHashCode(k.KeyBytes.AsRef<long>());
    }

    /// <summary>Deterministic equality comparer for longs with hash modulo</summary>
    internal class LongKeyComparerModulo : IKeyComparer
    {
        internal long mod;

        internal LongKeyComparerModulo(long mod) => this.mod = mod;

        public bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            => k1.KeyBytes.AsSliceRef<long>() == k2.KeyBytes.AsSliceRef<long>();

        public long GetHashCode64<TKey>(TKey k)
            where TKey : IKey, allows ref struct
            => mod == 0 ? k.KeyBytes.AsSliceRef<long>() : k.KeyBytes.AsSliceRef<long>() % mod;
    }

    /// <summary>Deterministic equality comparer for SpanBytes with hash modulo</summary>
    internal struct SpanByteKeyComparerModulo : IKeyComparer
    {
        readonly HashModulo modRange;

        internal SpanByteKeyComparerModulo(HashModulo mod) => modRange = mod;

        public readonly bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            => SpanByteComparer.StaticEquals(k1.KeyBytes, k2.KeyBytes);

        // Force collisions to create a chain
        public readonly long GetHashCode64<TKey>(TKey k)
            where TKey : IKey, allows ref struct
        {
            var value = SpanByteComparer.StaticGetHashCode64(k.KeyBytes);
            return modRange != HashModulo.NoMod ? value % (long)modRange : value;
        }
    }

    static class StaticTestUtils
    {
        internal static (Status status, TOutput output) GetSinglePendingResult<TKey, TInput, TOutput, TContext, Functions, TStoreFunctions, TAllocator>(
                this ITsavoriteContext<TKey, TInput, TOutput, TContext, Functions, TStoreFunctions, TAllocator> sessionContext)
            where TKey : IKey, allows ref struct
            where Functions : ISessionFunctions<TInput, TOutput, TContext>
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
            => sessionContext.GetSinglePendingResult(out _);

        internal static (Status status, TOutput output) GetSinglePendingResult<TKey, TInput, TOutput, TContext, Functions, TStoreFunctions, TAllocator>(
                this ITsavoriteContext<TKey, TInput, TOutput, TContext, Functions, TStoreFunctions, TAllocator> sessionContext, out RecordMetadata recordMetadata)
            where TKey : IKey, allows ref struct
            where Functions : ISessionFunctions<TInput, TOutput, TContext>
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            _ = sessionContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
            return TestUtils.GetSinglePendingResult(completedOutputs, out recordMetadata);
        }

        /// <summary>For use with stack-based single T variable.</summary>
        public static ref T AsRef<T>(this Span<byte> spanByte) where T : unmanaged
        {
            Debug.Assert(spanByte.Length >= Unsafe.SizeOf<T>(), $"Span<byte> length expected to be >= {Unsafe.SizeOf<T>()} but was {spanByte.Length}");
            return ref Unsafe.As<byte, T>(ref spanByte[0]);
        }

        /// <summary>For use with stack-based byte vector indexed as a vector of T; usually just the 0th item</summary>
        public static ref readonly T AsRef<T>(this ReadOnlySpan<byte> spanByte) where T : unmanaged
        {
            Debug.Assert(spanByte.Length >= Unsafe.SizeOf<T>(), $"ReadOnlySpan<byte> length expected to be >= {Unsafe.SizeOf<T>()} but was {spanByte.Length}");
            return ref MemoryMarshal.Cast<byte, T>(spanByte)[0];
        }

        /// <summary>For use with stack-based byte vector indexed as a vector of T; usually just the 0th item</summary>
        public static ref readonly T AsRef<T>(this TestSpanByteKey spanByte) where T : unmanaged
        {
            Debug.Assert(spanByte.KeyBytes.Length >= Unsafe.SizeOf<T>(), $"ReadOnlySpan<byte> length expected to be >= {Unsafe.SizeOf<T>()} but was {spanByte.KeyBytes.Length}");
            return ref MemoryMarshal.Cast<byte, T>(spanByte.KeyBytes)[0];
        }

        /// <summary>For use with stack-based single T variable.</summary>
        public static ref T AsSliceRef<T>(this Span<byte> spanByte, int sliceIndex = 0) where T : unmanaged
            => ref Unsafe.As<byte, T>(ref spanByte[sliceIndex]);

        /// <summary>For use with stack-based byte vector indexed as a vector of T; usually just the 0th item</summary>
        public static ref readonly T AsSliceRef<T>(this ReadOnlySpan<byte> spanByte, int sliceIndex = 0) where T : unmanaged
            => ref MemoryMarshal.Cast<byte, T>(spanByte)[sliceIndex];

        /// <summary>For use with stack-based single T variable.</summary>
        internal static Span<byte> Set<T>(this Span<byte> spanByte, T value) where T : unmanaged
        {
            spanByte.AsRef<T>() = value;
            return spanByte;
        }


        /// <summary>For use with stack-based single T variable.</summary>
        internal static TestSpanByteKey Set<T>(this TestSpanByteKey spanByte, T value) where T : unmanaged
        {
            MemoryMarshal.CreateSpan(ref MemoryMarshal.GetReference(spanByte.KeyBytes), spanByte.KeyBytes.Length).AsRef<T>() = value;
            return spanByte;
        }

        /// <summary>For use with stack-based byte vector indexed as a vector of T; usually just the 0th item</summary>
        internal static Span<byte> SetSlice<T>(this Span<byte> spanByte, T value, int sliceIndex = 0) where T : unmanaged
        {
            spanByte.AsSliceRef<T>(sliceIndex) = value;
            return spanByte;
        }
    }
}