using System.Diagnostics;
using System.Reflection;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Xunit;
using Xunit.Abstractions;
using Xunit.Sdk;

namespace Polars.TestSupport;

/// <summary>
/// The xunit framework of the test projects (<c>[assembly: TestFramework("Polars.TestSupport.LeakCheckFramework",
/// "Polars.TestSupport")]</c>): records every native buffer (NativeByteBuffer, NativeArray) made while the tests run, with
/// the test that made it (and where, with <see cref="StacksVariable"/> set), and once they all ran fails the run (an
/// assembly cleanup failure) when one was never released. Nothing frees a buffer that is not released, but one a frame owns
/// (a scan of data in memory) is released with the frame, by its finalizer when a test does not dispose it. No collection
/// is forced here, on purpose: it would hide what the library itself forgets to dispose. So a buffer reported is a leak, or
/// a frame the test should dispose. The run also has a temporary directory of its own, and fails when a test leaves
/// something in it (<see cref="TempRoot"/>).
/// </summary>
public sealed class LeakCheckFramework : XunitTestFramework
{
    /// <summary>The environment variable that has the check record where each buffer was allocated (<c>1</c>).</summary>
    public const string StacksVariable = "POLARS_NET_LEAK_STACKS";

    // The test running on this flow of execution (it follows awaits, Task.Run and the thread pool).
    private static readonly AsyncLocal<string?> _test = new();

    public LeakCheckFramework(IMessageSink messageSink) : base(messageSink)
    {
        NativeLeakTracking.Context = static () => _test.Value;
        // Each allocation's stack only when asked (it costs a stack walk per allocation): the test is named regardless.
        NativeLeakTracking.Stacks = Environment.GetEnvironmentVariable(StacksVariable) is "1" or "true";
        NativeLeakTracking.Enabled = true;
        TempRoot.Begin();
    }

    protected override ITestFrameworkExecutor CreateExecutor(AssemblyName assemblyName)
    {
        OrderCounts.StartIfAsked(assemblyName.Name ?? "tests");
        return new Executor(assemblyName, SourceInformationProvider, DiagnosticMessageSink);
    }

    private sealed class Executor(AssemblyName assemblyName, ISourceInformationProvider sourceInformationProvider, IMessageSink diagnosticMessageSink)
        : XunitTestFrameworkExecutor(assemblyName, sourceInformationProvider, diagnosticMessageSink)
    {
        protected override async void RunTestCases(IEnumerable<IXunitTestCase> testCases, IMessageSink executionMessageSink, ITestFrameworkExecutionOptions executionOptions)
        {
            using var runner = new AssemblyRunner(TestAssembly, testCases, DiagnosticMessageSink, executionMessageSink, executionOptions);
            await runner.RunAsync();
        }
    }

    private sealed class AssemblyRunner(ITestAssembly testAssembly, IEnumerable<IXunitTestCase> testCases, IMessageSink diagnosticMessageSink,
        IMessageSink executionMessageSink, ITestFrameworkExecutionOptions executionOptions)
        : XunitTestAssemblyRunner(testAssembly, testCases, diagnosticMessageSink, executionMessageSink, executionOptions)
    {
        // The collections that may run at once. xunit bounds them either with its MaxConcurrencySyncContext (xunit 2.5, as
        // the F# tests use, and the aggressive algorithm of 2.9), under which RunTestCollectionAsync runs, or (2.9's
        // conservative algorithm, its default) with a semaphore taken inside the xunit RunTestCollectionAsync that this
        // runner replaces.
        // Without that context this runner takes the same bound itself: without it every collection ran at once (30 tests
        // and more on 4 CPUs), and the CPU-bound ones held the pool's workers until the pool stopped dispatching for
        // seconds.
        private SemaphoreSlim? _collections;

        protected override async Task<RunSummary> RunTestCollectionsAsync(IMessageBus messageBus, CancellationTokenSource cancellationTokenSource)
        {
            // As xunit reads it: the assembly's CollectionBehavior, overridden by the run's options; 0 is a thread per CPU,
            // below 0 no bound.
            var behavior = TestAssembly.Assembly.GetCustomAttributes(typeof(CollectionBehaviorAttribute)).SingleOrDefault();
            int threads = ExecutionOptions.MaxParallelThreads()
                ?? behavior?.GetNamedArgument<int>(nameof(CollectionBehaviorAttribute.MaxParallelThreads)) ?? 0;
            if (threads == 0) threads = Environment.ProcessorCount;
            using var collections = threads > 0 ? new SemaphoreSlim(threads) : null;
            _collections = collections;
            bool serial = ExecutionOptions.DisableParallelization()
                ?? behavior?.GetNamedArgument<bool>(nameof(CollectionBehaviorAttribute.DisableTestParallelization)) ?? false;
            if (!serial) EnoughWorkers(threads > 0 ? threads : Environment.ProcessorCount);
            // The collections of classes marked [RunsLong] first, then the others, each in xunit's order: they wait for
            // a place in that order (SemaphoreSlim and xunit's own bound let waiters in first come, first served).
            HashSet<Guid> marked = [.. TestCases
                .Where(t => t.TestMethod.TestClass.Class.GetCustomAttributes(typeof(RunsLongAttribute)).Any())
                .Select(t => t.TestMethod.TestClass.TestCollection.UniqueID)];
            if (marked.Count > 0) TestCollectionOrderer = new LongFirst(TestCollectionOrderer, marked);
            return await base.RunTestCollectionsAsync(messageBus, cancellationTokenSource);

            // Tests run side by side keep the pool's workers busy: the runner holds two for the whole run (vstest's
            // message loop, xunit's run of the assembly), and CPU-bound test bodies fill the CPUs, at which point the pool
            // stopped adding workers for seconds (seen: 7 workers, 53,000 items queued, 1-6 done a second, CPU 89 % of
            // a 4-CPU quota); a test waiting for one (an async continuation, a work group's helper) waited for its
            // neighbours to end, 2 to 5 s and more. So the pool keeps workers for the runner's two, one for each
            // collection at once and one more for each (its continuations, its work groups' helpers), made at once when
            // work is queued. Not more: four for each kept as many busy in the Files tests, whose pool grows past them
            // anyway, and made them 10 % slower. Serial projects keep the pool as it is (their tests limit it themselves).
            static void EnoughWorkers(int collections)
            {
                ThreadPool.GetMinThreads(out int workers, out int ports);
                if (workers < 2 * collections + 2) ThreadPool.SetMinThreads(2 * collections + 2, ports);
            }
        }

        protected override async Task<RunSummary> RunTestCollectionAsync(IMessageBus messageBus, ITestCollection testCollection,
            IEnumerable<IXunitTestCase> testCases, CancellationTokenSource cancellationTokenSource)
        {
            var bound = SynchronizationContext.Current is MaxConcurrencySyncContext ? null : _collections;
            if (bound is not null) await bound.WaitAsync(cancellationTokenSource.Token);
            try
            {
                return await new CollectionRunner(testCollection, testCases, DiagnosticMessageSink, messageBus, TestCaseOrderer,
                    new ExceptionAggregator(Aggregator), cancellationTokenSource).RunAsync();
            }
            finally
            {
                bound?.Release();
            }
        }

        protected override async Task BeforeTestAssemblyFinishedAsync()
        {
            await base.BeforeTestAssemblyFinishedAsync();
            string assembly = TestAssembly.Assembly.AssemblyPath;
            if (Leaks(assembly) is { } report) Aggregator.Add(new NativeBufferLeakException(report));
            if (TempRoot.Left() is { } left) Aggregator.Add(new TemporaryFilesLeftException(left));
            // That the check ran (a framework that fails to load is replaced by xunit's own, silently: regress.sh looks for this).
            if (Environment.GetEnvironmentVariable("POLARS_NET_LEAK_CHECKED") is { Length: > 0 } checkedFile)
                File.AppendAllText(checkedFile, $"{Path.GetFileNameWithoutExtension(assembly)}\n");
        }
    }

    /// <summary>The collections in <paramref name="marked"/> first, then the others, each in <paramref name="inner"/>'s order.</summary>
    private sealed class LongFirst(ITestCollectionOrderer inner, HashSet<Guid> marked) : ITestCollectionOrderer
    {
        public IEnumerable<ITestCollection> OrderTestCollections(IEnumerable<ITestCollection> testCollections)
        {
            List<ITestCollection> ordered = [.. inner.OrderTestCollections(testCollections)];
            return [.. ordered.Where(c => marked.Contains(c.UniqueID)), .. ordered.Where(c => !marked.Contains(c.UniqueID))];
        }
    }

    private sealed class CollectionRunner(ITestCollection testCollection, IEnumerable<IXunitTestCase> testCases, IMessageSink diagnosticMessageSink,
        IMessageBus messageBus, ITestCaseOrderer testCaseOrderer, ExceptionAggregator aggregator, CancellationTokenSource cancellationTokenSource)
        : XunitTestCollectionRunner(testCollection, testCases, diagnosticMessageSink, messageBus, testCaseOrderer, aggregator, cancellationTokenSource)
    {
        protected override Task<RunSummary> RunTestClassAsync(ITestClass testClass, IReflectionTypeInfo @class, IEnumerable<IXunitTestCase> testCases) =>
            new ClassRunner(testClass, @class, testCases, DiagnosticMessageSink, MessageBus, TestCaseOrderer, new ExceptionAggregator(Aggregator),
                CancellationTokenSource, CollectionFixtureMappings).RunAsync();
    }

    private sealed class ClassRunner(ITestClass testClass, IReflectionTypeInfo @class, IEnumerable<IXunitTestCase> testCases, IMessageSink diagnosticMessageSink,
        IMessageBus messageBus, ITestCaseOrderer testCaseOrderer, ExceptionAggregator aggregator, CancellationTokenSource cancellationTokenSource,
        IDictionary<Type, object> collectionFixtureMappings)
        : XunitTestClassRunner(testClass, @class, testCases, diagnosticMessageSink, messageBus, testCaseOrderer, aggregator, cancellationTokenSource,
            collectionFixtureMappings)
    {
        protected override Task<RunSummary> RunTestMethodAsync(ITestMethod testMethod, IReflectionMethodInfo method, IEnumerable<IXunitTestCase> testCases,
            object[] constructorArguments) =>
            new MethodRunner(testMethod, Class, method, testCases, DiagnosticMessageSink, MessageBus, new ExceptionAggregator(Aggregator),
                CancellationTokenSource, constructorArguments).RunAsync();
    }

    private sealed class MethodRunner(ITestMethod testMethod, IReflectionTypeInfo @class, IReflectionMethodInfo method, IEnumerable<IXunitTestCase> testCases,
        IMessageSink diagnosticMessageSink, IMessageBus messageBus, ExceptionAggregator aggregator, CancellationTokenSource cancellationTokenSource,
        object[] constructorArguments)
        : XunitTestMethodRunner(testMethod, @class, method, testCases, diagnosticMessageSink, messageBus, aggregator, cancellationTokenSource,
            constructorArguments)
    {
        private readonly object[] _arguments = constructorArguments;
        private readonly IMessageSink _diagnostics = diagnosticMessageSink;

        protected override async Task<RunSummary> RunTestCaseAsync(IXunitTestCase testCase)
        {
            _test.Value = testCase.DisplayName;
            try
            {
                return await testCase.RunAsync(_diagnostics, MessageBus, _arguments, new ExceptionAggregator(Aggregator), CancellationTokenSource);
            }
            finally
            {
                _test.Value = null;
            }
        }
    }

    /// <summary>
    /// The leaked buffers, grouped by type and where they were allocated (stacks recorded) or by type and test (most first),
    /// with the tests that made them, also written
    /// to the file <c>POLARS_NET_LEAK_REPORT</c> names (appended) or else to <c>native-leaks.txt</c> beside the test
    /// assembly; null when there is none.
    /// </summary>
    internal static string? Leaks(string assemblyPath)
    {
        NativeLeakTracking.Allocation[] live = NativeLeakTracking.Live;
        if (live.Length == 0) return null;
        // By type and stack when stacks were recorded, else by type and test.
        var groups = live.GroupBy(static a => a.Stack is { } stack ? $"   ({Kind(a.Type)})\n{Frames(stack)}" : $"   ({Kind(a.Type)})\n   in {a.Context ?? "(no test)"}")
            .OrderByDescending(static g => g.Count()).ToList();
        var text = new StringBuilder($"{live.Length} native buffer(s) were never released ({groups.Count} group(s)):");
        if (!NativeLeakTracking.Stacks) text.Append($"\n(run again with {StacksVariable}=1 to see where each was allocated)");
        foreach (var group in groups)
        {
            string[] tests = [.. group.Select(static a => a.Context ?? "(no test: made outside one)").Distinct().Order()];
            text.Append($"\n--- {group.Count()} allocated by {tests.Length} test(s): {string.Join("; ", tests.Take(5))}{(tests.Length > 5 ? "; …" : "")}\n{group.Key}");
        }
        string report = text.ToString();
        string entry = $"=== {Path.GetFileNameWithoutExtension(assemblyPath)} {DateTime.Now:O}\n{report}\n", path;
        // One file for a whole regression run (each assembly appends), else this run's own.
        if (Environment.GetEnvironmentVariable("POLARS_NET_LEAK_REPORT") is { Length: > 0 } named) File.AppendAllText(path = named, entry);
        else File.WriteAllText(path = Path.Combine(Path.GetDirectoryName(assemblyPath)!, "native-leaks.txt"), entry);
        return $"{report}\n(report: {path})";

        // "NativeArray<Int64>", "NativeByteBuffer".
        static string Kind(Type type) => type.IsGenericType
            ? $"{type.Name[..type.Name.IndexOf('`')]}<{string.Join(", ", type.GetGenericArguments().Select(static t => t.Name))}>"
            : type.Name;

        // The frames from the code that allocated (the buffers' own frames left out) up to the test framework, without the
        // async machinery, at most 12 (deeper callers: see the tests).
        static string Frames(StackTrace trace)
        {
            List<string> frames = [];
            foreach (StackFrame frame in trace.GetFrames())
            {
                if (frame.GetMethod() is not { } method) continue;
                string type = method.DeclaringType?.FullName ?? "?";
                if (frames.Count == 0 && (method.DeclaringType == typeof(NativeLeakTracking) || method.DeclaringType == typeof(NativeByteBuffer)
                    || method.DeclaringType is { IsGenericType: true } generic && generic.GetGenericTypeDefinition() is var definition && (definition == typeof(NativeArray<>) || definition == typeof(NativeScratch<>)))) continue;
                if (type.StartsWith("Xunit.", StringComparison.Ordinal) || type.StartsWith("System.Reflection.", StringComparison.Ordinal)) break;
                if (type.StartsWith("System.Runtime.CompilerServices.", StringComparison.Ordinal) || type.StartsWith("System.Threading.", StringComparison.Ordinal)) continue;
                frames.Add($"   at {type}.{method.Name}");
                if (frames.Count == 12) break;
            }
            return string.Join('\n', frames);
        }
    }
}

/// <summary>Native buffers left unreleased when the tests ended.</summary>
public sealed class NativeBufferLeakException(string message) : Exception(message);
