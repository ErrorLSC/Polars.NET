# Agent Rules

## 1. We write a modern .NET project: no legacy idioms, ever

This is the project's highest rule. It applies to new code, to code you touch, and to code samples in the docs.

### Basic syntax

- Use collection expressions `[...]` and the spread operator `[..a, ..b]`. Never write `new List<T>()`, `new[] { ... }`, `new T[] { ... }`, `Array.Empty<T>()` or `Concat(...).ToArray()`.
- Prefer primary constructors for classes, including those that take injected dependencies.
- Write multi-line text, JSON and SQL as raw string literals (`"""`).
- Write constant UTF-8 bytes as `"text"u8`; never `Encoding.UTF8.GetBytes(...)` for a constant.
- Use local functions for helpers that serve one method, instead of lambdas stored in `Func<>` / `Action<>` variables or one-caller private methods; mark them `static` when they capture nothing.
- Map values with switch expressions (`x switch { ... }`, with patterns), not `switch` statements or `if` / `else if` chains that only pick a value.
- Keep lambdas minimal: a method group instead of a lambda that only forwards (`Select(Parse)`, not `Select(x => Parse(x))`), expression bodies instead of `{ return ...; }`, and no explicit parameter types the compiler infers.
- F# outside tests never uses the `sprintf` family (`sprintf`, `failwithf`, `printf`, …): under Native AOT it fails on
  values (`%d`, `%b`) and on many arguments. Write `$"{x}"` or concatenation. Never turn a union into text (`%A`,
  `ToString`, `$"{union}"`): under Native AOT it fails or loses its fields, and `%A` cuts long lists short everywhere.
  Name the cases with a `match`, and compare expressions with `=`, never by their text.

### Memory and performance

- Stay off the managed heap wherever you can. Data buffers (Arrow columns, pages, upload parts, scratch) live in native memory from `Sazanami/Buffers/NativeMemoryPool` (`NativeByteBuffer`, `NativeBufferWriter`, `NativeArray<T>`, `PointerMemory`; Arrow columns through the native column builders in `Sazanami/Arrow/Builders`, `NativeColumnBuilder` and its subclasses), not in `byte[]` or `ArrayPool`. Whenever you see a `byte[]`, ask whether it can be a `Span<byte>` / `ReadOnlySpan<byte>` (or `Memory<byte>` over native memory) instead.
- Tests keep to this too: data stays off the managed heap in them, and what does get there is little and short-lived.
  Many tests run at once in one process, so what one allocates stops all of them (the tests of Inazuma allocated 44 GB
  in 50 tests, and stood still for the collector half of the time: a test of 3.5 seconds took 36).
  - Compare a result as it is read, batch by batch, against the Arrow columns or one expected copy; never keep two
    whole results as `object?[]` rows to compare them at the end.
  - A helper called per value allocates nothing: no lambda in it that captures a parameter (its closure is made on every
    call, whichever branch is taken: give that branch a method of its own), no message built before the check fails
    (`if (!ok) Assert.Fail($"..")`, not `Assert.True(ok, $"..")`), no box or string made again for a value that comes often.
  - An oracle does its work once: values computed per row are kept for the rows after it, not computed again for each.
  - The smallest data that reaches the path; tests that are long go into classes of their own (a class runs one test after another).
- Avoid needless managed allocations: take parameters, slices and read-only views as `ReadOnlySpan<T>`; `stackalloc` is fine for small buffers.
- Zeroing is work: decide it for every buffer you take. `stackalloc` is zeroed on every call unless the method (or its
  type) has `[SkipLocalsInit]`; `NativeBatchExport.Allocate`, `NativeMemory.AllocZeroed` and `.Clear()` zero what they
  hand out. When every byte is written before it is read, take it unzeroed (`[SkipLocalsInit]` on the method,
  `AllocateUninitialized`); zero only where zero is the value (offsets and indices of nulls, an all-null validity, a
  bitmap built by OR), and clear yourself the bits past the last row of a bitmap you write. A `stackalloc` of 1 KB or
  more in a method called per row, value or small block says in a comment which it is. Tests run with the pool
  poisoned (`Poisoned`, 0xCC): a byte left unwritten shows.
- Static lookup dictionaries and sets queried often must be `System.Collections.Frozen` (`FrozenDictionary`, `FrozenSet`).
- Search for characters or patterns with `SearchValues<T>` (SIMD-accelerated).
- Never let Apache.Arrow report native memory to the GC as memory pressure: with our small managed heap it forces a full (gen2) collection per batch. Arrow arrays cross the C data interface through `Sazanami/Arrow/Interop/ArrowCImport` and `ArrowCExport` (Apache.Arrow's `CArrowArrayImporter`/`Exporter` and their stream versions are banned in `BannedSymbols.txt`), and every Apache.Arrow builder is built with `Build(PooledArrowAllocator.Instance)` (also `ArrowBuffer.Builder<T>`), never the default allocator: the analyzer cannot catch that one.
- P/Invoke always uses `[LibraryImport]` on a `partial` method; never `[DllImport]`.
- Regular expressions always use the `[GeneratedRegex]` source generator; never `new Regex(...)` at run time. One exception:
  the patterns of queries, which no generator knows, are compiled by `Sazanami/Text/TextPattern` and nowhere else.
  `RegexOptions.NonBacktracking` is for whether there is a match alone: where the matches are it gets wrong (.NET 8 to 11).
- Hand-written SIMD uses .NET's portable, cross-platform vector APIs (`Vector128<T>`, `Vector256<T>`, `Vector<T>`, `Vector128.Shuffle`, `ExtractMostSignificantBits`, span helpers such as `IndexOfAnyInRange`), never platform-specific intrinsics (`Avx2`, `Bmi2`, `AdvSimd`, …): one code path for x64 and arm64, with a scalar fallback where no portable operation exists.
- Work on the thread pool is help, never a dependency: a blocking wait only ever waits for work a running thread is
  doing. Work a blocking caller may wait for goes through `Sazanami/Concurrency/WorkGroup` (`Fork` / `Join`): a
  helper of the pool runs it when one is free, else the thread that joins it runs it itself. An item's body is
  synchronous and runs to its end where it started (an await inside would need a pool worker again); a budget slot is
  taken when a helper starts, never while it is queued. Never block on `Task.Run`/`StartNew` work, an async
  continuation or a raw wait handle the pool must set. `Polars.Config.Tests/StarvedPoolTests` checks blocking entry
  points on a pool with no worker to spare; a new one gets a case there.
- Lock with `System.Threading.Lock` (.NET 9+); never `lock (new object())`-style lock objects. Exception: the libraries target net8.0, where `Lock` does not exist, so they lock on a `private readonly object _lock = new();` field; projects targeting .NET 9+ (tests, benchmarks) use `Lock`.

### Arrow types

- Every Arrow decimal type (`Decimal32Type` to `Decimal256Type`) derives from `FixedSizeBinaryType`, and its array from
  `FixedSizeBinaryArray`. Never ask `is FixedSizeBinaryType` to mean a binary: use `ArrowTypes.IsFixedBinary(type)`, or
  handle all four decimals in an earlier branch. Where the width alone matters (copying, slicing), matching the class is
  right; say so in a comment. A branch for decimals names all four widths, or refuses the others by name.

### Where code lives

- Reusable infrastructure (buffers, builders, codecs, encodings, kernels that more than one module can use) goes in Sazanami, not in the module that first needs it.
- Before writing any small utility (formatting or parsing a value as text, an encoding, a hash, a checksum, a bit
  trick), search Sazanami for one that exists (`rg` over `kernel/Sazanami` by what it does, not only by the name you
  would give it) and use it. If the one you find lives in a module rather than in Sazanami, move it there and point its
  callers at it instead of writing another copy.

### Code samples in the docs

- Build schemas and frames from records: `PolarsSchema.From<Row>()`, `DataFrame.From<Row>([new(...), new(...)])`, never chains of `.Add(...)`. Declare the records at the end of the sample, after the top-level statements, so it compiles as a `Program.cs`.
- Anonymous types (`DataFrame.FromColumns(new { ... })`) cannot take collection expressions in their members; they may stay where they already are, but new samples use records.

## 2. Running tests: limit time, memory and CPU

A runaway run (a hang, a mutation that loops forever, a diff that eats all memory) must never take the machine or the session down.

- Every test run gets all three limits: time, memory and CPU.
- Performance runs (benchmarks, timing harnesses, big-corpus diffs) get at least time and memory; a CPU limit would distort the numbers, so leave it off when the measurement needs the whole machine and say so.
- Mutation checks always get all three, per mutation: a mutant that hangs is reported as killed, not waited for.

How (Linux, user systemd; the `cpu` and `memory` controllers are delegated to user scopes):

```bash
# time: `timeout` on the whole command, plus xunit's hang timeout so a stuck test host is killed and reported
# memory: MemoryMax; CPU: CPUQuota in percent of one core (800% = 8 threads), about half the machine's threads
systemd-run --user --scope -q -p MemoryMax=8G -p CPUQuota=800% \
  timeout 30m dotnet test <project> -c Release --filter <filter> --blame-hang-timeout 5m

# performance run: time and memory, the whole CPU
systemd-run --user --scope -q -p MemoryMax=8G timeout 30m dotnet <tool.dll> <args>
```

`scripts/limited.sh [-m <memory>] [-c <quota>|none] <time> <command>...` is the same with a temporary directory of its own,
removed when the command ends: every `dotnet` invocation leaves a directory in the temporary directory, and its build
nodes sockets and pipes. Prefer it for one-off builds and test runs. The tests keep to a directory of their own there too
(`Polars.TestSupport/TempRoot`), and a run fails when a test leaves a file in it: a test that makes a temporary file or
directory deletes it, also when it fails (`using` a holder, or try / finally).

Local Release builds link the native library with thin LTO (Cargo profile `release-local`, a few minutes); released
binaries are fat-LTO builds from CI. A performance measurement builds with `-p:RustProfile=release` (fat LTO, as
shipped) and checks the library it loads (`md5sum bin/Release/*/libnative_shim.so native_shim/target/release/libnative_shim.so`):
the copy in `bin` is only replaced when the source is newer, so after switching profiles it may still be the other one.

**Time the managed engine on Native AOT, not on the JIT.** The JIT's tiers make the first case of a run look several times
slower than it is, and no number of repetitions tells you when that is over; an AOT build runs the same machine code from
the first call on.

- `ISA=x86-64-v3 scripts/measure/run.sh aot` builds it, `AOT=1 ISA=x86-64-v3 scripts/measure/run.sh time ...` times it (v3:
  the default instruction set of AOT lacks AVX2, which the JIT uses). SQL of your own over Parquet files of your own:
  `QUERIES=<file, a query a line> TABLES=<folder> ... run.sh time sql`. Never a timing loop in a test project.
- Before and after a change: both as AOT builds (a `git worktree` of the old commit, with an `INAZUMA_BENCH` of its own),
  run in turn, twice.
- The JIT is checked once, at the end, before a decision to keep or drop a change: it has dynamic PGO and AOT has not, so
  a gain may be of one of them alone. A number from the JIT is reported as one.

Pick the limits for the job (a big diff may need more memory, a full suite more time), but never run without them.

Timing harnesses that run Polars (native) and managed code in one process: Polars' rayon workers keep spinning for a
while after a native op finishes and slow the managed op that runs right after it. Pause between a native op and the
next managed one (200–300 ms), and compare managed against managed (A/B, filtered vs unfiltered) in processes without
native ops. Compared runs must do the same work: same data, same query or predicate, same settings.

### Editing and building from a shell

- A command that edits code (sed, a script, a heredoc) never also builds or tests: edit in one command, build in the
  next. A build that hangs must not take an edit down with it, nor hide whether the edit happened.
- Every command that edits code runs under a 15-second kill: `timeout -s KILL 15 <command>`.
- Give `rg` (and `grep -r`) an explicit path: without one, `rg` reads standard input when it is not a terminal, and
  waits on it forever.

### Durations are results

How long a test takes is part of what it tests: a test that took 1 second and now takes 10 is a regression to look
into, and one that got 10 times faster may have stopped doing its work. Either way it is a finding, not noise.

- Know how long a run should take before starting it: from the last run's recorded durations, not a guess.
- Set its time limit from that duration: at most 30% above the expected time (a run of 17 minutes gets 22 at most),
  with a floor of 2 minutes (3 with containers to start), never a blanket `60m` or `150m`, and never an outer
  `timeout` around a script that sets its own limits. A limit far above the expected time hides a slowdown or a
  hang; a run that hits a limit set this way is itself the finding.
- After a run, compare its durations (the whole run and the slowest tests) with the last ones and report what moved
  beyond normal variation, with the numbers; then record the new durations.
- `scripts/regress.sh` does this: it records every passed test's duration and every group's (in
  `~/.cache/polars-regress`, per configuration, by group, CPU cap and the other groups of the same run: durations are
  compared only under the same condition, and a group's first run beside other groups is recorded, not compared),
  lists the tests 3 times slower or faster and the groups that moved, and sets each group's limit to 1.3 times its
  longest recorded duration under its condition (beside any groups until it has one). Report what it lists; do not
  wave it off as load.

### Choosing what to run

- Use `scripts/regress.sh` with the groups the change touches (`--dry-run` shows what a group or preset runs). Pick
  the set once, before running, and run it once. A change of the query compiler (Samidare, the LINQ front end) runs
  `linq fsharp tpc` at least: `tpc` is TPC-H, TPC-DS and the conformance tests. A full run (`full`) only when asked or before a release-sized merge.
  Which groups run beside each other is the script's to know (its table `B`): name them all in one call, in any order,
  and it runs apart what gets in each other's way. Two groups found to do so are moved to batches of their own there, not
  written down in a note; a new group needs its batch, or the script refuses to start. So does a second run beside the first.
- **Tests that start Spark are off by default** (`[SparkFact]`, `[SparkTheory]`, `[IcebergSparkFact]`,
  `[IcebergSparkTheory]`, `[PlanningSparkFact]`, `[PlanningTheory]`: skipped unless `SESERAGI_RUN_SPARK=1`; `regress.sh spark` turns them on).
  They take half an hour. Start them only with clear evidence that the change needs them: it changes what Spark reads
  or writes in a table (a Delta or Iceberg data file, log, manifest or metadata layout, a protocol feature), or it
  changes the Spark comparison itself. Say what that evidence is before starting them; "to be safe" is not evidence.
  A new test that starts Spark gets one of those attributes.
