# Kaminari.Sazanami.Concurrency

The threading infrastructure every reader, writer and sink in the kernel runs on: one place for "run this work side by
side, bounded, without depending on the thread pool". Look here before writing a queue, a helper loop, a semaphore or
a `Task.Run` of your own.

## The rule all of it follows

Work on the thread pool is **help, never a dependency** (`AGENTS.md`):

* A blocking caller never waits for work that only a pool worker can start. Whatever it may wait for is an item that
  it can claim and run itself when no helper has started it; it then waits only for a thread that is already running
  the item.
* An item's body is synchronous and runs to its end on the thread that started it (an `await` inside would need a pool
  worker again).
* A budget slot is taken when a helper **starts**, never while it is queued.
* Never block on `Task.Run` / `StartNew` work, an async continuation, or a raw wait handle the pool must set.

`Polars.Config.Tests/StarvedPoolTests` checks the blocking entry points on a pool with no worker to spare; a new
blocking entry point gets a case there.

## Which one to use

| You need | Use |
|---|---|
| Independent items, run by any free thread, joined by whoever needs them | `WorkGroup` (`Fork` / `Join`) |
| The same, an item per small unit (a page) without allocating | a `Work` subclass of your own: `Fork(work)`, `Reset()` |
| Every index of a range done before going on | `WorkGroup.For` / `For<TLocal>` / `ForAsync` |
| A bound on the threads busy at once, shared by several pieces of work | `WorkBudget` |
| A bound on the bytes held at once by work done ahead (pages read ahead; the batches, pairs and groups of an engine's items), shared by all who do it | `ByteBudget` |
| One small reusable unit that a helper may take once, else its owner runs it | `ClaimedWork` |
| Items run ahead of a consumer that takes the results in order | `OrderedWindow<T>` |
| Units of many groups (files of a dataset) run ahead, taken in order | `OrderedUnits<TGroup, TResult>` |
| Items run ahead of a consumer that finds them one by one (a source read as it goes) and takes the results in order | `OrderedQueue<T>` |
| Map a sequence in parallel, results in source order | `OrderedParallel.Map` / `MapAsync` |
| One implementation for the async API and the blocking API | `DualMode` (`Sync`, `Blocking` for sequences) |
| The decode threads of one read shared by all its files | `DecodeThreads` |
| A record-batch producer kept ahead on a thread of its own | `PrefetchExtensions.Prefetch` |
| Work that blocks on something other than the pool (a stream read ahead, a native writer pushed back, a call into the engine an asynchronous caller awaits), on a thread of its own | `DedicatedThreads.Run` |

## WorkGroup

`WorkGroup(WorkBudget? budget, bool ordered = false, bool units = false)` is a scoped work-stealing queue: the rayon way, limited to one
group.

* **`Fork(body)`** queues an item (`Work` / `Work<T>`) and asks the pool for a helper. Only as many helpers as the
  budget has threads are queued at once. The ones not queued are deferred: a helper that starts asks for the next while
  items are left, so a full budget never drops an item.
* **A helper** takes a slot of the budget when it starts. With none free it leaves, and the item stays queued for the
  next helper or a joiner; the group waits in the budget, and the next slot freed wakes it (asks for a helper again).
  Once it holds a slot it runs the group's items, oldest first, until the queue is empty.
* **Groups of units** (`units: true`: the work items of `OrderedWindow` and `OrderedUnits`, a read's units, each
  holding a slot while it forks its columns' decodes into another group of the budget) are woken before the other
  groups waiting for a slot, and a helper of another group makes way for one waiting between its items: it frees its
  slot for it, its own group waiting for the next. Otherwise a helper draining the decodes keeps its slot until they
  are all done, and the window's next unit starts only when the consumer reaches it.
* **`Join(work, help: true)`** / **`Wait`**:
  * runs the item on this thread when no one has started it;
  * otherwise runs the group's other queued items meanwhile, oldest first, then waits for the thread running it.

  `help: false` suits a consumer taking items in order, whose own item would otherwise wait behind later ones.
* **`Drain(work)`** runs the oldest items first, then the item itself. Where many callers wait on one group, this keeps
  the work on few things at once, their data in cache.
* **`TryRun`** runs the item here if no one has started it.
* **`WaitWithin`** runs it only on a free slot, else waits for a slot or for the helper.
* **`JoinAsync`** never blocks: it runs the item when unstarted, else awaits it (with `help: true`, after running the
  group's other queued items).
* **`joinersApart: true`** makes the budget the helpers' alone: a joiner runs items beside them, not counted.
* **`Drop`** lets an item go: one never started is skipped, one running is waited for. Drop pending items before
  freeing memory they use.
* **`For(from, to, maxDegreeOfParallelism, body)`**:
  * the calling thread takes the indices in turn while helpers, asked for one at a time, take them too;
  * after a failure no index starts, and the lowest failing index is rethrown;
  * it waits only for the indices that running helpers took.

  `For<TLocal>` gives each thread a local state. `ForAsync` is dual-mode: asynchronously it awaits up to the degree of
  bodies at once.
* **Ordered groups** (`ordered: true`) take their items by order (`Fork(body, order)`), the lowest first, those of one
  order as forked; "oldest first" above then means "lowest order first". A consumer taking units in order forks each
  unit's items by the unit's number: the unit it waits for is done first, even when later units' items were forked
  before it (their reads ended first). The queue is a `PriorityQueue` under a lock; unordered groups keep their
  lock-free queue.
* Only threads waiting in a group run its items, never another group's (those may hold the group's locks or state).
* `OnHelper` and `HasWaiting` are hints and test hooks.

### Items without allocations

Work that forks an item per small unit (a Parquet page) makes the item its own object and reuses it, so a fork
allocates nothing:

* **A `Work` subclass of the caller's** (its `Execute` the body) is forked with **`Fork(work)`**, once a run.
* **`work.Reset()`** readies a done item for another run. A reset item is *idle*: entries of earlier runs may still sit
  in the queue (a joiner that claims an item leaves its entry behind), and an idle item is never claimed through them.
  Helpers and joiners taking the oldest items claim only items that wait (forked); the item's owner may still run an
  idle item itself, without forking it (`work.RunOrWait()`, `TryRun`, `Wait`).
* Forking an item that is forked already, running or done (not reset) throws; so does resetting one that is not done.
* **The completion signal is made only when a thread must wait** for another one running the item (a
  `TaskCompletionSource`, for blocking waits and `JoinAsync` alike); an item claimed and run by the thread that needs it
  never makes one.
* The group and a `For` loop are the thread pool's work items themselves: asking for a helper allocates nothing.

## WorkBudget

`WorkBudget(int max)` is the number of threads a piece of work may keep busy. Pass one budget to every group and loop
that belongs to the same piece of work (a file, a read, a sink), or let callers share one
(`ParquetWriteOptions.SharedBudget`).

* **`Hold()` / `TryHold(out holding)`** take a slot for this thread until the holding is disposed. A thread that holds
  a slot already is not counted again, so a lane that helps with other items while it waits counts once.
* **`Enter()` / `Exit()`** count a thread in whether or not a slot is left, for a thread that must not wait for one.
* **`TryEnter()`** takes a slot only when one is free, for a helper.
* Groups whose helpers found no slot free wait in the budget, groups of units first; each slot freed (`Exit`, a holding
  disposed) wakes one that still has items waiting. `UnitsWaiting` tells helpers of other groups to make way.
* `HasFree`, `HeldHere` and `Peak` (the most threads counted at once, for tests).

## ClaimedWork

A reusable unit of work, without allocations per run: claimed once (`TryClaim`, then `Run`), and done by whoever
claims it first. It is the thread pool's work item itself (no state object per helper), and its completion event is
made only when the owner must wait for a helper.

* **`Complete()` / `Wait()`** run it on this thread when no helper took it, else wait for the helper; `Complete`
  rethrows its failure.
* **`Drop()`** skips it if no one started it, else waits.
* **`Reset()`** readies it for its next run.
* **`Offer(budget)`** queues a pool item that takes a slot when it starts, if one is free (a slot is never held by a
  helper still queued).
* Work reused by owners of different budgets (a pool of page jobs shared by writers) may be offered while a helper of
  an earlier run has not started yet: the work stays the pool's item only while every helper waiting to start was
  queued within the same budget; otherwise that helper carries its own (allocated), so each gives its thread back to
  its own budget.

Either way the work is offered **once**: when the pool item finds no slot, or someone claimed the work first, the
owner runs it when it calls `Complete`. Use `ClaimedWork` for work its owner will reach anyway, where a helper only
brings it forward (Parquet page reads ahead, page preparation). Work that should go to whichever thread frees up
first belongs in a `WorkGroup` (Parquet and ORC page compression).

## Ordered consumers

* **`OrderedWindow<T>`** runs items `0 .. count-1` ahead of one consumer that takes them in order:
  * at most `window` items at once, within a byte budget, and the item taken next always starts;
  * the window opens gradually (1, 2, 4, … items), so a consumer that stops early pays little;
  * `Grow` adds items found while reading;
  * blocking mode (`Take`) runs the items as `WorkGroup` work, asynchronous mode (`TakeAsync`) as pool tasks;
  * results never taken are disposed with the window: an asynchronous consumer disposes it with `DisposeAsync`
    (`await using`), which awaits the cancelled items instead of holding its thread.
* **`OrderedUnits<TGroup, TResult>`** does the same across groups of units (a dataset's files and their row groups or
  batches):
  * groups are planned ahead and join in order;
  * a group may find its units as it is read (`UnitGroup.FindAsync`);
  * failures come in order, and a group is freed once its last unit is taken;
  * a window that `Grows` begins with one unit and doubles with each one taken, for a consumer that may stop early;
  * the source is an `IUnitSource`, and it is dual-mode as the window is.
* **`OrderedQueue<T>`** is for a consumer that makes the items itself, between one result and the next:
  * it forks while `HasRoom`, then takes the oldest item's result with `TakeAsync(async)`, awaited or waited for as it
    likes each time;
  * `threads` counts the consumer in, so with one nothing runs beside it; `help: true` has it work on later items while
    it waits (for a consumer that needs them all);
  * every item forked runs; disposing it (never blocking on the pool, in either mode) drops the results left.
* **`OrderedParallel.Map` / `MapAsync`** map a sequence with up to `window` maps ahead, results in source order:
  * the blocking maps are items of an `OrderedQueue`;
  * results dropped when the consumer stops go to `dropped`.

## DualMode

One implementation written as an `async` method taking `bool async` serves both APIs. With `async: false`, every
`await` inside meets a completed task, so the call finishes on the caller's thread and never needs the pool.

* `Sync` takes the result of such a call.
* `Delay` either awaits a timer or blocks.
* `Enumerate` turns either a blocking or an asynchronous source into one `IAsyncEnumerable`.
* `Blocking` turns a dual-mode sequence made with `async: false` into an `IEnumerable`: a reader writes its batch loop
  once as an async iterator, and its blocking `ReadBatches` steps through it on the caller's thread.

## DecodeThreads

The threads all decodes of one read share:

* `Work` is the budget;
* `Decodes` is one ordered `WorkGroup` across the files: each decode is forked by the number of its unit, so helpers
  and waiting threads do the first unit's decodes first, whatever the order the units' reads ended in;
* `PeakDecoding` and `PeakHelperDecoding` are for tests.

It is owned by the read; the readers it drives only use it.

## DedicatedThreads

`DedicatedThreads.Run(body)` runs work that may block a long while on something other than the pool on a thread that
is not a pool worker; a blocking caller may wait for it, as it always has a thread at it.

* **Threads are reused.** One whose work ends waits a while (10 s) for the next before it ends: starting work is a
  hand-over, not the creation of a thread. Made per operation, creating and ending a thread slowed the pool's work
  around it (about 1 ms each beside an Arrow IPC read's parallel decompression).
* **As `Task.Factory.StartNew` would run it:** in the caller's execution context (`AsyncLocal` values flow), its
  result or failure in the task returned. The task completes on the pool, so an awaiting caller's continuation never
  holds the dedicated thread.
* Use it for producers and pumps that block in I/O or wait for a consumer, never for CPU work that the pool's helpers
  could share (that is `WorkGroup`). Its users: `Prefetch`, the Arrow IPC stream reader's read-ahead, the native
  stream writer and the engine work of asynchronous table operations (`Polars.NET.Core`).

## Prefetch

`Prefetch(bufferSize)` on an `IEnumerable<RecordBatch>` keeps up to `bufferSize` batches produced ahead, on a
dedicated thread (`DedicatedThreads`, not a pool worker). The default comes from `PrefetchOptions.DefaultBufferSize`, set by
the environment variable `SAZANAMI_PREFETCH_SIZE`.

## Testing threaded code

* **Byte determinism.** Output must not depend on which thread ran what. Compare against one thread at several thread
  counts, and force timing extremes with a budget of zero slots, so helpers never run and joiners do everything.
* **Proof counters.** Byte equality alone also passes code that silently stays serial, so add counters showing the
  parallel path ran (`WorkBudget.Peak`, `WorkGroup.OnHelper`, the peaks of `DecodeThreads`).
* **Failures.** Rethrow the failure one thread would meet first (the lowest index; for columns, the first in column
  order).
