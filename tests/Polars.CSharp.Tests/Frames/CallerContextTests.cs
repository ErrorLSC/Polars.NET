#nullable enable
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// The asynchronous members never need the caller's SynchronizationContext to finish: a WPF or WinForms caller may
/// block on one.
/// </summary>
public class CallerContextTests
{
    private record Row(long Id, double Price);

    /// <summary>The context of a blocked UI thread: what is posted to it never runs.</summary>
    private sealed class BlockedContext(TaskCompletionSource posted) : SynchronizationContext
    {
        public override void Post(SendOrPostCallback d, object? state) => posted.TrySetResult();
    }

    /// <summary>
    /// Blocks on the call as a UI thread would, on a thread of its own; a continuation posted to the context is the
    /// deadlock, reported at once.
    /// </summary>
    private static void Finishes(Func<Task> call)
    {
        Exception? failure = null;
        var thread = new Thread(() =>
        {
            var posted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            SynchronizationContext.SetSynchronizationContext(new BlockedContext(posted));
            try
            {
                Task work = call();
                int first = Task.WaitAny([work, posted.Task], TimeSpan.FromSeconds(30));
                Assert.False(posted.Task.IsCompleted, "A continuation was posted to the caller's context: blocking on the call deadlocks.");
                Assert.Equal(0, first);
                work.GetAwaiter().GetResult();
            }
            catch (Exception e)
            {
                failure = e;
            }
        }) { IsBackground = true };
        thread.Start();
        Assert.True(thread.Join(TimeSpan.FromSeconds(60)), "The call did not finish in 60 s.");
        if (failure is not null) throw new AggregateException(failure);
    }

    private static DataFrame Frame() => DataFrame.From<Row>([.. Enumerable.Range(1, 5_000).Select(i => new Row(i, i))]);

    [Fact]
    public void ReadParquetAsync_finishes_under_a_blocked_context()
    {
        string path = Path.Combine(Path.GetTempPath(), $"context_{Guid.NewGuid():N}.parquet");
        try
        {
            using DataFrame frame = Frame();
            frame.WriteParquet(path);
            Finishes(() => DataFrame.ReadParquetAsync(path));
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void A_frame_s_rows_step_past_a_chunk_under_a_blocked_context()
    {
        using DataFrame frame = Frame();
        Finishes(async () =>
        {
            await using var rows = frame.ToAsyncEnumerable<Row>(chunkSize: 1).ConfigureAwait(false).GetAsyncEnumerator();
            Assert.True(await rows.MoveNextAsync());
            Assert.True(await rows.MoveNextAsync());
        });
    }

    [Fact]
    public void A_query_s_rows_finish_under_a_blocked_context()
    {
        using DataFrame frame = Frame();
        Finishes(async () =>
        {
            long count = 0;
            var query = (IAsyncEnumerable<Row>)frame.AsQueryable<Row>().Where(r => r.Id > 10);
            await foreach (Row _ in query.ConfigureAwait(false)) count++;
            Assert.Equal(4_990, count);
        });
    }
}
