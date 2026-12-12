using Kaminari.Sazanami.Concurrency;

namespace Polars.Config.Tests;

/// <summary>
/// OrderedParallel's maps run side by side on helpers of the pool: seen only on a quiet pool (here, among serial
/// tests). Helpers are help, never a dependency, so on a busy pool the consumer may make every result itself; the order
/// and the window's bound are checked beside the other Sazanami tests, under any load.
/// </summary>
public class OrderedParallelHelpersTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Maps_RunSideBySide_OnAQuietPool(bool async)
    {
        // Tried a few times: the pool's workers come as they free up.
        int mostAtOnce = 0;
        for (int attempt = 0; attempt < 20 && mostAtOnce < 2; attempt++)
        {
            var lockObject = new Lock();
            int running = 0;
            int most = 0;
            int Map(int item)
            {
                lock (lockObject) most = Math.Max(most, ++running);
                Thread.Sleep(5);
                lock (lockObject) running--;
                return item * 10;
            }
            IEnumerable<int> results = async
                ? OrderedParallel.MapAsync(Async(Enumerable.Range(0, 40)), Map, 4).ToBlockingEnumerable()
                : OrderedParallel.Map(Enumerable.Range(0, 40), Map, 4);
            Assert.Equal(Enumerable.Range(0, 40).Select(i => i * 10), results);
            mostAtOnce = most;
        }
        Assert.InRange(mostAtOnce, 2, 4);

        static async IAsyncEnumerable<int> Async(IEnumerable<int> source)
        {
            foreach (int item in source)
            {
                await Task.Yield();
                yield return item;
            }
        }
    }
}
