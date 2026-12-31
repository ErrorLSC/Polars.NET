using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What the process's data may hold while an aggregate keeps every value of its groups (a median, a quantile): past it the query
/// fails, naming the aggregate, before the system ends the process. The bytes are those of <see cref="NativeMemoryLedger"/>, whoever
/// holds them, looked at as the values of a table get more room.
/// </summary>
internal static class HeldValues
{
    /// <summary>The bytes: what .NET says a process may use (three quarters of the machine's memory, or of its container's), and 256 MiB at least.</summary>
    public static long MostBytes { get; set; } = Math.Max(256L << 20, GC.GetGCMemoryInfo().TotalAvailableMemoryBytes);

    /// <exception cref="NotSupportedException">The data hold more.</exception>
    public static void Check(ScalarExpr shown, long values)
    {
        long held = NativeMemoryLedger.Bytes, most = MostBytes;
        if (held <= most) return;
        throw new NotSupportedException(
            $"{ExactExpressions.Text(shown)} keeps every value until its groups are complete: with {values} of them in one table the data in memory take {held >> 20} MiB, more than the {most >> 20} MiB "
            + "they may. It needs fewer rows (a filter before it), or rows that come in the order of the grouping keys: a group's values are then let go of as the group ends.");
    }
}
