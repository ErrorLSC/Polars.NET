using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Data.Udf;

/// <summary>
/// The calls of a user's method that goes from row to row with a state, <c>TResult Next(ref TState state, T1 a, ...)</c>, over the columns its parameters are read from: a struct
/// for each method, generated, which holds the state. Not for use in code of your own.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public interface IUserScan<out TResult>
{
    /// <summary>The columns of the next block; the state stays.</summary>
    void Read(UserInputs inputs);

    /// <summary>Takes the state a partition begins with, that of <paramref name="row"/>.</summary>
    void Begin(int row);

    TResult Invoke(int row);
}

/// <summary>A user's method that goes from row to row with a state.</summary>
internal abstract class UserScan(UserValue[] parameters, UserValue result, int stateAt) : UserFunction(parameters, result, null)
{
    /// <summary>The number of the parameter that is the state, passed by reference: what it is given is read of a partition's first row.</summary>
    public int StateAt => stateAt;

    internal sealed override UserRun Open(IUserArgument[] arguments) => throw new NotSupportedException("The method has a state, which goes from row to row.");

    /// <summary>One thread's calls.</summary>
    public abstract UserScanRun OpenScan(IUserArgument[] arguments);
}

/// <summary>One whose calls are generated code.</summary>
internal sealed class UserScan<TCall, TResult>(UserValue[] parameters, UserValue result, int stateAt) : UserScan(parameters, result, stateAt) where TCall : struct, IUserScan<TResult>
{
    public override UserScanRun OpenScan(IUserArgument[] arguments) => new Run(this, arguments);

    private sealed class Run(UserScan function, IUserArgument[] arguments) : UserScanRun(function, arguments)
    {
        private TCall _call;

        private protected override void Read(UserInputs inputs) => _call.Read(inputs);

        private protected override void Begin(int row) => _call.Begin(row);

        private protected override void Invoke(ScannedRows rows)
        {
            // (A local: the state then lies in registers, where it fits.)
            TCall call = _call;
            var results = (UserBuffer<TResult>)Results;
            if (results.Takes)
            {
                for (int row = rows.Next(rows.First); row < rows.End; row = rows.Next(row + 1)) results.Take(row, call.Invoke(row));
            }
            else
            {
                UserColumn<TResult> to = results.Column;
                if (rows.IsAll) for (int row = rows.First; row < rows.End; row++) to.Set(row, call.Invoke(row));
                else for (int row = rows.Next(rows.First); row < rows.End; row = rows.Next(row + 1)) to.Set(row, call.Invoke(row));
            }
            _call = call;
        }
    }
}

/// <summary>Some rows of a block, one behind another: those from <see cref="First"/> to before <see cref="End"/> that are wanted.</summary>
internal readonly unsafe struct ScannedRows(ulong* wanted, int first, int end, bool isAll)
{
    public int First => first;

    public int End => end;

    /// <summary>Whether all of them are wanted.</summary>
    public bool IsAll => isAll;

    /// <summary>The first one wanted from <paramref name="row"/> on; <see cref="End"/> or behind it: there is none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int Next(int row) => isAll || row >= end ? row : Masks.NextSet(new ReadOnlySpan<ulong>(wanted, Masks.Words(end)), row, end);
}

/// <summary>One thread's calls of a method with a state, over partitions whose rows come one behind another, in blocks that may cut a partition. Not thread-safe.</summary>
internal abstract unsafe class UserScanRun(UserScan function, IUserArgument[] arguments) : IDisposable
{
    private readonly UserBuffer[] _buffers = [.. function.Parameters.Zip(arguments, static (parameter, argument) => parameter.Open((argument as UserInput)?.Type ?? parameter.Stored))];
    private bool _hasState; // the partition the last block ended in: false where its first row had a null for a state

    private protected UserBuffer Results { get; } = function.Result.Open(function.Result.Stored);

    /// <summary>
    /// What the calls give for a block, null where a parameter without room for a null would be given one (the state stays as it is there), and in partitions that begin with such a state.
    /// Valid until the next block. What the method throws comes out as it is.
    /// </summary>
    /// <param name="inputs">The columns.</param>
    /// <param name="starts">The rows a partition begins with.</param>
    /// <param name="length">The rows.</param>
    /// <param name="scratch">Memory for the block.</param>
    public ColumnBlock Next(ReadOnlySpan<ColumnBlock> inputs, ReadOnlySpan<ulong> starts, int length, BlockScratch scratch)
    {
        Span<ulong> rows = scratch.RentMask(length), begun = scratch.RentMask(length);
        Masks.Fill(rows, length, true);
        starts.CopyTo(begun);
        for (int p = 0; p < arguments.Length; p++)
        {
            if (arguments[p] is UserInput given) _buffers[p].LeaveOut(inputs[given.Input], p == function.StateAt ? begun : rows, length, scratch);
        }
        for (int p = 0; p < arguments.Length; p++)
        {
            if (arguments[p] is UserInput given) _buffers[p].Load(inputs[given.Input], p == function.StateAt ? begun : rows, length, scratch);
            else _buffers[p].Fill(((UserConstant)arguments[p]).Value, length, scratch);
        }
        Results.BeginResults(length, scratch);
        Read(new(_buffers, null));
        bool isAll = Masks.IsFull(rows, length);
        fixed (ulong* wanted = rows) // (scratch: native memory)
        {
            for (int first = 0; first < length;)
            {
                int end = Masks.NextSet(starts, first + 1, length);
                if ((starts[first >> 6] >> (first & 63) & 1) != 0 && (_hasState = (begun[first >> 6] >> (first & 63) & 1) != 0)) Begin(first);
                if (_hasState) Invoke(new(wanted, first, end, isAll));
                else for (int row = first; row < end; row++) rows[row >> 6] &= ~(1UL << (row & 63));
                first = end;
            }
        }
        return Results.Store(rows, length, scratch);
    }

    private protected abstract void Read(UserInputs inputs);

    private protected abstract void Begin(int row);

    private protected abstract void Invoke(ScannedRows rows);

    public void Dispose()
    {
        foreach (UserBuffer buffer in _buffers) buffer.Dispose();
        Results.Dispose();
    }
}

/// <summary>A run of rows gone through by a loop compiled for a method, or for the body of a lambda.</summary>
internal delegate void ScanLoop<TState, TResult>(ref TState state, UserInputs inputs, ScannedRows rows, UserBuffer<TResult> results);

/// <summary>One no code was generated for: its loop is compiled at run time.</summary>
internal sealed class CompiledScan<TState, TResult>(UserValue[] parameters, UserValue result, int stateAt, ScanLoop<TState, TResult> loop) : UserScan(parameters, result, stateAt)
{
    private ScanLoop<TState, TResult> Loop => loop;

    public override UserScanRun OpenScan(IUserArgument[] arguments) => new Run(this, arguments);

    private sealed class Run(CompiledScan<TState, TResult> function, IUserArgument[] arguments) : UserScanRun(function, arguments)
    {
        private TState _state = default!;
        private UserInputs _inputs;

        private protected override void Read(UserInputs inputs) => _inputs = inputs;

        private protected override void Begin(int row) => _state = _inputs.Column<TState>(function.StateAt)[row];

        private protected override void Invoke(ScannedRows rows) => function.Loop(ref _state, _inputs, rows, (UserBuffer<TResult>)Results);
    }
}

/// <summary>Loops over rows for methods and lambdas with a state, compiled at run time.</summary>
internal static class CompiledScans
{
    /// <summary>The calls of <paramref name="method"/>, whose parameters are of <paramref name="types"/> (the first what one that is not static is called on), the one at <paramref name="stateAt"/> by reference.</summary>
    public static UserScan Of(MethodInfo method, Type[] types, UserValue[] parameters, UserValue result, int stateAt) =>
        Made(types, method.ReturnType, parameters, result, stateAt,
            (state, column) => method.IsStatic ? Expression.Call(method, [.. types.Select((_, p) => p == stateAt ? state : column(p))])
                : Expression.Call(column(0), method, [.. types.Skip(1).Select((_, p) => p + 1 == stateAt ? state : column(p + 1))]));

    /// <summary>The next state by <paramref name="body"/>, of the parameters <paramref name="given"/>, the state the first of them; it is what a row gets too.</summary>
    public static UserScan Of(Expression body, IReadOnlyList<ParameterExpression> given, UserValue[] parameters, UserValue result) =>
        Made([.. given.Select(static p => p.Type)], given[0].Type, parameters, result, 0, (state, column) => Expression.Assign(state, new Replaced(p => given.IndexOf(p) is var at && at < 0 ? p : at == 0 ? state : column(at)).Visit(body)));

    private static int IndexOf(this IReadOnlyList<ParameterExpression> all, ParameterExpression one)
    {
        for (int i = 0; i < all.Count; i++)
        {
            if (ReferenceEquals(all[i], one)) return i;
        }
        return -1;
    }

    private sealed class Replaced(Func<ParameterExpression, Expression> other) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => other(node);
    }

    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Called where there is dynamic code alone.")]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "As above.")]
    [UnconditionalSuppressMessage("Trimming", "IL2060", Justification = "As above.")]
    private static UserScan Made(Type[] types, Type result, UserValue[] parameters, UserValue gives, int stateAt, Func<ParameterExpression, Func<int, Expression>, Expression> next) =>
        (UserScan)typeof(CompiledScans).GetMethod(nameof(Compiled), BindingFlags.NonPublic | BindingFlags.Static)!.MakeGenericMethod(types[stateAt], result)
            .Invoke(null, BindingFlags.DoNotWrapExceptions, null, [types, parameters, gives, stateAt, next], null)!;

    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Called where there is dynamic code alone.")]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "As above.")]
    private static UserScan Compiled<TState, TResult>(Type[] types, UserValue[] parameters, UserValue gives, int stateAt, Func<ParameterExpression, Func<int, Expression>, Expression> next)
    {
        ParameterExpression state = Expression.Parameter(typeof(TState).MakeByRefType(), "state"), inputs = Expression.Parameter(typeof(UserInputs), "inputs"), rows = Expression.Parameter(typeof(ScannedRows), "rows"),
            results = Expression.Parameter(typeof(UserBuffer<TResult>), "results"), row = Expression.Variable(typeof(int), "row");
        // The columns that are read, each opened once.
        Dictionary<int, ParameterExpression> columns = [];
        Expression value = next(state, Column);
        LabelTarget done = Expression.Label();
        Expression body = Expression.Block((ParameterExpression[])[row, .. columns.Values],
            (Expression[])[
                .. columns.Select(c => Expression.Assign(c.Value, Expression.Call(inputs, nameof(UserInputs.Column), [c.Value.Type.GenericTypeArguments[0]], Expression.Constant(c.Key)))),
                Expression.Assign(row, Next(Expression.Property(rows, nameof(ScannedRows.First)))),
                Expression.Loop(Expression.Block(
                    Expression.IfThen(Expression.GreaterThanOrEqual(row, Expression.Property(rows, nameof(ScannedRows.End))), Expression.Break(done)),
                    Expression.Call(results, typeof(UserBuffer<TResult>).GetMethod(nameof(UserBuffer<int>.Put), BindingFlags.Instance | BindingFlags.Public)!, row, value),
                    Expression.Assign(row, Next(Expression.Increment(row)))), done),
            ]);
        return new CompiledScan<TState, TResult>(parameters, gives, stateAt, Expression.Lambda<ScanLoop<TState, TResult>>(body, state, inputs, rows, results).Compile());

        Expression Next(Expression from) => Expression.Call(rows, typeof(ScannedRows).GetMethod(nameof(ScannedRows.Next))!, from);

        Expression Column(int p)
        {
            if (!columns.TryGetValue(p, out ParameterExpression? column)) columns.Add(p, column = Expression.Variable(typeof(UserColumn<>).MakeGenericType(types[p]), $"column{p}"));
            return Expression.Property(column, "Item", row);
        }
    }
}
