using System.ComponentModel;
using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Data.Udf;

/// <summary>A value made for a row of a block.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public interface IRowValue<out T>
{
    T Invoke(int row);
}

/// <summary>
/// A call of a user's method on a row, over the columns its parameters are read from: a struct for each method (generated, so that the method's body lies in the loop over the
/// rows, or one that holds a delegate). Not for use in code of your own.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public interface IUserCall<TSelf, out TResult> : IRowValue<TResult> where TSelf : struct, IUserCall<TSelf, TResult>
{
    static abstract TSelf Open(UserInputs inputs);
}

/// <summary>The values of one parameter, or those a method gave, by row. Holds no memory of its own.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public readonly unsafe struct UserColumn<T>
{
    private readonly T[]? _items; // of a type that holds references
    private readonly void* _native; // of any other
    private readonly UserBuffer<T>? _made; // made when read: of a type that is a reference

    internal UserColumn(T[] items) => _items = items;

    internal UserColumn(void* native) => _native = native;

    /// <summary>Values made as each is asked for, once: objects that die with the call they are for, not with the block.</summary>
    internal UserColumn(UserBuffer<T> made) => _made = made;

    internal void* Native => _native;

    public T this[int row]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => !typeof(T).IsValueType && _made is { } made ? made.Make(row) : RuntimeHelpers.IsReferenceOrContainsReferences<T>() ? _items![row] : Unsafe.Add(ref Unsafe.AsRef<T>(_native), row);
    }

    /// <summary>The values of <paramref name="count"/> rows from <paramref name="first"/> on.</summary>
    internal ReadOnlySpan<T> Slice(int first, int count) =>
        count == 0 ? default : RuntimeHelpers.IsReferenceOrContainsReferences<T>() ? _items.AsSpan(first, count) : System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref Unsafe.Add(ref Unsafe.AsRef<T>(_native), first), count);

    /// <summary>Writes the values of some rows from <paramref name="first"/> on.</summary>
    internal void Write(int first, ReadOnlySpan<T> values)
    {
        if (values.IsEmpty) return;
        if (RuntimeHelpers.IsReferenceOrContainsReferences<T>()) values.CopyTo(_items.AsSpan(first));
        else values.CopyTo(System.Runtime.InteropServices.MemoryMarshal.CreateSpan(ref Unsafe.Add(ref Unsafe.AsRef<T>(_native), first), values.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Set(int row, T value)
    {
        if (RuntimeHelpers.IsReferenceOrContainsReferences<T>()) _items![row] = value;
        else Unsafe.Add(ref Unsafe.AsRef<T>(_native), row) = value;
    }
}

/// <summary>What a call reads: its parameters' columns.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public readonly struct UserInputs
{
    private readonly UserBuffer[] _parameters;

    internal UserInputs(UserBuffer[] parameters, Delegate? target) => (_parameters, Target) = (parameters, target);

    /// <summary>The method as a delegate, where no code was generated for it.</summary>
    internal Delegate? Target { get; }

    /// <summary>The values of a parameter, which is of the type <typeparamref name="T"/>.</summary>
    public UserColumn<T> Column<T>(int parameter) => ((UserBuffer<T>)_parameters[parameter]).Column;
}

/// <summary>A user's method as the engine calls it: once for each row wanted, a block of rows at a time.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public abstract class UserFunction
{
    private protected UserFunction(UserValue[] parameters, UserValue result, Delegate? target) => (Parameters, Result, Target) = (parameters, result, target);

    internal UserValue[] Parameters { get; }

    internal UserValue Result { get; }

    private protected Delegate? Target { get; }

    /// <summary>What generated code registers: the call <typeparamref name="TCall"/>, which is of a method with these parameters.</summary>
    public static UserFunction Of<TCall, TResult>(UserValue[] parameters, UserValue result) where TCall : struct, IUserCall<TCall, TResult> =>
        new UserFunction<TCall, TResult>(parameters, result, null);

    /// <summary>The same of a method that goes from row to row, whose parameter <paramref name="stateAt"/> is the state, by reference.</summary>
    public static UserFunction OfScan<TCall, TResult>(UserValue[] parameters, UserValue result, int stateAt) where TCall : struct, IUserScan<TResult> => new UserScan<TCall, TResult>(parameters, result, stateAt);

    /// <summary>The memory of one thread's calls.</summary>
    internal abstract UserRun Open(IUserArgument[] arguments);
}

/// <summary>What a parameter is given: a column of a type, or one value for every row.</summary>
internal interface IUserArgument;

/// <summary>A column, the <paramref name="Input"/>-th of those given to <see cref="UserRun.Load"/>; <paramref name="SkipsNull"/>: the method is not called where it is null, and gives null.</summary>
internal sealed record UserInput(int Input, Apache.Arrow.Types.IArrowType Type, bool SkipsNull) : IUserArgument;

/// <summary>One value for every row.</summary>
internal sealed record UserConstant(object? Value) : IUserArgument;

internal sealed class UserFunction<TCall, TResult>(UserValue[] parameters, UserValue result, Delegate? target) : UserFunction(parameters, result, target)
    where TCall : struct, IUserCall<TCall, TResult>
{
    internal override UserRun Open(IUserArgument[] arguments) => new UserRun<TCall, TResult>(this, arguments, Target);
}

/// <summary>The <c>Invoke</c> of a type of delegates: <paramref name="of"/> makes the calls of the delegate given for its first parameter, over the others.</summary>
internal sealed class InvokeFunction(UserValue[] parameters, UserValue result, Func<Delegate?, UserFunction> of) : UserFunction(parameters, result, null)
{
    internal override UserRun Open(IUserArgument[] arguments) => of((Delegate?)((UserConstant)arguments[0]).Value).Open(arguments[1..]);
}

/// <summary>One thread's calls of a user's method. Not thread-safe.</summary>
internal abstract unsafe class UserRun(UserFunction function, IUserArgument[] arguments) : IDisposable
{
    private protected UserBuffer[] Buffers { get; } = [.. function.Parameters.Zip(arguments, static (parameter, argument) => parameter.Open((argument as UserInput)?.Type ?? parameter.Stored))];

    private protected UserBuffer Results { get; } = function.Result.Open(function.Result.Stored);

    /// <summary>
    /// Reads the values the next calls are given, of <paramref name="rows"/>, from which it takes those where one is null that the method is not called with
    /// (<see cref="UserInput.SkipsNull"/>).
    /// </summary>
    public void Load(ReadOnlySpan<ColumnBlock> inputs, Span<ulong> rows, int length, BlockScratch scratch)
    {
        for (int p = 0; p < arguments.Length; p++)
        {
            if (arguments[p] is not UserInput given) continue;
            Buffers[p].LeaveOut(inputs[given.Input], rows, length, scratch);
            if (!given.SkipsNull || !function.Parameters[p].TakesNull) continue; // (a text to call the method on)
            Span<ulong> valid = scratch.RentMask(length);
            if (!inputs[given.Input].LoadValid(valid)) Masks.And(rows, valid);
        }
        for (int p = 0; p < arguments.Length; p++)
        {
            if (arguments[p] is UserInput given) Buffers[p].Load(inputs[given.Input], rows, length, scratch);
            else Buffers[p].Fill(((UserConstant)arguments[p]).Value, length, scratch);
        }
        Results.BeginResults(length, scratch);
    }

    /// <summary>Calls the method on each of <paramref name="rows"/>, in their order. What it throws comes out as it is.</summary>
    public abstract void Invoke(ReadOnlySpan<ulong> rows);

    /// <summary>What the calls gave: null where a row is not in <paramref name="rows"/> (memory of the scratch, which the block takes) or the method gave null.</summary>
    public ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch) => Results.Store(rows, length, scratch);

    public void Dispose() => Results.Dispose();
}

internal sealed class UserRun<TCall, TResult>(UserFunction function, IUserArgument[] arguments, Delegate? target) : UserRun(function, arguments)
    where TCall : struct, IUserCall<TCall, TResult>
{
    public override void Invoke(ReadOnlySpan<ulong> rows)
    {
        TCall call = TCall.Open(new(Buffers, target));
        var results = (UserBuffer<TResult>)Results;
        if (!results.Takes)
        {
            RowValues.Write(call, rows, results.Column);
            return;
        }
        for (int word = 0; word < rows.Length; word++)
        {
            for (ulong bits = rows[word]; bits != 0; bits &= bits - 1)
            {
                int row = (word << 6) + BitOperations.TrailingZeroCount(bits);
                results.Take(row, call.Invoke(row));
            }
        }
    }
}

internal static class RowValues
{
    /// <summary>The value of each of <paramref name="rows"/> into <paramref name="to"/>, in the rows' order: the one loop of a user's method, and of what is read for it and written of it.</summary>
    public static void Write<TBody, T>(TBody body, ReadOnlySpan<ulong> rows, UserColumn<T> to) where TBody : struct, IRowValue<T>
    {
        for (int word = 0; word < rows.Length; word++)
        {
            ulong bits = rows[word];
            int first = word << 6;
            if (bits == ulong.MaxValue)
            {
                for (int row = first; row < first + 64; row++) to.Set(row, body.Invoke(row));
                continue;
            }
            for (; bits != 0; bits &= bits - 1)
            {
                int row = first + BitOperations.TrailingZeroCount(bits);
                to.Set(row, body.Invoke(row));
            }
        }
    }
}
