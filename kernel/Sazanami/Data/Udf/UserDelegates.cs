using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Data.Udf;

// Calls of methods through delegates, one struct for each number of parameters: for a method no code was generated for.

internal readonly struct DelegateCall<T1, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, TResult>, TResult>
{
    private readonly Func<T1, TResult> _method = (Func<T1, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);

    public static DelegateCall<T1, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row]);
}

internal readonly struct DelegateCall<T1, T2, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, T2, TResult>, TResult>
{
    private readonly Func<T1, T2, TResult> _method = (Func<T1, T2, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);
    private readonly UserColumn<T2> _2 = inputs.Column<T2>(1);

    public static DelegateCall<T1, T2, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row], _2[row]);
}

internal readonly struct DelegateCall<T1, T2, T3, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, T2, T3, TResult>, TResult>
{
    private readonly Func<T1, T2, T3, TResult> _method = (Func<T1, T2, T3, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);
    private readonly UserColumn<T2> _2 = inputs.Column<T2>(1);
    private readonly UserColumn<T3> _3 = inputs.Column<T3>(2);

    public static DelegateCall<T1, T2, T3, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row], _2[row], _3[row]);
}

internal readonly struct DelegateCall<T1, T2, T3, T4, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, T2, T3, T4, TResult>, TResult>
{
    private readonly Func<T1, T2, T3, T4, TResult> _method = (Func<T1, T2, T3, T4, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);
    private readonly UserColumn<T2> _2 = inputs.Column<T2>(1);
    private readonly UserColumn<T3> _3 = inputs.Column<T3>(2);
    private readonly UserColumn<T4> _4 = inputs.Column<T4>(3);

    public static DelegateCall<T1, T2, T3, T4, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row], _2[row], _3[row], _4[row]);
}

internal readonly struct DelegateCall<T1, T2, T3, T4, T5, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, T2, T3, T4, T5, TResult>, TResult>
{
    private readonly Func<T1, T2, T3, T4, T5, TResult> _method = (Func<T1, T2, T3, T4, T5, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);
    private readonly UserColumn<T2> _2 = inputs.Column<T2>(1);
    private readonly UserColumn<T3> _3 = inputs.Column<T3>(2);
    private readonly UserColumn<T4> _4 = inputs.Column<T4>(3);
    private readonly UserColumn<T5> _5 = inputs.Column<T5>(4);

    public static DelegateCall<T1, T2, T3, T4, T5, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row], _2[row], _3[row], _4[row], _5[row]);
}

internal readonly struct DelegateCall<T1, T2, T3, T4, T5, T6, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, T2, T3, T4, T5, T6, TResult>, TResult>
{
    private readonly Func<T1, T2, T3, T4, T5, T6, TResult> _method = (Func<T1, T2, T3, T4, T5, T6, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);
    private readonly UserColumn<T2> _2 = inputs.Column<T2>(1);
    private readonly UserColumn<T3> _3 = inputs.Column<T3>(2);
    private readonly UserColumn<T4> _4 = inputs.Column<T4>(3);
    private readonly UserColumn<T5> _5 = inputs.Column<T5>(4);
    private readonly UserColumn<T6> _6 = inputs.Column<T6>(5);

    public static DelegateCall<T1, T2, T3, T4, T5, T6, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row], _2[row], _3[row], _4[row], _5[row], _6[row]);
}

internal readonly struct DelegateCall<T1, T2, T3, T4, T5, T6, T7, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, T2, T3, T4, T5, T6, T7, TResult>, TResult>
{
    private readonly Func<T1, T2, T3, T4, T5, T6, T7, TResult> _method = (Func<T1, T2, T3, T4, T5, T6, T7, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);
    private readonly UserColumn<T2> _2 = inputs.Column<T2>(1);
    private readonly UserColumn<T3> _3 = inputs.Column<T3>(2);
    private readonly UserColumn<T4> _4 = inputs.Column<T4>(3);
    private readonly UserColumn<T5> _5 = inputs.Column<T5>(4);
    private readonly UserColumn<T6> _6 = inputs.Column<T6>(5);
    private readonly UserColumn<T7> _7 = inputs.Column<T7>(6);

    public static DelegateCall<T1, T2, T3, T4, T5, T6, T7, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row], _2[row], _3[row], _4[row], _5[row], _6[row], _7[row]);
}

internal readonly struct DelegateCall<T1, T2, T3, T4, T5, T6, T7, T8, TResult>(UserInputs inputs) : IUserCall<DelegateCall<T1, T2, T3, T4, T5, T6, T7, T8, TResult>, TResult>
{
    private readonly Func<T1, T2, T3, T4, T5, T6, T7, T8, TResult> _method = (Func<T1, T2, T3, T4, T5, T6, T7, T8, TResult>)inputs.Target!;
    private readonly UserColumn<T1> _1 = inputs.Column<T1>(0);
    private readonly UserColumn<T2> _2 = inputs.Column<T2>(1);
    private readonly UserColumn<T3> _3 = inputs.Column<T3>(2);
    private readonly UserColumn<T4> _4 = inputs.Column<T4>(3);
    private readonly UserColumn<T5> _5 = inputs.Column<T5>(4);
    private readonly UserColumn<T6> _6 = inputs.Column<T6>(5);
    private readonly UserColumn<T7> _7 = inputs.Column<T7>(6);
    private readonly UserColumn<T8> _8 = inputs.Column<T8>(7);

    public static DelegateCall<T1, T2, T3, T4, T5, T6, T7, T8, TResult> Open(UserInputs inputs) => new(inputs);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TResult Invoke(int row) => _method(_1[row], _2[row], _3[row], _4[row], _5[row], _6[row], _7[row], _8[row]);
}
