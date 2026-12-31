namespace Kaminari.Linq.Windows;

// Methods that go from row to row (Window.Scan), by the values they are given beside their state.

/// <summary>What a row gets from its value and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, out TResult>(ref TState state, T1 value);

/// <summary>What a row gets from its values and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, in T2, out TResult>(ref TState state, T1 value1, T2 value2);

/// <summary>What a row gets from its values and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, in T2, in T3, out TResult>(ref TState state, T1 value1, T2 value2, T3 value3);

/// <summary>What a row gets from its values and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, in T2, in T3, in T4, out TResult>(ref TState state, T1 value1, T2 value2, T3 value3, T4 value4);

/// <summary>What a row gets from its values and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, in T2, in T3, in T4, in T5, out TResult>(ref TState state, T1 value1, T2 value2, T3 value3, T4 value4, T5 value5);

/// <summary>What a row gets from its values and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, in T2, in T3, in T4, in T5, in T6, out TResult>(ref TState state, T1 value1, T2 value2, T3 value3, T4 value4, T5 value5, T6 value6);

/// <summary>What a row gets from its values and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, in T2, in T3, in T4, in T5, in T6, in T7, out TResult>(ref TState state, T1 value1, T2 value2, T3 value3, T4 value4, T5 value5, T6 value6, T7 value7);

/// <summary>What a row gets from its values and the <paramref name="state"/> that the rows before it left, which it makes that of the next row.</summary>
public delegate TResult ScanStep<TState, in T1, in T2, in T3, in T4, in T5, in T6, in T7, in T8, out TResult>(ref TState state, T1 value1, T2 value2, T3 value3, T4 value4, T5 value5, T6 value6, T7 value7, T8 value8);
