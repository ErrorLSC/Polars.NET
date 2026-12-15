using System.Collections.Concurrent;

namespace Polars.NET.Core.Exceptions;

/// <summary>
/// Carries a .NET exception that a managed callback raises on purpose while Polars evaluates a plan (a LINQ
/// cardinality check, for instance) back to the caller as that exception, rather than as a
/// <see cref="PolarsException"/> holding its text. The callback throws the token <see cref="Capture"/> returns;
/// the native error that comes back names the token, and the error check rethrows the captured exception.
/// A native kernel that implements .NET checked arithmetic names <see cref="OverflowMarker"/> instead, which is
/// raised as an <see cref="OverflowException"/>, <see cref="DivideByZeroMarker"/>, raised as a
/// <see cref="DivideByZeroException"/>, or <see cref="InvalidCastMarker"/>, raised as an
/// <see cref="InvalidCastException"/> with the text that follows it. A native LINQ check (a cardinality check) names
/// <see cref="RaiseMarker"/>, the error's kind (QueryErrorKind's order) and its message.
/// </summary>
internal static class ManagedErrorRelay
{
    private const string Prefix = "[[polars-net-relay:";
    /// <summary>The marker a native kernel raises for .NET's OverflowException (checked arithmetic).</summary>
    private const string OverflowMarker = "[[polars-net-overflow]]";
    /// <summary>The marker a native kernel raises for .NET's DivideByZeroException (checked division).</summary>
    private const string DivideByZeroMarker = "[[polars-net-divide-by-zero]]";
    /// <summary>The marker a native kernel raises for .NET's InvalidCastException (a checked cast), its text after it.</summary>
    private const string InvalidCastMarker = "[[polars-net-invalid-cast]]";
    /// <summary>The marker a native LINQ check raises: <c>[[polars-net-raise:&lt;kind&gt;]]&lt;message&gt;</c>.</summary>
    private const string RaiseMarker = "[[polars-net-raise:";
    private const string Suffix = "]]";
    private const int MaxPending = 1024;

    private static readonly ConcurrentDictionary<string, Exception> Pending = new();

    /// <summary>
    /// Registers the exception the caller should see and returns the exception the callback throws instead.
    /// </summary>
    public static Exception Capture(Exception exception)
    {
        // A token whose native error never surfaced (the query was abandoned) is dropped eventually.
        if (Pending.Count >= MaxPending)
            Pending.Clear();

        string id = Guid.NewGuid().ToString("N");
        Pending[id] = exception;
        return new InvalidOperationException(Prefix + id + Suffix);
    }

    /// <summary>The captured exception a native error message names, if any (taken out of the relay).</summary>
    public static Exception? TryTake(string message)
    {
        if (message.Contains(OverflowMarker, StringComparison.Ordinal))
            return new OverflowException();
        if (message.Contains(DivideByZeroMarker, StringComparison.Ordinal))
            return new DivideByZeroException();
        if (message.IndexOf(InvalidCastMarker, StringComparison.Ordinal) is var cast and >= 0)
        {
            var text = message.AsSpan(cast + InvalidCastMarker.Length);
            if (text.IndexOfAny('\r', '\n') is var lineEnd and >= 0) text = text[..lineEnd];
            return new InvalidCastException(text.Trim().ToString());
        }

        if (message.IndexOf(RaiseMarker, StringComparison.Ordinal) is var raise and >= 0)
            return Raised(message.AsSpan(raise + RaiseMarker.Length));

        int start = message.IndexOf(Prefix, StringComparison.Ordinal);
        if (start < 0)
            return null;

        start += Prefix.Length;
        int end = message.IndexOf(Suffix, start, StringComparison.Ordinal);
        if (end < 0)
            return null;

        return Pending.TryRemove(message[start..end], out var exception) ? exception : null;
    }

    /// <summary>
    /// The .NET exception of a raised check: its kind's digit, <c>]]</c>, then its message to the end of the line (an
    /// empty message is the exception's default one).
    /// </summary>
    private static Exception? Raised(ReadOnlySpan<char> marked)
    {
        int close = marked.IndexOf(Suffix, StringComparison.Ordinal);
        if (close < 0 || !int.TryParse(marked[..close], out int kind))
            return null;
        var text = marked[(close + Suffix.Length)..];
        if (text.IndexOfAny('\r', '\n') is var lineEnd and >= 0) text = text[..lineEnd];
        string message = text.ToString();
        return (kind, message) switch
        {
            (0, _) => new InvalidOperationException(message),
            (1, "") => new ArgumentOutOfRangeException("index"),
            (1, _) => new ArgumentOutOfRangeException("index", message),
            (2, "") => new OverflowException(),
            (2, _) => new OverflowException(message),
            (3, "") => new DivideByZeroException(),
            (3, _) => new DivideByZeroException(message),
            (4, "") => new InvalidCastException(),
            (4, _) => new InvalidCastException(message),
            (5, _) => new ArgumentNullException(message),
            _ => null,
        };
    }
}
