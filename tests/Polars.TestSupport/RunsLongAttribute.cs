namespace Polars.TestSupport;

/// <summary>
/// Marks a test class that takes a large share of its project's time (tens of seconds, its tests one after another).
/// <see cref="LeakCheckFramework"/> starts the collections of such classes first: xunit runs a few collections at once
/// in an order of its own, and a long class it started last stretched its project's run by its whole length.
/// </summary>
[AttributeUsage(AttributeTargets.Class)]
public sealed class RunsLongAttribute : Attribute;
