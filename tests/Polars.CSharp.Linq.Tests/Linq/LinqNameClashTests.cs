using System.Linq.Expressions;
using System.Reflection;
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests;

public sealed record ClashRow(int A, int B, int C);

/// <summary>
/// Queries put together at random from sources, rows and lambdas that all use the same few names: a joined row holds an
/// <c>A</c> of its own beside the <c>A</c> of each entity in it, and a lambda inside another names its parameter alike.
/// Each runs in the engine and in LINQ to Objects; it must give the same rows.
/// </summary>
public class LinqNameClashTests
{
    private static readonly ClashRow[][] Sources =
    [
        [new(1, 2, 3), new(2, 1, 3), new(3, 3, 1), new(1, 1, 2)],
        [new(2, 3, 1), new(1, 3, 2), new(2, 2, 2)],
        [new(3, 1, 1), new(2, 1, 2), new(1, 2, 1), new(3, 2, 3), new(3, 3, 3)],
    ];

    /// <summary>One random query, built the same way over any sources for a given seed.</summary>
    private sealed class Generator(int seed, IQueryable<ClashRow>[] sources, bool isDistinct)
    {
        private static readonly string[] ParameterNames = ["x", "x", "y", "g"];

        // Anonymous types by the names of their members, whatever the members' types.
        private static Type[] Definitions(params object[] examples) => [.. examples.Select(e => e.GetType().GetGenericTypeDefinition())];

        private static readonly Type[] ClashingPairs = Definitions(new { x = 0, A = 0 }, new { x = 0, B = 0 }, new { A = 0, x = 0 }, new { x = 0, y = 0 }, new { y = 0, x = 0 });
        private static readonly Type[] DistinctPairs = Definitions(new { x = 0, V = 0 }, new { x = 0, W = 0 }, new { x = 0, U = 0 }, new { x = 0, y = 0 }, new { x = 0, y = 0 });
        private static readonly Type[] ClashingValues = Definitions(new { A = 0, B = 0 }, new { B = 0, A = 0 }, new { C = 0, A = 0 }), DistinctValues = Definitions(new { P = 0, Q = 0 });
        private static readonly Type Keyed = Definitions(new { x = 0, key = 0 })[0];

        /// <summary>An entity and a value (the first three), or two entities.</summary>
        private readonly Type[] _pairs = isDistinct ? DistinctPairs : ClashingPairs;

        private readonly Type[] _values = isDistinct ? DistinctValues : ClashingValues;
        private Type Entity => _pairs[0];
        private Type Entities => _pairs[3];

        private readonly Random _random = new(seed);

        public IQueryable Build(int steps)
        {
            IQueryable q = Source();
            for (int i = 0; i < steps; i++) q = Step(q, steps - i);
            return _random.Next(4) == 0 ? q : Call(nameof(Queryable.Select), q, Lambda(q, x => New(_values[0], Value(x), New(_values[^1], Value(x), Value(x)))));
        }

        private IQueryable Source() => sources[_random.Next(sources.Length)];

        private T Pick<T>(IReadOnlyList<T> all) => all[_random.Next(all.Count)];

        private ParameterExpression Parameter(Type type) => Expression.Parameter(type, Pick(ParameterNames));

        private LambdaExpression Lambda(IQueryable over, Func<ParameterExpression, Expression> body)
        {
            ParameterExpression p = Parameter(over.ElementType);
            return Expression.Lambda(body(p), p);
        }

        private static NewExpression New(Type definition, Expression first, Expression second)
        {
            Type type = definition.MakeGenericType(first.Type, second.Type);
            ConstructorInfo constructor = type.GetConstructors()[0];
            MemberInfo[] members = [.. constructor.GetParameters().Select(p => type.GetProperty(p.Name))];
            return Expression.New(constructor, [first, second], members);
        }

        /// <summary>Every member path below a row: the values (int) or the rows and entities inside it.</summary>
        private static IEnumerable<Expression> Paths(Expression root, bool values)
        {
            foreach (PropertyInfo member in root.Type.GetProperties(BindingFlags.Public | BindingFlags.Instance))
            {
                if (member.Name == "EqualityContract") continue;
                MemberExpression path = Expression.Property(root, member);
                if (member.PropertyType == typeof(int))
                {
                    if (values) yield return path;
                }
                else
                {
                    if (!values) yield return path;
                    foreach (Expression inner in Paths(path, values)) yield return inner;
                }
            }
        }

        private Expression Path(Expression row) => Pick([.. Paths(row, values: true)]);

        private Expression Value(Expression row) => _random.Next(3) == 0
            ? Expression.Add(Path(row), Expression.Constant(_random.Next(3)))
            : Path(row);

        /// <summary>The row itself, or an entity in it.</summary>
        private Expression Whole(Expression row) => _random.Next(3) == 0 && Paths(row, values: false).ToList() is { Count: > 0 } inside ? Pick(inside) : row;

        private static IQueryable Call(string method, IQueryable source, params object[] rest)
        {
            Expression[] args = [source.Expression, .. rest.Select(r => r switch { IQueryable q => q.Expression, LambdaExpression l => l, _ => (Expression)r })];
            Type[] typeArguments = method switch
            {
                "Select" => [source.ElementType, ((LambdaExpression)rest[0]).ReturnType],
                "Join" or "LeftJoin" or "RightJoin" or "FullJoin" => [source.ElementType, ((IQueryable)rest[0]).ElementType, ((LambdaExpression)rest[1]).ReturnType, ((LambdaExpression)rest[3]).ReturnType],
                "GroupJoin" => [source.ElementType, ((IQueryable)rest[0]).ElementType, ((LambdaExpression)rest[1]).ReturnType, ((LambdaExpression)rest[3]).ReturnType],
                "SelectMany" => [source.ElementType, ((LambdaExpression)rest[1]).Parameters[1].Type, ((LambdaExpression)rest[1]).ReturnType],
                "GroupBy" => [source.ElementType, .. rest.Select(l => ((LambdaExpression)l).ReturnType)],
                _ => [source.ElementType],
            };
            return source.Provider.CreateQuery(Expression.Call(typeof(Queryable), method, typeArguments, args));
        }

        private static MethodCallExpression OverSequence(string method, Expression sequence, Type element, params LambdaExpression[] lambdas) =>
            Expression.Call(typeof(IQueryable).IsAssignableFrom(sequence.Type) ? typeof(Queryable) : typeof(Enumerable), method, [element], [sequence, .. lambdas]);

        private (LambdaExpression Left, LambdaExpression Right) Keys(IQueryable left, IQueryable right)
        {
            if (_random.Next(3) != 0) return (Lambda(left, Path), Lambda(right, Path));
            Type type = Pick(_values);
            return (Lambda(left, x => New(type, Path(x), Value(x))), Lambda(right, x => New(type, Value(x), Path(x))));
        }

        /// <summary>Another sequence to combine with: a source, taken a few steps itself.</summary>
        private IQueryable Other(int left)
        {
            IQueryable q = Source();
            for (int i = _random.Next(Math.Min(left, 3)); i > 0; i--) q = Step(q, 1);
            return q;
        }

        private LambdaExpression Let(IQueryable q, Type definition) => Lambda(q, x => definition.GetConstructors()[0].GetParameters()[0].Name is "x"
            ? New(definition, Whole(x), Value(x))
            : New(definition, Value(x), Whole(x)));

        private IQueryable Step(IQueryable q, int left)
        {
            int kind = _random.Next(left > 1 ? 16 : 8);
            string name = ((string[])["let", "let key", "values", "where", "distinct", "group", "concat", "union", "join", "left join", "cross join", "LeftJoin", "RightJoin", "FullJoin", "any", "sum"])[kind];
            switch (kind)
            {
                case 0: return Call("Select", q, Let(q, _pairs[_random.Next(3)]));
                case 1: return Call("Select", q, Lambda(q, x => New(Keyed, x, New(Pick(_values), Value(x), Value(x)))));
                case 2: return Call("Select", q, Lambda(q, x => New(Pick(_values), Value(x), Value(x))));
                case 3: return Call("Where", q, Lambda(q, x => Expression.GreaterThan(Path(x), Expression.Constant(1))));
                case 4: return Call("Distinct", q);
                case 5:
                {
                    LambdaExpression key = _random.Next(2) == 0 ? Lambda(q, Path) : Lambda(q, x => New(Pick(_values), Path(x), Value(x)));
                    // The rows themselves, an entity in them, or rows made for the group.
                    LambdaExpression element = _random.Next(4) switch
                    {
                        0 => Lambda(q, Whole),
                        1 => Let(q, _pairs[_random.Next(3)]),
                        2 => Lambda(q, x => New(_pairs[3 + _random.Next(2)], Whole(x), Whole(x))),
                        _ => null,
                    };
                    IQueryable groups = element is null ? Call("GroupBy", q, key) : Call("GroupBy", q, key, element);
                    Type elementType = element?.ReturnType ?? q.ElementType;
                    return Call("Select", groups, Lambda(groups, g =>
                    {
                        Expression k = Expression.Property(g, "Key");
                        ParameterExpression e = Parameter(elementType);
                        LambdaExpression summed = Expression.Lambda(Path(e), e);
                        return New(Pick(_values), k.Type == typeof(int) ? k : Path(k), Expression.Call(typeof(Enumerable), "Sum", [elementType], g, summed));
                    }));
                }
                case 6 or 7:
                {
                    Type definition = _pairs[_random.Next(3)];
                    bool isFirst = definition.GetConstructors()[0].GetParameters()[0].Name is "x";
                    LambdaExpression One() => Lambda(q, x => isFirst ? New(definition, x, Value(x)) : New(definition, Value(x), x));
                    return Call(kind == 6 ? "Concat" : "Union", Call("Select", q, One()), Call("Select", q, One()));
                }
                case 8:
                {
                    IQueryable other = Other(left);
                    (LambdaExpression l, LambdaExpression r) = Keys(q, other);
                    return Call("Join", q, other, l, r, PairOf(q.ElementType, other.ElementType));
                }
                case 9:
                {
                    IQueryable other = Other(left);
                    (LambdaExpression l, LambdaExpression r) = Keys(q, other);
                    Type many = typeof(IEnumerable<>).MakeGenericType(other.ElementType);
                    IQueryable grouped = Call("GroupJoin", q, other, l, r, PairOf(q.ElementType, many, Entities));
                    ParameterExpression t = Parameter(grouped.ElementType), row = Parameter(grouped.ElementType), y = Expression.Parameter(other.ElementType, "y2");
                    LambdaExpression found = Expression.Lambda(
                        typeof(Func<,>).MakeGenericType(grouped.ElementType, many),
                        Expression.Call(typeof(Enumerable), "DefaultIfEmpty", [other.ElementType], Expression.Property(t, "y")), t);
                    Expression value = Expression.Condition(Expression.ReferenceEqual(y, Expression.Constant(null, y.Type)), Expression.Constant(-1), Path(y));
                    return Call("SelectMany", grouped, found, Expression.Lambda(New(Entity, Expression.Property(row, "x"), value), row, y));
                }
                case 10:
                {
                    IQueryable other = Other(left);
                    ParameterExpression t = Parameter(q.ElementType);
                    if (_random.Next(2) == 0) return OverChosenRows(q, other, t, name);
                    LambdaExpression all = Expression.Lambda(typeof(Func<,>).MakeGenericType(q.ElementType, typeof(IEnumerable<>).MakeGenericType(other.ElementType)), other.Expression, t);
                    IQueryable pairs = Call("SelectMany", q, all, PairOf(q.ElementType, other.ElementType));
                    return Call("Where", pairs, Lambda(pairs, x => Expression.Equal(Path(x), Path(x))));
                }
                case 11 or 12:
                {
                    IQueryable other = Other(left);
                    (LambdaExpression l, LambdaExpression r) = Keys(q, other);
                    ParameterExpression x = Expression.Parameter(q.ElementType, "x"), y = Expression.Parameter(other.ElementType, "y");
                    (ParameterExpression kept, ParameterExpression missing) = kind == 11 ? (x, y) : (y, x);
                    Expression value = Expression.Condition(Expression.ReferenceEqual(missing, Expression.Constant(null, missing.Type)), Expression.Constant(-1), Path(missing));
                    return Call(name, q, other, l, r, Expression.Lambda(New(_pairs[_random.Next(2)], Whole(kept), value), x, y));
                }
                case 13:
                {
                    // Either side may be missing: only values come out, -1 for a side that is.
                    IQueryable other = Other(left);
                    (LambdaExpression l, LambdaExpression r) = Keys(q, other);
                    ParameterExpression x = Expression.Parameter(q.ElementType, "x"), y = Expression.Parameter(other.ElementType, "y");
                    Expression Or(ParameterExpression side) =>
                        Expression.Condition(Expression.ReferenceEqual(side, Expression.Constant(null, side.Type)), Expression.Constant(-1), Path(side));
                    return Call(name, q, other, l, r, Expression.Lambda(New(Pick(_values), Or(x), Or(y)), x, y),
                        Expression.Constant(null, typeof(IEqualityComparer<>).MakeGenericType(l.ReturnType)));
                }
                default:
                {
                    IQueryable other = Other(left);
                    ParameterExpression x = Parameter(q.ElementType);
                    // Inside, the row's own name may be taken; the parameters are still two.
                    LambdaExpression matches = Lambda(other, y => Matches(y, [x], 2));
                    if (_random.Next(2) == 0) return OverChosenRows(q, other, x, name);
                    if (kind == 14) return Call("Where", q, Expression.Lambda(OverSequence("Any", other.Expression, other.ElementType, matches), x));
                    Expression sum = OverSequence("Sum", OverSequence("Where", other.Expression, other.ElementType, matches), other.ElementType, Lambda(other, Path));
                    return Call("Select", q, Expression.Lambda(New(_pairs[_random.Next(2)], x, sum), x));
                }
            }
        }

        /// <summary>
        /// Any, a sum or the first value of rows the row around chooses, or each of them beside it, by a key or a range, then sorted and cut, made distinct,
        /// grouped, joined or added to.
        /// </summary>
        private IQueryable OverChosenRows(IQueryable q, IQueryable other, ParameterExpression x, string use)
        {
            Expression rows = Chosen(other);
            switch (_random.Next(6))
            {
                case 0:
                    rows = Over("Take", Sorted(rows), [Element(rows)], Expression.Constant(1 + _random.Next(3)));
                    break;
                case 1:
                    rows = Over("Distinct", Mapped(rows, Of(Element(rows), y => New(_values[0], Path(y), Path(y)))), [null]);
                    break;
                case 2:
                {
                    LambdaExpression key = Of(Element(rows), Path);
                    Type group = typeof(IGrouping<,>).MakeGenericType(typeof(int), Element(rows));
                    LambdaExpression summed = Of(Element(rows), Path);
                    Expression groups = Over("GroupBy", rows, [Element(rows), typeof(int)], key);
                    rows = Mapped(groups, Of(group, g => New(_values[0], Expression.Property(g, "Key"), OverSequence("Sum", g, Element(g), summed))));
                    break;
                }
                case 3:
                {
                    Expression right = _random.Next(2) == 0 ? Chosen(Other(1)) : Other(1).Expression;
                    LambdaExpression l = Of(Element(rows), Path), r = Of(Element(right), Path);
                    LambdaExpression pair = PairOf(Element(rows), Element(right), _pairs[3]);
                    rows = Over("Join", rows, [Element(rows), Element(right), typeof(int), pair.ReturnType], right, l, r, pair);
                    break;
                }
                case 4:
                {
                    Expression Values(Expression of) => Mapped(of, Of(Element(of), y => New(_values[0], Path(y), Path(y))));
                    rows = Over(_random.Next(2) == 0 ? "Concat" : "Union", Values(rows), [null], Values(_random.Next(2) == 0 ? Chosen(Other(1)) : Other(1).Expression));
                    break;
                }
            }
            if (use is "cross join")
            {
                LambdaExpression chosen = Expression.Lambda(typeof(Func<,>).MakeGenericType(q.ElementType, typeof(IEnumerable<>).MakeGenericType(Element(rows))), rows, x);
                return Call("SelectMany", q, chosen, PairOf(q.ElementType, Element(rows)));
            }
            if (use is "any") return Call("Where", q, Expression.Lambda(OverSequence("Any", rows, Element(rows), Of(Element(rows), y => Expression.GreaterThan(Path(y), Path(x)))), x));
            Expression value = _random.Next(3) == 0
                ? Over("FirstOrDefault", Mapped(Sorted(rows), Of(Element(rows), Path)), [null])
                : OverSequence("Sum", rows, Element(rows), Of(Element(rows), Path));
            return Call("Select", q, Expression.Lambda(New(_pairs[_random.Next(2)], x, value), x));

            static Type Element(Expression of) => of.Type.GetInterfaces().Prepend(of.Type).First(t => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(IEnumerable<>)).GetGenericArguments()[0];
            LambdaExpression Of(Type element, Func<ParameterExpression, Expression> body) { ParameterExpression p = Parameter(element); return Expression.Lambda(body(p), p); }
            // A type argument left out is the sequence's element.
            static Expression Over(string method, Expression of, Type[] types, params Expression[] rest) =>
                Expression.Call(typeof(IQueryable).IsAssignableFrom(of.Type) ? typeof(Queryable) : typeof(Enumerable), method, [.. types.Select(t => t ?? Element(of))], [of, .. rest]);
            Expression Mapped(Expression of, LambdaExpression selector) => Over("Select", of, [Element(of), selector.ReturnType], [selector]);
            Expression Chosen(IQueryable from) => OverSequence("Where", from.Expression, from.ElementType, Of(from.ElementType, y => _random.Next(2) == 0 ? Expression.Equal(Path(y), Path(x)) : Expression.GreaterThanOrEqual(Path(y), Path(x))));
            // By every value, so that rows left in any order among themselves are alike.
            Expression Sorted(Expression of)
            {
                ParameterExpression p = Parameter(Element(of));
                Expression[] keys = [.. Paths(p, values: true)];
                Expression sorted = Over("OrderBy", of, [p.Type, typeof(int)], [Expression.Lambda(keys[0], p)]);
                return keys.Skip(1).Aggregate(sorted, (o, k) => Over("ThenBy", o, [p.Type, typeof(int)], [Expression.Lambda(k, p)]));
            }
        }

        /// <summary>A row equal in a value to one around it, and for which another query has, or has no, such row in turn.</summary>
        private Expression Matches(ParameterExpression row, ParameterExpression[] around, int depth)
        {
            Expression equal = Expression.Equal(Path(row), Path(Pick(around)));
            if (depth == 0 || _random.Next(3) != 0) return equal;
            IQueryable other = Other(1);
            Expression any = OverSequence("Any", other.Expression, other.ElementType, Lambda(other, inner => Matches(inner, [.. around, row], depth - 1)));
            return Expression.AndAlso(equal, _random.Next(2) == 0 ? any : Expression.Not(any));
        }

        private LambdaExpression PairOf(Type left, Type right, Type definition = null)
        {
            ParameterExpression l = Expression.Parameter(left, "x"), r = Expression.Parameter(right, _random.Next(2) == 0 ? "y" : "g");
            definition ??= _pairs[3 + _random.Next(2)];
            return Expression.Lambda(New(definition, l, r), l, r);
        }
    }

    private static string[] Rows(IQueryable query) => [.. query.Cast<object>().AsEnumerable().Select(r => r.ToString()).Order(StringComparer.Ordinal)];

    /// <summary>
    /// Every one gives the rows LINQ to Objects does. More than the suite runs: <c>LINQ_NAME_SEEDS=20000</c> (ten minutes).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the same queries with names that do not clash: what fails here too is no matter of names
    public void Queries_whose_names_clash_give_the_rows_of_linq_to_objects(bool isDistinct)
    {
        if (!int.TryParse(Environment.GetEnvironmentVariable("LINQ_NAME_SEEDS"), out int seeds)) seeds = isDistinct ? 300 : 1500;
        using var one = DataFrame.From<ClashRow>(Sources[0]);
        using var two = DataFrame.From<ClashRow>(Sources[1]);
        using var three = DataFrame.From<ClashRow>(Sources[2]);
        IQueryable<ClashRow>[] frames = [one.AsQueryable<ClashRow>(), two.AsQueryable<ClashRow>(), three.AsQueryable<ClashRow>()], memory = [.. Sources.Select(s => s.AsQueryable())];

        List<string> failures = [];
        for (int seed = 0; seed < seeds; seed++)
        {
            int steps = 1 + seed % 4;
            IQueryable inMemory = new Generator(seed, memory, isDistinct).Build(steps);
            string[] expected = Rows(inMemory);
            IQueryable overFrames = new Generator(seed, frames, isDistinct).Build(steps);
            string failure;
            try
            {
                string[] found = Rows(overFrames);
                if (expected.SequenceEqual(found)) continue;
                failure = $"{expected.Length} rows, found {found.Length}; {expected.Except(found).FirstOrDefault()} / {found.Except(expected).FirstOrDefault()}";
            }
            catch (PolarsPushdownException)
            {
                string plan = LinqExtensions.Explain((dynamic)overFrames);
                failure = plan.Split('\n').FirstOrDefault(l => l.Contains("reason")) ?? "refused";
            }
            catch (Exception e)
            {
                failure = $"{e.GetBaseException().GetType().Name} {e.GetBaseException().Message}";
            }
            failures.Add($"seed {seed}: {failure.Split('\n')[0]}\n  {inMemory.Expression}");
        }

        // The shortest first: it says the most.
        Assert.True(failures.Count == 0, $"{failures.Count} of {seeds} queries\n{string.Join("\n", failures.OrderBy(f => f.Length).Take(5))}");
    }

    private sealed record Quote(string Symbol, int Time, double Price);

    /// <summary>Key selectors of an as-of join that name their parameters each its own way: the by-keys were dropped.</summary>
    [Fact]
    public void An_as_of_join_compares_its_by_keys_whatever_their_parameters_are_called()
    {
        using var trades = DataFrame.From<Quote>([new("a", 10, 0), new("b", 20, 0)]);
        using var quotes = DataFrame.From<Quote>([new("a", 5, 1), new("b", 8, 2), new("a", 19, 3)]);

        double[] prices =
        [
            .. trades.AsQueryable<Quote>().JoinAsOf(quotes.AsQueryable<Quote>(), t => t.Time, q => q.Time, left => left.Symbol, right => right.Symbol, (t, q) => new { t.Time, q.Price })
                .OrderBy(r => r.Time).Select(r => r.Price),
        ];

        Assert.Equal([1, 2], prices);
    }

    [Fact]
    public void A_lambda_inside_may_name_its_parameter_as_the_one_around()
    {
        using var df = DataFrame.From<ClashRow>(Sources[0]);

        Same(q => q.GroupBy(x => x.A).Select(x => new { x.Key, Sum = x.Sum(x => x.B), Count = x.Count(x => x.C > 2) }).OrderBy(x => x.Key));
        Same(q => q.OrderBy(x => x.B).Select(x => new { x.B, Same = q.Where(y => y.A == x.A).Sum(x => x.C) }));
        Same(q => from x in q join y in q on x.A equals y.B let x2 = x.B + y.A group x2 by x.C into x orderby x.Key select new { x.Key, Sum = x.Sum() });

        void Same<T>(Func<IQueryable<ClashRow>, IQueryable<T>> query) =>
            Assert.Equal(query(Sources[0].AsQueryable()).ToArray(), query(df.AsQueryable<ClashRow>()).ToArray());
    }
}
