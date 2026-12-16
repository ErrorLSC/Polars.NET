using Polars.CSharp.Linq;
using static Polars.CSharp.Tests.LinqNullRowTests;

namespace Polars.CSharp.Tests;

/// <summary>
/// Keys of the By operators, whole entities of a second sequence, and the orders and types of elements, compared with LINQ
/// to Objects.
/// </summary>
public class LinqKeysAndEntitiesTests
{
    private static readonly NrRow Given = new(-1, -2, -3, "given", 5);

    private static readonly NrRow[] More = [Given, new(20, 3, 3, "n", 1)];

    [Fact]
    public void A_Key_Inside_A_Nested_Row()
    {
        AssertSame((q, r) => (from x in q from y in r select new { x, y }).DistinctBy(p => p.y.Id));
        AssertSame((q, r) => (from x in q from y in r select new { x, y }).DistinctBy(p => new { p.y.Name, p.x.Key }).Select(p => p.x.Id * 10 + p.y.Id));
        AssertSame((q, r) => (from x in q from y in r select new { x, y }).DistinctBy(p => p.y).Select(p => p.x.Id * 10 + p.y.Id));
        AssertSame((q, r) => (from x in q from y in r select new { x, y }).DistinctBy(p => p.y.Id).Count());
        AssertSame((q, _) => q.Select(x => new { A = x, B = x.V }).DistinctBy(p => p.A.Key).Select(p => p.A.Id));
        AssertSame((q, r) => (from x in q from y in r select new { x, y }).UnionBy(from x in q from y in r select new { x, y }, p => p.y.Id).Select(p => p.x.Id * 10 + p.y.Id));
        AssertSame((q, r) => (from x in q from y in r select new { x, y }).ExceptBy(new[] { 1, 2 }, p => p.y.Id).Select(p => p.x.Id * 10 + p.y.Id));
        AssertSame((q, r) => (from x in q from y in r select new { x, y }).IntersectBy(new[] { 1, 2 }, p => p.y.Id).Select(p => p.x.Id * 10 + p.y.Id));
    }

    [Fact]
    public void Computed_Keys()
    {
        AssertSame((q, _) => q.DistinctBy(x => x.V % 2));
        AssertSame((q, _) => q.DistinctBy(x => x.Name.ToUpper()));
        AssertSame((q, _) => q.DistinctBy(x => new { A = x.V % 3, x.Key }));
        AssertSame((q, _) => q.DistinctBy(x => ValueTuple.Create(x.Key, x.Name)));
        AssertSame((q, _) => q.DistinctBy(x => x.Opt));
        AssertSame((q, _) => q.DistinctBy(x => x.Opt == null));
        AssertSame((q, _) => q.DistinctBy(x => (byte)x.V));
        AssertSame((q, _) => q.DistinctBy(_ => 1));
        AssertSame((q, _) => q.Concat(q).DistinctBy(x => x));
        AssertSame((q, _) => q.Select(x => x.V).DistinctBy(x => x % 2));
        AssertSame((q, _) => q.Select(x => x.Name).DistinctBy(x => x.Length));
        AssertSame((q, _) => q.UnionBy(More, x => x.V % 2));
        AssertSame((q, _) => q.ExceptBy(new[] { 0 }, x => x.V % 2));
        AssertSame((q, _) => q.IntersectBy(new[] { 0 }, x => x.V % 2));
        // The column of a computed key is gone for the steps after it.
        AssertSame((q, _) => q.ExceptBy(new[] { 0 }, x => x.V % 2).Concat(q));
        AssertSame((q, _) => q.ExceptBy(new[] { new { Key = 3, Name = "a" } }, x => new { x.Key, x.Name }));
        AssertSame((q, r) => q.IntersectBy(r.Select(y => new { Key = y.Id, y.Name }), x => new { x.Key, x.Name }));
    }

    [Fact]
    public void A_Whole_Entity_Of_The_Other_Side()
    {
        AssertSame((q, r) => q.Take(3).Zip(from x in q from y in r select new { x, y }, (_, p) => p.x));
        AssertSame((q, r) => q.Take(3).Zip(from x in q from y in r select new { x, y }, (_, p) => p.y));
        AssertSame((q, r) => r.Join(from x in q join y in r on x.Id equals y.Id select new { x, y }, a => a.Id, p => p.y.Id, (_, p) => p.x));
        AssertSame((q, r) => from a in r from p in (from x in q join y in r on x.Id equals y.Id select new { x, y }) select p.y);
        AssertSame((q, r) => from a in r from p in (from x in q join y in r on x.Id equals y.Id select new { x, y }) where p.y.Id == a.Id select p.x);
        AssertSame((q, r) => r.LeftJoin(from x in q join y in r on x.Id equals y.Id where x.Id > 1 select new { x, y }, a => a.Id, p => p.y.Id, (_, p) => p == null ? null : p.y));
    }

    [Fact]
    public void Whole_Entities_As_Keys_Of_ExceptBy_And_IntersectBy()
    {
        // Joined rows whose entity may be missing: a missing one is a key of its own (one row of it kept by ExceptBy,
        // none by IntersectBy, the keys having no missing one).
        AssertSame((q, r) => (from x in q join y in r on x.Key equals y.Id into ys from y in ys.DefaultIfEmpty() select new { x, y }).ExceptBy(r.Where(o => o.Name != "a"), p => p.y).Select(p => p.x.Id));
        AssertSame((q, r) => (from x in q join y in r on x.Key equals y.Id into ys from y in ys.DefaultIfEmpty() select new { x, y }).IntersectBy(r.Where(o => o.Name != "c"), p => p.y).Select(p => p.x.Id));
        AssertSame((q, r) => (from x in q join y in r on x.Key equals y.Id select new { x, y }).ExceptBy(r.Where(o => o.Id == 1), p => p.y).Select(p => new { p.x.Id, p.y }));
        // The element itself.
        AssertSame((_, r) => r.ExceptBy(r.Where(o => o.Id > 1), o => o));
        AssertSame((_, r) => r.Concat(r).IntersectBy(r.Where(o => o.Id != 2), o => o));
    }

    [Fact]
    public void A_Count_In_A_Record_Inside_Another_Is_Its_Member_Type()
    {
        // The engine counts in a type of its own; a record of it beside one built of int members is no row of the same type.
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new KeyCount(g.Key, g.Count())).Select(c => new CountHolder(0, c)).Except(q.Select(x => new CountHolder(0, new KeyCount(x.Key, x.Key)))));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new KeyCount(g.Key, g.Count())).Select(c => new CountHolder(0, c)).Intersect(q.Select(x => new CountHolder(0, new KeyCount(x.Key, x.Id % 4)))));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new KeyCount(g.Key, g.Count())).Select(c => new CountHolder(c.N, c)).Union(q.Select(x => new CountHolder(1, new KeyCount(x.Key, 1)))));
    }

    [Fact]
    public void An_Entity_A_Record_Of_The_Other_Side_Holds_Is_That_Side_s()
    {
        // The other side's element holds an entity of this side's type, read whole beside a member of the result named as it
        // (`Row = a`): the record's entity, not this side's row.
        AssertSame((q, _) => q.Join(q.Select(x => new HeldRow(x, null)), a => a.Id, h => h.Row.Id + 1, (a, h) => new { Row = a, Held = h.Row }));
        AssertSame((q, _) => q.Zip(q.Skip(1).Select(x => new HeldRow(x, null)), (a, h) => new { Row = a, Held = h.Row }));
        AssertSame((q, _) => from a in q.Take(2) from h in q.Select(x => new HeldRow(x, null)) select new { Row = a, Held = h.Row });
        AssertSame((q, r) => q.Join(from x in q join y in r on x.Key equals y.Id select new HeldRow(x, y), a => a.Id, h => h.Row.Id, (a, h) => new { Row = a, Held = h.Row, h.Other }));
    }

    // Every member may be null, and the first by name is null in rows that match.
    private static readonly LooseRow[] Loose = [new(null, 3), new("x", 1), new(null, 9)];

    // A row whose members are all null: there, unlike a missing one.
    private static readonly LooseRow[] Looser = [new(null, null), new("x", 1), new(null, 9)];

    private static void AssertSameLoose<T>(Func<IQueryable<NrRow>, IQueryable<LooseRow>, T> query) => AssertSameOver(Loose, query);

    private static void AssertSameOver<T>(LooseRow[] data, Func<IQueryable<NrRow>, IQueryable<LooseRow>, T> query)
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        using var loose = DataFrame.From<LooseRow>(data);
        Assert.Equal(Text(query(Rows.AsQueryable(), data.AsQueryable())), Text(query(rows.AsQueryable<NrRow>(), loose.AsQueryable<LooseRow>())));
    }

    [Fact]
    public void A_Matched_Entity_Whose_Members_Are_All_Null_Is_There()
    {
        // Matched by a key the engine does not need a member for (computed, constant, a lateral's condition), or kept
        // unmatched by a full join: the side's presence marker tells it from a missing one.
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x.Id, Has = y != null, Y = y }));
        AssertSameOver(Looser, (q, p) => q.Take(2).LeftJoin(p, x => 1, y => 1, (x, y) => new { x.Id, Has = y != null }));
        AssertSameOver(Looser, (q, p) => from x in q join y in p on (int?)x.Key equals (y.Key ?? 3) into ys from y in ys.DefaultIfEmpty() select new { x.Id, Y = y == null ? "none" : y.Aa ?? "-" });
        AssertSameOver(Looser, (q, p) => p.FullJoin(q, y => y.Key, x => (int?)x.Key, (y, x) => new { HasY = y != null, HasX = x != null, Y = y }));
        AssertSameOver(Looser, (q, p) => from x in q from y in p.Where(y => y.Key == null || y.Key == x.Key).Take(1).DefaultIfEmpty() select new { x.Id, Has = y != null });
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).GroupBy(t => t.y).Select(g => new { g.Key, N = g.Count() }));
    }

    [Fact]
    public void A_Missing_Entity_Whose_Members_May_All_Be_Null_Is_Told_By_All_Of_Them()
    {
        // One member's column, null in an entity that is there, is no test of the entity.
        AssertSameLoose((q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key, (x, y) => new { x.Id, Has = y != null }));
        AssertSameLoose((q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key, (x, y) => new { x.Id, Y = y == null ? null : y }));
        AssertSameLoose((q, p) => p.FullJoin(q, y => y.Key, x => (int?)x.Key, (y, x) => new { HasY = y != null, HasX = x != null }));
        AssertSameLoose((q, p) => from x in q join y in p on (int?)x.Key equals y.Key into ys from y in ys.DefaultIfEmpty()
                                  join z in p on (int?)x.Key equals z.Key into zs from z in zs.DefaultIfEmpty()
                                  select new { x.Id, Y = y != null, Z = z != null });
        AssertSameLoose((q, p) => from x in q join y in p on (int?)x.Key equals y.Key into ys from y in ys.DefaultIfEmpty() where y != null select x.Id);
        // A record of entities, one of them always null: the other holds a value where the record is there.
        AssertSame((q, _) => q.LeftJoin(q.Select(x => new HeldRow(x, null)), a => a.Key, h => h.Row.Id, (a, h) => new { a.Id, Held = h == null ? null : h.Row }));
    }

    [Fact]
    public void The_Element_Whose_Members_May_All_Be_Null_Is_There_Where_It_Matched()
    {
        // The query's elements are such an entity (a side of the join read back whole): a matched row whose members are all
        // null is an object of nulls, a missing one null, through the steps after it and in its frame.
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).OrderBy(t => t.x.Id).Select(t => t.y).Take(3));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new HeldLoose(x, y)).Select(h => h.Other));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Where(y => y != null));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Select(y => y == null));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Count(y => y == null));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Distinct().Count());
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).OrderBy(t => t.x.Id).Select(t => t.y).First() != null);
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Select(y => new { y }));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).GroupBy(y => y == null).Select(g => g.ToList()));
        AssertSameOver(Looser, (q, p) => p.FullJoin(q, y => y.Key ?? 3, x => (int?)x.Key, (y, x) => y));
        AssertSameOver(Looser, (q, p) => from x in q from y in p.Where(y => y.Key == null || y.Key == x.Key).Take(1).DefaultIfEmpty() select y);
        // Beside rows that are all there, which the presence of the others does not make missing.
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Concat(p));
        AssertSameOver(Looser, (q, p) => p.Union(q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y)));
        AssertSameOver(Looser, (q, p) => p.Where(y => y.Key == null).DefaultIfEmpty().Select(y => y == null));
        AssertSameOver(Looser, (q, p) => p.Where(y => y.Key == 42).DefaultIfEmpty().Select(y => y == null));
        AssertSame((q, _) => q.Select(x => (NrOther)null));
        // A choice of such entities as the element: the chosen one, there where its members are all null.
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).Select(t => t.y == null ? null : t.y));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).Select(t => t.x.Id > 1 ? t.y : new LooseRow(null, null)));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).Select(t => t.y ?? new LooseRow("none", null)).Select(y => y.Aa));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).Select(t => t.x.Id > 1 ? new { A = t.y == null ? null : t.y.Aa } : null).Select(a => a == null));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Append(new LooseRow("z", 1)).Select(y => y == null));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Prepend(new LooseRow(null, null)));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).Where(y => y != null && y.Key == 42).DefaultIfEmpty(new LooseRow("d", 0)).Select(y => y == null));
        // Rows that carry their presence, joined where they may be missing: missing where either marker is null.
        AssertSameOver(Looser, (q, p) => q.Take(2).LeftJoin(q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y), x => 1, y => 1, (x, y) => y));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).FullJoin(q.Take(1), y => y == null ? 0 : (y.Key ?? 3), x => x.Key, (y, x) => y));
        // Held whole by another step: a key of IntersectBy, the element a group or a subquery picks.
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x.Id, y }).IntersectBy(q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y), t => t.y).Select(t => t.Id));
        AssertSameOver(Looser, (q, p) => q.LeftJoin(p, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).GroupBy(y => 1).Select(g => g.First()));
        AssertSameOver(Looser, (q, p) => q.Select(x => new { x.Id, N = q.LeftJoin(p, z => (int?)z.Key, y => y.Key ?? 3, (z, y) => new { z, y }).Where(t => t.z.Id == x.Id).Select(t => t.y).FirstOrDefault() == null }));
        // A subquery's first element that is missing is null though a row holds it, an entity with a member that tells it too.
        AssertSame((q, r) => q.Select(x => new { x.Id, N = q.LeftJoin(r, z => z.Key, y => y.Id, (z, y) => new { z, y }).Where(t => t.z.Id == x.Id).Select(t => t.y).FirstOrDefault() == null }));
        AssertSame((q, r) => q.Select(x => new { x.Id, F = q.LeftJoin(r, z => z.Key, y => y.Id, (z, y) => new { z, y }).Where(t => t.z.Id == x.Id).Select(t => t.y).FirstOrDefault() }));

        using var rows = DataFrame.From<NrRow>(Rows);
        using var looser = DataFrame.From<LooseRow>(Looser);
        using var frame = rows.AsQueryable<NrRow>().LeftJoin(looser.AsQueryable<LooseRow>(), x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).ToDataFrame();
        Assert.Equal(["Aa", "Key"], frame.ColumnNames);

        // A lookup's groups are read from the rows, which say where an element is missing.
        var lookup = rows.AsQueryable<NrRow>().LeftJoin(looser.AsQueryable<LooseRow>(), x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).ToLookup(y => y == null);
        var expected = Rows.LeftJoin(Looser, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => y).ToLookup(y => y == null);
        Assert.Equal(Text(expected[true].ToList()), Text(lookup[true].ToList()));
        Assert.Equal(Text(expected[false].ToList()), Text(lookup[false].ToList()));

        // An entity of the row as the element: its members, and null where it is missing.
        var held = rows.AsQueryable<NrRow>().LeftJoin(looser.AsQueryable<LooseRow>(), x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).ToLookup(t => t.x.Id, t => t.y);
        var heldExpected = Rows.LeftJoin(Looser, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).ToLookup(t => t.x.Id, t => t.y);
        Assert.Equal(Text(heldExpected.OrderBy(g => g.Key).Select(g => g.ToList()).ToList()), Text(held.OrderBy(g => g.Key).Select(g => g.ToList()).ToList()));
        using var others = DataFrame.From<NrOther>([new(1, "c"), new(3, "zz")]);
        var told = rows.AsQueryable<NrRow>().LeftJoin(others.AsQueryable<NrOther>(), x => x.Key, o => o.Id, (x, o) => new { x, o }).ToLookup(t => t.x.Id, t => t.o);
        Assert.Equal("[[~3] [null] [~3] [null] [null] [~3] [~1]]", Text(told.OrderBy(g => g.Key).Select(g => g.ToList()).ToList()));

        // An entity of the row as the key: the missing one (null) is a group apart from the one whose members are all null.
        var byEntity = rows.AsQueryable<NrRow>().LeftJoin(looser.AsQueryable<LooseRow>(), x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).ToLookup(t => t.y, t => t.x.Id);
        var byEntityExpected = Rows.LeftJoin(Looser, x => (int?)x.Key, y => y.Key ?? 3, (x, y) => new { x, y }).ToLookup(t => t.y, t => t.x.Id);
        Assert.Equal(Groups(byEntityExpected), Groups(byEntity));
        Assert.Equal(Groups(Looser.ToLookup(y => y)), Groups(looser.AsQueryable<LooseRow>().ToLookup(y => y)));

        static string Groups<TKey, TElement>(ILookup<TKey, TElement> lookup) =>
            string.Join(" | ", lookup.Select(g => $"{Text(g.Key)}: {Text(g.ToList())}").Order(StringComparer.Ordinal));
    }

    [Fact]
    public void A_Missing_Entity_Zipped_Or_Paired_Stays_Missing()
    {
        // Each operand's entity may be missing (the left join has no other for some rows): it is null in the pair, not an
        // object of nulls, whichever operand it is and however the pair reads it.
        AssertSame((q, r) => q.Zip(q.LeftJoin(r, x => x.Key, y => y.Id, (x, y) => new HeldRow(x, y)).Select(h => h.Other), (x, o) => new { x.Id, o }));
        AssertSame((q, r) => q.Zip(q.LeftJoin(r, x => x.Key, y => y.Id, (x, y) => new HeldRow(x, y)).Select(h => h.Other), (x, o) => new { x.Id, o }).Where(p => p.o != null).Select(p => p.Id));
        AssertSame((q, r) => q.LeftJoin(r, x => x.Key, y => y.Id, (x, y) => new HeldRow(x, y)).Select(h => h.Other).Zip(q, (o, x) => new { x.Id, o }));
        AssertSame((q, r) => q.LeftJoin(r, x => x.Key, y => y.Id, (x, y) => y).Zip(q.LeftJoin(r, x => x.V, y => y.Id, (x, y) => y)));
        AssertSame((q, r) => q.LeftJoin(r, x => x.Key, y => y.Id, (x, y) => new HeldRow(x, y)).Select(h => h.Other).Zip(q.Select(x => x.Opt).Where(v => v != null), q.Select(x => x.V)));
        AssertSame((q, r) => q.Select(x => x.Id).Zip(q.LeftJoin(r, x => x.Key, y => y.Id, (x, y) => new HeldRow(x, y)).Select(h => h.Other)).Count(t => t.Second != null));
        AssertSame((q, r) => from x in q.Take(2) from o in q.LeftJoin(r, x => x.Key, y => y.Id, (x, y) => new HeldRow(x, y)).Select(h => h.Other) select new { x.Id, o });
        AssertSame((q, _) => q.Zip(q.Select(x => (NrOther)null), (x, o) => new { x.Id, o }));
    }

    [Fact]
    public void Steps_Over_Values_Of_Columns_Named_Differently()
    {
        AssertSame((q, r) => q.Select(x => x.V).Concat(r.Select(y => y.Id)).Where(v => v > 2));
        AssertSame((q, r) => q.Select(x => x.V).Union(r.Select(y => y.Id)).Where(v => v > 2));
        AssertSame((q, _) => q.Select(x => x.V).Append(3).Where(v => v > 2));
        AssertSame((q, _) => q.Select(x => x.V).Prepend(3).Where(v => v > 2));
        AssertSame((q, _) => q.Select(x => x.Name).Append("w").Where(v => v != "a"));
        AssertSame((q, r) => q.Select(x => x.V).Concat(r.Select(y => y.Id)).Where(v => v > 2).Sum());
    }

    [Fact]
    public void OfType_Drops_Nulls()
    {
        AssertSame((q, _) => q.Select(x => x.Opt).OfType<int>());
        AssertSame((q, _) => q.Select(x => x.Opt).OfType<int?>());
        AssertSame((q, _) => q.Select(x => x.Opt).OfType<object>());
        AssertSame((q, _) => q.Select(x => x.Opt).OfType<int>().Count());
        AssertSame((q, _) => q.Select(x => x.Opt).OfType<int>().Where(v => v > 1).Select(v => v + 1));
        AssertSame((q, _) => q.Select(x => x.V).OfType<object>());
        AssertSame((q, _) => q.Select(x => x.V).OfType<long>());
        AssertSame((q, _) => q.Select(x => x.Opt == null ? null : x.Name).OfType<string>());
        AssertSame((q, _) => q.OfType<NrRow>().Take(2));
        AssertSame((q, r) => q.LeftJoin(r, x => x.Id, y => y.Id, (_, y) => y).OfType<NrOther>());
        AssertSame((q, r) => q.LeftJoin(r, x => x.Id, y => y.Id, (_, y) => y).OfType<NrOther>().Count());
    }

    [Fact]
    public void Tuples_Are_Ordered_By_All_Their_Members()
    {
        AssertSame((q, _) => q.Select(x => ValueTuple.Create(x.Key, x.V)).Order());
        AssertSame((q, _) => q.Select(x => ValueTuple.Create(x.Opt, x.V)).Order());
        AssertSame((q, _) => q.Select(x => ValueTuple.Create(x.Opt, x.V)).OrderDescending());
        AssertSame((q, _) => q.Select(x => Tuple.Create(x.Key, x.Name, x.V)).Order());
        AssertSame((q, _) => q.OrderBy(x => ValueTuple.Create(x.Key, x.V)));
        AssertSame((q, _) => q.OrderByDescending(x => ValueTuple.Create(x.Opt, x.V)));
        AssertSame((q, _) => q.OrderBy(x => x.Name).ThenByDescending(x => ValueTuple.Create(x.Key, x.V)));
        AssertSame((q, _) => q.GroupBy(x => x.Key).OrderBy(g => ValueTuple.Create(g.Count(), g.Key)).Select(g => g.Key));
    }
}

public record KeyCount(int Key, int N);

public record CountHolder(int Id, KeyCount Count);

public record HeldRow(NrRow Row, NrOther Other);

public record LooseRow(string Aa, int? Key);

public record HeldLoose(NrRow Row, LooseRow Other);
