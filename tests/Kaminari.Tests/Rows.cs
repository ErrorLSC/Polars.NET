namespace Kaminari.Tests;

public sealed record Order(int Id, int Customer, string? Item, double Price, int Quantity, long? Units, decimal Amount, DateOnly Day, DateTime At, bool Paid, string Region);

public sealed record Customer(int Id, string Name, string? City, int? Age);

public sealed record Line(int Id, double Total);

/// <summary>A row with lists: whole numbers (never null, at times empty), texts with nulls among them, numbers with nulls among them or no list at all, amounts.</summary>
public sealed record Basket(int Id, int[] Counts, string?[] Names, double?[]? Scores, long[] Units, decimal[] Amounts);

/// <summary>The rows the queries read: the same in every run.</summary>
internal static class Rows
{
    private static readonly string[] Items = ["apple", "bread", "cheese", "dates", "eggs", "flour", "grapes"];
    private static readonly string[] Regions = ["north", "south", "east", "west", "middle"];
    // (A city named as an item is: a join of the two by those names has rows.)
    private static readonly string[] Cities = ["oslo", "lima", "cairo", "quito", "bread"];

    public static readonly Order[] Orders = [.. Enumerable.Range(0, 500).Select(Order)];

    public static readonly Customer[] Customers =
        [.. Enumerable.Range(0, 40).Select(static i => new Customer(i, $"name{i:00}", i % 7 == 0 ? null : Cities[i % Cities.Length], i % 5 == 0 ? null : 20 + i * 3 % 50))];

    public static readonly Basket[] Baskets = [.. Enumerable.Range(0, 300).Select(Basket)];

    // Lists of 0 to 6 items; quarters and two places, as the orders' prices and amounts.
    private static Basket Basket(int i)
    {
        Random random = new(1000 + i);
        T[] Some<T>(Func<T> item) => [.. Enumerable.Range(0, random.Next(7)).Select(_ => item())];
        return new(
            i,
            Some(() => random.Next(-20, 20)),
            Some(() => random.Next(5) == 0 ? null : Items[random.Next(Items.Length)]),
            random.Next(6) == 0 ? null : Some(() => random.Next(4) == 0 ? (double?)null : random.Next(-40, 40) * 0.25),
            Some(() => random.NextInt64(-1_000_000_000_000, 1_000_000_000_000)),
            Some(() => random.Next(1, 100_000) / 100m));
    }

    // Some customers have no order (those whose number is 4 more than a multiple of 9), and some orders no customer (40 and up).
    // Prices are quarters and amounts have two places: sums and products of them are exact, whoever adds them in whatever order.
    private static Order Order(int i)
    {
        Random random = new(i);
        int customer = random.Next(50), quantity;
        return new(
            i,
            customer % 9 == 4 ? customer + 1 : customer,
            random.Next(9) == 0 ? null : Items[random.Next(Items.Length)],
            random.Next(1, 400) * 0.25,
            quantity = random.Next(1, 10),
            // (Every sixth a hundred times the quantity.)
            random.Next(4) == 0 ? null : i % 6 == 0 ? quantity * 100 : random.Next(1000),
            random.Next(1, 100_000) / 100m,
            new DateOnly(2023, 1, 1).AddDays(random.Next(900)),
            new DateTime(2023, 1, 1).AddMinutes(random.Next(900 * 24 * 60)),
            random.Next(3) != 0,
            Regions[random.Next(Regions.Length)]);
    }
}
