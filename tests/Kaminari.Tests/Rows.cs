namespace Kaminari.Tests;

public sealed record Order(int Id, int Customer, string? Item, double Price, int Quantity, long? Units, decimal Amount, DateOnly Day, DateTime At, bool Paid, string Region);

public sealed record Customer(int Id, string Name, string? City, int? Age);

public sealed record Line(int Id, double Total);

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
