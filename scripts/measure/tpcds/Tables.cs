using System.Collections.Concurrent;
using Kaminari;

// (The queries of the tests name these.)
namespace Polars.CSharp
{
    public enum RankMethod : byte { Average, Min, Max, Dense, Ordinal, Random }
    public enum NullBehavior : byte { Ignore, Drop }
    public enum InterpolationMethod : byte { Linear, Nearest }
    public enum QuantileMethod : byte { Nearest, Higher, Lower, Midpoint, Linear, Equiprobable }
}

namespace Polars.Tpcds
{
    /// <summary>The tables as files of this engine, each opened once.</summary>
    public static class TpcdsData
    {
        public static string DataDir { get; } = Environment.GetEnvironmentVariable("TPCDS_DATA")!;

        private static readonly ConcurrentDictionary<string, object> s_tables = new();

        private static IQueryable<T> Table<T>(string name) => (IQueryable<T>)s_tables.GetOrAdd(name, static name => Query.ScanParquet<T>(Path.Combine(DataDir, name + ".parquet")));

        public static string CallCenterPath => Path.Combine(DataDir, "call_center.parquet");
        public static IQueryable<CallCenter> CallCenterQuery() => Table<CallCenter>("call_center");
        public static string CatalogPagePath => Path.Combine(DataDir, "catalog_page.parquet");
        public static IQueryable<CatalogPage> CatalogPageQuery() => Table<CatalogPage>("catalog_page");
        public static string CatalogReturnsPath => Path.Combine(DataDir, "catalog_returns.parquet");
        public static IQueryable<CatalogReturns> CatalogReturnsQuery() => Table<CatalogReturns>("catalog_returns");
        public static string CatalogSalesPath => Path.Combine(DataDir, "catalog_sales.parquet");
        public static IQueryable<CatalogSales> CatalogSalesQuery() => Table<CatalogSales>("catalog_sales");
        public static string CustomerPath => Path.Combine(DataDir, "customer.parquet");
        public static IQueryable<Customer> CustomerQuery() => Table<Customer>("customer");
        public static string CustomerAddressPath => Path.Combine(DataDir, "customer_address.parquet");
        public static IQueryable<CustomerAddress> CustomerAddressQuery() => Table<CustomerAddress>("customer_address");
        public static string CustomerDemographicsPath => Path.Combine(DataDir, "customer_demographics.parquet");
        public static IQueryable<CustomerDemographics> CustomerDemographicsQuery() => Table<CustomerDemographics>("customer_demographics");
        public static string DateDimPath => Path.Combine(DataDir, "date_dim.parquet");
        public static IQueryable<DateDim> DateDimQuery() => Table<DateDim>("date_dim");
        public static string HouseholdDemographicsPath => Path.Combine(DataDir, "household_demographics.parquet");
        public static IQueryable<HouseholdDemographics> HouseholdDemographicsQuery() => Table<HouseholdDemographics>("household_demographics");
        public static string IncomeBandPath => Path.Combine(DataDir, "income_band.parquet");
        public static IQueryable<IncomeBand> IncomeBandQuery() => Table<IncomeBand>("income_band");
        public static string InventoryPath => Path.Combine(DataDir, "inventory.parquet");
        public static IQueryable<Inventory> InventoryQuery() => Table<Inventory>("inventory");
        public static string ItemPath => Path.Combine(DataDir, "item.parquet");
        public static IQueryable<Item> ItemQuery() => Table<Item>("item");
        public static string PromotionPath => Path.Combine(DataDir, "promotion.parquet");
        public static IQueryable<Promotion> PromotionQuery() => Table<Promotion>("promotion");
        public static string ReasonPath => Path.Combine(DataDir, "reason.parquet");
        public static IQueryable<Reason> ReasonQuery() => Table<Reason>("reason");
        public static string ShipModePath => Path.Combine(DataDir, "ship_mode.parquet");
        public static IQueryable<ShipMode> ShipModeQuery() => Table<ShipMode>("ship_mode");
        public static string StorePath => Path.Combine(DataDir, "store.parquet");
        public static IQueryable<Store> StoreQuery() => Table<Store>("store");
        public static string StoreReturnsPath => Path.Combine(DataDir, "store_returns.parquet");
        public static IQueryable<StoreReturns> StoreReturnsQuery() => Table<StoreReturns>("store_returns");
        public static string StoreSalesPath => Path.Combine(DataDir, "store_sales.parquet");
        public static IQueryable<StoreSales> StoreSalesQuery() => Table<StoreSales>("store_sales");
        public static string TimeDimPath => Path.Combine(DataDir, "time_dim.parquet");
        public static IQueryable<TimeDim> TimeDimQuery() => Table<TimeDim>("time_dim");
        public static string WarehousePath => Path.Combine(DataDir, "warehouse.parquet");
        public static IQueryable<Warehouse> WarehouseQuery() => Table<Warehouse>("warehouse");
        public static string WebPagePath => Path.Combine(DataDir, "web_page.parquet");
        public static IQueryable<WebPage> WebPageQuery() => Table<WebPage>("web_page");
        public static string WebReturnsPath => Path.Combine(DataDir, "web_returns.parquet");
        public static IQueryable<WebReturns> WebReturnsQuery() => Table<WebReturns>("web_returns");
        public static string WebSalesPath => Path.Combine(DataDir, "web_sales.parquet");
        public static IQueryable<WebSales> WebSalesQuery() => Table<WebSales>("web_sales");
        public static string WebSitePath => Path.Combine(DataDir, "web_site.parquet");
        public static IQueryable<WebSite> WebSiteQuery() => Table<WebSite>("web_site");
    }

    /// <summary>A query of the tests, and what is asked of it here.</summary>
    public sealed class TpcdsCase
    {
        public required string Name { get; init; }
        public required Func<string> Sql { get; init; }
        public required Func<IReadOnlyList<object?>> Run { get; init; }
        public required Action Drain { get; init; }
        public required Func<string> Plan { get; init; }

        public static TpcdsCase Rows<T>(string name, Func<IQueryable<T>> query, Func<string> sql) => new()
        {
            Name = name, Sql = sql, Run = () => [.. query().ToList().Cast<object?>()], Drain = () => query().ToList(), Plan = () => Kaminari.Samidare.IR.LogicalPlanOps.formatPlan(((Kaminari.Samidare.IR.IInternalQueryExplainable)query()).CompileLogicalQuery().Plan),
        };

        public static TpcdsCase Scalar<T>(string name, Func<IQueryable<T>> query, Func<IQueryable<T>, object?> reduce, Func<string> sql) => new()
        {
            Name = name, Sql = sql, Run = () => [reduce(query())], Drain = () => reduce(query()), Plan = () => Kaminari.Samidare.IR.LogicalPlanOps.formatPlan(((Kaminari.Samidare.IR.IInternalQueryExplainable)query()).CompileLogicalQuery().Plan),
        };

        public static TpcdsCase Count<T>(string name, Func<IQueryable<T>> query, Func<string> sql) => new()
        {
            Name = name, Sql = sql, Run = () => [query().LongCount()], Drain = () => query().LongCount(), Plan = () => Counted(query()),
        };

        // The plan of the count itself, as it is run.
        private static string Counted<T>(IQueryable<T> rows)
        {
            var count = System.Linq.Expressions.Expression.Call(typeof(Queryable), nameof(Queryable.LongCount), [typeof(T)], rows.Expression);
            var planned = Kaminari.Samidare.QueryCompiler.PlanScalar<long>(EngineBackend.Instance, rows.Provider, count);
            return planned.Query.Terminal is Kaminari.Samidare.ScalarTerminal.RowCount { plan: var plan }
                ? Kaminari.Samidare.IR.LogicalPlanOps.formatPlan(Kaminari.Samidare.PlanOptimizer.PrepareScalarPlan(EngineBackend.Instance, planned.Sources, plan)) : planned.Query.Terminal.ToString()!;
        }
    }
}
