namespace Polars.FSharp.Tests

open Xunit
open Polars.FSharp
open Microsoft.DotNet.Interactive.Formatting

type DisplayTests() =
    [<Fact>]
    [<Trait("Display", "Notebook")>]
    member _.``Display.init registers html formatters with .NET Interactive`` () =
        // Touch the Formatter type so the kernel assembly is loaded, as it is inside a notebook.
        Assert.NotNull(typeof<Formatter>)
        Display.init ()

        use df = pl.dataframe [ Series.create ("a", [| 1; 2; 3 |]) ]
        use s = Series.create ("b", [| "x"; "y" |])
        use lf = df.Lazy()

        Assert.Equal(df.ToHtml(), df.ToDisplayString "text/html")
        Assert.Equal(s.ToHtml(), s.ToDisplayString "text/html")
        Assert.Equal(lf.ToHtml(), lf.ToDisplayString "text/html")

    [<Fact>]
    member _.``A property of another type names the type it was asked of`` () =
        let message (read: unit -> unit) = Assert.Throws<System.InvalidOperationException>(read).Message
        Assert.Equal("Precision is only applicable to Decimal, but current type is str.", message (fun () -> DataType.String.Precision |> ignore))
        Assert.Equal("TimeZone is only applicable to Datetime, but current type is list[i64].", message (fun () -> (DataType.List DataType.Int64).TimeZone |> ignore))
        Assert.Equal("InnerType is only applicable to Array or List, but current type is date.", message (fun () -> DataType.Date.InnerType |> ignore))

    [<Fact>]
    member _.``Take by a Series of another type names its type`` () =
        use df = pl.dataframe [ Series.create ("a", [| 1; 2; 3 |]) ]
        use indices = Series.create ("i", [| 1.5 |])
        Assert.Contains("got f64.", Assert.Throws<System.ArgumentException>(fun () -> df.Take indices |> ignore).Message)
        Assert.Contains("got f64.", Assert.Throws<System.ArgumentException>(fun () -> (df.Column "a").Take indices |> ignore).Message)

    [<Fact>]
    member _.``Cases of unions are written by name`` () =
        use categories = new Categories("sizes", "shop", CategoricalPhysical.U16)
        Assert.Contains("Physical=U16)", categories.ToString())
        Assert.Equal("years(day) DESC NULLS LAST", (IcebergSortField.Desc("day", IcebergTransform.Year)).ToString())
        Assert.Contains("Void is not a sort transform", Assert.Throws<System.ArgumentException>(fun () -> IcebergSortField.Asc("id", IcebergTransform.Void) |> ignore).Message)
