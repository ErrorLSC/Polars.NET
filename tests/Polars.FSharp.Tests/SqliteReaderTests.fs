namespace Polars.FSharp.Tests

open System
open System.Data
open Microsoft.Data.Sqlite
open Xunit
open Polars.FSharp

/// SQLite types values, not columns: ReadDb and ScanDb give a column the type that holds its values.
type SqliteReaderTests() =
    let connection = new SqliteConnection "Data Source=:memory:"
    do
        connection.Open()
        use setup = connection.CreateCommand()
        setup.CommandText <- "CREATE TABLE t (v INTEGER); INSERT INTO t VALUES (3), (2.75), (NULL)"
        setup.ExecuteNonQuery() |> ignore

    let reader () : IDataReader =
        let command = connection.CreateCommand() // disposing it would close the reader
        command.CommandText <- "SELECT v FROM t ORDER BY rowid"
        command.ExecuteReader()

    let check (df: DataFrame) =
        Assert.Equal("f64", string df.["v"].DataType)
        Assert.Equal(box 3.0, df.["v"].[0])
        Assert.Equal(box 2.75, df.["v"].[1])
        Assert.Null(df.["v"].[2])

    interface IDisposable with
        member _.Dispose() = connection.Dispose()

    [<Fact>]
    member _.``ReadDb keeps the values``() =
        use reader = reader ()
        use df = DataFrame.ReadDb reader
        check df

    [<Fact>]
    member _.``ScanDb keeps the values, run after run``() =
        use scan = LazyFrame.ScanDb reader
        for _ in 1..2 do
            use df = scan.Collect()
            check df
        use buffered = LazyFrame.ScanDb(reader, useBuffered = true)
        use spooled = buffered.Collect()
        check spooled
        use once = LazyFrame.ScanDb(reader ())
        use df = once.Collect()
        check df
