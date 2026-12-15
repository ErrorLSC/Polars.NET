namespace Polars.FSharp.Linq.Fuzz

open System
open System.Collections
open System.IO
open System.Linq
open System.Reflection
open System.Runtime.CompilerServices
open System.Runtime.InteropServices
open Microsoft.FSharp.Reflection

type Level =
    | Low = 0
    | Mid = 2
    | High = 5

type Row =
    { Id: int; K: int; N: int option; D: float; F: float option; S: string; T: string option; V: int voption
      E: Level; B: bool; Day: DateOnly; M: decimal }

type Shop = { Id: int; Name: string; W: int option }

type Pair = { X: int; Y: string option }

/// A key made of values, held in place.
[<Struct>]
type Key2 = { SK: int; SB: bool }

/// Rows made by queries.
type Made = { Id: int; A: int option; L: string option; C: float; P: Pair; O: Pair option; G: int * string }

/// Rows with lists and objects in their columns.
type Item = { Id: int; K: int; Tags: string list; Nums: int[]; Opts: int option list; At: Pair; Maybe: Pair option }

/// Lines of sales: a fourth table for joins, whose keys point at rows and shops, or at none.
type Line = { Id: int; SaleId: int; ShopId: int option; Amount: float; Note: string option }

type Data = { Rows: Row[]; Others: Row[]; Shops: Shop[]; Items: Item[]; Lines: Line[] }

type Sources = { Q: IQueryable<Row>; O: IQueryable<Row>; Y: IQueryable<Shop>; I: IQueryable<Item>; L: IQueryable<Line> }

module Text =

    let private members = System.Collections.Concurrent.ConcurrentDictionary<Type, PropertyInfo[]>()

    /// <summary>A value as text that tells any two different results apart. A <c>None</c> is a null at run time.</summary>
    let rec ofValue (value: obj) : string =
        match value with
        | null -> "null"
        | :? string as s -> $"\"{s}\""
        | :? float as d -> if d = 0.0 then "0" else d.ToString "G12"
        // A column has one scale for all its values, 18 digits at most (an average has 28 in .NET).
        | :? decimal as d -> (Decimal.Round(d, 15)).ToString("G29", Globalization.CultureInfo.InvariantCulture)
        | :? ITuple as t -> $"""({String.Join(", ", Seq.init t.Length (fun i -> ofValue t[i]))})"""
        // FUZZ_EXPLAIN=1 shows the plan of each query the engine runs.
        | :? Kaminari.Samidare.IQueryExplainable as q when not (isNull (Environment.GetEnvironmentVariable "FUZZ_EXPLAIN")) ->
            eprintfn "%s" (q.Explain true)
            ofValue (box (Seq.cast<obj> (value :?> IEnumerable) |> Array.ofSeq))
        | :? IEnumerable as e ->
            let key = value.GetType().GetInterfaces() |> Array.tryFind (fun i -> i.IsGenericType && i.GetGenericTypeDefinition() = typedefof<IGrouping<_, _>>)
            let items = $"""[{String.Join("; ", e.Cast<obj>() |> Seq.map ofValue)}]"""
            match key with
            | Some grouping -> $"""{ofValue (grouping.GetProperty("Key").GetValue value)}: {items}"""
            | None -> items
        | _ ->
            let t = value.GetType()
            if t.IsPrimitive || t.IsEnum then string value
            elif FSharpType.IsUnion t then
                let case, fields = FSharpValue.GetUnionFields(value, t)
                $"""{case.Name.Replace("Value", "")}({String.Join(", ", fields |> Seq.map ofValue)})"""
            elif t.Namespace = "System" then
                Convert.ToString(value, Globalization.CultureInfo.InvariantCulture)
            else
                let own = members.GetOrAdd(t, fun t -> t.GetProperties(BindingFlags.Public ||| BindingFlags.Instance))
                $"""{{{String.Join(", ", own |> Seq.map (fun p -> $"{p.Name}={ofValue (p.GetValue value)}"))}}}"""

/// A step from one sequence to the next, whose types the steps beside it fit.
type Step = { File: string; Line: int; Run: Sources -> obj -> obj }

type End = { EndFile: string; EndLine: int; Read: Sources -> obj -> string }

/// <summary>Names shapes by the line they are written on.</summary>
type Shape =
    static member Step<'A, 'B>(file: string, run: Sources -> IQueryable<'A> -> IQueryable<'B>, line: int) =
        { File = file; Line = line; Run = fun s source -> box (run s (source :?> IQueryable<'A>)) }

    static member End<'A, 'R>(file: string, run: Sources -> IQueryable<'A> -> 'R, line: int) =
        { EndFile = file; EndLine = line; Read = fun s source -> Text.ofValue (box (run s (source :?> IQueryable<'A>))) }

module Source =

    let private files = System.Collections.Concurrent.ConcurrentDictionary<string, string[]>()

    let line (file: string) (number: int) =
        let lines =
            files.GetOrAdd(file, fun file ->
                use stream = Assembly.GetExecutingAssembly().GetManifestResourceStream file
                use reader = new StreamReader(stream)
                reader.ReadToEnd().Split '\n')
        lines[number - 1].Trim()
