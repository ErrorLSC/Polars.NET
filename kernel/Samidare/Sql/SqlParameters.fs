namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open Kaminari.Samidare.IR

/// A place of an interpolated text where a value stands: where it is written (`{day}`), and the value.
[<Struct>]
type SqlHole = { Start: int; Length: int; Value: obj }

/// The values given beside a text for its `@name`s, and those of its holes: each is a literal where it stands, so that a filter by it is one by a
/// constant; a list is its values.
module internal SqlParameters =

    /// From so many values on, `x IN @ids` reads a table of them (see SqlQueries.listsAsTables). Over 1,000 to 1.5 million rows the two take as long
    /// somewhere between 500 and 2,500 values; of 100,000 the list takes 200 to 500 ms, nearly all of it to plan, and the table 1 to 19.
    [<Literal>]
    let LongList = 2000

    let private kinds = "a number, a text, a boolean, a date, a time of day, a timestamp, a length of time or a Guid"

    /// The literal of a value, or what is wrong with it.
    let private literalOf (name: string) (value: obj) : SqlLiteral =
        match value with
        | null
        | :? DBNull -> SqlLiteral.Null
        | :? string as s -> SqlLiteral.String s
        | :? bool as b -> SqlLiteral.Boolean b
        | :? Guid as g -> SqlLiteral.Parameter(name, LiteralValue.Uuid g)
        // (As the REAL it is: SQL has no literal of 16 bits.)
        | :? Half as h -> SqlLiteral.Parameter(name, LiteralValue.Float32(float32 h))
        | :? Enum -> invalidArg "parameters" $"The parameter {name} is a {value.GetType().Name}, which SQL has no value of: give the number or the text it is stored as."
        | _ ->
            match LiteralValue.TryOfObject value with
            | Some literal -> SqlLiteral.Parameter(name, literal)
            | None -> invalidArg "parameters" $"The parameter {name} is a {value.GetType().Name}: a parameter is {kinds}, or a list of them."

    /// The rows of a sequence of 'T, copied. (An array is asked for its type: an int[] passes for a sequence of uint, and an enum's array for one of numbers.)
    let private copied<'T> (value: obj) : Array option =
        match value with
        | :? seq<'T> as rows when (match value with :? Array as a -> a.GetType().GetElementType() = typeof<'T> | _ -> true) -> Some(Array.ofSeq rows)
        | _ -> None

    let private valuesOf<'T when 'T: struct and 'T: (new: unit -> 'T) and 'T :> ValueType> (value: obj) : (Array * Type) option =
        copied<'T> value |> Option.orElseWith (fun () -> copied<Nullable<'T>> value) |> Option.map (fun rows -> rows, typeof<'T>)

    let private copies: (obj -> (Array * Type) option) list =
        [ copied<string> >> Option.map (fun rows -> rows, typeof<string>)
          valuesOf<int>
          valuesOf<int64>
          valuesOf<decimal>
          valuesOf<double>
          valuesOf<DateOnly>
          valuesOf<TimeOnly>
          valuesOf<DateTime>
          valuesOf<DateTimeOffset>
          valuesOf<TimeSpan>
          valuesOf<bool>
          valuesOf<Guid>
          valuesOf<float32>
          valuesOf<Half>
          valuesOf<int16>
          valuesOf<sbyte>
          valuesOf<uint16>
          valuesOf<uint32>
          valuesOf<uint64> ]

    /// What stands where a value's name does: a literal, or a list.
    let private standsFor (name: string) (value: obj) : SqlExprKind =
        match value with
        | null
        | :? string -> SqlExprKind.Literal(literalOf name value)
        | :? (byte[]) -> invalidArg "parameters" $"The parameter {name} is bytes, which SQL has no value of."
        | :? System.Linq.IQueryable ->
            invalidArg "parameters" $"The parameter {name} is a query, which is a table and no list. Add it to the catalog: catalog.Add(\"ids\", query), then x IN (SELECT column FROM ids)."
        | :? System.Collections.IEnumerable ->
            match copies |> List.tryPick (fun copy -> copy value) with
            | Some(rows, itemType) ->
                let sqlType =
                    if itemType = typeof<Guid> then LogicalTypes.Uuid
                    elif itemType = typeof<Half> then LogicalTypes.Float32
                    else (LogicalTypes.tryOfClrType itemType).Value
                SqlExprKind.ListParameter(SqlListParameter(name, rows, sqlType, literalOf name))
            | None -> invalidArg "parameters" $"The parameter {name} is a sequence of values SQL does not know ({value.GetType().Name}): a list is of one type, {kinds}."
        | _ -> SqlExprKind.Literal(literalOf name value)

    /// What `read` makes of a text, its parameters found ignoring case; `holes` in the order of their places.
    let private parseBy (read: SqlSpan array -> (SqlToken -> SqlExprKind) -> string -> 'T) (text: string) (holes: SqlHole array) (parameters: IReadOnlyList<struct (string * obj)>) : 'T =
        let given = Dictionary<string, SqlExprKind>(StringComparer.OrdinalIgnoreCase)
        for struct (name, value) in parameters do
            let name = if isNull name then "" else name.TrimStart '@'
            if name.Length = 0 then invalidArg "parameters" "A parameter needs a name."
            if not (given.TryAdd(name, standsFor ("@" + name) value)) then invalidArg "parameters" $"The parameter @{name} is given twice."
        let unread = HashSet<string>(given.Keys, StringComparer.OrdinalIgnoreCase)
        let names = given.Keys |> Seq.map (fun n -> "@" + n) |> String.concat ", "
        let places = holes |> Array.map (fun h -> { Start = h.Start; Length = h.Length }: SqlSpan)
        // (Two holes may be written alike and hold two values: their places tell them apart.)
        let inHoles =
            holes
            |> Array.map (fun h ->
                match standsFor (text.Substring(h.Start, h.Length)) h.Value with
                | SqlExprKind.Literal(SqlLiteral.Parameter(name, value)) -> h.Start, SqlExprKind.Literal(SqlLiteral.Parameter($"{name}#{h.Start}", value))
                | SqlExprKind.ListParameter list -> h.Start, SqlExprKind.ListParameter(SqlListParameter($"{list.Name}#{h.Start}", list.Values, list.ItemType, literalOf $"{list.Name}#{h.Start}"))
                | other -> h.Start, other)
            |> dict
        let value (token: SqlToken) =
            match inHoles.TryGetValue token.Span.Start with
            | true, value -> value
            | _ ->
                match given.TryGetValue token.Text with
                | true, value ->
                    unread.Remove token.Text |> ignore
                    value
                | _ ->
                    let hint = if given.Count = 0 then $"Give it beside the text: (\"{token.Text}\", value)." else $"Given are {names}."
                    raise (SqlException($"No value is given for the parameter @{token.Text}", text, token.Span, Some hint))
        let parsed = read places value text
        if unread.Count > 0 then
            let unread = unread |> Seq.map (fun n -> "@" + n) |> String.concat ", "
            invalidArg "parameters" $"The text does not name the parameter {unread}."
        parsed

    /// The query of a text, and the files it reads.
    let parse text holes parameters : SqlQuery * SqlFiles list = parseBy SqlParser.parseQueryWith text holes parameters

    /// The COPY statement of a text, and the files its query reads.
    let parseCopy text holes parameters : SqlCopy * SqlFiles list = parseBy SqlParser.parseCopyWith text holes parameters

    /// A value as the text a column is named by.
    let textOf (value: LiteralValue) : string =
        let invariant = Globalization.CultureInfo.InvariantCulture
        match value with
        | LiteralValue.Date d -> d.ToString("yyyy-MM-dd", invariant)
        | LiteralValue.TimeOnly t -> t.ToString("HH:mm:ss.FFFFFFF", invariant)
        | LiteralValue.DateTime t -> t.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", invariant)
        | LiteralValue.DateTimeOffset t -> t.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFFzzz", invariant)
        | other -> Convert.ToString(other.BoxedValue, invariant)
