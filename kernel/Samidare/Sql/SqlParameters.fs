namespace Kaminari.Samidare.Sql

open System
open System.Collections.Generic
open Kaminari.Samidare.IR

/// The values given beside a text for its `@name`s: each is a literal where its name stands, so that a filter by it is one by a constant.
module internal SqlParameters =

    let private literalOf (name: string) (value: obj) : SqlLiteral =
        match value with
        | null
        | :? DBNull -> SqlLiteral.Null
        | :? string as s -> SqlLiteral.String s
        | :? bool as b -> SqlLiteral.Boolean b
        | :? Guid
        | :? TimeOnly
        | :? Half
        | :? Enum -> invalidArg "parameters" $"The parameter @{name} is a {value.GetType().Name}, which SQL has no value of: give the number or the text it is stored as."
        | _ ->
            match LiteralValue.TryOfObject value with
            | Some literal -> SqlLiteral.Parameter(name, literal)
            | None when (value :? System.Collections.IEnumerable) ->
                invalidArg "parameters" $"The parameter @{name} is a sequence, and a parameter is one value. Add the values to the catalog as a table: catalog.Add(\"{name}\", Query.ScanRows(values)), then x IN (SELECT value FROM {name})."
            | None -> invalidArg "parameters" $"The parameter @{name} is a {value.GetType().Name}: a parameter is a number, a text, a boolean, a date, a time or a length of time."

    /// The query of a text, its parameters found ignoring case.
    let parse (text: string) (parameters: IReadOnlyList<struct (string * obj)>) : SqlQuery =
        let given = Dictionary<string, SqlLiteral>(StringComparer.OrdinalIgnoreCase)
        for struct (name, value) in parameters do
            let name = if isNull name then "" else name.TrimStart '@'
            if name.Length = 0 then invalidArg "parameters" "A parameter needs a name."
            if not (given.TryAdd(name, literalOf name value)) then invalidArg "parameters" $"The parameter @{name} is given twice."
        let unread = HashSet<string>(given.Keys, StringComparer.OrdinalIgnoreCase)
        let names = given.Keys |> Seq.map (fun n -> "@" + n) |> String.concat ", "
        let literal (token: SqlToken) =
            match given.TryGetValue token.Text with
            | true, value ->
                unread.Remove token.Text |> ignore
                value
            | _ ->
                let hint = if given.Count = 0 then $"Give it beside the text: (\"{token.Text}\", value)." else $"Given are {names}."
                raise (SqlException($"No value is given for the parameter @{token.Text}", text, token.Span, Some hint))
        let query = SqlParser.parseQueryWith literal text
        if unread.Count > 0 then
            let unread = unread |> Seq.map (fun n -> "@" + n) |> String.concat ", "
            invalidArg "parameters" $"The text does not name the parameter {unread}."
        query
