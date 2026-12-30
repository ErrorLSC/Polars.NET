namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Marshalling

/// What the condition of an as-of join says (`(t, q) => t.Symbol == q.Symbol && t.Time >= q.Time`), taken apart.
[<NoEquality; NoComparison>]
type internal AsOfCondition =
    {
        /// The two sides of its inequality, each a selector over its own row
        OuterOn: LambdaExpression
        InnerOn: LambdaExpression
        /// The sides of its equalities, pair by pair
        OuterBy: LambdaExpression list
        InnerBy: LambdaExpression list
        Strategy: AsofStrategy
        AllowEq: bool
        Tolerance: AsofTolerance option
        /// What it asks of one row alone, before the nearest one is looked for
        OfOuter: LambdaExpression list
        OfInner: LambdaExpression list
    }

module internal AsOfConditions =

    let private example = "(t, q) => t.Symbol == q.Symbol && t.Time >= q.Time"

    let private fail (message: string) =
        raise (InvalidQueryArgumentException("condition", message))

    /// The parts an AND joins, also as F# writes one (`if a then b else false`).
    let rec private conjuncts (e: Expression) : Expression list =
        match e with
        | Binary((ExpressionType.AndAlso | ExpressionType.And), a, b) -> conjuncts a @ conjuncts b
        | :? ConditionalExpression as c when (match c.IfFalse with Constant((:? bool as value), _) -> not value | _ -> false) -> conjuncts c.Test @ conjuncts c.IfTrue
        | _ -> [ e ]

    let rec private withoutConversions (e: Expression) : Expression =
        match e with
        | Unary((ExpressionType.Convert | ExpressionType.ConvertChecked), inner) -> withoutConversions inner
        // The day of a date as a number, which dates are told apart by: `t.Day.DayNumber - q.Day.DayNumber <= 5`.
        | MemberAccess(value, m) when m.Name = "Value" && not (isNull value) && not (isNull (Nullable.GetUnderlyingType value.Type)) -> withoutConversions value
        | MemberAccess(day, m) when m.Name = "DayNumber" && m.DeclaringType = typeof<DateOnly> -> withoutConversions day
        | _ -> e

    let private same (a: Expression) (b: Expression) =
        ExpressionEqualityComparer.Instance.Equals(withoutConversions a, withoutConversions b)

    let private evaluated (part: Expression) (e: Expression) : obj =
        if (freeParameters e).IsEmpty then PartialEvaluator.evaluateSubtree e
        else fail $"The most the two rows may lie apart is a value known before the query runs, and {part} has none."

    /// The most two keys may lie apart, of the value it is written as.
    let private tolerance (inDays: bool) (part: Expression) (most: obj) : AsofTolerance =
        let whole (n: int64) = if inDays then AsofTolerance.Duration(TimeSpan.FromDays(float n)) else AsofTolerance.Integer n
        match most with
        | :? TimeSpan as span when span >= TimeSpan.Zero -> AsofTolerance.Duration span
        | :? int as n when n >= 0 -> whole (int64 n)
        | :? int64 as n when n >= 0L -> whole n
        | :? float as x when x >= 0.0 -> AsofTolerance.Float x
        | :? float32 as x when x >= 0.0f -> AsofTolerance.Float(float x)
        | :? decimal as d when d >= 0m && d = Math.Truncate d && d <= decimal Int64.MaxValue -> whole (int64 d)
        | null -> fail $"The most the two rows may lie apart is null in {part}."
        | value ->
            let shown = Convert.ToString(value, Globalization.CultureInfo.InvariantCulture)
            fail $"The most the two rows may lie apart is a length of time or a number from 0 on (a whole one between decimals), not the {shown} of {part}."

    let private spanOf (unit: string) (count: float) : TimeSpan option =
        match unit with
        | "Days" -> Some(TimeSpan.FromDays count)
        | "Hours" -> Some(TimeSpan.FromHours count)
        | "Minutes" -> Some(TimeSpan.FromMinutes count)
        | "Seconds" -> Some(TimeSpan.FromSeconds count)
        | "Milliseconds" -> Some(TimeSpan.FromMilliseconds count)
        | _ -> None

    let private negated (value: obj) : obj =
        match value with
        | :? TimeSpan as span -> box -span
        | :? int as n -> box -(int64 n)
        | :? int64 as n -> box -n
        | :? decimal as d -> box -d
        | other -> other

    /// A key moved by a value (`q.Time.AddMinutes(5)`, `q.Time + span`, `t.Id - 5`): the key, and by how much. Not a floating one, whose sums are rounded.
    let private moved (part: Expression) (e: Expression) : (Expression * obj) option =
        let isValue (e: Expression) = (freeParameters e).IsEmpty
        match withoutConversions e with
        | MethodCall(m, key, [ by ]) when not (isNull key) && m.Name.StartsWith("Add", StringComparison.Ordinal) && isValue by && (key.Type = typeof<DateTime> || key.Type = typeof<DateTimeOffset> || key.Type = typeof<DateOnly>) ->
            match m.Name with
            | "Add" -> Some(key, evaluated part by)
            | name -> spanOf (name.Substring 3) (Convert.ToDouble(evaluated part by, Globalization.CultureInfo.InvariantCulture)) |> Option.map (fun span -> key, box span)
        | Binary((ExpressionType.Add | ExpressionType.AddChecked), key, by) when isValue by && not (NaNSemantics.isFloatingClrType key.Type) -> Some(key, evaluated part by)
        | Binary((ExpressionType.Subtract | ExpressionType.SubtractChecked), key, by) when isValue by && not (NaNSemantics.isFloatingClrType key.Type) -> Some(key, negated (evaluated part by))
        | _ -> None

    /// The difference of two keys, and the unit it is counted in where it is a number of one (`(t.Time - q.Time).TotalSeconds`).
    let private (|Apart|_|) (e: Expression) =
        let difference (e: Expression) =
            match withoutConversions e with
            | Binary((ExpressionType.Subtract | ExpressionType.SubtractChecked), later, earlier) -> Some(later, earlier)
            | _ -> None
        match withoutConversions e with
        | MemberAccess(span, m) when m.DeclaringType = typeof<TimeSpan> && m.Name.StartsWith("Total", StringComparison.Ordinal) && (spanOf (m.Name.Substring 5) 0.0).IsSome ->
            difference span |> Option.map (fun (later, earlier) -> later, earlier, Some(m.Name.Substring 5))
        | e -> difference e |> Option.map (fun (later, earlier) -> later, earlier, None)

    /// The condition's parts. Raises InvalidQueryArgumentException, naming the part, where it is not what an as-of join is chosen by.
    let split (condition: LambdaExpression) : AsOfCondition =
        let outer, inner = condition.Parameters.[0], condition.Parameters.[1]
        let reads (e: Expression) =
            let mutable ofOuter, ofInner = false, false
            { new ExpressionVisitor() with
                override _.VisitParameter(p: ParameterExpression) =
                    if obj.ReferenceEquals(p, outer) then ofOuter <- true
                    if obj.ReferenceEquals(p, inner) then ofInner <- true
                    p :> Expression
            }.Visit e
            |> ignore
            struct (ofOuter, ofInner)
        let over (p: ParameterExpression) (body: Expression) = Expression.Lambda(body, p)
        /// The two sides of a comparison as (the outer's, the inner's, whether they stand so); None where one side is not over one row.
        let sides (a: Expression) (b: Expression) =
            match reads a, reads b with
            | struct (true, false), struct (false, true) -> Some(a, b, true)
            | struct (false, true), struct (true, false) -> Some(b, a, false)
            | _ -> None
        let equalities, inequalities, distances, ofOuter, ofInner = ResizeArray(), ResizeArray(), ResizeArray(), ResizeArray(), ResizeArray()
        for part in conjuncts condition.Body do
            match reads part with
            | struct (_, false) -> ofOuter.Add(over outer part)
            | struct (false, true) -> ofInner.Add(over inner part)
            | _ ->
                let refused () =
                    fail $"An as-of join does not take {part}: between the two rows it takes equalities, one inequality, and the most they may lie apart (t.Time - q.Time <= span), each side of a comparison over one row. As in {example}. A test of the row found goes into a Where behind the join."
                match part with
                | Binary(ExpressionType.Equal, a, b) ->
                    match sides a b with
                    | Some(_: Expression, _: Expression, _) when (match unwrap a with :? NewExpression | :? MemberInitExpression -> true | _ -> false) ->
                        fail $"An as-of join does not compare new objects ({part}): == is never true of two of them. Compare their members one by one, joined by &&."
                    | Some(l, r, _) -> equalities.Add(l, r)
                    | None -> refused ()
                | Binary((ExpressionType.GreaterThan | ExpressionType.GreaterThanOrEqual | ExpressionType.LessThan | ExpressionType.LessThanOrEqual) as op, a, b) ->
                    let isGreater = op = ExpressionType.GreaterThan || op = ExpressionType.GreaterThanOrEqual
                    let orEqual = op = ExpressionType.GreaterThanOrEqual || op = ExpressionType.LessThanOrEqual
                    let greater, less = if isGreater then a, b else b, a
                    match sides a b, reads greater, less with
                    | Some(l, r, inOrder), _, _ -> inequalities.Add(l, r, (inOrder = isGreater), orEqual, part)
                    | None, struct (false, false), Apart(later, earlier, unit) when (sides later earlier).IsSome ->
                        let most =
                            match unit, evaluated part greater with
                            | Some unit, (:? float as count) -> spanOf unit count |> Option.get |> box
                            | _, value -> value
                        distances.Add(later, earlier, most, orEqual, part)
                    | _ -> refused ()
                | _ -> refused ()
        // Of two inequalities the one that moves a key of the other says how far apart they may lie: `i.Day >= r.Day && i.Day <= r.Day.AddDays(7)`.
        let greatestAndLeast (l: Expression, r: Expression, isBelow: bool, _: bool, _: Expression) = if isBelow then l, r else r, l
        let distanceOf nearest other =
            let greatest, least = greatestAndLeast nearest
            let further, nearer = greatestAndLeast other
            let (_, _, _, orEqual, part: Expression) = other
            match moved part further, moved part nearer with
            | Some(key, by), None when same key least && same nearer greatest -> Some(greatest, least, by, orEqual, part)
            | None, Some(key, by) when same key greatest && same further least ->
                Some(greatest, least, negated by, orEqual, part)
            | _ -> None
        let nearest =
            match List.ofSeq inequalities with
            | [ a; b ] ->
                match distanceOf a b, distanceOf b a with
                | Some distance, _ ->
                    distances.Add distance
                    [ a ]
                | None, Some distance ->
                    distances.Add distance
                    [ b ]
                | None, None -> [ a; b ]
            | others -> others
        match nearest with
        | [] ->
            fail $"An as-of join needs an inequality between the two rows: the row that comes nearest by it is taken. As in {example}. Without one it is a Join."
        | _ :: (_, _, _, _, second) :: _ ->
            fail $"An as-of join takes one inequality between the two rows, the nearest row being chosen by it, and here is another: {second}. A test of the row found goes into a Where behind the join."
        | [ (l, r, isBelow, orEqual, _) as nearest ] ->
            let greatest, least = greatestAndLeast nearest
            let within =
                match List.ofSeq distances with
                | [] -> None
                | _ :: (_, _, _, _, second) :: _ -> fail $"An as-of join says once how far apart the two rows may lie, and here is another: {second}."
                | [ later, earlier, most, isWithin, part ] ->
                    if not (same later greatest && same earlier least) then
                        fail $"How far apart the two rows may lie is said of what the inequality compares, the later less the earlier: {greatest} - {least} <= ..., not {part}."
                    if not isWithin then fail $"The most the two rows may lie apart is said with <=, not as in {part}."
                    let inDays = ClrTypeHelper.UnwrapCoreType greatest.Type = typeof<DateOnly>
                    Some(tolerance inDays part most)
            {
                OuterOn = over outer l
                InnerOn = over inner r
                OuterBy = [ for a, _ in equalities -> over outer a ]
                InnerBy = [ for _, b in equalities -> over inner b ]
                Strategy = (if isBelow then AsofStrategy.Backward else AsofStrategy.Forward)
                AllowEq = orEqual
                Tolerance = within
                OfOuter = List.ofSeq ofOuter
                OfInner = List.ofSeq ofInner
            }
