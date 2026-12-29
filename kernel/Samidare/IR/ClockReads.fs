namespace Kaminari.Samidare.IR

open System
open Kaminari.Sazanami.Text

/// What is known of dates and times before a row is read: literals moved, cut down to their day, read in a time zone. A filter by them is one by a literal then,
/// which readers skip files by.
module KnownTimes =

    let private lit (value: LiteralValue) = Some(ScalarExpr.Literal value)

    let private epochSeconds (ticks: int64) (rest: byref<int64>) : int64 =
        let struct (seconds, left) = Math.DivRem(ticks - DateTime.UnixEpoch.Ticks, TimeSpan.TicksPerSecond)
        rest <- if left < 0L then left + TimeSpan.TicksPerSecond else left
        if left < 0L then seconds - 1L else seconds

    /// The wall clock of a zone at an instant; None for an unknown zone, or outside the calendar.
    let inZone (zone: string) (instant: DateTimeOffset) : DateTime option =
        match TimeZoneOffsets.For zone with
        | null -> None
        | offsets ->
            let mutable rest = 0L
            let ticks = instant.UtcTicks + int64 (offsets.OffsetAt(epochSeconds instant.UtcTicks &rest)) * TimeSpan.TicksPerSecond
            if ticks < 0L || ticks > DateTime.MaxValue.Ticks then None else Some(DateTime ticks)

    /// The instant at which the clocks of a zone show a time (ScalarFunction.DtFromZone); None as `inZone`.
    let fromZone (zone: string) (wall: DateTime) : DateTimeOffset option =
        match TimeZoneOffsets.For zone with
        | null -> None
        | offsets ->
            let mutable rest = 0L
            let seconds = epochSeconds wall.Ticks &rest
            let ticks = DateTime.UnixEpoch.Ticks + offsets.UtcOf seconds * TimeSpan.TicksPerSecond + rest
            if ticks < 0L || ticks > DateTime.MaxValue.Ticks then None else Some(DateTimeOffset(ticks, TimeSpan.Zero))

    /// The literal a function of literals is, where it is one of a date or a time known here.
    let tryFold (expr: ScalarExpr) : ScalarExpr option =
        let moved (by: DateTime -> DateTime) (value: LiteralValue) =
            try
                match value with
                | LiteralValue.Date d ->
                    let at = by (d.ToDateTime TimeOnly.MinValue)
                    if at.TimeOfDay = TimeSpan.Zero then lit (LiteralValue.Date(DateOnly.FromDateTime at)) else None
                | LiteralValue.DateTime t -> lit (LiteralValue.DateTime(by t))
                | LiteralValue.DateTimeOffset t -> lit (LiteralValue.DateTimeOffset(DateTimeOffset((by t.UtcDateTime).Ticks, TimeSpan.Zero)))
                | _ -> None
            with :? ArgumentOutOfRangeException -> None
        match expr with
        | ScalarExpr.Function(ScalarFunction.DtInZone zone, [ ScalarExpr.Literal(LiteralValue.DateTimeOffset t) ], _) -> inZone zone t |> Option.bind (LiteralValue.DateTime >> lit)
        | ScalarExpr.Function(ScalarFunction.DtFromZone zone, [ ScalarExpr.Literal(LiteralValue.DateTime t) ], _) -> fromZone zone t |> Option.bind (LiteralValue.DateTimeOffset >> lit)
        | ScalarExpr.Function(ScalarFunction.DtDate, [ ScalarExpr.Literal(LiteralValue.DateTime t) ], _) -> lit (LiteralValue.Date(DateOnly.FromDateTime t))
        | ScalarExpr.Function(ScalarFunction.DtTime, [ ScalarExpr.Literal(LiteralValue.DateTime t) ], _) -> lit (LiteralValue.TimeOnly(TimeOnly.FromDateTime t))
        | ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ ScalarExpr.Literal value; ScalarExpr.Literal(LiteralValue.TimeSpan by) ], _) -> moved _.Add(by) value
        | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ ScalarExpr.Literal value; ScalarExpr.Literal(LiteralValue.Int32 by) ], _) -> moved _.AddMonths(by) value
        | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Date d), t, _) when t = LogicalTypes.Datetime -> lit (LiteralValue.DateTime(d.ToDateTime TimeOnly.MinValue))
        | _ -> None

/// Queries that read the clock (`now()`, `current_date`): the time is that of the run, so a plan has it as a function until it is run.
[<RequireQualifiedAccess>]
module ClockReads =

    let rec private inExpr (expr: ScalarExpr) : bool =
        match expr with
        | ScalarExpr.Function(ScalarFunction.Now, _, _) -> true
        | _ -> ScalarExprOps.children expr |> List.exists inExpr

    /// Whether a plan reads the clock.
    let inPlan (plan: LogicalPlan) : bool =
        plan |> LogicalPlanOps.sharedOnce (fun ofInput plan -> LogicalPlanOps.expressionsOf plan |> List.exists inExpr || LogicalPlanOps.getInputs plan |> List.exists ofInput)

    /// `plan` as it is at `now`: the instant in the place of each reading of the clock, and what is known by it worked out.
    let at (now: DateTimeOffset) (plan: LogicalPlan) : LogicalPlan =
        if not (inPlan plan) then plan
        else
            let instant = ScalarExpr.Literal(LiteralValue.DateTimeOffset(DateTimeOffset(now.UtcTicks - now.UtcTicks % TimeSpan.TicksPerMicrosecond, TimeSpan.Zero)))
            let rec known (expr: ScalarExpr) : ScalarExpr =
                match expr with
                | ScalarExpr.Function(ScalarFunction.Now, _, _) -> instant
                | _ when not (inExpr expr) -> expr
                | _ ->
                    let made = ScalarExprOps.mapChildren known expr
                    KnownTimes.tryFold made |> Option.defaultValue made
            plan |> LogicalPlanOps.sharedOnce (fun ofInput plan -> plan |> LogicalPlanOps.mapInputs ofInput |> LogicalPlanOps.mapExpressions known)
