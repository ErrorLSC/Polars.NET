namespace Kaminari.Samidare.IR

open System

/// The rows of the last round of a RecursiveTable, as its step reads them: a place in the step's plan, which has rows only while a backend runs it.
type internal RecursionRound(name: string, schema: LogicalSchema) =
    /// What a round is guessed to have: few rows beside a table's, so that the tables are joined to them and not to each other.
    static let rows = 1000L

    interface ILogicalTableSource with
        member _.Name = name
        member _.Schema = schema

    interface ISourceStatistics with
        member _.EstimatedRows = Some rows

/// One of the two plans of a RecursiveTable, optimized: what it reads, and the slots of the sources whose said order it leans on.
type internal RecursionPart = { Plan: LogicalPlan; Sources: SourceBinding array; InOrder: int array }

/// A recursive query (SQL's WITH RECURSIVE) as a table: the rows of `seed`, then round after round those `step` makes of the rows the round before
/// gave (`round`, a source of its own), until one gives none. With `distinct` a row equal to one given before is left out, of the round too. A backend
/// runs the rounds itself, as they are read, and none after its reader wants no more. The two parts are plans of their own, which no rewrite of the
/// query that reads the table looks into.
type internal RecursiveTable(name: string, schema: LogicalSchema, seed: Lazy<RecursionPart>, step: Lazy<RecursionPart>, round: RecursionRound, distinct: bool) =
    member _.Name = name
    member _.Schema = schema
    member _.Seed = seed.Value
    member _.Step = step.Value
    member _.Round = round
    member _.Distinct = distinct

    interface ILogicalTableSource with
        member _.Name = name
        member _.Schema = schema
