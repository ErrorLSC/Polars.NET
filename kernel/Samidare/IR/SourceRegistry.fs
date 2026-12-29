namespace Kaminari.Samidare.IR

/// Collects the sources a LogicalPlan scans while it is built. Scan nodes refer to sources by slot only,
/// so the finished plan carries no source instances; the bindings travel beside it.
[<Sealed>]
type internal SourceRegistry() =
    let bindings = ResizeArray<SourceBinding>()
    let inOrder = ResizeArray<int>()
    let mutable lastShared = 0

    /// Renumbers every Scan slot of a plan by the given offset, also in the subqueries and lateral joins it still holds (one
    /// that reads the row of the query it is grafted into).
    static member OffsetSlots (offset: int) (plan: LogicalPlan) : LogicalPlan =
        if offset = 0 then
            plan
        else
            plan
            |> LogicalPlanOps.rewriteNested (function
                | LogicalPlan.Scan(LogicalPlanSource.Slot index, schema) ->
                    Some(LogicalPlan.Scan(LogicalPlanSource.Slot(index + offset), schema))
                | _ -> None)

    /// Registers a source and returns a Scan over its new slot.
    member _.Scan(binding: SourceBinding, schema: LogicalSchema) : LogicalPlan =
        bindings.Add binding
        LogicalPlan.Scan(LogicalPlanSource.Slot(bindings.Count - 1), schema)

    /// Adopts a plan compiled against its own bindings, renumbering its slots into this registry.
    /// Shared ids are only unique within the plan that declared them, so its Shared nodes are unwrapped; the
    /// plan being built finds its common subplans again once it is complete.
    member _.Graft(plan: LogicalPlan, sources: SourceBinding array) : LogicalPlan =
        let offset = bindings.Count
        bindings.AddRange sources
        plan
        |> LogicalPlanOps.rewriteNested (function
            | LogicalPlan.Shared(_, input) -> Some input
            | _ -> None)
        |> SourceRegistry.OffsetSlots offset

    /// Adopts an optimized plan, which stays as it is but for its slots and the ids of its Shared subplans. `leaned`: the slots of its sources whose said
    /// order it leans on.
    member _.Adopt(plan: LogicalPlan, sources: SourceBinding array, leaned: int array) : LogicalPlan =
        let offset, before = bindings.Count, lastShared
        bindings.AddRange sources
        inOrder.AddRange(leaned |> Array.map ((+) offset))
        plan
        |> LogicalPlanOps.rewriteNested (function
            | LogicalPlan.Shared(id, input) ->
                lastShared <- max lastShared (id + before)
                if before = 0 then None else Some(LogicalPlan.Shared(id + before, input))
            | _ -> None)
        |> SourceRegistry.OffsetSlots offset

    /// The slots of the adopted plans' sources whose said order they lean on.
    member _.InOrder : int array = inOrder.ToArray()

    /// The bindings registered so far, indexed by slot.
    member _.ToArray() : SourceBinding array = bindings.ToArray()
