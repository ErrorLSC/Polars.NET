namespace Kaminari.Samidare.IR

open System
open System.Diagnostics.CodeAnalysis
open System.Linq.Expressions
open System.Runtime.CompilerServices

/// The row that stands for a group while steps over groups run in the engine: the values the steps read of it, each in a
/// column. Only lambdas are written over it; no row is ever made.
[<AllowNullLiteral>]
type internal GroupRow<'T1, 'T2, 'T3, 'T4, 'T5, 'T6, 'T7, 'T8, 'T9, 'T10, 'T11, 'T12, 'T13, 'T14, 'T15, 'T16>() =
    member val Part1 = Unchecked.defaultof<'T1> with get, set
    member val Part2 = Unchecked.defaultof<'T2> with get, set
    member val Part3 = Unchecked.defaultof<'T3> with get, set
    member val Part4 = Unchecked.defaultof<'T4> with get, set
    member val Part5 = Unchecked.defaultof<'T5> with get, set
    member val Part6 = Unchecked.defaultof<'T6> with get, set
    member val Part7 = Unchecked.defaultof<'T7> with get, set
    member val Part8 = Unchecked.defaultof<'T8> with get, set
    member val Part9 = Unchecked.defaultof<'T9> with get, set
    member val Part10 = Unchecked.defaultof<'T10> with get, set
    member val Part11 = Unchecked.defaultof<'T11> with get, set
    member val Part12 = Unchecked.defaultof<'T12> with get, set
    member val Part13 = Unchecked.defaultof<'T13> with get, set
    member val Part14 = Unchecked.defaultof<'T14> with get, set
    member val Part15 = Unchecked.defaultof<'T15> with get, set
    member val Part16 = Unchecked.defaultof<'T16> with get, set

/// The rows of several values that lambdas are written over, each value in a part of its type. Without dynamic code (Native AOT) a generic type over a
/// value type exists only where the compiler saw it: such values are then held as objects, which is a matter of these trees alone, no row being made.
module internal GroupRow =

    [<Literal>]
    let MaxParts = 16

    let private isBoxed (t: Type) = t.IsValueType && not RuntimeFeature.IsDynamicCodeSupported

    // (The parts are found by their names, which trimming would take away.)
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typedefof<GroupRow<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>)>]
    let private partOf (row: Type) (i: int) = row.GetProperty($"Part{i + 1}", Reflection.BindingFlags.Instance ||| Reflection.BindingFlags.Public ||| Reflection.BindingFlags.NonPublic)

    /// The type of a row of values of these types, at most MaxParts.
    let typeOf (parts: Type seq) : Type =
        let types = Array.create MaxParts (if RuntimeFeature.IsDynamicCodeSupported then typeof<bool> else typeof<obj>)
        parts |> Seq.iteri (fun i t -> types.[i] <- if isBoxed t then typeof<obj> else t)
        // (Written once over a class: its code serves rows of any.)
        if types |> Array.forall (fun t -> t = typeof<obj>) then typeof<GroupRow<obj, obj, obj, obj, obj, obj, obj, obj, obj, obj, obj, obj, obj, obj, obj, obj>>
        else typedefof<GroupRow<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>.MakeGenericType types

    /// The value of a row at a place, of the type it was given with.
    let read (row: Expression) (i: int) (t: Type) : Expression =
        let part = Expression.Property(row, partOf row.Type i)
        if part.Type = t then part else Expression.Convert(part, t)

    /// The place of a row of the type `row` made from a value.
    let bind (row: Type) (i: int) (value: Expression) : MemberBinding =
        let part = partOf row i
        Expression.Bind(part, (if part.PropertyType = value.Type then value else Expression.Convert(value, part.PropertyType)))

/// The rows of up to 7 values, whole rows among them, that lambdas are written over: a ValueTuple, read by Item1..ItemN. Without dynamic code
/// a tuple over a value type exists only where the compiler saw it: there it is a System.Tuple, which holds such values as objects
/// (as GroupRow does; no row is ever made).
module internal HeldRow =

    [<Literal>]
    let MaxItems = 7

    let private isBoxed (t: Type) = t.IsValueType && not RuntimeFeature.IsDynamicCodeSupported

    let private valueTuples =
        [| typedefof<ValueTuple<_>>; typedefof<ValueTuple<_, _>>; typedefof<ValueTuple<_, _, _>>; typedefof<ValueTuple<_, _, _, _>>
           typedefof<ValueTuple<_, _, _, _, _>>; typedefof<ValueTuple<_, _, _, _, _, _>>; typedefof<ValueTuple<_, _, _, _, _, _, _>> |]

    // (Written once over a class each: that code serves rows of any.)
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof<Tuple<obj>>)>]
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof<Tuple<obj, obj>>)>]
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof<Tuple<obj, obj, obj>>)>]
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof<Tuple<obj, obj, obj, obj>>)>]
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof<Tuple<obj, obj, obj, obj, obj>>)>]
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof<Tuple<obj, obj, obj, obj, obj, obj>>)>]
    [<DynamicDependency(DynamicallyAccessedMemberTypes.All, typeof<Tuple<obj, obj, obj, obj, obj, obj, obj>>)>]
    let private tuples () =
        [| typeof<Tuple<obj>>; typeof<Tuple<obj, obj>>; typeof<Tuple<obj, obj, obj>>; typeof<Tuple<obj, obj, obj, obj>>
           typeof<Tuple<obj, obj, obj, obj, obj>>; typeof<Tuple<obj, obj, obj, obj, obj, obj>>; typeof<Tuple<obj, obj, obj, obj, obj, obj, obj>> |]

    /// A row of these values (1 to MaxItems); with `mayBeNull`, one that may be null itself.
    let make (mayBeNull: bool) (values: Expression list) : Expression =
        let types = [| for v in values -> if isBoxed v.Type then typeof<obj> else v.Type |]
        let row =
            if mayBeNull || not RuntimeFeature.IsDynamicCodeSupported then
                let known = (tuples ()).[types.Length - 1]
                if types |> Array.forall ((=) typeof<obj>) then known else known.GetGenericTypeDefinition().MakeGenericType types
            else valueTuples.[types.Length - 1].MakeGenericType types
        let held = values |> List.mapi (fun i v -> if v.Type = types.[i] then v else Expression.Convert(v, types.[i]) :> Expression)
        Expression.New(row.GetConstructor types, held)

    /// The value of a row at a place, of the type it was given with.
    let read (row: Expression) (i: int) (t: Type) : Expression =
        let name = $"Item{i + 1}"
        let item =
            match row.Type.GetProperty name with
            | null -> Expression.PropertyOrField(row, name) // a field, or a property that is not public (rows of more items)
            | property -> Expression.Property(row, property)
        if item.Type = t then item else Expression.Convert(item, t)

/// Values held as objects in the rows above.
module internal HeldValue =

    /// Whether a conversion of `operand` to `target` only gives a value of a row its type back (`GroupRow.read`, `HeldRow.read`).
    let isRead (operand: Expression) (target: Type) : bool =
        match operand with
        | :? MemberExpression as part when part.Type = typeof<obj> && target.IsValueType && part.Member.DeclaringType.IsGenericType ->
            part.Member.DeclaringType.GetGenericTypeDefinition() = typedefof<GroupRow<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>
            || not RuntimeFeature.IsDynamicCodeSupported && part.Member.DeclaringType.FullName.StartsWith("System.Tuple`", StringComparison.Ordinal)
        | _ -> false
