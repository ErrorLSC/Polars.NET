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

    /// Whether a conversion of `operand` to `target` only gives a part of a row its type back (`read`).
    let isRead (operand: Expression) (target: Type) : bool =
        match operand with
        | :? MemberExpression as part ->
            part.Type = typeof<obj> && target.IsValueType
            && part.Member.DeclaringType.IsGenericType
            && part.Member.DeclaringType.GetGenericTypeDefinition() = typedefof<GroupRow<_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>>
        | _ -> false
