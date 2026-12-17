namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open System.Reflection
open Kaminari.Samidare.ExpressionPatterns
open Kaminari.Sazanami.Marshalling

/// Expressions that build a row (`new { x.A, B = x.B + 1 }`): the members they bind, and lambdas written over such a row in
/// terms of what it is built from.
[<AutoOpen>]
module internal RowExpressions =

    /// The member each parameter of a constructor gives its name to: the fields of an F# record in their order (its parameters
    /// are spelled otherwise), else the member of that name, or of one that differs in case alone.
    let membersOfParameters (constructor': ConstructorInfo) : PropertyInfo option array =
        let members, parameters = ClrTypeHelper.GetModelProperties constructor'.DeclaringType, constructor'.GetParameters()
        if ClrTypeHelper.IsFSharpRecord constructor'.DeclaringType && members.Length = parameters.Length then
            Array.map Some members
        else
            parameters
            |> Array.map (fun p ->
                let named (comparison: StringComparison) = members |> Array.tryFind (fun m -> String.Equals(m.Name, p.Name, comparison))
                named StringComparison.Ordinal |> Option.orElseWith (fun () -> named StringComparison.OrdinalIgnoreCase))

    /// Extracts member names matching properties or capitalizes them to PascalCase
    let extractPascalCaseMemberNames (newExpr: NewExpression) : string list =
        if not (isNull newExpr.Members) then
            newExpr.Members |> Seq.map (fun m -> m.Name) |> Seq.toList
        else
            Seq.zip (newExpr.Constructor.GetParameters()) (membersOfParameters newExpr.Constructor)
            |> Seq.map (fun (p, m) ->
                match m with
                | _ when String.IsNullOrEmpty p.Name -> "Col"
                | Some m -> m.Name
                | None -> Char.ToUpperInvariant(p.Name.[0]).ToString() + p.Name.Substring 1)
            |> Seq.toList

    /// Whether an expression builds a tuple: `ValueTuple.Create(a, b)`, `Tuple.Create(a, b)`, `new ValueTuple<A, B>(a, b)`.
    let buildsTuple (expr: Expression) : bool =
        let isTuple (t: Type) = not (isNull t) && t.Namespace = "System" && (t.Name.StartsWith "ValueTuple" || t.Name.StartsWith "Tuple")
        match expr with
        | MethodCall(m, null, _ :: _) -> m.Name = "Create" && isTuple m.DeclaringType
        | :? NewExpression as construction -> construction.Arguments.Count > 0 && isTuple construction.Type
        | _ -> false

    /// Uniformly extracts member name and expression pairs from NewExpression or MemberInitExpression
    let tryExtractMemberBindings (expr: Expression) : (string * Expression) list option =
        match expr with
        | :? NewExpression as newExpr when isValueConstruction newExpr -> None
        | :? NewExpression as newExpr ->
            let names = extractPascalCaseMemberNames newExpr
            Some(List.zip names (newExpr.Arguments |> Seq.toList))
        | :? MemberInitExpression as initExpr ->
            let bindings =
                initExpr.Bindings
                |> Seq.choose (function
                    | :? MemberAssignment as a -> Some(a.Member.Name, a.Expression)
                    | _ -> None)
                |> Seq.toList

            if bindings.Length = initExpr.Bindings.Count then
                Some bindings
            else
                None
        | MethodCall(m, null, args) when
            buildsTuple expr
            ->
            let names = [ for i in 1 .. args.Length -> sprintf "Item%d" i ]
            Some(List.zip names args)
        | MethodCall(m, null, [ k; v ]) when m.Name = "Create" && not (isNull m.DeclaringType) && m.DeclaringType.Name = "KeyValuePair" ->
            Some [ "Key", k; "Value", v ]
        | :? NewExpression as ne when ne.Type.Name.StartsWith "KeyValuePair" && ne.Arguments.Count = 2 ->
            Some [ "Key", ne.Arguments.[0]; "Value", ne.Arguments.[1] ]
        | :? ConstantExpression as ce when not (isNull ce.Value) && not (ClrTypeHelper.IsScalarType ce.Type) ->
            // An indexer (a list's `Item`, of a list the query folded: `List.map f [ 1; 2 ]`) is no member of it.
            let props =
                ce.Type.GetProperties(BindingFlags.Public ||| BindingFlags.Instance) |> Array.filter (fun p -> p.GetIndexParameters().Length = 0)
            if props.Length > 0 then
                let bindings =
                    props
                    |> Array.map (fun p -> p.Name, Expression.Constant(p.GetValue(ce.Value), p.PropertyType) :> Expression)
                    |> Array.toList
                Some bindings
            else
                None
        | _ -> None

    /// The body of `l` with its parameters replaced by values: a member read from a row built in place (`new { g, x }.x`, at
    /// any depth, as each `let` of query syntax wraps the row again) is that member's value.
    let inlineRows (values: Expression list) (l: LambdaExpression) : Expression =
        let values = Seq.zip l.Parameters values |> List.ofSeq
        { new ExpressionVisitor() with
            override this.VisitParameter p =
                values |> List.tryPick (fun (parameter, value) -> if obj.ReferenceEquals(parameter, p) then Some value else None) |> Option.defaultValue p
            override this.VisitMember node =
                let target = this.Visit node.Expression
                let isBuilt = match target with :? NewExpression | :? MemberInitExpression -> true | _ -> buildsTuple target
                let member' =
                    if isBuilt then tryExtractMemberBindings target |> Option.bind (List.tryFind (fun (name, _) -> name = node.Member.Name)) else None
                match member' with
                | Some(_, value) -> value
                | None -> node.Update target }.Visit l.Body
